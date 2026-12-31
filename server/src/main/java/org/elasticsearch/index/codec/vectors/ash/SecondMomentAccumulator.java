/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.CheckedIntFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.simdvec.ESVectorUtil;

import java.io.IOException;
import java.util.Arrays;
import java.util.Optional;
import java.util.function.BiConsumer;

/**
 * Sums the training samples of a shard's flushes of one field into the second-moment matrix the shared W is learned from,
 * until they cover the required sample; see {@code AshProjectionRegistry} for when one starts and is dropped.
 * <p>
 * A flush too small to learn W from deposits its sampled rows, centered by cluster and normalized, in a buffer of up to
 * {@link #BUFFER_ROWS} rows, dropping those that don't fit. Once the buffered rows make a batch, of {@link #BATCH_ROWS} rows
 * or fewer that complete the sample, the flush builds the batch's matrix outside the lock, adds it to the sum, and then takes
 * the rows deposited meanwhile if they complete the sample. A flush that learns its own W {@link #addSecondMoment adds} its
 * matrix instead. One lock guards the sum, the buffer and whether a batch builds; at most one batch builds at a time, and one
 * that ends after the sum completed or was discarded is dropped. The flush that completes the sum hands it off, unless it
 * has no variance. Each matrix is symmetric, so the sum keeps only the upper triangle, including the diagonal, in row
 * order. Only the merge that learns W from the sum needs to expand it.
 * <p>
 * The sum, from the first batch taken or the first flush that learns its own W, which {@link #reserveSumFor reserves} it
 * before its training, the buffer and a batch building are reserved on the breaker before they are allocated. A handed-off
 * sum keeps its reservation until closed; {@link #discard} releases the rest, a batch building when its build ends. A
 * reservation that would take the breaker beyond {@link #MAX_BREAKER_SHARE} of its limit, or that the breaker refuses,
 * discards the accumulator, which stays {@link #refused}; the flush trains as without it. Training takes precedence: the
 * accumulator is discarded too if it holds the memory a flush's training is refused, see {@link #yieldToTraining}.
 */
public final class SecondMomentAccumulator implements Accountable {

    private static final Logger logger = LogManager.getLogger(SecondMomentAccumulator.class);
    private static final long SHALLOW_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(SecondMomentAccumulator.class);

    /** The fewest buffered rows that are summed as a batch, unless fewer complete the sample. */
    static final int BATCH_ROWS = 512;
    /** Two batches' worth, so that a flush of up to {@link #BATCH_ROWS} rows always fits when no batch is building. */
    static final int BUFFER_ROWS = 2 * BATCH_ROWS;
    /** The share of the breaker's limit beyond which the accumulator reserves nothing, see {@link #reserve}. */
    static final double MAX_BREAKER_SHARE = 0.5;

    private final String field;
    private final int originalDim;
    private final int requiredSampleSize;
    private final BiConsumer<SecondMomentAccumulator, Completed> onComplete;
    private final CircuitBreaker breaker;
    private final Object mutex = new Object();
    // guarded by mutex
    private float[] sum;
    private int sampleSize;
    private float[] buffer;
    private int buffered;
    private boolean building;
    // of a batch building
    private long inFlightBytes;
    // on the breaker: all of ramBytesUsed but the shallow size, once each step ends
    private long reservedBytes;
    // written under mutex
    private volatile boolean done;
    private volatile boolean refused;
    private volatile long ramBytesUsed = SHALLOW_RAM_BYTES_USED;

    /**
     * @param field              the field whose flushes' samples are summed
     * @param originalDim        the field's vector dimensions
     * @param requiredSampleSize the rows to sum before the sum is handed off
     * @param onComplete         called once, by the flush that completed it, with this accumulator and the completed
     *                           sum, which it must close
     * @param breaker            the breaker the sum, the buffer and a batch building are reserved on before they are
     *                           allocated; if it refuses, or would be over half used, the accumulator discards itself
     */
    public SecondMomentAccumulator(
        String field,
        int originalDim,
        int requiredSampleSize,
        BiConsumer<SecondMomentAccumulator, Completed> onComplete,
        CircuitBreaker breaker
    ) {
        this.field = field;
        this.originalDim = originalDim;
        this.requiredSampleSize = requiredSampleSize;
        this.onComplete = onComplete;
        this.breaker = breaker;
    }

    /**
     * Buffered rows taken to be summed: the first {@code size} rows of {@code rows}. A step {@link #add} runs, package-private
     * so that tests can drive each state on one thread.
     */
    record Batch(float[] rows, int size) {}

    /**
     * A completed sum handed off: the packed upper triangle of the second-moment matrix of {@code sampleSize} rows.
     * It keeps the triangle's reservation on the accumulator's breaker until closed.
     */
    public record Completed(float[] packedSecondMoment, int sampleSize, Releasable reservation) implements Releasable {
        /** The diagonal is the first entry of each packed row. Check for variance without expanding the sum. */
        private double trace(int dim) {
            double trace = 0;
            int offset = 0;
            for (int row = 0; row < dim; row++) {
                trace += packedSecondMoment[offset];
                offset += dim - row;
            }
            return trace;
        }

        /** Restores the symmetric matrix for subspace iteration. The caller reserves the full matrix before unpacking. */
        float[] unpack(int dim) {
            assert packedSecondMoment.length == packedLength(dim);
            float[] matrix = new float[dim * dim];
            int offset = 0;
            for (int row = 0; row < dim; row++) {
                for (int col = 0; col < row; col++) {
                    matrix[row * dim + col] = matrix[col * dim + row];
                }
                System.arraycopy(packedSecondMoment, offset, matrix, row * dim + row, dim - row);
                offset += dim - row;
            }
            return matrix;
        }

        @Override
        public void close() {
            reservation.close();
        }
    }

    /**
     * Deposits the training sample of a flush of {@code count} vectors and sums a batch if that makes one, see
     * {@link #deposit} and {@link #sum}. The quantizer is passed in because the accumulator lives in the shard's registry,
     * which has none, while each writer has its own.
     */
    void add(
        AsymmetricHashingQuantizer quantizer,
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids
    ) throws IOException {
        deposit(quantizer, vectors, count, centroids).ifPresent(batch -> sum(quantizer, batch));
    }

    /**
     * Deposits the training sample of a flush of {@code count} vectors, {@code quantizer.trainingSize(count)} of them centered
     * by cluster and normalized, unless the sum was already handed off or discarded, or the flush learns W from a full
     * sample itself. A step {@link #add} runs, package-private so that tests can drive each state on one thread.
     *
     * @return the buffered rows, to {@link #sum}, if they make a batch and none is building
     */
    Optional<Batch> deposit(
        AsymmetricHashingQuantizer quantizer,
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids
    ) throws IOException {
        int sampleRows = quantizer.trainingSize(count, originalDim);
        if (done || sampleRows >= requiredSampleSize) {
            return Optional.empty();
        }
        synchronized (mutex) {
            if (done) {
                return Optional.empty();
            }
            try {
                int rows = Math.min(sampleRows, BUFFER_ROWS - buffered);
                if (rows > 0) {
                    Optional<float[]> capacity = withCapacity(buffered + rows);
                    if (capacity.isEmpty()) {
                        return Optional.empty();
                    }
                    float[] dest = capacity.get();
                    quantizer.sampleTrainingRows(vectors, count, centroids, originalDim, rows, dest, buffered);
                    buffer = dest;
                    buffered += rows;
                }
                return takeBatchIfReady();
            } finally {
                updateRamBytesUsed();
            }
        }
    }

    /**
     * Returns the buffer, or a copy of it, with room for {@code rows} rows: grown at least twofold, to at most
     * {@link #BUFFER_ROWS} rows; or empty if refused. Not assigned to the buffer, so that a failed deposit leaves it
     * as it was.
     */
    private Optional<float[]> withCapacity(int rows) {
        int capacity = buffer == null ? 0 : buffer.length / originalDim;
        if (rows <= capacity) {
            return Optional.of(buffer);
        }
        int grown = Math.min(BUFFER_ROWS, Math.max(rows, 2 * capacity));
        // the old buffer is held while it is copied, and released once replaced
        if (reserve(floatArrayBytes((long) grown * originalDim)) == false) {
            return Optional.empty();
        }
        return Optional.of(buffer == null ? new float[grown * originalDim] : Arrays.copyOf(buffer, grown * originalDim));
    }

    /** Takes the buffered rows as a batch if they make one and none is building. */
    private Optional<Batch> takeBatchIfReady() {
        return buffered >= BATCH_ROWS ? takeBatch() : takeCompletingBatch();
    }

    /** Takes the buffered rows as a batch if they complete the sample and none is building. */
    private Optional<Batch> takeCompletingBatch() {
        return sampleSize + buffered >= requiredSampleSize ? takeBatch() : Optional.empty();
    }

    private Optional<Batch> takeBatch() {
        assert Thread.holdsLock(mutex);
        if (building || buffered == 0) {
            return Optional.empty();
        }
        Batch batch = new Batch(buffer, buffered);
        long transposeBytes = floatArrayBytes((long) batch.size() * originalDim);
        long matrixBytes = fullMatrixBytes(originalDim);
        // the rows are reserved as the buffer
        if (reserve(sumBytesToAllocate() + transposeBytes + matrixBytes) == false) {
            return Optional.empty();
        }
        allocateSum();
        building = true;
        inFlightBytes = RamUsageEstimator.sizeOf(batch.rows()) + transposeBytes + matrixBytes;
        buffer = null;
        buffered = 0;
        return Optional.of(batch);
    }

    /** Both building a batch and learning W from the sum require a full matrix in addition to the packed sum. */
    static long fullMatrixBytes(int dim) {
        return floatArrayBytes((long) dim * dim);
    }

    /** The size of a float array of {@code length}: building a batch allocates its transpose and matrix only later. */
    private static long floatArrayBytes(long length) {
        return RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length * Float.BYTES);
    }

    /**
     * Builds the second-moment matrix of a batch taken by {@link #deposit} and adds it to the sum, unless discarded
     * meanwhile, then sums the rows deposited meanwhile if they complete the sample, and hands the sum off once it completes
     * the sample. A step {@link #add} runs, package-private so that tests can drive each state on one thread.
     */
    void sum(AsymmetricHashingQuantizer quantizer, Batch first) {
        Completed complete = null;
        Optional<Batch> taken = Optional.of(first);
        while (taken.isPresent()) {
            Batch batch = taken.get();
            float[] secondMoment;
            try {
                secondMoment = quantizer.secondMoment(batch.rows(), batch.size(), originalDim);
            } catch (Throwable t) {
                synchronized (mutex) {
                    building = false;
                    inFlightBytes = 0;
                    updateRamBytesUsed();
                }
                throw t;
            }
            Optional<Batch> next = Optional.empty();
            synchronized (mutex) {
                building = false;
                inFlightBytes = 0;
                try {
                    // dropped if discarded meanwhile
                    if (done == false) {
                        complete = addToSum(secondMoment, batch.size());
                        if (complete == null) {
                            next = takeCompletingBatch();
                        }
                    }
                } finally {
                    updateRamBytesUsed();
                }
            }
            taken = next;
        }
        handOff(complete);
    }

    /**
     * Allocates the sum, reserving it if it isn't yet, for a flush that learns its own W from {@code sampleSize} rows to
     * {@link #addSecondMoment add} its matrix to, unless the sum was already handed off or discarded, or the flush learns W
     * from a full sample itself.
     *
     * @return whether the sum is allocated for the flush to add its matrix to
     */
    boolean reserveSumFor(int sampleSize) {
        if (done || sampleSize >= requiredSampleSize) {
            return false;
        }
        synchronized (mutex) {
            if (done) {
                return false;
            }
            try {
                if (reserve(sumBytesToAllocate()) == false) {
                    return false;
                }
                allocateSum();
                return true;
            } finally {
                updateRamBytesUsed();
            }
        }
    }

    /**
     * Adds the second-moment matrix of a flush's training sample of {@code sampleSize} rows, which the flush built to learn
     * its own W from and still holds, to the sum, unless the sum was already handed off or discarded, or the flush learns W
     * from a full sample itself; then sums the buffered rows if they complete the sample, and hands the sum off once it
     * completes the sample. If it completes while a batch builds, the batch is dropped when its build ends.
     */
    void addSecondMoment(AsymmetricHashingQuantizer quantizer, float[] secondMoment, int sampleSize) {
        if (done || sampleSize >= requiredSampleSize) {
            return;
        }
        Completed complete = null;
        Optional<Batch> next = Optional.empty();
        synchronized (mutex) {
            if (done) {
                return;
            }
            try {
                if (reserve(sumBytesToAllocate()) == false) {
                    return;
                }
                allocateSum();
                complete = addToSum(secondMoment, sampleSize);
                if (complete == null) {
                    next = takeCompletingBatch();
                }
            } finally {
                updateRamBytesUsed();
            }
        }
        handOff(complete);
        next.ifPresent(batch -> sum(quantizer, batch));
    }

    /**
     * Adds the second-moment matrix of {@code rows} rows to the sum, and if that completes the sample, marks it done and
     * releases it and the buffer.
     *
     * @return the completed sum, to {@link #handOff}, or {@code null} if the sample is not complete
     */
    private Completed addToSum(float[] secondMoment, int rows) {
        assert Thread.holdsLock(mutex);
        assert sum != null : "the sum is allocated before a batch is built or a matrix added";
        int offset = 0;
        for (int row = 0; row < originalDim; row++) {
            int length = originalDim - row;
            ESVectorUtil.linearCombination(1f, secondMoment, row * originalDim + row, sum, offset, length);
            offset += length;
        }
        sampleSize += rows;
        if (sampleSize < requiredSampleSize) {
            return null;
        }
        // the sum's reservation goes with it
        long sumBytes = RamUsageEstimator.sizeOf(sum);
        reservedBytes -= sumBytes;
        Completed complete = new Completed(sum, sampleSize, Releasables.assertOnce(() -> breaker.addWithoutBreaking(-sumBytes)));
        done = true;
        sum = null;
        buffer = null;
        buffered = 0;
        return complete;
    }

    private static int packedLength(int dim) {
        return Math.toIntExact((long) dim * (dim + 1L) / 2);
    }

    /** The bytes {@link #allocateSum} allocates: none once the sum is allocated. */
    private long sumBytesToAllocate() {
        return sum == null ? floatArrayBytes(packedLength(originalDim)) : 0;
    }

    /** Allocates the sum, reserved by the caller, if it isn't yet. */
    private void allocateSum() {
        if (sum == null) {
            sum = new float[packedLength(originalDim)];
        }
    }

    /** Hands a completed sum off, outside the lock, unless it has no variance; does nothing if {@code complete} is null. */
    private void handOff(Completed complete) {
        if (complete == null) {
            return;
        }
        if (complete.trace(originalDim) <= 0) {
            logger.debug("no variance in [{}] summed vectors, every one its centroid: discarding their sum", complete.sampleSize());
            complete.close();
        } else {
            onComplete.accept(this, complete);
        }
    }

    /**
     * Reserves {@code bytes} on the breaker before they are allocated, unless that would take it beyond
     * {@link #MAX_BREAKER_SHARE} of its limit or the breaker refuses; then discards the accumulator, releasing its
     * reservations but a batch building's.
     *
     * @return whether the bytes were reserved
     */
    private boolean reserve(long bytes) {
        assert Thread.holdsLock(mutex);
        if (bytes == 0) {
            return true;
        }
        // approximate: concurrent flushes may pass it together, the breaker itself staying the hard limit; it leaves half
        // the breaker for the flush and merge training the breaker is sized for
        long limit = breaker.getLimit();
        boolean reserved = limit <= 0 || breaker.getUsed() + bytes <= (long) (limit * MAX_BREAKER_SHARE);
        if (reserved) {
            try {
                breaker.addEstimateBytesAndMaybeBreak(bytes, "ash_accumulator");
            } catch (CircuitBreakingException e) {
                reserved = false;
            }
        }
        if (reserved == false) {
            refuse();
            return false;
        }
        reservedBytes += bytes;
        return true;
    }

    /**
     * Discards the accumulator, if it holds a sum or buffered rows, for a flush whose training the breaker refused, as a
     * refused reservation does: training takes precedence over the sum.
     *
     * @return whether it released anything, so that the flush may retry its training
     */
    boolean yieldToTraining() {
        synchronized (mutex) {
            if (done || (sum == null && buffer == null)) {
                return false;
            }
            refuse();
            return true;
        }
    }

    private void refuse() {
        assert Thread.holdsLock(mutex);
        logger.info("ASH flush sample sum for field [{}] refused by circuit breaker [{}], discarding it", field, breaker.getName());
        refused = true;
        discardHoldingLock();
    }

    /** Updates {@link #ramBytesUsed}, and releases what is reserved beyond it: what a step reserved and no longer holds. */
    private void updateRamBytesUsed() {
        assert Thread.holdsLock(mutex);
        long bytes = inFlightBytes;
        if (sum != null) {
            bytes += RamUsageEstimator.sizeOf(sum);
        }
        if (buffer != null) {
            bytes += RamUsageEstimator.sizeOf(buffer);
        }
        assert bytes <= reservedBytes : "holds [" + bytes + "] bytes but reserved only [" + reservedBytes + "]";
        breaker.addWithoutBreaking(bytes - reservedBytes);
        reservedBytes = bytes;
        ramBytesUsed = SHALLOW_RAM_BYTES_USED + bytes;
    }

    /**
     * Releases the sum and buffered rows unless handed off already, as when a W is shared; a batch building is dropped when
     * its build ends.
     */
    public void discard() {
        synchronized (mutex) {
            discardHoldingLock();
        }
    }

    private void discardHoldingLock() {
        done = true;
        sum = null;
        buffer = null;
        buffered = 0;
        updateRamBytesUsed();
    }

    /** Whether the breaker refused a reservation, discarding the accumulator. */
    public boolean refused() {
        return refused;
    }

    /** The accumulator, its sum, its buffered rows, and a batch building. */
    @Override
    public long ramBytesUsed() {
        return ramBytesUsed;
    }
}
