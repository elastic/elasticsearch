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
 * The training samples of a shard's flushes of one field, summed into the second-moment matrix from which the W the
 * shard's segments share is learned, once they cover a full training sample. How the shard shares W, and when it starts
 * and drops an accumulator, is described in {@code AshProjectionRegistry}.
 * <p>
 * A flush contributes in one of two ways. A flush too small to learn W from deposits the rows of its training sample, its
 * sampled vectors centered by cluster and normalized, in a buffer, and once the buffered rows make a batch, of at least
 * {@link #BATCH_ROWS} rows or fewer if they complete the sample, and no batch is building, takes them as a batch: it builds
 * the batch's second-moment matrix and adds it to the sum, and if that completes the sample, hands the sum off. Depositing
 * is cheap, O(rows x dims), and done under one lock, which also guards the sum and whether a batch is building; building a
 * batch, O(rows x dims^2), is expensive and done outside it, one at a time. So flushes, which arrive in bursts, all deposit
 * rather than skip while one builds. A flush that adds its batch to the sum also takes the rows deposited meanwhile if they
 * complete the sample, and sums them in turn, so that the last rows don't wait for a later flush, which might never come;
 * rows that make a batch but don't complete the sample are left for the next flush that deposits. A flush that learns its
 * own W already builds the second-moment matrix of its training sample, so it {@link #addSecondMoment adds} that matrix to
 * the sum under the lock instead, O(dims^2), and is never limited by the buffer; if that completes the sample, a batch
 * building meanwhile is dropped when its build ends. Either way a flush, and a refresh waiting on it, spends at most its own
 * batch and one completing batch in the accumulator; it never learns the shared W, and trains as without the accumulator.
 * <p>
 * The buffer holds up to {@link #BUFFER_ROWS} rows. A flush deposits as many rows of its sample as fit, a smaller random sample,
 * and none once the buffer is full while a batch builds: only a sample is needed, and there are many flushes, so dropping
 * rows only delays the sum. If the completed sum has no variance, every summed vector being its centroid, it is discarded
 * rather than handed off. {@link #discard} doesn't wait for a batch building: the batch is dropped when its build ends.
 * <p>
 * The memory used, all counted in {@link #ramBytesUsed}, from the first deposit until the sum is handed off or the
 * accumulator discarded: the sum, one {@code dims x dims} float matrix (37.7 MB at 3072 dimensions, 2.4 MB at 768), from
 * the first batch taken or matrix added, before any is built, so that a refusal comes before any work; the buffer, which
 * grows with the rows deposited, at least twofold, up to {@code BUFFER_ROWS x dims} floats (12.6 MB at 3072 dimensions);
 * and while a batch builds, its rows, their transpose and their {@code dims x dims} matrix. All of it is reserved on the
 * breaker before it is allocated, and released as it is dropped; a completed sum keeps its matrix's reservation until it
 * is closed. The accumulator reserves nothing that would take the breaker's used bytes beyond {@link #MAX_BREAKER_SHARE}
 * of its limit: the sum is optional, while the training of flushes and merges, which shares the breaker, is not, so it
 * keeps at least half the breaker. If the breaker refuses, or the reservation would go beyond that share, the accumulator
 * discards itself, and the flush trains as without it. A field whose flushes never complete the sample, as in a small
 * shard, holds its sum and buffer until the shard goes inactive or closes, which discards the accumulator. A matrix a
 * flush adds is the flush's own, as in training.
 */
public final class SecondMomentAccumulator implements Accountable {

    private static final Logger logger = LogManager.getLogger(SecondMomentAccumulator.class);
    private static final long SHALLOW_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(SecondMomentAccumulator.class);

    /** The fewest buffered rows that are summed as a batch, unless fewer complete the sample. */
    static final int BATCH_ROWS = 512;
    /** Two batches' worth, so that a flush of up to {@link #BATCH_ROWS} rows always fits when no batch is building. */
    static final int BUFFER_ROWS = 2 * BATCH_ROWS;
    /** The share of the breaker's limit beyond which the accumulator reserves nothing, see the class Javadoc. */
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
     * A completed sum handed off: the {@code originalDim x originalDim} second-moment matrix of {@code sampleSize} rows.
     * It keeps the matrix's reservation on the accumulator's breaker until closed.
     */
    public record Completed(float[] secondMoment, int sampleSize, Releasable reservation) implements Releasable {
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
                    float[] dest = withCapacity(buffered + rows);
                    if (dest == null) {
                        return Optional.empty();
                    }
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
     * {@link #BUFFER_ROWS} rows; or {@code null} if refused. Not assigned to the buffer, so that a failed deposit leaves it
     * as it was.
     */
    private float[] withCapacity(int rows) {
        int capacity = buffer == null ? 0 : buffer.length / originalDim;
        if (rows <= capacity) {
            return buffer;
        }
        int grown = Math.min(BUFFER_ROWS, Math.max(rows, 2 * capacity));
        // the old buffer is held while it is copied, and released once replaced
        if (reserve(floatArrayBytes((long) grown * originalDim)) == false) {
            return null;
        }
        return buffer == null ? new float[grown * originalDim] : Arrays.copyOf(buffer, grown * originalDim);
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
        long matrixBytes = floatArrayBytes((long) originalDim * originalDim);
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
        ESVectorUtil.linearCombination(1f, secondMoment, sum);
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

    /** The bytes {@link #allocateSum} allocates: none once the sum is allocated. */
    private long sumBytesToAllocate() {
        return sum == null ? floatArrayBytes((long) originalDim * originalDim) : 0;
    }

    /** Allocates the sum, reserved by the caller, if it isn't yet. */
    private void allocateSum() {
        if (sum == null) {
            sum = new float[originalDim * originalDim];
        }
    }

    /** Hands a completed sum off, outside the lock, unless it has no variance; does nothing if {@code complete} is null. */
    private void handOff(Completed complete) {
        if (complete == null) {
            return;
        }
        if (AshUtils.trace(complete.secondMoment(), originalDim) <= 0) {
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
            logger.info("ASH flush sample sum for field [{}] refused by circuit breaker [{}], discarding it", field, breaker.getName());
            refused = true;
            discardHoldingLock();
            return false;
        }
        reservedBytes += bytes;
        return true;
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
