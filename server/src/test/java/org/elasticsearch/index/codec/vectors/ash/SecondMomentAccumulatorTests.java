/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.CheckedIntFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.ash.SecondMomentAccumulator.Batch;
import org.elasticsearch.index.codec.vectors.ash.SecondMomentAccumulator.Completed;
import org.elasticsearch.simdvec.ESVectorUtil;
import org.elasticsearch.test.ESTestCase;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.elasticsearch.index.codec.vectors.ash.SecondMomentAccumulator.BATCH_ROWS;
import static org.elasticsearch.index.codec.vectors.ash.SecondMomentAccumulator.BUFFER_ROWS;
import static org.elasticsearch.test.hamcrest.OptionalMatchers.isEmpty;
import static org.elasticsearch.test.hamcrest.OptionalMatchers.isPresentWith;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/** Summing the training samples flushes deposit, see {@link SecondMomentAccumulator}. */
public class SecondMomentAccumulatorTests extends ESTestCase {

    /** The dimensions a test runs with, one picked per test. */
    private static final int[] DIMS = { 32, 64, 128, 256 };
    private static final long SHALLOW_BYTES = RamUsageEstimator.shallowSizeOfInstance(SecondMomentAccumulator.class);

    private int dim;
    /** The most rows a flush deposits, all its vectors: {@code trainingFactor x dim}, less than a batch. */
    private int maxFlushRows;
    private long matrixBytes;
    private long sumBytes;
    private long fullBufferBytes;

    @Before
    public void pickDimension() {
        dim = DIMS[randomIntBetween(0, DIMS.length - 1)];
        maxFlushRows = Math.min(10 * dim, BATCH_ROWS - 1);
        matrixBytes = RamUsageEstimator.sizeOf(new float[dim * dim]);
        sumBytes = RamUsageEstimator.sizeOf(new float[dim * (dim + 1) / 2]);
        fullBufferBytes = bufferBytes(BUFFER_ROWS);
    }

    private SecondMomentAccumulator accumulator(int required, List<Completed> completed) {
        return new SecondMomentAccumulator("f", dim, required, (a, sum) -> completed.add(sum), NoopCircuitBreaker.INSTANCE);
    }

    /** Projects to half the dimensions, without Procrustes iterations; flushes of up to {@code 10 x dims} deposit all vectors. */
    private static AsymmetricHashingQuantizer quantizer() {
        return new AsymmetricHashingQuantizer(0.5f, Integer.MAX_VALUE, 2, AsymmetricHashingQuantizer.Method.LEARNED, 0, 10, 42L, null);
    }

    /** Vectors near the subspace {@code planted}. */
    private Flush planted(float[] planted, int count) {
        int rank = planted.length / dim;
        float[] centroid = VectorTestUtils.plantedVectors(random(), dim, rank, 1, planted)[0];
        return new Flush(VectorTestUtils.plantedVectors(random(), dim, rank, count, planted), centroid);
    }

    /** Like {@link #planted}, with some vectors equal to the centroid, which count as deposited rows all the same. */
    private Flush plantedWithCentroids(float[] planted, int count) {
        Flush flush = planted(planted, count);
        for (int i = 0; i < count; i++) {
            if (rarely()) {
                flush.vectors[i] = flush.centroid;
            }
        }
        return flush;
    }

    /** Every vector equal to the centroid: no variance. */
    private Flush ofCentroid(int count) {
        float[] point = VectorTestUtils.randomFloatVector(random(), dim);
        float[][] vectors = new float[count][];
        Arrays.fill(vectors, point);
        return new Flush(vectors, point);
    }

    private Flush ofRandom(int count) {
        float[][] vectors = new float[count][];
        for (int i = 0; i < count; i++) {
            vectors[i] = VectorTestUtils.randomFloatVector(random(), dim);
        }
        return new Flush(vectors, VectorTestUtils.randomFloatVector(random(), dim));
    }

    /** A flush's vectors, and its single cluster's centroid. */
    private record Flush(float[][] vectors, float[] centroid) {
        int size() {
            return vectors.length;
        }

        void addTo(SecondMomentAccumulator accumulator, AsymmetricHashingQuantizer quantizer) {
            try {
                accumulator.add(quantizer, ord -> vectors[ord], vectors.length, ord -> centroid);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        AsymmetricHashingQuantizer.TrainedProjection trainIn(
            SecondMomentAccumulator accumulator,
            AsymmetricHashingQuantizer quantizer,
            CheckedIntFunction<float[], IOException> reads
        ) {
            try {
                return quantizer.trainAccumulating(accumulator, reads, vectors.length, centroid.length, ord -> centroid);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        float[] secondMoment(AsymmetricHashingQuantizer quantizer) {
            try {
                return quantizer.buildSecondMoment(ord -> vectors[ord], vectors.length, ord -> centroid, centroid.length, vectors.length)
                    .secondMoment();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        Optional<Batch> depositIn(SecondMomentAccumulator accumulator, AsymmetricHashingQuantizer quantizer) {
            try {
                return accumulator.deposit(quantizer, ord -> vectors[ord], vectors.length, ord -> centroid);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** The memory of {@code batch} building: its buffer, the transpose of its rows and their matrix. */
    private long buildingBytes(Batch batch) {
        return RamUsageEstimator.sizeOf(batch.rows()) + RamUsageEstimator.sizeOf(new float[batch.size() * dim]) + matrixBytes;
    }

    /** The memory of a buffer of {@code rows} rows. */
    private long bufferBytes(int rows) {
        return RamUsageEstimator.sizeOf(new float[rows * dim]);
    }

    /**
     * Deposits are summed in batches, the last partial, and once they cover the required sample their sum, the second-moment
     * matrix of all their vectors, is handed off once; the sum and buffer are then released.
     */
    public void testHandsOffTheSecondMomentOfAllDepositedVectors() throws IOException {
        AsymmetricHashingQuantizer quantizer = quantizer();
        int required = 2 * BATCH_ROWS + randomIntBetween(1, BATCH_ROWS - 1);
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, quantizer.nDims(dim));
        List<Completed> completed = new ArrayList<>();
        SecondMomentAccumulator accumulator = accumulator(required, completed);

        List<Flush> flushes = new ArrayList<>();
        int flushed = 0;
        while (completed.isEmpty()) {
            Flush flush = plantedWithCentroids(planted, randomIntBetween(20, 200));
            flush.addTo(accumulator, quantizer);
            flushes.add(flush);
            flushed += flush.size();
            assertThat("handed off once the flushes cover the sample", completed.isEmpty(), is(flushed < required));
            if (flushed < BATCH_ROWS) {
                // a buffer that grows with the rows, at least twofold
                long buffer = accumulator.ramBytesUsed() - SHALLOW_BYTES;
                assertThat("buffered, not summed, before a batch", buffer, greaterThanOrEqualTo(bufferBytes(flushed)));
                assertThat(buffer, lessThanOrEqualTo(bufferBytes(Math.min(2 * flushed, BUFFER_ROWS))));
            }
        }
        assertThat("released", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
        assertThat(completed.getFirst().sampleSize(), equalTo(flushed));

        assertSecondMomentOf(flushes, quantizer, completed.getFirst());

        planted(planted, randomIntBetween(1, 200)).addTo(accumulator, quantizer);
        assertThat(completed, hasSize(1));
        assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
    }

    /**
     * Deposits that complete the sample without variance, every vector its centroid, have their sum discarded; a flush that
     * learns W from a full sample itself is not taken. Neither hands off a sum or holds anything.
     */
    public void testHandsOffNoSumWithoutVarianceOrOfAFullSampleFlush() {
        AsymmetricHashingQuantizer quantizer = quantizer();
        boolean noVariance = randomBoolean();
        int required = randomIntBetween(2 * quantizer.nDims(dim), noVariance ? 2 * maxFlushRows : maxFlushRows);
        SecondMomentAccumulator accumulator = new SecondMomentAccumulator(
            "f",
            dim,
            required,
            (a, sum) -> fail("handed off"),
            NoopCircuitBreaker.INSTANCE
        );
        if (noVariance) {
            for (int deposited = 0; deposited < required;) {
                Flush flush = ofCentroid(randomIntBetween(1, Math.min(required - 1, maxFlushRows)));
                flush.addTo(accumulator, quantizer);
                deposited += flush.size();
            }
            assertThat("released", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
            ofRandom(randomIntBetween(1, required - 1)).addTo(accumulator, quantizer);
            assertThat("discarded", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
        } else {
            ofRandom(randomIntBetween(required, 2 * required)).addTo(accumulator, quantizer);
            assertThat("not taken", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
        }
    }

    /**
     * While a batch builds, flushes deposit until the buffer is full, or add matrices, and a failed deposit changes nothing;
     * the batch is then summed, with the rows completing the sample, or dropped if the sample completed or was discarded.
     */
    public void testFlushesContributeWhileABatchBuilds() throws IOException {
        AsymmetricHashingQuantizer quantizer = quantizer();
        List<Completed> completed = new ArrayList<>();
        // flushes that learn their own W add matrices while the batch builds, the others deposit
        boolean matrices = randomBoolean();
        // the first batch, under BATCH_ROWS + maxFlushRows rows, never completes the sample; what follows may
        boolean completes = randomBoolean();
        Flush first = ofRandom(randomIntBetween(BATCH_ROWS / 2, maxFlushRows));
        Flush second = ofRandom(randomIntBetween(BATCH_ROWS / 2, maxFlushRows));
        int required = completes == false ? 4 * BUFFER_ROWS
            : matrices ? first.size() + second.size()
            : randomIntBetween(BATCH_ROWS + maxFlushRows, BATCH_ROWS + BUFFER_ROWS);
        SecondMomentAccumulator accumulator = accumulator(required, completed);
        // a failing deposit, smaller than the sample, reaches the vector read rather than being ignored
        assertThat(maxFlushRows, lessThan(required));
        // a deposit fails before the batch is taken, after zero or one deposits, or while it builds
        int failingFlush = randomIntBetween(0, 2);
        List<Flush> flushes = new ArrayList<>();
        int deposited = 0;
        Optional<Batch> batch = Optional.empty();
        while (batch.isEmpty()) {
            if (flushes.size() == failingFlush) {
                assertFailedDepositChangesNothing(accumulator, quantizer);
            }
            Flush flush = ofRandom(randomIntBetween(1, maxFlushRows));
            batch = flush.depositIn(accumulator, quantizer);
            flushes.add(flush);
            deposited += flush.size();
        }
        assertThat(batch.get().size(), equalTo(deposited));
        // the sum is allocated as the first batch is taken
        long building = SHALLOW_BYTES + sumBytes + buildingBytes(batch.get());
        assertThat(accumulator.ramBytesUsed(), equalTo(building));
        if (failingFlush == 2) {
            assertFailedDepositChangesNothing(accumulator, quantizer);
        }

        int buffered = 0;
        if (matrices) {
            accumulator.addSecondMoment(quantizer, first.secondMoment(quantizer), first.size());
            assertThat(accumulator.ramBytesUsed(), equalTo(building));
            accumulator.addSecondMoment(quantizer, second.secondMoment(quantizer), second.size());
        } else {
            while (buffered < (completes ? required - deposited : BUFFER_ROWS)) {
                Flush flush = ofRandom(randomIntBetween(1, maxFlushRows));
                assertThat("one batch builds at a time", flush.depositIn(accumulator, quantizer), isEmpty());
                buffered = Math.min(buffered + flush.size(), BUFFER_ROWS);
            }
            if (completes == false) {
                assertThat("dropped", ofRandom(randomIntBetween(1, maxFlushRows)).depositIn(accumulator, quantizer), isEmpty());
            }
            assertThat(accumulator.ramBytesUsed() - building, greaterThanOrEqualTo(bufferBytes(buffered)));
            assertThat(accumulator.ramBytesUsed() - building, lessThanOrEqualTo(fullBufferBytes));
        }

        if (matrices && completes) {
            // the added matrices complete the sample while the batch builds: handed off at once, the batch then dropped
            assertThat("handed off without waiting for the batch", completed, hasSize(1));
            assertThat(completed.getFirst().sampleSize(), equalTo(required));
            assertSecondMomentOf(List.of(first, second), quantizer, completed.getFirst());
            accumulator.sum(quantizer, batch.get());
            assertThat("the batch is dropped", completed, hasSize(1));
        } else if (randomBoolean()) {
            // discarded while the batch builds: it is released as its build ends, and nothing is handed off
            accumulator.discard();
            assertThat("the batch building only", accumulator.ramBytesUsed(), equalTo(building - sumBytes));
            accumulator.sum(quantizer, batch.get());
            assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
            assertThat(ofRandom(randomIntBetween(1, maxFlushRows)).depositIn(accumulator, quantizer), isEmpty());
            assertThat(completed, empty());
        } else if (completes) {
            // the rows buffered meanwhile complete the sample: summed by the flush that sums the batch
            accumulator.sum(quantizer, batch.get());
            assertThat("the completing rows are summed too", completed, hasSize(1));
            assertThat(completed.getFirst().sampleSize(), equalTo(deposited + buffered));
        } else {
            // the sample is not complete: the batch and the matrices, or the full buffer less the dropped rows, are summed,
            // and later flushes complete it
            accumulator.sum(quantizer, batch.get());
            assertThat(completed, empty());
            int summed = deposited;
            if (matrices) {
                flushes.add(first);
                flushes.add(second);
                summed += first.size() + second.size();
            } else {
                assertThat("the full buffer is left", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES + sumBytes + fullBufferBytes));
                Optional<Batch> left = ofRandom(randomIntBetween(1, maxFlushRows)).depositIn(accumulator, quantizer);
                assertThat("taken by the next deposit", left.map(Batch::size), isPresentWith(BUFFER_ROWS));
                accumulator.sum(quantizer, left.get());
                assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES + sumBytes));
                // the dropped rows are not counted
                summed += BUFFER_ROWS;
            }
            while (completed.isEmpty()) {
                Flush flush = ofRandom(randomIntBetween(1, maxFlushRows));
                flush.addTo(accumulator, quantizer);
                flushes.add(flush);
                summed += flush.size();
            }
            assertThat(completed, hasSize(1));
            assertThat(completed.getFirst().sampleSize(), equalTo(summed));
            if (matrices) {
                assertSecondMomentOf(flushes, quantizer, completed.getFirst());
            }
        }
        assertThat("released", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
    }

    /** A deposit that fails to read its vectors leaves the accumulator's memory as it was; its rows are never counted. */
    private void assertFailedDepositChangesNothing(SecondMomentAccumulator accumulator, AsymmetricHashingQuantizer quantizer) {
        Flush flush = ofRandom(randomIntBetween(1, maxFlushRows));
        long before = accumulator.ramBytesUsed();
        int failAt = randomIntBetween(0, flush.size() - 1);
        expectThrows(IOException.class, () -> accumulator.deposit(quantizer, ord -> {
            if (ord >= failAt) {
                throw new IOException("failed to read");
            }
            return flush.vectors()[ord];
        }, flush.size(), ord -> flush.centroid()));
        assertThat(accumulator.ramBytesUsed(), equalTo(before));
    }

    /** Concurrent flushes whose samples fit the buffer all deposit, and their sum, of all their rows, is handed off once. */
    public void testConcurrentFlushesHandOffOneSum() {
        AsymmetricHashingQuantizer quantizer = quantizer();
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, quantizer.nDims(dim));
        int threads = randomIntBetween(3, 8);
        // at most BUFFER_ROWS rows in all, so none is dropped and all are summed
        Flush[] flushes = new Flush[threads];
        int flushed = 0;
        for (int i = 0; i < threads; i++) {
            flushes[i] = planted(planted, randomIntBetween(BATCH_ROWS / 8, BUFFER_ROWS / 8));
            flushed += flushes[i].size();
        }
        List<Completed> completed = new CopyOnWriteArrayList<>();
        SecondMomentAccumulator accumulator = accumulator(flushed, completed);
        startInParallel(threads, i -> flushes[i].addTo(accumulator, quantizer));

        assertThat("rows deposited while a batch built are summed by the flush that built it", completed, hasSize(1));
        assertThat(completed.getFirst().sampleSize(), equalTo(flushed));
        assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
    }

    /** The packed sum stays reserved while a merge expands it, including when the merge is one byte short. */
    public void testLearningReservesTheFullMatrixInAdditionToTheSum() {
        // With few projected dimensions, the subspace and rotation alone fit in less than a full matrix.
        int projected = dim / 8;
        long learning = AsymmetricHashingQuantizer.secondMomentLearningBytes(dim, projected);
        assertThat(learning, greaterThan(matrixBytes));
        CircuitBreaker breaker = VectorTestUtils.segmentBuildBreaker(sumBytes + learning);
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            1f,
            projected,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            null,
            breaker
        );
        List<Completed> completed = new ArrayList<>();
        SecondMomentAccumulator accumulator = new SecondMomentAccumulator("f", dim, 2 * dim, (a, sum) -> completed.add(sum), breaker);
        for (int i = 0; i < 2; i++) {
            accumulator.addSecondMoment(quantizer, ofRandom(dim).secondMoment(quantizer), dim);
        }
        try (Completed sum = completed.getFirst()) {
            assertThat(breaker.getUsed(), equalTo(sumBytes));
            breaker.addEstimateBytesAndMaybeBreak(1, "other");
            expectThrows(CircuitBreakingException.class, () -> quantizer.learnedFromSecondMoment(sum, dim));
            breaker.addWithoutBreaking(-1);
            assertThat(breaker.getUsed(), equalTo(sumBytes));
            assertThat(quantizer.learnedFromSecondMoment(sum, dim).trainingSampleSize(), equalTo(2 * dim));
            assertThat(breaker.getUsed(), equalTo(sumBytes));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** The completed sum is the second-moment matrix of all the flushes' vectors, each flush sampling all of them. */
    private void assertSecondMomentOf(List<Flush> flushes, AsymmetricHashingQuantizer quantizer, Completed completed) throws IOException {
        int flushed = flushes.stream().mapToInt(Flush::size).sum();
        float[][] vectors = flushes.stream().flatMap(f -> Arrays.stream(f.vectors())).toArray(float[][]::new);
        float[][] centroids = flushes.stream().flatMap(f -> Stream.generate(f::centroid).limit(f.size())).toArray(float[][]::new);
        float[] expected = quantizer.buildSecondMoment(ord -> vectors[ord], flushed, ord -> centroids[ord], dim, flushed).secondMoment();
        float[] actual = completed.unpack(dim);
        for (int i = 0; i < expected.length; i++) {
            assertThat((double) actual[i], closeTo(expected[i], 1e-5 * flushed));
        }
    }

    /**
     * Deposited batches and added matrices are summed, and a matrix that completes the sample while rows are buffered hands
     * the sum off once, without them.
     */
    public void testMixedFlushesHandOffTheSecondMomentOfAllTheirSamples() {
        AsymmetricHashingQuantizer quantizer = quantizer();
        int required = randomIntBetween(2 * BUFFER_ROWS, 4 * BUFFER_ROWS);
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, quantizer.nDims(dim));
        List<Completed> completed = new ArrayList<>();
        SecondMomentAccumulator accumulator = accumulator(required, completed);
        float[] expected = new float[dim * dim];
        int summed = 0;
        boolean buffered = false;
        // far enough from the sample that no step completes it
        while (summed == 0 || required - summed > BATCH_ROWS + maxFlushRows) {
            Flush flush = plantedWithCentroids(planted, randomIntBetween(1, maxFlushRows));
            float[] secondMoment;
            int rows;
            if (randomBoolean()) {
                Optional<Batch> batch = flush.depositIn(accumulator, quantizer);
                buffered = batch.isEmpty();
                if (batch.isEmpty()) {
                    continue;
                }
                secondMoment = quantizer.secondMoment(batch.get().rows(), batch.get().size(), dim);
                rows = batch.get().size();
                accumulator.sum(quantizer, batch.get());
            } else {
                secondMoment = flush.secondMoment(quantizer);
                rows = flush.size();
                accumulator.addSecondMoment(quantizer, secondMoment, rows);
            }
            ESVectorUtil.linearCombination(1f, secondMoment, expected);
            summed += rows;
            assertThat(completed, empty());
        }
        if (buffered == false) {
            Flush flush = plantedWithCentroids(planted, randomIntBetween(1, Math.min(maxFlushRows, required - summed - 1)));
            assertThat(flush.depositIn(accumulator, quantizer), isEmpty());
        }

        Flush completing = plantedWithCentroids(planted, randomIntBetween(required - summed, required - 1));
        float[] secondMoment = completing.secondMoment(quantizer);
        accumulator.addSecondMoment(quantizer, secondMoment, completing.size());
        ESVectorUtil.linearCombination(1f, secondMoment, expected);
        summed += completing.size();

        assertThat(completed, hasSize(1));
        assertThat("the buffered rows are dropped", completed.getFirst().sampleSize(), equalTo(summed));
        float[] actual = completed.getFirst().unpack(dim);
        for (int i = 0; i < expected.length; i++) {
            assertThat((double) actual[i], closeTo(expected[i], 1e-5 * summed));
        }
        assertThat("released", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
        planted(planted, randomIntBetween(1, maxFlushRows)).addTo(accumulator, quantizer);
        assertThat(completed, hasSize(1));
    }

    /**
     * A flush that learns its own W learns the same W as {@link AsymmetricHashingQuantizer#train}, building its sample once
     * for both, and adds it to the sum rather than buffering it.
     */
    public void testFlushThatLearnsItsOwnWBuildsItsSampleOnce() {
        AsymmetricHashingQuantizer quantizer = quantizer();
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, quantizer.nDims(dim));
        Flush flush = planted(planted, randomIntBetween(2 * quantizer.nDims(dim), maxFlushRows));
        AtomicInteger trainReads = new AtomicInteger();
        AsymmetricHashingQuantizer.TrainedProjection trained;
        try {
            trained = quantizer.train(ord -> {
                trainReads.incrementAndGet();
                return flush.vectors()[ord];
            }, flush.size(), dim, ord -> flush.centroid());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        SecondMomentAccumulator accumulator = accumulator(maxFlushRows + 1, new ArrayList<>());
        AtomicInteger reads = new AtomicInteger();
        AsymmetricHashingQuantizer.TrainedProjection accumulating = flush.trainIn(accumulator, quantizer, ord -> {
            reads.incrementAndGet();
            return flush.vectors()[ord];
        });
        assertThat(reads.get(), equalTo(trainReads.get()));
        assertThat(accumulating.wT(), equalTo(trained.wT()));
        assertThat(accumulating.matrix().retainedEnergy(), equalTo(trained.matrix().retainedEnergy()));
        assertThat(accumulating.matrix().trainingSampleSize(), equalTo(trained.matrix().trainingSampleSize()));
        assertThat("summed, not buffered", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES + sumBytes));
    }

    /** The breaker holds what the accumulator counts as used, and {@code completedBytes} of sums handed off and not closed. */
    private void assertReserved(CircuitBreaker breaker, SecondMomentAccumulator accumulator, long completedBytes) {
        assertThat(breaker.getUsed(), equalTo(accumulator.ramBytesUsed() - SHALLOW_BYTES + completedBytes));
    }

    /**
     * At each step the breaker holds what the accumulator counts as used; a handed-off sum keeps its reservation until
     * closed, and a discarded accumulator releases all of it, a batch building once its build ends.
     */
    public void testReservesWhatItHolds() {
        AsymmetricHashingQuantizer quantizer = quantizer();
        // both outcomes every run, not a random one, so that a sum released at hand-off always fails
        for (boolean discard : new boolean[] { false, true }) {
            CircuitBreaker breaker = VectorTestUtils.segmentBuildBreaker(1024L * 1024 * 1024);
            List<Completed> completed = new ArrayList<>();
            int required = randomIntBetween(BATCH_ROWS, 4 * BUFFER_ROWS);
            SecondMomentAccumulator accumulator = new SecondMomentAccumulator("f", dim, required, (a, sum) -> completed.add(sum), breaker);
            int steps = randomIntBetween(1, 20);
            while (completed.isEmpty() && (discard == false || steps-- > 0)) {
                Flush flush = ofRandom(randomIntBetween(1, maxFlushRows));
                if (randomBoolean()) {
                    Optional<Batch> batch = flush.depositIn(accumulator, quantizer);
                    assertReserved(breaker, accumulator, 0);
                    if (batch.isPresent() && discard && randomBoolean()) {
                        accumulator.discard();
                        assertThat("the batch building", breaker.getUsed(), equalTo(buildingBytes(batch.get())));
                        accumulator.sum(quantizer, batch.get());
                        break;
                    }
                    batch.ifPresent(b -> accumulator.sum(quantizer, b));
                } else {
                    accumulator.addSecondMoment(quantizer, flush.secondMoment(quantizer), flush.size());
                }
                assertReserved(breaker, accumulator, completed.isEmpty() ? 0 : sumBytes);
            }
            if (completed.isEmpty()) {
                accumulator.discard();
            } else {
                assertThat("the completed sum keeps its reservation", breaker.getUsed(), equalTo(sumBytes));
                completed.getFirst().close();
            }
            assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * A refused reservation, of the sum before any build or of anything later, discards the accumulator, releasing all it
     * reserved, without tripping the breaker when the share is what refuses; later flushes add nothing.
     */
    public void testRefusedReservationReleasesEverything() {
        AsymmetricHashingQuantizer quantizer = quantizer();
        List<Completed> completed = new ArrayList<>();
        CircuitBreaker breaker;
        SecondMomentAccumulator accumulator;
        if (randomBoolean()) {
            int first = randomIntBetween(1, maxFlushRows);
            int second = randomIntBetween(1, maxFlushRows);
            int grown = Math.min(BUFFER_ROWS, Math.max(first + second, 2 * first));
            boolean batch = randomBoolean();
            // half the limit fits the buffer, with the old one held while it grows, but not the sum on top of it
            breaker = VectorTestUtils.segmentBuildBreaker(batch ? 2 * (bufferBytes(first) + bufferBytes(grown)) : 2 * sumBytes - 2);
            accumulator = new SecondMomentAccumulator("f", dim, first + second, (a, sum) -> completed.add(sum), breaker);
            if (batch) {
                assertThat(ofRandom(first).depositIn(accumulator, quantizer), isEmpty());
                assertThat("refused as the batch is taken", ofRandom(second).depositIn(accumulator, quantizer), isEmpty());
            } else {
                Flush flush = ofRandom(first);
                accumulator.addSecondMoment(quantizer, flush.secondMoment(quantizer), flush.size());
            }
            assertThat(accumulator.refused(), is(true));
            assertThat(breaker.getTrippedCount(), equalTo(0L));
        } else {
            // less than a first batch building needs, so a reservation is refused before the sample completes
            breaker = VectorTestUtils.segmentBuildBreaker(randomLongBetween(1, sumBytes + bufferBytes(BATCH_ROWS)));
            accumulator = new SecondMomentAccumulator("f", dim, 4 * BUFFER_ROWS, (a, sum) -> completed.add(sum), breaker);
            while (accumulator.refused() == false) {
                Flush flush = ofRandom(randomIntBetween(1, maxFlushRows));
                if (randomBoolean()) {
                    flush.addTo(accumulator, quantizer);
                } else {
                    accumulator.addSecondMoment(quantizer, flush.secondMoment(quantizer), flush.size());
                }
                assertReserved(breaker, accumulator, 0);
            }
        }
        assertThat(completed, empty());
        assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
        assertThat(breaker.getUsed(), equalTo(0L));
        ofRandom(randomIntBetween(1, maxFlushRows)).addTo(accumulator, quantizer);
        assertThat("discarded", breaker.getUsed(), equalTo(0L));
        assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
    }

    /**
     * A flush whose contribution would take the breaker beyond half its limit learns the W
     * {@link AsymmetricHashingQuantizer#train} learns, without tripping the breaker, and the discarded accumulator holds nothing.
     */
    public void testFlushWhoseContributionIsRefusedTrainsAsUsual() throws IOException {
        AsymmetricHashingQuantizer unrestricted = quantizer();
        int nDims = unrestricted.nDims(dim);
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, nDims);
        // too small to learn W from, so it deposits rows, or large enough to, so it adds its matrix
        boolean learns = randomBoolean();
        Flush flush = planted(planted, learns ? randomIntBetween(2 * nDims, maxFlushRows) : randomIntBetween(1, 2 * nDims - 1));
        // more than half the breaker used by others, leaving room for the flush's own training
        long limit = 64L * 1024 * 1024;
        CircuitBreaker breaker = VectorTestUtils.segmentBuildBreaker(limit);
        long others = randomLongBetween(limit / 2 + 1, limit / 2 + 1024 * 1024);
        breaker.addEstimateBytesAndMaybeBreak(others, "others");
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            null,
            breaker
        );
        SecondMomentAccumulator accumulator = new SecondMomentAccumulator(
            "f",
            dim,
            maxFlushRows + 1,
            (a, sum) -> fail("handed off"),
            breaker
        );

        AsymmetricHashingQuantizer.TrainedProjection trained = flush.trainIn(accumulator, quantizer, ord -> flush.vectors()[ord]);
        AsymmetricHashingQuantizer.TrainedProjection expected = unrestricted.train(
            ord -> flush.vectors()[ord],
            flush.size(),
            dim,
            ord -> flush.centroid()
        );
        assertThat(trained.wT(), equalTo(expected.wT()));
        assertThat(trained.learned(), equalTo(learns));
        assertThat(accumulator.refused(), is(true));
        assertThat(breaker.getTrippedCount(), equalTo(0L));
        assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
        assertThat(breaker.getUsed(), equalTo(others));
    }

    /**
     * A flush that learns its own W reserves the sum before its training, so half the breaker's limit need only fit the sum
     * while the whole limit fits both: it starts the sum and learns the W {@link AsymmetricHashingQuantizer#train} learns.
     */
    public void testFlushThatLearnsItsOwnWReservesTheSumBeforeItsTraining() {
        AsymmetricHashingQuantizer unrestricted = quantizer();
        int nDims = unrestricted.nDims(dim);
        Flush flush = planted(VectorTestUtils.plantedSubspace(random(), dim, nDims), randomIntBetween(2 * nDims, maxFlushRows));
        long training = AsymmetricHashingQuantizer.trainingBytes(flush.size(), dim, nDims, unrestricted.trainingSize(flush.size(), dim), 0);
        // half the limit fits the sum but not the training on top of it, the whole limit both
        CircuitBreaker breaker = VectorTestUtils.segmentBuildBreaker(2 * (sumBytes + training) - 2);
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            null,
            breaker
        );
        SecondMomentAccumulator accumulator = new SecondMomentAccumulator(
            "f",
            dim,
            maxFlushRows + 1,
            (a, sum) -> fail("handed off"),
            breaker
        );

        AsymmetricHashingQuantizer.TrainedProjection trained = flush.trainIn(accumulator, quantizer, ord -> flush.vectors()[ord]);
        AsymmetricHashingQuantizer.TrainedProjection expected;
        try {
            expected = unrestricted.train(ord -> flush.vectors()[ord], flush.size(), dim, ord -> flush.centroid());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        assertThat(trained.wT(), equalTo(expected.wT()));
        assertThat(accumulator.refused(), is(false));
        assertThat(breaker.getTrippedCount(), equalTo(0L));
        assertThat("the sum is started", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES + sumBytes));
        assertThat(breaker.getUsed(), equalTo(sumBytes));
    }

    public void testFlushTrainingRefusedForTheSumDiscardsTheSum() {
        AsymmetricHashingQuantizer unrestricted = quantizer();
        int nDims = unrestricted.nDims(dim);
        Flush flush = planted(VectorTestUtils.plantedSubspace(random(), dim, nDims), randomIntBetween(2 * nDims, maxFlushRows));
        long training = AsymmetricHashingQuantizer.trainingBytes(flush.size(), dim, nDims, unrestricted.trainingSize(flush.size(), dim), 0);
        assertThat("the training holds the second-moment matrix, so outweighs the sum", training, greaterThan(sumBytes));
        // half the limit fits the sum, the whole limit the training but not both
        CircuitBreaker breaker = VectorTestUtils.segmentBuildBreaker(sumBytes + training - 1);
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            null,
            breaker
        );
        SecondMomentAccumulator accumulator = new SecondMomentAccumulator(
            "f",
            dim,
            maxFlushRows + 1,
            (a, sum) -> fail("handed off"),
            breaker
        );
        AsymmetricHashingQuantizer.TrainedProjection expected;
        try {
            expected = unrestricted.train(ord -> flush.vectors()[ord], flush.size(), dim, ord -> flush.centroid());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        for (int i = 0; i < 2; i++) {
            AsymmetricHashingQuantizer.TrainedProjection trained = flush.trainIn(accumulator, quantizer, ord -> flush.vectors()[ord]);
            assertThat(trained.wT(), equalTo(expected.wT()));
            assertThat(accumulator.refused(), is(true));
            assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
            assertThat(breaker.getUsed(), equalTo(0L));
            assertThat("only the first flush's training is refused", breaker.getTrippedCount(), equalTo(1L));
        }
    }
}
