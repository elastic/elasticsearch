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
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.ash.SecondMomentAccumulator.Batch;
import org.elasticsearch.index.codec.vectors.ash.SecondMomentAccumulator.Completed;
import org.elasticsearch.simdvec.ESVectorUtil;
import org.elasticsearch.test.ESTestCase;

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

    private static final int DIM = 32;
    /** The most rows a flush deposits: {@code trainingFactor x DIM}. */
    private static final int MAX_FLUSH_ROWS = 10 * DIM;
    private static final long SHALLOW_BYTES = RamUsageEstimator.shallowSizeOfInstance(SecondMomentAccumulator.class);
    private static final long SUM_BYTES = RamUsageEstimator.sizeOf(new float[DIM * DIM]);
    private static final long BUFFER_BYTES = RamUsageEstimator.sizeOf(new float[BUFFER_ROWS * DIM]);

    private static SecondMomentAccumulator accumulator(int required, List<Completed> completed) {
        return new SecondMomentAccumulator("f", DIM, required, (a, sum) -> completed.add(sum), NoopCircuitBreaker.INSTANCE);
    }

    /** Projects to half the dimensions, without Procrustes iterations; flushes of up to {@code 10 x dims} deposit all vectors. */
    private static AsymmetricHashingQuantizer quantizer() {
        return new AsymmetricHashingQuantizer(0.5f, Integer.MAX_VALUE, 2, AsymmetricHashingQuantizer.Method.LEARNED, 0, 10, 42L, null);
    }

    /** A flush's vectors, and its single cluster's centroid. */
    private record Flush(float[][] vectors, float[] centroid) {
        /** Vectors near the subspace {@code planted}. */
        static Flush planted(float[] planted, int count) {
            int rank = planted.length / DIM;
            float[] centroid = VectorTestUtils.plantedVectors(random(), DIM, rank, 1, planted)[0];
            return new Flush(VectorTestUtils.plantedVectors(random(), DIM, rank, count, planted), centroid);
        }

        /** Like {@link #planted}, with some vectors equal to the centroid, which count as deposited rows all the same. */
        static Flush plantedWithCentroids(float[] planted, int count) {
            Flush flush = planted(planted, count);
            for (int i = 0; i < count; i++) {
                if (rarely()) {
                    flush.vectors[i] = flush.centroid;
                }
            }
            return flush;
        }

        /** Every vector equal to the centroid: no variance. */
        static Flush ofCentroid(int count) {
            float[] point = VectorTestUtils.randomFloatVector(random(), DIM);
            float[][] vectors = new float[count][];
            Arrays.fill(vectors, point);
            return new Flush(vectors, point);
        }

        static Flush ofRandom(int count) {
            float[][] vectors = new float[count][];
            for (int i = 0; i < count; i++) {
                vectors[i] = VectorTestUtils.randomFloatVector(random(), DIM);
            }
            return new Flush(vectors, VectorTestUtils.randomFloatVector(random(), DIM));
        }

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
                return quantizer.trainAccumulating(accumulator, reads, vectors.length, DIM, ord -> centroid);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        float[] secondMoment(AsymmetricHashingQuantizer quantizer) {
            try {
                return quantizer.buildSecondMoment(ord -> vectors[ord], vectors.length, ord -> centroid, DIM, vectors.length)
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
    private static long buildingBytes(Batch batch) {
        return RamUsageEstimator.sizeOf(batch.rows()) + RamUsageEstimator.sizeOf(new float[batch.size() * DIM]) + SUM_BYTES;
    }

    /** The memory of a buffer of {@code rows} rows. */
    private static long bufferBytes(int rows) {
        return RamUsageEstimator.sizeOf(new float[rows * DIM]);
    }

    /**
     * Deposits are summed in batches, the last partial, and once they cover the required sample their sum, the second-moment
     * matrix of all their vectors, is handed off once; the sum and buffer are then released.
     */
    public void testHandsOffTheSecondMomentOfAllDepositedVectors() throws IOException {
        AsymmetricHashingQuantizer quantizer = quantizer();
        int required = 2 * BATCH_ROWS + randomIntBetween(1, BATCH_ROWS - 1);
        float[] planted = VectorTestUtils.plantedSubspace(random(), DIM, quantizer.nDims(DIM));
        List<Completed> completed = new ArrayList<>();
        SecondMomentAccumulator accumulator = accumulator(required, completed);

        List<Flush> flushes = new ArrayList<>();
        int flushed = 0;
        while (completed.isEmpty()) {
            Flush flush = Flush.plantedWithCentroids(planted, randomIntBetween(20, 200));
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

        Flush.planted(planted, randomIntBetween(1, 200)).addTo(accumulator, quantizer);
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
        int required = randomIntBetween(2 * quantizer.nDims(DIM), noVariance ? 2 * MAX_FLUSH_ROWS : MAX_FLUSH_ROWS);
        SecondMomentAccumulator accumulator = new SecondMomentAccumulator(
            "f",
            DIM,
            required,
            (a, sum) -> fail("handed off"),
            NoopCircuitBreaker.INSTANCE
        );
        if (noVariance) {
            for (int deposited = 0; deposited < required;) {
                Flush flush = Flush.ofCentroid(randomIntBetween(1, Math.min(required - 1, MAX_FLUSH_ROWS)));
                flush.addTo(accumulator, quantizer);
                deposited += flush.size();
            }
            assertThat("released", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
            Flush.ofRandom(randomIntBetween(1, required - 1)).addTo(accumulator, quantizer);
            assertThat("discarded", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
        } else {
            Flush.ofRandom(randomIntBetween(required, 2 * required)).addTo(accumulator, quantizer);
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
        // the first batch, under BATCH_ROWS + MAX_FLUSH_ROWS rows, never completes the sample; what follows may
        boolean completes = randomBoolean();
        Flush first = Flush.ofRandom(randomIntBetween(BATCH_ROWS / 2, MAX_FLUSH_ROWS));
        Flush second = Flush.ofRandom(randomIntBetween(BATCH_ROWS / 2, MAX_FLUSH_ROWS));
        int required = completes == false ? 4 * BUFFER_ROWS
            : matrices ? first.size() + second.size()
            : randomIntBetween(BATCH_ROWS + MAX_FLUSH_ROWS, BATCH_ROWS + BUFFER_ROWS);
        SecondMomentAccumulator accumulator = accumulator(required, completed);
        // a failing deposit, smaller than the sample, reaches the vector read rather than being ignored
        assertThat(MAX_FLUSH_ROWS, lessThan(required));
        // a deposit fails before the batch is taken, after zero or one deposits, or while it builds
        int failingFlush = randomIntBetween(0, 2);
        List<Flush> flushes = new ArrayList<>();
        int deposited = 0;
        Optional<Batch> batch = Optional.empty();
        while (batch.isEmpty()) {
            if (flushes.size() == failingFlush) {
                assertFailedDepositChangesNothing(accumulator, quantizer);
            }
            Flush flush = Flush.ofRandom(randomIntBetween(1, MAX_FLUSH_ROWS));
            batch = flush.depositIn(accumulator, quantizer);
            flushes.add(flush);
            deposited += flush.size();
        }
        assertThat(batch.get().size(), equalTo(deposited));
        // the sum is allocated as the first batch is taken
        long building = SHALLOW_BYTES + SUM_BYTES + buildingBytes(batch.get());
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
                Flush flush = Flush.ofRandom(randomIntBetween(1, MAX_FLUSH_ROWS));
                assertThat("one batch builds at a time", flush.depositIn(accumulator, quantizer), isEmpty());
                buffered = Math.min(buffered + flush.size(), BUFFER_ROWS);
            }
            if (completes == false) {
                assertThat("dropped", Flush.ofRandom(randomIntBetween(1, MAX_FLUSH_ROWS)).depositIn(accumulator, quantizer), isEmpty());
            }
            assertThat(accumulator.ramBytesUsed() - building, greaterThanOrEqualTo(bufferBytes(buffered)));
            assertThat(accumulator.ramBytesUsed() - building, lessThanOrEqualTo(BUFFER_BYTES));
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
            assertThat("the batch building only", accumulator.ramBytesUsed(), equalTo(building - SUM_BYTES));
            accumulator.sum(quantizer, batch.get());
            assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
            assertThat(Flush.ofRandom(randomIntBetween(1, MAX_FLUSH_ROWS)).depositIn(accumulator, quantizer), isEmpty());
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
                assertThat("the full buffer is left", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES + SUM_BYTES + BUFFER_BYTES));
                Optional<Batch> left = Flush.ofRandom(randomIntBetween(1, MAX_FLUSH_ROWS)).depositIn(accumulator, quantizer);
                assertThat("taken by the next deposit", left.map(Batch::size), isPresentWith(BUFFER_ROWS));
                accumulator.sum(quantizer, left.get());
                assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES + SUM_BYTES));
                // the dropped rows are not counted
                summed += BUFFER_ROWS;
            }
            while (completed.isEmpty()) {
                Flush flush = Flush.ofRandom(randomIntBetween(1, MAX_FLUSH_ROWS));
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
    private static void assertFailedDepositChangesNothing(SecondMomentAccumulator accumulator, AsymmetricHashingQuantizer quantizer) {
        Flush flush = Flush.ofRandom(randomIntBetween(1, MAX_FLUSH_ROWS));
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
        float[] planted = VectorTestUtils.plantedSubspace(random(), DIM, quantizer.nDims(DIM));
        int threads = randomIntBetween(3, 8);
        // at most BUFFER_ROWS rows in all, so none is dropped and all are summed
        Flush[] flushes = new Flush[threads];
        int flushed = 0;
        for (int i = 0; i < threads; i++) {
            flushes[i] = Flush.planted(planted, randomIntBetween(BATCH_ROWS / 8, BUFFER_ROWS / 8));
            flushed += flushes[i].size();
        }
        List<Completed> completed = new CopyOnWriteArrayList<>();
        SecondMomentAccumulator accumulator = accumulator(flushed, completed);
        startInParallel(threads, i -> flushes[i].addTo(accumulator, quantizer));

        assertThat("rows deposited while a batch built are summed by the flush that built it", completed, hasSize(1));
        assertThat(completed.getFirst().sampleSize(), equalTo(flushed));
        assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
    }

    /** The completed sum is the second-moment matrix of all the flushes' vectors, each flush sampling all of them. */
    private static void assertSecondMomentOf(List<Flush> flushes, AsymmetricHashingQuantizer quantizer, Completed completed)
        throws IOException {
        int flushed = flushes.stream().mapToInt(Flush::size).sum();
        float[][] vectors = flushes.stream().flatMap(f -> Arrays.stream(f.vectors())).toArray(float[][]::new);
        float[][] centroids = flushes.stream().flatMap(f -> Stream.generate(f::centroid).limit(f.size())).toArray(float[][]::new);
        float[] expected = quantizer.buildSecondMoment(ord -> vectors[ord], flushed, ord -> centroids[ord], DIM, flushed).secondMoment();
        float[] actual = completed.secondMoment();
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
        float[] planted = VectorTestUtils.plantedSubspace(random(), DIM, quantizer.nDims(DIM));
        List<Completed> completed = new ArrayList<>();
        SecondMomentAccumulator accumulator = accumulator(required, completed);
        float[] expected = new float[DIM * DIM];
        int summed = 0;
        boolean buffered = false;
        // far enough from the sample that no step completes it
        while (summed == 0 || required - summed > BATCH_ROWS + MAX_FLUSH_ROWS) {
            Flush flush = Flush.plantedWithCentroids(planted, randomIntBetween(1, MAX_FLUSH_ROWS));
            float[] secondMoment;
            int rows;
            if (randomBoolean()) {
                Optional<Batch> batch = flush.depositIn(accumulator, quantizer);
                buffered = batch.isEmpty();
                if (batch.isEmpty()) {
                    continue;
                }
                secondMoment = quantizer.secondMoment(batch.get().rows(), batch.get().size(), DIM);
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
            Flush flush = Flush.plantedWithCentroids(planted, randomIntBetween(1, Math.min(MAX_FLUSH_ROWS, required - summed - 1)));
            assertThat(flush.depositIn(accumulator, quantizer), isEmpty());
        }

        Flush completing = Flush.plantedWithCentroids(planted, randomIntBetween(required - summed, required - 1));
        float[] secondMoment = completing.secondMoment(quantizer);
        accumulator.addSecondMoment(quantizer, secondMoment, completing.size());
        ESVectorUtil.linearCombination(1f, secondMoment, expected);
        summed += completing.size();

        assertThat(completed, hasSize(1));
        assertThat("the buffered rows are dropped", completed.getFirst().sampleSize(), equalTo(summed));
        for (int i = 0; i < expected.length; i++) {
            assertThat((double) completed.getFirst().secondMoment()[i], closeTo(expected[i], 1e-5 * summed));
        }
        assertThat("released", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
        Flush.planted(planted, randomIntBetween(1, MAX_FLUSH_ROWS)).addTo(accumulator, quantizer);
        assertThat(completed, hasSize(1));
    }

    /**
     * A flush that learns its own W learns the same W as {@link AsymmetricHashingQuantizer#train}, building its sample once
     * for both, and adds it to the sum rather than buffering it.
     */
    public void testFlushThatLearnsItsOwnWBuildsItsSampleOnce() {
        AsymmetricHashingQuantizer quantizer = quantizer();
        float[] planted = VectorTestUtils.plantedSubspace(random(), DIM, quantizer.nDims(DIM));
        Flush flush = Flush.planted(planted, randomIntBetween(2 * quantizer.nDims(DIM), MAX_FLUSH_ROWS));
        AtomicInteger trainReads = new AtomicInteger();
        AsymmetricHashingQuantizer.TrainedProjection trained;
        try {
            trained = quantizer.train(ord -> {
                trainReads.incrementAndGet();
                return flush.vectors()[ord];
            }, flush.size(), DIM, ord -> flush.centroid());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        SecondMomentAccumulator accumulator = accumulator(MAX_FLUSH_ROWS + 1, new ArrayList<>());
        AtomicInteger reads = new AtomicInteger();
        AsymmetricHashingQuantizer.TrainedProjection accumulating = flush.trainIn(accumulator, quantizer, ord -> {
            reads.incrementAndGet();
            return flush.vectors()[ord];
        });
        assertThat(reads.get(), equalTo(trainReads.get()));
        assertThat(accumulating.wT(), equalTo(trained.wT()));
        assertThat(accumulating.matrix().retainedEnergy(), equalTo(trained.matrix().retainedEnergy()));
        assertThat(accumulating.matrix().trainingSampleSize(), equalTo(trained.matrix().trainingSampleSize()));
        assertThat("summed, not buffered", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES + SUM_BYTES));
    }

    /** The breaker holds what the accumulator counts as used, and {@code completedBytes} of sums handed off and not closed. */
    private static void assertReserved(CircuitBreaker breaker, SecondMomentAccumulator accumulator, long completedBytes) {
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
            SecondMomentAccumulator accumulator = new SecondMomentAccumulator("f", DIM, required, (a, sum) -> completed.add(sum), breaker);
            int steps = randomIntBetween(1, 20);
            while (completed.isEmpty() && (discard == false || steps-- > 0)) {
                Flush flush = Flush.ofRandom(randomIntBetween(1, MAX_FLUSH_ROWS));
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
                assertReserved(breaker, accumulator, completed.isEmpty() ? 0 : SUM_BYTES);
            }
            if (completed.isEmpty()) {
                accumulator.discard();
            } else {
                assertThat("the completed sum keeps its reservation", breaker.getUsed(), equalTo(SUM_BYTES));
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
            int first = randomIntBetween(1, MAX_FLUSH_ROWS);
            int second = randomIntBetween(1, MAX_FLUSH_ROWS);
            int grown = Math.min(BUFFER_ROWS, Math.max(first + second, 2 * first));
            boolean batch = randomBoolean();
            // half the limit fits the buffer, with the old one held while it grows, but not the sum on top of it
            breaker = VectorTestUtils.segmentBuildBreaker(batch ? 2 * (bufferBytes(first) + bufferBytes(grown)) : 2 * SUM_BYTES - 2);
            accumulator = new SecondMomentAccumulator("f", DIM, first + second, (a, sum) -> completed.add(sum), breaker);
            if (batch) {
                assertThat(Flush.ofRandom(first).depositIn(accumulator, quantizer), isEmpty());
                assertThat("refused as the batch is taken", Flush.ofRandom(second).depositIn(accumulator, quantizer), isEmpty());
            } else {
                Flush flush = Flush.ofRandom(first);
                accumulator.addSecondMoment(quantizer, flush.secondMoment(quantizer), flush.size());
            }
            assertThat(accumulator.refused(), is(true));
            assertThat(breaker.getTrippedCount(), equalTo(0L));
        } else {
            // less than a first batch building needs, so a reservation is refused before the sample completes
            breaker = VectorTestUtils.segmentBuildBreaker(randomLongBetween(1, SUM_BYTES + bufferBytes(BATCH_ROWS)));
            accumulator = new SecondMomentAccumulator("f", DIM, 4 * BUFFER_ROWS, (a, sum) -> completed.add(sum), breaker);
            while (accumulator.refused() == false) {
                Flush flush = Flush.ofRandom(randomIntBetween(1, MAX_FLUSH_ROWS));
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
        Flush.ofRandom(randomIntBetween(1, MAX_FLUSH_ROWS)).addTo(accumulator, quantizer);
        assertThat("discarded", breaker.getUsed(), equalTo(0L));
        assertThat(accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES));
    }

    /**
     * A flush whose contribution would take the breaker beyond half its limit learns the W
     * {@link AsymmetricHashingQuantizer#train} learns, without tripping the breaker, and the discarded accumulator holds nothing.
     */
    public void testFlushWhoseContributionIsRefusedTrainsAsUsual() throws IOException {
        AsymmetricHashingQuantizer unrestricted = quantizer();
        int nDims = unrestricted.nDims(DIM);
        float[] planted = VectorTestUtils.plantedSubspace(random(), DIM, nDims);
        // too small to learn W from, so it deposits rows, or large enough to, so it adds its matrix
        boolean learns = randomBoolean();
        Flush flush = Flush.planted(planted, learns ? randomIntBetween(2 * nDims, MAX_FLUSH_ROWS) : randomIntBetween(1, 2 * nDims - 1));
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
            DIM,
            MAX_FLUSH_ROWS + 1,
            (a, sum) -> fail("handed off"),
            breaker
        );

        AsymmetricHashingQuantizer.TrainedProjection trained = flush.trainIn(accumulator, quantizer, ord -> flush.vectors()[ord]);
        AsymmetricHashingQuantizer.TrainedProjection expected = unrestricted.train(
            ord -> flush.vectors()[ord],
            flush.size(),
            DIM,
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
        int nDims = unrestricted.nDims(DIM);
        Flush flush = Flush.planted(VectorTestUtils.plantedSubspace(random(), DIM, nDims), randomIntBetween(2 * nDims, MAX_FLUSH_ROWS));
        long training = AsymmetricHashingQuantizer.trainingBytes(flush.size(), DIM, nDims, unrestricted.trainingSize(flush.size(), DIM), 0);
        // half the limit fits the sum but not the training on top of it, the whole limit both
        CircuitBreaker breaker = VectorTestUtils.segmentBuildBreaker(2 * (SUM_BYTES + training) - 2);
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
            DIM,
            MAX_FLUSH_ROWS + 1,
            (a, sum) -> fail("handed off"),
            breaker
        );

        AsymmetricHashingQuantizer.TrainedProjection trained = flush.trainIn(accumulator, quantizer, ord -> flush.vectors()[ord]);
        AsymmetricHashingQuantizer.TrainedProjection expected;
        try {
            expected = unrestricted.train(ord -> flush.vectors()[ord], flush.size(), DIM, ord -> flush.centroid());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        assertThat(trained.wT(), equalTo(expected.wT()));
        assertThat(accumulator.refused(), is(false));
        assertThat(breaker.getTrippedCount(), equalTo(0L));
        assertThat("the sum is started", accumulator.ramBytesUsed(), equalTo(SHALLOW_BYTES + SUM_BYTES));
        assertThat(breaker.getUsed(), equalTo(SUM_BYTES));
    }

    public void testFlushTrainingRefusedForTheSumDiscardsTheSum() {
        AsymmetricHashingQuantizer unrestricted = quantizer();
        int nDims = unrestricted.nDims(DIM);
        Flush flush = Flush.planted(VectorTestUtils.plantedSubspace(random(), DIM, nDims), randomIntBetween(2 * nDims, MAX_FLUSH_ROWS));
        long training = AsymmetricHashingQuantizer.trainingBytes(flush.size(), DIM, nDims, unrestricted.trainingSize(flush.size(), DIM), 0);
        assertThat("the training holds the second-moment matrix, so outweighs the sum", training, greaterThan(SUM_BYTES));
        // half the limit fits the sum, the whole limit the training but not both
        CircuitBreaker breaker = VectorTestUtils.segmentBuildBreaker(SUM_BYTES + training - 1);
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
            DIM,
            MAX_FLUSH_ROWS + 1,
            (a, sum) -> fail("handed off"),
            breaker
        );
        AsymmetricHashingQuantizer.TrainedProjection expected;
        try {
            expected = unrestricted.train(ord -> flush.vectors()[ord], flush.size(), DIM, ord -> flush.centroid());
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
