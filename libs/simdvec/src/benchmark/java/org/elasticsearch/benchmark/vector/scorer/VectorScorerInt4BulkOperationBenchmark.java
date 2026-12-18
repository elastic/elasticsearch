/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.benchmark.vector.scorer;

import org.apache.lucene.store.Directory;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.benchmark.vector.VectorizationInfo;
import org.elasticsearch.simdvec.BulkMask;
import org.elasticsearch.simdvec.SimdVecLibrary;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.elasticsearch.simdvec.Int4TestUtils.packNibbles;
import static org.elasticsearch.simdvec.internal.vectorization.VectorScorerTestUtils.randomInt4Bytes;

/**
 * Bare-bones bulk operation benchmark for int4 packed-nibble vector dot product.
 * Dispatches directly to the native BULK / BULK_SPARSE / BULK_MASKED implementations
 * via {@link SimdVecLibrary}, bypassing the Lucene scorer / corrective-terms
 * infrastructure so the inner SIMD kernel cost is the dominant signal:
 * <ul>
 *   <li>{@code scoreBulk} — contiguous slice (sequential by construction)</li>
 *   <li>{@code scoreBulkSparse} — scattered access via pre-resolved address array</li>
 *   <li>{@code scoreBulkMasked} — the {@code selected} vectors of each block of 32, via a bit mask</li>
 * </ul>
 * {@code scoreSequential} and {@code scoreRandom} are single-pair controls.
 * <p>
 * Run with: {@code ./gradlew -p benchmarks run --args 'VectorScorerInt4BulkOperationBenchmark'}
 */
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector" })
@Warmup(iterations = 3, time = 3)
@Measurement(iterations = 5, time = 3)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class VectorScorerInt4BulkOperationBenchmark {

    static {
        BenchmarkLogging.configure();
        VectorizationInfo.printOnce();
    }

    @Param({ "1024" })
    public int dims;

    // dims=1024 -> packed_len = 512 bytes per vector. Cache overflow points:
    // c8a (Zen 5): L1=48KB, L2=1MB, L3=16MB
    // c8i (SPR/GR): L1=48KB, L2=2MB, L3>=8MB
    // 128 vectors = 64KB: overflows L1 on Zen 5, fits in L2
    // 2500 vectors = 1.25MB: overflows L2 on Zen 5, fits in L3
    // 130000 vectors = ~63MB: overflows L3 on both
    @Param({ "128", "2500", "130000" })
    public int numVectors;

    @Param({ "32", "64", "256", "1024" })
    public int bulkSize;

    // vectors selected in each block of 32 by scoreBulkMasked
    @Param({ "32", "29", "3" })
    public int selected;

    private Arena arena;

    // packed dataset: numVectors * (dims/2) bytes laid out contiguously in native memory
    private MemorySegment dataset;
    // unpacked query: dims bytes (high nibbles in [0..dims/2), low nibbles in [dims/2..dims))
    private MemorySegment query;
    // sequential ids and shuffled ordinals
    private int[] ids;
    private int[] ordinals;
    // one mask per block of 32 consecutive vectors
    private int[] masks;
    private int numVectorsToScore;
    private int packedLen;
    private long datasetAddress;
    // native scratch for bulk_sparse (int64 addresses)
    private MemorySegment addressesSeg;
    private MemorySegment resultsSeg;
    // Java-side results, returned to prevent dead-code elimination
    private float[] scores;

    static final class VectorData extends VectorScorerBulkBenchmark.VectorData {
        private final byte[][] packedVectors;
        private final byte[] queryUnpacked;
        private final long maskSeed;

        VectorData(int dims, int numVectors, int numVectorsToScore, Random random) {
            super(numVectors, numVectorsToScore, random, DataAccessPattern.RANDOM);
            packedVectors = new byte[numVectors][];
            for (int v = 0; v < numVectors; v++) {
                byte[] unpacked = new byte[dims];
                randomInt4Bytes(random, unpacked);
                packedVectors[v] = packNibbles(unpacked);
            }
            queryUnpacked = new byte[dims];
            randomInt4Bytes(random, queryUnpacked);
            maskSeed = random.nextLong();
        }

        @Override
        void writeVectorData(Directory directory) throws IOException {
            // not directory-backed
        }
    }

    @Setup
    public void setup() {
        setup(new VectorData(dims, numVectors, Math.min(numVectors, 20_000), ThreadLocalRandom.current()));
    }

    void setup(VectorData vectorData) {
        arena = Arena.ofConfined();
        numVectorsToScore = vectorData.numVectorsToScore;
        packedLen = dims / 2;

        dataset = arena.allocate((long) numVectors * packedLen);
        for (int v = 0; v < numVectors; v++) {
            MemorySegment.copy(vectorData.packedVectors[v], 0, dataset, ValueLayout.JAVA_BYTE, (long) v * packedLen, packedLen);
        }
        datasetAddress = dataset.address();

        query = arena.allocate(dims);
        MemorySegment.copy(vectorData.queryUnpacked, 0, query, ValueLayout.JAVA_BYTE, 0L, dims);

        ids = IntStream.range(0, numVectors).toArray();
        ordinals = vectorData.ordinals;
        masks = BenchmarkUtils.generateBlockMasks(numVectorsToScore, selected, new Random(vectorData.maskSeed));

        addressesSeg = arena.allocate((long) bulkSize * Long.BYTES, Long.BYTES);
        resultsSeg = arena.allocate((long) bulkSize * Float.BYTES, Float.BYTES);
        scores = new float[bulkSize];
    }

    @TearDown
    public void teardown() {
        arena.close();
    }

    /** Single-pair scoring, sequential ids (control). */
    @Benchmark
    public float[] scoreSequential() {
        int v = 0;
        while (v < numVectorsToScore) {
            for (int i = 0; i < bulkSize && v < numVectorsToScore; i++, v++) {
                MemorySegment vec = dataset.asSlice((long) ids[v] * packedLen, packedLen);
                scores[i] = VEC_LIBRARY.dotProductI4(vec, query, packedLen);
            }
        }
        return scores;
    }

    /** Single-pair scoring, shuffled ordinals (control). */
    @Benchmark
    public float[] scoreRandom() {
        int v = 0;
        while (v < numVectorsToScore) {
            for (int i = 0; i < bulkSize && v < numVectorsToScore; i++, v++) {
                MemorySegment vec = dataset.asSlice((long) ordinals[v] * packedLen, packedLen);
                scores[i] = VEC_LIBRARY.dotProductI4(vec, query, packedLen);
            }
        }
        return scores;
    }

    /** BULK: contiguous slice — sequential by construction. */
    @Benchmark
    public float[] scoreBulk() {
        for (int i = 0; i < numVectorsToScore; i += bulkSize) {
            int count = Math.min(bulkSize, numVectorsToScore - i);
            MemorySegment slice = dataset.asSlice((long) i * packedLen, (long) count * packedLen);
            VEC_LIBRARY.dotProductI4Bulk(slice, query, packedLen, count, resultsSeg);
        }
        MemorySegment.copy(resultsSeg, ValueLayout.JAVA_FLOAT, 0L, scores, 0, scores.length);
        return scores;
    }

    /** BULK_SPARSE: scattered access driven by a pre-resolved address array. */
    @Benchmark
    public float[] scoreBulkSparse() {
        for (int i = 0; i < numVectorsToScore; i += bulkSize) {
            int count = Math.min(bulkSize, numVectorsToScore - i);
            for (int j = 0; j < count; j++) {
                long addr = datasetAddress + (long) ordinals[i + j] * packedLen;
                addressesSeg.set(ValueLayout.JAVA_LONG, (long) j * Long.BYTES, addr);
            }
            VEC_LIBRARY.dotProductI4BulkSparse(addressesSeg, query, packedLen, count, resultsSeg);
        }
        MemorySegment.copy(resultsSeg, ValueLayout.JAVA_FLOAT, 0L, scores, 0, scores.length);
        return scores;
    }

    /** BULK_MASKED: in each block of 32 consecutive vectors, only those selected by the block's mask. */
    @Benchmark
    public float[] scoreBulkMasked() {
        for (int b = 0; b < masks.length; b++) {
            int start = b * Integer.SIZE;
            int count = Math.min(Integer.SIZE, numVectorsToScore - start);
            MemorySegment block = dataset.asSlice((long) start * packedLen, (long) count * packedLen);
            VEC_LIBRARY.dotProductI4BulkMasked(block, query, packedLen, packedLen, masks[b], count, resultsSeg);
        }
        MemorySegment.copy(resultsSeg, ValueLayout.JAVA_FLOAT, 0L, scores, 0, scores.length);
        return scores;
    }

    /** Test-only: what {@link #scoreBulkMasked} returns, by single-pair scoring. */
    float[] scoreSingleMasked() {
        for (int b = 0; b < masks.length; b++) {
            for (int m = masks[b]; m != 0; m = BulkMask.deselectFirst(m)) {
                int slot = BulkMask.first(m);
                MemorySegment vec = dataset.asSlice((long) (b * Integer.SIZE + slot) * packedLen, packedLen);
                scores[slot] = VEC_LIBRARY.dotProductI4(vec, query, packedLen);
            }
        }
        return scores;
    }

    private static final SimdVecLibrary VEC_LIBRARY = SimdVecLibrary.instance().orElseThrow();
}
