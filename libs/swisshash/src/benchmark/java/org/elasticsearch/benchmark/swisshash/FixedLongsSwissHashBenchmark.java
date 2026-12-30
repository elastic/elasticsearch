/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.swisshash;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.swisshash.BytesRefSwissHash;
import org.elasticsearch.swisshash.FixedLongsSwissHash;
import org.elasticsearch.swisshash.SwissHashFactory;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Benchmarks {@link FixedLongsSwissHash} against the previous {@code PackedValuesBlockHash}
 * {@code FixedWidthBatchWork -> BytesRefSwissHash} path across both ClickBench hit-heavy (DRAM-sized)
 * and insert-heavy (unique) modes.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector", "-Xms4g", "-Xmx4g" })
@State(Scope.Thread)
public class FixedLongsSwissHashBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int BATCH = 128;
    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());

    private static final PartitionedHashTable.PartitionSplitter NOOP_SPLITTER = new PartitionedHashTable.PartitionSplitter() {
        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {}

        @Override
        public void release(CircuitBreaker breaker) {}
    };

    @Param(
        {
            "q36_4int_hit_heavy",
            "q36_4int_unique",
            "3int_1long",
            "2long_1int",
            "2long_double_raw",
            "nullable_3word",
            "long_long",
            "int_int",
            "mv_page" }
    )
    String shape;

    int rows;
    int wordCount;
    int packedKeyLen; // includes 1-byte null prefix as PackedValuesBlockHash does today
    boolean hasNulls;
    boolean mvScalar;
    long[][] cols;
    long[] nulls;
    long[] w0Batch;
    long[] w1Batch;
    long[] generalBatch;
    long[] nullBatch;
    byte[] byteBatch;
    long[] hashes;
    int[] ids;

    BigArrays bigArrays;
    PageCacheRecycler recycler;
    TrackingBreaker breaker;

    BytesRefSwissHash prebuiltBytes;
    FixedLongsSwissHash prebuiltFixed;

    @Setup(Level.Trial)
    public void setup() {
        bigArrays = BigArrays.NON_RECYCLING_INSTANCE;
        recycler = PageCacheRecycler.NON_RECYCLING_INSTANCE;
        breaker = new TrackingBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofGb(4).getBytes());
        hasNulls = false;
        mvScalar = false;
        nulls = null;

        final Random r = new Random(42L);
        switch (shape) {
            case "q36_4int_hit_heavy" -> {
                // DRAM-sized working set: 2.2M distinct keys (> L3), 2M probes uniformly over 2.2M keys (100% hits, realistic DRAM stalls).
                rows = 2_000_000;
                wordCount = 2;
                packedKeyLen = 1 + 16;
                cols = new long[2][rows];
                final int pool = 2_200_000;
                for (int i = 0; i < rows; i++) {
                    final int ip = r.nextInt(pool);
                    cols[0][i] = Integer.toUnsignedLong(ip) | (Integer.toUnsignedLong(ip - 1) << 32);
                    cols[1][i] = Integer.toUnsignedLong(ip - 2) | (Integer.toUnsignedLong(ip - 3) << 32);
                }
            }
            case "q36_4int_unique" -> {
                rows = 1_000_000;
                wordCount = 2;
                packedKeyLen = 1 + 16;
                cols = new long[2][rows];
                for (int i = 0; i < rows; i++) {
                    final int ip = i * 0x9E3779B9;
                    cols[0][i] = Integer.toUnsignedLong(ip) | (Integer.toUnsignedLong(ip - 1) << 32);
                    cols[1][i] = Integer.toUnsignedLong(ip - 2) | (Integer.toUnsignedLong(ip - 3) << 32);
                }
            }
            case "3int_1long" -> {
                rows = 1_000_000;
                wordCount = 3;
                packedKeyLen = 1 + 20;
                cols = new long[3][rows];
                for (int i = 0; i < rows; i++) {
                    final int k = r.nextInt(400_000);
                    cols[0][i] = k;
                    cols[1][i] = Integer.toUnsignedLong(k * 3) | (Integer.toUnsignedLong(k * 5) << 32);
                    cols[2][i] = Integer.toUnsignedLong(k * 7);
                }
            }
            case "2long_1int" -> {
                rows = 1_000_000;
                wordCount = 3;
                packedKeyLen = 1 + 20;
                cols = new long[3][rows];
                for (int i = 0; i < rows; i++) {
                    final int k = r.nextInt(400_000);
                    cols[0][i] = k * 13L;
                    cols[1][i] = k * 29L;
                    cols[2][i] = Integer.toUnsignedLong(k);
                }
            }
            case "2long_double_raw" -> {
                rows = 1_000_000;
                wordCount = 3;
                packedKeyLen = 1 + 24;
                cols = new long[3][rows];
                for (int i = 0; i < rows; i++) {
                    final int k = r.nextInt(400_000);
                    cols[0][i] = k * 11L;
                    cols[1][i] = k * 17L;
                    cols[2][i] = Double.doubleToRawLongBits(k * 0.125d);
                }
            }
            case "nullable_3word" -> {
                rows = 1_000_000;
                wordCount = 3;
                packedKeyLen = 1 + 20;
                hasNulls = true;
                cols = new long[3][rows];
                nulls = new long[rows];
                for (int i = 0; i < rows; i++) {
                    final int k = r.nextInt(400_000);
                    long nm = 0L;
                    if (r.nextInt(10) == 0) {
                        nm |= 1L;
                    } else {
                        cols[0][i] = k * 13L;
                    }
                    if (r.nextInt(10) == 0) {
                        nm |= 2L;
                    } else {
                        cols[1][i] = Double.doubleToRawLongBits(k * 0.25d);
                    }
                    if (r.nextInt(10) == 0) {
                        nm |= 4L;
                    } else {
                        cols[2][i] = Integer.toUnsignedLong(k);
                    }
                    nulls[i] = nm;
                }
            }
            case "long_long" -> {
                rows = 1_000_000;
                wordCount = 2;
                packedKeyLen = 1 + 16;
                cols = new long[2][rows];
                for (int i = 0; i < rows; i++) {
                    final int k = r.nextInt(400_000);
                    cols[0][i] = k * 13L;
                    cols[1][i] = k * 29L;
                }
            }
            case "int_int" -> {
                rows = 1_000_000;
                wordCount = 1;
                packedKeyLen = 1 + 8;
                cols = new long[1][rows];
                for (int i = 0; i < rows; i++) {
                    final int k = r.nextInt(400_000);
                    cols[0][i] = Integer.toUnsignedLong(k) | (Integer.toUnsignedLong(k * 3) << 32);
                }
            }
            case "mv_page" -> {
                // Models FixedLongsAddWork scalar per-value add on a 2-word key stream expanded from MV rows.
                rows = 1_000_000;
                wordCount = 2;
                packedKeyLen = 1 + 12;
                hasNulls = true;
                mvScalar = true;
                cols = new long[2][rows];
                nulls = new long[rows];
                for (int i = 0; i < rows; i++) {
                    final int k = r.nextInt(400_000);
                    long nm = 0L;
                    if (i % 17 == 0) {
                        nm |= 1L;
                    } else {
                        cols[0][i] = k * 7L;
                    }
                    cols[1][i] = Integer.toUnsignedLong(k + (i % 3));
                    nulls[i] = nm;
                }
            }
            default -> throw new IllegalArgumentException("Unknown shape: " + shape);
        }

        w0Batch = new long[BATCH];
        w1Batch = new long[BATCH];
        generalBatch = new long[BATCH * wordCount];
        nullBatch = new long[BATCH];
        byteBatch = new byte[BATCH * packedKeyLen];
        hashes = new long[BATCH];
        ids = new int[BATCH];

        prebuiltBytes = SwissHashFactory.getInstance().newBytesRefSwissHash(recycler, breaker, bigArrays);
        prebuiltFixed = SwissHashFactory.getInstance().newFixedLongsSwissHash(recycler, breaker, wordCount, false);
        final BytesRef br = new BytesRef(new byte[packedKeyLen]);
        final long[] k = new long[wordCount];
        // For hit-heavy shape, pre-seed the entire 2.2M-key pool so every probe hits a DRAM-sized table (> 64 MiB).
        if ("q36_4int_hit_heavy".equals(shape)) {
            for (int ip = 0; ip < 2_200_000; ip++) {
                final long w0 = Integer.toUnsignedLong(ip) | (Integer.toUnsignedLong(ip - 1) << 32);
                final long w1 = Integer.toUnsignedLong(ip - 2) | (Integer.toUnsignedLong(ip - 3) << 32);
                k[0] = w0;
                k[1] = w1;
                writePackedBytes(br.bytes, 0, k, 0L);
                prebuiltBytes.add(br);
                prebuiltFixed.add2(w0, w1, 0L);
            }
        } else {
            for (int i = 0; i < rows; i++) {
                for (int w = 0; w < wordCount; w++) {
                    k[w] = cols[w][i];
                }
                final long nm = hasNulls ? nulls[i] : 0L;
                writePackedBytes(br.bytes, 0, k, nm);
                prebuiltBytes.add(br);
                prebuiltFixed.add(k, 0, nm);
            }
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        prebuiltBytes.close();
        prebuiltFixed.close();
        if (breaker.getUsed() != 0L) {
            throw new IllegalStateException("breaker leak: " + breaker.getUsed());
        }
    }

    private void writePackedBytes(byte[] dst, int off, long[] words, long nullMask) {
        dst[off] = (byte) nullMask;
        for (int w = 0; w < wordCount; w++) {
            final int pos = off + 1 + w * Long.BYTES;
            if (pos + Long.BYTES <= off + packedKeyLen) {
                LONG_HANDLE.set(dst, pos, words[w]);
            } else {
                // Trailing INT (4 bytes)
                final int rem = off + packedKeyLen - pos;
                for (int b = 0; b < rem; b++) {
                    dst[pos + b] = (byte) (words[w] >>> (b * 8));
                }
            }
        }
    }

    @Benchmark
    public long baselineBytesAdd() {
        final BytesRef key = new BytesRef(byteBatch, 0, packedKeyLen);
        long acc = 0;
        int dummy = 0;
        if ("q36_4int_hit_heavy".equals(shape)) {
            for (int off = 0; off < rows; off += BATCH) {
                final int n = Math.min(BATCH, rows - off);
                for (int i = 0; i < n; i++) {
                    final int bOff = i * packedKeyLen;
                    byteBatch[bOff] = 0;
                    LONG_HANDLE.set(byteBatch, bOff + 1, cols[0][off + i]);
                    LONG_HANDLE.set(byteBatch, bOff + 9, cols[1][off + i]);
                    hashes[i] = BytesRefSwissHash.hash64(byteBatch, bOff, packedKeyLen);
                    dummy ^= prebuiltBytes.prefetch(hashes[i]);
                }
                for (int i = 0; i < n; i++) {
                    key.offset = i * packedKeyLen;
                    acc += prebuiltBytes.addWithHash(key, hashes[i]);
                }
            }
            return acc + dummy;
        }
        try (BytesRefSwissHash hash = SwissHashFactory.getInstance().newBytesRefSwissHash(recycler, breaker, bigArrays)) {
            if (mvScalar) {
                for (int i = 0; i < rows; i++) {
                    byteBatch[0] = (byte) nulls[i];
                    LONG_HANDLE.set(byteBatch, 1, cols[0][i]);
                    final long v1 = cols[1][i];
                    for (int b = 0; b < Integer.BYTES; b++) {
                        byteBatch[9 + b] = (byte) (v1 >>> (b * 8));
                    }
                    key.offset = 0;
                    acc += hash.add(key);
                }
                return acc + hash.size();
            }
            for (int off = 0; off < rows; off += BATCH) {
                final int n = Math.min(BATCH, rows - off);
                for (int i = 0; i < n; i++) {
                    final int bOff = i * packedKeyLen;
                    byteBatch[bOff] = hasNulls ? (byte) nulls[off + i] : 0;
                    for (int w = 0; w < wordCount; w++) {
                        final int pos = bOff + 1 + w * Long.BYTES;
                        if (pos + Long.BYTES <= bOff + packedKeyLen) {
                            LONG_HANDLE.set(byteBatch, pos, cols[w][off + i]);
                        } else {
                            final int rem = bOff + packedKeyLen - pos;
                            final long val = cols[w][off + i];
                            for (int b = 0; b < rem; b++) {
                                byteBatch[pos + b] = (byte) (val >>> (b * 8));
                            }
                        }
                    }
                }
                if (hash.shouldPrefetch()) {
                    for (int i = 0; i < n; i++) {
                        hashes[i] = BytesRefSwissHash.hash64(byteBatch, i * packedKeyLen, packedKeyLen);
                        dummy ^= hash.prefetch(hashes[i]);
                    }
                    for (int i = 0; i < n; i++) {
                        key.offset = i * packedKeyLen;
                        acc += hash.addWithHash(key, hashes[i]);
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        key.offset = i * packedKeyLen;
                        acc += hash.add(key);
                    }
                }
            }
            return acc + dummy + hash.size();
        }
    }

    @Benchmark
    public long fixedLongsAdd() {
        long acc = 0;
        if ("q36_4int_hit_heavy".equals(shape)) {
            for (int off = 0; off < rows; off += BATCH) {
                final int n = Math.min(BATCH, rows - off);
                System.arraycopy(cols[0], off, w0Batch, 0, n);
                System.arraycopy(cols[1], off, w1Batch, 0, n);
                prebuiltFixed.bulkAdd2(w0Batch, w1Batch, ids, n);
                for (int i = 0; i < n; i++) {
                    acc += ids[i];
                }
            }
            return acc;
        }
        try (FixedLongsSwissHash hash = SwissHashFactory.getInstance().newFixedLongsSwissHash(recycler, breaker, wordCount, false)) {
            if (mvScalar) {
                final long[] k = new long[wordCount];
                for (int i = 0; i < rows; i++) {
                    for (int w = 0; w < wordCount; w++) {
                        k[w] = cols[w][i];
                    }
                    acc += hash.add(k, 0, nulls[i]);
                }
            } else if (wordCount == 2 && hasNulls == false) {
                for (int off = 0; off < rows; off += BATCH) {
                    final int n = Math.min(BATCH, rows - off);
                    System.arraycopy(cols[0], off, w0Batch, 0, n);
                    System.arraycopy(cols[1], off, w1Batch, 0, n);
                    hash.bulkAdd2(w0Batch, w1Batch, ids, n);
                    for (int i = 0; i < n; i++) {
                        acc += ids[i];
                    }
                }
            } else {
                for (int off = 0; off < rows; off += BATCH) {
                    final int n = Math.min(BATCH, rows - off);
                    for (int i = 0; i < n; i++) {
                        final int base = i * wordCount;
                        for (int w = 0; w < wordCount; w++) {
                            generalBatch[base + w] = cols[w][off + i];
                        }
                    }
                    if (hasNulls) {
                        System.arraycopy(nulls, off, nullBatch, 0, n);
                        hash.bulkAdd(generalBatch, nullBatch, ids, n);
                    } else {
                        hash.bulkAdd(generalBatch, null, ids, n);
                    }
                    for (int i = 0; i < n; i++) {
                        acc += ids[i];
                    }
                }
            }
            return acc + hash.size();
        }
    }

    @Benchmark
    public long baselineBytesSplitOnly() {
        final PartitionedHashTable.PartitionedHashKeys part = prebuiltBytes.splitPartition(breaker, NOOP_SPLITTER);
        final long acc = part.keysInPartition(0);
        part.releaseAll(breaker);
        return acc;
    }

    @Benchmark
    public long fixedLongsSplitOnly() {
        final PartitionedHashTable.PartitionedHashKeys part = prebuiltFixed.splitPartition(breaker, NOOP_SPLITTER);
        final long acc = part.keysInPartition(0);
        part.releaseAll(breaker);
        return acc;
    }

    @Benchmark
    public long baselineBytesSplitAndCombine() {
        try (BytesRefSwissHash dst = SwissHashFactory.getInstance().newBytesRefSwissHash(recycler, breaker, bigArrays)) {
            final PartitionedHashTable.PartitionedHashKeys part = prebuiltBytes.splitPartition(breaker, NOOP_SPLITTER);
            long acc = 0;
            int[] outIds = null;
            try {
                for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                    dst.clear();
                    final int c = part.keysInPartition(p);
                    if (outIds == null || outIds.length < c) {
                        outIds = new int[ArrayUtil.oversize(Math.max(c, 1), Integer.BYTES)];
                    }
                    dst.combinePartition(part, p, outIds);
                    part.releasePartition(breaker, p);
                    acc += dst.size();
                }
            } finally {
                part.releaseAll(breaker);
            }
            return acc;
        }
    }

    @Benchmark
    public long fixedLongsSplitAndCombine() {
        try (FixedLongsSwissHash dst = SwissHashFactory.getInstance().newFixedLongsSwissHash(recycler, breaker, wordCount, false)) {
            final PartitionedHashTable.PartitionedHashKeys part = prebuiltFixed.splitPartition(breaker, NOOP_SPLITTER);
            long acc = 0;
            int[] outIds = null;
            try {
                for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                    dst.clear();
                    final int c = part.keysInPartition(p);
                    if (outIds == null || outIds.length < c) {
                        outIds = new int[ArrayUtil.oversize(Math.max(c, 1), Integer.BYTES)];
                    }
                    dst.combinePartition(part, p, outIds);
                    part.releasePartition(breaker, p);
                    acc += dst.size();
                }
            } finally {
                part.releaseAll(breaker);
            }
            return acc;
        }
    }

    private static final class TrackingBreaker implements CircuitBreaker {
        private final String name;
        private final long limit;
        private final AtomicLong used = new AtomicLong();

        TrackingBreaker(String name, long limit) {
            this.name = name;
            this.limit = limit;
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            throw new CircuitBreakingException(
                "[" + name + "] Data too large, data for [" + fieldName + "] would be [" + bytesNeeded + "]",
                bytesNeeded,
                limit,
                Durability.PERMANENT
            );
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            final long next = used.addAndGet(bytes);
            if (next > limit) {
                used.addAndGet(-bytes);
                circuitBreak(label, next);
            }
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used.addAndGet(bytes);
        }

        @Override
        public long getUsed() {
            return used.get();
        }

        @Override
        public long getLimit() {
            return limit;
        }

        @Override
        public double getOverhead() {
            return 1.0;
        }

        @Override
        public long getTrippedCount() {
            return 0;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public Durability getDurability() {
            return Durability.PERMANENT;
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {}
    }
}
