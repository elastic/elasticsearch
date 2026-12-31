/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.esql;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;
import org.openjdk.jmh.annotations.AuxCounters;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.CompilerControl;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Benchmarks adjacent-row run combining across {@link BlockHash} batch paths using 4,096-row pages and ~100K-row batches:
 * {@code long_bytes_runs} ({@code LongBytesRefBlockHash} with repeated ordinal runs), {@code long_int_unique}
 * ({@code LongIntBlockHash} 0%-repeat control), {@code four_int_runs} ({@code PackedValuesBlockHash.FixedLongsBatchWork} with
 * dense runs), {@code four_int_unique} ({@code PackedValuesBlockHash.FixedLongsBatchWork} 0%-repeat control),
 * {@code varwidth_ord_runs} ({@code VariableWidthBatchWork} ordinal strings), {@code varwidth_direct_unique}
 * ({@code VariableWidthBatchWork} plain direct strings, 0%-repeat control), and {@code varwidth_direct_rep_col0}
 * ({@code VariableWidthBatchWork} direct strings with repeating first column).
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
@State(Scope.Benchmark)
public class BlockHashRunCombineBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    private static final int PAGE_ROWS = 4_096;
    private static final int NUM_PAGES = 25;
    private static final int TOTAL_ROWS = PAGE_ROWS * NUM_PAGES;
    private static final int EMIT_BATCH_SIZE = 10 * 1024;

    @Param(
        {
            "long_bytes_runs",
            "long_int_unique",
            "four_int_runs",
            "four_int_unique",
            "varwidth_ord_runs",
            "varwidth_direct_unique",
            "varwidth_direct_rep_col0" }
    )
    public String shape;

    @AuxCounters(AuxCounters.Type.EVENTS)
    @State(Scope.Thread)
    public static class Counters {
        public long offNs;
        public long onNs;
        public long rows;
        public long pairs;

        @Setup(Level.Iteration)
        public void reset() {
            offNs = 0L;
            onNs = 0L;
            rows = 0L;
            pairs = 0L;
        }
    }

    private LimitedBreaker breaker;
    private BlockFactory blockFactory;
    private List<BlockHash.GroupSpec> specs;
    private Page[] pages;
    private long sink;

    @Setup(Level.Trial)
    public void setup() {
        breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofGb(1));
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        Random rng = new Random(0x5EED_CAFE_2026L);
        pages = new Page[NUM_PAGES];

        switch (shape) {
            case "long_bytes_runs" -> {
                specs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.BYTES_REF));
                int dictSize = 512;
                BytesRef[] dict = buildDict(dictSize);
                for (int p = 0; p < NUM_PAGES; p++) {
                    long[] ls = new long[PAGE_ROWS];
                    int[] ords = new int[PAGE_ROWS];
                    long curL = p * 10_000L;
                    int curO = rng.nextInt(dictSize);
                    for (int i = 0; i < PAGE_ROWS; i++) {
                        if (i > 0 && rng.nextInt(100) < 15) {
                            curL++;
                            curO = rng.nextInt(dictSize);
                        }
                        ls[i] = curL;
                        ords[i] = curO;
                    }
                    Block bLong = blockFactory.newLongArrayVector(ls, PAGE_ROWS).asBlock();
                    Block bStr = buildOrdinalBlock(ords, dict);
                    pages[p] = new Page(bLong, bStr);
                }
            }
            case "long_int_unique" -> {
                specs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.INT));
                for (int p = 0; p < NUM_PAGES; p++) {
                    long[] ls = new long[PAGE_ROWS];
                    int[] is = new int[PAGE_ROWS];
                    for (int i = 0; i < PAGE_ROWS; i++) {
                        ls[i] = rng.nextLong();
                        is[i] = rng.nextInt(10_000);
                    }
                    pages[p] = new Page(
                        blockFactory.newLongArrayVector(ls, PAGE_ROWS).asBlock(),
                        blockFactory.newIntArrayVector(is, PAGE_ROWS).asBlock()
                    );
                }
            }
            case "four_int_runs" -> {
                // Four INT grouping keys exercise the FixedLongsBatchWork four-int fast path.
                specs = List.of(
                    new BlockHash.GroupSpec(0, ElementType.INT),
                    new BlockHash.GroupSpec(1, ElementType.INT),
                    new BlockHash.GroupSpec(2, ElementType.INT),
                    new BlockHash.GroupSpec(3, ElementType.INT)
                );
                for (int p = 0; p < NUM_PAGES; p++) {
                    int[] i0 = new int[PAGE_ROWS];
                    int[] i1 = new int[PAGE_ROWS];
                    int[] i2 = new int[PAGE_ROWS];
                    int[] i3 = new int[PAGE_ROWS];
                    int cur0 = p * 5_000;
                    int cur1 = 1;
                    int cur2 = 2;
                    int cur3 = 3;
                    for (int i = 0; i < PAGE_ROWS; i++) {
                        if (i > 0 && rng.nextInt(100) < 25) {
                            cur0 += 1 + rng.nextInt(3);
                            cur1 = rng.nextInt(200);
                            cur2 = rng.nextInt(200);
                            cur3 = rng.nextInt(200);
                        }
                        i0[i] = cur0;
                        i1[i] = cur1;
                        i2[i] = cur2;
                        i3[i] = cur3;
                    }
                    pages[p] = new Page(
                        blockFactory.newIntArrayVector(i0, PAGE_ROWS).asBlock(),
                        blockFactory.newIntArrayVector(i1, PAGE_ROWS).asBlock(),
                        blockFactory.newIntArrayVector(i2, PAGE_ROWS).asBlock(),
                        blockFactory.newIntArrayVector(i3, PAGE_ROWS).asBlock()
                    );
                }
            }
            case "four_int_unique" -> {
                // All-unique four-INT control for FixedLongsBatchWork run-scan overhead.
                specs = List.of(
                    new BlockHash.GroupSpec(0, ElementType.INT),
                    new BlockHash.GroupSpec(1, ElementType.INT),
                    new BlockHash.GroupSpec(2, ElementType.INT),
                    new BlockHash.GroupSpec(3, ElementType.INT)
                );
                for (int p = 0; p < NUM_PAGES; p++) {
                    int[] i0 = new int[PAGE_ROWS];
                    int[] i1 = new int[PAGE_ROWS];
                    int[] i2 = new int[PAGE_ROWS];
                    int[] i3 = new int[PAGE_ROWS];
                    for (int i = 0; i < PAGE_ROWS; i++) {
                        i0[i] = p * PAGE_ROWS + i;
                        i1[i] = rng.nextInt(200);
                        i2[i] = rng.nextInt(200);
                        i3[i] = rng.nextInt(200);
                    }
                    pages[p] = new Page(
                        blockFactory.newIntArrayVector(i0, PAGE_ROWS).asBlock(),
                        blockFactory.newIntArrayVector(i1, PAGE_ROWS).asBlock(),
                        blockFactory.newIntArrayVector(i2, PAGE_ROWS).asBlock(),
                        blockFactory.newIntArrayVector(i3, PAGE_ROWS).asBlock()
                    );
                }
            }
            case "varwidth_ord_runs" -> {
                specs = List.of(
                    new BlockHash.GroupSpec(0, ElementType.LONG),
                    new BlockHash.GroupSpec(1, ElementType.BYTES_REF),
                    new BlockHash.GroupSpec(2, ElementType.INT)
                );
                int dictSize = 1_024;
                BytesRef[] dict = buildDict(dictSize);
                for (int p = 0; p < NUM_PAGES; p++) {
                    long[] ls = new long[PAGE_ROWS];
                    int[] ords = new int[PAGE_ROWS];
                    int[] is = new int[PAGE_ROWS];
                    long curL = p * 5_000L;
                    int curO = rng.nextInt(dictSize);
                    int curI = rng.nextInt(100);
                    for (int i = 0; i < PAGE_ROWS; i++) {
                        if (i > 0 && rng.nextInt(100) < 25) {
                            curL++;
                            curO = rng.nextInt(dictSize);
                            curI = rng.nextInt(100);
                        }
                        ls[i] = curL;
                        ords[i] = curO;
                        is[i] = curI;
                    }
                    pages[p] = new Page(
                        blockFactory.newLongArrayVector(ls, PAGE_ROWS).asBlock(),
                        buildOrdinalBlock(ords, dict),
                        blockFactory.newIntArrayVector(is, PAGE_ROWS).asBlock()
                    );
                }
            }
            case "varwidth_direct_unique", "varwidth_direct_rep_col0" -> {
                boolean repeatCol0 = shape.equals("varwidth_direct_rep_col0");
                specs = List.of(
                    new BlockHash.GroupSpec(0, ElementType.LONG),
                    new BlockHash.GroupSpec(1, ElementType.BYTES_REF),
                    new BlockHash.GroupSpec(2, ElementType.INT)
                );
                for (int p = 0; p < NUM_PAGES; p++) {
                    long[] ls = new long[PAGE_ROWS];
                    int[] is = new int[PAGE_ROWS];
                    try (BytesRefBlock.Builder sb = blockFactory.newBytesRefBlockBuilder(PAGE_ROWS)) {
                        for (int i = 0; i < PAGE_ROWS; i++) {
                            ls[i] = repeatCol0 ? p * 10_000L + (i / 16) : p * 10_000L + i;
                            is[i] = rng.nextInt(100);
                            sb.appendBytesRef(new BytesRef(("https://example.com/item/" + p + "/" + i).getBytes(StandardCharsets.UTF_8)));
                        }
                        pages[p] = new Page(
                            blockFactory.newLongArrayVector(ls, PAGE_ROWS).asBlock(),
                            sb.build(),
                            blockFactory.newIntArrayVector(is, PAGE_ROWS).asBlock()
                        );
                    }
                }
            }
            default -> throw new IllegalArgumentException("unknown shape: " + shape);
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        Releasables.closeExpectNoException(List.of(pages));
        long leaked = breaker.getUsed();
        if (leaked != 0L) {
            throw new AssertionError("circuit breaker leaked bytes: " + leaked);
        }
    }

    @Benchmark
    @OperationsPerInvocation(TOTAL_ROWS * 2)
    public void paired(Counters counters, Blackhole bh) {
        // Alternate execution order across pairs so neither arm systematically gets the warm cache.
        if ((counters.pairs & 1L) == 0L) {
            long t0 = System.nanoTime();
            runOff(bh);
            long t1 = System.nanoTime();
            runOn(bh);
            long t2 = System.nanoTime();
            counters.offNs += (t1 - t0);
            counters.onNs += (t2 - t1);
        } else {
            long t0 = System.nanoTime();
            runOn(bh);
            long t1 = System.nanoTime();
            runOff(bh);
            long t2 = System.nanoTime();
            counters.onNs += (t1 - t0);
            counters.offNs += (t2 - t1);
        }
        counters.rows += TOTAL_ROWS;
        counters.pairs += 1L;
    }

    @CompilerControl(CompilerControl.Mode.DONT_INLINE)
    private void runOff(Blackhole bh) {
        runArm(false, bh);
    }

    @CompilerControl(CompilerControl.Mode.DONT_INLINE)
    private void runOn(Blackhole bh) {
        runArm(true, bh);
    }

    private void runArm(boolean enabled, Blackhole bh) {
        final long[] acc = new long[1];
        GroupingAggregatorFunction.AddInput consumer = new GroupingAggregatorFunction.AddInput() {
            @Override
            public void add(int positionOffset, IntArrayBlock groupIds) {
                acc[0] += groupIds.getInt(0);
            }

            @Override
            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                acc[0] += groupIds.getInt(0);
            }

            @Override
            public void add(int positionOffset, IntVector groupIds) {
                acc[0] += groupIds.getInt(0);
            }

            @Override
            public void close() {}
        };
        try (BlockHash hash = BlockHash.build(specs, blockFactory, EMIT_BATCH_SIZE, false, enabled)) {
            for (Page page : pages) {
                hash.add(page, consumer);
            }
            sink ^= hash.numKeys() + acc[0];
        }
        bh.consume(sink);
    }

    private BytesRef[] buildDict(int dictSize) {
        List<BytesRef> list = new ArrayList<>(dictSize);
        for (int i = 0; i < dictSize; i++) {
            list.add(new BytesRef(("https://example.org/resource/path/" + i).getBytes(StandardCharsets.UTF_8)));
        }
        return list.toArray(BytesRef[]::new);
    }

    private Block buildOrdinalBlock(int[] ords, BytesRef[] dict) {
        try (BytesRefBlock.Builder db = blockFactory.newBytesRefBlockBuilder(dict.length)) {
            for (BytesRef br : dict) {
                db.appendBytesRef(br);
            }
            BytesRefBlock dictBlock = db.build();
            IntVector ordVec = blockFactory.newIntArrayVector(ords, ords.length);
            return new OrdinalBytesRefVector(ordVec, dictBlock.asVector()).asBlock();
        }
    }
}
