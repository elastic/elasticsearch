/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.TrackingCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.CountAggregatorFunction;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.GroupingAggregatorEvaluationContext;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.LossySumDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MaxBooleanAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MaxDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MaxFloatAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MaxIntAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MaxLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MinBooleanAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MinDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MinFloatAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MinIntAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MinLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SeenGroupIds;
import org.elasticsearch.compute.aggregation.SumDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumFloatAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumIntAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumLongAsDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.PartitionedRawAggregationBlock;
import org.elasticsearch.compute.data.RawPartitionedBuffer;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestWarningsSource;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.swisshash.FixedLongsSwissHash;
import org.elasticsearch.swisshash.LongLongSwissHash;
import org.elasticsearch.swisshash.LongSwissHash;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Tests for the PR1 raw partitioned aggregation bridge: shared SwissHash routing, typed FINAL raw bridge
 * (including {@code SUM(long)} overflow warnings and {@code DOUBLE} Kahan parity), MV bailout on both keys
 * and aggregate inputs, end-to-end operator parity across all eligible fixed-width hash shapes, and
 * circuit-breaker leak safety when a {@link CircuitBreakingException} fires inside {@code addInput.add}.
 */
public class RawPartitionedAggregationTests extends ComputeTestCase {
    private static final String TEST_EXECUTOR = "esql_raw_part_test_executor";
    private TestThreadPool threadPool;
    private final List<DriverContext> contexts = Collections.synchronizedList(new ArrayList<>());

    @Before
    public void setUpExecutor() {
        threadPool = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, TEST_EXECUTOR, 2, 100, "test", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
    }

    @After
    public void tearDownExecutor() {
        for (DriverContext dc : contexts) {
            if (dc.isFinished() == false) {
                dc.finish();
            }
        }
        contexts.clear();
        if (threadPool != null) {
            terminate(threadPool);
            threadPool = null;
        }
    }

    private Executor executor() {
        return threadPool.executor(TEST_EXECUTOR);
    }

    private DriverContext newDriverContext(BlockFactory bf) {
        DriverContext dc = new DriverContext(bf.bigArrays(), bf, null);
        contexts.add(dc);
        return dc;
    }

    /**
     * Asserts raw partition routing matches the shared static SwissHash partition functions for all eligible hash types.
     */
    public void testSharedRoutingAgreement() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        BlockFactory bf = blockFactory();
        int n = 256;

        // LONG routing
        try (LongBlock.Builder lb = bf.newLongBlockBuilder(n)) {
            long[] values = new long[n];
            for (int i = 0; i < n; i++) {
                values[i] = i == 0 ? Long.MIN_VALUE : (i == 1 ? Long.MAX_VALUE : randomLong());
                lb.appendLong(values[i]);
            }
            try (Page page = new Page(lb.build())) {
                var layout = new PartitionedBlockHash.RawKeyLayout(
                    PartitionedBlockHash.RawKeyKind.LONG,
                    new int[] { 0 },
                    new ElementType[] { ElementType.LONG },
                    1,
                    null,
                    null,
                    false
                );
                var descs = new GroupingAggregatorFunction.RawInputDesc[] { new GroupingAggregatorFunction.RawInputDesc(true, -1, null) };
                var buf = new RawPartitionedBuffer(bf.breaker(), layout, descs);
                try {
                    assertTrue(buf.scatter(page));
                    var data = buf.takeToRawBlock(bf).takeData();
                    try {
                        int[] expectedCounts = new int[PartitionedHashTable.NUM_PARTITIONS];
                        for (long v : values) {
                            expectedCounts[LongSwissHash.partition(v)]++;
                        }
                        for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                            assertEquals(expectedCounts[p], data.rowsInPartition(p));
                        }
                    } finally {
                        data.releaseAll(bf.breaker());
                    }
                } finally {
                    buf.close();
                }
            }
        }

        // LONG_INT routing
        try (LongBlock.Builder lb = bf.newLongBlockBuilder(n); IntBlock.Builder ib = bf.newIntBlockBuilder(n)) {
            long[] ls = new long[n];
            int[] is = new int[n];
            for (int i = 0; i < n; i++) {
                ls[i] = randomLong();
                is[i] = randomInt();
                lb.appendLong(ls[i]);
                ib.appendInt(is[i]);
            }
            try (Page page = new Page(lb.build(), ib.build())) {
                var layout = new PartitionedBlockHash.RawKeyLayout(
                    PartitionedBlockHash.RawKeyKind.LONG_INT,
                    new int[] { 0, 1 },
                    new ElementType[] { ElementType.LONG, ElementType.INT },
                    2,
                    null,
                    null,
                    false
                );
                var descs = new GroupingAggregatorFunction.RawInputDesc[] { new GroupingAggregatorFunction.RawInputDesc(true, -1, null) };
                var buf = new RawPartitionedBuffer(bf.breaker(), layout, descs);
                try {
                    assertTrue(buf.scatter(page));
                    var data = buf.takeToRawBlock(bf).takeData();
                    try {
                        int[] expectedCounts = new int[PartitionedHashTable.NUM_PARTITIONS];
                        for (int i = 0; i < n; i++) {
                            long k1 = is[i] & 0xFFFFFFFFL;
                            expectedCounts[LongLongSwissHash.partition(LongLongSwissHash.hash(ls[i], k1))]++;
                        }
                        for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                            assertEquals(expectedCounts[p], data.rowsInPartition(p));
                        }
                    } finally {
                        data.releaseAll(bf.breaker());
                    }
                } finally {
                    buf.close();
                }
            }
        }

        // FIXED_LONGS routing (3 fixed-width columns: LONG, INT, BOOLEAN)
        List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG),
            new BlockHash.GroupSpec(1, ElementType.INT),
            new BlockHash.GroupSpec(2, ElementType.BOOLEAN)
        );
        try (BlockHash bh = BlockHash.build(specs, bf, 128, false)) {
            assertTrue(bh instanceof PartitionedBlockHash pbh && pbh.supportsRawPartitionedKeys());
            var layout = ((PartitionedBlockHash) bh).rawKeyLayout();
            assertEquals(PartitionedBlockHash.RawKeyKind.FIXED_LONGS, layout.kind());
            try (
                LongBlock.Builder lb = bf.newLongBlockBuilder(n);
                IntBlock.Builder ib = bf.newIntBlockBuilder(n);
                BooleanBlock.Builder bb = bf.newBooleanBlockBuilder(n)
            ) {
                long[] ls = new long[n];
                int[] is = new int[n];
                boolean[] bs = new boolean[n];
                boolean[] lNull = new boolean[n];
                for (int i = 0; i < n; i++) {
                    if (i % 7 == 0) {
                        lNull[i] = true;
                        lb.appendNull();
                    } else {
                        ls[i] = randomLong();
                        lb.appendLong(ls[i]);
                    }
                    is[i] = randomInt();
                    bs[i] = randomBoolean();
                    ib.appendInt(is[i]);
                    bb.appendBoolean(bs[i]);
                }
                try (Page page = new Page(lb.build(), ib.build(), bb.build())) {
                    var descs = new GroupingAggregatorFunction.RawInputDesc[] {
                        new GroupingAggregatorFunction.RawInputDesc(true, -1, null) };
                    var buf = new RawPartitionedBuffer(bf.breaker(), layout, descs);
                    try {
                        assertTrue(buf.scatter(page));
                        var data = buf.takeToRawBlock(bf).takeData();
                        try {
                            int[] expectedCounts = new int[PartitionedHashTable.NUM_PARTITIONS];
                            long[] w = new long[layout.wordCount()];
                            for (int i = 0; i < n; i++) {
                                w[0] = 0L;
                                w[1] = 0L;
                                long nullMask = 0L;
                                if (lNull[i]) {
                                    nullMask |= 1L;
                                } else {
                                    w[layout.wordIdx()[0]] = ls[i];
                                }
                                w[layout.wordIdx()[1]] |= Integer.toUnsignedLong(is[i]) << layout.bitShift()[1];
                                w[layout.wordIdx()[2]] |= (bs[i] ? 1L : 0L) << layout.bitShift()[2];
                                expectedCounts[FixedLongsSwissHash.partition(
                                    FixedLongsSwissHash.hash64(w, 0, layout.wordCount(), nullMask)
                                )]++;
                            }
                            for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                                assertEquals(expectedCounts[p], data.rowsInPartition(p));
                            }
                        } finally {
                            data.releaseAll(bf.breaker());
                        }
                    } finally {
                        buf.close();
                    }
                }
            }
        }
    }

    /**
     * Verifies supportsRawPartitionedKeys eligibility: Long, Int, LongInt, PackedValues(fixedLongs) are true;
     * BytesRef and LongLong are false.
     */
    public void testSupportsRawPartitionedKeysEligibility() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        BlockFactory bf = blockFactory();
        try (BlockHash h = BlockHash.build(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)), bf, 128, false)) {
            assertTrue(((PartitionedBlockHash) h).supportsRawPartitionedKeys());
        }
        try (BlockHash h = BlockHash.build(List.of(new BlockHash.GroupSpec(0, ElementType.INT)), bf, 128, false)) {
            assertTrue(((PartitionedBlockHash) h).supportsRawPartitionedKeys());
        }
        try (
            BlockHash h = BlockHash.build(
                List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.INT)),
                bf,
                128,
                false
            )
        ) {
            assertTrue(((PartitionedBlockHash) h).supportsRawPartitionedKeys());
        }
        try (
            BlockHash h = BlockHash.build(
                List.of(
                    new BlockHash.GroupSpec(0, ElementType.LONG),
                    new BlockHash.GroupSpec(1, ElementType.INT),
                    new BlockHash.GroupSpec(2, ElementType.BOOLEAN)
                ),
                bf,
                128,
                false
            )
        ) {
            assertTrue(((PartitionedBlockHash) h).supportsRawPartitionedKeys());
        }
        try (BlockHash h = BlockHash.build(List.of(new BlockHash.GroupSpec(0, ElementType.BYTES_REF)), bf, 128, false)) {
            assertFalse(((PartitionedBlockHash) h).supportsRawPartitionedKeys());
        }
        try (
            BlockHash h = BlockHash.build(
                List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.LONG)),
                bf,
                128,
                true
            )
        ) {
            assertFalse(h instanceof PartitionedBlockHash pbh && pbh.supportsRawPartitionedKeys());
        }
    }

    /**
     * Verifies raw bridge parity for COUNT(*), COUNT(col), SUM/MIN/MAX (int/long/float/double/boolean),
     * LossySumDouble, and SumLongAsDouble including nulls and Kahan/ulp tolerance for doubles.
     */
    public void testPerAggregatorRawVsPageParity() {
        BlockFactory bf = blockFactory();
        int rows = 200;
        int numGroups = 7;

        int[] gids = new int[rows];
        for (int i = 0; i < rows; i++) {
            gids[i] = randomIntBetween(0, numGroups - 1);
        }

        // Build one column per primitive type with nulls
        int[] intVals = new int[rows];
        long[] longVals = new long[rows];
        float[] floatVals = new float[rows];
        double[] doubleVals = new double[rows];
        boolean[] boolVals = new boolean[rows];
        boolean[] nulls = new boolean[rows];

        try (
            IntBlock.Builder ib = bf.newIntBlockBuilder(rows);
            LongBlock.Builder lb = bf.newLongBlockBuilder(rows);
            FloatBlock.Builder fb = bf.newFloatBlockBuilder(rows);
            DoubleBlock.Builder db = bf.newDoubleBlockBuilder(rows);
            BooleanBlock.Builder bb = bf.newBooleanBlockBuilder(rows)
        ) {
            for (int i = 0; i < rows; i++) {
                if (i % 5 == 0) {
                    nulls[i] = true;
                    ib.appendNull();
                    lb.appendNull();
                    fb.appendNull();
                    db.appendNull();
                    bb.appendNull();
                } else {
                    intVals[i] = randomIntBetween(-1000, 1000);
                    longVals[i] = randomIntBetween(-10_000, 10_000);
                    floatVals[i] = (float) (randomDouble() * 100.0 - 50.0);
                    doubleVals[i] = randomDouble() * 1e6 - 5e5;
                    boolVals[i] = randomBoolean();
                    ib.appendInt(intVals[i]);
                    lb.appendLong(longVals[i]);
                    fb.appendFloat(floatVals[i]);
                    db.appendDouble(doubleVals[i]);
                    bb.appendBoolean(boolVals[i]);
                }
            }
            try (
                Block intBlock = ib.build();
                Block longBlock = lb.build();
                Block floatBlock = fb.build();
                Block doubleBlock = db.build();
                Block boolBlock = bb.build()
            ) {
                // COUNT(*): FINAL instance constructed with non-empty channel list must still ignore channels when rawInput == null!
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    null,
                    List.of(),
                    List.of(99),
                    ch -> CountAggregatorFunction.supplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                // COUNT(col)
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    intBlock,
                    List.of(0),
                    List.of(),
                    ch -> CountAggregatorFunction.supplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                // INT aggs
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    intBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new SumIntAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    intBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new MinIntAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    intBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new MaxIntAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                // LONG aggs
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    longBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new MinLongAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    longBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new MaxLongAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    longBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new SumLongAsDoubleAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    true
                );
                // DOUBLE aggs (Kahan compensated + lossy)
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    doubleBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new SumDoubleAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    true
                );
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    doubleBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new LossySumDoubleAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    true
                );
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    doubleBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new MinDoubleAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    doubleBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new MaxDoubleAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                // FLOAT aggs: SumFloat has supportsPartitioning = false so it must not expose the raw bridge.
                try (
                    GroupingAggregatorFunction sumFloatFn = new SumFloatAggregatorFunctionSupplier().groupingAggregator(
                        newDriverContext(bf),
                        List.of(0)
                    )
                ) {
                    assertFalse(sumFloatFn.supportsRawPartitionedCombine());
                }
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    floatBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new MinFloatAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    floatBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new MaxFloatAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                // BOOLEAN aggs
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    boolBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new MinBooleanAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
                assertBridgeParity(
                    bf,
                    gids,
                    numGroups,
                    boolBlock,
                    List.of(0),
                    List.of(99),
                    ch -> new MaxBooleanAggregatorFunctionSupplier().groupingAggregator(newDriverContext(bf), ch),
                    false
                );
            }
        }
    }

    private void assertBridgeParity(
        BlockFactory bf,
        int[] gids,
        int numGroups,
        @Nullable Block rawInput,
        List<Integer> baselineChannels,
        List<Integer> rawChannels,
        Function<List<Integer>, GroupingAggregatorFunction> supplier,
        boolean doubleTolerance
    ) {
        int rows = gids.length;
        if (rawInput != null) {
            rawInput.incRef();
        }
        Block pageBlock = rawInput != null ? rawInput : bf.newConstantBooleanBlockWith(true, rows);
        try (IntVector groupIdsVec = bf.newIntArrayVector(gids, rows)) {
            int[] selectedArr = new int[numGroups];
            for (int g = 0; g < numGroups; g++) {
                selectedArr[g] = g;
            }
            try (
                IntVector selected = bf.newIntArrayVector(selectedArr, numGroups);
                GroupingAggregatorFunction baseFn = supplier.apply(baselineChannels);
                GroupingAggregatorFunction rawFn = supplier.apply(rawChannels);
                GroupingAggregatorEvaluationContext baseCtx = new GroupingAggregatorEvaluationContext(newDriverContext(bf));
                GroupingAggregatorEvaluationContext rawCtx = new GroupingAggregatorEvaluationContext(newDriverContext(bf))
            ) {
                assertTrue(rawFn.supportsRawPartitionedCombine());
                baseFn.maybeEnsureCapacity(numGroups);
                rawFn.maybeEnsureCapacity(numGroups);
                try (
                    Page page = new Page(pageBlock);
                    GroupingAggregatorFunction.AddInput baseAdd = baseFn.prepareProcessRawInputPage(
                        new SeenGroupIds.Range(0, numGroups),
                        page
                    );
                    GroupingAggregatorFunction.AddInput rawAdd = rawFn.prepareProcessRawPartitioned(
                        new SeenGroupIds.Range(0, numGroups),
                        rawInput,
                        rows
                    )
                ) {
                    if (baseAdd != null) {
                        baseAdd.add(0, groupIdsVec);
                    }
                    if (rawAdd != null) {
                        rawAdd.add(0, groupIdsVec);
                    }
                }
                try (
                    var basePrep = baseFn.prepareEvaluateFinal(selected, baseCtx);
                    var rawPrep = rawFn.prepareEvaluateFinal(selected, rawCtx)
                ) {
                    Block[] baseOut = new Block[1];
                    Block[] rawOut = new Block[1];
                    try {
                        basePrep.evaluate(baseOut, 0, selected);
                        rawPrep.evaluate(rawOut, 0, selected);
                        for (int b = 0; b < baseOut.length; b++) {
                            assertEquals(numGroups, rawOut[b].getPositionCount());
                            for (int g = 0; g < numGroups; g++) {
                                assertEquals(baseOut[b].isNull(g), rawOut[b].isNull(g));
                                if (baseOut[b].isNull(g)) {
                                    continue;
                                }
                                if (doubleTolerance && baseOut[b] instanceof DoubleBlock bdb && rawOut[b] instanceof DoubleBlock rdb) {
                                    double bv = bdb.getDouble(bdb.getFirstValueIndex(g));
                                    double rv = rdb.getDouble(rdb.getFirstValueIndex(g));
                                    assertThat(rv, closeTo(bv, Math.max(1e-9, Math.abs(bv) * 1e-12)));
                                } else {
                                    assertEquals(readValue(baseOut[b], g), readValue(rawOut[b], g));
                                }
                            }
                        }
                    } finally {
                        Releasables.close(baseOut);
                        Releasables.close(rawOut);
                    }
                }
            }
        }
    }

    /**
     * r2-N1: SUM(long) near Long.MAX_VALUE overflows to null on the raw partitioned bridge and emits
     * identical warning text and source location as the regular page path.
     */
    public void testSumLongOverflowNullAndWarningsParity() {
        BlockFactory bf = blockFactory();
        int[] gids = new int[] { 0, 1, 0, 1 };
        long[] vals = new long[] { Long.MAX_VALUE, 100L, 10L, 25L };
        try (
            LongBlock.Builder lb = bf.newLongBlockBuilder(vals.length);
            IntVector groupIdsVec = bf.newIntArrayVector(gids, gids.length);
            IntVector selected = bf.newIntArrayVector(new int[] { 0, 1 }, 2)
        ) {
            for (long v : vals) {
                lb.appendLong(v);
            }
            DriverContext baseDc = newDriverContext(bf);
            DriverContext rawDc = newDriverContext(bf);
            try (
                Block rawInput = lb.build();
                GroupingAggregatorFunction baseFn = new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).groupingAggregator(
                    baseDc,
                    List.of(0)
                );
                GroupingAggregatorFunction rawFn = new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).groupingAggregator(
                    rawDc,
                    List.of(99)
                );
                GroupingAggregatorEvaluationContext baseCtx = new GroupingAggregatorEvaluationContext(newDriverContext(bf));
                GroupingAggregatorEvaluationContext rawCtx = new GroupingAggregatorEvaluationContext(newDriverContext(bf))
            ) {
                assertTrue(rawFn.supportsRawPartitionedCombine());
                baseFn.maybeEnsureCapacity(2);
                rawFn.maybeEnsureCapacity(2);
                rawInput.mustIncRef();
                try (
                    Page page = new Page(rawInput);
                    GroupingAggregatorFunction.AddInput baseAdd = baseFn.prepareProcessRawInputPage(new SeenGroupIds.Range(0, 2), page);
                    GroupingAggregatorFunction.AddInput rawAdd = rawFn.prepareProcessRawPartitioned(
                        new SeenGroupIds.Range(0, 2),
                        rawInput,
                        vals.length
                    )
                ) {
                    baseAdd.add(0, groupIdsVec);
                    rawAdd.add(0, groupIdsVec);
                }
                baseDc.finish();
                rawDc.finish();
                assertEquals(baseDc.warnings(), rawDc.warnings());
                assertThat(rawDc.warnings().size(), greaterThan(0));

                try (
                    var basePrep = baseFn.prepareEvaluateFinal(selected, baseCtx);
                    var rawPrep = rawFn.prepareEvaluateFinal(selected, rawCtx)
                ) {
                    Block[] baseOut = new Block[1];
                    Block[] rawOut = new Block[1];
                    try {
                        basePrep.evaluate(baseOut, 0, selected);
                        rawPrep.evaluate(rawOut, 0, selected);
                        assertTrue("overflow group must be null on baseline", baseOut[0].isNull(0));
                        assertTrue("overflow group must be null on raw bridge", rawOut[0].isNull(0));
                        assertFalse(rawOut[0].isNull(1));
                        assertEquals(125L, ((LongBlock) baseOut[0]).getLong(baseOut[0].getFirstValueIndex(1)));
                        assertEquals(125L, ((LongBlock) rawOut[0]).getLong(rawOut[0].getFirstValueIndex(1)));
                    } finally {
                        Releasables.close(baseOut);
                        Releasables.close(rawOut);
                    }
                }
            }
        }
    }

    /**
     * Verifies end-to-end raw partitioned execution through HashAggregationOperator + ParallelHashAggregationOperator
     * for all four eligible fixed-width hash shapes (LONG, INT, LONG_INT, FIXED_LONGS) including nullable keys.
     */
    public void testOperatorEndToEndRawVsPartialParity() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        for (PartitionedBlockHash.RawKeyKind kind : PartitionedBlockHash.RawKeyKind.values()) {
            assertOperatorParityForKind(kind);
        }
    }

    private void assertOperatorParityForKind(PartitionedBlockHash.RawKeyKind kind) {
        BlockFactory bf = blockFactory();
        int pagesCount = 4;
        int rowsPerPage = 64;

        List<BlockHash.GroupSpec> specs = switch (kind) {
            case LONG -> List.of(new BlockHash.GroupSpec(0, ElementType.LONG));
            case INT -> List.of(new BlockHash.GroupSpec(0, ElementType.INT));
            case LONG_INT -> List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.INT));
            case FIXED_LONGS -> List.of(
                new BlockHash.GroupSpec(0, ElementType.LONG),
                new BlockHash.GroupSpec(1, ElementType.INT),
                new BlockHash.GroupSpec(2, ElementType.BOOLEAN)
            );
        };
        int valChannel = specs.size();

        List<Page> rawPages = new ArrayList<>();
        List<Page> partialPages = new ArrayList<>();
        try {
            for (int p = 0; p < pagesCount; p++) {
                Block[] cols = new Block[specs.size() + 1];
                try {
                    for (int k = 0; k < specs.size(); k++) {
                        ElementType t = specs.get(k).elementType();
                        cols[k] = buildKeyBlock(bf, t, rowsPerPage, p * rowsPerPage);
                    }
                    try (IntBlock.Builder vb = bf.newIntBlockBuilder(rowsPerPage)) {
                        for (int r = 0; r < rowsPerPage; r++) {
                            if ((p + r) % 9 == 0) {
                                vb.appendNull();
                            } else {
                                vb.appendInt(randomIntBetween(-50, 50));
                            }
                        }
                        cols[valChannel] = vb.build();
                    }
                    Block[] copy = new Block[cols.length];
                    for (int i = 0; i < cols.length; i++) {
                        cols[i].mustIncRef();
                        copy[i] = cols[i];
                    }
                    rawPages.add(new Page(cols));
                    partialPages.add(new Page(copy));
                } catch (RuntimeException e) {
                    Releasables.close(cols);
                    throw e;
                }
            }

            Map<List<Object>, List<Object>> expected = runTwoStage(bf, specs, valChannel, partialPages, false);
            Map<List<Object>, List<Object>> actual = runTwoStage(bf, specs, valChannel, rawPages, true);
            assertEquals("mismatch for key kind " + kind, expected, actual);
        } finally {
            Releasables.close(rawPages);
            Releasables.close(partialPages);
        }
    }

    private Block buildKeyBlock(BlockFactory bf, ElementType type, int rows, int seedOffset) {
        return switch (type) {
            case LONG -> {
                try (LongBlock.Builder b = bf.newLongBlockBuilder(rows)) {
                    for (int i = 0; i < rows; i++) {
                        if ((seedOffset + i) % 13 == 0) {
                            b.appendNull();
                        } else {
                            b.appendLong((seedOffset + i) % 11);
                        }
                    }
                    yield b.build();
                }
            }
            case INT -> {
                try (IntBlock.Builder b = bf.newIntBlockBuilder(rows)) {
                    for (int i = 0; i < rows; i++) {
                        if ((seedOffset + i) % 11 == 0) {
                            b.appendNull();
                        } else {
                            b.appendInt((seedOffset + i) % 9);
                        }
                    }
                    yield b.build();
                }
            }
            case BOOLEAN -> {
                try (BooleanBlock.Builder b = bf.newBooleanBlockBuilder(rows)) {
                    for (int i = 0; i < rows; i++) {
                        if ((seedOffset + i) % 17 == 0) {
                            b.appendNull();
                        } else {
                            b.appendBoolean((seedOffset + i) % 2 == 0);
                        }
                    }
                    yield b.build();
                }
            }
            default -> throw new IllegalStateException("unexpected key type: " + type);
        };
    }

    /**
     * r2-N2: multivalued key block OR multivalued aggregate-input block triggers bailout, flushes already buffered
     * raw rows as a PartitionedRawAggregationBlock, processes the MV page + remaining pages on the partial path,
     * and matches the baseline result.
     */
    public void testMultivalueKeyAndAggInputBailout() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        assertBailoutParity(true);
        assertBailoutParity(false);
    }

    private void assertBailoutParity(boolean mvOnKey) {
        BlockFactory bf = blockFactory();
        List<BlockHash.GroupSpec> specs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG));
        List<Page> rawPages = new ArrayList<>();
        List<Page> basePages = new ArrayList<>();
        try {
            // Page 0: single-valued (buffered in RawPartitionedBuffer)
            addSvPage(bf, rawPages, basePages, new long[] { 1, 2, 3, 2 }, new int[] { 10, 20, 30, 5 });
            // Page 1: MV on key OR MV on agg-input
            try (LongBlock.Builder kb = bf.newLongBlockBuilder(8); IntBlock.Builder vb = bf.newIntBlockBuilder(8)) {
                if (mvOnKey) {
                    kb.beginPositionEntry().appendLong(1).appendLong(4).endPositionEntry();
                    vb.appendInt(7);
                    kb.appendLong(2);
                    vb.appendInt(8);
                } else {
                    kb.appendLong(1);
                    vb.beginPositionEntry().appendInt(7).appendInt(9).endPositionEntry();
                    kb.appendLong(4);
                    vb.appendInt(8);
                }
                Block k = kb.build();
                Block v = vb.build();
                k.mustIncRef();
                v.mustIncRef();
                rawPages.add(new Page(k, v));
                basePages.add(new Page(k, v));
            }
            // Page 2: single-valued after bailout (must stay on partial path)
            addSvPage(bf, rawPages, basePages, new long[] { 1, 4, 5 }, new int[] { 1, 2, 3 });

            Map<List<Object>, List<Object>> expected = runTwoStage(bf, specs, 1, basePages, false);
            Map<List<Object>, List<Object>> actual = runTwoStage(bf, specs, 1, rawPages, true);
            assertEquals("mvOnKey=" + mvOnKey, expected, actual);
        } finally {
            Releasables.close(rawPages);
            Releasables.close(basePages);
        }
    }

    private void addSvPage(BlockFactory bf, List<Page> a, List<Page> b, long[] keys, int[] vals) {
        try (LongBlock.Builder kb = bf.newLongBlockBuilder(keys.length); IntBlock.Builder vb = bf.newIntBlockBuilder(vals.length)) {
            for (int i = 0; i < keys.length; i++) {
                kb.appendLong(keys[i]);
                vb.appendInt(vals[i]);
            }
            Block k = kb.build();
            Block v = vb.build();
            k.mustIncRef();
            v.mustIncRef();
            a.add(new Page(k, v));
            b.add(new Page(k, v));
        }
    }

    private Map<List<Object>, List<Object>> runTwoStage(
        BlockFactory bf,
        List<BlockHash.GroupSpec> specs,
        int valChannel,
        List<Page> inputPages,
        boolean rawEnabled
    ) {
        var parallelCfg = new HashAggregationOperator.ParallelConfig(executor(), 2, 2, 4, 1L);
        List<GroupingAggregator.Factory> initialAggs = List.of(
            CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of()),
            CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of(valChannel)),
            new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of(valChannel))
        );
        List<GroupingAggregator.Factory> finalAggs = List.of(
            CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.FINAL, List.of(valChannel, valChannel + 1)),
            CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.FINAL, List.of(valChannel + 2, valChannel + 3)),
            new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.FINAL, List.of(valChannel + 4, valChannel + 5))
        );
        List<BlockHash.GroupSpec> finalSpecs = new ArrayList<>();
        for (int i = 0; i < specs.size(); i++) {
            finalSpecs.add(new BlockHash.GroupSpec(i, specs.get(i).elementType()));
        }

        List<Page> emitted = new ArrayList<>();
        try (
            Operator initial = new HashAggregationOperator.Builder().groups(specs)
                .mode(AggregatorMode.INITIAL)
                .aggregators(initialAggs)
                .partialEmit(1, 0.0)
                .parallelConfig(parallelCfg)
                .allowPartitionedOutput(true)
                .allowRawPartitionedOutput(rawEnabled)
                .build()
                .get(newDriverContext(bf))
        ) {
            for (Page p : inputPages) {
                initial.addInput(p);
                drain(initial, emitted);
            }
            inputPages.clear();
            initial.finish();
            drain(initial, emitted);

            Operator finalOp = new HashAggregationOperator.Builder().groups(finalSpecs)
                .mode(AggregatorMode.FINAL)
                .aggregators(finalAggs)
                .partialEmit(1, 0.0)
                .parallelConfig(parallelCfg)
                .allowPartitionedOutput(true)
                .build()
                .get(newDriverContext(bf));
            try {
                for (Page p : emitted) {
                    finalOp.addInput(p);
                }
                emitted.clear();
                finalOp = finalOp.tryPromote(newDriverContext(bf));
                finalOp.finish();
                while (finalOp.isFinished() == false) {
                    Page out = finalOp.getOutput();
                    if (out != null) {
                        emitted.add(out);
                    } else {
                        Thread.yield();
                    }
                }
                Map<List<Object>, List<Object>> rows = new HashMap<>();
                for (Page p : emitted) {
                    for (int r = 0; r < p.getPositionCount(); r++) {
                        List<Object> k = new ArrayList<>(specs.size());
                        for (int c = 0; c < specs.size(); c++) {
                            k.add(readValue(p.getBlock(c), r));
                        }
                        List<Object> v = new ArrayList<>(finalAggs.size());
                        for (int c = specs.size(); c < p.getBlockCount(); c++) {
                            v.add(readValue(p.getBlock(c), r));
                        }
                        assertNull("duplicate key " + k + " for rawEnabled=" + rawEnabled, rows.put(k, v));
                    }
                }
                return rows;
            } finally {
                Releasables.close(finalOp);
            }
        } finally {
            Releasables.close(emitted);
        }
    }

    private void drain(Operator op, List<Page> out) {
        Page p;
        while ((p = op.getOutput()) != null) {
            out.add(p);
        }
    }

    /**
     * m4: injecting a CircuitBreakingException inside AddInput.add during PartitionedHashAggregations.Combiner.combine(p)
     * releases the wrapper page, groupIds vector, and every remaining raw per-partition array (0 B retained).
     */
    public void testCircuitBreakingExceptionInsideAddInputLeaksZeroBytes() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        CircuitBreaker breaker = new TrackingCircuitBreaker();
        BlockFactory bf = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        DriverContext dc = newDriverContext(bf);
        AtomicBoolean throwNow = new AtomicBoolean(false);

        var layout = new PartitionedBlockHash.RawKeyLayout(
            PartitionedBlockHash.RawKeyKind.LONG,
            new int[] { 0 },
            new ElementType[] { ElementType.LONG },
            1,
            null,
            null,
            false
        );
        var descs = new GroupingAggregatorFunction.RawInputDesc[] {
            new GroupingAggregatorFunction.RawInputDesc(false, 1, ElementType.INT),
            new GroupingAggregatorFunction.RawInputDesc(false, 2, ElementType.LONG) };
        var buf = new RawPartitionedBuffer(breaker, layout, descs);
        int targetPartition;
        try (
            LongBlock.Builder kb = bf.newLongBlockBuilder(8);
            IntBlock.Builder ib = bf.newIntBlockBuilder(8);
            LongBlock.Builder vb = bf.newLongBlockBuilder(8)
        ) {
            kb.appendLong(42L);
            ib.appendInt(7);
            vb.appendLong(99L);
            kb.appendLong(42L);
            ib.appendInt(8);
            vb.appendLong(100L);
            targetPartition = LongSwissHash.partition(42L);
            try (Page page = new Page(kb.build(), ib.build(), vb.build())) {
                assertTrue(buf.scatter(page));
            }
        }

        PartitionedRawAggregationBlock rawBlock = buf.takeToRawBlock(bf);
        buf.close();

        GroupingAggregator.Factory throwingFactory = new GroupingAggregator.Factory() {
            @Override
            public GroupingAggregator apply(DriverContext ctx) {
                GroupingAggregatorFunction fn = new GroupingAggregatorFunction() {
                    @Override
                    public int intermediateBlockCount() {
                        return 1;
                    }

                    @Override
                    public AddInput prepareProcessRawInputPage(SeenGroupIds seenGroupIds, Page page) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public void addIntermediateInput(int positionOffset, IntVector groupIds, Page page) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public void addIntermediateInput(int positionOffset, IntArrayBlock groupIds, Page page) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public void addIntermediateInput(int positionOffset, IntBigArrayBlock groupIds, Page page) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public boolean supportsRawPartitionedCombine() {
                        return true;
                    }

                    @Override
                    public AddInput prepareProcessRawPartitioned(SeenGroupIds seenGroupIds, @Nullable Block rawInput, int rowCount) {
                        return new AddInput() {
                            @Override
                            public void add(int positionOffset, IntArrayBlock groupIds) {
                                fail();
                            }

                            @Override
                            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                                fail();
                            }

                            @Override
                            public void add(int positionOffset, IntVector groupIds) {
                                if (throwNow.get()) {
                                    throw new CircuitBreakingException("injected inside addInput.add", CircuitBreaker.Durability.TRANSIENT);
                                }
                            }

                            @Override
                            public void close() {}
                        };
                    }

                    @Override
                    public PreparedForEvaluation prepareEvaluateIntermediate(IntVector selected, GroupingAggregatorEvaluationContext c) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public PreparedForEvaluation prepareEvaluateFinal(IntVector selected, GroupingAggregatorEvaluationContext c) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds) {}

                    @Override
                    public void close() {}
                };
                return new GroupingAggregator(fn, AggregatorMode.FINAL);
            }

            @Override
            public String describe() {
                return "throwing";
            }
        };

        var parts = new PartitionedHashAggregations(breaker);
        try {
            parts.addPartitionedBlocks(List.of(rawBlock));
            rawBlock.close();
            try (
                HashAggregationOperator op = new HashAggregationOperator.Builder().groups(
                    List.of(new BlockHash.GroupSpec(0, ElementType.LONG))
                ).mode(AggregatorMode.FINAL).aggregators(List.of(throwingFactory, throwingFactory)).build().get(dc);
                PartitionedHashAggregations.Combiner combiner = parts.newCombiner(op)
            ) {
                throwNow.set(true);
                expectThrows(CircuitBreakingException.class, () -> combiner.combine(targetPartition));
            }
        } finally {
            parts.close();
        }
        assertEquals("expected 0 leaked bytes after CBE inside addInput.add", 0L, breaker.getUsed());
    }

    public void testCircuitBreakingExceptionDuringRawScatterReleasesPageBlocksAndLeaksZeroBytes() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        AtomicBoolean throwOnReserve = new AtomicBoolean(false);
        AtomicInteger scatterReserves = new AtomicInteger(0);
        CircuitBreaker delegate = new TrackingCircuitBreaker();
        CircuitBreaker breaker = new CircuitBreaker() {
            @Override
            public void circuitBreak(String fieldName, long bytesNeeded) {
                delegate.circuitBreak(fieldName, bytesNeeded);
            }

            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                // Fail on the second reservation during scatter so rawBuffer also holds partial allocations.
                if (throwOnReserve.get() && bytes > 0 && scatterReserves.incrementAndGet() >= 2) {
                    throw new CircuitBreakingException("injected scatter CBE", bytes, getLimit(), getDurability());
                }
                delegate.addEstimateBytesAndMaybeBreak(bytes, label);
            }

            @Override
            public void addWithoutBreaking(long bytes) {
                delegate.addWithoutBreaking(bytes);
            }

            @Override
            public void addWithoutBreaking(long bytes, String label) {
                delegate.addWithoutBreaking(bytes, label);
            }

            @Override
            public long getUsed() {
                return delegate.getUsed();
            }

            @Override
            public long getLimit() {
                return delegate.getLimit();
            }

            @Override
            public double getOverhead() {
                return delegate.getOverhead();
            }

            @Override
            public long getTrippedCount() {
                return delegate.getTrippedCount();
            }

            @Override
            public String getName() {
                return delegate.getName();
            }

            @Override
            public Durability getDurability() {
                return delegate.getDurability();
            }

            @Override
            public void setLimitAndOverhead(long limit, double overhead) {
                delegate.setLimitAndOverhead(limit, overhead);
            }
        };
        var bf = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        var dc = newDriverContext(bf);
        var countAgg = CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of());
        var sumAgg = new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of(1));
        int n = 64;
        var parallelCfg = new HashAggregationOperator.ParallelConfig(executor(), 2, 2, 4, 1L);
        try (
            HashAggregationOperator op = new HashAggregationOperator.Builder().groups(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)))
                .mode(AggregatorMode.INITIAL)
                .aggregators(List.of(countAgg, sumAgg))
                .partialEmit(1, 0.0)
                .parallelConfig(parallelCfg)
                .allowPartitionedOutput(true)
                .allowRawPartitionedOutput(true)
                .build()
                .get(dc)
        ) {
            try (LongBlock.Builder kb = bf.newLongBlockBuilder(n); IntBlock.Builder vb = bf.newIntBlockBuilder(n)) {
                for (int i = 0; i < n; i++) {
                    kb.appendLong(i);
                    vb.appendInt(i * 3);
                }
                Page page = new Page(kb.build(), vb.build());
                throwOnReserve.set(true);
                expectThrows(CircuitBreakingException.class, () -> op.addInput(page));
            }
        }
        assertTrue("expected scatter to trigger CBE", scatterReserves.get() >= 2);
        assertEquals("expected 0 leaked bytes after CBE during raw scatter", 0L, breaker.getUsed());
    }

    public void testRawScatterEmitsPeriodicallyBeforeFinish() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        assertRawPeriodicEmit(128, Long.MAX_VALUE);
        assertRawPeriodicEmit(Integer.MAX_VALUE, 16_384L);
    }

    private void assertRawPeriodicEmit(int rowThreshold, long byteThreshold) {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(CircuitBreaker.REQUEST, Long.MAX_VALUE);
        BlockFactory bf = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        int pagesCount = 12;
        int rowsPerPage = 64;
        List<BlockHash.GroupSpec> specs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG));
        int valChannel = 1;

        List<Page> rawPages = new ArrayList<>();
        List<Page> partialPages = new ArrayList<>();
        try {
            for (int p = 0; p < pagesCount; p++) {
                try (LongBlock.Builder kb = bf.newLongBlockBuilder(rowsPerPage); IntBlock.Builder vb = bf.newIntBlockBuilder(rowsPerPage)) {
                    for (int r = 0; r < rowsPerPage; r++) {
                        long key = ((long) p * rowsPerPage + r) % 300;
                        int val = (p + r) % 17 - 8;
                        kb.appendLong(key);
                        vb.appendInt(val);
                    }
                    LongBlock k = kb.build();
                    IntBlock v = vb.build();
                    k.mustIncRef();
                    v.mustIncRef();
                    rawPages.add(new Page(k, v));
                    partialPages.add(new Page(k, v));
                }
            }
        } catch (RuntimeException e) {
            Releasables.close(rawPages);
            Releasables.close(partialPages);
            throw e;
        }

        var parallelCfg = new HashAggregationOperator.ParallelConfig(executor(), 2, 2, rowThreshold, byteThreshold);
        var countAllInitial = CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of());
        var countColInitial = CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of(valChannel));
        var sumInitial = new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of(valChannel));

        List<Page> emittedRaw = new ArrayList<>();
        int rawBlocksBeforeFinish = 0;
        long maxBufferedBytes = 0L;
        DriverContext initialCtx = newDriverContext(bf);
        try (
            HashAggregationOperator initial = new HashAggregationOperator.Builder().groups(specs)
                .mode(AggregatorMode.INITIAL)
                .aggregators(List.of(countAllInitial, countColInitial, sumInitial))
                .partialEmit(1, 0.0)
                .parallelConfig(parallelCfg)
                .allowPartitionedOutput(true)
                .allowRawPartitionedOutput(true)
                .build()
                .get(initialCtx)
        ) {
            for (Page page : rawPages) {
                while (initial.needsInput() == false) {
                    Page out = initial.getOutput();
                    if (out != null) {
                        emittedRaw.add(out);
                        rawBlocksBeforeFinish++;
                    }
                }
                initial.addInput(page);
                maxBufferedBytes = Math.max(maxBufferedBytes, initial.rawBufferReservedBytesForTest());
                while (initial.canProduceMoreDataWithoutExtraInput()) {
                    Page out = initial.getOutput();
                    if (out != null) {
                        emittedRaw.add(out);
                        rawBlocksBeforeFinish++;
                        assertEquals("rawBuffer must be empty after periodic emit", 0L, initial.rawBufferReservedBytesForTest());
                    }
                }
            }
            rawPages.clear();
            assertThat("expected raw blocks emitted before finish()", rawBlocksBeforeFinish, greaterThan(1));
            if (byteThreshold < Long.MAX_VALUE) {
                assertTrue("expected bounded raw buffer bytes, got " + maxBufferedBytes, maxBufferedBytes < byteThreshold * 2);
            }

            initial.finish();
            while (initial.isFinished() == false) {
                Page out = initial.getOutput();
                if (out != null) {
                    emittedRaw.add(out);
                }
            }
        }

        // Verify exact parity against normal partial aggregation and 0 B retained on close.
        try {
            Map<List<Object>, List<Object>> expected = runTwoStage(bf, specs, valChannel, partialPages, false);
            var countAllFinal = CountAggregatorFunction.supplier()
                .groupingAggregatorFactory(AggregatorMode.FINAL, List.of(valChannel, valChannel + 1));
            var countColFinal = CountAggregatorFunction.supplier()
                .groupingAggregatorFactory(AggregatorMode.FINAL, List.of(valChannel + 2, valChannel + 3));
            var sumFinal = new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(
                AggregatorMode.FINAL,
                List.of(valChannel + 4, valChannel + 5)
            );
            Map<List<Object>, List<Object>> actual = new HashMap<>();
            DriverContext finalCtx = newDriverContext(bf);
            try (
                HashAggregationOperator rawFinal = new HashAggregationOperator.Builder().groups(specs)
                    .mode(AggregatorMode.FINAL)
                    .aggregators(List.of(countAllFinal, countColFinal, sumFinal))
                    .parallelConfig(parallelCfg)
                    .build()
                    .get(finalCtx)
            ) {
                Operator current = rawFinal;
                boolean promoted = false;
                try {
                    for (Page p : emittedRaw) {
                        if (promoted == false && p.getBlockCount() == 1 && p.getBlock(0) instanceof PartitionedRawAggregationBlock) {
                            current.addInput(p);
                            Operator next = current.tryPromote(finalCtx);
                            if (next != current) {
                                current = next;
                                promoted = true;
                            }
                        } else {
                            while (current.needsInput() == false) {
                                Page out = current.getOutput();
                                if (out != null) {
                                    collectFinalRows(out, specs.size(), actual);
                                }
                            }
                            current.addInput(p);
                        }
                    }
                    emittedRaw.clear();
                    current.finish();
                    while (current.isFinished() == false) {
                        Page out = current.getOutput();
                        if (out != null) {
                            collectFinalRows(out, specs.size(), actual);
                        }
                    }
                } finally {
                    if (promoted) {
                        Releasables.close(current);
                    }
                }
            }
            assertEquals("parity mismatch for rowThreshold=" + rowThreshold + " byteThreshold=" + byteThreshold, expected, actual);
        } finally {
            Releasables.close(emittedRaw);
            Releasables.close(partialPages);
            Releasables.close(rawPages);
        }
        assertEquals("expected 0 leaked bytes after close", 0L, breaker.getUsed());
    }

    private static void collectFinalRows(Page out, int keyCount, Map<List<Object>, List<Object>> dest) {
        try {
            for (int r = 0; r < out.getPositionCount(); r++) {
                List<Object> k = new ArrayList<>(keyCount);
                for (int i = 0; i < keyCount; i++) {
                    k.add(readValue(out.getBlock(i), r));
                }
                List<Object> v = new ArrayList<>(out.getBlockCount() - keyCount);
                for (int i = keyCount; i < out.getBlockCount(); i++) {
                    v.add(readValue(out.getBlock(i), r));
                }
                dest.put(k, v);
            }
        } finally {
            out.releaseBlocks();
        }
    }

    public void testRawBlockWriteToThrowsUnsupportedOperation() {
        BlockFactory bf = blockFactory();
        var layout = new PartitionedBlockHash.RawKeyLayout(
            PartitionedBlockHash.RawKeyKind.LONG,
            new int[] { 0 },
            new ElementType[] { ElementType.LONG },
            1,
            null,
            null,
            false
        );
        var buf = new RawPartitionedBuffer(
            bf.breaker(),
            layout,
            new GroupingAggregatorFunction.RawInputDesc[] { new GroupingAggregatorFunction.RawInputDesc(true, -1, null) }
        );
        try (PartitionedRawAggregationBlock block = buf.takeToRawBlock(bf)) {
            assertThat(block, notNullValue());
            expectThrows(UnsupportedOperationException.class, () -> block.writeTo(null));
        } finally {
            buf.close();
        }
    }

    private static Object readValue(Block b, int row) {
        if (b.isNull(row)) {
            return null;
        }
        int vi = b.getFirstValueIndex(row);
        return switch (b.elementType()) {
            case LONG -> ((LongBlock) b).getLong(vi);
            case INT -> ((IntBlock) b).getInt(vi);
            case DOUBLE -> ((DoubleBlock) b).getDouble(vi);
            case FLOAT -> ((FloatBlock) b).getFloat(vi);
            case BOOLEAN -> ((BooleanBlock) b).getBoolean(vi);
            default -> throw new IllegalStateException("unexpected type: " + b.elementType());
        };
    }
}
