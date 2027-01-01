/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.CountAggregatorFunction;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.SumIntAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.ValuesBytesRefAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.ValuesLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.PartitionedAggregationBlock;
import org.elasticsearch.compute.spill.FramedRunLayout;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.spill.spi.SpillLimitExceededException;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.FakeCpuClock;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class ParallelHashAggregationOperatorTests extends ComputeTestCase {
    private static final String ESQL_TEST_EXECUTOR = "esql_test_executor";
    private static final String SMALL_TEST_EXECUTOR = "esql_small_test_executor";

    private TestThreadPool threadPool;
    private final List<DriverContext> driverContexts = Collections.synchronizedList(new ArrayList<>());
    private final List<MemorySpillStore> stores = Collections.synchronizedList(new ArrayList<>());

    protected final DriverContext driverContext() {
        return driverContext(blockFactory());
    }

    protected final DriverContext crankyDriverContext() {
        return driverContext(crankyBlockFactory());
    }

    Executor randomWorkerExecutor() {
        return threadPool.executor(randomFrom(ESQL_TEST_EXECUTOR, SMALL_TEST_EXECUTOR));
    }

    protected DriverContext driverContext(BlockFactory blockFactory) {
        var driverContext = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
        driverContexts.add(driverContext);
        return driverContext;
    }

    public void testLowCardinalityFinalValuesPromotesViaStateBytes() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        DriverContext ctx = driverContext();
        BlockFactory bf = ctx.blockFactory();
        int numKeys = 16; // Far below partitionKeysThreshold
        int valuesPerKey = 500;
        List<Page> pages = new ArrayList<>();
        Map<Integer, Set<Long>> expected = new HashMap<>();
        boolean handedOff = false;
        try {
            for (int round = 0; round < 2; round++) {
                try (
                    IntBlock.Builder keys = bf.newIntBlockBuilder(numKeys);
                    LongBlock.Builder vals = bf.newLongBlockBuilder(numKeys * valuesPerKey)
                ) {
                    for (int k = 0; k < numKeys; k++) {
                        keys.appendInt(k);
                        vals.beginPositionEntry();
                        Set<Long> set = expected.computeIfAbsent(k, ignored -> new HashSet<>());
                        for (int i = 0; i < valuesPerKey; i++) {
                            long v = round * 1_000L + i + k * 10_000L;
                            vals.appendLong(v);
                            set.add(v);
                        }
                        vals.endPositionEntry();
                    }
                    pages.add(new Page(keys.build(), vals.build()));
                }
            }

            List<GroupingAggregator.Factory> aggs = List.of(new GroupingAggregator.Factory() {
                @Override
                public GroupingAggregator apply(DriverContext dc) {
                    return new GroupingAggregator(
                        new ValuesLongAggregatorFunctionSupplier().groupingAggregator(dc, List.of(1)),
                        AggregatorMode.FINAL
                    );
                }

                @Override
                public String describe() {
                    return "values_long_final";
                }
            });
            var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.INT));
            Function<DriverContext, BlockHash> hashSupplier = dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true);
            // 1 MiB threshold -> FINAL state trigger is 128 KiB, while ValuesLong state (~736 KiB incl. keyPages)
            // stays below 1 MiB and IntBlockHash key bytes for 16 keys are < 1 KiB.
            long threshold = 1024L * 1024L;
            var parallelConfig = new HashAggregationOperator.ParallelConfig(
                randomWorkerExecutor(),
                4,
                8,
                HashAggregationOperator.DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD,
                threshold
            );

            DriverContext promoteCtx = driverContext();
            HashAggregationOperator op = new HashAggregationOperator(
                AggregatorMode.FINAL,
                aggs,
                hashSupplier,
                HashAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
                HashAggregationOperator.DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD,
                1024,
                null,
                promoteCtx,
                parallelConfig,
                false
            );
            Operator promoted = op;
            handedOff = true;
            int consumed = 0;
            try {
                for (Page p : pages) {
                    consumed++;
                    op.addInput(p);
                }
                long stateBytes = op.estimatedAggregatorStateBytesForPartitioning();
                assertTrue("expected stateBytes >= threshold/8, got " + stateBytes, stateBytes >= threshold / 8);
                assertTrue("expected stateBytes < threshold, got " + stateBytes, stateBytes < threshold);
                assertFalse(
                    "total bytes must stay below unscaled partitioningMemoryThreshold so the FINAL state trigger is exercised",
                    op.partitioningThresholdReached()
                );
                promoted = op.tryPromote(promoteCtx);
                assertTrue(
                    "expected promotion to ParallelHashAggregationOperator, got " + promoted,
                    promoted instanceof ParallelHashAggregationOperator
                );
                promoted.finish();
                Map<Integer, Set<Long>> actual = new HashMap<>();
                while (promoted.isFinished() == false) {
                    Page out = promoted.getOutput();
                    if (out == null) {
                        if (promoted.isFinished()) {
                            break;
                        }
                        try {
                            Thread.sleep(1L);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                        continue;
                    }
                    try (out) {
                        IntBlock keyBlock = out.getBlock(0);
                        Block valBlock = out.getBlock(1);
                        for (int r = 0; r < out.getPositionCount(); r++) {
                            int k = keyBlock.getInt(r);
                            Object v = BlockUtils.toJavaObject(valBlock, r);
                            Set<Long> set = new HashSet<>();
                            if (v instanceof List<?> list) {
                                for (Object item : list) {
                                    set.add((Long) item);
                                }
                            } else if (v != null) {
                                set.add((Long) v);
                            }
                            actual.put(k, set);
                        }
                    }
                }
                assertEquals(expected, actual);
            } finally {
                if (promoted != op) {
                    Releasables.close(promoted);
                } else {
                    Releasables.close(op);
                }
                if (consumed < pages.size()) {
                    Releasables.close(pages.subList(consumed, pages.size()));
                }
            }
        } finally {
            if (handedOff == false) {
                Releasables.close(pages);
            }
        }
    }

    public void testKeyOnlyFinalSumDoesNotPromoteBelowThreshold() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long threshold = 1024L * 1024L;
        int numKeys = 16;
        int keyLen = 20 * 1024; // ~320 KiB total: strictly between threshold/8 (128 KiB) and threshold (1 MiB)
        DriverContext ctx = driverContext();
        BlockFactory bf = ctx.blockFactory();
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.BYTES_REF));
        Function<DriverContext, BlockHash> hashSupplier = dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true);
        List<GroupingAggregator.Factory> aggs = List.of(new GroupingAggregator.Factory() {
            @Override
            public GroupingAggregator apply(DriverContext dc) {
                return new GroupingAggregator(
                    new SumIntAggregatorFunctionSupplier().groupingAggregator(dc, List.of(1, 2)),
                    AggregatorMode.FINAL
                );
            }

            @Override
            public String describe() {
                return "sum_int_final";
            }
        });
        var parallelConfig = new HashAggregationOperator.ParallelConfig(
            randomWorkerExecutor(),
            4,
            8,
            HashAggregationOperator.DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD,
            threshold
        );
        try (
            HashAggregationOperator op = new HashAggregationOperator(
                AggregatorMode.FINAL,
                aggs,
                hashSupplier,
                HashAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
                HashAggregationOperator.DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD,
                1024,
                null,
                ctx,
                parallelConfig,
                false
            )
        ) {
            try (
                BytesRefBlock.Builder keys = bf.newBytesRefBlockBuilder(numKeys);
                LongBlock.Builder sums = bf.newLongBlockBuilder(numKeys);
                BooleanBlock.Builder seen = bf.newBooleanBlockBuilder(numKeys)
            ) {
                byte[] buf = new byte[keyLen];
                for (int k = 0; k < numKeys; k++) {
                    buf[0] = (byte) k;
                    keys.appendBytesRef(new BytesRef(buf));
                    sums.appendLong(k);
                    seen.appendBoolean(true);
                }
                op.addInput(new Page(keys.build(), sums.build(), seen.build()));
            }
            long keyBytes = ((PartitionedBlockHash) op.blockHash).estimatedBytesForPartitioning();
            assertEquals(0L, op.estimatedAggregatorStateBytesForPartitioning());
            assertTrue("expected keyBytes >= threshold/8, got " + keyBytes, keyBytes >= threshold / 8);
            assertTrue("expected keyBytes < threshold, got " + keyBytes, keyBytes < threshold);
            assertSame(op, op.tryPromote(ctx));
        }
    }

    public void testTinyFinalValuesDoesNotPromoteBelowScaledThreshold() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long threshold = 1024L * 1024L;
        int numKeys = 8;
        int valuesPerKey = 4;
        DriverContext ctx = driverContext();
        BlockFactory bf = ctx.blockFactory();
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.INT));
        Function<DriverContext, BlockHash> hashSupplier = dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true);
        List<GroupingAggregator.Factory> aggs = List.of(new GroupingAggregator.Factory() {
            @Override
            public GroupingAggregator apply(DriverContext dc) {
                return new GroupingAggregator(
                    new ValuesLongAggregatorFunctionSupplier().groupingAggregator(dc, List.of(1)),
                    AggregatorMode.FINAL
                );
            }

            @Override
            public String describe() {
                return "values_long_final";
            }
        });
        var parallelConfig = new HashAggregationOperator.ParallelConfig(
            randomWorkerExecutor(),
            4,
            8,
            HashAggregationOperator.DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD,
            threshold
        );
        try (
            HashAggregationOperator op = new HashAggregationOperator(
                AggregatorMode.FINAL,
                aggs,
                hashSupplier,
                HashAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
                HashAggregationOperator.DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD,
                1024,
                null,
                ctx,
                parallelConfig,
                false
            )
        ) {
            try (
                IntBlock.Builder keys = bf.newIntBlockBuilder(numKeys);
                LongBlock.Builder vals = bf.newLongBlockBuilder(numKeys * valuesPerKey)
            ) {
                for (int k = 0; k < numKeys; k++) {
                    keys.appendInt(k);
                    vals.beginPositionEntry();
                    for (int i = 0; i < valuesPerKey; i++) {
                        vals.appendLong(k * 100L + i);
                    }
                    vals.endPositionEntry();
                }
                op.addInput(new Page(keys.build(), vals.build()));
            }
            long stateBytes = op.estimatedAggregatorStateBytesForPartitioning();
            assertTrue("expected stateBytes < threshold/8, got " + stateBytes, stateBytes < threshold / 8);
            assertFalse(op.partitioningThresholdReached());
            assertSame(op, op.tryPromote(ctx));
        }
    }

    public void testSingleGroupFinalValuesDoesNotPromote() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long threshold = 1024L * 1024L;
        int valuesPerPage = 16_384; // > threshold/8 (128 KiB) for a single group
        DriverContext ctx = driverContext();
        BlockFactory bf = ctx.blockFactory();
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.INT));
        Function<DriverContext, BlockHash> hashSupplier = dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true);
        List<GroupingAggregator.Factory> aggs = List.of(new GroupingAggregator.Factory() {
            @Override
            public GroupingAggregator apply(DriverContext dc) {
                return new GroupingAggregator(
                    new ValuesLongAggregatorFunctionSupplier().groupingAggregator(dc, List.of(1)),
                    AggregatorMode.FINAL
                );
            }

            @Override
            public String describe() {
                return "values_long_final";
            }
        });
        var parallelConfig = new HashAggregationOperator.ParallelConfig(
            randomWorkerExecutor(),
            4,
            8,
            HashAggregationOperator.DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD,
            threshold
        );
        HashAggregationOperator op = new HashAggregationOperator(
            AggregatorMode.FINAL,
            aggs,
            hashSupplier,
            HashAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
            HashAggregationOperator.DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD,
            1024,
            null,
            ctx,
            parallelConfig,
            false
        );
        Operator promoted = op;
        try {
            // Single group crossing threshold/8 stays unpartitioned.
            try (IntBlock.Builder keys = bf.newIntBlockBuilder(1); LongBlock.Builder vals = bf.newLongBlockBuilder(valuesPerPage)) {
                keys.appendInt(0);
                vals.beginPositionEntry();
                for (int i = 0; i < valuesPerPage; i++) {
                    vals.appendLong(i);
                }
                vals.endPositionEntry();
                op.addInput(new Page(keys.build(), vals.build()));
            }
            long stateBytes = op.estimatedAggregatorStateBytesForPartitioning();
            assertEquals(1, op.blockHash.numKeys());
            assertTrue("expected stateBytes >= threshold/8, got " + stateBytes, stateBytes >= threshold / 8);
            assertSame(op, op.tryPromote(ctx));

            // Even crossing the full memory threshold for the sole group must not promote.
            int round = 1;
            while (op.partitioningThresholdReached() == false) {
                try (IntBlock.Builder keys = bf.newIntBlockBuilder(1); LongBlock.Builder vals = bf.newLongBlockBuilder(valuesPerPage)) {
                    keys.appendInt(0);
                    vals.beginPositionEntry();
                    long base = round * 100_000L;
                    for (int i = 0; i < valuesPerPage; i++) {
                        vals.appendLong(base + i);
                    }
                    vals.endPositionEntry();
                    op.addInput(new Page(keys.build(), vals.build()));
                }
                round++;
            }
            assertEquals(1, op.blockHash.numKeys());
            assertTrue(op.partitioningThresholdReached());
            assertSame(op, op.tryPromote(ctx));

            // Once a second group arrives, parallel partitioning can fan out and promotion fires.
            try (IntBlock.Builder keys = bf.newIntBlockBuilder(1); LongBlock.Builder vals = bf.newLongBlockBuilder(1)) {
                keys.appendInt(1);
                vals.beginPositionEntry();
                vals.appendLong(42L);
                vals.endPositionEntry();
                op.addInput(new Page(keys.build(), vals.build()));
            }
            assertEquals(2, op.blockHash.numKeys());
            promoted = op.tryPromote(ctx);
            assertTrue(
                "expected promotion once a second group arrives, got " + promoted,
                promoted instanceof ParallelHashAggregationOperator
            );
        } finally {
            Releasables.close(promoted);
        }
    }

    public void testSmall() {
        HashAggregationOperator.ParallelConfig config = new HashAggregationOperator.ParallelConfig(
            randomWorkerExecutor(),
            randomIntBetween(1, 32),
            randomIntBetween(1, 1024),
            randomIntBetween(1, 256)
        );
        DriverContext driverContext = driverContext();
        runTest(between(100, 1000), randomBoolean(), randomBoolean(), driverContext.blockFactory(), driverContext, config);
    }

    public void testLarge() {
        HashAggregationOperator.ParallelConfig config = new HashAggregationOperator.ParallelConfig(
            randomWorkerExecutor(),
            randomIntBetween(1, 32),
            randomIntBetween(1, 1024),
            randomIntBetween(256, 4 * 1024)
        );
        DriverContext driverContext = driverContext();
        runTest(between(10 * 1024, 100 * 1000), randomBoolean(), randomBoolean(), driverContext.blockFactory(), driverContext(), config);
    }

    public void testRejectionButOkay() {
        HashAggregationOperator.ParallelConfig config = new HashAggregationOperator.ParallelConfig(
            threadPool.executor(SMALL_TEST_EXECUTOR),
            randomIntBetween(1, 32),
            randomIntBetween(1, 1024),
            randomIntBetween(256, 4 * 1024)
        );
        DriverContext driverContext = driverContext();
        runTest(between(10 * 1024, 100 * 1000), randomBoolean(), randomBoolean(), driverContext.blockFactory(), driverContext(), config);
    }

    public void testCranky() {
        HashAggregationOperator.ParallelConfig config = new HashAggregationOperator.ParallelConfig(
            randomWorkerExecutor(),
            randomIntBetween(1, 32),
            randomIntBetween(1, 1024),
            randomIntBetween(256, 1024)
        );
        try {
            runTest(
                between(1000, 100 * 1000),
                randomBoolean(),
                randomBoolean(),
                driverContext().blockFactory(),
                crankyDriverContext(),
                config
            );
        } catch (CircuitBreakingException ignored) {

        }
    }

    public void testSinglePassStatus() {
        HashAggregationOperator.ParallelConfig config = new HashAggregationOperator.ParallelConfig(
            randomWorkerExecutor(),
            randomIntBetween(1, 32),
            randomIntBetween(1, 1024),
            1024
        );
        DriverContext driverContext = driverContext();
        var status = runTest(4096, true, randomBoolean(), driverContext.blockFactory(), driverContext, config);
        assertThat(status.completedOperators(), hasSize(3));
        OperatorStatus operatorStatus = status.completedOperators().get(1);
        assertThat(operatorStatus.operator(), equalTo("ParallelHashAggregationOperator"));
    }

    public void testMemoryThresholdPromotes() {
        HashAggregationOperator.ParallelConfig config = new HashAggregationOperator.ParallelConfig(
            randomWorkerExecutor(),
            randomIntBetween(1, 32),
            randomIntBetween(1, 1024),
            Integer.MAX_VALUE,
            1
        );
        DriverContext driverContext = driverContext();
        var status = runTest(4096, true, randomBoolean(), driverContext.blockFactory(), driverContext, config);
        assertThat(status.completedOperators(), hasSize(3));
        assertThat(status.completedOperators().get(1).operator(), equalTo("ParallelHashAggregationOperator"));
    }

    public void testTwoPassesStatus() {
        HashAggregationOperator.ParallelConfig config = new HashAggregationOperator.ParallelConfig(
            randomWorkerExecutor(),
            randomIntBetween(1, 32),
            randomIntBetween(1, 1024),
            1024
        );
        DriverContext driverContext = driverContext();
        var status = runTest(4096, false, true, driverContext.blockFactory(), driverContext, config);
        assertThat(status.completedOperators(), hasSize(3));
        OperatorStatus operatorStatus = status.completedOperators().get(1);
        assertThat(operatorStatus.operator(), equalTo("ParallelHashAggregationOperator"));
        HashAggregationOperator.Status hashStatus = (HashAggregationOperator.Status) operatorStatus.status();
        var partitioningStatus = (ParallelHashAggregationOperator.PartitioningStatus) hashStatus.extraFields.get(0);
        assertThat(partitioningStatus.partitionedBlocksReceived(), greaterThan(0));
    }

    /**
     * Every generation spills: a budget of a few kilobytes is crossed before the first split, so the registry writes
     * each one to a slice run and phase two restores them all.
     */
    public void testSpillingSinglePass() {
        StoreAndCodec sc = newStoreAndCodec();
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofKb(between(1, 64)), 0, sc.store(), sc.codec());
        var status = runTest(
            between(10_000, 50_000),
            true,
            randomBoolean(),
            driverContext.blockFactory(),
            driverContext,
            null,
            spillingConfig()
        );
        assertSpilled(partitioningStatus(status));
    }

    /**
     * The second stage receives partitioned blocks from the first and admits them as they arrive: under a tiny budget
     * every received generation is written out before the next block is taken.
     */
    public void testSpillingReceivedGenerations() {
        StoreAndCodec sc = newStoreAndCodec();
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofKb(between(1, 64)), 0, sc.store(), sc.codec());
        DriverContext finalContext = spillingDriverContext(driverContext);
        var status = runTest(
            between(10_000, 50_000),
            false,
            true,
            driverContext.blockFactory(),
            driverContext,
            finalContext,
            spillingConfig()
        );
        ParallelHashAggregationOperator.PartitioningStatus partitioning = partitioningStatus(status);
        assertThat(partitioning.partitionedBlocksReceived(), greaterThan(0));
        assertSpilled(partitioning);
    }

    /**
     * Keys alone, no function: what an ungrouped exact count distinct is planned as. A generation with no state goes
     * to its slice run and comes back, split by the operator itself and received as partitioned blocks.
     */
    public void testSpillingKeysAlone() {
        for (boolean singlePass : new boolean[] { true, false }) {
            StoreAndCodec sc = newStoreAndCodec();
            DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofKb(between(1, 64)), 0, sc.store(), sc.codec());
            int rows = between(10_000, 50_000);
            var status = runTest(
                rows,
                singlePass,
                true,
                driverContext.blockFactory(),
                driverContext,
                singlePass ? null : spillingDriverContext(driverContext),
                spillingConfig(),
                rows * 2L,
                1024,
                0
            );
            assertSpilled(partitioningStatus(status));
        }
    }

    /**
     * A handful of keys over a large input: every generation lands in the same few partitions, so a partition
     * restores many slices, more than the read-ahead, in order.
     */
    public void testSpillingSkewed() {
        StoreAndCodec sc = newStoreAndCodec();
        // a budget whose share holds no key, so that the configured count goes on closing the generations
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(between(1, 64)), 0, sc.store(), sc.codec());
        // the smallest key range makes four keys, which must reach the partitioning threshold
        var config = new HashAggregationOperator.ParallelConfig(randomWorkerExecutor(), between(1, 8), between(1, 64), between(2, 4));
        var status = runTest(
            between(5_000, 20_000),
            true,
            randomBoolean(),
            driverContext.blockFactory(),
            driverContext,
            null,
            config,
            between(1, 4),
            between(16, 256)
        );
        ParallelHashAggregationOperator.PartitioningStatus partitioning = partitioningStatus(status);
        assertSpilled(partitioning);
        assertThat(partitioning.spill().spillRuns(), greaterThan(PartitionedHashAggregations.READ_AHEAD * 4));
    }

    /**
     * Four wide keys under a budget at half the breaker, as a small heap's query, with a configured split threshold that
     * is most of the budget (as 16mb is of a 25.6mb budget): a batch must stay a share of the budget, so that it and the
     * copy its split makes fit while the other workers hold theirs. Split at the configured threshold, the batches and the
     * first split's copy crossed the breaker before anything spilled.
     * <p>
     * What the route promises, asserted here: within twice the budget while the spilled generations' metadata, about
     * 7.5kb for each, is within the budget. Phase one holds what was resident at the first spill, at most the budget
     * and leaving while the query stays past it, and what is in flight, three quarters of the budget. Phase two holds a
     * quarter of the budget of output and half of it of partitions being combined, by as many workers as fit. The
     * metadata comes on top in both: {@code 30kb * (workers + 4)} for every budget's worth of input, here 2.4mb for
     * ten times the 4mb budget.
     */
    public void testWideKeysSpillWithinTheBreaker() {
        long budget = ByteSizeValue.ofMb(4).getBytes();
        var config = new HashAggregationOperator.ParallelConfig(randomWorkerExecutor(), 4, between(1, 8), 1024, budget * 5 / 8);
        assertWideKeysSpillWithinTheBreaker(budget, config, 64, between(70_000, 90_000));
    }

    /**
     * The shape of a small heap's reduction: a 25.6mb budget at half the breaker, sixteen workers, the default split
     * threshold and pages of 5000 rows of four 120-byte keys, about 2.4mb each, charged to the query as the exchange's
     * pages are. Every worker holding a page, its hash and the split's copy is several times the breaker, before the
     * pages waiting for the workers: under such a budget fewer workers hash, and fewer pages wait.
     */
    public void testWideKeysSpillWithinTheBreakerAtProductionShape() {
        long budget = ByteSizeValue.ofMb(1024).getBytes() / 20 / 2;
        // sixteen threads, so that the sixteen workers hash at once as they would on a sixteen-core node
        TestThreadPool sixteen = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, "sixteen", 16, 1024, "sixteen", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            var config = new HashAggregationOperator.ParallelConfig(
                sixteen.executor("sixteen"),
                16,
                ParallelHashAggregationOperator.PAGE_PER_WORKER,
                HashAggregationOperator.DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD,
                HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
            );
            assertWideKeysSpillWithinTheBreaker(budget, config, 5000, between(60_000, 80_000));
        } finally {
            ThreadPool.terminate(sixteen, 30, TimeUnit.SECONDS);
        }
    }

    /**
     * The claim the sizing makes, against a breaker that refuses at twice the budget: from the smallest budget that fits
     * one worker with one page up, an aggregation of three budgets of wide keys in small pages spills and completes.
     * Under that budget nothing is promised: a generation's fixed costs, of its split and of its metadata, are then most
     * of what the query may hold.
     */
    public void testSpillsWithinTwiceTheBudgetFromTheFloorUp() {
        int rowsPerPage = 64;
        // four 120-byte keys with their offsets
        long rowBytes = 4 * 124;
        long pageBytes = rowsPerPage * rowBytes;
        long threshold = HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD;
        long floor = pageBytes;
        while (PartitionedHashAggregations.InFlight.fits(floor, pageBytes) == false) {
            floor += pageBytes;
        }
        assertThat("a megabyte or so for pages of 32kb", floor, both(greaterThan(1L << 20)).and(lessThan(2L << 20)));
        TestThreadPool four = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, "four", 4, 1024, "four", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            var config = new HashAggregationOperator.ParallelConfig(
                four.executor("four"),
                4,
                ParallelHashAggregationOperator.PAGE_PER_WORKER,
                1024,
                threshold
            );
            for (int i = 0; i < 8; i++) {
                long budget = (long) (floor * Math.pow(4, i / 7.0));
                assertWideKeysSpillWithinTheBreaker(budget, config, rowsPerPage, (int) (3 * budget / rowBytes));
            }
        } finally {
            ThreadPool.terminate(four, 30, TimeUnit.SECONDS);
        }
    }

    /**
     * The same with a configured threshold under the budget's share, as the default sixteen megabytes are under a
     * budget of gigabytes, a source that outruns the workers and the store completing on another thread: a worker
     * that has written a batch splits at the share from then on, and the shape is cut for batches of a share.
     * <p>
     * Coverage of that shape under a breaker, which fails when the shape the model cuts does not hold. It does not
     * tell a model that counts the share from one that counts the lower threshold: under megabytes both cut a shape
     * that holds, and what parts them is computed for gigabytes in {@link #testInFlightCountsABatchOfAShare}.
     */
    public void testSpillsWithinTwiceTheBudgetWithAThresholdUnderTheShare() {
        int rowsPerPage = 64;
        long rowBytes = 4 * 124;
        long pageBytes = rowsPerPage * rowBytes;
        long threshold = ByteSizeValue.ofKb(64).getBytes();
        long floor = pageBytes;
        while (PartitionedHashAggregations.InFlight.fits(floor, pageBytes) == false) {
            floor += pageBytes;
        }
        TestThreadPool four = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, "four", 4, 1024, "four", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            var config = new HashAggregationOperator.ParallelConfig(
                four.executor("four"),
                4,
                ParallelHashAggregationOperator.PAGE_PER_WORKER,
                1024,
                threshold
            );
            for (int i = 0; i < 8; i++) {
                // from twice the floor, where a share of four workers is above the threshold, to eight times
                long budget = (long) (2 * floor * Math.pow(4, i / 7.0));
                assertThat(PartitionedHashAggregations.spillSplitThreshold(budget, 4), greaterThan(threshold));
                assertWideKeysSpillWithinTheBreaker(
                    budget,
                    0,
                    config,
                    4,
                    true,
                    rowsPerPage,
                    (int) (3 * budget / rowBytes),
                    new StoreAndCodec(newStore(MemorySpillStore.Completion.EXECUTOR), threadPool.generic())
                );
            }
        } finally {
            ThreadPool.terminate(four, 30, TimeUnit.SECONDS);
        }
    }

    /**
     * Once the registry spills, the pages waiting for the workers stay the count the budget was sized for: a source
     * that makes pages faster than the workers take them waits for room, where a registry that has not spilled queues
     * on. One worker serializes its generations on its own thread here, close to the floor and over an input of nine
     * budgets, while the driver makes the next pages: without the wait the queue outgrew the breaker in one run of ten.
     */
    public void testASourceAheadOfTheWorkersWaitsOnceSpilling() {
        int rowsPerPage = 64;
        long pageBytes = rowsPerPage * 4 * 124;
        long threshold = HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD;
        long floor = pageBytes;
        while (PartitionedHashAggregations.InFlight.fits(floor, pageBytes) == false) {
            floor += pageBytes;
        }
        TestThreadPool four = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, "four", 4, 1024, "four", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            var config = new HashAggregationOperator.ParallelConfig(
                four.executor("four"),
                4,
                ParallelHashAggregationOperator.PAGE_PER_WORKER,
                1024,
                threshold
            );
            long budget = floor + floor / 16;
            assertWideKeysSpillWithinTheBreaker(budget, config, rowsPerPage, 400 * rowsPerPage, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        } finally {
            ThreadPool.terminate(four, 30, TimeUnit.SECONDS);
        }
    }

    /**
     * A full input whose workers are parked on a backlogged write: the driver waits for the next write to end, and the
     * first that ends wakes it, with the others still on their way. The pool and the codec hold their tasks until this
     * thread runs them, so the driver hashes and splits by itself and the writes go no further than the codec's queue.
     * <p>
     * This is the wait and its wake. What no test can place is every write landing between the driver's look at the
     * backlog and its taking of the listener, which left it asleep on a listener nothing completes: the two are one
     * call now, and {@link #testAWritesListenerIsHandedOutOnlyWhileAGenerationIsQueued} is what that call answers.
     */
    public void testAFullInputWaitsForABackloggedWriteAndWakesWhenOneEnds() throws Exception {
        backloggedWriteWakesTheDriver(false);
    }

    /**
     * The same wait at the end of the input, which the driver takes while it helps phase one: the first write that
     * ends wakes it.
     */
    public void testTheEndOfTheInputWaitsForABackloggedWriteAndWakesWhenOneEnds() throws Exception {
        backloggedWriteWakesTheDriver(true);
    }

    /**
     * The registry hands a driver the listener of the next write's end only while a generation waits for a write
     * slot, in one answer with the look: the write whose end takes the last generation off the queue is in flight
     * then, and completes that very listener. Asked once nothing is queued it hands out none. A listener handed out
     * whatever the queue holds is one no write may be left to complete, and a driver that waits on it sleeps on with
     * an empty input and nothing in flight.
     */
    public void testAWritesListenerIsHandedOutOnlyWhileAGenerationIsQueued() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        List<Runnable> codecTasks = new ArrayList<>();
        // a budget any generation crosses: each is written, and no write gets past the codec's queue
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, newStore(), codecTasks::add);
        HashAggregationOperator op = sumByLongOperator(driverContext);
        PartitionedHashAggregations registry = spillingRegistry(driverContext, op, 1);
        try {
            int batch = 0;
            for (; batch < PartitionedHashAggregations.MAX_WRITES_IN_FLIGHT; batch++) {
                splitBatch(driverContext, registry, op, batch);
                assertNull("as many writes as may be in flight, none queued", registry.backloggedWriteDone());
            }
            splitBatch(driverContext, registry, op, batch++);
            splitBatch(driverContext, registry, op, batch++);
            SubscribableListener<Void> nextWrite = registry.backloggedWriteDone();
            assertNotNull("two generations wait for a slot", nextWrite);
            assertFalse(nextWrite.isDone());
            while (nextWrite.isDone() == false) {
                assertFalse("a write ends before the codec has run everything", codecTasks.isEmpty());
                codecTasks.removeFirst().run();
            }
            assertNotNull("one generation still waits", registry.backloggedWriteDone());
            runAll(codecTasks);
            assertThat(registry.pendingWrites(), equalTo(0));
            assertNull("every write has ended and none is queued: no listener to sleep on", registry.backloggedWriteDone());
        } finally {
            registry.close();
            op.close();
            runAll(codecTasks);
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    private void backloggedWriteWakesTheDriver(boolean atTheEndOfTheInput) throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        List<Runnable> workerTasks = new ArrayList<>();
        List<Runnable> codecTasks = new ArrayList<>();
        long budget = ByteSizeValue.ofMb(2).getBytes();
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, newStore(), codecTasks::add);
        var config = new HashAggregationOperator.ParallelConfig(
            workerTasks::add,
            1,
            1,
            1 << 20,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        HashAggregationOperator hash = sumByWideKeysOperator(driverContext, config, 4);
        ParallelHashAggregationOperator op = new ParallelHashAggregationOperator(config, hash);
        hash.close();
        // the query is held past its budget: every generation is written out, and none gets past the codec
        CircuitBreaker query = driverContext.queryScope().breaker();
        long pressure = budget;
        query.addWithoutBreaking(pressure);
        int rowsPerPage = 64;
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, rowsPerPage);
        long rows = 0;
        long groups = 0;
        try {
            for (int fed = 0; op.needsInput(); fed++) {
                assertThat("the writes back up after a few generations", fed, lessThan(5000));
                op.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            assertThat(op.isBlocked().reason(), equalTo("waiting for a spilled generation's write"));
            assertFalse(op.isBlocked().listener().isDone());
            if (atTheEndOfTheInput) {
                op.finish();
            } else {
                // the driver asks again, as it does when it is woken for another operator's sake, and goes back to wait
                assertFalse(op.needsInput());
            }
            assertThat(op.isBlocked().reason(), equalTo("waiting for a spilled generation's write"));
            SubscribableListener<Void> wait = op.isBlocked().listener();
            assertFalse("no write has ended", wait.isDone());
            while (wait.isDone() == false) {
                assertFalse("a write ends before the codec has run everything", codecTasks.isEmpty());
                codecTasks.removeFirst().run();
            }
            assertFalse("the other writes are still on their way", codecTasks.isEmpty());
            query.addWithoutBreaking(-pressure);
            pressure = 0;
            if (atTheEndOfTheInput == false) {
                runAll(workerTasks, codecTasks);
                assertTrue("every write has ended and the worker has taken what was queued", op.needsInput());
                op.finish();
            }
            for (int turns = 0; op.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(1_000_000));
                runAll(workerTasks, codecTasks);
                Page output = op.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
            assertThat(groups, equalTo(rows));
        } finally {
            query.addWithoutBreaking(-pressure);
            op.close();
            runAll(workerTasks, codecTasks);
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /** Runs the tasks two executors of a test hold, and those they add, until neither holds any. */
    private static void runAll(List<Runnable> first, List<Runnable> second) {
        while (first.isEmpty() == false || second.isEmpty() == false) {
            if (first.isEmpty() == false) {
                first.removeFirst().run();
            }
            if (second.isEmpty() == false) {
                second.removeFirst().run();
            }
        }
    }

    /**
     * The same, step by step and without a race: the one worker's thread is held inside its first spilled generation's
     * write, in the codec, with the worker's lock. The driver can then neither hash nor split, and may queue only what
     * the queue was sized for: the input is refused and the operator blocked until the write goes on.
     */
    public void testAFullInputIsRefusedWhileTheWorkerWrites() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        int pagesPerWorker = 4;
        Thread driver = Thread.currentThread();
        ThreadLocal<Runnable> settle = new ThreadLocal<>();
        CountDownLatch writeMayGoOn = new CountDownLatch(1);
        AtomicBoolean held = new AtomicBoolean();
        // this thread hands a task to the pool and waits until it has ended or is held in the codec: every page is
        // then hashed and split by the pool's thread, none by this one
        Executor workers = command -> {
            CountDownLatch settled = new CountDownLatch(1);
            threadPool.generic().execute(() -> {
                settle.set(settled::countDown);
                try {
                    command.run();
                } finally {
                    settle.remove();
                    settled.countDown();
                }
            });
            if (Thread.currentThread() == driver) {
                safeAwait(settled);
            }
        };
        Executor codec = command -> {
            Runnable settled = settle.get();
            if (settled != null && writeMayGoOn.getCount() > 0) {
                held.set(true);
                settled.run();
                safeAwait(writeMayGoOn);
            }
            command.run();
        };
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofMb(1), 0, newStore(), codec);
        var config = new HashAggregationOperator.ParallelConfig(
            workers,
            1,
            pagesPerWorker,
            1024,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        HashAggregationOperator hash = sumByWideKeysOperator(driverContext, config, 4);
        ParallelHashAggregationOperator op = new ParallelHashAggregationOperator(config, hash);
        hash.close();
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, 64);
        try {
            for (int fed = 0; held.get() == false; fed++) {
                assertThat("a megabyte is crossed by a few megabytes of keys", fed, lessThan(400));
                assertTrue("nothing has spilled", op.needsInput());
                op.addInput(source.getOutput());
            }
            for (int queued = 0; op.needsInput(); queued++) {
                assertThat("the input takes no more than it was sized for", queued, lessThan(pagesPerWorker));
                op.addInput(source.getOutput());
            }
            assertFalse("the driver waits for room", op.isBlocked().listener().isDone());
            writeMayGoOn.countDown();
            assertBusy(() -> assertTrue(op.isBlocked().listener().isDone()));
            assertBusy(() -> assertTrue(op.needsInput()));
        } finally {
            writeMayGoOn.countDown();
            op.close();
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
    }

    /**
     * A pool that takes no worker task, as a saturated one does, under a registry that spills. The driver finds the
     * input full with no task to drain it, and drains it itself as it does before a spill: with one worker, and with
     * counts of pages per worker that the drains of {@code addInput} step over, it would wait for room nobody makes.
     */
    public void testARejectingPoolOnceSpillingLeavesTheDriverToDrain() {
        for (int[] shape : new int[][] { { 1, 10, 4 }, { 1, 4, 4 }, { 2, 5, 5 } }) {
            var config = new HashAggregationOperator.ParallelConfig(
                ParallelHashAggregationOperatorTests::reject,
                shape[0],
                shape[1],
                1024,
                HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
            );
            long budget = ByteSizeValue.ofMb(shape[2]).getBytes();
            assertWideKeysSpillWithinTheBreaker(budget, config, 64, (int) (3 * budget / (4 * 124)), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        }
    }

    /**
     * A pool that runs the first few worker tasks and rejects the rest, as one that fills up while the query runs: the
     * tasks that ran leave the input at a size the drains of {@code addInput} are not aligned with, and a task rejected
     * while the driver waits for room has to wake it.
     */
    public void testAPoolThatStartsRejectingOnceSpillingLeavesTheDriverToDrain() {
        TestThreadPool four = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, "four", 4, 1024, "four", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            Executor pool = four.executor("four");
            for (int acceptFirst : new int[] { 1, 3, 8 }) {
                AtomicInteger taken = new AtomicInteger();
                Executor startsRejecting = command -> {
                    if (taken.getAndIncrement() < acceptFirst) {
                        pool.execute(command);
                    } else {
                        reject(command);
                    }
                };
                var config = new HashAggregationOperator.ParallelConfig(
                    startsRejecting,
                    2,
                    ParallelHashAggregationOperator.PAGE_PER_WORKER,
                    1024,
                    HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
                );
                long budget = ByteSizeValue.ofMb(8).getBytes();
                assertWideKeysSpillWithinTheBreaker(
                    budget,
                    config,
                    64,
                    (int) (3 * budget / (4 * 124)),
                    EsExecutors.DIRECT_EXECUTOR_SERVICE
                );
            }
        } finally {
            ThreadPool.terminate(four, 30, TimeUnit.SECONDS);
        }
    }

    /**
     * The pools that turn tasks away, with the store completing on another thread and the codec on a pool, where the
     * two tests above have neither: writes are then in flight while the driver drains the input itself, workers park
     * behind them, and the driver waits for a write as well as for room. The pools: one that takes nothing; one that
     * starts rejecting; one that rejects every other task where it is submitted; one that takes every other task and
     * rejects it later from another thread, as the compute executor does to a queued task when a later submission
     * finds it full; and one that rejects in bursts.
     * <p>
     * Coverage of those pools under threads: it fails when a driver does not come back or the breaker refuses. It
     * pins none of the waits by itself, which are placed by hand in
     * {@link #testAFullInputWaitsForAQueuedTaskWhenTheOthersAreRejected},
     * {@link #testATaskThatFindsItsWorkerLockedDoesNotWakeTheDriver},
     * {@link #testTheEndOfARetiredWorkersTaskWakesTheDriver} and
     * {@link #testAFullInputWaitsForABackloggedWriteAndWakesWhenOneEnds}.
     */
    public void testPoolsThatRejectSpillWithWritesOnOtherThreads() {
        TestThreadPool four = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, "four", 4, 1024, "four", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            Executor pool = four.executor("four");
            Executor elsewhere = threadPool.generic();
            AtomicInteger taken = new AtomicInteger();
            List<Executor> pools = List.of(ParallelHashAggregationOperatorTests::reject, command -> {
                if (taken.getAndIncrement() < 3) {
                    pool.execute(command);
                } else {
                    reject(command);
                }
            }, command -> {
                if (taken.getAndIncrement() % 2 == 0) {
                    reject(command);
                } else {
                    pool.execute(command);
                }
            }, command -> {
                if (taken.getAndIncrement() % 2 == 0) {
                    elsewhere.execute(() -> reject(command));
                } else {
                    pool.execute(command);
                }
            }, command -> {
                if (taken.getAndIncrement() / 7 % 2 == 1) {
                    reject(command);
                } else {
                    pool.execute(command);
                }
            });
            long budget = ByteSizeValue.ofMb(8).getBytes();
            for (Executor rejecting : pools) {
                taken.set(0);
                int[] shape = randomFrom(new int[] { 1, 10 }, new int[] { 1, 4 }, new int[] { 2, 5 }, new int[] { 4, 9 });
                var config = new HashAggregationOperator.ParallelConfig(
                    rejecting,
                    shape[0],
                    shape[1],
                    1024,
                    HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
                );
                assertWideKeysSpillWithinTheBreaker(
                    budget,
                    0,
                    config,
                    4,
                    false,
                    64,
                    (int) (3 * budget / (4 * 124)),
                    new StoreAndCodec(newStore(MemorySpillStore.Completion.EXECUTOR), elsewhere)
                );
            }
        } finally {
            ThreadPool.terminate(four, 30, TimeUnit.SECONDS);
        }
    }

    /**
     * The scope's own-state minimum at its default of sixteen megabytes, under a breaker that refuses at twice a
     * budget of three times that: sixteen workers on sixteen threads, the default thresholds and pages of 5000 rows,
     * the store completing on another thread and the codec on a pool. Four 120-byte keys promote the operator on its
     * memory, at the minimum. One such key, from a source that outruns the workers, promotes it on its key count with
     * twelve megabytes, under the minimum: the registry then admits nothing for as long as no worker has split, and
     * is armed on what the workers hold and on what waits for them.
     */
    public void testSpillsWithinTwiceTheBudgetAtTheDefaultMinimum() {
        long minimum = ByteSizeValue.ofMb(16).getBytes();
        long budget = 3 * minimum;
        TestThreadPool sixteen = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, "sixteen", 16, 1024, "sixteen", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            var config = new HashAggregationOperator.ParallelConfig(
                sixteen.executor("sixteen"),
                16,
                ParallelHashAggregationOperator.PAGE_PER_WORKER,
                HashAggregationOperator.DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD,
                HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
            );
            for (int keyColumns : new int[] { 4, 1 }) {
                assertWideKeysSpillWithinTheBreaker(
                    budget,
                    minimum,
                    config,
                    keyColumns,
                    keyColumns == 1,
                    5000,
                    (int) (2 * budget / (keyColumns * 124)),
                    new StoreAndCodec(newStore(MemorySpillStore.Completion.EXECUTOR), threadPool.generic())
                );
            }
        } finally {
            ThreadPool.terminate(sixteen, 30, TimeUnit.SECONDS);
        }
    }

    /**
     * An operator promoted with less than the scope's own-state minimum, whose workers do not split before the query
     * is past its budget: batches larger than the breaker has room for, as a source faster than sixteen workers leaves
     * each of them with nearly a batch before the first splits. The registry has admitted the promoted batch alone, under the minimum,
     * and is armed all the same once what the workers hash and what waits for them reach the minimum: the workers
     * then split at their share of the budget and the query completes under a breaker at twice its budget, three
     * times the minimum, where it failed with nothing written.
     */
    public void testAnOperatorPromotedUnderTheMinimumArmsOnWhatItsWorkersHold() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long minimum = ByteSizeValue.ofMb(2).getBytes();
        long budget = 3 * minimum;
        BlockFactory node = blockFactory(ByteSizeValue.ofBytes(2 * budget));
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(
            node,
            ByteSizeValue.ofBytes(budget),
            minimum,
            store,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        // the pool holds its tasks: the driver hashes what its own drains take, into whichever worker it finds. A batch
        // is twenty thousand keys, ten megabytes of them, or sixteen megabytes: neither is reached under the breaker
        List<Runnable> tasks = new ArrayList<>();
        var config = new HashAggregationOperator.ParallelConfig(
            tasks::add,
            4,
            2,
            20_000,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        int rowsPerPage = 64;
        int pages = (int) (3 * budget / (4 * 124) / rowsPerPage);
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, rowsPerPage);
        HashAggregationOperator origin = sumByWideKeysOperator(driverContext, config, 4);
        long rows = 0;
        ParallelHashAggregationOperator op;
        try {
            for (int page = 0; page < 8; page++) {
                origin.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            assertThat("promoted under the minimum", origin.estimatedBytesForPartitioning(), lessThan(minimum));
            op = new ParallelHashAggregationOperator(config, origin);
        } finally {
            origin.close();
        }
        long groups = 0;
        try {
            for (int page = 0; page < pages; page++) {
                for (int turns = 0; op.needsInput() == false; turns++) {
                    assertThat("the workers make room", turns, lessThan(100));
                    assertNotNull("only an armed operator refuses input", op.armed());
                    runAll(tasks);
                }
                op.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            assertNotNull("armed on what its workers held", op.armed());
            op.finish();
            for (int turns = 0; op.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                runAll(tasks);
                Page output = op.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
            var status = (HashAggregationOperator.Status) op.status();
            assertSpilled((ParallelHashAggregationOperator.PartitioningStatus) status.extraFields().getLast());
        } finally {
            op.close();
            runAll(tasks);
        }
        assertThat(groups, equalTo(rows));
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * An operator whose query may spill and whose registry is not armed hands a page to its workers as it does
     * without a scope, through the method an operator without one hands it over with, and asks the scope only once it
     * has: nothing stands between the page's queueing and the tasks scheduled for it. Seen from the pool: every task
     * scheduled with a page comes out of that method, and none out of the question.
     */
    public void testAnUnarmedOperatorHandsAPageOverAsWithoutAScope() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        // far from its budget: the registry is never armed, and with no minimum every page asks the scope all it asks
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofGb(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        List<Runnable> tasks = new ArrayList<>();
        List<List<String>> scheduledFrom = new ArrayList<>();
        var config = new HashAggregationOperator.ParallelConfig(task -> {
            scheduledFrom.add(Arrays.stream(new Throwable().getStackTrace()).map(f -> f.getClassName() + "." + f.getMethodName()).toList());
            tasks.add(task);
        }, 4, 2, 20_000, HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD);
        int rowsPerPage = 64;
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, rowsPerPage);
        HashAggregationOperator origin = sumByWideKeysOperator(driverContext, config, 4);
        long rows = 0;
        ParallelHashAggregationOperator op;
        try {
            for (int page = 0; page < 8; page++) {
                origin.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            op = new ParallelHashAggregationOperator(config, origin);
        } finally {
            origin.close();
        }
        long groups = 0;
        try {
            for (int page = 0; page < 16; page++) {
                assertTrue("not armed, the operator takes every page", op.needsInput());
                op.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            assertNull("far from its budget", op.armed());
            assertThat("the pages had tasks scheduled", scheduledFrom, not(empty()));
            for (List<String> frames : scheduledFrom) {
                assertThat(frames, hasItem(ParallelHashAggregationOperator.class.getName() + ".handOver"));
                assertThat(frames, not(hasItem(containsString("armIfDue"))));
            }
            op.finish();
            for (int turns = 0; op.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                runAll(tasks);
                Page output = op.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
        } finally {
            op.close();
            runAll(tasks);
        }
        assertThat(groups, equalTo(rows));
        assertThat("nothing was written", store.bytesInUse(), equalTo(0L));
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * The driver of an operator that is not armed does not size every page it hands over, which alone has it later at
     * its workers with every page than a driver without a scope is: the first, and then one in sixteen for as long as
     * the generations alone are under the scope's own-state minimum; with no minimum to be under, the first alone. The
     * others are taken by their rows.
     */
    public void testAnUnarmedOperatorSizesOnePageInSixteen() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        assertThat("under the minimum", pagesSizedOfSixtyFour(ByteSizeValue.ofMb(64).getBytes()), equalTo(4L));
        assertThat("with no minimum", pagesSizedOfSixtyFour(0), equalTo(1L));
    }

    /**
     * How many of sixty-four pages the driver sizes, in an operator far from its budget, so never armed, promoted
     * with next to nothing and given no more than a few megabytes: under a minimum of megabytes throughout.
     */
    private long pagesSizedOfSixtyFour(long minimum) throws Exception {
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofGb(1), minimum, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        List<Runnable> tasks = new ArrayList<>();
        var config = new HashAggregationOperator.ParallelConfig(
            tasks::add,
            4,
            2,
            20_000,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        int rowsPerPage = 64;
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, rowsPerPage);
        HashAggregationOperator origin = sumByWideKeysOperator(driverContext, config, 4);
        long rows = 0;
        ParallelHashAggregationOperator op;
        try {
            for (int page = 0; page < 8; page++) {
                origin.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            op = new ParallelHashAggregationOperator(config, origin);
        } finally {
            origin.close();
        }
        long sized;
        long groups = 0;
        try {
            for (int page = 0; page < 64; page++) {
                assertTrue("not armed, the operator takes every page", op.needsInput());
                op.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            assertNull("far from its budget", op.armed());
            sized = op.pagesSized();
            op.finish();
            for (int turns = 0; op.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                runAll(tasks);
                Page output = op.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
        } finally {
            op.close();
            runAll(tasks);
        }
        assertThat(groups, equalTo(rows));
        assertThat("nothing was written", store.bytesInUse(), equalTo(0L));
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
        return sized;
    }

    /**
     * A pool with one task in its queue and no room for another, under an armed registry whose input is full: the
     * driver's question has a worker's task rejected, which signals progress at once, and the driver has nothing to
     * do before the queued task runs. It waits for that, rather than being sent straight back turn after turn, and is
     * woken when the pool drops the queued task too, which leaves it to drain the input itself.
     */
    public void testAFullInputWaitsForAQueuedTaskWhenTheOthersAreRejected() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long budget = ByteSizeValue.ofMb(8).getBytes();
        List<Runnable> queue = new ArrayList<>();
        AtomicBoolean full = new AtomicBoolean();
        Executor pool = command -> {
            if (queue.isEmpty() && full.get() == false) {
                queue.add(command);
            } else {
                reject(command);
            }
        };
        var config = new HashAggregationOperator.ParallelConfig(pool, 4, 4, 2048, ByteSizeValue.ofKb(512).getBytes());
        DriverContext driverContext = spillingDriverContext(
            ByteSizeValue.ofBytes(budget),
            0,
            newStore(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        CircuitBreaker query = driverContext.queryScope().breaker();
        int rowsPerPage = 64;
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, rowsPerPage);
        // promoted on groups of its own, so that the registry knows what a page takes and bounds the input
        HashAggregationOperator origin = sumByWideKeysOperator(driverContext, config, 4);
        Operator promoted = origin;
        long rows = 0;
        try {
            while (promoted == origin) {
                origin.addInput(source.getOutput());
                rows += rowsPerPage;
                promoted = origin.tryPromote(driverContext);
            }
        } finally {
            if (promoted == origin) {
                origin.close();
            }
        }
        ParallelHashAggregationOperator op = (ParallelHashAggregationOperator) promoted;
        // the query is held past its budget: the next page arms the registry
        long pressure = budget;
        query.addWithoutBreaking(pressure);
        long groups = 0;
        try {
            for (int fed = 0; op.needsInput(); fed++) {
                assertThat("the input fills up: its one task is not run", fed, lessThan(16));
                op.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            assertThat("more than one worker takes input, so one of them was rejected", op.armed().workers(), greaterThan(1));
            assertThat("a task is queued", queue, hasSize(1));
            assertThat(op.isBlocked().reason(), equalTo("waiting for the workers to take input"));
            assertFalse("the driver waits for the task that is queued", op.isBlocked().listener().isDone());
            // asked again it has another task rejected, and waits again
            assertFalse(op.needsInput());
            SubscribableListener<Void> wait = op.isBlocked().listener();
            assertFalse(wait.isDone());
            // the pool drops what it had queued, as a full one does with a task it took earlier, and takes no other
            full.set(true);
            reject(queue.removeFirst());
            assertTrue("with no task left the driver is woken", wait.isDone());
            assertTrue("and drains the input itself", op.needsInput());
            query.addWithoutBreaking(-pressure);
            pressure = 0;
            op.finish();
            for (int turns = 0; op.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                runAll(queue);
                Page output = op.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
            assertThat(groups, equalTo(rows));
        } finally {
            query.addWithoutBreaking(-pressure);
            op.close();
            runAll(queue);
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * A full input whose one worker is in the middle of a page: its task runs on a thread of its own and stays inside
     * the store, in the write of the generation it has split, with the worker's lock. The driver schedules a task
     * for the worker, which finds it locked and ends, and waits. That end is not what the driver waits for: woken by
     * it, the driver finds the input as full as before and schedules the next such task, a turn of the pool for
     * nothing with every turn of the driver, for as long as the worker is busy. The worker's next poll wakes it.
     */
    public void testATaskThatFindsItsWorkerLockedDoesNotWakeTheDriver() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long budget = ByteSizeValue.ofMb(8).getBytes();
        // the worker's thread adds to it too, when its write ends
        List<Runnable> tasks = Collections.synchronizedList(new ArrayList<>());
        Thread driver = Thread.currentThread();
        CountDownLatch inTheStore = new CountDownLatch(1);
        CountDownLatch goOn = new CountDownLatch(1);
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        // an operation of the worker's thread stays in the store until the test lets it go
        store.setFailureInjection(operation -> {
            if (Thread.currentThread() != driver && goOn.getCount() > 0) {
                inTheStore.countDown();
                safeAwait(goOn);
            }
            return null;
        });
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        var config = new HashAggregationOperator.ParallelConfig(
            tasks::add,
            1,
            2,
            1024,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        int rowsPerPage = 1000;
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, rowsPerPage);
        HashAggregationOperator origin = sumByWideKeysOperator(driverContext, config, 4);
        long rows = 0;
        ParallelHashAggregationOperator op;
        try {
            // promoted on groups of its own, far from the budget: not armed, and it knows what a page takes
            origin.addInput(source.getOutput());
            rows += rowsPerPage;
            op = new ParallelHashAggregationOperator(config, origin);
        } finally {
            origin.close();
        }
        CircuitBreaker query = driverContext.queryScope().breaker();
        long pressure = budget;
        // the query is held past its budget: the next page arms the registry, and what a worker splits is written
        query.addWithoutBreaking(pressure);
        long groups = 0;
        Thread busy = null;
        try {
            op.addInput(source.getOutput());
            rows += rowsPerPage;
            assertNotNull(op.armed());
            assertThat("the page's task", tasks, hasSize(1));
            // the task takes the page and splits; its write stays in the store, the worker locked
            busy = new Thread(tasks.removeFirst(), getTestName() + "[worker]");
            busy.start();
            safeAwait(inTheStore);
            for (int fed = 0; op.needsInput(); fed++) {
                assertThat("the input fills up: its worker is busy", fed, lessThan(16));
                op.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            assertThat(op.isBlocked().reason(), equalTo("waiting for the workers to take input"));
            for (int turn = 0; turn < 10; turn++) {
                assertThat("the driver has scheduled the worker", tasks, not(empty()));
                // each finds the worker locked and ends
                runAll(tasks);
                assertFalse("the driver waits for the task that holds the worker", op.isBlocked().listener().isDone());
                // asked again, as when it is woken for another operator's sake, it schedules a task and waits again
                assertFalse(op.needsInput());
            }
            SubscribableListener<Void> wait = op.isBlocked().listener();
            assertFalse(wait.isDone());
            // the write goes on, and the worker takes what waits: its poll leaves room
            goOn.countDown();
            safeAwait(wait);
            busy.join(TimeUnit.SECONDS.toMillis(30));
            assertFalse(busy.isAlive());
            query.addWithoutBreaking(-pressure);
            pressure = 0;
            op.finish();
            for (int turns = 0; op.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                runAll(tasks);
                Page output = op.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
            assertThat(groups, equalTo(rows));
        } finally {
            goOn.countDown();
            if (busy != null) {
                busy.join(TimeUnit.SECONDS.toMillis(30));
            }
            query.addWithoutBreaking(-pressure);
            op.close();
            runAll(tasks);
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * The task of a retired worker ends without a poll, and its end is what wakes a driver that waits for it. The
     * armed registry lets one of two workers hash; the pool rejects the tasks of the one that hashes, so the driver
     * drains the input itself, and holds those of the retired one, which the end of a write schedules with the
     * others. The driver finds the input full, has the hashing worker's task rejected and waits for the task that is
     * queued. That task takes no page when it runs: with no signal at its end the driver sleeps on, a page in the
     * input and no task left.
     */
    public void testTheEndOfARetiredWorkersTaskWakesTheDriver() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long budget = ByteSizeValue.ofMb(8).getBytes();
        List<Runnable> held = new ArrayList<>();
        AtomicReference<ParallelHashAggregationOperator> built = new AtomicReference<>();
        Executor pool = command -> {
            PartitionedHashAggregations.Armed armed = built.get() == null ? null : built.get().armed();
            int hashing = armed == null ? Integer.MAX_VALUE : armed.workers();
            if (((ParallelHashAggregationOperator.WorkerTask) command).workerIndex() >= hashing) {
                held.add(command);
            } else {
                reject(command);
            }
        };
        DriverContext driverContext = spillingDriverContext(
            ByteSizeValue.ofBytes(budget),
            0,
            newStore(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        var config = new HashAggregationOperator.ParallelConfig(
            pool,
            2,
            2,
            1024,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        int rowsPerPage = 1000;
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, rowsPerPage);
        HashAggregationOperator origin = sumByWideKeysOperator(driverContext, config, 4);
        long rows = 0;
        ParallelHashAggregationOperator op;
        try {
            // promoted on groups of its own, far from the budget: not armed, and it knows what a page takes
            origin.addInput(source.getOutput());
            rows += rowsPerPage;
            op = new ParallelHashAggregationOperator(config, origin);
        } finally {
            origin.close();
        }
        built.set(op);
        CircuitBreaker query = driverContext.queryScope().breaker();
        long pressure = budget;
        // the query is held past its budget: the next page arms the registry, and under a megabyte a worker of the
        // budget one worker hashes and one page waits
        query.addWithoutBreaking(pressure);
        long groups = 0;
        try {
            for (int fed = 0; op.needsInput(); fed++) {
                assertThat("a write's end schedules the retired worker, and the driver waits for its task", fed, lessThan(200));
                op.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            assertThat("one worker hashes", op.armed().workers(), equalTo(1));
            assertThat("the retired worker's task is queued", held, hasSize(1));
            assertThat(op.isBlocked().reason(), equalTo("waiting for the workers to take input"));
            SubscribableListener<Void> wait = op.isBlocked().listener();
            assertFalse("the driver waits for the task that is queued", wait.isDone());
            // the task runs: its worker is retired and takes no page
            runAll(held);
            assertTrue("the task's end wakes the driver", wait.isDone());
            assertTrue("which drains the input itself", op.needsInput());
            query.addWithoutBreaking(-pressure);
            pressure = 0;
            op.finish();
            for (int turns = 0; op.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                runAll(held);
                Page output = op.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
            assertThat(groups, equalTo(rows));
        } finally {
            query.addWithoutBreaking(-pressure);
            op.close();
            runAll(held);
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * In phase two the driver's own pass finds its worker waiting for a slice that has not landed, and waits for it:
     * the landing schedules the worker. A task scheduled at once instead would find the same wait, and one the pool
     * rejects signals progress as it is rejected, which brings the driver straight back to a worker it cannot move,
     * turn after turn for as long as the restore takes. One worker here, a pool that takes no task, and a store that
     * completes where it is called until the driver has emitted its first partition and holds what it is asked from
     * then on, which is the reads of the next partition's slices.
     */
    public void testTheDriversPassWaitsForASliceThatHasNotLanded() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long budget = ByteSizeValue.ofMb(4).getBytes();
        List<Runnable> heldCompletions = new ArrayList<>();
        AtomicBoolean hold = new AtomicBoolean();
        MemorySpillStore store = new MemorySpillStore(MemorySpillStore.Completion.EXECUTOR, completion -> {
            if (hold.get()) {
                heldCompletions.add(completion);
            } else {
                completion.run();
            }
        }, Long.MAX_VALUE, "test.spill", new Random(randomLong()));
        stores.add(store);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        var config = new HashAggregationOperator.ParallelConfig(
            ParallelHashAggregationOperatorTests::reject,
            1,
            4,
            1024,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        HashAggregationOperator hash = sumByWideKeysOperator(driverContext, config, 4);
        ParallelHashAggregationOperator op = new ParallelHashAggregationOperator(config, hash);
        hash.close();
        // the query is held past its budget: every generation is written out
        CircuitBreaker query = driverContext.queryScope().breaker();
        long pressure = budget;
        query.addWithoutBreaking(pressure);
        int rowsPerPage = 64;
        int rows = 120 * rowsPerPage;
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, rows, rowsPerPage);
        long groups = 0;
        try {
            Page page;
            while ((page = source.getOutput()) != null) {
                assertTrue("the driver drains the input the pool leaves to it", op.needsInput());
                op.addInput(page);
            }
            query.addWithoutBreaking(-pressure);
            pressure = 0;
            op.finish();
            // the first partition, restored and emitted where the driver asks
            for (int turns = 0; groups == 0; turns++) {
                assertThat("the driver emits a partition", turns, lessThan(100_000));
                Page output = op.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
            var status = (HashAggregationOperator.Status) op.status();
            var partitioning = (ParallelHashAggregationOperator.PartitioningStatus) status.extraFields().getLast();
            assertThat("the generations were written", partitioning.spill().spillRuns(), greaterThan(0));
            hold.set(true);
            Page output;
            while ((output = op.getOutput()) != null) {
                // what was left of the first partition
                groups += output.getPositionCount();
                output.releaseBlocks();
            }
            assertFalse(op.isFinished());
            assertThat("the next partition's slice is held by the store", heldCompletions, not(empty()));
            SubscribableListener<Void> wait = op.isBlocked().listener();
            assertFalse("the driver waits for the slice", wait.isDone());
            for (int again = 0; again < 50; again++) {
                assertNull(op.getOutput());
                assertFalse("asked again, it waits again", op.isBlocked().listener().isDone());
            }
            hold.set(false);
            runAll(heldCompletions);
            assertTrue("the landing wakes the driver", wait.isDone());
            for (int turns = 0; op.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                output = op.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
            assertThat(groups, equalTo((long) rows));
        } finally {
            hold.set(false);
            runAll(heldCompletions);
            query.addWithoutBreaking(-pressure);
            op.close();
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /** What a pool does with a task it has no room for. */
    private static void reject(Runnable command) {
        AbstractRunnable task = (AbstractRunnable) command;
        try {
            task.onRejection(new EsRejectedExecutionException("the pool is full"));
        } finally {
            task.onAfter();
        }
    }

    /**
     * A scope alone changes nothing. Past half of its budget, an aggregation whose state stays under the scope's
     * own-state minimum is never armed: it emits its first partitioned output at the same page as without a scope,
     * promotes at the same page, and its workers, queues and thresholds are the configured ones, read from the
     * operator, and do the same work, counted by the splits, the tasks and the driver's own drains and emits of a
     * run whose tasks run where they are scheduled. The minimum is the operators' share of half the budget, the
     * partial aggregation and the final one being counted: armed, the final one would hash with two workers and a
     * page each.
     */
    public void testANeverArmedAggregationIsShapedAsWithoutAScope() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        // a quarter of it is the minimum of the two operators counted: more than the three megabytes of keys ever take
        ByteSizeValue budget = ByteSizeValue.ofMb(16);
        // the setting's default, which the share is under
        long minimum = ByteSizeValue.ofMb(16).getBytes();
        var config = new HashAggregationOperator.ParallelConfig(
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            4,
            4,
            2048,
            ByteSizeValue.ofKb(512).getBytes()
        );
        WorkDone without = workDone(driverContext(), config);
        assertThat("partitioned output after a few pages", without.partitionedOutputAtPage(), greaterThan(4));
        assertThat("promoted after a few pages", without.promotedAtPage(), greaterThan(4));
        assertThat((Integer) without.counters().get("split_count"), greaterThan(4));
        // four workers with four pages each, sixteen pages waiting for them and for the driver, the configured thresholds
        assertThat(
            without.shape(),
            equalTo(
                new ParallelHashAggregationOperator.Shape(
                    4,
                    4,
                    16,
                    16,
                    Collections.nCopies(4, ByteSizeValue.ofKb(512).getBytes()),
                    Collections.nCopies(4, 2048)
                )
            )
        );
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext scoped = spillingDriverContext(budget, minimum, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the query is half way to its budget throughout, so that the minimum alone keeps the operators from arming
        CircuitBreaker query = scoped.queryScope().breaker();
        long pressure = budget.getBytes() / 2;
        query.addWithoutBreaking(pressure);
        try {
            assertThat(workDone(scoped, config), equalTo(without));
            assertThat("the two operators were counted", scoped.queryScope().minSpillBytes(), equalTo(budget.getBytes() / 4));
        } finally {
            query.addWithoutBreaking(-pressure);
        }
        assertThat("nothing was written", store.bytesInUse(), equalTo(0L));
    }

    /**
     * Where a partial aggregation first emits partitioned output, where a final one is promoted, the shape of the
     * promoted one once it has all its input, and the work it does over 6000 groups of wide keys, without its times.
     */
    private record WorkDone(
        int partitionedOutputAtPage,
        int promotedAtPage,
        ParallelHashAggregationOperator.Shape shape,
        Map<String, Object> counters,
        long groups
    ) {}

    private WorkDone workDone(DriverContext driverContext, HashAggregationOperator.ParallelConfig config) throws Exception {
        int rows = 6000;
        int rowsPerPage = 64;
        int partitionedOutputAtPage = -1;
        try (HashAggregationOperator partial = sumByWideKeysOperator(driverContext, config, 4, AggregatorMode.INITIAL, true)) {
            WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, rows, rowsPerPage);
            for (int fed = 1; partitionedOutputAtPage < 0 && fed <= rows / rowsPerPage; fed++) {
                partial.addInput(source.getOutput());
                Page output;
                while ((output = partial.getOutput()) != null) {
                    if (output.getBlockCount() == 1 && output.getBlock(0) instanceof PartitionedAggregationBlock) {
                        partitionedOutputAtPage = fed;
                    }
                    output.releaseBlocks();
                }
            }
        }
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, rows, rowsPerPage);
        HashAggregationOperator origin = sumByWideKeysOperator(driverContext, config, 4);
        Operator promoted = origin;
        int promotedAtPage = 0;
        try {
            while (promoted == origin) {
                origin.addInput(source.getOutput());
                promotedAtPage++;
                promoted = origin.tryPromote(driverContext);
            }
        } finally {
            if (promoted == origin) {
                origin.close();
            }
        }
        ParallelHashAggregationOperator parallel = (ParallelHashAggregationOperator) promoted;
        long groups = 0;
        Map<String, Object> counters = new HashMap<>();
        ParallelHashAggregationOperator.Shape shape;
        try {
            Page page;
            while ((page = source.getOutput()) != null) {
                assertTrue("an operator that is not armed takes input anytime", parallel.needsInput());
                parallel.addInput(page);
                assertNull("never armed", parallel.armed());
            }
            shape = parallel.shape();
            parallel.finish();
            // the tasks run where they are scheduled: nothing to wait for
            for (int turns = 0; parallel.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                Page output = parallel.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
            Map<String, Object> status = XContentHelper.convertToMap(JsonXContent.jsonXContent, Strings.toString(parallel.status()), false);
            for (Map.Entry<?, ?> counter : ((Map<?, ?>) status.get("partitioning")).entrySet()) {
                if (counter.getKey().toString().endsWith("_nanos") == false) {
                    counters.put(counter.getKey().toString(), counter.getValue());
                }
            }
        } finally {
            parallel.close();
        }
        assertThat(groups, equalTo((long) rows));
        return new WorkDone(partitionedOutputAtPage, promotedAtPage, shape, counters, groups);
    }

    /**
     * The bounds take hold when the driver's question arms the registry, not before. Under a budget the configured
     * shape does not fit, the operator is as configured while the query is far from it: it takes input anytime. With
     * the page that finds the query half way there, fewer pages wait for the workers and for the driver, the workers
     * split at a share of the budget, and the driver waits for room once as many pages wait as the bound says, until
     * a worker takes one. The pool here holds its tasks until the test runs them, so that nothing races.
     */
    public void testTheBoundsTakeHoldWhenTheRegistryIsArmed() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long budget = ByteSizeValue.ofMb(8).getBytes();
        long threshold = ByteSizeValue.ofKb(512).getBytes();
        List<Runnable> tasks = new ArrayList<>();
        var config = new HashAggregationOperator.ParallelConfig(tasks::add, 4, 4, 2048, threshold);
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // what the rest of the query holds: charged, the query is past its budget
        CircuitBreaker query = driverContext.queryScope().breaker();
        int rowsPerPage = 64;
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, rowsPerPage);
        HashAggregationOperator origin = sumByWideKeysOperator(driverContext, config, 4);
        Operator promoted = origin;
        long rows = 0;
        try {
            while (promoted == origin) {
                origin.addInput(source.getOutput());
                rows += rowsPerPage;
                promoted = origin.tryPromote(driverContext);
            }
        } finally {
            if (promoted == origin) {
                origin.close();
            }
        }
        ParallelHashAggregationOperator parallel = (ParallelHashAggregationOperator) promoted;
        long pressure = 0;
        long groups = 0;
        try {
            for (int fed = 0; fed < 40; fed++) {
                assertTrue("an operator that is not armed takes input anytime", parallel.needsInput());
                parallel.addInput(source.getOutput());
                rows += rowsPerPage;
                assertNull("far from the budget", parallel.armed());
            }
            pressure = budget;
            query.addWithoutBreaking(pressure);
            parallel.addInput(source.getOutput());
            rows += rowsPerPage;
            PartitionedHashAggregations.Armed armed = parallel.armed();
            assertNotNull("armed with the page that found the query past half its budget", armed);
            int capacity = armed.workers() * armed.pagesPerWorker();
            assertThat("fewer pages wait for the workers", capacity, lessThan(16));
            assertThat("fewer pages wait for the driver", armed.outputPages(), lessThan(16));
            assertThat(armed.spillSplitThreshold(), equalTo(PartitionedHashAggregations.spillSplitThreshold(budget, armed.workers())));
            assertThat(armed.splitThreshold(), equalTo(Math.min(threshold, armed.spillSplitThreshold())));
            // the tasks are held: nothing takes a page, and the driver's own drains leave less than the bound
            int taken = 0;
            while (parallel.needsInput()) {
                assertThat("the input takes no more than its bound", taken++, lessThan(capacity));
                parallel.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            assertFalse("the driver waits for room", parallel.isBlocked().listener().isDone());
            runAll(tasks);
            assertTrue("a worker made room", parallel.isBlocked().listener().isDone());
            assertTrue(parallel.needsInput());
            query.addWithoutBreaking(-pressure);
            pressure = 0;
            parallel.finish();
            for (int turns = 0; parallel.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                runAll(tasks);
                Page output = parallel.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
            var status = (HashAggregationOperator.Status) parallel.status();
            assertSpilled((ParallelHashAggregationOperator.PartitioningStatus) status.extraFields().getLast());
        } finally {
            query.addWithoutBreaking(-pressure);
            parallel.close();
            runAll(tasks);
        }
        assertThat(groups, equalTo(rows));
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        safeGet(asyncActionsDone);
    }

    /**
     * Under an output bound of one page the workers go on emitting when the driver emits too. A worker that finds
     * the bound asks for room, and the driver's poll that makes room schedules the workers: also the poll that
     * takes the page this thread has just emitted itself, which is the only page there is when a worker's task
     * found the bound on it. The pool rejects until the driver has emitted its first partition, so that the output
     * is empty with no task on its way, and from then on runs a task where it is scheduled: the driver's next
     * emit schedules its worker, whose task finds the driver's page and asks. The driver, which looked for the
     * request only after a poll that found a page before it emitted, went on to emit every partition itself.
     */
    public void testWorkersEmitUnderAnOutputBoundOfOnePageWhenTheDriverEmitsToo() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long budget = ByteSizeValue.ofKb(3584).getBytes();
        AtomicBoolean runsTasks = new AtomicBoolean();
        Executor pool = command -> {
            if (runsTasks.get()) {
                command.run();
            } else {
                reject(command);
            }
        };
        var config = new HashAggregationOperator.ParallelConfig(
            pool,
            2,
            4,
            128,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        CircuitBreaker query = driverContext.queryScope().breaker();
        int rowsPerPage = 64;
        // half a megabyte of keys: with half the budget charged for the rest of the query the operator is armed, and
        // the query stays under its budget, so that nothing is written and no partition waits for a restore
        int rows = 16 * rowsPerPage;
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, rows, rowsPerPage);
        HashAggregationOperator origin = sumByWideKeysOperator(driverContext, config, 4);
        Operator promoted = origin;
        try {
            while (promoted == origin) {
                origin.addInput(source.getOutput());
                promoted = origin.tryPromote(driverContext);
            }
        } finally {
            if (promoted == origin) {
                origin.close();
            }
        }
        ParallelHashAggregationOperator parallel = (ParallelHashAggregationOperator) promoted;
        long pressure = budget / 2;
        query.addWithoutBreaking(pressure);
        long groups = 0;
        try {
            Page page;
            while ((page = source.getOutput()) != null) {
                assertTrue("the driver drains the input the pool leaves to it", parallel.needsInput());
                parallel.addInput(page);
            }
            assertNotNull("armed with the query half way to its budget", parallel.armed());
            assertThat("one page waits for the driver", parallel.armed().outputPages(), equalTo(1));
            parallel.finish();
            for (int turns = 0; parallel.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                Page output = parallel.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                    // the driver has emitted a partition and taken it: from here on the pool runs its tasks
                    runsTasks.set(true);
                }
            }
            Map<String, Object> status = XContentHelper.convertToMap(JsonXContent.jsonXContent, Strings.toString(parallel.status()), false);
            var hashStatus = (HashAggregationOperator.Status) parallel.status();
            var spill = ((ParallelHashAggregationOperator.PartitioningStatus) hashStatus.extraFields().getLast()).spill();
            assertThat("nothing was written", spill.spillRuns(), equalTo(0));
            long inlineRows = ((Number) ((Map<?, ?>) status.get("partitioning")).get("inline_emit_rows")).longValue();
            assertThat("the driver emits its two partitions, the workers the rest", inlineRows, lessThan((long) rows / 8));
        } finally {
            query.addWithoutBreaking(-pressure);
            parallel.close();
        }
        assertThat(groups, equalTo((long) rows));
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        safeGet(asyncActionsDone);
    }

    /**
     * An operator promoted by a received partitioned block has no group of its own to size its bounds from, and has
     * seen no page. Armed, it sizes them from what the block holds for each of its keys: the output waiting for the
     * driver stays within a quarter of the budget and fewer pages wait for the workers, as for an operator promoted on
     * groups of its own, where the configured forty pages of half a megabyte each are five budgets.
     */
    public void testAnOperatorPromotedByAReceivedBlockIsBoundedWhenArmed() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long budget = ByteSizeValue.ofMb(4).getBytes();
        var config = new HashAggregationOperator.ParallelConfig(EsExecutors.DIRECT_EXECUTOR_SERVICE, 4, 10, 1024);
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext first = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        DriverContext second = spillingDriverContext(first);
        // what the rest of the query holds: charged, the query is past its budget and the registry arms with the block
        CircuitBreaker query = second.queryScope().breaker();
        long pressure = 0;
        Operator promoted = sumByWideKeysOperator(second, config, 4, AggregatorMode.FINAL, false);
        try {
            Page partitioned = null;
            try (HashAggregationOperator partial = sumByWideKeysOperator(first, config, 4, AggregatorMode.INITIAL, true)) {
                WideKeysSource source = new WideKeysSource(first.blockFactory(), 4, Integer.MAX_VALUE, 64);
                while (partitioned == null) {
                    partial.addInput(source.getOutput());
                    partitioned = partial.getOutput();
                }
            }
            assertThat(partitioned.getBlock(0), instanceOf(PartitionedAggregationBlock.class));
            partitioned.allowPassingToDifferentDriver();
            pressure = budget;
            query.addWithoutBreaking(pressure);
            promoted.addInput(partitioned);
            promoted = promoted.tryPromote(second);
            PartitionedHashAggregations.Armed armed = ((ParallelHashAggregationOperator) promoted).armed();
            assertNotNull("armed with the block that promoted it", armed);
            // an output page is 1024 groups of four 120-byte keys with their offsets
            long pageBytes = 1024 * 4 * 124;
            assertThat("the output waits within a quarter of the budget", armed.outputPages() * pageBytes, lessThanOrEqualTo(budget / 4));
            assertThat("fewer pages wait for the workers", armed.workers() * armed.pagesPerWorker(), lessThan(4 * 10));
        } finally {
            query.addWithoutBreaking(-pressure);
            promoted.close();
        }
        second.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        second.waitForAsyncActions(asyncActionsDone);
        safeGet(asyncActionsDone);
    }

    /** Runs the tasks a holding pool was handed, and those they hand it meanwhile. */
    private static void runAll(List<Runnable> tasks) {
        while (tasks.isEmpty() == false) {
            tasks.removeFirst().run();
        }
    }

    /**
     * Under its floor the aggregation still spills, and where it cannot go on the query fails as any query the breaker
     * refuses does: with the breaker's exception, not with a writer's or a reader's word about an earlier failure, and
     * with nothing left in the breaker or in the store. Budgets of a few pages against 12mb of keys, whose generations'
     * metadata alone is more than the breaker has.
     */
    public void testUnderTheFloorTheBreakerFailsTheQueryAndNothingStays() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        int rowsPerPage = 64;
        int rows = 400 * rowsPerPage;
        TestThreadPool four = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, "four", 4, 1024, "four", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            var config = new HashAggregationOperator.ParallelConfig(
                four.executor("four"),
                4,
                ParallelHashAggregationOperator.PAGE_PER_WORKER,
                1024,
                HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
            );
            for (int kb : new int[] { 150, 300, 600 }) {
                long budget = ByteSizeValue.ofKb(kb).getBytes();
                StoreAndCodec sc = newStoreAndCodec();
                BlockFactory node = blockFactory(ByteSizeValue.ofBytes(2 * budget));
                DriverContext driverContext = spillingDriverContext(node, ByteSizeValue.ofBytes(budget), 0, sc.store(), sc.codec());
                try (
                    Driver d = TestDriverFactory.create(
                        driverContext,
                        new WideKeysSource(driverContext.blockFactory(), 4, rows, rowsPerPage),
                        List.of(sumByWideKeysOperator(driverContext, config, 4)),
                        new PageConsumerOperator(Page::releaseBlocks)
                    )
                ) {
                    expectThrows(CircuitBreakingException.class, () -> new TestDriverRunner().run(d));
                }
                closeSpillingScopes();
                assertBusy(() -> assertThat("budget " + budget, sc.store().pendingOperations(), equalTo(0)));
                assertThat("budget " + budget, sc.store().bytesInUse(), equalTo(0L));
                assertThat("budget " + budget, sc.store().liveReaders(), equalTo(0));
                assertBusy(() -> assertThat("budget " + budget, node.breaker().getUsed(), equalTo(0L)));
            }
        } finally {
            ThreadPool.terminate(four, 30, TimeUnit.SECONDS);
        }
    }

    /**
     * A breaker that refuses while the workers combine, by chance rather than by a held step as in the two tests
     * below: the driver and the workers keep megabytes reserved in their local breakers, as the planner's do on a
     * large heap, under a breaker of a few megabytes, so the query spills and then fails in phase two, on a worker's
     * thread or on the driver's, with the pool running its tasks or rejecting every other, the store completing on
     * another thread and the codec on a pool. The driver comes back with the breaker's exception, as every run of
     * this shape has so far, or with every group, and nothing stays.
     * <p>
     * Coverage of a failure in phase two under threads: it fails when the driver does not come back, when what comes
     * out is not the breaker's exception, or when a reservation or a spilled byte stays. It does not notice a failed
     * step that is not final under its worker's lock: {@link #testAFailedStepOfPhaseTwoIsFinalBeforeTheWorkerIsUnlocked}
     * and {@link #testACombinerWhosePartitionFailedHoldsNone} are what does.
     */
    public void testABreakerThatRefusesWhileCombiningFailsTheQueryAndNothingStays() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        int rowsPerPage = 64;
        long rowBytes = 4 * 124;
        long pageBytes = rowsPerPage * rowBytes;
        long floor = pageBytes;
        while (PartitionedHashAggregations.InFlight.fits(floor, pageBytes) == false) {
            floor += pageBytes;
        }
        long budget = 4 * floor;
        int rows = (int) (3 * budget / rowBytes);
        LocalCircuitBreaker.SizeSettings megabytes = new LocalCircuitBreaker.SizeSettings(
            ByteSizeValue.ofKb(512).getBytes(),
            ByteSizeValue.ofMb(4).getBytes()
        );
        TestThreadPool four = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, "four", 4, 1024, "four", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            Executor pool = four.executor("four");
            AtomicInteger taken = new AtomicInteger();
            Executor rejectsEveryOther = command -> {
                if (taken.getAndIncrement() % 2 == 0) {
                    reject(command);
                } else {
                    pool.execute(command);
                }
            };
            for (int run = 0; run < 6; run++) {
                var config = new HashAggregationOperator.ParallelConfig(
                    run % 3 == 2 ? rejectsEveryOther : pool,
                    4,
                    ParallelHashAggregationOperator.PAGE_PER_WORKER,
                    1024,
                    HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
                );
                MemorySpillStore store = newStore(MemorySpillStore.Completion.EXECUTOR);
                BlockFactory node = blockFactory(ByteSizeValue.ofBytes(2 * budget));
                // the fixture's context makes the scope, and closes it; the driver's own reserves megabytes
                QueryScope scope = spillingDriverContext(node, ByteSizeValue.ofBytes(budget), 0, store, threadPool.generic()).queryScope();
                AtomicLong groups = new AtomicLong();
                try (QueryScope.DriverAllocation allocation = scope.newDriverAllocation(megabytes)) {
                    DriverContext driverContext = new DriverContext(
                        allocation.bigArrays(),
                        allocation.blockFactory(),
                        megabytes,
                        "megabytes reserved",
                        scope
                    );
                    try (
                        Driver d = TestDriverFactory.create(
                            driverContext,
                            new WideKeysSource(driverContext.blockFactory(), 4, rows, rowsPerPage),
                            List.of(sumByWideKeysOperator(driverContext, config, 4)),
                            new PageConsumerOperator(page -> {
                                groups.addAndGet(page.getPositionCount());
                                page.releaseBlocks();
                            })
                        )
                    ) {
                        new TestDriverRunner().run(d);
                        assertThat("every group of a query that completes", groups.get(), equalTo((long) rows));
                    } catch (CircuitBreakingException e) {
                        // the query fails as it does without spilling, here with groups out already
                    }
                    driverContext.finish();
                    PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
                    driverContext.waitForAsyncActions(asyncActionsDone);
                    asyncActionsDone.get(30, TimeUnit.SECONDS);
                }
                closeSpillingScopes();
                assertBusy(() -> assertThat(store.pendingOperations(), equalTo(0)));
                assertThat(store.bytesInUse(), equalTo(0L));
                assertThat(store.liveReaders(), equalTo(0));
                assertBusy(() -> assertThat(node.breaker().getUsed(), equalTo(0L)));
            }
        } finally {
            ThreadPool.terminate(four, 30, TimeUnit.SECONDS);
        }
    }

    /**
     * A step of phase two that throws has failed the operator before the worker's lock is let go. A task records its
     * own failure only once its thread is out of the worker, and until then the driver's pass, or another task, may
     * lock the worker: it must find the failure, not a worker to move on with a partition gone. The pool here holds its
     * tasks, and the test runs the one task of phase two in two steps, its work and then its failure, with the
     * driver's look in between. What throws is a replacement aggregator the start of a partition builds.
     */
    public void testAFailedStepOfPhaseTwoIsFinalBeforeTheWorkerIsUnlocked() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();
        List<Runnable> tasks = new ArrayList<>();
        var config = new HashAggregationOperator.ParallelConfig(tasks::add, 1, 4, 256);
        GroupingAggregator.Factory sum = new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(
            AggregatorMode.SINGLE,
            List.of(1)
        );
        AtomicBoolean refuse = new AtomicBoolean();
        GroupingAggregator.Factory factory = new GroupingAggregator.Factory() {
            @Override
            public GroupingAggregator apply(DriverContext context) {
                if (refuse.get()) {
                    throw new CircuitBreakingException("replacement aggregator", CircuitBreaker.Durability.TRANSIENT);
                }
                return sum.apply(context);
            }

            @Override
            public String describe() {
                return sum.describe();
            }
        };
        HashAggregationOperator hash = new HashAggregationOperator(
            AggregatorMode.SINGLE,
            List.of(factory),
            dc -> BlockHash.build(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)), dc.blockFactory(), 128, false, true),
            1024,
            0.5,
            1024,
            null,
            driverContext,
            config,
            false
        );
        ParallelHashAggregationOperator op = new ParallelHashAggregationOperator(config, hash);
        hash.close();
        try {
            int rowsPerPage = 512;
            for (int first = 0; first < 4 * rowsPerPage; first += rowsPerPage) {
                try (LongBlock.Builder keys = blockFactory.newLongBlockBuilder(rowsPerPage)) {
                    for (int r = first; r < first + rowsPerPage; r++) {
                        keys.appendLong(r);
                    }
                    op.addInput(new Page(keys.build(), blockFactory.newConstantIntBlockWith(1, rowsPerPage)));
                }
            }
            // the driver's thread hashes and splits what the held task does not, and starts phase two
            op.finish();
            assertThat("the worker's one task waits in the pool", tasks, hasSize(1));
            var task = (ParallelHashAggregationOperator.WorkerTask) tasks.removeFirst();
            refuse.set(true);
            CircuitBreakingException failure = expectThrows(CircuitBreakingException.class, task::doRun);
            refuse.set(false);
            assertTrue("recorded before the worker was unlocked", op.hasFailure());
            assertSame(failure, expectThrows(CircuitBreakingException.class, op::getOutput));
            task.onFailure(failure);
            task.onAfter();
        } finally {
            op.close();
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        safeGet(asyncActionsDone);
    }

    /**
     * A combiner whose partition failed holds none: the generation it stopped in is half combined and its slice off
     * the queue, so a second look at that partition would find the next generation's slice, or none, where it expects
     * that one. The store fails a slice's read here, and the combiner goes on to another partition as if it had never
     * started the failed one.
     */
    public void testACombinerWhosePartitionFailedHoldsNone() throws Exception {
        long budget = ByteSizeValue.ofMb(64).getBytes();
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        HashAggregationOperator op = sumByLongOperator(driverContext);
        List<Exception> failures = new ArrayList<>();
        PartitionedHashAggregations registry = spillingRegistry(driverContext, op::spawnWorker, 1, failures::add);
        CircuitBreaker query = driverContext.queryScope().breaker();
        PartitionedHashAggregations.Combiner combiner = null;
        try {
            query.addWithoutBreaking(budget);
            try {
                for (int batch = 0; batch < 3; batch++) {
                    splitBatch(driverContext, registry, op, batch);
                }
            } finally {
                query.addWithoutBreaking(-budget);
            }
            assertThat("every generation is on disk", registry.spillStatus().spillRuns(), equalTo(3));
            combiner = registry.newCombiner(op);
            store.setFailureInjection(operation -> operation.equals("read") ? new IOException("no slice") : null);
            int failed = -1;
            for (int p = 0; failed < 0 && p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                combiner.begin(p);
                try {
                    assertNull("a partition without keys reads nothing", combiner.advance());
                } catch (IllegalStateException e) {
                    assertThat(e.getMessage(), containsString("failed to restore partition [" + p + "]"));
                    failed = p;
                }
            }
            assertThat("a thousand keys a generation leave some partition with a slice", failed, greaterThanOrEqualTo(0));
            assertThat(failures, hasSize(greaterThan(0)));
            assertFalse("the failed partition is not in progress", combiner.inProgress());
            store.setFailureInjection(operation -> null);
            combiner.begin(failed);
            assertNull("the same partition combines from its first generation", combiner.advance());
            assertThat(op.blockHash.numKeys(), greaterThan(0));
        } finally {
            Releasables.close(combiner, registry, op);
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * The in-flight shape is the configured one unless the budget is small for the pages and batches: a large budget, or
     * pages of unknown size, bound nothing; a 1 GB heap's default budget only shortens the input's queue; the budget of a
     * 5% breaker on a 1 GB heap, against pages of 2.4mb, leaves one worker and one page.
     */
    public void testInFlightBoundsOnlyASmallBudget() {
        long mb = ByteSizeValue.ofMb(1).getBytes();
        var configured = new PartitionedHashAggregations.InFlight(16, ParallelHashAggregationOperator.PAGE_PER_WORKER, false);
        assertSame(configured, configured.within(Long.MAX_VALUE / 4, 3 * mb));
        assertSame(configured, configured.within(25 * mb, 0));
        // half of a 60% breaker on a 30gb heap, and on an 8gb one
        assertSame(configured, configured.within(9 * 1024 * mb, mb / 4));
        assertSame(configured, configured.within(2 * 1024 * mb + 400 * mb, mb / 4));
        // half of a 60% breaker on a 1gb heap
        var oneGb = configured.within(307 * mb, mb / 4);
        assertTrue(oneGb.bounded());
        assertThat(oneGb.workers(), equalTo(16));
        assertThat(oneGb.pagesPerWorker(), greaterThan(1));
        // half of a 5% breaker on a 1gb heap
        assertThat(configured.within(1024 * mb / 20 / 2, 5 * mb / 2), equalTo(new PartitionedHashAggregations.InFlight(1, 1, true)));
    }

    /**
     * A batch of the model is a share of the budget also where the share is above the configured threshold, since
     * that is what a worker that has written a batch splits at. Under a budget large for sixteen megabytes, pages of
     * megabytes leave the workers' batches less room than the configured threshold suggests: with batches of sixteen
     * megabytes sixteen workers and ten pages each fit three quarters of 2,457 MB, with batches of a share, 30 MB,
     * they would hold more than the budget.
     */
    public void testInFlightCountsABatchOfAShare() {
        long mb = ByteSizeValue.ofMb(1).getBytes();
        long budget = 2457 * mb;
        long pageBytes = 286 * mb / 100;
        var configured = new PartitionedHashAggregations.InFlight(16, ParallelHashAggregationOperator.PAGE_PER_WORKER, false);
        long share = PartitionedHashAggregations.spillSplitThreshold(budget, 16);
        assertThat("above the configured threshold", share, greaterThan(HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD));
        var shape = configured.within(budget, pageBytes);
        assertTrue("the configured shape does not fit with batches of a share", shape.bounded());
        // what the shape holds with every batch a share: the pages at twice their keys, the hash at twice its batch,
        // the split's copy, and a copy for each of the four writes
        long batch = PartitionedHashAggregations.spillSplitThreshold(budget, shape.workers());
        long held = shape.workers() * ((shape.pagesPerWorker() + 1) * 2 * pageBytes + 3 * batch) + 4 * batch;
        assertThat("within three quarters of the budget", held, lessThanOrEqualTo(budget / 4 * 3));
        long configuredHeld = 16 * ((ParallelHashAggregationOperator.PAGE_PER_WORKER + 1) * 2 * pageBytes + 3 * share) + 4 * share;
        assertThat("where the configured shape holds more than the budget", configuredHeld, greaterThan(budget));
    }

    /**
     * The output waiting for the driver is the configured count of pages unless those take more than a quarter of the
     * budget: pages of unknown size, or a large budget, bound nothing; one page waits whatever its size.
     */
    public void testOutputBoundedByItsBytesUnderASmallBudget() {
        long mb = ByteSizeValue.ofMb(1).getBytes();
        assertThat(PartitionedHashAggregations.outputPages(4 * mb, 0, 12), equalTo(12));
        assertThat(PartitionedHashAggregations.outputPages(1024 * mb, mb / 2, 12), equalTo(12));
        assertThat(PartitionedHashAggregations.outputPages(Long.MAX_VALUE, mb / 2, 12), equalTo(12));
        // the wide keys above: twelve pages of half a megabyte each are more than the whole 4mb budget
        assertThat(PartitionedHashAggregations.outputPages(4 * mb, mb / 2, 12), equalTo(2));
        assertThat(PartitionedHashAggregations.outputPages(4 * mb, 2 * mb, 12), equalTo(1));
    }

    /**
     * A slice run's chunk is the power of two that holds one partition's slice, a 256th of its generation, within 4kb
     * and 64kb; its reader's window is two chunks, and one of the largest.
     */
    public void testSliceChunkFollowsTheGeneration() {
        long slices = PartitionedHashTable.NUM_PARTITIONS;
        assertThat(PartitionedHashAggregations.sliceChunkBytes(0), equalTo(4096));
        assertThat(PartitionedHashAggregations.sliceChunkBytes(slices * 4096), equalTo(4096));
        assertThat(PartitionedHashAggregations.sliceChunkBytes(slices * 4097), equalTo(8192));
        // four workers under half of a 5% breaker on a 1gb heap split at 839kb, slices of 3.3kb
        long smallHeap = PartitionedHashAggregations.spillSplitThreshold(ByteSizeValue.ofGb(1).getBytes() / 20 / 2, 4);
        assertThat(PartitionedHashAggregations.sliceChunkBytes(smallHeap), equalTo(4096));
        assertThat(PartitionedHashAggregations.sliceChunkBytes(slices * 20_000), equalTo(32768));
        // the configured threshold and anything larger: the chunk as it was
        assertThat(
            PartitionedHashAggregations.sliceChunkBytes(HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD),
            equalTo(PartitionedHashAggregations.CHUNK_BYTES)
        );
        assertThat(PartitionedHashAggregations.sliceChunkBytes(Long.MAX_VALUE), equalTo(PartitionedHashAggregations.CHUNK_BYTES));
        int trailer = FramedRunLayout.CHUNK_TRAILER_BYTES;
        assertThat(PartitionedHashAggregations.sliceWindowBytes(4096), equalTo(2 * (4096 + trailer)));
        assertThat(PartitionedHashAggregations.sliceWindowBytes(32768), equalTo(2 * (32768 + trailer)));
        assertThat(
            PartitionedHashAggregations.sliceWindowBytes(PartitionedHashAggregations.CHUNK_BYTES),
            equalTo(PartitionedHashAggregations.CHUNK_BYTES)
        );
    }

    /**
     * Generations admitted before the first spill stay resident, up to the whole budget, with the workers' batches, the
     * writes and the spilled generations' metadata on top. While the query is still past its budget each admission
     * sends one of them out after its own generation; a query back under its budget keeps the rest for phase two.
     */
    public void testResidentGenerationsLeaveWhileTheQueryIsPastItsBudget() throws Exception {
        long budget = ByteSizeValue.ofMb(64).getBytes();
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        HashAggregationOperator op = sumByLongOperator(driverContext);
        PartitionedHashAggregations registry = spillingRegistry(driverContext, op, 1);
        // what the rest of the query holds: charged, the query is past its budget
        CircuitBreaker query = driverContext.queryScope().breaker();
        long pressure = 0;
        try {
            int batch = 0;
            for (; batch < 3; batch++) {
                splitBatch(driverContext, registry, op, batch);
            }
            assertThat("far from the budget every generation stays", registry.spillStatus().spillRuns(), equalTo(0));
            pressure = budget;
            query.addWithoutBreaking(pressure);
            splitBatch(driverContext, registry, op, batch++);
            assertThat("past the budget a resident generation follows the one written", registry.spillStatus().spillRuns(), equalTo(2));
            query.addWithoutBreaking(-pressure);
            pressure = 0;
            splitBatch(driverContext, registry, op, batch++);
            assertThat("back under the budget the resident ones stay", registry.spillStatus().spillRuns(), equalTo(3));
            pressure = budget;
            query.addWithoutBreaking(pressure);
            splitBatch(driverContext, registry, op, batch++);
            splitBatch(driverContext, registry, op, batch++);
            assertThat("the last two resident generations went", registry.spillStatus().spillRuns(), equalTo(7));
            splitBatch(driverContext, registry, op, batch++);
            assertThat("none is left to send", registry.spillStatus().spillRuns(), equalTo(8));
        } finally {
            query.addWithoutBreaking(-pressure);
            registry.close();
            op.close();
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * A decoder the breaker refuses leaves the registry as it was, not armed, the generation resident and the query
     * alive: nothing was written that needs it. It is not asked for again with the pages that follow, each of which
     * would trip the breaker, but once the registry holds twice what it held, which under this budget is far less
     * than an eighth of it more: that generation is then written and a resident one sent after it. The supplier that
     * throws stands for a breaker with no room for the decoder's hash, which a limit cannot place on that allocation.
     */
    public void testARefusedDecoderLeavesTheGenerationResident() throws Exception {
        long budget = ByteSizeValue.ofMb(64).getBytes();
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        HashAggregationOperator op = sumByLongOperator(driverContext);
        AtomicInteger asked = new AtomicInteger();
        PartitionedHashAggregations registry = spillingRegistry(driverContext, () -> {
            if (asked.incrementAndGet() == 1) {
                throw new CircuitBreakingException("no room for the decoder", CircuitBreaker.Durability.TRANSIENT);
            }
            return op.spawnWorker();
        }, 1);
        CircuitBreaker query = driverContext.queryScope().breaker();
        try {
            // far from the budget: the first generation is admitted without a question to the breaker
            splitBatch(driverContext, registry, op, 0);
            assertThat(asked.get(), equalTo(0));
            query.addWithoutBreaking(budget);
            try {
                assertNull("refused its decoder, the registry is not armed", registry.armIfDue(0, 0, 0));
                assertThat(asked.get(), equalTo(1));
                for (int page = 0; page < 100; page++) {
                    assertNull("a page that adds nothing to the registry does not arm it", registry.armIfDue(0, 0, 0));
                }
                assertThat("nor does it ask for the decoder", asked.get(), equalTo(1));
                assertThat("the generation stays", registry.spillStatus().spillRuns(), equalTo(0));
                int batch = 1;
                while (asked.get() == 1) {
                    assertThat("the registry doubles within a few batches", batch, lessThan(4));
                    splitBatch(driverContext, registry, op, batch++);
                }
                assertThat("asked once more", asked.get(), equalTo(2));
                assertThat("the batch at hand is written and a resident one follows", registry.spillStatus().spillRuns(), equalTo(2));
            } finally {
                query.addWithoutBreaking(-budget);
            }
        } finally {
            registry.close();
            op.close();
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * The same through the operator, against a breaker with a limit and nothing left under it while a page is
     * offered. The pool holds its tasks and the input takes every page, so what the operator holds is the pages that
     * wait: the first page's question trips the breaker on the decoder's hash, and the next to trip it is the page
     * that doubles what waits, up to an eighth of the budget, sixty pages here, and the page that adds an eighth of
     * the budget from there. Two hundred pages are nine trips, one of them in the last seventy.
     */
    public void testARefusedDecoderIsNotAskedForWithEveryPage() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long limit = ByteSizeValue.ofMb(64).getBytes();
        BlockFactory node = blockFactory(ByteSizeValue.ofBytes(limit));
        CircuitBreaker breaker = node.breaker();
        List<Runnable> workerTasks = new ArrayList<>();
        List<Runnable> none = new ArrayList<>();
        // a budget the operator is far from when it is built and past half of when the breaker is full
        DriverContext driverContext = spillingDriverContext(
            node,
            ByteSizeValue.ofMb(32),
            0,
            newStore(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        var config = new HashAggregationOperator.ParallelConfig(
            workerTasks::add,
            1,
            1000,
            1 << 20,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        HashAggregationOperator hash = sumByWideKeysOperator(driverContext, config, 4);
        ParallelHashAggregationOperator op = new ParallelHashAggregationOperator(config, hash);
        hash.close();
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, 64);
        try {
            long tripsBefore = breaker.getTrippedCount();
            long tripsBeforeTheLastSeventy = -1;
            for (int page = 0; page < 200; page++) {
                if (page == 130) {
                    tripsBeforeTheLastSeventy = breaker.getTrippedCount();
                }
                Page input = source.getOutput();
                assertTrue("not armed, the operator takes every page", op.needsInput());
                long squeeze = limit - breaker.getUsed();
                breaker.addWithoutBreaking(squeeze);
                try {
                    op.addInput(input);
                } finally {
                    breaker.addWithoutBreaking(-squeeze);
                }
                if (page == 0) {
                    assertThat("tripped by the first page's question", breaker.getTrippedCount(), equalTo(tripsBefore + 1));
                }
            }
            assertThat(
                "and by the pages that double what waits or add an eighth of the budget to it",
                breaker.getTrippedCount() - tripsBefore,
                lessThanOrEqualTo(10L)
            );
            assertThat(
                "by one at most in seventy pages, an eighth of the budget and a little more",
                breaker.getTrippedCount() - tripsBeforeTheLastSeventy,
                lessThanOrEqualTo(1L)
            );
        } finally {
            op.close();
            runAll(workerTasks, none);
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * Under a budget of a byte, which a test's pragma may give, an eighth of the budget is nothing: the point a
     * refused decoder is asked for again must still lie past what the registry held, or every page asks for it and
     * trips the breaker although nothing has grown. The same question a hundred times asks for the decoder once, and
     * a byte more asks again. What the registry holds is the pages that wait; the operator is there for the query to
     * hold something, and so be past half of its budget.
     */
    public void testARefusedDecoderIsNotAskedForAgainUnderAByteOfBudget() throws Exception {
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        HashAggregationOperator op = sumByLongOperator(driverContext);
        AtomicInteger asked = new AtomicInteger();
        PartitionedHashAggregations registry = spillingRegistry(driverContext, () -> {
            asked.incrementAndGet();
            throw new CircuitBreakingException("no room for the decoder", CircuitBreaker.Durability.TRANSIENT);
        }, 1);
        try {
            long waiting = between(1, 1 << 20);
            for (int page = 0; page < 100; page++) {
                assertNull("refused its decoder, the registry is not armed", registry.armIfDue(0, 0, waiting));
            }
            assertThat("asked for once while it holds what it held", asked.get(), equalTo(1));
            assertNull(registry.armIfDue(0, 0, waiting + 1));
            assertThat("and again with a byte more", asked.get(), equalTo(2));
        } finally {
            registry.close();
            op.close();
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * What the driver's question reads of the workers, counted. A query far from its budget asks with every page and
     * is told no for all of them: once what its generations hold and what waits for them is at the scope's own-state
     * minimum the workers decide nothing, and are not read. Under the minimum they are read, once a question, and
     * their word counts: with the query half way to its budget it has the decoder asked for.
     */
    public void testTheDriversQuestionReadsTheWorkersOnlyWhereTheyDecideIt() throws Exception {
        long minimum = ByteSizeValue.ofMb(1).getBytes();
        ByteSizeValue budget = ByteSizeValue.ofMb(64);
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(budget, minimum, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        AtomicInteger read = new AtomicInteger();
        AtomicLong batches = new AtomicLong();
        AtomicInteger decoders = new AtomicInteger();
        PartitionedHashAggregations registry = spillingRegistry(driverContext, () -> {
            decoders.incrementAndGet();
            throw new CircuitBreakingException("no room for the decoder", CircuitBreaker.Durability.TRANSIENT);
        }, 4, e -> { throw new AssertionError(e); }, () -> {
            read.incrementAndGet();
            return batches.get();
        });
        try {
            for (int page = 0; page < 100; page++) {
                assertNull(registry.armIfDue(0, 0, minimum + page));
            }
            assertThat("past the minimum without them, the workers are not read", read.get(), equalTo(0));
            for (int page = 0; page < 100; page++) {
                assertNull(registry.armIfDue(0, 0, minimum - 1 - page));
            }
            assertThat("under it they are, once a question", read.get(), equalTo(100));
            assertThat("a query far from its budget is not armed", decoders.get(), equalTo(0));
            // half way to its budget, what the workers hold takes the operator to the minimum
            CircuitBreaker query = driverContext.queryScope().breaker();
            long pressure = budget.getBytes() / 2;
            query.addWithoutBreaking(pressure);
            try {
                assertNull("under the minimum with nothing in the batches", registry.armIfDue(0, 0, minimum - 1));
                assertThat(decoders.get(), equalTo(0));
                batches.set(1);
                assertNull("refused its decoder", registry.armIfDue(0, 0, minimum - 1));
                assertThat("the workers' word took it to the minimum", decoders.get(), equalTo(1));
            } finally {
                query.addWithoutBreaking(-pressure);
            }
        } finally {
            registry.close();
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * The driver sizes the page it hands over only while the generations alone are under the scope's own-state
     * minimum, and the registry says when that ends. From then on no page is sized for a query that stays far from
     * its budget, whatever waits. A refused decoder brings it back: the point it is asked for again at is measured
     * by all the operator holds.
     */
    public void testPagesAreSizedOnlyUnderTheMinimum() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long minimum = ByteSizeValue.ofKb(64).getBytes();
        ByteSizeValue budget = ByteSizeValue.ofMb(64);
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(budget, minimum, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        HashAggregationOperator op = sumByLongOperator(driverContext);
        AtomicInteger decoders = new AtomicInteger();
        PartitionedHashAggregations registry = spillingRegistry(driverContext, () -> {
            decoders.incrementAndGet();
            throw new CircuitBreakingException("no room for the decoder", CircuitBreaker.Durability.TRANSIENT);
        }, 1);
        try {
            assertTrue("under the minimum from the start", registry.sizePages());
            assertNull(registry.armIfDue(0, 0, 2 * minimum));
            assertTrue("what waits does not end it", registry.sizePages());
            int batch = 0;
            while (registry.sizePages()) {
                assertThat("the generations reach the minimum", batch, lessThan(100));
                splitBatch(driverContext, registry, op, batch++);
                assertNull(registry.armIfDue(0, 0, 0));
            }
            for (int page = 0; page < 10; page++) {
                assertNull(registry.armIfDue(0, 0, 0));
                assertFalse("the generations only grow", registry.sizePages());
            }
            assertThat("a query far from its budget is not armed", decoders.get(), equalTo(0));
            // half way to its budget the decoder is asked for, and refused
            CircuitBreaker query = driverContext.queryScope().breaker();
            long pressure = budget.getBytes() / 2;
            query.addWithoutBreaking(pressure);
            try {
                assertNull("refused its decoder", registry.armIfDue(0, 0, 0));
                assertThat(decoders.get(), equalTo(1));
                assertTrue("refused, the pages are sized again", registry.sizePages());
            } finally {
                query.addWithoutBreaking(-pressure);
            }
        } finally {
            registry.close();
            op.close();
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * The point a refused decoder is asked for again at is measured by the question that follows the refusal, whose
     * page the driver sizes: the refused question may have come with a size many pages old. Here the pages have
     * grown twentyfold since the last one sized, and nothing else has: the next question does not ask for the
     * decoder again, as one measured by the stale size would at once, and the point lies an eighth of the budget
     * past what that question found.
     */
    public void testARefusalIsMeasuredByTheQuestionThatFollows() throws Exception {
        ByteSizeValue budget = ByteSizeValue.ofMb(64);
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(budget, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        AtomicInteger decoders = new AtomicInteger();
        PartitionedHashAggregations registry = spillingRegistry(driverContext, () -> {
            decoders.incrementAndGet();
            throw new CircuitBreakingException("no room for the decoder", CircuitBreaker.Durability.TRANSIENT);
        }, 1);
        // half way to its budget throughout: every question past the point asks for the decoder
        CircuitBreaker query = driverContext.queryScope().breaker();
        long pressure = budget.getBytes() / 2;
        query.addWithoutBreaking(pressure);
        try {
            long stale = ByteSizeValue.ofMb(1).getBytes();
            assertFalse(registry.sizeNextPage());
            assertNull("refused its decoder", registry.armIfDue(0, 0, stale));
            assertThat(decoders.get(), equalTo(1));
            assertTrue("the next page is sized", registry.sizeNextPage());
            long sized = 20 * stale;
            assertNull(registry.armIfDue(0, 0, sized));
            assertThat("measured, not asked again", decoders.get(), equalTo(1));
            assertFalse(registry.sizeNextPage());
            assertNull(registry.armIfDue(0, 0, sized + budget.getBytes() / 8 - 1));
            assertThat("under an eighth of the budget more", decoders.get(), equalTo(1));
            assertNull(registry.armIfDue(0, 0, sized + budget.getBytes() / 8));
            assertThat("an eighth of the budget past what it was measured at", decoders.get(), equalTo(2));
        } finally {
            query.addWithoutBreaking(-pressure);
            registry.close();
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * The data drivers of a query each run an aggregation that partitions its output, and each asks the scope with
     * every page whether its batch is to be a share of the budget from then on. Twenty-five of them, as sixteen
     * processors run, on a node with room for half of them at the configured minimum, were never told yes: each held
     * half of that minimum when the breaker was full, and the query failed with nothing sent on to spill. Counted as
     * the operators that spill are, each answers to its share of half the budget, and with the query half way to its
     * budget an operator that holds its share splits its batch. The workers of a parallel operator are not counted,
     * nor is an operator that does not partition.
     */
    public void testAggregationsThatPartitionShareTheOwnStateMinimum() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long budget = ByteSizeValue.ofMb(100).getBytes();
        long configured = ByteSizeValue.ofMb(16).getBytes();
        int drivers = 25;
        long share = Math.ceilDiv(budget, 2L * drivers);
        DriverContext first = spillingDriverContext(
            ByteSizeValue.ofBytes(budget),
            configured,
            newStore(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        QueryScope scope = first.queryScope();
        List<Runnable> tasks = new ArrayList<>();
        // sixteen workers, as sixteen processors give: a batch's share of the budget is then less than the minimum's
        var config = new HashAggregationOperator.ParallelConfig(
            tasks::add,
            16,
            2,
            HashAggregationOperator.DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        assertThat(PartitionedHashAggregations.spillSplitThreshold(budget, 16), lessThan(share));
        List<Releasable> toClose = new ArrayList<>();
        try {
            // without a parallel configuration the operator does not partition: over rows it neither freezes nor is counted
            toClose.add(sumByWideKeysOperator(spillingDriverContext(first), null, 4, AggregatorMode.INITIAL, false));
            assertThat(scope.minSpillBytes(), equalTo(configured));
            List<HashAggregationOperator> initials = new ArrayList<>();
            for (int d = 0; d < drivers; d++) {
                HashAggregationOperator initial = sumByWideKeysOperator(
                    spillingDriverContext(first),
                    config,
                    4,
                    AggregatorMode.INITIAL,
                    true
                );
                toClose.add(initial);
                initials.add(initial);
                assertThat(
                    "the minimum with " + (d + 1) + " operators",
                    scope.minSpillBytes(),
                    equalTo(Math.min(configured, Math.ceilDiv(budget, 2L * (d + 1))))
                );
            }
            assertThat(scope.minSpillBytes(), equalTo(share));

            // one of them, with a batch of its share and far less than the configured minimum
            HashAggregationOperator op = initials.get(between(0, drivers - 1));
            WideKeysSource source = new WideKeysSource(first.blockFactory(), 4, Integer.MAX_VALUE, 64);
            while (op.estimatedBytesForPartitioning() < share) {
                assertFalse("no pressure yet, the batch is as configured", op.partitioningThresholdReached());
                op.addInput(source.getOutput());
            }
            assertThat(op.estimatedBytesForPartitioning(), lessThan(configured / 2));
            CircuitBreaker query = scope.breaker();
            long pressure = budget / 2;
            query.addWithoutBreaking(pressure);
            try {
                assertTrue("half way to the budget, an operator that holds its share splits its batch", op.partitioningThresholdReached());
            } finally {
                query.addWithoutBreaking(-pressure);
            }

            // promoted, its workers are operators without a scope: the count stays
            ParallelHashAggregationOperator parallel = new ParallelHashAggregationOperator(config, op);
            toClose.add(parallel);
            assertThat("workers are not counted", scope.minSpillBytes(), equalTo(share));
        } finally {
            Releasables.close(toClose);
            runAll(tasks);
        }
        first.finish();
        closeSpillingScopes();
    }

    /**
     * A decoder refused late, with half the budget held, is asked for again an eighth of the budget later, and the
     * operator is armed there when the node has room again: not at twice what it held, the whole budget in pages and
     * batches that are not split yet. The breaker is at twice the budget and has no room left for the one page that
     * finds the query half way to its budget, as when another query fills the node for a moment. The pool holds its
     * tasks while the input fills, so what the operator holds is its first generation and the pages that wait; armed,
     * it goes on to spill three budgets of keys and completes under that breaker.
     */
    public void testAnOperatorRefusedItsDecoderLateIsArmedAnEighthOfTheBudgetLater() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        long budget = ByteSizeValue.ofMb(8).getBytes();
        long limit = 2 * budget;
        BlockFactory node = blockFactory(ByteSizeValue.ofBytes(limit));
        CircuitBreaker breaker = node.breaker();
        List<Runnable> tasks = new ArrayList<>();
        DriverContext driverContext = spillingDriverContext(
            node,
            ByteSizeValue.ofBytes(budget),
            0,
            newStore(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        // a queue that takes every page before the arming without a task or a drain of the driver's own, so that
        // what waits is every page offered; armed, the registry cuts it to what the budget has room for
        var config = new HashAggregationOperator.ParallelConfig(
            tasks::add,
            1,
            1000,
            20_000,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
        int rowsPerPage = 64;
        int pages = (int) (3 * budget / (4 * 124) / rowsPerPage);
        WideKeysSource source = new WideKeysSource(driverContext.blockFactory(), 4, Integer.MAX_VALUE, rowsPerPage);
        long rows = 0;
        // promoted on groups of its own, far from the budget: not armed, and its registry knows what a key takes
        HashAggregationOperator origin = sumByWideKeysOperator(driverContext, config, 4);
        ParallelHashAggregationOperator op;
        try {
            for (int page = 0; page < 8; page++) {
                origin.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            op = new ParallelHashAggregationOperator(config, origin);
        } finally {
            origin.close();
        }
        long groups = 0;
        try {
            long tripsBefore = breaker.getTrippedCount();
            // the pages that wait, as the operator counts them: it holds its first generation besides, and no more
            // while the tasks are held
            long waiting = 0;
            long waitingWhenRefused = -1;
            long waitingWhenArmed = -1;
            int page = 0;
            for (; waitingWhenArmed < 0; page++) {
                assertThat("armed before the pages are a budget", waiting, lessThan(budget));
                assertTrue("not armed, the operator takes every page", op.needsInput());
                Page input = source.getOutput();
                long pageBytes = SpillReplay.blockBytes(input);
                rows += rowsPerPage;
                // the node is full for the page that finds the query half way to its budget, and has room after it
                boolean full = waitingWhenRefused < 0 && driverContext.queryScope().halfWayToBudget();
                long squeeze = full ? limit - breaker.getUsed() : 0;
                breaker.addWithoutBreaking(squeeze);
                try {
                    op.addInput(input);
                } finally {
                    breaker.addWithoutBreaking(-squeeze);
                }
                // the pages that wait are taken to be as large as the one at hand
                waiting = (page + 1) * pageBytes;
                if (full) {
                    assertThat("refused its decoder", breaker.getTrippedCount(), equalTo(tripsBefore + 1));
                    assertNull(op.armed());
                    waitingWhenRefused = waiting;
                } else if (op.armed() != null) {
                    waitingWhenArmed = waiting;
                }
            }
            assertThat("refused late", waitingWhenRefused, greaterThan(budget / 4));
            assertThat("the breaker tripped once", breaker.getTrippedCount(), equalTo(tripsBefore + 1));
            assertThat("fewer pages wait from here on", op.armed().pagesPerWorker(), lessThan(100));
            assertThat(
                "armed an eighth of the budget later, give or take a page",
                waitingWhenArmed - waitingWhenRefused,
                both(greaterThanOrEqualTo(budget / 8)).and(lessThan(budget / 8 + budget / 32))
            );
            for (; page < pages; page++) {
                for (int turns = 0; op.needsInput() == false; turns++) {
                    assertThat("the worker makes room", turns, lessThan(100));
                    runAll(tasks);
                }
                op.addInput(source.getOutput());
                rows += rowsPerPage;
            }
            op.finish();
            for (int turns = 0; op.isFinished() == false; turns++) {
                assertThat("the operator finishes", turns, lessThan(100_000));
                runAll(tasks);
                Page output = op.getOutput();
                if (output != null) {
                    groups += output.getPositionCount();
                    output.releaseBlocks();
                }
            }
            var status = (HashAggregationOperator.Status) op.status();
            assertSpilled((ParallelHashAggregationOperator.PartitioningStatus) status.extraFields().getLast());
        } finally {
            op.close();
            runAll(tasks);
        }
        assertThat(groups, equalTo(rows));
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        asyncActionsDone.get(30, TimeUnit.SECONDS);
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * A generation whose writer is not created, refused its buffers by the breaker or failed by the store, is whole: it
     * stays resident, the query lives, and a later admission sends it out. With the first writers failing the rest
     * spill; with every writer failing nothing does: the status shows no spill and the combiners are not bounded,
     * while the registry stays in its spilling stage and goes on bounding the input.
     */
    public void testAGenerationWithoutAWriterStaysResident() {
        for (int failures : new int[] { 3, Integer.MAX_VALUE }) {
            StoreAndCodec sc = newStoreAndCodec();
            AtomicInteger left = new AtomicInteger(failures);
            sc.store()
                .setFailureInjection(
                    operation -> operation.equals("createWriter") && left.getAndDecrement() > 0 ? new IOException("no writer") : null
                );
            DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, sc.store(), sc.codec());
            var status = runTest(10_000, true, false, driverContext.blockFactory(), driverContext, null, spillingConfig());
            var partitioning = partitioningStatus(status);
            if (failures == 3) {
                assertSpilled(partitioning);
            } else {
                assertThat(partitioning.spill().spillRuns(), equalTo(0));
            }
        }
    }

    /**
     * Once generations go to disk a generation is a share of the budget in keys as in bytes: the operator whose batch
     * the registry wrote splits the next at the share and at as many keys as a share holds, where the configured count
     * would close a batch of small groups long before it is a share. A batch that stays resident changes nothing.
     */
    public void testGenerationsOfSmallGroupsGrowToAShareOnceSpilling() throws Exception {
        long budget = ByteSizeValue.ofMb(64).getBytes();
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        HashAggregationOperator op = sumByLongOperator(driverContext);
        PartitionedHashAggregations registry = spillingRegistry(driverContext, op, 1);
        CircuitBreaker query = driverContext.queryScope().breaker();
        long configured = op.partitioningMemoryThreshold();
        long share = PartitionedHashAggregations.spillSplitThreshold(budget, 1);
        assertThat("the share is under the configured threshold", share, lessThan(configured));
        try {
            splitBatch(driverContext, registry, op, 0);
            assertThat("resident, the count is the configured one", op.partitioningRowThreshold(), equalTo(1024));
            query.addWithoutBreaking(budget);
            try {
                splitBatch(driverContext, registry, op, 1);
            } finally {
                query.addWithoutBreaking(-budget);
            }
            assertThat(registry.spillStatus().spillRuns(), equalTo(2));
            // a thousand longs with a sum are a few dozen bytes each on disk: a share holds tens of thousands of them
            assertThat(op.partitioningRowThreshold(), both(greaterThan(20 * 1024)).and(lessThanOrEqualTo((int) (share / Long.BYTES))));
            assertThat("the memory threshold is never lowered", op.partitioningMemoryThreshold(), equalTo(configured));
        } finally {
            registry.close();
            op.close();
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * A worker combining a partition holds it whole, so once generations spilled only as many workers combine at once as
     * half the budget has room for, and one whatever the sizes. A registry that did not spill bounds nothing.
     */
    public void testCombinersBoundedByTheLargestPartition() throws Exception {
        assertThat("resident generations combine as without a scope", combiners(ByteSizeValue.ofMb(64), false), equalTo(16));
        assertThat("a budget with room for none", combiners(ByteSizeValue.ofBytes(1), true), equalTo(1));
        // a partition of a thousand keys is a few hundred bytes: a combiner is the 33kb its two slices read ahead take,
        // each a window of two 4kb chunks that is held twice while it is read
        assertThat("a budget with room for three", combiners(ByteSizeValue.ofKb(232), true), equalTo(3));
        assertThat("a budget with room for all", combiners(ByteSizeValue.ofMb(64), true), equalTo(16));
    }

    /**
     * How many of sixteen workers combine, after one generation of a thousand keys, spilled or not.
     */
    private int combiners(ByteSizeValue budget, boolean spilled) throws Exception {
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(budget, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        HashAggregationOperator op = sumByLongOperator(driverContext);
        PartitionedHashAggregations registry = spillingRegistry(driverContext, op, 16);
        CircuitBreaker query = driverContext.queryScope().breaker();
        int combiners = 0;
        try {
            long pressure = spilled ? budget.getBytes() : 0;
            query.addWithoutBreaking(pressure);
            try {
                splitBatch(driverContext, registry, op, 0);
            } finally {
                query.addWithoutBreaking(-pressure);
            }
            assertThat(registry.spillStatus().spillRuns(), equalTo(spilled ? 1 : 0));
            while (combiners < 16 && registry.combines(combiners)) {
                combiners++;
            }
        } finally {
            registry.close();
            op.close();
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
        return combiners;
    }

    private static HashAggregationOperator sumByLongOperator(DriverContext driverContext) {
        var config = new HashAggregationOperator.ParallelConfig(EsExecutors.DIRECT_EXECUTOR_SERVICE, 1, 1, 1024);
        return new HashAggregationOperator(
            AggregatorMode.SINGLE,
            List.of(new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.SINGLE, List.of(1))),
            dc -> BlockHash.build(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)), dc.blockFactory(), 128, false, true),
            1024,
            0.5,
            1024,
            null,
            driverContext,
            config,
            false
        );
    }

    /**
     * A registry that may spill, over {@code op} alone, as a promotion builds it; a write or a restore that fails
     * fails the test.
     */
    private static PartitionedHashAggregations spillingRegistry(DriverContext driverContext, HashAggregationOperator op, int workers) {
        return spillingRegistry(driverContext, op::spawnWorker, workers);
    }

    private static PartitionedHashAggregations spillingRegistry(
        DriverContext driverContext,
        Supplier<HashAggregationOperator> decoder,
        int workers
    ) {
        return spillingRegistry(driverContext, decoder, workers, e -> { throw new AssertionError(e); });
    }

    private static PartitionedHashAggregations spillingRegistry(
        DriverContext driverContext,
        Supplier<HashAggregationOperator> decoder,
        int workers,
        Consumer<Exception> failed
    ) {
        return spillingRegistry(driverContext, decoder, workers, failed, () -> 0);
    }

    /**
     * @param batches what the workers' batches hold between them, as the driver's question reads it
     */
    private static PartitionedHashAggregations spillingRegistry(
        DriverContext driverContext,
        Supplier<HashAggregationOperator> decoder,
        int workers,
        Consumer<Exception> failed,
        LongSupplier batches
    ) {
        // nothing known of the input: the armed shape is the configured one, the split threshold a share of the budget
        var configured = new PartitionedHashAggregations.Configured(
            workers,
            1,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD,
            1024,
            1024,
            0,
            0
        );
        return new PartitionedHashAggregations(
            driverContext.blockFactory().parent().breaker(),
            driverContext.queryScope(),
            driverContext,
            decoder,
            configured,
            batches,
            new PartitionedHashAggregations.Events() {
                @Override
                public void generationPublished() {}

                @Override
                public void restoreLanded() {}

                @Override
                public void failed(Exception e) {
                    failed.accept(e);
                }
            }
        );
    }

    /**
     * Adds a thousand keys of their own to {@code op} and splits them into the registry, which is asked first whether
     * it is to be armed, as the driver asks with a page.
     */
    private static void splitBatch(
        DriverContext driverContext,
        PartitionedHashAggregations registry,
        HashAggregationOperator op,
        int batch
    ) {
        int rows = 1000;
        try (
            var keys = driverContext.blockFactory().newLongBlockBuilder(rows);
            var values = driverContext.blockFactory().newIntBlockBuilder(rows)
        ) {
            for (int i = 0; i < rows; i++) {
                keys.appendLong((long) batch * rows + i);
                values.appendInt(i);
            }
            op.addInput(new Page(keys.build(), values.build()));
        }
        registry.armIfDue(op.estimatedBytesForPartitioning(), op.blockHash.numKeys(), 0);
        registry.split(driverContext.breaker(), op);
    }

    private void assertWideKeysSpillWithinTheBreaker(
        long budget,
        HashAggregationOperator.ParallelConfig config,
        int rowsPerPage,
        int rows
    ) {
        assertWideKeysSpillWithinTheBreaker(budget, config, rowsPerPage, rows, codecExecutor());
    }

    private void assertWideKeysSpillWithinTheBreaker(
        long budget,
        HashAggregationOperator.ParallelConfig config,
        int rowsPerPage,
        int rows,
        Executor codec
    ) {
        assertWideKeysSpillWithinTheBreaker(budget, 0, config, 4, false, rowsPerPage, rows, new StoreAndCodec(newStore(), codec));
    }

    /**
     * An aggregation of {@code rows} unique rows of {@code keyColumns} wide keys spills and completes under a breaker
     * that refuses at twice the {@code budget}, in a scope whose own-state minimum is {@code minSpillBytes}. A
     * {@code fastSource} makes its keys without formatting them.
     */
    private void assertWideKeysSpillWithinTheBreaker(
        long budget,
        long minSpillBytes,
        HashAggregationOperator.ParallelConfig config,
        int keyColumns,
        boolean fastSource,
        int rowsPerPage,
        int rows,
        StoreAndCodec sc
    ) {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        BlockFactory node = blockFactory(ByteSizeValue.ofBytes(2 * budget));
        DriverContext driverContext = spillingDriverContext(node, ByteSizeValue.ofBytes(budget), minSpillBytes, sc.store(), sc.codec());
        HashAggregationOperator hash = sumByWideKeysOperator(driverContext, config, keyColumns);
        List<Page> results = new ArrayList<>();
        DriverStatus status;
        try (
            Driver d = TestDriverFactory.create(
                driverContext,
                new WideKeysSource(driverContext.blockFactory(), keyColumns, rows, rowsPerPage, fastSource),
                List.of(hash),
                new TestResultPageSinkOperator(results::add)
            )
        ) {
            new TestDriverRunner().run(d);
            status = d.status();
        }
        try {
            long positions = 0;
            for (Page page : results) {
                positions += page.getPositionCount();
                LongBlock sums = page.getBlock(keyColumns);
                for (int p = 0; p < page.getPositionCount(); p++) {
                    assertThat(sums.getLong(sums.getFirstValueIndex(p)), equalTo(1L));
                }
            }
            assertThat(positions, equalTo((long) rows));
            assertSpilled(partitioningStatus(status));
        } finally {
            Releasables.close(results);
        }
    }

    private static HashAggregationOperator sumByWideKeysOperator(
        DriverContext driverContext,
        HashAggregationOperator.ParallelConfig config,
        int keyColumns
    ) {
        return sumByWideKeysOperator(driverContext, config, keyColumns, AggregatorMode.SINGLE, false);
    }

    private static HashAggregationOperator sumByWideKeysOperator(
        DriverContext driverContext,
        HashAggregationOperator.ParallelConfig config,
        int keyColumns,
        AggregatorMode mode,
        boolean partitionedOutput
    ) {
        List<BlockHash.GroupSpec> groups = new ArrayList<>();
        for (int c = 0; c < keyColumns; c++) {
            groups.add(new BlockHash.GroupSpec(c, ElementType.BYTES_REF));
        }
        // the sum's partial state is two channels after the keys
        List<Integer> channels = mode.isInputPartial() ? List.of(keyColumns, keyColumns + 1) : List.of(keyColumns);
        return new HashAggregationOperator(
            mode,
            List.of(new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(mode, channels)),
            dc -> BlockHash.build(groups, dc.blockFactory(), 1024, false, true),
            HashAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
            HashAggregationOperator.DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD,
            1024,
            null,
            driverContext,
            config,
            partitionedOutput
        );
    }

    /**
     * Unique rows of {@code keyColumns} 120-byte keys and a constant one, made a page at a time by the driver's block
     * factory, so that the pages count against the query as the pages an exchange receives do. A key is its number,
     * formatted, or, from a source that is to outrun the workers as an exchange fed by many drivers does, written as
     * eight bytes at the head of the 120.
     */
    private static final class WideKeysSource extends SourceOperator {
        private final BlockFactory blockFactory;
        private final int keyColumns;
        private final int rows;
        private final int rowsPerPage;
        private final boolean fast;
        private final BytesRef fastKey = new BytesRef(new byte[120]);
        private int next;
        private boolean finished;

        WideKeysSource(BlockFactory blockFactory, int keyColumns, int rows, int rowsPerPage) {
            this(blockFactory, keyColumns, rows, rowsPerPage, false);
        }

        WideKeysSource(BlockFactory blockFactory, int keyColumns, int rows, int rowsPerPage, boolean fast) {
            this.blockFactory = blockFactory;
            this.keyColumns = keyColumns;
            this.rows = rows;
            this.rowsPerPage = rowsPerPage;
            this.fast = fast;
        }

        @Override
        public Page getOutput() {
            if (next >= rows) {
                finished = true;
                return null;
            }
            int count = Math.min(rowsPerPage, rows - next);
            Block[] blocks = new Block[keyColumns + 1];
            try {
                for (int c = 0; c < keyColumns; c++) {
                    try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(count)) {
                        for (int r = next; r < next + count; r++) {
                            long key = (long) r * keyColumns + c;
                            if (fast) {
                                ByteUtils.writeLongBE(key, fastKey.bytes, 0);
                                builder.appendBytesRef(fastKey);
                            } else {
                                builder.appendBytesRef(new BytesRef(Strings.format("%120d", key)));
                            }
                        }
                        blocks[c] = builder.build();
                    }
                }
                blocks[keyColumns] = blockFactory.newConstantIntBlockWith(1, count);
                Page page = new Page(blocks);
                blocks = null;
                next += count;
                return page;
            } finally {
                if (blocks != null) {
                    Releasables.close(blocks);
                }
            }
        }

        @Override
        public boolean isFinished() {
            return finished;
        }

        @Override
        public void finish() {
            finished = true;
        }

        @Override
        public boolean canProduceMoreDataWithoutExtraInput() {
            // pages are made on demand: nothing is buffered
            return false;
        }

        @Override
        public void close() {}
    }

    /**
     * Past the metadata bound the aggregation fails with a message that says so, rather than keeping a handle per
     * generation without limit.
     */
    public void testTooManyGenerationsFail() {
        StoreAndCodec sc = newStoreAndCodec();
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, sc.store(), sc.codec());
        var config = new HashAggregationOperator.ParallelConfig(randomWorkerExecutor(), between(1, 4), 1, 1);
        int rows = PartitionedHashAggregations.MAX_SPILLED_GENERATIONS + between(10, 100);
        Exception e = expectThrows(
            Exception.class,
            () -> runTest(rows, true, false, driverContext.blockFactory(), driverContext, null, config, rows * 2L, 1)
        );
        ElasticsearchStatusException cause = (ElasticsearchStatusException) ExceptionsHelper.unwrap(e, ElasticsearchStatusException.class);
        assertNotNull("not the generation bound: " + ExceptionsHelper.stackTrace(e), cause);
        assertThat(cause.getMessage(), containsString("generations"));
    }

    /**
     * A write that the store fails takes the aggregation down, with the store's failure as the cause.
     */
    public void testWriteFailureFailsTheAggregation() {
        StoreAndCodec sc = newStoreAndCodec();
        sc.store().setFailureInjection(operation -> operation.equals("finish") ? new IOException("the store said no") : null);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, sc.store(), sc.codec());
        Exception e = expectThrows(
            Exception.class,
            () -> runTest(between(1_000, 10_000), true, false, driverContext.blockFactory(), driverContext, null, spillingConfig())
        );
        assertThat(e.getMessage(), containsString("the store said no"));
    }

    /**
     * A generation's writer that fails after it was created fails the aggregation with what is under its failure when
     * that says by itself how the query failed, as the freeze route does: the store's limit, the breaker's refusal of
     * a chunk, a pool with no room for the codec. Only a slice run's finish reports, and what it hears of a record that
     * failed is the writer's note of it, a server error whatever caused it.
     */
    public void testAWritersFailureKeepsItsOwnStatus() {
        StoreAndCodec limited = newStoreAndCodec();
        limited.store().setLimitBytes(1);
        assertThat(writersFailure(limited, SpillLimitExceededException.class).status(), equalTo(RestStatus.INSUFFICIENT_STORAGE));
        StoreAndCodec refusing = newStoreAndCodec();
        refusing.store()
            .setFailureInjection(
                operation -> operation.equals("append")
                    ? new CircuitBreakingException("spill run index", CircuitBreaker.Durability.TRANSIENT)
                    : null
            );
        assertThat(writersFailure(refusing, CircuitBreakingException.class).getMessage(), equalTo("spill run index"));
        StoreAndCodec rejecting = new StoreAndCodec(
            newStore(),
            command -> { throw new EsRejectedExecutionException("the codec pool is full"); }
        );
        assertThat(writersFailure(rejecting, EsRejectedExecutionException.class).getMessage(), containsString("the codec pool is full"));
    }

    private <E extends Exception> E writersFailure(StoreAndCodec sc, Class<E> expected) {
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, sc.store(), sc.codec());
        return expectThrows(
            expected,
            () -> runTest(between(1_000, 10_000), true, false, driverContext.blockFactory(), driverContext, null, spillingConfig())
        );
    }

    /**
     * Closing the operator while a generation's write is held by the store: the write completes after the close and
     * everything it holds goes back, including the generation it published into a closed registry.
     */
    public void testCloseWithWriteInFlight() throws Exception {
        MemorySpillStore store = newStore(MemorySpillStore.Completion.DEFERRED);
        // a store that holds its completions needs a codec pool: a codec task waits on the append it is held on, and
        // the releasing thread must not be the one waiting
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, threadPool.generic());
        var config = new HashAggregationOperator.ParallelConfig(EsExecutors.DIRECT_EXECUTOR_SERVICE, 1, 1, between(1, 64));
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.INT));
        HashAggregationOperator hash = new HashAggregationOperator(
            AggregatorMode.SINGLE,
            aggregatorFactories(AggregatorMode.SINGLE, 1),
            dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true),
            1024,
            0.5,
            1024,
            null,
            driverContext,
            config,
            false
        );
        ParallelHashAggregationOperator op = new ParallelHashAggregationOperator(config, hash);
        hash.close();
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 1024; i++) {
            rows.add(new Row(new Key((long) i, i), new int[] { i }));
        }
        try {
            for (Page page : inputPages(driverContext.blockFactory(), rows, 1)) {
                op.addInput(page);
            }
            op.finish();
            assertThat("a write is held by the store", store.heldOperations(), greaterThan(0));
        } finally {
            op.close();
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (asyncActionsDone.isDone() == false) {
            store.releaseAll();
            assertTrue("the write did not complete", System.nanoTime() < deadline);
            Thread.onSpinWait();
        }
        asyncActionsDone.get();
    }

    /**
     * Closing the operator while the store has not yet created the writers of its generations: the close finds no
     * writer to abort, so a writer whose creation lands after it is aborted where it lands. Nothing of its generation
     * is written, where a run was written, opened and deleted for an operator that had gone.
     */
    public void testAWriterCreatedAfterTheCloseIsAborted() throws Exception {
        MemorySpillStore store = newStore(MemorySpillStore.Completion.DEFERRED);
        // what the store delivers, in the order it delivers it: held until this thread releases it
        List<String> delivered = Collections.synchronizedList(new ArrayList<>());
        store.setFailureInjection(operation -> {
            delivered.add(operation);
            return null;
        });
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, threadPool.generic());
        var config = new HashAggregationOperator.ParallelConfig(EsExecutors.DIRECT_EXECUTOR_SERVICE, 1, 1, between(1, 64));
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.INT));
        HashAggregationOperator hash = new HashAggregationOperator(
            AggregatorMode.SINGLE,
            aggregatorFactories(AggregatorMode.SINGLE, 1),
            dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true),
            1024,
            0.5,
            1024,
            null,
            driverContext,
            config,
            false
        );
        ParallelHashAggregationOperator op = new ParallelHashAggregationOperator(config, hash);
        hash.close();
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 1024; i++) {
            rows.add(new Row(new Key((long) i, i), new int[] { i }));
        }
        try {
            for (Page page : inputPages(driverContext.blockFactory(), rows, 1)) {
                op.addInput(page);
            }
            op.finish();
            assertThat("the creation of a writer is held by the store", store.heldOperations(), greaterThan(0));
        } finally {
            op.close();
        }
        assertThat("no writer exists for the close to abort", delivered, empty());
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (asyncActionsDone.isDone() == false) {
            store.releaseAll();
            assertTrue("the write did not complete", System.nanoTime() < deadline);
            Thread.onSpinWait();
        }
        asyncActionsDone.get();
        long created = delivered.stream().filter("createWriter"::equals).count();
        assertThat("writers were created after the close", created, greaterThan(0L));
        // a writer's abort reaches the store when it fails and again when it lets go
        assertThat("each of them is aborted", delivered.stream().filter("abort"::equals).count(), greaterThanOrEqualTo(created));
        assertThat("and writes nothing", delivered, not(hasItem("append")));
        assertThat(delivered, not(hasItem("finish")));
    }

    /**
     * The registry decodes slices with an operator of its own, a hash and its aggregators. A promotion builds none:
     * the registry does when the driver's question with a page arms it, and a query far from its budget never has one.
     */
    public void testDecoderBuiltWhenArmed() {
        int workers = between(1, 4);
        assertThat("far from the budget", hashesBuilt(ByteSizeValue.ofGb(1), workers), equalTo(1 + workers));
        assertThat("past the budget", hashesBuilt(ByteSizeValue.ofBytes(1), workers), equalTo(2 + workers));
    }

    /**
     * The hashes an aggregation of {@code workers} builds over a thousand groups: the origin's, one for each worker and
     * the decoder's, if the registry built one.
     */
    private int hashesBuilt(ByteSizeValue budget, int workers) {
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(budget, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        var config = new HashAggregationOperator.ParallelConfig(EsExecutors.DIRECT_EXECUTOR_SERVICE, workers, 1, between(1, 64));
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.INT));
        AtomicInteger built = new AtomicInteger();
        HashAggregationOperator hash = new HashAggregationOperator(
            AggregatorMode.SINGLE,
            aggregatorFactories(AggregatorMode.SINGLE, 1),
            dc -> {
                built.incrementAndGet();
                return BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true);
            },
            1024,
            0.5,
            1024,
            null,
            driverContext,
            config,
            false
        );
        ParallelHashAggregationOperator op = new ParallelHashAggregationOperator(config, hash);
        hash.close();
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 1024; i++) {
            rows.add(new Row(new Key((long) i, i), new int[] { i }));
        }
        try {
            assertThat("a promotion builds a hash for each worker and no decoder", built.get(), equalTo(1 + workers));
            for (Page page : inputPages(driverContext.blockFactory(), rows, 1)) {
                op.addInput(page);
            }
            op.finish();
        } finally {
            op.close();
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        safeGet(asyncActionsDone);
        return built.get();
    }

    /**
     * A split that spills hands its generation to the write before it clears the worker's batch: the replacement
     * aggregators the clear builds may trip the breaker, and a generation nobody owns by then would keep its charge on
     * the request breaker for good.
     */
    public void testASplitWhoseClearTripsTheBreakerLeaksNothing() throws Exception {
        MemorySpillStore store = newStore(MemorySpillStore.Completion.INLINE);
        DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        GroupingAggregator.Factory sum = new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(
            AggregatorMode.SINGLE,
            List.of(1)
        );
        AtomicBoolean failReplacement = new AtomicBoolean();
        // what a state's initial allocation does under pressure, at the one point of the split where it can: the clear
        GroupingAggregator.Factory factory = new GroupingAggregator.Factory() {
            @Override
            public GroupingAggregator apply(DriverContext context) {
                // the operator's context alone: the registry builds its decoder in a context of its own
                if (failReplacement.get() && context == driverContext) {
                    throw new CircuitBreakingException("replacement aggregator", CircuitBreaker.Durability.TRANSIENT);
                }
                return sum.apply(context);
            }

            @Override
            public String describe() {
                return sum.describe();
            }
        };
        var config = new HashAggregationOperator.ParallelConfig(EsExecutors.DIRECT_EXECUTOR_SERVICE, 1, 1, 1024);
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG));
        HashAggregationOperator op = new HashAggregationOperator(
            AggregatorMode.SINGLE,
            List.of(factory),
            dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true),
            1024,
            0.5,
            1024,
            null,
            driverContext,
            config,
            false
        );
        PartitionedHashAggregations registry = spillingRegistry(driverContext, op, 1);
        try {
            int rows = between(100, 1000);
            try (
                var keys = driverContext.blockFactory().newLongBlockBuilder(rows);
                var values = driverContext.blockFactory().newIntBlockBuilder(rows)
            ) {
                for (int i = 0; i < rows; i++) {
                    keys.appendLong(i);
                    values.appendInt(i);
                }
                op.addInput(new Page(keys.build(), values.build()));
            }
            failReplacement.set(true);
            assertNotNull(
                "a budget of one byte arms at once",
                registry.armIfDue(op.estimatedBytesForPartitioning(), op.blockHash.numKeys(), 0)
            );
            expectThrows(CircuitBreakingException.class, () -> registry.split(driverContext.breaker(), op));
            assertThat("the generation was written before the clear failed", registry.spillStatus().spillRuns(), equalTo(1));
        } finally {
            registry.close();
            op.close();
            driverContext.finish();
        }
        closeSpillingScopes();
        assertThat("the query holds nothing once closed", driverContext.queryScope().usedBytes(), equalTo(0L));
    }

    /**
     * One worker and one page of output, the shape a small budget leaves: the worker emits a partition, finds the output
     * full and parks on it until the driver drains it. Subscribed while the worker held its lock, a drain landing in
     * between ran the subscription there and then: the task it scheduled found the worker locked and gave up, the driver
     * found it locked too and waited on the empty output, and nothing woke either of them. The executors widen those
     * windows. The worker that wakes the driver lingers a few random microseconds, so that the driver's drain falls where
     * the worker parks. A task that a worker schedules from its own thread runs to its end at once, and the worker then
     * waits a millisecond, so that the driver tries it meanwhile.
     */
    public void testParkingOnAFullOutputLosesNoWake() throws Exception {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        TestThreadPool pools = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(Settings.EMPTY, "driver", 1, 1024, "driver", EsExecutors.TaskTrackingConfig.DEFAULT),
            new FixedExecutorBuilder(Settings.EMPTY, "worker", 2, 1024, "worker", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            ThreadLocal<Boolean> onWorker = new ThreadLocal<>();
            // drawn here: the pools' threads have no test randomness
            long[] lingers = new long[1024];
            for (int i = 0; i < lingers.length; i++) {
                lingers[i] = between(0, 20_000);
            }
            AtomicInteger nextLinger = new AtomicInteger();
            Executor driverPool = pools.executor("driver");
            Executor workerPool = pools.executor("worker");
            Executor drivers = command -> {
                driverPool.execute(command);
                if (onWorker.get() != null) {
                    long until = System.nanoTime() + lingers[nextLinger.getAndIncrement() & (lingers.length - 1)];
                    while (System.nanoTime() < until) {
                        Thread.onSpinWait();
                    }
                }
            };
            Executor workers = new Executor() {
                @Override
                public void execute(Runnable command) {
                    Runnable task = () -> {
                        onWorker.set(true);
                        try {
                            command.run();
                        } finally {
                            onWorker.remove();
                        }
                    };
                    if (onWorker.get() == null) {
                        workerPool.execute(task);
                        return;
                    }
                    Thread thread = new Thread(task, "nested-worker");
                    thread.start();
                    try {
                        thread.join();
                        Thread.sleep(1);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
            };
            var config = new HashAggregationOperator.ParallelConfig(workers, 1, 1, 1024);
            // a hundred runs of 256 parks each: the old order lost a wake in about one run in twenty
            for (int run = 0; run < 100; run++) {
                assertParkingOnAFullOutputLosesNoWake(pools.getThreadContext(), drivers, config);
            }
        } finally {
            ThreadPool.terminate(pools, 30, TimeUnit.SECONDS);
        }
    }

    private void assertParkingOnAFullOutputLosesNoWake(
        ThreadContext threadContext,
        Executor drivers,
        HashAggregationOperator.ParallelConfig config
    ) {
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();
        // enough keys that every partition emits a page, each filling the output
        int rows = 8192;
        int rowsPerPage = 512;
        List<Page> input = new ArrayList<>();
        for (int first = 0; first < rows; first += rowsPerPage) {
            try (LongBlock.Builder keys = blockFactory.newLongBlockBuilder(rowsPerPage)) {
                for (int r = first; r < first + rowsPerPage; r++) {
                    keys.appendLong(r);
                }
                input.add(new Page(keys.build(), blockFactory.newConstantIntBlockWith(1, rowsPerPage)));
            }
        }
        HashAggregationOperator hash = new HashAggregationOperator(
            AggregatorMode.SINGLE,
            List.of(new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.SINGLE, List.of(1))),
            dc -> BlockHash.build(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)), dc.blockFactory(), 1024, false, true),
            HashAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
            HashAggregationOperator.DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD,
            1024,
            null,
            driverContext,
            config,
            false
        );
        List<Page> results = new ArrayList<>();
        try (
            Driver driver = TestDriverFactory.create(
                driverContext,
                new CannedSourceOperator(input.iterator()),
                List.of(hash),
                new TestResultPageSinkOperator(results::add)
            )
        ) {
            PlainActionFuture<Void> done = new PlainActionFuture<>();
            Driver.start(threadContext, drivers, driver, between(1, 10_000), done);
            try {
                done.actionGet(TimeValue.timeValueSeconds(10));
            } catch (ElasticsearchTimeoutException e) {
                throw new AssertionError("a wake was lost: " + Strings.toString(driver.status()), e);
            }
        }
        try {
            long positions = 0;
            for (Page page : results) {
                positions += page.getPositionCount();
            }
            assertThat(positions, equalTo((long) rows));
        } finally {
            Releasables.close(results);
        }
    }

    private HashAggregationOperator.ParallelConfig spillingConfig() {
        return new HashAggregationOperator.ParallelConfig(randomWorkerExecutor(), between(1, 8), between(1, 64), between(64, 512));
    }

    private MemorySpillStore newStore() {
        return newStore(MemorySpillStore.Completion.INLINE);
    }

    /**
     * A store completing inline or on the pool, with a codec executor that is safe for it.
     */
    private record StoreAndCodec(MemorySpillStore store, Executor codec) {}

    private StoreAndCodec newStoreAndCodec() {
        if (randomBoolean()) {
            return new StoreAndCodec(newStore(MemorySpillStore.Completion.INLINE), codecExecutor());
        }
        return new StoreAndCodec(newStore(MemorySpillStore.Completion.EXECUTOR), threadPool.generic());
    }

    private MemorySpillStore newStore(MemorySpillStore.Completion completion) {
        MemorySpillStore store = new MemorySpillStore(
            completion,
            threadPool.generic(),
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        stores.add(store);
        return store;
    }

    /**
     * The codec runs on the calling thread only when the store completes inline: otherwise a codec task waiting on an
     * append could occupy the thread that completes it.
     */
    private Executor codecExecutor() {
        return randomBoolean() ? EsExecutors.DIRECT_EXECUTOR_SERVICE : threadPool.generic();
    }

    private static ParallelHashAggregationOperator.PartitioningStatus partitioningStatus(DriverStatus status) {
        OperatorStatus operatorStatus = status.completedOperators().get(1);
        assertThat(operatorStatus.operator(), equalTo("ParallelHashAggregationOperator"));
        HashAggregationOperator.Status hashStatus = (HashAggregationOperator.Status) operatorStatus.status();
        return (ParallelHashAggregationOperator.PartitioningStatus) hashStatus.extraFields.get(0);
    }

    private static void assertSpilled(ParallelHashAggregationOperator.PartitioningStatus partitioning) {
        assertThat(partitioning.spill().spillRuns(), greaterThan(0));
        assertThat(partitioning.spill().spilledBytes(), greaterThan(0L));
        assertThat(partitioning.spill().readBackBytes(), greaterThan(0L));
        assertThat(partitioning.spill().readBackBytes(), greaterThanOrEqualTo(partitioning.spill().spilledBytes() / 2));
    }

    public void testWorkerCpuIsInDriverCpu() {
        HashAggregationOperator.ParallelConfig config = new HashAggregationOperator.ParallelConfig(
            threadPool.generic(),
            randomIntBetween(2, 32),
            1,
            randomIntBetween(256, 4 * 1024)
        );
        // Only the workers' threads advance this clock, by a fixed step per reading, so any CPU time in the driver's status
        // is CPU time the workers measured, however coarse the real thread CPU clock is.
        AtomicLong workerClock = new AtomicLong();
        CpuTracker cpuTracker = new CpuTracker(
            () -> Thread.currentThread().getName().contains("[generic]") ? workerClock.addAndGet(1000) : 0
        );
        BlockFactory blockFactory = blockFactory();
        DriverContext driverContext = new DriverContext(
            blockFactory.bigArrays(),
            blockFactory,
            null,
            null,
            DriverContext.WarningsMode.COLLECT,
            cpuTracker
        );
        driverContexts.add(driverContext);
        var status = runTest(between(10 * 1024, 50 * 1000), true, randomBoolean(), blockFactory, driverContext, config);
        assertThat(status.cpuNanos(), greaterThan(0L));
    }

    /**
     * A worker that holds its lock when the driver closes the operator closes itself once its task ends, on its own
     * thread. The driver context parks the worker inside its first measurement until the operator is closed, and the
     * worker's release is the only CPU time that passes on the fake clock.
     */
    public void testWorkerClosedAfterOperatorIsInDriverCpu() {
        FakeCpuClock clock = new FakeCpuClock();
        CountDownLatch workerMetering = new CountDownLatch(1);
        CountDownLatch operatorClosed = new CountDownLatch(1);
        BlockFactory blockFactory = blockFactory();
        DriverContext driverContext = new DriverContext(
            blockFactory.bigArrays(),
            blockFactory,
            null,
            null,
            DriverContext.WarningsMode.COLLECT,
            new CpuTracker(clock)
        ) {
            @Override
            public <T, E extends Exception> T meteredCpu(CheckedSupplier<T, E> work) throws E {
                return super.meteredCpu(() -> {
                    if (Thread.currentThread().getName().contains("[generic]") && workerMetering.getCount() > 0) {
                        workerMetering.countDown();
                        safeAwait(operatorClosed);
                    }
                    return work.get();
                });
            }

            @Override
            public void releaseChildBlockFactory(BlockFactory childFactory) {
                clock.burn(1000);
                super.releaseChildBlockFactory(childFactory);
            }
        };
        driverContexts.add(driverContext);
        HashAggregationOperator.ParallelConfig config = new HashAggregationOperator.ParallelConfig(threadPool.generic(), 1, 1, 1024);
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG));
        HashAggregationOperator hash = new HashAggregationOperator(
            AggregatorMode.SINGLE,
            aggregatorFactories(AggregatorMode.SINGLE, 0),
            dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true),
            1024,
            0.5,
            1024,
            null,
            driverContext,
            config,
            false
        );
        ParallelHashAggregationOperator op = new ParallelHashAggregationOperator(config, hash);
        hash.close();
        op.finish();
        try {
            safeAwait(workerMetering);
            op.close();
        } finally {
            operatorClosed.countDown();
        }
        driverContext.finish();
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(asyncActionsDone);
        safeGet(asyncActionsDone);
        assertThat(driverContext.cpuNanos(), equalTo(1000L));
    }

    record Key(Long longValue, Integer intValue) {}

    record Row(Key key, int[] sums) {}

    DriverStatus runTest(
        int numValues,
        boolean singlePass,
        boolean allowPartitionedOutput,
        BlockFactory sourceBlockFactory,
        DriverContext driverContext,
        HashAggregationOperator.ParallelConfig parallelConfig
    ) {
        return runTest(numValues, singlePass, allowPartitionedOutput, sourceBlockFactory, driverContext, null, parallelConfig);
    }

    DriverStatus runTest(
        int numValues,
        boolean singlePass,
        boolean allowPartitionedOutput,
        BlockFactory sourceBlockFactory,
        DriverContext driverContext,
        @Nullable DriverContext finalDriverContext,
        HashAggregationOperator.ParallelConfig parallelConfig
    ) {
        return runTest(
            numValues,
            singlePass,
            allowPartitionedOutput,
            sourceBlockFactory,
            driverContext,
            finalDriverContext,
            parallelConfig,
            numValues * 2L
        );
    }

    DriverStatus runTest(
        int numValues,
        boolean singlePass,
        boolean allowPartitionedOutput,
        BlockFactory sourceBlockFactory,
        DriverContext driverContext,
        @Nullable DriverContext finalDriverContext,
        HashAggregationOperator.ParallelConfig parallelConfig,
        long keyRange
    ) {
        return runTest(
            numValues,
            singlePass,
            allowPartitionedOutput,
            sourceBlockFactory,
            driverContext,
            finalDriverContext,
            parallelConfig,
            keyRange,
            // each page's size drawn up to 1024, as main draws it: a single draw for the whole input made inputs of pages
            // of a few rows reachable, which the parallel aggregation cannot hold in a test's heap
            1024
        );
    }

    /**
     * @param finalDriverContext the context of the second stage's driver, or null for one over the first's block factory
     * @param keyRange keys are drawn from {@code [0, keyRange]}: small for skew, many generations over few partitions
     * @param maxPageSize the largest input page: each page's size is drawn up to it
     */
    DriverStatus runTest(
        int numValues,
        boolean singlePass,
        boolean allowPartitionedOutput,
        BlockFactory sourceBlockFactory,
        DriverContext driverContext,
        @Nullable DriverContext finalDriverContext,
        HashAggregationOperator.ParallelConfig parallelConfig,
        long keyRange,
        int maxPageSize
    ) {
        return runTest(
            numValues,
            singlePass,
            allowPartitionedOutput,
            sourceBlockFactory,
            driverContext,
            finalDriverContext,
            parallelConfig,
            keyRange,
            maxPageSize,
            between(0, 4)
        );
    }

    /**
     * @param aggregations how many sums ride on the keys: none makes generations of keys alone
     */
    DriverStatus runTest(
        int numValues,
        boolean singlePass,
        boolean allowPartitionedOutput,
        BlockFactory sourceBlockFactory,
        DriverContext driverContext,
        @Nullable DriverContext finalDriverContext,
        HashAggregationOperator.ParallelConfig parallelConfig,
        long keyRange,
        int maxPageSize,
        int aggregations
    ) {
        boolean nullKeys = randomBoolean();
        List<Row> inputRows = new ArrayList<>(numValues);
        for (int i = 0; i < numValues; i++) {
            int[] sums = new int[aggregations];
            for (int v = 0; v < aggregations; v++) {
                sums[v] = randomIntBetween(0, Integer.MAX_VALUE);
            }
            Key key = new Key(
                nullKeys && randomInt(100) < 20 ? null : randomLongBetween(0, keyRange),
                nullKeys && randomInt(100) < 20 ? null : randomIntBetween(0, (int) Math.min(Integer.MAX_VALUE, keyRange))
            );
            inputRows.add(new Row(key, sums));
        }
        Map<Key, long[]> expected = expected(inputRows, aggregations);
        List<Page> inputPages = inputPages(sourceBlockFactory, inputRows, aggregations, maxPageSize);
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.INT));
        List<Page> outputPages = new ArrayList<>();
        final DriverStatus status;
        final Function<DriverContext, BlockHash> blockHashSupplier;
        if (randomBoolean()) {
            blockHashSupplier = dc -> BlockHash.build(groupSpecs, dc.blockFactory(), between(128, 1024), false, true);
        } else {
            blockHashSupplier = dc -> BlockHash.buildPackedValuesBlockHash(groupSpecs, dc.blockFactory(), between(128, 1024));
        }
        try (SourceOperator sourceOperator = new CannedSourceOperator(inputPages.iterator())) {
            if (singlePass) {
                status = runSinglePassAggregation(
                    driverContext,
                    sourceOperator,
                    blockHashSupplier,
                    aggregations,
                    parallelConfig,
                    outputPages
                );
            } else {
                status = runTwoPassesAggregation(
                    driverContext,
                    finalDriverContext,
                    sourceOperator,
                    blockHashSupplier,
                    aggregations,
                    parallelConfig,
                    allowPartitionedOutput,
                    outputPages
                );
            }
            Map<Key, long[]> actual = new HashMap<>();
            for (Page page : outputPages) {
                assertThat(page.getBlockCount(), equalTo(2 + aggregations));
                LongBlock longBlock = page.getBlock(0);
                IntBlock intBlock = page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    long[] counts = new long[aggregations];
                    for (int a = 0; a < aggregations; a++) {
                        counts[a] = ((LongBlock) page.getBlock(2 + a)).getLong(i);
                    }
                    Key key = new Key(longBlock.isNull(i) ? null : longBlock.getLong(i), intBlock.isNull(i) ? null : intBlock.getInt(i));
                    assertNull(actual.put(key, counts));
                }
            }
            assertThat(actual.keySet(), equalTo(expected.keySet()));
            for (Key k : actual.keySet()) {
                assertArrayEquals(k.toString(), actual.get(k), expected.get(k));
            }
        } finally {
            Releasables.close(outputPages);
        }
        return status;
    }

    private DriverStatus runSinglePassAggregation(
        DriverContext driverContext,
        SourceOperator sourceOperator,
        Function<DriverContext, BlockHash> blockHashSupplier,
        int numAggregations,
        HashAggregationOperator.ParallelConfig parallelConfig,
        List<Page> outputPages
    ) {
        HashAggregationOperator hashOperator = new HashAggregationOperator(
            AggregatorMode.SINGLE,
            aggregatorFactories(AggregatorMode.SINGLE, numAggregations),
            blockHashSupplier,
            randomIntBetween(1, 1024),
            randomDouble(),
            randomIntBetween(128, 4096),
            null,
            driverContext,
            parallelConfig,
            randomBoolean()
        );
        try (
            Driver d = TestDriverFactory.create(
                driverContext,
                sourceOperator,
                List.of(hashOperator),
                new TestResultPageSinkOperator(outputPages::add),
                TimeValue.timeValueNanos(randomIntBetween(1, 1000_000_000)),
                () -> {}
            )
        ) {
            new TestDriverRunner().run(d);
            return d.status();
        }
    }

    private DriverStatus runTwoPassesAggregation(
        DriverContext driverContext,
        @Nullable DriverContext finalDriverContext,
        SourceOperator rawInputSource,
        Function<DriverContext, BlockHash> blockHashSupplier,
        int numAggregations,
        HashAggregationOperator.ParallelConfig parallelConfig,
        boolean allowPartitionedOutput,
        List<Page> outputPages
    ) {
        final List<Page> partialPages = new ArrayList<>();
        try {
            HashAggregationOperator initialHash = new HashAggregationOperator(
                AggregatorMode.INITIAL,
                aggregatorFactories(AggregatorMode.INITIAL, numAggregations),
                blockHashSupplier,
                randomIntBetween(1, 1024),
                randomDouble(),
                randomIntBetween(128, 4096),
                null,
                driverContext,
                parallelConfig,
                allowPartitionedOutput
            );
            try (Driver d = TestDriverFactory.create(driverContext, rawInputSource, List.of(initialHash), new PageConsumerOperator(p -> {
                p.allowPassingToDifferentDriver();
                partialPages.add(p);
            }), TimeValue.timeValueNanos(randomIntBetween(1, 1000_000_000)), () -> {})) {
                new TestDriverRunner().run(d);
            }
            try (SourceOperator partialInputSource = new CannedSourceOperator(partialPages.iterator())) {
                DriverContext finalDriveContext = finalDriverContext != null
                    ? finalDriverContext
                    : driverContext(driverContext.blockFactory().parent());
                HashAggregationOperator finalHash = new HashAggregationOperator(
                    AggregatorMode.FINAL,
                    aggregatorFactories(AggregatorMode.FINAL, numAggregations),
                    blockHashSupplier,
                    randomIntBetween(1, 1024),
                    randomDouble(),
                    randomIntBetween(128, 4096),
                    null,
                    finalDriveContext,
                    parallelConfig,
                    true
                );
                try (
                    Driver d = TestDriverFactory.create(
                        finalDriveContext,
                        partialInputSource,
                        List.of(finalHash),
                        new TestResultPageSinkOperator(outputPages::add),
                        TimeValue.timeValueNanos(randomIntBetween(1, 1000_000_000)),
                        () -> {}
                    )
                ) {
                    new TestDriverRunner().run(d);
                    return d.status();
                }
            }
        } finally {
            Releasables.close(partialPages);
        }
    }

    private List<GroupingAggregator.Factory> aggregatorFactories(AggregatorMode mode, int aggregations) {
        List<GroupingAggregator.Factory> factories = new ArrayList<>();
        for (int c = 0; c < aggregations; c++) {
            if (mode.isInputPartial()) {
                int valueChanel = 2 + c * 2;
                factories.add(
                    new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(mode, List.of(valueChanel, valueChanel + 1))
                );
            } else {
                factories.add(new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(mode, List.of(2 + c)));
            }
        }
        return factories;
    }

    static Map<Key, long[]> expected(List<Row> rows, int countAggregations) {
        Map<Key, long[]> expected = new HashMap<>();
        for (Row row : rows) {
            expected.compute(row.key, (k, v) -> {
                long[] sum = new long[countAggregations];
                for (int i = 0; i < countAggregations; i++) {
                    sum[i] = (v != null ? v[i] : 0) + row.sums[i];
                }
                return sum;
            });
        }
        return expected;
    }

    static List<Page> inputPages(BlockFactory blockFactory, List<Row> rows, int aggregations) {
        return inputPages(blockFactory, rows, aggregations, 1024);
    }

    static List<Page> inputPages(BlockFactory blockFactory, List<Row> rows, int aggregations, int maxPageSize) {
        List<Page> pages = new ArrayList<>();
        boolean success = false;
        try {
            for (int start = 0; start < rows.size();) {
                int end = Math.min(rows.size(), start + between(1, maxPageSize));
                pages.add(inputPage(blockFactory, rows.subList(start, end), aggregations));
                start = end;
            }
            success = true;
            return pages;
        } finally {
            if (success == false) {
                Releasables.close(pages);
            }
        }
    }

    static Page inputPage(BlockFactory blockFactory, List<Row> rows, int sumAggregations) {
        Block[] blocks = new Block[2 + sumAggregations];
        List<IntBlock.Builder> sumBuilders = new ArrayList<>(sumAggregations);
        boolean success = false;
        try (
            LongBlock.Builder longKeys = blockFactory.newLongBlockBuilder(rows.size());
            IntBlock.Builder intKeys = blockFactory.newIntBlockBuilder(rows.size())
        ) {
            for (int a = 0; a < sumAggregations; a++) {
                sumBuilders.add(blockFactory.newIntBlockBuilder(rows.size()));
            }
            for (Row row : rows) {
                if (row.key.longValue == null) {
                    longKeys.appendNull();
                } else {
                    longKeys.appendLong(row.key.longValue);
                }
                if (row.key.intValue == null) {
                    intKeys.appendNull();
                } else {
                    intKeys.appendInt(row.key.intValue);
                }
                for (int a = 0; a < sumAggregations; a++) {
                    sumBuilders.get(a).appendInt(row.sums[a]);
                }
            }
            blocks[0] = longKeys.build();
            blocks[1] = intKeys.build();
            for (int a = 0; a < sumAggregations; a++) {
                blocks[2 + a] = sumBuilders.get(a).build();
            }
            success = true;
            return new Page(blocks);
        } finally {
            Releasables.close(sumBuilders);
            if (success == false) {
                Releasables.close(blocks);
            }
        }
    }

    public void testBytesRefPromotionClosesOriginBeforeWorkersConsume() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        for (boolean cancelAfterPromote : new boolean[] { false, true }) {
            DriverContext ctx = driverContext();
            BlockFactory bf = ctx.blockFactory();
            int numKeys = 32;
            int valuesPerKey = 256;
            Map<Integer, Set<String>> expected = new HashMap<>();
            List<GroupingAggregator.Factory> aggs = List.of(new GroupingAggregator.Factory() {
                @Override
                public GroupingAggregator apply(DriverContext dc) {
                    return new GroupingAggregator(
                        new ValuesBytesRefAggregatorFunctionSupplier().groupingAggregator(dc, List.of(1)),
                        AggregatorMode.FINAL
                    );
                }

                @Override
                public String describe() {
                    return "values_bytes_final";
                }
            });
            var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.INT));
            Function<DriverContext, BlockHash> hashSupplier = dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true);
            var parallelConfig = new HashAggregationOperator.ParallelConfig(randomWorkerExecutor(), 4, 8, 1, Long.MAX_VALUE);
            HashAggregationOperator op = new HashAggregationOperator(
                AggregatorMode.FINAL,
                aggs,
                hashSupplier,
                HashAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
                HashAggregationOperator.DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD,
                1024,
                null,
                ctx,
                parallelConfig,
                false
            );
            Operator promoted = op;
            try {
                try (
                    IntBlock.Builder keys = bf.newIntBlockBuilder(numKeys);
                    BytesRefBlock.Builder vals = bf.newBytesRefBlockBuilder(numKeys * valuesPerKey)
                ) {
                    for (int k = 0; k < numKeys; k++) {
                        keys.appendInt(k);
                        vals.beginPositionEntry();
                        Set<String> set = expected.computeIfAbsent(k, ignored -> new HashSet<>());
                        for (int i = 0; i < valuesPerKey; i++) {
                            String v = "g" + k + "-v" + i + "-payload";
                            vals.appendBytesRef(new BytesRef(v));
                            set.add(v);
                        }
                        vals.endPositionEntry();
                    }
                    op.addInput(new Page(keys.build(), vals.build()));
                }
                // tryPromote closes the originating HashAggregationOperator (and its BytesRefHash)
                // before any worker consumes the partitioned BytesRef states.
                promoted = op.tryPromote(ctx);
                assertTrue(
                    "expected promotion to ParallelHashAggregationOperator, got " + promoted,
                    promoted instanceof ParallelHashAggregationOperator
                );
                if (cancelAfterPromote) {
                    // Closes immediately after promotion, before promoted.finish() schedules any workers:
                    // exercises origin-close ownership transfer and unscheduled-worker release, not concurrent cancellation.
                    Releasables.close(promoted);
                    promoted = null;
                } else {
                    promoted.finish();
                    Map<Integer, Set<String>> actual = new HashMap<>();
                    while (promoted.isFinished() == false) {
                        Page out = promoted.getOutput();
                        if (out == null) {
                            if (promoted.isFinished()) {
                                break;
                            }
                            try {
                                Thread.sleep(1L);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RuntimeException(e);
                            }
                            continue;
                        }
                        try (out) {
                            IntBlock keyBlock = out.getBlock(0);
                            Block valBlock = out.getBlock(1);
                            for (int r = 0; r < out.getPositionCount(); r++) {
                                int k = keyBlock.getInt(r);
                                Object v = BlockUtils.toJavaObject(valBlock, r);
                                Set<String> set = new HashSet<>();
                                if (v instanceof List<?> list) {
                                    for (Object item : list) {
                                        set.add(item instanceof BytesRef br ? br.utf8ToString() : item.toString());
                                    }
                                } else if (v instanceof BytesRef br) {
                                    set.add(br.utf8ToString());
                                } else if (v != null) {
                                    set.add(v.toString());
                                }
                                actual.put(k, set);
                            }
                        }
                    }
                    assertEquals(expected, actual);
                }
            } finally {
                if (promoted != null) {
                    Releasables.close(promoted);
                }
            }
            ctx.finish();
            PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
            ctx.waitForAsyncActions(asyncActionsDone);
            safeGet(asyncActionsDone);
            assertEquals("breaker bytes must return to 0 (cancel=" + cancelAfterPromote + ")", 0L, ctx.breaker().getUsed());
        }
    }

    /**
     * Regression for last-ref teardown order: when a sole deferred worker closes after parent
     * {@link ParallelHashAggregationOperator#close()} has already dropped the parent partition ref,
     * the worker must release its partition ref before removing its final async action.
     */
    public void testDeferredWorkerReleasesPartitionsBeforeAsyncActionRemoval() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        BlockFactory bf = blockFactory();
        CountDownLatch workerParked = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        AtomicBoolean parkedOnce = new AtomicBoolean();
        List<Long> bytesAtAsyncRemoval = Collections.synchronizedList(new ArrayList<>());
        DriverContext ctx = new DriverContext(bf.bigArrays(), bf, null) {
            @Override
            public <T, E extends Exception> T meteredCpu(CheckedSupplier<T, E> work) throws E {
                return super.meteredCpu(() -> {
                    // Park only the first call (holding worker.lock before combine); onAfter() also calls meteredCpu.
                    if (parkedOnce.compareAndSet(false, true)) {
                        workerParked.countDown();
                        safeAwait(releaseWorker);
                    }
                    return work.get();
                });
            }

            @Override
            public void removeAsyncAction() {
                try {
                    bytesAtAsyncRemoval.add(bf.breaker().getUsed());
                } finally {
                    super.removeAsyncAction();
                }
            }
        };
        driverContexts.add(ctx);
        assertSame(bf.breaker(), ctx.breaker());
        var parallelConfig = new HashAggregationOperator.ParallelConfig(threadPool.generic(), 1, 8, 1, Long.MAX_VALUE);
        HashAggregationOperator op = newBytesRefHashAggregationOperator(ctx, parallelConfig);
        Operator promoted = op;
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        try {
            populateBytesRefInput(bf, op, 32, 256, null);
            promoted = op.tryPromote(ctx);
            assertTrue(
                "expected promotion to ParallelHashAggregationOperator, got " + promoted,
                promoted instanceof ParallelHashAggregationOperator
            );
            assertThat("expected retained partition state after promotion", bf.breaker().getUsed(), greaterThan(0L));
            promoted.finish();
            safeAwait(workerParked);
            Releasables.close(promoted);
            promoted = null;
            assertThat("deferred worker must still hold retained partition bytes", bf.breaker().getUsed(), greaterThan(0L));
            ctx.finish();
            ctx.waitForAsyncActions(asyncActionsDone);
            assertFalse("async actions must remain pending while deferred worker holds its lock", asyncActionsDone.isDone());
        } finally {
            releaseWorker.countDown();
            if (promoted != null) {
                Releasables.close(promoted);
            }
            ctx.finish();
        }
        safeGet(asyncActionsDone);
        assertEquals("removeAsyncAction must fire exactly once", 1, bytesAtAsyncRemoval.size());
        assertEquals(
            "all breaker bytes must be released before final async completion signal",
            0L,
            bytesAtAsyncRemoval.getFirst().longValue()
        );
        assertEquals(0L, bf.breaker().getUsed());
    }

    /**
     * Hardening regression: when closing the first of two unscheduled workers throws a RuntimeException
     * after releasing its child block factory, the sibling worker and parent-owned partition state must
     * still be closed once, both async actions must be removed, and the original exception must propagate.
     */
    public void testCloseAttemptsSiblingsAndOwnerWhenWorkerReleaseThrows() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        BlockFactory bf = blockFactory();
        AtomicBoolean injectReleaseFailure = new AtomicBoolean();
        AtomicInteger releaseCalls = new AtomicInteger();
        DriverContext ctx = new DriverContext(bf.bigArrays(), bf, null) {
            @Override
            public void releaseChildBlockFactory(BlockFactory childFactory) {
                super.releaseChildBlockFactory(childFactory);
                if (injectReleaseFailure.get() && releaseCalls.incrementAndGet() == 1) {
                    throw new RuntimeException("injected child release failure");
                }
            }
        };
        driverContexts.add(ctx);
        assertSame(bf.breaker(), ctx.breaker());
        var parallelConfig = new HashAggregationOperator.ParallelConfig(threadPool.generic(), 2, 8, 1, Long.MAX_VALUE);
        HashAggregationOperator op = newBytesRefHashAggregationOperator(ctx, parallelConfig);
        Operator promoted = op;
        try {
            populateBytesRefInput(bf, op, 32, 256, null);
            promoted = op.tryPromote(ctx);
            assertTrue(
                "expected promotion to ParallelHashAggregationOperator, got " + promoted,
                promoted instanceof ParallelHashAggregationOperator
            );
            assertThat("expected retained partition state after promotion", bf.breaker().getUsed(), greaterThan(0L));
            // Do not call promoted.finish(): both workers stay unscheduled with no WorkerTask.onAfter() retry.
            injectReleaseFailure.set(true);
            Operator toClose = promoted;
            promoted = null;
            RuntimeException thrown = expectThrows(RuntimeException.class, () -> Releasables.close(toClose));
            assertEquals("injected child release failure", thrown.getMessage());
            assertEquals(0, thrown.getSuppressed().length);
            assertEquals("both workers must attempt child block factory release once", 2, releaseCalls.get());
        } finally {
            injectReleaseFailure.set(false);
            if (promoted != null) {
                Releasables.close(promoted);
            }
            ctx.finish();
        }
        PlainActionFuture<Void> asyncActionsDone = new PlainActionFuture<>();
        ctx.waitForAsyncActions(asyncActionsDone);
        safeGet(asyncActionsDone);
        assertEquals(0L, bf.breaker().getUsed());
    }

    private static HashAggregationOperator newBytesRefHashAggregationOperator(
        DriverContext ctx,
        HashAggregationOperator.ParallelConfig parallelConfig
    ) {
        List<GroupingAggregator.Factory> aggs = List.of(new GroupingAggregator.Factory() {
            @Override
            public GroupingAggregator apply(DriverContext dc) {
                return new GroupingAggregator(
                    new ValuesBytesRefAggregatorFunctionSupplier().groupingAggregator(dc, List.of(1)),
                    AggregatorMode.FINAL
                );
            }

            @Override
            public String describe() {
                return "values_bytes_final";
            }
        });
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.INT));
        Function<DriverContext, BlockHash> hashSupplier = dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true);
        return new HashAggregationOperator(
            AggregatorMode.FINAL,
            aggs,
            hashSupplier,
            HashAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
            HashAggregationOperator.DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD,
            1024,
            null,
            ctx,
            parallelConfig,
            false
        );
    }

    private static void populateBytesRefInput(
        BlockFactory bf,
        HashAggregationOperator op,
        int numKeys,
        int valuesPerKey,
        Map<Integer, Set<String>> expected
    ) {
        try (
            IntBlock.Builder keys = bf.newIntBlockBuilder(numKeys);
            BytesRefBlock.Builder vals = bf.newBytesRefBlockBuilder(numKeys * valuesPerKey)
        ) {
            for (int k = 0; k < numKeys; k++) {
                keys.appendInt(k);
                vals.beginPositionEntry();
                Set<String> set = expected == null ? null : expected.computeIfAbsent(k, ignored -> new HashSet<>());
                for (int i = 0; i < valuesPerKey; i++) {
                    String v = "g" + k + "-v" + i + "-payload";
                    vals.appendBytesRef(new BytesRef(v));
                    if (set != null) {
                        set.add(v);
                    }
                }
                vals.endPositionEntry();
            }
            op.addInput(new Page(keys.build(), vals.build()));
        }
    }

    public void testSingleGroupInitialPartitionedOutputStaysUnpartitioned() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        DriverContext ctx = driverContext();
        BlockFactory bf = ctx.blockFactory();
        long threshold = 1024L * 1024L;
        int valuesPerPage = 16_384;
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.INT));
        Function<DriverContext, BlockHash> hashSupplier = dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true);
        List<GroupingAggregator.Factory> aggs = List.of(new GroupingAggregator.Factory() {
            @Override
            public GroupingAggregator apply(DriverContext dc) {
                return new GroupingAggregator(
                    new ValuesLongAggregatorFunctionSupplier().groupingAggregator(dc, List.of(1)),
                    AggregatorMode.INITIAL
                );
            }

            @Override
            public String describe() {
                return "values_long_initial";
            }
        });
        var parallelConfig = new HashAggregationOperator.ParallelConfig(
            randomWorkerExecutor(),
            4,
            8,
            HashAggregationOperator.DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD,
            threshold
        );
        try (
            HashAggregationOperator op = new HashAggregationOperator(
                AggregatorMode.INITIAL,
                aggs,
                hashSupplier,
                1,
                0.0,
                1024,
                null,
                ctx,
                parallelConfig,
                true
            )
        ) {
            int round = 0;
            while (op.partitioningThresholdReached() == false) {
                try (IntBlock.Builder keys = bf.newIntBlockBuilder(1); LongBlock.Builder vals = bf.newLongBlockBuilder(valuesPerPage)) {
                    keys.appendInt(0);
                    vals.beginPositionEntry();
                    for (int i = 0; i < valuesPerPage; i++) {
                        vals.appendLong(round * (long) valuesPerPage + i);
                    }
                    vals.endPositionEntry();
                    op.addInput(new Page(keys.build(), vals.build()));
                }
                assertNull("single group must not periodically emit partitioned output", op.getOutput());
                round++;
            }
            assertEquals(1, op.blockHash.numKeys());
            op.finish();
            int pages = 0;
            while (op.isFinished() == false) {
                Page out = op.getOutput();
                if (out == null) {
                    continue;
                }
                try (out) {
                    pages++;
                    assertNotNull(out.getBlock(0));
                    assertFalse(
                        "single group INITIAL output must not be partitioned",
                        out.getBlock(0) instanceof PartitionedAggregationBlock
                    );
                }
            }
            assertTrue(pages > 0);
        }
    }

    @Before
    public void setupThreadPool() {
        threadPool = new TestThreadPool(
            "test",
            new FixedExecutorBuilder(
                Settings.EMPTY,
                ESQL_TEST_EXECUTOR,
                between(1, 32),
                randomIntBetween(1, 1024),
                "esql",
                EsExecutors.TaskTrackingConfig.DEFAULT
            ),
            new FixedExecutorBuilder(
                Settings.EMPTY,
                SMALL_TEST_EXECUTOR,
                between(1, 2),
                randomIntBetween(1, 4),
                "esql",
                EsExecutors.TaskTrackingConfig.DEFAULT
            )
        );
    }

    public void testMultiKeyTopAggregationPreservesWinningTies() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        int numTiedWinners = 50;
        int numLow = 2000;
        int totalGroups = numTiedWinners + numLow;
        // 50 tied winners (count=10) inserted in reverse-alphabetical order so lower-sort winners get higher groupIds,
        // plus 2000 low-count groups (count=1) so partitions holding winners prune low-count groups.
        List<String> keys = new ArrayList<>();
        for (int w = numTiedWinners - 1; w >= 0; w--) {
            String k = "win_" + w;
            for (int i = 0; i < 10; i++) {
                keys.add(k);
            }
        }
        for (int i = 0; i < numLow; i++) {
            keys.add("low_" + i);
        }

        // Multi-key pushdown (hasTieBreaker=true): preserves all 50 tied winners and prunes low-count groups.
        Map<String, Long> multiKeyOut = runParallelCount(keys, new HashAggregationOperator.TopAggregation(0, false, 1, true));
        for (int w = 0; w < numTiedWinners; w++) {
            assertEquals("missing tied winner win_" + w, Long.valueOf(10L), multiKeyOut.get("win_" + w));
        }

        // No-pushdown control (topAggregation=null): emits every group unpruned with identical winner counts.
        Map<String, Long> controlOut = runParallelCount(keys, null);
        assertEquals(totalGroups, controlOut.size());
        for (int w = 0; w < numTiedWinners; w++) {
            assertEquals("missing control winner win_" + w, Long.valueOf(10L), controlOut.get("win_" + w));
        }
        assertTrue(
            "expected pruning across partitions, got " + multiKeyOut.size() + " of " + controlOut.size(),
            multiKeyOut.size() < controlOut.size()
        );

        // Single-key control (hasTieBreaker=false): confirms the fixture actually produces tied-winner partition
        // collisions, which single-key selection drops while hasTieBreaker=true preserves.
        Map<String, Long> singleKeyOut = runParallelCount(keys, new HashAggregationOperator.TopAggregation(0, false, 1, false));
        int singleKeyWinners = 0;
        for (int w = 0; w < numTiedWinners; w++) {
            if (Long.valueOf(10L).equals(singleKeyOut.get("win_" + w))) {
                singleKeyWinners++;
            }
        }
        assertTrue(
            "expected at least one tied-winner collision across partitions, but all " + numTiedWinners + " survived single-key top-1",
            singleKeyWinners < numTiedWinners
        );
    }

    /**
     * The fixture of the test above under a budget its one generation crosses: every partition goes to a slice run and
     * the selection is made over what phase two reads back. The tied winners survive as they do resident, and the
     * groups under them are still pruned.
     */
    public void testMultiKeyTopAggregationPreservesWinningTiesWhileSpilling() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        int numTiedWinners = 50;
        int numLow = 2000;
        List<String> keys = new ArrayList<>();
        for (int w = numTiedWinners - 1; w >= 0; w--) {
            for (int i = 0; i < 10; i++) {
                keys.add("win_" + w);
            }
        }
        for (int i = 0; i < numLow; i++) {
            keys.add("low_" + i);
        }
        StoreAndCodec sc = newStoreAndCodec();
        DriverContext spilling = spillingDriverContext(ByteSizeValue.ofKb(1), 0, sc.store(), sc.codec());
        Map<String, Long> out = runParallelCount(spilling, keys, new HashAggregationOperator.TopAggregation(0, false, 1, true), true);
        for (int w = 0; w < numTiedWinners; w++) {
            assertEquals("missing tied winner win_" + w, Long.valueOf(10L), out.get("win_" + w));
        }
        assertTrue("expected pruning across partitions, got " + out.size(), out.size() < numTiedWinners + numLow);

        // without the tie breaker a partition that holds several winners keeps one: the restored partitions are the
        // resident ones, so the fixture collides here as it does there
        StoreAndCodec single = newStoreAndCodec();
        Map<String, Long> singleKeyOut = runParallelCount(
            spillingDriverContext(ByteSizeValue.ofKb(1), 0, single.store(), single.codec()),
            keys,
            new HashAggregationOperator.TopAggregation(0, false, 1, false),
            true
        );
        int singleKeyWinners = 0;
        for (int w = 0; w < numTiedWinners; w++) {
            if (Long.valueOf(10L).equals(singleKeyOut.get("win_" + w))) {
                singleKeyWinners++;
            }
        }
        assertTrue(
            "expected a collision of tied winners, but all survived a top-1 without the tie breaker",
            singleKeyWinners < numTiedWinners
        );
    }

    private Map<String, Long> runParallelCount(List<String> keys, HashAggregationOperator.TopAggregation topAgg) {
        return runParallelCount(driverContext(), keys, topAgg, false);
    }

    private Map<String, Long> runParallelCount(
        DriverContext ctx,
        List<String> keys,
        HashAggregationOperator.TopAggregation topAgg,
        boolean expectSpill
    ) {
        BlockFactory bf = ctx.blockFactory();
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.BYTES_REF));
        Function<DriverContext, BlockHash> hashSupplier = dc -> BlockHash.build(groupSpecs, dc.blockFactory(), 128, false, true);
        List<GroupingAggregator.Factory> aggs = List.of(
            CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.SINGLE, List.of())
        );
        // Low partitionKeysThreshold forces promotion to ParallelHashAggregationOperator.
        var parallelConfig = new HashAggregationOperator.ParallelConfig(randomWorkerExecutor(), 2, 4, 8, Long.MAX_VALUE);
        HashAggregationOperator op = new HashAggregationOperator(
            AggregatorMode.SINGLE,
            aggs,
            hashSupplier,
            HashAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
            HashAggregationOperator.DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD,
            1024,
            topAgg,
            ctx,
            parallelConfig,
            false
        );
        Operator promoted = op;
        Map<String, Long> out = new HashMap<>();
        try {
            try (var builder = bf.newBytesRefBlockBuilder(keys.size())) {
                for (String k : keys) {
                    builder.appendBytesRef(new BytesRef(k));
                }
                try (Page page = new Page(builder.build())) {
                    op.addInput(page);
                }
            }
            promoted = op.tryPromote(ctx);
            assertTrue("expected ParallelHashAggregationOperator, got " + promoted, promoted instanceof ParallelHashAggregationOperator);
            promoted.finish();
            while (promoted.isFinished() == false) {
                try (Page page = promoted.getOutput()) {
                    if (page == null) {
                        if (promoted.isFinished()) {
                            break;
                        }
                        try {
                            Thread.sleep(1L);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                        continue;
                    }
                    BytesRefBlock grpBlock = page.getBlock(0);
                    LongBlock cntBlock = page.getBlock(1);
                    BytesRef scratch = new BytesRef();
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        grpBlock.getBytesRef(grpBlock.getFirstValueIndex(i), scratch);
                        out.merge(scratch.utf8ToString(), cntBlock.getLong(i), Long::sum);
                    }
                }
            }
            if (expectSpill) {
                HashAggregationOperator.Status status = (HashAggregationOperator.Status) promoted.status();
                assertSpilled((ParallelHashAggregationOperator.PartitioningStatus) status.extraFields.get(0));
            }
        } finally {
            Releasables.close(promoted);
        }
        return out;
    }

    @After
    public void shutdownThreadPool() throws Exception {
        try {
            // the scopes complete on this pool: close them, then the stores, before it stops
            closeSpillingScopes();
            for (MemorySpillStore store : stores) {
                PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
                store.shutdown(shutdown);
                // a store that holds its completions needs them released for the shutdown to land
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (shutdown.isDone() == false) {
                    store.releaseAll();
                    assertTrue("the store did not shut down in time", System.nanoTime() < deadline);
                    Thread.onSpinWait();
                }
                shutdown.get();
            }
        } finally {
            if (threadPool != null) {
                terminate(threadPool);
                threadPool = null;
            }
        }
    }
}
