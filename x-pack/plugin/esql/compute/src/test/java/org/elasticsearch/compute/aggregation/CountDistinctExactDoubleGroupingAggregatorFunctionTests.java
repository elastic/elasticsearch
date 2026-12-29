/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.LongIntBlockHash;
import org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.ParallelHashAggregationOperator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.compute.test.operator.blocksource.LongDoubleTupleBlockSourceOperator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;

import static org.hamcrest.Matchers.equalTo;

public class CountDistinctExactDoubleGroupingAggregatorFunctionTests extends PartitionedGroupingAggregatorFunctionTestCase {
    private final boolean withNulls = randomBoolean();

    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return new CountDistinctExactDoubleAggregatorFunctionSupplier();
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "count_distinct_exact of doubles";
    }

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        return new LongDoubleTupleBlockSourceOperator(blockFactory, LongStream.range(0, size).mapToObj(l -> {
            long groupId = randomLongBetween(0, 100);
            if (withNulls && randomBoolean()) {
                return Tuple.tuple(groupId, null);
            }
            return Tuple.tuple(groupId, randomDouble());
        }));
    }

    @Override
    public void assertSimpleGroup(List<Page> input, Block result, int position, Long group) {
        long expected = input.stream().flatMapToDouble(p -> allDoubles(p, group)).mapToLong(Double::doubleToLongBits).distinct().count();
        assertThat(BlockUtils.toJavaObject(result, position), equalTo(expected));
    }

    @Override
    protected void assertOutputFromNullOnly(Block b, int position) {
        assertThat(b.isNull(position), equalTo(false));
        assertThat(b.getValueCount(position), equalTo(1));
        assertThat(((LongBlock) b).getLong(b.getFirstValueIndex(position)), equalTo(0L));
    }

    @Override
    protected void assertOutputFromAllFiltered(Block b) {
        assertThat(b.elementType(), equalTo(ElementType.LONG));
        LongVector v = (LongVector) b.asVector();
        for (int p = 0; p < v.getPositionCount(); p++) {
            assertThat(v.getLong(p), equalTo(0L));
        }
    }

    /**
     * Ensures grouped first-value comparison and partition splitting compare double bits,
     * distinguishing {@code -0.0} from {@code +0.0} and canonicalizing {@code NaN} bit patterns,
     * and that duplicate {@code (group, value)} pairs across generations before and after
     * partition promotion are not double-counted.
     */
    public void testGroupedSignedZeroAndNaNWithPartitioning() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        DriverContext driverContext = driverContext();
        BlockFactory bf = driverContext.blockFactory();
        int groups = 300;
        double[] firstPageValues = { -0.0, 0.0, Double.NaN };
        double[] secondPageValues = { -0.0, 0.0, 0.0, Double.NaN, Double.longBitsToDouble(0x7ff8_0000_0000_0001L) };
        List<Page> pages = new ArrayList<>();
        try {
            pages.add(buildGroupedDoublePage(bf, groups, firstPageValues));
            // Replay the exact same groups and values in a second page after promotion.
            pages.add(buildGroupedDoublePage(bf, groups, secondPageValues));
            List<AggResult> singlePass = runSpecialDoublesAggregation(pages, Integer.MAX_VALUE);
            assertEquals(groups, singlePass.size());
            for (AggResult result : singlePass) {
                assertThat(result.value(), equalTo(3L));
            }
            List<AggResult> partitioned = runSpecialDoublesAggregation(pages, 128);
            assertAggregatedResults(singlePass, partitioned);
        } finally {
            Releasables.close(pages);
        }
    }

    private static Page buildGroupedDoublePage(BlockFactory bf, int groups, double[] groupValues) {
        int rows = groups * groupValues.length;
        try (
            LongBlock.Builder dummy = bf.newLongBlockBuilder(rows);
            DoubleBlock.Builder values = bf.newDoubleBlockBuilder(rows);
            LongBlock.Builder longKeys = bf.newLongBlockBuilder(rows);
            IntBlock.Builder intKeys = bf.newIntBlockBuilder(rows)
        ) {
            for (long g = 0; g < groups; g++) {
                for (double v : groupValues) {
                    dummy.appendLong(g);
                    values.appendDouble(v);
                    longKeys.appendLong(g);
                    intKeys.appendInt(0);
                }
            }
            return new Page(dummy.build(), values.build(), longKeys.build(), intKeys.build());
        }
    }

    private List<AggResult> runSpecialDoublesAggregation(List<Page> inputPages, int partitionKeysThreshold) {
        String workerExecutor = "esql_partition_worker";
        TestThreadPool threadPool = new TestThreadPool(
            getTestClass().getSimpleName(),
            new FixedExecutorBuilder(Settings.EMPTY, workerExecutor, 2, 1024, "esql", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        List<Page> outputPages = new ArrayList<>();
        HashAggregationOperator hashOperator = null;
        DriverContext driverContext = driverContext();
        try {
            var parallelConfig = new HashAggregationOperator.ParallelConfig(
                threadPool.executor(workerExecutor),
                2,
                4,
                partitionKeysThreshold
            );
            hashOperator = new HashAggregationOperator(
                AggregatorMode.SINGLE,
                List.of(aggregatorFunction().groupingAggregatorFactory(AggregatorMode.SINGLE, channels(AggregatorMode.SINGLE))),
                dc -> new LongIntBlockHash(
                    List.of(new BlockHash.GroupSpec(2, ElementType.LONG), new BlockHash.GroupSpec(3, ElementType.INT)),
                    dc.blockFactory(),
                    1024,
                    false
                ),
                128,
                0.75,
                256,
                null,
                driverContext,
                parallelConfig,
                randomBoolean()
            );
            try (
                var source = new CannedSourceOperator(CannedSourceOperator.deepCopyOf(driverContext.blockFactory(), inputPages).iterator());
                Driver driver = TestDriverFactory.create(
                    driverContext,
                    source,
                    List.of(hashOperator),
                    new TestResultPageSinkOperator(outputPages::add)
                )
            ) {
                hashOperator = null;
                new TestDriverRunner().run(driver);
                boolean promoted = driver.profile()
                    .operators()
                    .stream()
                    .anyMatch(status -> status.operator().equals(ParallelHashAggregationOperator.class.getSimpleName()));
                assertThat("promoted to the parallel operator", promoted, equalTo(partitionKeysThreshold < Integer.MAX_VALUE));
            }
            List<AggResult> rows = new ArrayList<>();
            for (Page page : outputPages) {
                assertThat(page.getBlockCount(), equalTo(3));
                LongBlock longKeys = page.getBlock(0);
                IntBlock intKeys = page.getBlock(1);
                Block valueBlock = page.getBlock(2);
                for (int p = 0; p < page.getPositionCount(); p++) {
                    Key key = new Key(longKeys.isNull(p) ? null : longKeys.getLong(p), intKeys.isNull(p) ? null : intKeys.getInt(p));
                    rows.add(new AggResult(key, BlockUtils.toJavaObject(valueBlock, p)));
                }
            }
            return rows.stream().sorted().toList();
        } finally {
            Releasables.close(hashOperator);
            Releasables.close(outputPages);
            terminate(threadPool);
        }
    }
}
