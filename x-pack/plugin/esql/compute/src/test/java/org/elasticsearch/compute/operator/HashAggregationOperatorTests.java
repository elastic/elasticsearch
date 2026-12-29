/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.MaxLongAggregatorFunction;
import org.elasticsearch.compute.aggregation.MaxLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MaxLongGroupingAggregatorFunctionTests;
import org.elasticsearch.compute.aggregation.SumLongAggregatorFunction;
import org.elasticsearch.compute.aggregation.SumLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumLongGroupingAggregatorFunctionTests;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.PartitionedAggregationBlock;
import org.elasticsearch.compute.test.TestWarningsSource;
import org.elasticsearch.compute.test.operator.blocksource.TupleLongLongBlockSourceOperator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Tuple;
import org.hamcrest.Matcher;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.function.Function;
import java.util.stream.LongStream;

import static java.util.stream.IntStream.range;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class HashAggregationOperatorTests extends ForkingOperatorTestCase {
    public static HashAggregationOperator.Builder randomBuilder() {
        return new HashAggregationOperator.Builder().partialEmit(between(1, 1000), randomDoubleBetween(0.1, 10.0, true))
            .maxPageSize(randomPageSize())
            .aggregationBatchSize(randomPageSize());
    }

    private int maxPageSize;

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        long max = randomLongBetween(1, Long.MAX_VALUE / size);
        return new TupleLongLongBlockSourceOperator(
            blockFactory,
            LongStream.range(0, size).mapToObj(l -> Tuple.tuple(l % 5, randomLongBetween(-max, max)))
        );
    }

    @Override
    protected Operator.OperatorFactory simpleWithMode(SimpleOptions options, AggregatorMode mode) {
        List<Integer> sumChannels, maxChannels;
        if (mode.isInputPartial()) {
            int sumChannelCount = SumLongAggregatorFunction.intermediateStateDesc().size();
            int maxChannelCount = MaxLongAggregatorFunction.intermediateStateDesc().size();
            sumChannels = range(1, 1 + sumChannelCount).boxed().toList();
            maxChannels = range(1 + sumChannelCount, 1 + sumChannelCount + maxChannelCount).boxed().toList();
        } else {
            sumChannels = maxChannels = List.of(1);
        }

        maxPageSize = randomPageSize();
        return randomBuilder().mode(mode)
            .groups(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)))
            .aggregators(
                List.of(
                    new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).groupingAggregatorFactory(mode, sumChannels),
                    new MaxLongAggregatorFunctionSupplier().groupingAggregatorFactory(mode, maxChannels)
                )
            )
            .maxPageSize(maxPageSize)
            .build();
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("HashAggregationOperator[mode = <not-needed>, aggs = sum of longs, max of longs]");
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return equalTo(
            "HashAggregationOperator[blockHash=LongBlockHash{channel=0, entries=0, seenNull=false}, aggregators=["
                + "GroupingAggregator[aggregatorFunction=SumLongGroupingAggregatorFunction[channels=[1]], mode=SINGLE], "
                + "GroupingAggregator[aggregatorFunction=MaxLongGroupingAggregatorFunction[channels=[1]], mode=SINGLE]]]"
        );
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        int totalPositions = 0;
        for (Page page : results) {
            assertThat(page.getBlockCount(), equalTo(3));
            assertThat(page.getPositionCount(), lessThanOrEqualTo(maxPageSize));
            totalPositions += page.getPositionCount();
        }
        assertThat(totalPositions, equalTo(5));

        SumLongGroupingAggregatorFunctionTests sum = new SumLongGroupingAggregatorFunctionTests();
        MaxLongGroupingAggregatorFunctionTests max = new MaxLongGroupingAggregatorFunctionTests();

        List<Long> seenGroups = new ArrayList<>();
        for (Page page : results) {
            LongBlock groups = page.getBlock(0);
            Block sums = page.getBlock(1);
            Block maxes = page.getBlock(2);
            for (int i = 0; i < groups.getPositionCount(); i++) {
                long group = groups.getLong(i);
                seenGroups.add(group);
                sum.assertSimpleGroup(input, sums, i, group);
                max.assertSimpleGroup(input, maxes, i, group);
            }
        }
        Collections.sort(seenGroups);
        assertThat(seenGroups, equalTo(List.of(0L, 1L, 2L, 3L, 4L)));
    }

    public void testTopNNullsLast() {
        boolean ascOrder = randomBoolean();
        var groups = new Long[] { 0L, 10L, 20L, 30L, 40L, 50L };
        if (ascOrder) {
            Arrays.sort(groups, Comparator.reverseOrder());
        }
        var mode = AggregatorMode.SINGLE;
        var groupChannel = 0;
        var aggregatorChannels = List.of(1);
        int maxPageSize = randomPageSize();

        try (
            var operator = randomBuilder().groups(
                List.of(
                    new BlockHash.GroupSpec(
                        groupChannel,
                        ElementType.LONG,
                        null,
                        new BlockHash.TopNDef(List.of(new BlockHash.SortKey(0, ascOrder, false)), 3)
                    )
                )
            )
                .mode(mode)
                .aggregators(
                    List.of(
                        new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).groupingAggregatorFactory(
                            mode,
                            aggregatorChannels
                        ),
                        new MaxLongAggregatorFunctionSupplier().groupingAggregatorFactory(mode, aggregatorChannels)
                    )
                )
                .maxPageSize(maxPageSize)
                .build()
                .get(driverContext())
        ) {
            var page = new Page(
                BlockUtils.fromList(
                    blockFactory(),
                    List.of(
                        List.of(groups[1], 2L),
                        Arrays.asList(null, 1L),
                        List.of(groups[2], 4L),
                        List.of(groups[3], 8L),
                        List.of(groups[3], 16L)
                    )
                )
            );
            operator.addInput(page);

            page = new Page(
                BlockUtils.fromList(
                    blockFactory(),
                    List.of(
                        List.of(groups[5], 64L),
                        List.of(groups[4], 32L),
                        List.of(List.of(groups[1], groups[5]), 128L),
                        List.of(groups[0], 256L),
                        Arrays.asList(null, 512L)
                    )
                )
            );
            operator.addInput(page);
            assertTopN(
                maxPageSize,
                operator,
                equalTo(List.of(groups[3], groups[5], groups[4])),
                equalTo(List.of(24L, 192L, 32L)),
                equalTo(List.of(16L, 128L, 32L))
            );
        }
    }

    public void testTopNNullsFirst() {
        boolean ascOrder = randomBoolean();
        var groups = new Long[] { 0L, 10L, 20L, 30L, 40L, 50L };
        if (ascOrder) {
            Arrays.sort(groups, Comparator.reverseOrder());
        }
        var mode = AggregatorMode.SINGLE;
        var groupChannel = 0;
        var aggregatorChannels = List.of(1);
        int maxPageSize = randomPageSize();

        try (
            var operator = randomBuilder().groups(
                List.of(
                    new BlockHash.GroupSpec(
                        groupChannel,
                        ElementType.LONG,
                        null,
                        new BlockHash.TopNDef(List.of(new BlockHash.SortKey(0, ascOrder, true)), 3)
                    )
                )
            )
                .mode(mode)
                .aggregators(
                    List.of(
                        new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).groupingAggregatorFactory(
                            mode,
                            aggregatorChannels
                        ),
                        new MaxLongAggregatorFunctionSupplier().groupingAggregatorFactory(mode, aggregatorChannels)
                    )
                )
                .maxPageSize(maxPageSize)
                .build()
                .get(driverContext())
        ) {
            var page = new Page(
                BlockUtils.fromList(
                    blockFactory(),
                    List.of(
                        List.of(groups[1], 2L),
                        Arrays.asList(null, 1L),
                        List.of(groups[2], 4L),
                        List.of(groups[3], 8L),
                        List.of(groups[3], 16L)
                    )
                )
            );
            operator.addInput(page);

            page = new Page(
                BlockUtils.fromList(
                    blockFactory(),
                    List.of(
                        List.of(groups[5], 64L),
                        List.of(groups[4], 32L),
                        List.of(List.of(groups[1], groups[5]), 128L),
                        List.of(groups[0], 256L),
                        Arrays.asList(null, 512L)
                    )
                )
            );
            operator.addInput(page);
            assertTopN(
                maxPageSize,
                operator,
                equalTo(Arrays.asList(null, groups[5], groups[4])),
                equalTo(List.of(513L, 192L, 32L)),
                equalTo(List.of(512L, 128L, 32L))
            );
        }
    }

    /**
     * When in intermediate/final mode, it will receive intermediate outputs that may have to be discarded
     * (TopN in the datanode but not acceptable in the coordinator).
     * <p>
     *     This test ensures that such discarding works correctly.
     * </p>
     */
    public void testTopNNullsIntermediateDiscards() {
        boolean ascOrder = randomBoolean();
        var groups = new Long[] { 0L, 10L, 20L, 30L, 40L, 50L };
        if (ascOrder) {
            Arrays.sort(groups, Comparator.reverseOrder());
        }
        var groupChannel = 0;
        int maxPageSize = randomPageSize();

        // Supplier of operators to ensure that they're identical, simulating a datanode/coordinator connection
        Function<AggregatorMode, Operator> makeAggWithMode = (mode) -> {
            var sumAggregatorChannels = mode.isInputPartial() ? List.of(1, 2, 3) : List.of(1);
            var maxAggregatorChannels = mode.isInputPartial() ? List.of(4, 5) : List.of(1);

            return randomBuilder().groups(
                List.of(
                    new BlockHash.GroupSpec(
                        groupChannel,
                        ElementType.LONG,
                        null,
                        new BlockHash.TopNDef(List.of(new BlockHash.SortKey(0, ascOrder, false)), 3)
                    )
                )
            )
                .mode(mode)
                .aggregators(
                    List.of(
                        new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).groupingAggregatorFactory(
                            mode,
                            sumAggregatorChannels
                        ),
                        new MaxLongAggregatorFunctionSupplier().groupingAggregatorFactory(mode, maxAggregatorChannels)
                    )
                )
                .maxPageSize(maxPageSize)
                .build()
                .get(driverContext());
        };

        // The operator that will collect all the results
        try (var collectingOperator = makeAggWithMode.apply(AggregatorMode.FINAL)) {
            // First datanode, sending a suitable TopN set of data
            try (var datanodeOperator = makeAggWithMode.apply(AggregatorMode.INITIAL)) {
                var page = new Page(
                    BlockUtils.fromList(blockFactory(), List.of(List.of(groups[4], 1L), List.of(groups[3], 2L), List.of(groups[2], 4L)))
                );
                datanodeOperator.addInput(page);
                datanodeOperator.finish();

                Page outputPage;
                while ((outputPage = datanodeOperator.getOutput()) != null) {
                    collectingOperator.addInput(outputPage);
                }
            }

            // Second datanode, sending an outdated TopN, as the coordinator has better top values already
            try (var datanodeOperator = makeAggWithMode.apply(AggregatorMode.INITIAL)) {
                var page = new Page(
                    BlockUtils.fromList(
                        blockFactory(),
                        List.of(
                            List.of(groups[5], 8L),
                            List.of(groups[3], 16L),
                            List.of(groups[1], 32L) // This group is worse than the worst group in the coordinator
                        )
                    )
                );
                datanodeOperator.addInput(page);
                datanodeOperator.finish();

                Page outputPage;
                while ((outputPage = datanodeOperator.getOutput()) != null) {
                    collectingOperator.addInput(outputPage);
                }
            }

            assertTopN(
                maxPageSize,
                collectingOperator,
                equalTo(List.of(groups[4], groups[3], groups[5])),
                equalTo(List.of(1L, 18L, 8L)),
                equalTo(List.of(1L, 16L, 8L))
            );
        }
    }

    private void assertTopN(
        int maxPageSize,
        Operator operator,
        Matcher<List<Long>> expectedGroups,
        Matcher<List<Long>> expectedSums,
        Matcher<List<Long>> expectedMaxes
    ) {
        operator.finish();

        List<Long> seenGroups = new ArrayList<>();
        List<Long> seenSums = new ArrayList<>();
        List<Long> seenMaxes = new ArrayList<>();
        Page outputPage;
        while ((outputPage = operator.getOutput()) != null) {
            assertThat(outputPage.getBlockCount(), equalTo(3));
            assertThat(outputPage.getPositionCount(), lessThanOrEqualTo(maxPageSize));
            LongBlock groupsBlock = outputPage.getBlock(0);
            LongVector sumBlock = outputPage.<LongBlock>getBlock(1).asVector();
            LongVector maxBlock = outputPage.<LongBlock>getBlock(2).asVector();

            for (int i = 0; i < groupsBlock.getPositionCount(); i++) {
                if (groupsBlock.isNull(i)) {
                    seenGroups.add(null);
                } else {
                    assertThat(groupsBlock.getValueCount(i), equalTo(1));
                    seenGroups.add(groupsBlock.getLong(groupsBlock.getFirstValueIndex(i)));
                }
                seenSums.add(sumBlock.getLong(i));
                seenMaxes.add(maxBlock.getLong(i));
            }
            outputPage.releaseBlocks();
        }
        assertThat(seenGroups, expectedGroups);
        assertThat(seenSums, expectedSums);
        assertThat(seenMaxes, expectedMaxes);
    }

    public void testDisablePartitioning() {
        var config = new HashAggregationOperator.ParallelConfig(EsExecutors.DIRECT_EXECUTOR_SERVICE, 1, 1, between(800, Integer.MAX_VALUE));
        DriverContext driverContext = driverContext();
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.LONG));
        try (
            var operator = new HashAggregationOperator(
                AggregatorMode.INITIAL,
                List.of(),
                dc -> BlockHash.buildPackedValuesBlockHash(groupSpecs, dc.blockFactory(), 128),
                between(10, 500),
                1.0,
                128,
                null,
                driverContext,
                config,
                true,
                new HashAggregationKeyStats().newTracker()
            )
        ) {
            List<Object> values = LongStream.range(0, 100L).mapToObj(n -> (Object) n).toList();
            operator.addInput(new Page(BlockUtils.fromListRow(blockFactory(), values)));
            operator.finish();
            try (Page output = operator.getOutput()) {
                assertThat(output.getBlockCount(), equalTo(1));
                assertThat(output.getBlock(0), not(instanceOf(PartitionedAggregationBlock.class)));
            }
        }
    }

    /**
     * Many drivers that each hold half of the partitioning threshold send well over the threshold to the final
     * aggregation. Each of them partitions its last batch, though none of them reached the threshold on its own.
     * Keys that the drivers have in common count once per driver, because every driver sends them.
     */
    public void testPartitionLastBatchWhenDriversTogetherPassThreshold() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        int threshold = 2 * between(512, 2048);
        HashAggregationOperator.Factory factory = partitionedOutputFactory(threshold);
        boolean sameKeys = randomBoolean();
        List<HashAggregationOperator> operators = new ArrayList<>();
        try {
            int drivers = between(3, 8);
            for (int d = 0; d < drivers; d++) {
                HashAggregationOperator operator = factory.get(driverContext());
                operators.add(operator);
                operator.addInput(keysPage(sameKeys ? 0 : (long) d * threshold, threshold / 2));
            }
            for (HashAggregationOperator operator : operators) {
                assertTrue(finishAndCheckPartitioned(operator));
            }
        } finally {
            Releasables.close(operators);
        }
    }

    /**
     * Drivers that together send less than 150% of the partitioning threshold emit their last batches as regular
     * pages, however close a single driver gets to the threshold.
     */
    public void testKeepLastBatchWhenDriversTogetherBelowThreshold() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        int threshold = 2 * between(512, 2048);
        HashAggregationOperator.Factory factory = partitionedOutputFactory(threshold);
        List<HashAggregationOperator> operators = new ArrayList<>();
        try {
            int drivers = between(1, 4);
            int keysPerDriver = Math.min(threshold - 1, (threshold + threshold / 2 - 1) / drivers);
            for (int d = 0; d < drivers; d++) {
                HashAggregationOperator operator = factory.get(driverContext());
                operators.add(operator);
                operator.addInput(keysPage((long) d * threshold, keysPerDriver));
            }
            for (HashAggregationOperator operator : operators) {
                assertFalse(finishAndCheckPartitioned(operator));
            }
        } finally {
            Releasables.close(operators);
        }
    }

    /**
     * The decision is made when a driver finishes, with what all drivers have emitted or hold at that moment. A driver
     * that finishes before the others have seen anything emits regular pages, and the keys it emitted still count
     * for the drivers that finish later.
     */
    public void testEmittedKeysCountForLaterDrivers() {
        assumeTrue("partitioned block hashes are not supported on this platform", PartitionedBlockHash.supportPartitioning());
        int threshold = 2 * between(512, 2048);
        HashAggregationOperator.Factory factory = partitionedOutputFactory(threshold);
        List<HashAggregationOperator> operators = new ArrayList<>();
        try {
            HashAggregationOperator first = factory.get(driverContext());
            operators.add(first);
            first.addInput(keysPage(0, threshold / 2));
            assertFalse(finishAndCheckPartitioned(first));
            for (int d = 1; d <= 2; d++) {
                HashAggregationOperator operator = factory.get(driverContext());
                operators.add(operator);
                operator.addInput(keysPage((long) d * threshold, threshold / 2));
            }
            for (HashAggregationOperator operator : operators.subList(1, operators.size())) {
                assertTrue(finishAndCheckPartitioned(operator));
            }
        } finally {
            Releasables.close(operators);
        }
    }

    /**
     * A factory for the partial aggregation of drivers whose final aggregation runs on the same node, so they may emit
     * partitioned output. Triggers partitioning either on the number of keys or on their bytes; a long key takes 8 bytes.
     */
    private static HashAggregationOperator.Factory partitionedOutputFactory(int keysThreshold) {
        var config = randomBoolean()
            ? new HashAggregationOperator.ParallelConfig(EsExecutors.DIRECT_EXECUTOR_SERVICE, 1, 1, keysThreshold)
            : new HashAggregationOperator.ParallelConfig(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                1,
                1,
                Integer.MAX_VALUE,
                (long) keysThreshold * Long.BYTES
            );
        return new HashAggregationOperator.Builder().groups(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)))
            .mode(AggregatorMode.INITIAL)
            .aggregators(List.of(new MaxLongAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of(1))))
            .parallelConfig(config)
            .allowPartitionedOutput(true)
            .build();
    }

    /**
     * A page of {@code count} distinct grouping keys starting at {@code firstKey}, with a value for each.
     */
    private Page keysPage(long firstKey, int count) {
        BlockFactory blockFactory = blockFactory();
        try (
            LongVector.FixedBuilder keys = blockFactory.newLongVectorFixedBuilder(count);
            LongVector.FixedBuilder values = blockFactory.newLongVectorFixedBuilder(count)
        ) {
            for (int i = 0; i < count; i++) {
                keys.appendLong(firstKey + i);
                values.appendLong(randomLong());
            }
            Block keysBlock = keys.build().asBlock();
            try {
                return new Page(keysBlock, values.build().asBlock());
            } catch (Exception e) {
                keysBlock.close();
                throw e;
            }
        }
    }

    /**
     * Finishes the operator, drains it and returns whether it emitted its last batch partitioned.
     */
    private static boolean finishAndCheckPartitioned(HashAggregationOperator operator) {
        operator.finish();
        int pages = 0;
        int partitionedPages = 0;
        for (Page page = operator.getOutput(); page != null; page = operator.getOutput()) {
            try (Page p = page) {
                pages++;
                if (p.getBlock(0) instanceof PartitionedAggregationBlock) {
                    partitionedPages++;
                }
            }
        }
        assertThat(pages, greaterThan(0));
        assertThat(partitionedPages, either(equalTo(0)).or(equalTo(pages)));
        return partitionedPages > 0;
    }
}
