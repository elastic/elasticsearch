/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import com.carrotsearch.hppc.IntLongHashMap;

import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.LongDoubleTupleBlockSourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.TupleLongLongBlockSourceOperator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Tuple;

import java.util.List;
import java.util.function.IntToLongFunction;
import java.util.stream.LongStream;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;
import static org.hamcrest.Matchers.equalTo;

public class CountGroupingAggregatorFunctionTests extends PartitionedGroupingAggregatorFunctionTestCase {
    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return CountAggregatorFunction.supplier();
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "count";
    }

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        if (randomBoolean()) {
            return new TupleLongLongBlockSourceOperator(
                blockFactory,
                LongStream.range(0, size).mapToObj(l -> Tuple.tuple(randomLongBetween(0, 4), randomLong()))
            );
        }
        return new LongDoubleTupleBlockSourceOperator(
            blockFactory,
            LongStream.range(0, size).mapToObj(l -> Tuple.tuple(randomLongBetween(0, 4), randomDouble()))
        );
    }

    @Override
    protected void assertSimpleGroup(List<Page> input, Block result, int position, Long group) {
        long count = input.stream().flatMapToInt(p -> allValueOffsets(p, group)).count();
        assertThat(((LongBlock) result).getLong(position), equalTo(count));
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

    public void testStates() {
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();
        final boolean bigValues = randomBoolean();
        try (var aggregator = new CountGroupingAggregatorFunction(List.of(1, 2), driverContext)) {
            int numPages = between(1, 20);
            int maxId = 0;
            IntLongHashMap expected = new IntLongHashMap();
            for (int i = 0; i < numPages; i++) {
                int positions = between(1, 1000);
                try (
                    var idBuilder = blockFactory.newIntVectorFixedBuilder(positions);
                    var valuesBuilder = blockFactory.newLongVectorFixedBuilder(positions);
                ) {
                    for (int p = 0; p < positions; p++) {
                        final int groupId = randomIntBetween(0, 10_000);
                        maxId = Math.max(groupId, maxId);
                        idBuilder.appendInt(p, groupId);
                        final long value;
                        if (bigValues) {
                            value = randomIntBetween(Integer.MAX_VALUE / 4, Integer.MAX_VALUE);
                        } else {
                            value = randomIntBetween(0, Integer.MAX_VALUE / 4);
                        }
                        expected.addTo(groupId, value);
                        valuesBuilder.appendLong(value);
                    }
                    try (
                        IntVector groupIds = idBuilder.build();
                        LongVector values = valuesBuilder.build();
                        var seen = blockFactory.newConstantBooleanVector(true, positions)
                    ) {
                        Page page = new Page(groupIds.asBlock(), values.asBlock(), seen.asBlock());
                        try (var addInput = aggregator.prepareProcessIntermediateInputPage(null, page)) {
                            addInput.add(0, groupIds);
                        }
                    }
                }
            }
            try (IntVector selected = blockFactory.newIntRangeVector(0, maxId + 1)) {
                try (var prepared = aggregator.prepareEvaluateFinal(selected, null)) {
                    Block[] blocks = new Block[1];
                    prepared.evaluate(blocks, 0, selected);
                    LongVector output = ((LongBlock) blocks[0]).asVector();
                    for (int i = 0; i < output.getPositionCount(); i++) {
                        long v = output.getLong(i);
                        assertThat(v, equalTo(expected.getOrDefault(i, 0)));
                    }
                    Releasables.close(blocks);
                }
            }
        }
    }

    public void testSplitAndCombineCounts() {
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();
        CircuitBreaker breaker = driverContext.breaker();
        int numGroups = between(1, 5000);
        long[] expected = new long[numGroups];
        try (var combined = new CountGroupingAggregatorFunction(List.of(1, 2), driverContext)) {
            int generations = between(1, 5);
            for (int g = 0; g < generations; g++) {
                long maxCount = randomFrom(1L, 255L, 256L, 100_000L, 1L << 40);
                long[] counts = new long[numGroups];
                int[] partitions = new int[numGroups];
                int[][] idsInPartition = new int[NUM_PARTITIONS][0];
                for (int id = 0; id < numGroups; id++) {
                    counts[id] = randomLongBetween(0, maxCount);
                    expected[id] += counts[id];
                    int p = between(0, NUM_PARTITIONS - 1);
                    partitions[id] = p;
                    idsInPartition[p] = ArrayUtil.growExact(idsInPartition[p], idsInPartition[p].length + 1);
                    idsInPartition[p][idsInPartition[p].length - 1] = id;
                }
                try (var generation = new CountGroupingAggregatorFunction(List.of(1, 2), driverContext)) {
                    addCounts(blockFactory, generation, counts);
                    var state = split(breaker, generation, partitions);
                    try {
                        for (int p = 0; p < NUM_PARTITIONS; p++) {
                            int[] ids = idsInPartition[p];
                            combined.combinePartition(state, p, false, ids, ids.length);
                            if (ids.length > 0) {
                                try (var appended = new CountGroupingAggregatorFunction(List.of(1, 2), driverContext)) {
                                    int[] appendedIds = new int[ids.length];
                                    for (int i = 0; i < ids.length; i++) {
                                        appendedIds[i] = i;
                                    }
                                    appended.combinePartition(state, p, true, appendedIds, ids.length);
                                    assertCounts(blockFactory, appended, ids.length, i -> counts[ids[i]]);
                                }
                            }
                            state.releasePartition(breaker, p);
                        }
                    } finally {
                        state.releaseAll(breaker);
                    }
                }
            }
            assertCounts(blockFactory, combined, numGroups, id -> expected[id]);
        }
    }

    private static void addCounts(BlockFactory blockFactory, CountGroupingAggregatorFunction aggregator, long[] counts) {
        try (
            IntVector groupIds = blockFactory.newIntRangeVector(0, counts.length);
            LongVector values = blockFactory.newLongArrayVector(counts, counts.length);
            var seen = blockFactory.newConstantBooleanVector(true, counts.length)
        ) {
            Page page = new Page(groupIds.asBlock(), values.asBlock(), seen.asBlock());
            try (var addInput = aggregator.prepareProcessIntermediateInputPage(null, page)) {
                addInput.add(0, groupIds);
            }
        }
    }

    private static GroupingAggregatorFunction.PartitionedState split(
        CircuitBreaker breaker,
        CountGroupingAggregatorFunction aggregator,
        int[] partitions
    ) {
        var splitter = aggregator.createPartitioningSplitter(breaker);
        try {
            int[] partitionOffsets = new int[NUM_PARTITIONS];
            short[] shiftedIds = new short[NUM_PARTITIONS * PARTITION_WRITE_BATCH];
            for (int firstId = 0; firstId < partitions.length; firstId += PARTITION_WRITE_BATCH) {
                int batchSize = Math.min(PARTITION_WRITE_BATCH, partitions.length - firstId);
                int[] batchPartitionCounts = new int[NUM_PARTITIONS];
                for (int i = 0; i < batchSize; i++) {
                    int p = partitions[firstId + i];
                    shiftedIds[p * PARTITION_WRITE_BATCH + batchPartitionCounts[p]++] = (short) i;
                }
                splitter.split(firstId, shiftedIds, batchSize, batchPartitionCounts, partitionOffsets);
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    partitionOffsets[p] += batchPartitionCounts[p];
                }
            }
            return splitter.finish();
        } finally {
            splitter.release(breaker);
        }
    }

    private static void assertCounts(
        BlockFactory blockFactory,
        CountGroupingAggregatorFunction aggregator,
        int numGroups,
        IntToLongFunction expected
    ) {
        try (
            IntVector selected = blockFactory.newIntRangeVector(0, numGroups);
            var prepared = aggregator.prepareEvaluateFinal(selected, null)
        ) {
            Block[] blocks = new Block[1];
            prepared.evaluate(blocks, 0, selected);
            try (Block block = blocks[0]) {
                LongVector output = ((LongBlock) block).asVector();
                for (int i = 0; i < numGroups; i++) {
                    assertThat(output.getLong(i), equalTo(expected.applyAsLong(i)));
                }
            }
        }
    }
}
