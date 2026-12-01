/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.LongIntBlockSourceOperator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Tuple;

import java.util.List;
import java.util.function.IntToLongFunction;
import java.util.stream.LongStream;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;
import static org.hamcrest.Matchers.equalTo;

public class AvgIntGroupingAggregatorFunctionTests extends PartitionedGroupingAggregatorFunctionTestCase {
    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return new AvgIntAggregatorFunctionSupplier();
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "avg of ints";
    }

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        return new LongIntBlockSourceOperator(
            blockFactory,
            LongStream.range(0, size).mapToObj(l -> Tuple.tuple(randomLongBetween(0, 4), randomInt()))
        );
    }

    @Override
    protected void assertSimpleGroup(List<Page> input, Block result, int position, Long group) {
        long sum = input.stream().flatMapToInt(p -> allInts(p, group)).asLongStream().sum();
        long count = input.stream().flatMapToInt(p -> allInts(p, group)).count();
        if (count == 0) {
            assertThat(result.isNull(position), equalTo(true));
        } else {
            assertThat(((DoubleBlock) result).getDouble(position), equalTo((double) sum / count));
        }
    }

    public void testSplitAndCombine() {
        DriverContext driverContext = driverContext();
        CircuitBreaker breaker = driverContext.breaker();
        int numGroups = between(1, 5000);
        long[] expectedSums = new long[numGroups];
        long[] expectedCounts = new long[numGroups];
        try (var combined = new AvgIntAggregator.GroupingState(breaker)) {
            int generations = between(1, 5);
            for (int g = 0; g < generations; g++) {
                long maxCount = randomFrom(1L, 65535L, 65536L, 1L << 40);
                long maxSum = randomFrom(1000L, 1L << 46, 1L << 47, 1L << 60);
                long[] sums = new long[numGroups];
                long[] counts = new long[numGroups];
                int[] partitions = new int[numGroups];
                int[][] idsInPartition = new int[NUM_PARTITIONS][0];
                try (var generation = new AvgIntAggregator.GroupingState(breaker)) {
                    for (int id = 0; id < numGroups; id++) {
                        sums[id] = randomLongBetween(-maxSum, maxSum);
                        counts[id] = randomLongBetween(0, maxCount);
                        generation.add(id, sums[id], counts[id]);
                        expectedSums[id] += sums[id];
                        expectedCounts[id] += counts[id];
                        int p = between(0, NUM_PARTITIONS - 1);
                        partitions[id] = p;
                        idsInPartition[p] = ArrayUtil.growExact(idsInPartition[p], idsInPartition[p].length + 1);
                        idsInPartition[p][idsInPartition[p].length - 1] = id;
                    }
                    var state = split(breaker, generation, partitions);
                    try {
                        for (int p = 0; p < NUM_PARTITIONS; p++) {
                            int[] ids = idsInPartition[p];
                            AvgIntAggregator.combinePartition(combined, state, p, false, ids, ids.length);
                            if (ids.length > 0) {
                                try (var appended = new AvgIntAggregator.GroupingState(breaker)) {
                                    int[] appendedIds = new int[ids.length];
                                    for (int i = 0; i < ids.length; i++) {
                                        appendedIds[i] = i;
                                    }
                                    AvgIntAggregator.combinePartition(appended, state, p, true, appendedIds, ids.length);
                                    assertState(driverContext, appended, ids.length, i -> sums[ids[i]], i -> counts[ids[i]]);
                                }
                            }
                            state.releasePartition(breaker, p);
                        }
                    } finally {
                        state.releaseAll(breaker);
                    }
                }
            }
            assertState(driverContext, combined, numGroups, id -> expectedSums[id], id -> expectedCounts[id]);
        }
    }

    private static GroupingAggregatorFunction.PartitionedState split(
        CircuitBreaker breaker,
        AvgIntAggregator.GroupingState state,
        int[] partitions
    ) {
        var splitter = state.createPartitioningSplitter(breaker);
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

    private static void assertState(
        DriverContext driverContext,
        AvgIntAggregator.GroupingState state,
        int numGroups,
        IntToLongFunction expectedSum,
        IntToLongFunction expectedCount
    ) {
        Block[] blocks = new Block[2];
        try (IntVector selected = driverContext.blockFactory().newIntRangeVector(0, numGroups)) {
            state.toIntermediate(blocks, 0, selected, driverContext);
            LongVector sums = ((LongBlock) blocks[0]).asVector();
            LongVector counts = ((LongBlock) blocks[1]).asVector();
            for (int i = 0; i < numGroups; i++) {
                assertThat(sums.getLong(i), equalTo(expectedSum.applyAsLong(i)));
                assertThat(counts.getLong(i), equalTo(expectedCount.applyAsLong(i)));
            }
        } finally {
            Releasables.close(blocks);
        }
    }
}
