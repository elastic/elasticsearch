/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction.PartitionSplitter;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction.PartitionedState;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction.PreparedForEvaluation;
import org.elasticsearch.compute.aggregation.SumIntGroupingAggregatorFunction.IntPartitionedState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;
import static org.hamcrest.Matchers.equalTo;

public class SumIntGroupingPartitionTests extends ComputeTestCase {

    public void testSumsThatFitSplitIntoInts() {
        Long[] sums = randomSums();
        sums[0] = (long) Integer.MIN_VALUE;
        sums[1] = (long) Integer.MAX_VALUE;
        assertRoundTrip(sums, true);
    }

    public void testIntPartitionsLargerThanOneAppendChunk() {
        Long[] sums = new Long[NUM_PARTITIONS * between(1025, 1100)];
        for (int g = 0; g < sums.length; g++) {
            sums[g] = (long) randomInt();
        }
        assertRoundTrip(sums, true);
    }

    public void testSumThatOverflowsAnIntSplitsIntoLongs() {
        Long[] sums = randomSums();
        sums[between(0, sums.length - 1)] = randomFrom(Integer.MAX_VALUE + 1L, Integer.MIN_VALUE - 1L, 1L << 40, -(1L << 40));
        assertRoundTrip(sums, false);
    }

    public void testUnseenGroups() {
        Long[] sums = randomSums();
        for (int g = 0; g < sums.length; g++) {
            if (randomBoolean()) {
                sums[g] = null;
            }
        }
        boolean compact = randomBoolean();
        if (compact == false) {
            sums[between(0, sums.length - 1)] = Integer.MAX_VALUE + 1L;
        }
        assertRoundTrip(sums, compact);
    }

    public void testUnseenGroupsBeyondCapacity() {
        Long[] sums = new Long[LongArrayState.PAGE_SIZE + 1];
        sums[0] = -1L;
        assertRoundTrip(sums, true);
    }

    public void testMergeIntAndLongPartitionsIntoTheSameGroup() {
        DriverContext driverContext = driverContext();
        CircuitBreaker breaker = driverContext.breaker();
        long intSum = Integer.MAX_VALUE;
        long longSum = intSum + 1;
        try (var combined = new SumIntGroupingAggregatorFunction(List.of(0), driverContext)) {
            boolean appendOnly = true;
            for (long sum : new long[] { intSum, longSum }) {
                try (var source = sumsOf(driverContext, new Long[] { sum })) {
                    PartitionedState partitioned = split(source, breaker, 1, new int[NUM_PARTITIONS]);
                    try {
                        assertEquals(sum == intSum, partitioned instanceof IntPartitionedState);
                        combined.combinePartition(partitioned, 0, appendOnly, new int[] { 0 }, 1);
                    } finally {
                        partitioned.releaseAll(breaker);
                    }
                }
                appendOnly = false;
            }
            assertResults(driverContext, combined, new Long[] { intSum + longSum });
        }
    }

    private Long[] randomSums() {
        Long[] sums = new Long[between(2, 20_000)];
        for (int g = 0; g < sums.length; g++) {
            sums[g] = (long) randomInt();
        }
        return sums;
    }

    private void assertRoundTrip(Long[] sums, boolean expectInts) {
        DriverContext driverContext = driverContext();
        CircuitBreaker breaker = driverContext.breaker();
        try (var source = sumsOf(driverContext, sums); var combined = new SumIntGroupingAggregatorFunction(List.of(0), driverContext)) {
            int[] partitionCounts = new int[NUM_PARTITIONS];
            PartitionedState partitioned = split(source, breaker, sums.length, partitionCounts);
            try {
                assertEquals(expectInts, partitioned instanceof IntPartitionedState);
                combined.maybeEnsureCapacity(sums.length);
                if (partitioned.hasAllValues(0) == false) {
                    combined.selectedMayContainUnseenGroups(new SeenGroupIds.Empty());
                }
                Long[] expected = new Long[sums.length];
                int firstId = 0;
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    int[] dstIds = new int[partitionCounts[p]];
                    for (int i = 0; i < dstIds.length; i++) {
                        dstIds[i] = firstId + i;
                        expected[firstId + i] = sums[p + i * NUM_PARTITIONS];
                    }
                    combined.combinePartition(partitioned, p, randomBoolean(), dstIds, dstIds.length);
                    partitioned.releasePartition(breaker, p);
                    firstId += dstIds.length;
                }
                assertResults(driverContext, combined, expected);
            } finally {
                partitioned.releaseAll(breaker);
            }
        }
    }

    /**
     * Feeds ints whose per-group totals are {@code sums}; a {@code null} sum leaves the group without values.
     */
    private SumIntGroupingAggregatorFunction sumsOf(DriverContext driverContext, Long[] sums) {
        var function = new SumIntGroupingAggregatorFunction(List.of(0), driverContext);
        List<Integer> groups = new ArrayList<>();
        List<Integer> values = new ArrayList<>();
        boolean anyUnseen = false;
        for (int g = 0; g < sums.length; g++) {
            if (sums[g] == null) {
                anyUnseen = true;
                continue;
            }
            long remaining = sums[g];
            do {
                int v = Math.clamp(remaining, Integer.MIN_VALUE, Integer.MAX_VALUE);
                groups.add(g);
                values.add(v);
                remaining -= v;
            } while (remaining != 0);
        }
        if (anyUnseen) {
            function.selectedMayContainUnseenGroups(new SeenGroupIds.Empty());
        }
        BlockFactory blockFactory = driverContext.blockFactory();
        int[] groupArray = groups.stream().mapToInt(Integer::intValue).toArray();
        int[] valueArray = values.stream().mapToInt(Integer::intValue).toArray();
        try (
            IntVector groupIds = blockFactory.newIntArrayVector(groupArray, groupArray.length);
            Page page = new Page(blockFactory.newIntArrayVector(valueArray, valueArray.length).asBlock());
            var addInput = function.prepareProcessRawInputPage(new SeenGroupIds.Range(0, sums.length), page)
        ) {
            if (addInput != null) {
                addInput.add(0, groupIds);
            }
        }
        return function;
    }

    private void assertResults(DriverContext driverContext, SumIntGroupingAggregatorFunction function, Long[] expected) {
        Block[] results = new Block[1];
        try (
            IntVector selected = driverContext.blockFactory().newIntRangeVector(0, expected.length);
            PreparedForEvaluation prepared = function.prepareEvaluateFinal(selected, new GroupingAggregatorEvaluationContext(driverContext))
        ) {
            prepared.evaluate(results, 0, selected);
        }
        try (LongBlock sums = (LongBlock) results[0]) {
            for (int g = 0; g < expected.length; g++) {
                if (expected[g] == null) {
                    assertTrue("group " + g, sums.isNull(g));
                } else {
                    assertThat("group " + g, sums.getLong(g), equalTo(expected[g]));
                }
            }
        }
    }

    private PartitionedState split(SumIntGroupingAggregatorFunction function, CircuitBreaker breaker, int groups, int[] partitionCounts) {
        PartitionSplitter splitter = function.createPartitioningSplitter(breaker);
        try {
            int batch = between(1, PARTITION_WRITE_BATCH) * NUM_PARTITIONS;
            for (int start = 0; start < groups; start += batch) {
                int size = Math.min(batch, groups - start);
                int[] batchCounts = new int[NUM_PARTITIONS];
                short[] shiftedIds = new short[NUM_PARTITIONS * PARTITION_WRITE_BATCH];
                for (int i = 0; i < size; i++) {
                    int p = (start + i) % NUM_PARTITIONS;
                    shiftedIds[p * PARTITION_WRITE_BATCH + batchCounts[p]++] = (short) i;
                }
                splitter.split(start, shiftedIds, size, batchCounts, partitionCounts);
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    partitionCounts[p] += batchCounts[p];
                }
            }
            return splitter.finish();
        } finally {
            splitter.release(breaker);
        }
    }

    private DriverContext driverContext() {
        BlockFactory blockFactory = blockFactory();
        return new DriverContext(blockFactory.bigArrays(), blockFactory, null);
    }
}
