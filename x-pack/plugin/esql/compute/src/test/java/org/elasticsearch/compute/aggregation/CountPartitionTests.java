/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.compute.aggregation.CountGroupingAggregatorFunction.AllOnes;
import org.elasticsearch.compute.aggregation.CountGroupingAggregatorFunction.CountPartitionedState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;
import static org.hamcrest.Matchers.equalTo;

public class CountPartitionTests extends ComputeTestCase {

    public void testAllOnes() {
        long[] counts = new long[between(1, 5000)];
        Arrays.fill(counts, 1);
        assertRoundTrip(counts, 0);
    }

    public void testOnesAndZeros() {
        long[] counts = new long[between(2, 5000)];
        Arrays.fill(counts, 1);
        counts[between(0, counts.length - 2)] = 0;
        assertRoundTrip(counts, Byte.BYTES);
    }

    public void testBytes() {
        long[] counts = randomCounts(255);
        counts[between(0, counts.length - 1)] = between(2, 255);
        assertRoundTrip(counts, Byte.BYTES);
    }

    public void testInts() {
        long[] counts = randomCounts(1000);
        counts[between(0, counts.length - 1)] = between(256, 100_000);
        assertRoundTrip(counts, Integer.BYTES);
    }

    public void testLongs() {
        long[] counts = randomCounts(1000);
        counts[between(0, counts.length - 1)] = Integer.MAX_VALUE + (long) between(1, 1000);
        assertRoundTrip(counts, Long.BYTES);
    }

    public void testRepeatEndsAllOnes() {
        DriverContext driverContext = driverContext();
        var breaker = driverContext.breaker();
        AllOnes ones = AllOnes.INSTANCE;
        try (CountGroupingAggregatorFunction merged = new CountGroupingAggregatorFunction(List.of(), driverContext)) {
            int groups = between(20, 1000);
            merged.combinePartition(ones, 0, true, IntStream.range(0, groups).toArray(), groups);
            int repeated = between(1, groups - 1);
            merged.combinePartition(ones, 0, false, new int[] { repeated }, 1);
            try (
                IntVector all = driverContext.blockFactory().newIntRangeVector(0, groups);
                IntVector top = merged.selectTopN(all, 1, false)
            ) {
                assertThat(top.getInt(0), equalTo(repeated));
            }
        } finally {
            ones.releaseAll(breaker);
        }
    }

    public void testSelectTopNOfOnes() {
        DriverContext driverContext = driverContext();
        int groups = between(20, 5000);
        int limit = 10;
        for (int firstId = 0; firstId <= 1; firstId++) {
            int end = firstId + groups;
            try (CountGroupingAggregatorFunction merged = new CountGroupingAggregatorFunction(List.of(), driverContext)) {
                merged.combinePartition(AllOnes.INSTANCE, 0, true, IntStream.range(firstId, end).toArray(), groups);
                try (
                    IntVector all = driverContext.blockFactory().newIntRangeVector(firstId, end);
                    IntVector top = merged.selectTopN(all, limit, randomBoolean())
                ) {
                    assertSame("TopN should slice the range starting at group " + firstId, all.getClass(), top.getClass());
                    assertThat(top.getPositionCount(), equalTo(limit));
                    assertThat(top.getInt(0), equalTo(firstId));
                }
            }
        }
    }

    private long[] randomCounts(int max) {
        long[] counts = new long[between(1, 5000)];
        for (int g = 0; g < counts.length; g++) {
            counts[g] = between(0, max);
        }
        return counts;
    }

    private DriverContext driverContext() {
        BlockFactory blockFactory = blockFactory();
        return new DriverContext(blockFactory.bigArrays(), blockFactory, null);
    }

    private void assertRoundTrip(long[] counts, int expectedWidth) {
        DriverContext driverContext = driverContext();
        for (boolean appendOnly : new boolean[] { true, false }) {
            try (CountGroupingAggregatorFunction merged = combine(driverContext, counts, appendOnly, expectedWidth)) {
                assertThat(counts(driverContext, merged, counts.length, appendOnly), equalTo(counts));
            }
        }
    }

    private CountGroupingAggregatorFunction combine(DriverContext driverContext, long[] counts, boolean appendOnly, int expectedWidth) {
        var breaker = driverContext.breaker();
        // a group is only left uncounted when a counted field is null, so zeros come from COUNT(field) over an all-null page
        boolean countAll = Arrays.stream(counts).allMatch(c -> c > 0);
        var blocks = driverContext.blockFactory();
        try (
            CountGroupingAggregatorFunction source = new CountGroupingAggregatorFunction(countAll ? List.of() : List.of(0), driverContext)
        ) {
            source.maybeEnsureCapacity(counts.length);
            Page nulls = new Page(blocks.newConstantNullBlock(1));
            Page page = countAll ? nulls : new Page(blocks.newConstantIntBlockWith(1, 1));
            if (countAll == false) {
                assertNull(source.prepareProcessRawInputPage(new SeenGroupIds.Empty(), nulls));
                nulls.releaseBlocks();
            }
            try (GroupingAggregatorFunction.AddInput add = source.prepareProcessRawInputPage(new SeenGroupIds.Empty(), page)) {
                for (int g = 0; g < counts.length; g++) {
                    for (long left = counts[g]; left > 0; left -= Integer.MAX_VALUE) {
                        int positions = (int) Math.min(left, Integer.MAX_VALUE);
                        try (IntVector ids = driverContext.blockFactory().newConstantIntVector(g, positions)) {
                            add.add(0, ids);
                        }
                    }
                }
            } finally {
                page.releaseBlocks();
            }
            var splitter = source.createPartitioningSplitter(breaker);
            int[] partitionCounts = new int[NUM_PARTITIONS];
            int batch = between(1, PARTITION_WRITE_BATCH) * NUM_PARTITIONS;
            for (int start = 0; start < counts.length; start += batch) {
                int size = Math.min(batch, counts.length - start);
                int[] batchCounts = new int[NUM_PARTITIONS];
                short[] shiftedIds = new short[NUM_PARTITIONS * PARTITION_WRITE_BATCH];
                for (int i = 0; i < size; i++) {
                    int p = (start + i) % NUM_PARTITIONS;
                    shiftedIds[p * PARTITION_WRITE_BATCH + batchCounts[p]++] = (short) i;
                }
                splitter.split(start, shiftedIds, size, batchCounts, partitionCounts.clone());
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    partitionCounts[p] += batchCounts[p];
                }
            }
            GroupingAggregatorFunction.PartitionedState partitioned = splitter.finish();
            assertThat(width(partitioned), equalTo(expectedWidth));
            CountGroupingAggregatorFunction merged = new CountGroupingAggregatorFunction(List.of(), driverContext);
            boolean success = false;
            try {
                merged.maybeEnsureCapacity(counts.length);
                int next = 0;
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    int[] ids = new int[partitionCounts[p]];
                    for (int k = 0; k < ids.length; k++) {
                        ids[k] = appendOnly ? next++ : p + k * NUM_PARTITIONS;
                    }
                    merged.combinePartition(partitioned, p, appendOnly, ids, ids.length);
                    partitioned.releasePartition(breaker, p);
                }
                success = true;
                return merged;
            } finally {
                partitioned.releaseAll(breaker);
                if (success == false) {
                    Releasables.close(merged);
                }
            }
        }
    }

    private static int width(GroupingAggregatorFunction.PartitionedState partitioned) {
        if (partitioned instanceof AllOnes) {
            return 0;
        }
        CountPartitionedState state = (CountPartitionedState) partitioned;
        return state.bytes != null ? Byte.BYTES : state.ints != null ? Integer.BYTES : Long.BYTES;
    }

    private long[] counts(DriverContext driverContext, CountGroupingAggregatorFunction merged, int groups, boolean numbered) {
        long[] byOriginal = new long[groups];
        Block[] blocks = new Block[1];
        try (
            IntVector selected = driverContext.blockFactory().newIntRangeVector(0, groups);
            var prepared = merged.prepareEvaluateFinal(selected, new GroupingAggregatorEvaluationContext(driverContext))
        ) {
            prepared.evaluate(blocks, 0, selected);
            LongBlock values = (LongBlock) blocks[0];
            int next = 0;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                for (int g = p; g < groups; g += NUM_PARTITIONS) {
                    byOriginal[g] = values.getLong(numbered ? next++ : g);
                }
            }
        } finally {
            Releasables.close(blocks);
        }
        return byOriginal;
    }
}
