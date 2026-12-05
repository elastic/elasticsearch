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
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.test.ComputeTestCase;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class LongArrayStatePartitionTests extends ComputeTestCase {

    public void testSplitsIntoInts() {
        assertRoundTrip(randomValues(), true, IntArrayState.IntPartitionedState.class);
    }

    public void testSplitsIntoLongsWhenAValueDoesNotFit() {
        long[] values = randomValues();
        values[between(0, values.length - 1)] = randomFrom(Integer.MAX_VALUE + 1L, Integer.MIN_VALUE - 1L, Long.MAX_VALUE, Long.MIN_VALUE);
        assertRoundTrip(values, true, LongArrayState.LongPartitionedState.class);
    }

    public void testSplitsIntoLongsUnlessAsked() {
        assertRoundTrip(randomValues(), false, LongArrayState.LongPartitionedState.class);
    }

    private long[] randomValues() {
        long[] values = new long[between(1, 20_000)];
        for (int g = 0; g < values.length; g++) {
            values[g] = randomIntBetween(Integer.MIN_VALUE, Integer.MAX_VALUE);
        }
        return values;
    }

    private void assertRoundTrip(long[] values, boolean intsIfTheyFit, Class<? extends PartitionedState> expected) {
        BlockFactory blockFactory = blockFactory();
        CircuitBreaker breaker = blockFactory.breaker();
        try (
            LongArrayState state = new LongArrayState(blockFactory.bigArrays(), breaker, 0);
            LongArrayState combined = new LongArrayState(blockFactory.bigArrays(), breaker, 0)
        ) {
            for (int g = 0; g < values.length; g++) {
                state.set(g, values[g]);
            }
            int[] partitionCounts = new int[NUM_PARTITIONS];
            PartitionSplitter splitter = intsIfTheyFit
                ? state.createIntPartitioningSplitter(breaker)
                : state.createPartitioningSplitter(breaker);
            PartitionedState partitioned = split(splitter, values.length, partitionCounts);
            try {
                assertThat(partitioned, instanceOf(expected));
                combined.ensureCapacity(values.length);
                int firstId = 0;
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    if (partitioned instanceof IntArrayState.IntPartitionedState ints) {
                        combined.appendIntPartition(ints.values[p], firstId, partitionCounts[p]);
                    } else {
                        combined.appendPartition(combined.partitionValues(partitioned, p), firstId, partitionCounts[p]);
                    }
                    for (int g = p, id = firstId; g < values.length; g += NUM_PARTITIONS, id++) {
                        assertThat("group " + g, combined.get(id), equalTo(values[g]));
                    }
                    firstId += partitionCounts[p];
                    partitioned.releasePartition(breaker, p);
                }
            } finally {
                partitioned.releaseAll(breaker);
            }
        }
    }

    private PartitionedState split(PartitionSplitter splitter, int groups, int[] partitionCounts) {
        int batch = between(1, PARTITION_WRITE_BATCH) * NUM_PARTITIONS;
        for (int start = 0; start < groups; start += batch) {
            int size = Math.min(batch, groups - start);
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
        return splitter.finish();
    }
}
