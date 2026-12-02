/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.test.ComputeTestCase;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class LongArrayStatePartitionTests extends ComputeTestCase {

    public void testSplitAndCombine() {
        BlockFactory blockFactory = blockFactory();
        CircuitBreaker breaker = blockFactory.breaker();
        int numGroups = between(1, 5000);
        long max = randomFrom(
            1L,
            (long) Short.MAX_VALUE,
            Short.MAX_VALUE + 1L,
            (long) Integer.MAX_VALUE,
            Integer.MAX_VALUE + 1L,
            Long.MAX_VALUE
        );
        long[] values = new long[numGroups];
        int[] partitions = new int[numGroups];
        int[][] idsInPartition = new int[NUM_PARTITIONS][0];
        try (
            var source = new LongArrayState(blockFactory.bigArrays(), breaker, 0);
            var combined = new LongArrayState(blockFactory.bigArrays(), breaker, 0)
        ) {
            for (int id = 0; id < numGroups; id++) {
                values[id] = randomFrom(-max - 1, max, randomLongBetween(-max - 1, max));
                source.set(id, values[id]);
                int p = between(0, NUM_PARTITIONS - 1);
                partitions[id] = p;
                idsInPartition[p] = ArrayUtil.growExact(idsInPartition[p], idsInPartition[p].length + 1);
                idsInPartition[p][idsInPartition[p].length - 1] = id;
            }
            var state = split(breaker, source, partitions);
            try {
                int nextId = 0;
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    int[] ids = idsInPartition[p];
                    assertThat(combined.partitionSeen(state, p), nullValue());
                    long[] partitionValues = combined.partitionValues(state, p);
                    combined.ensureCapacity(nextId + ids.length);
                    combined.appendPartition(partitionValues, nextId, ids.length);
                    for (int i = 0; i < ids.length; i++) {
                        assertThat(combined.get(nextId + i), equalTo(values[ids[i]]));
                    }
                    nextId += ids.length;
                    state.releasePartition(breaker, p);
                }
            } finally {
                state.releaseAll(breaker);
            }
        }
    }

    private static GroupingAggregatorFunction.PartitionedState split(CircuitBreaker breaker, LongArrayState source, int[] partitions) {
        var splitter = source.createPartitioningSplitter(breaker);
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
}
