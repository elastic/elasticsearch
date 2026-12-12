/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.MixHash64;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction.PartitionedState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.search.aggregations.metrics.HyperLogLogPlusPlus;

import java.util.Arrays;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;
import static org.hamcrest.Matchers.equalTo;

public class CountDistinctStatesTests extends ComputeTestCase {

    public void testSingle() {
        final int precision = randomPrecision();
        final DriverContext driverContext = driverContext();
        final long[] values = randomValues(precision);
        try (
            var legacy = new HllStates.SingleState(driverContext, precision);
            var state = new CountDistinctStates.SingleState(driverContext, precision)
        ) {
            for (long value : values) {
                legacy.collect(value);
                state.collect(value);
            }
            assertThat(state.cardinality(), equalTo(legacy.cardinality()));
        }
    }

    public void testSingleBytes() {
        final int precision = randomPrecision();
        final DriverContext driverContext = driverContext();
        try (
            var legacy = new HllStates.SingleState(driverContext, precision);
            var state = new CountDistinctStates.SingleState(driverContext, precision)
        ) {
            for (int i = between(0, 10_000); i > 0; i--) {
                final BytesRef value = new BytesRef(randomAlphaOfLength(between(0, 3)));
                legacy.collect(MixHash64.hash64(value));
                state.collectBytes(value);
            }
            assertThat(state.cardinality(), equalTo(legacy.cardinality()));
        }
    }

    public void testSingleIntermediate() {
        final int precision = randomPrecision();
        final DriverContext driverContext = driverContext();
        final long[] values = randomValues(precision);
        try (
            var legacy = new HllStates.SingleState(driverContext, precision);
            var merged = new CountDistinctStates.SingleState(driverContext, precision)
        ) {
            final int parts = between(1, 4);
            for (int part = 0; part < parts; part++) {
                try (var state = new CountDistinctStates.SingleState(driverContext, precision)) {
                    for (int i = part; i < values.length; i += parts) {
                        legacy.collect(values[i]);
                        state.collect(values[i]);
                    }
                    final Block[] intermediate = new Block[2];
                    try {
                        state.toIntermediate(intermediate, 0, driverContext);
                        merged.merge((IntBlock) intermediate[0], ((BytesRefBlock) intermediate[1]).getBytesRef(0, new BytesRef()));
                    } finally {
                        Releasables.close(intermediate);
                    }
                }
            }
            assertThat(merged.cardinality(), equalTo(legacy.cardinality()));
        }
    }

    public void testGroups() {
        final int precision = randomPrecision();
        final DriverContext driverContext = driverContext();
        final long[][] groups = randomGroups(precision);
        try (var state = new CountDistinctStates.GroupingState(driverContext, precision)) {
            collect(state, groups, 0, 1);
            assertCounts(state, expectedCounts(driverContext, precision, groups));
        }
    }

    public void testGroupsOfBytes() {
        final int precision = randomPrecision();
        final DriverContext driverContext = driverContext();
        try (
            var legacy = new HllStates.GroupingState(driverContext, precision);
            var state = new CountDistinctStates.GroupingState(driverContext, precision)
        ) {
            final int groups = between(1, 100);
            for (int i = between(0, 20_000); i > 0; i--) {
                final int group = between(0, groups - 1);
                final BytesRef value = new BytesRef(randomAlphaOfLength(between(0, 3)));
                legacy.collect(group, MixHash64.hash64(value));
                state.collectBytes(group, value);
            }
            for (int group = 0; group < groups; group++) {
                assertThat(state.cardinality(group), equalTo(legacy.cardinality(group)));
            }
        }
    }

    public void testGroupsIntermediate() {
        final int precision = randomPrecision();
        final DriverContext driverContext = driverContext();
        final long[][] groups = randomGroups(precision);
        try (var merged = new CountDistinctStates.GroupingState(driverContext, precision)) {
            final int parts = between(1, 4);
            final BytesRef scratch = new BytesRef();
            for (int part = 0; part < parts; part++) {
                try (var state = new CountDistinctStates.GroupingState(driverContext, precision)) {
                    collect(state, groups, part, parts);
                    final Block[] intermediate = new Block[2];
                    try (IntVector selected = driverContext.blockFactory().newIntRangeVector(0, groups.length)) {
                        state.toIntermediate(intermediate, 0, selected, driverContext);
                        final IntBlock values = (IntBlock) intermediate[0];
                        final BytesRefBlock registers = (BytesRefBlock) intermediate[1];
                        for (int group = 0; group < groups.length; group++) {
                            merged.merge(group, values, registers.getBytesRef(group, scratch), group);
                        }
                    } finally {
                        Releasables.close(intermediate);
                    }
                }
            }
            assertCounts(merged, expectedCounts(driverContext, precision, groups));
        }
    }

    public void testMergeEmptyGroups() {
        final DriverContext driverContext = driverContext();
        final CircuitBreaker breaker = driverContext.breaker();
        final int precision = 3000;
        final int unseenGroup = 1_000_000;
        try (
            var source = new CountDistinctStates.GroupingState(driverContext, precision);
            var merged = new CountDistinctStates.GroupingState(driverContext, precision);
            var selected = driverContext.blockFactory().newIntArrayVector(new int[] { 1, unseenGroup }, 2)
        ) {
            source.collect(0, 42);
            for (long value = 0; value < 4; value++) {
                merged.collect(0, value);
            }
            final Block[] intermediate = new Block[2];
            try {
                source.toIntermediate(intermediate, 0, selected, driverContext);
                final IntBlock values = (IntBlock) intermediate[0];
                final BytesRefBlock registers = (BytesRefBlock) intermediate[1];
                final BytesRef scratch = new BytesRef();
                final long used = breaker.getUsed();
                merged.merge(0, values, registers.getBytesRef(0, scratch), 0);
                merged.merge(unseenGroup, values, registers.getBytesRef(1, scratch), 1);
                assertThat(merged.cardinality(0), equalTo(4L));
                assertThat(merged.cardinality(unseenGroup), equalTo(0L));
                assertThat(breaker.getUsed(), equalTo(used));
            } finally {
                Releasables.close(intermediate);
            }
        }
    }

    public void testPartitions() {
        final int precision = randomPrecision();
        final DriverContext driverContext = driverContext();
        final CircuitBreaker breaker = driverContext.breaker();
        final long[][] groups = randomGroups(precision);
        final long[] expected = expectedCounts(driverContext, precision, groups);
        final int parts = between(1, 3);
        final PartitionedState[] partitioned = new PartitionedState[parts];
        try {
            for (int part = 0; part < parts; part++) {
                try (var state = new CountDistinctStates.GroupingState(driverContext, precision)) {
                    collect(state, groups, part, parts);
                    partitioned[part] = split(state, groups.length, breaker);
                }
            }
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int count = (groups.length - p + NUM_PARTITIONS - 1) / NUM_PARTITIONS;
                try (var combined = new CountDistinctStates.GroupingState(driverContext, precision)) {
                    final boolean reverse = randomBoolean();
                    final int[] dstIds = new int[count];
                    for (int i = 0; i < count; i++) {
                        dstIds[i] = reverse ? count - 1 - i : i;
                    }
                    for (int part = 0; part < parts; part++) {
                        // Only the first part can append, the others combine with the groups that it made
                        final boolean appendOnly = part == 0 && reverse == false && randomBoolean();
                        combined.combinePartition(partitioned[part], p, appendOnly, dstIds, count);
                        partitioned[part].releasePartition(breaker, p);
                    }
                    for (int i = 0; i < count; i++) {
                        assertThat(combined.cardinality(dstIds[i]), equalTo(expected[p + i * NUM_PARTITIONS]));
                    }
                }
            }
        } finally {
            for (PartitionedState state : partitioned) {
                if (state != null) {
                    state.releaseAll(breaker);
                }
            }
        }
    }

    /** Most groups have no values, so their pages are never allocated. */
    public void testSparseGroups() {
        final int precision = randomPrecision();
        final DriverContext driverContext = driverContext();
        final CircuitBreaker breaker = driverContext.breaker();
        final int batchSize = NUM_PARTITIONS * PARTITION_WRITE_BATCH;
        final long[][] groups = new long[batchSize + between(NUM_PARTITIONS, 2 * NUM_PARTITIONS)][];
        Arrays.fill(groups, new long[0]);
        for (int i = between(1, 3); i > 0; i--) {
            groups[between(0, groups.length - 1)] = randomValues(precision);
        }
        final long[] expected = expectedCounts(driverContext, precision, groups);
        try (
            var state = new CountDistinctStates.GroupingState(driverContext, precision);
            var merged = new CountDistinctStates.GroupingState(driverContext, precision);
            var combined = new CountDistinctStates.GroupingState(driverContext, precision)
        ) {
            collect(state, groups, 0, 1);
            assertCounts(state, expected);

            final Block[] intermediate = new Block[2];
            try (IntVector selected = driverContext.blockFactory().newIntRangeVector(0, groups.length)) {
                state.toIntermediate(intermediate, 0, selected, driverContext);
                final IntBlock values = (IntBlock) intermediate[0];
                final BytesRefBlock registers = (BytesRefBlock) intermediate[1];
                final BytesRef scratch = new BytesRef();
                for (int group = 0; group < groups.length; group++) {
                    merged.merge(group, values, registers.getBytesRef(group, scratch), group);
                }
            } finally {
                Releasables.close(intermediate);
            }
            assertCounts(merged, expected);

            final PartitionedState partitioned = split(state, groups.length, breaker);
            try {
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    final int count = (groups.length - p + NUM_PARTITIONS - 1) / NUM_PARTITIONS;
                    final int[] dstIds = new int[count];
                    for (int i = 0; i < count; i++) {
                        dstIds[i] = p + i * NUM_PARTITIONS;
                    }
                    combined.combinePartition(partitioned, p, false, dstIds, count);
                }
            } finally {
                partitioned.releaseAll(breaker);
            }
            assertCounts(combined, expected);
        }
    }

    private DriverContext driverContext() {
        final BlockFactory blockFactory = blockFactory();
        return new DriverContext(blockFactory.bigArrays(), blockFactory, null);
    }

    private static int randomPrecision() {
        return randomFrom(1, 5, 10, 100, 200, 3000, 40_000);
    }

    private static int threshold(int precision) {
        return CountDistinctStates.threshold(HyperLogLogPlusPlus.precisionFromThreshold(precision));
    }

    private static long[] randomValues(int precision) {
        final long[] values = new long[between(0, 3 * threshold(precision))];
        for (int i = 0; i < values.length; i++) {
            values[i] = i > 0 && randomInt(3) == 0 ? values[between(0, i - 1)] : randomLong();
        }
        return values;
    }

    private static long[][] randomGroups(int precision) {
        final int threshold = threshold(precision);
        final long[][] groups = new long[between(1, 2000)][];
        for (int group = 0; group < groups.length; group++) {
            final int roll = between(0, 99);
            final int size;
            if (roll < 10) {
                size = 0;
            } else if (roll < 50) {
                size = 1;
            } else if (roll < 98) {
                size = between(2, 60);
            } else {
                size = between(Math.max(1, threshold - 2), 2 * threshold + 2);
            }
            final long[] values = groups[group] = new long[size];
            for (int i = 0; i < size; i++) {
                values[i] = i > 0 && randomInt(3) == 0 ? values[between(0, i - 1)] : randomLong();
            }
        }
        return groups;
    }

    private static void collect(CountDistinctStates.GroupingState state, long[][] groups, int part, int parts) {
        for (int group = 0; group < groups.length; group++) {
            for (int i = part; i < groups[group].length; i += parts) {
                state.collect(group, groups[group][i]);
            }
        }
    }

    private static long[] expectedCounts(DriverContext driverContext, int precision, long[][] groups) {
        final long[] expected = new long[groups.length];
        try (var legacy = new HllStates.GroupingState(driverContext, precision)) {
            for (int group = 0; group < groups.length; group++) {
                for (long value : groups[group]) {
                    legacy.collect(group, value);
                }
            }
            for (int group = 0; group < groups.length; group++) {
                expected[group] = legacy.cardinality(group);
            }
        }
        return expected;
    }

    private static void assertCounts(CountDistinctStates.GroupingState state, long[] expected) {
        for (int group = 0; group < expected.length; group++) {
            assertThat("group " + group, state.cardinality(group), equalTo(expected[group]));
        }
    }

    /** Splits the groups of a state round robin over the partitions, a batch at a time as the hash table does. */
    private static PartitionedState split(CountDistinctStates.GroupingState state, int groups, CircuitBreaker breaker) {
        final var splitter = state.createPartitioningSplitter(breaker);
        try {
            final int batchTotal = NUM_PARTITIONS * PARTITION_WRITE_BATCH;
            final int[] offsets = new int[NUM_PARTITIONS];
            for (int batchStart = 0; batchStart < groups; batchStart += batchTotal) {
                final int batchSize = Math.min(batchTotal, groups - batchStart);
                final int[] counts = new int[NUM_PARTITIONS];
                final short[] shiftedIds = new short[batchTotal];
                for (int i = 0; i < batchSize; i++) {
                    final int p = (batchStart + i) % NUM_PARTITIONS;
                    shiftedIds[p * PARTITION_WRITE_BATCH + counts[p]++] = (short) i;
                }
                splitter.split(batchStart, shiftedIds, batchSize, counts, offsets.clone());
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    offsets[p] += counts[p];
                }
            }
            return splitter.finish();
        } finally {
            splitter.release(breaker);
        }
    }
}
