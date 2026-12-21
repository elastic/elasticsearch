/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction.PartitionedState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;
import static org.hamcrest.Matchers.greaterThan;

public class ValuesPartitioningTests extends ComputeTestCase {

    private static CircuitBreaker trackingBreaker(long limitBytes) {
        return new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofBytes(limitBytes)).withCircuitBreaking()
            .breakerService()
            .getBreaker(CircuitBreaker.REQUEST);
    }

    private static void driveSplit(GroupingAggregatorFunction.PartitionSplitter splitter, int numGroups, int[] partitions) {
        int[] batchCounts = new int[NUM_PARTITIONS];
        int[] offsets = new int[NUM_PARTITIONS];
        short[] shiftedIds = new short[NUM_PARTITIONS * PARTITION_WRITE_BATCH];
        int firstId = 0;
        int inBatch = 0;
        for (int g = 0; g < numGroups; g++) {
            int p = partitions[g];
            int idx = batchCounts[p]++;
            shiftedIds[p * PARTITION_WRITE_BATCH + idx] = (short) (g - firstId);
            inBatch++;
            if (batchCounts[p] == PARTITION_WRITE_BATCH || g == numGroups - 1) {
                splitter.split(firstId, shiftedIds, inBatch, batchCounts, offsets);
                for (int i = 0; i < NUM_PARTITIONS; i++) {
                    offsets[i] += batchCounts[i];
                    batchCounts[i] = 0;
                }
                firstId = g + 1;
                inBatch = 0;
            }
        }
    }

    private static Map<Integer, Set<Object>> readGroups(DriverContext ctx, GroupingAggregatorFunction fn, int numGroups) {
        try (IntVector.FixedBuilder selectedBuilder = ctx.blockFactory().newIntVectorFixedBuilder(numGroups)) {
            for (int i = 0; i < numGroups; i++) {
                selectedBuilder.appendInt(i, i);
            }
            try (
                IntVector selected = selectedBuilder.build();
                GroupingAggregatorFunction.PreparedForEvaluation eval = fn.prepareEvaluateFinal(
                    selected,
                    new GroupingAggregatorEvaluationContext(ctx)
                )
            ) {
                Block[] out = new Block[1];
                eval.evaluate(out, 0, selected);
                try (Block block = out[0]) {
                    Map<Integer, Set<Object>> result = new HashMap<>();
                    for (int i = 0; i < numGroups; i++) {
                        Object val = BlockUtils.toJavaObject(block, i);
                        Set<Object> set = new HashSet<>();
                        if (val instanceof List<?> list) {
                            set.addAll(list);
                        } else if (val != null) {
                            set.add(val);
                        }
                        result.put(i, set);
                    }
                    return result;
                }
            }
        }
    }

    public void testLongPartitionSplitCombineAndParity() {
        DriverContext ctx = driverContext();
        CircuitBreaker breaker = trackingBreaker(64L * 1024 * 1024);
        int numGroups = 12;
        int[] partitions = new int[numGroups];
        for (int g = 0; g < numGroups; g++) {
            partitions[g] = g % 4;
        }
        try (
            var gen0 = ValuesLongAggregator.initGrouping(ctx);
            var gen1 = ValuesLongAggregator.initGrouping(ctx);
            var merged = new ValuesLongGroupingAggregatorFunction(List.of(0), ctx)
        ) {
            // Group 0 empty in both generations; partition 1 (groups 1, 5, 9) all non-empty in gen0.
            gen0.addValue(1, 10L);
            gen0.addValue(2, 100L);
            gen0.addValue(2, 100L);
            gen0.addValue(2, 200L);
            gen0.addValue(2, 300L);
            gen0.addValue(5, -5L);
            gen0.addValue(5, Long.MAX_VALUE);
            gen0.addValue(9, Long.MIN_VALUE);

            gen1.addValue(1, 10L);
            gen1.addValue(2, 200L);
            gen1.addValue(2, 400L);
            gen1.addValue(6, 42L);
            gen1.addValue(9, 0L);

            PartitionedState s0 = splitState(breaker, gen0.createPartitioningSplitter(breaker), numGroups, partitions);
            PartitionedState s1 = splitState(breaker, gen1.createPartitioningSplitter(breaker), numGroups, partitions);
            assertFalse(s0.hasAllValues(0));
            assertTrue(s0.hasAllValues(1));
            assertFalse(s0.hasAllValues(2));
            mergeAllPartitions(breaker, merged, numGroups, partitions, s0, s1);

            assertEquals(0L, breaker.getUsed());
            Map<Integer, Set<Object>> actual = readGroups(ctx, merged, numGroups);
            assertEquals(Set.of(), actual.get(0));
            assertEquals(Set.of(10L), actual.get(1));
            assertEquals(Set.of(100L, 200L, 300L, 400L), actual.get(2));
            assertEquals(Set.of(), actual.get(3));
            assertEquals(Set.of(-5L, Long.MAX_VALUE), actual.get(5));
            assertEquals(Set.of(42L), actual.get(6));
            assertEquals(Set.of(Long.MIN_VALUE, 0L), actual.get(9));
            assertEquals(Set.of(), actual.get(11));
        }
    }

    public void testIntPartitionSplitCombineAndParity() {
        DriverContext ctx = driverContext();
        CircuitBreaker breaker = trackingBreaker(64L * 1024 * 1024);
        int numGroups = 6;
        int[] partitions = { 0, 0, 1, 1, 2, 3 };
        try (
            var gen0 = ValuesIntAggregator.initGrouping(ctx);
            var gen1 = ValuesIntAggregator.initGrouping(ctx);
            var merged = new ValuesIntGroupingAggregatorFunction(List.of(0), ctx)
        ) {
            gen0.addValue(1, 7);
            gen0.addValue(1, 8);
            gen0.addValue(1, 9);
            gen0.addValue(3, Integer.MIN_VALUE);
            gen0.addValue(3, Integer.MAX_VALUE);
            gen1.addValue(1, 8);
            gen1.addValue(1, 10);
            gen1.addValue(4, 100);

            PartitionedState s0 = splitState(breaker, gen0.createPartitioningSplitter(breaker), numGroups, partitions);
            PartitionedState s1 = splitState(breaker, gen1.createPartitioningSplitter(breaker), numGroups, partitions);
            assertFalse(s0.hasAllValues(0));
            assertFalse(s0.hasAllValues(2));
            mergeAllPartitions(breaker, merged, numGroups, partitions, s0, s1);

            assertEquals(0L, breaker.getUsed());
            Map<Integer, Set<Object>> actual = readGroups(ctx, merged, numGroups);
            assertEquals(Set.of(), actual.get(0));
            assertEquals(Set.of(7, 8, 9, 10), actual.get(1));
            assertEquals(Set.of(), actual.get(2));
            assertEquals(Set.of(Integer.MIN_VALUE, Integer.MAX_VALUE), actual.get(3));
            assertEquals(Set.of(100), actual.get(4));
            assertEquals(Set.of(), actual.get(5));
        }
    }

    public void testDoubleAndFloatPartitionSplitCombineAndParity() {
        DriverContext ctx = driverContext();
        CircuitBreaker breaker = trackingBreaker(64L * 1024 * 1024);
        int numGroups = 4;
        int[] partitions = { 0, 1, 2, 3 };
        try (
            var dGen = ValuesDoubleAggregator.initGrouping(ctx);
            var dMerged = new ValuesDoubleGroupingAggregatorFunction(List.of(0), ctx);
            var fGen = ValuesFloatAggregator.initGrouping(ctx);
            var fMerged = new ValuesFloatGroupingAggregatorFunction(List.of(0), ctx)
        ) {
            dGen.addValue(1, 1.5);
            dGen.addValue(1, 2.5);
            dGen.addValue(1, 1.5);
            dGen.addValue(3, 9.25);

            fGen.addValue(0, 1.25f);
            fGen.addValue(2, 2.5f);
            fGen.addValue(2, 3.75f);

            PartitionedState ds = splitState(breaker, dGen.createPartitioningSplitter(breaker), numGroups, partitions);
            mergeAllPartitions(breaker, dMerged, numGroups, partitions, ds);
            Map<Integer, Set<Object>> dActual = readGroups(ctx, dMerged, numGroups);
            assertEquals(Set.of(), dActual.get(0));
            assertEquals(Set.of(1.5, 2.5), dActual.get(1));
            assertEquals(Set.of(), dActual.get(2));
            assertEquals(Set.of(9.25), dActual.get(3));

            PartitionedState fs = splitState(breaker, fGen.createPartitioningSplitter(breaker), numGroups, partitions);
            mergeAllPartitions(breaker, fMerged, numGroups, partitions, fs);
            Map<Integer, Set<Object>> fActual = readGroups(ctx, fMerged, numGroups);
            assertEquals(Set.of(1.25f), fActual.get(0));
            assertEquals(Set.of(), fActual.get(1));
            assertEquals(Set.of(2.5f, 3.75f), fActual.get(2));
            assertEquals(Set.of(), fActual.get(3));

            assertEquals(0L, breaker.getUsed());
        }
    }

    public void testBytesRefPartitionSplitCombineAndDictRefCount() {
        DriverContext ctx = driverContext();
        CircuitBreaker breaker = trackingBreaker(64L * 1024 * 1024);
        int numGroups = 6;
        int[] partitions = { 0, 1, 2, 1, 3, 2 };
        try (
            var gen0 = ValuesBytesRefAggregator.initGrouping(ctx);
            var gen1 = ValuesBytesRefAggregator.initGrouping(ctx);
            var merged = new ValuesBytesRefGroupingAggregatorFunction(List.of(0), ctx)
        ) {
            gen0.addValue(1, new BytesRef("alpha"));
            gen0.addValue(1, new BytesRef("beta"));
            gen0.addValue(1, new BytesRef(""));
            gen0.addValue(1, new BytesRef("alpha"));
            gen0.addValue(3, new BytesRef("beta"));
            gen0.addValue(3, new BytesRef("gamma"));

            gen1.addValue(1, new BytesRef("beta"));
            gen1.addValue(1, new BytesRef("delta"));
            gen1.addValue(4, new BytesRef("epsilon"));

            var dict0 = gen0.bytes.getBytesRefs();
            assertEquals(1, dict0.refCount());
            PartitionedState s0 = splitState(breaker, gen0.createPartitioningSplitter(breaker), numGroups, partitions);
            PartitionedState s1 = splitState(breaker, gen1.createPartitioningSplitter(breaker), numGroups, partitions);
            assertEquals(2, dict0.refCount()); // shared with s0 until all partitions release
            assertFalse(s0.hasAllValues(0)); // group 0 empty
            assertTrue(s0.hasAllValues(1)); // groups 1 and 3 both non-empty in gen0
            assertFalse(s0.hasAllValues(2)); // groups 2 and 5 empty
            mergeAllPartitions(breaker, merged, numGroups, partitions, s0, s1);

            assertEquals(1, dict0.refCount()); // released cleanly after last partition release
            assertEquals(0L, breaker.getUsed());
            Map<Integer, Set<Object>> actual = readGroups(ctx, merged, numGroups);
            assertEquals(Set.of(), actual.get(0));
            assertEquals(Set.of(new BytesRef("alpha"), new BytesRef("beta"), new BytesRef(""), new BytesRef("delta")), actual.get(1));
            assertEquals(Set.of(), actual.get(2));
            assertEquals(Set.of(new BytesRef("beta"), new BytesRef("gamma")), actual.get(3));
            assertEquals(Set.of(new BytesRef("epsilon")), actual.get(4));
            assertEquals(Set.of(), actual.get(5));
        }
    }

    public void testBytesRefPartialAbortReleasesSharedDictOnce() {
        DriverContext ctx = driverContext();
        CircuitBreaker breaker = trackingBreaker(64L * 1024 * 1024);
        int numGroups = 4;
        int[] partitions = { 0, 1, 2, 3 };
        try (var gen = ValuesBytesRefAggregator.initGrouping(ctx)) {
            gen.addValue(0, new BytesRef("one"));
            gen.addValue(1, new BytesRef("two"));
            var dict = gen.bytes.getBytesRefs();
            PartitionedState state = splitState(breaker, gen.createPartitioningSplitter(breaker), numGroups, partitions);
            assertEquals(2, dict.refCount());

            // Simulate abort after releasing only the first two partitions.
            state.releasePartition(breaker, 0);
            state.releasePartition(breaker, 1);
            assertEquals(2, dict.refCount());

            state.releaseAll(breaker);
            assertEquals(1, dict.refCount());
            assertEquals(0L, breaker.getUsed());
        }
    }

    public void testBooleanPartitionSplitCombineAndParity() {
        DriverContext ctx = driverContext();
        CircuitBreaker breaker = trackingBreaker(64L * 1024 * 1024);
        int numGroups = 4;
        int[] partitions = { 0, 1, 2, 3 };
        try (
            var gen0 = ValuesBooleanAggregator.initGrouping(ctx.bigArrays());
            var gen1 = ValuesBooleanAggregator.initGrouping(ctx.bigArrays());
            var merged = new ValuesBooleanGroupingAggregatorFunction(List.of(0), ctx)
        ) {
            // group 0: empty, group 1: false, group 2: true, group 3: both (merged across gen0/gen1)
            ValuesBooleanAggregator.combine(gen0, 1, false);
            ValuesBooleanAggregator.combine(gen0, 2, true);
            ValuesBooleanAggregator.combine(gen0, 3, false);
            ValuesBooleanAggregator.combine(gen1, 3, true);

            PartitionedState s0 = splitState(breaker, gen0.createPartitioningSplitter(breaker), numGroups, partitions);
            PartitionedState s1 = splitState(breaker, gen1.createPartitioningSplitter(breaker), numGroups, partitions);
            assertFalse(s0.hasAllValues(0));
            assertTrue(s0.hasAllValues(1));
            mergeAllPartitions(breaker, merged, numGroups, partitions, s0, s1);

            assertEquals(0L, breaker.getUsed());
            Map<Integer, Set<Object>> actual = readGroups(ctx, merged, numGroups);
            assertEquals(Set.of(), actual.get(0));
            assertEquals(Set.of(false), actual.get(1));
            assertEquals(Set.of(true), actual.get(2));
            assertEquals(Set.of(false, true), actual.get(3));
        }
    }

    public void testCrankyBreakerReleasesAllPartitionState() {
        DriverContext ctx = driverContext();
        int numGroups = 32;
        int[] partitions = new int[numGroups];
        for (int g = 0; g < numGroups; g++) {
            partitions[g] = g % NUM_PARTITIONS;
        }
        try (
            var longState = ValuesLongAggregator.initGrouping(ctx);
            var intState = ValuesIntAggregator.initGrouping(ctx);
            var bytesState = ValuesBytesRefAggregator.initGrouping(ctx);
            var boolState = ValuesBooleanAggregator.initGrouping(ctx.bigArrays())
        ) {
            for (int g = 0; g < numGroups; g++) {
                for (int v = 0; v < 8; v++) {
                    longState.addValue(g, g * 100L + v);
                    intState.addValue(g, g * 100 + v);
                    bytesState.addValue(g, new BytesRef("v-" + g + "-" + v));
                }
                ValuesBooleanAggregator.combine(boolState, g, (g & 1) == 0);
            }
            var dict = bytesState.bytes.getBytesRefs();
            long[] limits = { 0L, 4096L, 16_384L, 64_000L };
            for (long limit : limits) {
                assertBreakerCleanOnSplit(limit, b -> longState.createPartitioningSplitter(b), numGroups, partitions);
                assertBreakerCleanOnSplit(limit, b -> intState.createPartitioningSplitter(b), numGroups, partitions);
                assertBreakerCleanOnSplit(limit, b -> bytesState.createPartitioningSplitter(b), numGroups, partitions);
                assertBreakerCleanOnSplit(limit, b -> boolState.createPartitioningSplitter(b), numGroups, partitions);
                assertEquals(1, dict.refCount());
            }
        }
    }

    public void testEstimatedStateBytesForPartitioningGrowsWithValues() {
        DriverContext ctx = driverContext();
        try (
            var longState = ValuesLongAggregator.initGrouping(ctx);
            var intState = ValuesIntAggregator.initGrouping(ctx);
            var bytesState = ValuesBytesRefAggregator.initGrouping(ctx);
            var boolState = ValuesBooleanAggregator.initGrouping(ctx.bigArrays())
        ) {
            long lBefore = ValuesLongAggregator.estimatedStateBytesForPartitioning(longState);
            long iBefore = ValuesIntAggregator.estimatedStateBytesForPartitioning(intState);
            long bBefore = ValuesBytesRefAggregator.estimatedStateBytesForPartitioning(bytesState);
            for (int v = 0; v < 2_000; v++) {
                longState.addValue(0, v);
                intState.addValue(0, v);
                bytesState.addValue(0, new BytesRef("value-" + v));
            }
            ValuesBooleanAggregator.combine(boolState, 128, true);

            assertThat(ValuesLongAggregator.estimatedStateBytesForPartitioning(longState), greaterThan(lBefore));
            assertThat(ValuesIntAggregator.estimatedStateBytesForPartitioning(intState), greaterThan(iBefore));
            assertThat(ValuesBytesRefAggregator.estimatedStateBytesForPartitioning(bytesState), greaterThan(bBefore));
            assertThat(ValuesBooleanAggregator.estimatedStateBytesForPartitioning(boolState), greaterThan(0L));
        }
    }

    private static PartitionedState splitState(
        CircuitBreaker breaker,
        GroupingAggregatorFunction.PartitionSplitter splitter,
        int numGroups,
        int[] partitions
    ) {
        try {
            driveSplit(splitter, numGroups, partitions);
            return splitter.finish();
        } finally {
            splitter.release(breaker);
        }
    }

    private static void mergeAllPartitions(
        CircuitBreaker breaker,
        GroupingAggregatorFunction target,
        int numGroups,
        int[] partitions,
        PartitionedState... sources
    ) {
        int[] dstIds = new int[numGroups];
        try {
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                int count = 0;
                for (int g = 0; g < numGroups; g++) {
                    if (partitions[g] == p) {
                        dstIds[count++] = g;
                    }
                }
                for (PartitionedState src : sources) {
                    if (count > 0) {
                        target.combinePartition(src, p, false, dstIds, count);
                    }
                    src.releasePartition(breaker, p);
                }
            }
        } finally {
            for (PartitionedState src : sources) {
                src.releaseAll(breaker);
            }
        }
    }

    private static void assertBreakerCleanOnSplit(
        long limit,
        Function<CircuitBreaker, GroupingAggregatorFunction.PartitionSplitter> factory,
        int numGroups,
        int[] partitions
    ) {
        CircuitBreaker breaker = trackingBreaker(limit);
        GroupingAggregatorFunction.PartitionSplitter splitter = null;
        PartitionedState state = null;
        try {
            splitter = factory.apply(breaker);
            driveSplit(splitter, numGroups, partitions);
            state = splitter.finish();
        } catch (CircuitBreakingException expected) {
            // Expected for tight limits
        } finally {
            if (splitter != null) {
                splitter.release(breaker);
            }
            if (state != null) {
                state.releaseAll(breaker);
            }
        }
        assertEquals("breaker bytes must return to 0 for limit=" + limit, 0L, breaker.getUsed());
    }

    public void testValuesNextLongRamBytesUsedIncludesCapacity() {
        try (ValuesNextLong next = new ValuesNextLong(blockFactory())) {
            next.add(0, 42);
            assertTrue(
                "expected retained hash memory > size * Long.BYTES, got " + next.ramBytesUsed(),
                next.ramBytesUsed() > next.size() * Long.BYTES
            );
        }
    }

    public void testDoubleAndFloatSignedZeroMergeOrderIndependent() {
        DriverContext ctx = driverContext();
        CircuitBreaker breaker = trackingBreaker(64L * 1024 * 1024);
        int numGroups = 1;
        int[] partitions = { 0 };

        // Double: merging [-0.0] before [1.0, -0.0, +0.0] must keep -0.0, +0.0, and 1.0.
        try (
            var gen0 = ValuesDoubleAggregator.initGrouping(ctx);
            var gen1 = ValuesDoubleAggregator.initGrouping(ctx);
            var merged = new ValuesDoubleGroupingAggregatorFunction(List.of(0), ctx)
        ) {
            gen0.addValue(0, -0.0d);
            gen1.addValue(0, 1.0d);
            gen1.addValue(0, -0.0d);
            gen1.addValue(0, +0.0d);
            PartitionedState s0 = splitState(breaker, gen0.createPartitioningSplitter(breaker), numGroups, partitions);
            PartitionedState s1 = splitState(breaker, gen1.createPartitioningSplitter(breaker), numGroups, partitions);
            mergeAllPartitions(breaker, merged, numGroups, partitions, s0, s1);
            assertEquals(0L, breaker.getUsed());
            Set<Long> actualBits = new HashSet<>();
            for (Object v : readGroups(ctx, merged, numGroups).get(0)) {
                actualBits.add(Double.doubleToRawLongBits((Double) v));
            }
            assertEquals(
                Set.of(Double.doubleToRawLongBits(-0.0d), Double.doubleToRawLongBits(+0.0d), Double.doubleToRawLongBits(1.0d)),
                actualBits
            );
        }

        // Float: merging [-0.0f] before [1.0f, -0.0f, +0.0f] must keep -0.0f, +0.0f, and 1.0f.
        try (
            var gen0 = ValuesFloatAggregator.initGrouping(ctx);
            var gen1 = ValuesFloatAggregator.initGrouping(ctx);
            var merged = new ValuesFloatGroupingAggregatorFunction(List.of(0), ctx)
        ) {
            gen0.addValue(0, -0.0f);
            gen1.addValue(0, 1.0f);
            gen1.addValue(0, -0.0f);
            gen1.addValue(0, +0.0f);
            PartitionedState s0 = splitState(breaker, gen0.createPartitioningSplitter(breaker), numGroups, partitions);
            PartitionedState s1 = splitState(breaker, gen1.createPartitioningSplitter(breaker), numGroups, partitions);
            mergeAllPartitions(breaker, merged, numGroups, partitions, s0, s1);
            assertEquals(0L, breaker.getUsed());
            Set<Integer> actualBits = new HashSet<>();
            for (Object v : readGroups(ctx, merged, numGroups).get(0)) {
                actualBits.add(Float.floatToRawIntBits((Float) v));
            }
            assertEquals(Set.of(Float.floatToRawIntBits(-0.0f), Float.floatToRawIntBits(+0.0f), Float.floatToRawIntBits(1.0f)), actualBits);
        }
    }

    public void testIntAndLongSplitExceedsWriteBatchWithEmptyAndMultivaluedGroups() {
        DriverContext ctx = driverContext();
        CircuitBreaker breaker = trackingBreaker(64L * 1024 * 1024);
        int numGroups = PARTITION_WRITE_BATCH + 10;
        int[] partitions = new int[numGroups]; // All groups routed to partition 0 -> crosses PARTITION_WRITE_BATCH boundary.
        int b = PARTITION_WRITE_BATCH;

        // Int round-trip
        Map<Integer, Set<Object>> expectedInt = new HashMap<>();
        try (
            var gen0 = ValuesIntAggregator.initGrouping(ctx);
            var gen1 = ValuesIntAggregator.initGrouping(ctx);
            var merged = new ValuesIntGroupingAggregatorFunction(List.of(0), ctx)
        ) {
            for (int g = 0; g < numGroups; g++) {
                Set<Object> exp = new HashSet<>();
                expectedInt.put(g, exp);
                if (g % 11 == 0 || g == b) {
                    continue; // Empty group including exactly at batch boundary
                }
                if (g == b - 1 || g == b + 1 || g % 7 == 0) {
                    int v1 = g * 10 + 1;
                    int v2 = g * 10 + 2;
                    int v3 = g * 10 + 3;
                    gen0.addValue(g, v1);
                    gen0.addValue(g, v2);
                    gen1.addValue(g, v2);
                    gen1.addValue(g, v3);
                    exp.add(v1);
                    exp.add(v2);
                    exp.add(v3);
                } else {
                    int v = g * 3;
                    gen0.addValue(g, v);
                    exp.add(v);
                }
            }
            PartitionedState s0 = splitState(breaker, gen0.createPartitioningSplitter(breaker), numGroups, partitions);
            PartitionedState s1 = splitState(breaker, gen1.createPartitioningSplitter(breaker), numGroups, partitions);
            mergeAllPartitions(breaker, merged, numGroups, partitions, s0, s1);
            assertEquals(0L, breaker.getUsed());
            assertEquals(expectedInt, readGroups(ctx, merged, numGroups));
        }

        // Long round-trip
        Map<Integer, Set<Object>> expectedLong = new HashMap<>();
        try (
            var gen0 = ValuesLongAggregator.initGrouping(ctx);
            var gen1 = ValuesLongAggregator.initGrouping(ctx);
            var merged = new ValuesLongGroupingAggregatorFunction(List.of(0), ctx)
        ) {
            for (int g = 0; g < numGroups; g++) {
                Set<Object> exp = new HashSet<>();
                expectedLong.put(g, exp);
                if (g % 13 == 0 || g == b) {
                    continue; // Empty group including exactly at batch boundary
                }
                if (g == b - 1 || g == b + 1 || g % 5 == 0) {
                    long v1 = g * 100L + 1L;
                    long v2 = g * 100L + 2L;
                    long v3 = Long.MIN_VALUE + g;
                    gen0.addValue(g, v1);
                    gen0.addValue(g, v2);
                    gen1.addValue(g, v2);
                    gen1.addValue(g, v3);
                    exp.add(v1);
                    exp.add(v2);
                    exp.add(v3);
                } else {
                    long v = g * 7L;
                    gen1.addValue(g, v);
                    exp.add(v);
                }
            }
            PartitionedState s0 = splitState(breaker, gen0.createPartitioningSplitter(breaker), numGroups, partitions);
            PartitionedState s1 = splitState(breaker, gen1.createPartitioningSplitter(breaker), numGroups, partitions);
            mergeAllPartitions(breaker, merged, numGroups, partitions, s0, s1);
            assertEquals(0L, breaker.getUsed());
            assertEquals(expectedLong, readGroups(ctx, merged, numGroups));
        }
    }

    private DriverContext driverContext() {
        var bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(64)).withCircuitBreaking();
        return new DriverContext(bigArrays, blockFactory(), null);
    }
}
