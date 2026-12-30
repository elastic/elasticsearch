/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.TupleLongLongBlockSourceOperator;
import org.elasticsearch.core.Tuple;

import java.util.List;
import java.util.stream.LongStream;

import static org.hamcrest.Matchers.equalTo;

public class CountDistinctExactLongGroupingAggregatorFunctionTests extends PartitionedGroupingAggregatorFunctionTestCase {
    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return new CountDistinctExactLongAggregatorFunctionSupplier();
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "count_distinct_exact of longs";
    }

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        return new TupleLongLongBlockSourceOperator(
            blockFactory,
            LongStream.range(0, size).mapToObj(l -> Tuple.tuple(randomLongBetween(0, 4), randomLong()))
        );
    }

    @Override
    public void assertSimpleGroup(List<Page> input, Block result, int position, Long group) {
        long expected = input.stream().flatMapToLong(p -> allLongs(p, group)).distinct().count();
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
     * Proves final evaluation emits counts directly in O(selected groups) memory instead of materializing
     * per-group multivalue blocks. With a 64 KiB breaker scoped strictly to {@code evaluateFinal},
     * {@code CountDistinctExactLongAggregator} succeeds while {@code ValuesLongAggregator} trips
     * {@link CircuitBreakingException} on the same 2 groups x 100k distinct longs.
     */
    public void testFinalEvaluateDoesNotMaterializeMultivalueBlock() {
        final int valuesPerGroup = 100_000;
        final int numGroups = 2;
        final long evalBudgetBytes = 64L * 1024;

        try (
            Block exactResult = evaluateWithScopedFinalBudget(
                new CountDistinctExactLongAggregatorFunctionSupplier(),
                numGroups,
                valuesPerGroup,
                evalBudgetBytes
            )
        ) {
            assertThat(exactResult.getPositionCount(), equalTo(numGroups));
            for (int g = 0; g < numGroups; g++) {
                assertThat(BlockUtils.toJavaObject(exactResult, g), equalTo((long) valuesPerGroup));
            }
        }

        // Discriminating control: ValuesLongAggregator materializes 200k longs during evaluateFinal.
        expectThrows(
            CircuitBreakingException.class,
            () -> evaluateWithScopedFinalBudget(new ValuesLongAggregatorFunctionSupplier(), numGroups, valuesPerGroup, evalBudgetBytes)
        );
    }

    private Block evaluateWithScopedFinalBudget(
        AggregatorFunctionSupplier supplier,
        int numGroups,
        int valuesPerGroup,
        long evalBudgetBytes
    ) {
        DriverContext buildCtx = driverContext();
        MockBigArrays mockEvalBigArrays = new MockBigArrays(
            PageCacheRecycler.NON_RECYCLING_INSTANCE,
            ByteSizeValue.ofBytes(evalBudgetBytes)
        );
        BigArrays evalBigArrays = mockEvalBigArrays.withCircuitBreaking();
        CircuitBreaker evalBreaker = mockEvalBigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        DriverContext evalCtx = new DriverContext(evalBigArrays, new BlockFactory(evalBreaker, evalBigArrays), null);
        SeenGroupIds seen = new SeenGroupIds.Range(0, numGroups);
        try (
            GroupingAggregatorFunction agg = supplier.groupingAggregator(buildCtx, List.of(0));
            IntVector.FixedBuilder selectedBuilder = buildCtx.blockFactory().newIntVectorFixedBuilder(numGroups)
        ) {
            for (int g = 0; g < numGroups; g++) {
                selectedBuilder.appendInt(g, g);
            }
            for (int g = 0; g < numGroups; g++) {
                int batchSize = 4096;
                for (int base = 0; base < valuesPerGroup; base += batchSize) {
                    int count = Math.min(batchSize, valuesPerGroup - base);
                    try (
                        IntVector.FixedBuilder groupBuilder = buildCtx.blockFactory().newIntVectorFixedBuilder(count);
                        LongBlock.Builder valBuilder = buildCtx.blockFactory().newLongBlockBuilder(count)
                    ) {
                        for (int i = 0; i < count; i++) {
                            groupBuilder.appendInt(i, g);
                            valBuilder.appendLong((long) g * valuesPerGroup + base + i);
                        }
                        try (
                            IntVector groupIds = groupBuilder.build();
                            Page page = new Page(valBuilder.build());
                            GroupingAggregatorFunction.AddInput addInput = agg.prepareProcessRawInputPage(seen, page)
                        ) {
                            addInput.add(0, groupIds);
                        }
                    }
                }
            }
            try (
                IntVector selected = selectedBuilder.build();
                GroupingAggregatorEvaluationContext evalContext = new GroupingAggregatorEvaluationContext(evalCtx);
                GroupingAggregatorFunction.PreparedForEvaluation prepared = agg.prepareEvaluateFinal(selected, evalContext)
            ) {
                Block[] out = new Block[1];
                prepared.evaluate(out, 0, selected);
                return out[0];
            }
        }
    }

    /**
     * Verifies Fix 2 array-backed intermediate emission matches builder-built layout invariants
     * across unseen/null-only, single-valued, and multi-valued groups, and returns breaker usage to 0 on close.
     */
    public void testIntermediateArrayBlockNullSlotParityAndFlush() {
        MockBigArrays mock = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(64));
        BigArrays bigArrays = mock.withCircuitBreaking();
        CircuitBreaker breaker = mock.breakerService().getBreaker(CircuitBreaker.REQUEST);
        BlockFactory bf = new BlockFactory(breaker, bigArrays);
        DriverContext ctx = new DriverContext(bigArrays, bf, null);
        SeenGroupIds seen = new SeenGroupIds.Range(0, 4);

        try (
            GroupingAggregatorFunction agg = new CountDistinctExactLongAggregatorFunctionSupplier().groupingAggregator(ctx, List.of(0));
            IntVector.FixedBuilder selBuilder = bf.newIntVectorFixedBuilder(4)
        ) {
            // group 0: unseen (null in intermediate); group 1: single value; group 2: multi-value w/ intra-batch dupes; group 3:
            // >BATCH_SIZE
            int rows = 602;
            try (
                IntVector.FixedBuilder gBuilder = bf.newIntVectorFixedBuilder(rows);
                LongBlock.Builder vBuilder = bf.newLongBlockBuilder(rows)
            ) {
                int idx = 0;
                gBuilder.appendInt(idx, 1);
                vBuilder.appendLong(42L);
                idx++;
                gBuilder.appendInt(idx, 2);
                vBuilder.appendLong(10L);
                idx++;
                gBuilder.appendInt(idx, 2);
                vBuilder.appendLong(20L);
                idx++;
                gBuilder.appendInt(idx, 2);
                vBuilder.appendLong(20L);
                idx++;
                gBuilder.appendInt(idx, 2);
                vBuilder.appendLong(30L);
                idx++;
                while (idx < rows) {
                    gBuilder.appendInt(idx, 3);
                    vBuilder.appendLong(idx % 550);
                    idx++;
                }
                try (
                    IntVector groupIds = gBuilder.build();
                    Page page = new Page(vBuilder.build());
                    GroupingAggregatorFunction.AddInput addInput = agg.prepareProcessRawInputPage(seen, page)
                ) {
                    addInput.add(0, groupIds);
                }
            }
            for (int g = 0; g < 4; g++) {
                selBuilder.appendInt(g, g);
            }
            try (
                IntVector selected = selBuilder.build();
                GroupingAggregatorEvaluationContext evalCtx = new GroupingAggregatorEvaluationContext(ctx);
                GroupingAggregatorFunction.PreparedForEvaluation prep = agg.prepareEvaluateIntermediate(selected, evalCtx);
                LongBlock.Builder expectedBuilder = bf.newLongBlockBuilder(4)
            ) {
                Block[] out = new Block[1];
                prep.evaluate(out, 0, selected);
                try (LongBlock actual = (LongBlock) out[0]) {
                    assertThat(actual.getPositionCount(), equalTo(4));
                    assertTrue(actual.isNull(0));
                    assertThat(actual.getValueCount(0), equalTo(0));
                    assertThat(actual.getFirstValueIndex(1), equalTo(1));
                    assertFalse(actual.isNull(1));
                    assertThat(actual.getValueCount(1), equalTo(1));
                    assertThat(actual.getLong(actual.getFirstValueIndex(1)), equalTo(42L));
                    assertFalse(actual.isNull(2));
                    assertThat(actual.getValueCount(2), equalTo(3));
                    assertFalse(actual.isNull(3));
                    assertThat(actual.getValueCount(3), equalTo(550));

                    // Build equivalent block via builder for exact slot-layout parity.
                    expectedBuilder.appendNull();
                    expectedBuilder.appendLong(42L);
                    expectedBuilder.beginPositionEntry();
                    expectedBuilder.appendLong(10L);
                    expectedBuilder.appendLong(20L);
                    expectedBuilder.appendLong(30L);
                    expectedBuilder.endPositionEntry();
                    expectedBuilder.beginPositionEntry();
                    for (int i = actual.getFirstValueIndex(3); i < actual.getFirstValueIndex(3) + actual.getValueCount(3); i++) {
                        expectedBuilder.appendLong(actual.getLong(i));
                    }
                    expectedBuilder.endPositionEntry();
                    try (LongBlock expected = expectedBuilder.build()) {
                        for (int p = 0; p < 4; p++) {
                            assertThat("isNull[" + p + "]", actual.isNull(p), equalTo(expected.isNull(p)));
                            assertThat("fvi[" + p + "]", actual.getFirstValueIndex(p), equalTo(expected.getFirstValueIndex(p)));
                            assertThat("count[" + p + "]", actual.getValueCount(p), equalTo(expected.getValueCount(p)));
                        }
                        assertTrue("actual.equals(expected)", actual.equals(expected));
                        assertTrue("expected.equals(actual)", expected.equals(actual));
                        assertThat("hashCode parity", actual.hashCode(), equalTo(expected.hashCode()));
                    }
                }
            }
            // Final evaluation after intermediate emit must still reflect exact flushed counts.
            try (
                IntVector.FixedBuilder selBuilder2 = bf.newIntVectorFixedBuilder(4);
                GroupingAggregatorEvaluationContext evalCtx = new GroupingAggregatorEvaluationContext(ctx)
            ) {
                for (int g = 0; g < 4; g++) {
                    selBuilder2.appendInt(g, g);
                }
                try (
                    IntVector selected2 = selBuilder2.build();
                    GroupingAggregatorFunction.PreparedForEvaluation prep = agg.prepareEvaluateFinal(selected2, evalCtx)
                ) {
                    Block[] out = new Block[1];
                    prep.evaluate(out, 0, selected2);
                    try (Block counts = out[0]) {
                        assertThat(BlockUtils.toJavaObject(counts, 0), equalTo(0L));
                        assertThat(BlockUtils.toJavaObject(counts, 1), equalTo(1L));
                        assertThat(BlockUtils.toJavaObject(counts, 2), equalTo(3L));
                        assertThat(BlockUtils.toJavaObject(counts, 3), equalTo(550L));
                    }
                }
            }
        }
        assertThat("breaker bytes must return to 0 after close", breaker.getUsed(), equalTo(0L));
    }

    /**
     * Verifies partial-batch flushing, reordered selected-subset emission, {@code equals}/{@code hashCode}
     * parity vs builder-built {@link LongBlock}, and partition-size estimation including charged batch scratch.
     */
    public void testPartialBatchSelectedSubsetAndSizeEstimate() {
        MockBigArrays mock = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(64));
        BigArrays bigArrays = mock.withCircuitBreaking();
        CircuitBreaker breaker = mock.breakerService().getBreaker(CircuitBreaker.REQUEST);
        BlockFactory bf = new BlockFactory(breaker, bigArrays);
        DriverContext ctx = new DriverContext(bigArrays, bf, null);

        CountDistinctExactLongAggregator.GroupingState state = CountDistinctExactLongAggregator.initGrouping(ctx);
        try {
            // Leave values unflushed in the partial batch (< BATCH_SIZE=512).
            CountDistinctExactLongAggregator.combine(state, 1, 100L);
            CountDistinctExactLongAggregator.combine(state, 2, 10L);
            CountDistinctExactLongAggregator.combine(state, 2, 20L);
            CountDistinctExactLongAggregator.combine(state, 2, 20L);
            CountDistinctExactLongAggregator.combine(state, 4, 7L);
            CountDistinctExactLongAggregator.combine(state, 4, 9L);

            long est = CountDistinctExactLongAggregator.estimatedStateBytesForPartitioning(state);
            assertTrue(
                "estimatedStateBytesForPartitioning must cover charged state including batch scratch: est="
                    + est
                    + " used="
                    + breaker.getUsed(),
                est >= breaker.getUsed()
            );

            // Emit a reordered subset [4, 0, 2] skipping groups 1 and 3.
            try (
                IntVector.FixedBuilder selBuilder = bf.newIntVectorFixedBuilder(3);
                LongBlock.Builder expectedBuilder = bf.newLongBlockBuilder(3)
            ) {
                selBuilder.appendInt(0, 4);
                selBuilder.appendInt(1, 0);
                selBuilder.appendInt(2, 2);
                try (
                    IntVector selected = selBuilder.build();
                    GroupingAggregatorFunction.PreparedForEvaluation prep = state.prepareForEmitting(bf, selected)
                ) {
                    Block[] out = new Block[1];
                    prep.evaluate(out, 0, selected);
                    try (LongBlock actual = (LongBlock) out[0]) {
                        expectedBuilder.beginPositionEntry();
                        expectedBuilder.appendLong(7L);
                        expectedBuilder.appendLong(9L);
                        expectedBuilder.endPositionEntry();
                        expectedBuilder.appendNull();
                        expectedBuilder.beginPositionEntry();
                        expectedBuilder.appendLong(10L);
                        expectedBuilder.appendLong(20L);
                        expectedBuilder.endPositionEntry();
                        try (LongBlock expected = expectedBuilder.build()) {
                            assertTrue(actual.equals(expected));
                            assertTrue(expected.equals(actual));
                            assertThat(actual.hashCode(), equalTo(expected.hashCode()));
                        }
                    }
                }
            }

            try (
                IntVector.FixedBuilder selAll = bf.newIntVectorFixedBuilder(5);
                GroupingAggregatorEvaluationContext evalCtx = new GroupingAggregatorEvaluationContext(ctx)
            ) {
                for (int i = 0; i < 5; i++) {
                    selAll.appendInt(i, i);
                }
                try (IntVector all = selAll.build(); Block counts = CountDistinctExactLongAggregator.evaluateFinal(state, all, evalCtx)) {
                    assertThat(BlockUtils.toJavaObject(counts, 0), equalTo(0L));
                    assertThat(BlockUtils.toJavaObject(counts, 1), equalTo(1L));
                    assertThat(BlockUtils.toJavaObject(counts, 2), equalTo(2L));
                    assertThat(BlockUtils.toJavaObject(counts, 3), equalTo(0L));
                    assertThat(BlockUtils.toJavaObject(counts, 4), equalTo(2L));
                }
            }
        } finally {
            state.close();
        }
        assertThat("breaker bytes must return to 0 after close", breaker.getUsed(), equalTo(0L));
    }
}
