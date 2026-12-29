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
}
