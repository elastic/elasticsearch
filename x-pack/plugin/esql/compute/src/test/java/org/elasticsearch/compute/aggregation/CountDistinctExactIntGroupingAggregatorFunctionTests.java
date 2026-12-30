/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.LongIntBlockSourceOperator;
import org.elasticsearch.core.Tuple;

import java.util.List;
import java.util.stream.LongStream;

import static org.hamcrest.Matchers.equalTo;

public class CountDistinctExactIntGroupingAggregatorFunctionTests extends PartitionedGroupingAggregatorFunctionTestCase {
    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return new CountDistinctExactIntAggregatorFunctionSupplier();
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "count_distinct_exact of ints";
    }

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        return new LongIntBlockSourceOperator(
            blockFactory,
            LongStream.range(0, size).mapToObj(l -> Tuple.tuple(randomLongBetween(0, 100), randomInt()))
        );
    }

    @Override
    public void assertSimpleGroup(List<Page> input, Block result, int position, Long group) {
        long expected = input.stream().flatMapToInt(p -> allInts(p, group)).distinct().count();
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
     * Verifies partial-batch flushing, reordered selected-subset emission, {@code equals}/{@code hashCode}
     * parity vs builder-built {@link IntBlock}, and breaker release to 0 on close.
     */
    public void testPartialBatchSelectedSubsetAndArrayBlockParity() {
        MockBigArrays mock = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(64));
        BigArrays bigArrays = mock.withCircuitBreaking();
        CircuitBreaker breaker = mock.breakerService().getBreaker(CircuitBreaker.REQUEST);
        BlockFactory bf = new BlockFactory(breaker, bigArrays);
        DriverContext ctx = new DriverContext(bigArrays, bf, null);

        CountDistinctExactIntAggregator.GroupingState state = CountDistinctExactIntAggregator.initGrouping(ctx);
        try {
            CountDistinctExactIntAggregator.combine(state, 1, 99);
            CountDistinctExactIntAggregator.combine(state, 2, 10);
            CountDistinctExactIntAggregator.combine(state, 2, 20);
            CountDistinctExactIntAggregator.combine(state, 2, 20);
            CountDistinctExactIntAggregator.combine(state, 4, -5);
            CountDistinctExactIntAggregator.combine(state, 4, 5);

            assertTrue(
                "estimatedStateBytesForPartitioning must be positive",
                CountDistinctExactIntAggregator.estimatedStateBytesForPartitioning(state) > 0L
            );

            try (
                IntVector.FixedBuilder selBuilder = bf.newIntVectorFixedBuilder(3);
                IntBlock.Builder expectedBuilder = bf.newIntBlockBuilder(3)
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
                    try (IntBlock actual = (IntBlock) out[0]) {
                        expectedBuilder.beginPositionEntry();
                        expectedBuilder.appendInt(-5);
                        expectedBuilder.appendInt(5);
                        expectedBuilder.endPositionEntry();
                        expectedBuilder.appendNull();
                        expectedBuilder.beginPositionEntry();
                        expectedBuilder.appendInt(10);
                        expectedBuilder.appendInt(20);
                        expectedBuilder.endPositionEntry();
                        try (IntBlock expected = expectedBuilder.build()) {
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
                try (IntVector all = selAll.build(); Block counts = CountDistinctExactIntAggregator.evaluateFinal(state, all, evalCtx)) {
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
