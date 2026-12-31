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
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.LongBytesRefTupleBlockSourceOperator;
import org.elasticsearch.core.Tuple;

import java.util.List;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;

public class CountDistinctExactBytesRefGroupingAggregatorFunctionTests extends PartitionedGroupingAggregatorFunctionTestCase {
    private final boolean ordinals = randomBoolean();
    private final boolean withNulls = randomBoolean();

    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return new CountDistinctExactBytesRefAggregatorFunctionSupplier();
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "count_distinct_exact of bytes";
    }

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        return new LongBytesRefTupleBlockSourceOperator(blockFactory, IntStream.range(0, size).mapToObj(l -> {
            long groupId = randomLongBetween(0, 100);
            if (withNulls && randomBoolean()) {
                return Tuple.tuple(groupId, null);
            }
            if (ordinals && randomBoolean()) {
                return Tuple.tuple(groupId, new BytesRef("v" + between(1, 5)));
            }
            return Tuple.tuple(groupId, new BytesRef(randomAlphaOfLengthBetween(0, 100)));
        }));
    }

    @Override
    public void assertSimpleGroup(List<Page> input, Block result, int position, Long group) {
        long expected = input.stream().flatMap(p -> allBytesRefs(p, group)).distinct().count();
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
     * Proves that an {@link ArithmeticException} from the checked ordinal-output estimate
     * happens before {@code dictArray.incRef()}, leaving no leaked dictionary reference.
     */
    public void testOrdinalOutputOverflowDoesNotLeakDictRef() {
        DriverContext ctx = driverContext();
        CountDistinctExactBytesRefAggregator.GroupingState state = CountDistinctExactBytesRefAggregator.initGrouping(ctx);
        try (IntVector.FixedBuilder selectedBuilder = ctx.blockFactory().newIntVectorFixedBuilder(1)) {
            CountDistinctExactBytesRefAggregator.combine(state, 0, new BytesRef("a"));
            selectedBuilder.appendInt(0, 0);
            int refCountBefore = state.dictArray().refCount();
            try (IntVector selected = selectedBuilder.build()) {
                expectThrows(
                    ArithmeticException.class,
                    () -> state.buildOrdinalOutputBlock(ctx.blockFactory(), selected, null, Integer.MAX_VALUE, 1L)
                );
            }
            assertEquals("dictArray refCount must not change on overflow", refCountBefore, state.dictArray().refCount());
        } finally {
            state.close();
        }
    }

    /**
     * Verifies partial-batch flushing, reordered selected-subset ordinal emission, {@code equals}/{@code hashCode}
     * parity vs builder-built {@link BytesRefBlock}, dictionary reference ownership across {@code state.close()},
     * and breaker rollback if {@code buildOrdinalOutputBlock} trips the breaker.
     */
    public void testPartialBatchSelectedSubsetAndOrdinalOwnership() {
        MockBigArrays mock = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(64));
        BigArrays bigArrays = mock.withCircuitBreaking();
        CircuitBreaker breaker = mock.breakerService().getBreaker(CircuitBreaker.REQUEST);
        BlockFactory bf = new BlockFactory(breaker, bigArrays);
        DriverContext ctx = new DriverContext(bigArrays, bf, null);

        CountDistinctExactBytesRefAggregator.GroupingState state = CountDistinctExactBytesRefAggregator.initGrouping(ctx);
        Block emitted = null;
        try {
            // Populate enough groups sharing 3 distinct strings so OrdinalBytesRefBlock.isDense() holds.
            CountDistinctExactBytesRefAggregator.combine(state, 1, new BytesRef("alpha"));
            CountDistinctExactBytesRefAggregator.combine(state, 2, new BytesRef("alpha"));
            CountDistinctExactBytesRefAggregator.combine(state, 2, new BytesRef("beta"));
            CountDistinctExactBytesRefAggregator.combine(state, 2, new BytesRef("beta"));
            CountDistinctExactBytesRefAggregator.combine(state, 4, new BytesRef("gamma"));
            CountDistinctExactBytesRefAggregator.combine(state, 4, new BytesRef("alpha"));
            for (int g = 5; g < 12; g++) {
                CountDistinctExactBytesRefAggregator.combine(state, g, new BytesRef("alpha"));
            }

            assertTrue(
                "estimatedStateBytesForPartitioning must be positive",
                CountDistinctExactBytesRefAggregator.estimatedStateBytesForPartitioning(state) > 0L
            );

            try (IntVector.FixedBuilder selBuilder = bf.newIntVectorFixedBuilder(3)) {
                selBuilder.appendInt(0, 4);
                selBuilder.appendInt(1, 0);
                selBuilder.appendInt(2, 2);
                try (
                    IntVector selected = selBuilder.build();
                    GroupingAggregatorFunction.PreparedForEvaluation prep = state.prepareForEmitting(bf, selected)
                ) {
                    Block[] out = new Block[1];
                    prep.evaluate(out, 0, selected);
                    emitted = out[0];
                }
            }
            assertTrue("expected OrdinalBytesRefBlock for dense emit", emitted instanceof OrdinalBytesRefBlock);
            // Close the state before reading the emitted block to prove dictionary ownership transferred cleanly.
            state.close();
            state = null;

            try (BytesRefBlock.Builder expectedBuilder = bf.newBytesRefBlockBuilder(3)) {
                expectedBuilder.beginPositionEntry();
                expectedBuilder.appendBytesRef(new BytesRef("gamma"));
                expectedBuilder.appendBytesRef(new BytesRef("alpha"));
                expectedBuilder.endPositionEntry();
                expectedBuilder.appendNull();
                expectedBuilder.beginPositionEntry();
                expectedBuilder.appendBytesRef(new BytesRef("alpha"));
                expectedBuilder.appendBytesRef(new BytesRef("beta"));
                expectedBuilder.endPositionEntry();
                try (BytesRefBlock expected = expectedBuilder.build()) {
                    assertTrue(emitted.equals(expected));
                    assertTrue(expected.equals(emitted));
                    assertThat(emitted.hashCode(), equalTo(expected.hashCode()));
                }
            }
        } finally {
            if (emitted != null) {
                emitted.close();
            }
            if (state != null) {
                state.close();
            }
        }
        assertThat("breaker bytes must return to 0 after close", breaker.getUsed(), equalTo(0L));
    }

    /**
     * Proves that a {@link CircuitBreakingException} during ordinal output pre-charging rolls back
     * cleanly without leaking {@code dictArray} references or breaker bytes.
     */
    public void testOrdinalOutputBreakerFailureDoesNotLeakDictRefOrBytes() {
        MockBigArrays mock = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(64));
        BigArrays bigArrays = mock.withCircuitBreaking();
        CircuitBreaker breaker = mock.breakerService().getBreaker(CircuitBreaker.REQUEST);
        BlockFactory bf = new BlockFactory(breaker, bigArrays);
        DriverContext ctx = new DriverContext(bigArrays, bf, null);

        CountDistinctExactBytesRefAggregator.GroupingState state = CountDistinctExactBytesRefAggregator.initGrouping(ctx);
        try {
            // Single value per group keeps nextValues empty so prepareForEmitting allocates 0 bytes on tinyBf
            // and buildOrdinalOutputBlock deterministically hits adjustBreaker(preAdjusted).
            CountDistinctExactBytesRefAggregator.combine(state, 0, new BytesRef("a"));
            for (int g = 1; g < 12; g++) {
                CountDistinctExactBytesRefAggregator.combine(state, g, new BytesRef("a"));
            }
            int refCountBefore = state.dictArray().refCount();
            long usedBefore = breaker.getUsed();
            MockBigArrays tinyMock = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofBytes(1));
            CircuitBreaker tinyBreaker = tinyMock.breakerService().getBreaker(CircuitBreaker.REQUEST);
            BlockFactory tinyBf = new BlockFactory(tinyBreaker, tinyMock.withCircuitBreaking());
            try (IntVector.FixedBuilder selBuilder = bf.newIntVectorFixedBuilder(1)) {
                selBuilder.appendInt(0, 0);
                try (
                    IntVector selected = selBuilder.build();
                    GroupingAggregatorFunction.PreparedForEvaluation prep = state.prepareForEmitting(tinyBf, selected)
                ) {
                    Block[] out = new Block[1];
                    expectThrows(CircuitBreakingException.class, () -> prep.evaluate(out, 0, selected));
                }
            }
            assertEquals("dictArray refCount must not change on breaker failure", refCountBefore, state.dictArray().refCount());
            assertEquals("tinyBreaker bytes must return to 0 on failure", 0L, tinyBreaker.getUsed());
            assertEquals("state breaker bytes must be unchanged", usedBefore, breaker.getUsed());
        } finally {
            state.close();
        }
        assertThat("breaker bytes must return to 0 after close", breaker.getUsed(), equalTo(0L));
    }
}
