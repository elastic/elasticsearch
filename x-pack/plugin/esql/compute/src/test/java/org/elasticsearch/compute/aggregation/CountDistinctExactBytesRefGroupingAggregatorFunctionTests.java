/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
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
}
