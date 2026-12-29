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
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.LongBytesRefTupleBlockSourceOperator;
import org.elasticsearch.core.Tuple;

import java.util.Arrays;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.test.ListMatcher.matchesList;
import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class ValuesBytesRefGroupingAggregatorFunctionTests extends GroupingAggregatorFunctionTestCase {
    final boolean ordinals = randomBoolean();
    final boolean withNulls = randomBoolean();

    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return new ValuesBytesRefAggregatorFunctionSupplier();
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "values of bytes";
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
        Object[] values = input.stream().flatMap(p -> allBytesRefs(p, group)).collect(Collectors.toSet()).toArray(Object[]::new);
        Object resultValue = BlockUtils.toJavaObject(result, position);
        switch (values.length) {
            case 0 -> assertThat(resultValue, nullValue());
            case 1 -> assertThat(resultValue, equalTo(values[0]));
            default -> {
                TreeSet<Object> set = new TreeSet<>();
                if (resultValue instanceof List<?> l) {
                    set.addAll(l);
                } else {
                    set.add(resultValue);
                }
                if (false == set.containsAll(Arrays.asList(values))) {
                    assertMap(set.stream().toList(), matchesList(Arrays.asList(values)));
                }
            }
        }
    }

    /**
     * Proves that an {@link ArithmeticException} from the checked ordinal-output estimate
     * happens before {@code dictArray.incRef()}, leaving no leaked dictionary reference.
     */
    public void testOrdinalOutputOverflowDoesNotLeakDictRef() {
        DriverContext ctx = driverContext();
        ValuesBytesRefAggregator.GroupingState state = ValuesBytesRefAggregator.initGrouping(ctx);
        try (IntVector.FixedBuilder selectedBuilder = ctx.blockFactory().newIntVectorFixedBuilder(1)) {
            ValuesBytesRefAggregator.combine(state, 0, new BytesRef("a"));
            selectedBuilder.appendInt(0, 0);
            int refCountBefore = state.bytes.getBytesRefs().refCount();
            try (IntVector selected = selectedBuilder.build()) {
                expectThrows(
                    ArithmeticException.class,
                    () -> state.buildOrdinalOutputBlock(ctx.blockFactory(), selected, null, Integer.MAX_VALUE, 1L)
                );
            }
            assertEquals("dictArray refCount must not change on overflow", refCountBefore, state.bytes.getBytesRefs().refCount());
        } finally {
            state.close();
        }
    }
}
