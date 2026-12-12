/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.MixHash64;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.operator.blocksource.LongBytesRefTupleBlockSourceOperator;
import org.elasticsearch.core.Tuple;

import java.util.List;

import static org.hamcrest.Matchers.equalTo;

public class CountDistinctV2BytesRefGroupingAggregatorFunctionTests extends CountDistinctBytesRefGroupingAggregatorFunctionTests {
    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return new CountDistinctV2BytesRefAggregatorFunctionSupplier(CountDistinctTestUtils.PRECISION);
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "count_distinct_v2 of bytes";
    }

    @Override
    protected void assertSimpleGroup(List<Page> input, Block result, int position, Long group) {
        CountDistinctTestUtils.assertCount(
            ((LongBlock) result).getLong(position),
            input.stream().flatMap(p -> allBytesRefs(p, group)).distinct().mapToLong(v -> CountDistinctTestUtils.hash(MixHash64.hash64(v)))
        );
    }

    /** {@code "534"} and {@code "637"} share the top 25 bits of their hash. */
    @Override
    public void testHashCollisionInSmallGroup() {
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        runner.input(
            new LongBytesRefTupleBlockSourceOperator(
                runner.blockFactory(),
                List.of(Tuple.tuple(0L, new BytesRef("534")), Tuple.tuple(0L, new BytesRef("637")))
            )
        );
        List<Page> results = runner.run(simple());
        assertSimpleOutput(runner.deepCopy(), results);
        assertThat(((LongBlock) results.getFirst().getBlock(1)).getLong(0), equalTo(1L));
    }
}
