/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.bytes.MixHash64;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;

import java.util.List;

public class CountDistinctV2BytesRefAggregatorFunctionTests extends CountDistinctBytesRefAggregatorFunctionTests {
    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return new CountDistinctV2BytesRefAggregatorFunctionSupplier(CountDistinctTestUtils.PRECISION);
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "count_distinct_v2 of bytes";
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, Block result) {
        CountDistinctTestUtils.assertCount(
            ((LongBlock) result).getLong(0),
            input.stream()
                .flatMap(p -> allBytesRefs(p.getBlock(0)))
                .distinct()
                .mapToLong(v -> CountDistinctTestUtils.hash(MixHash64.hash64(v)))
        );
    }
}
