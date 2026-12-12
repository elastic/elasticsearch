/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

public class CountDistinctV2DoubleGroupingAggregatorFunctionTests extends CountDistinctDoubleGroupingAggregatorFunctionTests {
    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return new CountDistinctV2DoubleAggregatorFunctionSupplier(CountDistinctTestUtils.PRECISION);
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "count_distinct_v2 of doubles";
    }
}
