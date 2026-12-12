// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License
// 2.0; you may not use this file except in compliance with the Elastic License
// 2.0.
package org.elasticsearch.compute.aggregation;

import java.lang.Integer;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import org.elasticsearch.compute.operator.DriverContext;

/**
 * {@link AggregatorFunctionSupplier} implementation for {@link CountDistinctV2IntAggregator}.
 * This class is generated. Edit {@code AggregatorFunctionSupplierImplementer} instead.
 */
public final class CountDistinctV2IntAggregatorFunctionSupplier implements AggregatorFunctionSupplier {
  private final int precision;

  public CountDistinctV2IntAggregatorFunctionSupplier(int precision) {
    this.precision = precision;
  }

  @Override
  public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
    return CountDistinctV2IntAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
    return CountDistinctV2IntGroupingAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public CountDistinctV2IntAggregatorFunction aggregator(DriverContext driverContext,
      List<Integer> channels) {
    return new CountDistinctV2IntAggregatorFunction(driverContext, channels, precision);
  }

  @Override
  public CountDistinctV2IntGroupingAggregatorFunction groupingAggregator(
      DriverContext driverContext, List<Integer> channels) {
    return new CountDistinctV2IntGroupingAggregatorFunction(channels, driverContext, precision);
  }

  @Override
  public String describe() {
    return "count_distinct_v2 of ints";
  }
}
