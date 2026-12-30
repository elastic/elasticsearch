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
 * {@link AggregatorFunctionSupplier} implementation for {@link CountDistinctExactIntAggregator}.
 * This class is generated. Edit {@code AggregatorFunctionSupplierImplementer} instead.
 */
public final class CountDistinctExactIntAggregatorFunctionSupplier implements AggregatorFunctionSupplier {
  public CountDistinctExactIntAggregatorFunctionSupplier() {
  }

  @Override
  public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
    return CountDistinctExactIntAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
    return CountDistinctExactIntGroupingAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public CountDistinctExactIntAggregatorFunction aggregator(DriverContext driverContext,
      List<Integer> channels) {
    return new CountDistinctExactIntAggregatorFunction(driverContext, channels);
  }

  @Override
  public CountDistinctExactIntGroupingAggregatorFunction groupingAggregator(
      DriverContext driverContext, List<Integer> channels) {
    return new CountDistinctExactIntGroupingAggregatorFunction(channels, driverContext);
  }

  @Override
  public boolean groupingSupportsPartitioning(AggregatorMode mode) {
    return true;
  }

  @Override
  public String describe() {
    return "count_distinct_exact of ints";
  }
}
