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
 * {@link AggregatorFunctionSupplier} implementation for {@link CountDistinctExactBytesRefAggregator}.
 * This class is generated. Edit {@code AggregatorFunctionSupplierImplementer} instead.
 */
public final class CountDistinctExactBytesRefAggregatorFunctionSupplier implements AggregatorFunctionSupplier {
  public CountDistinctExactBytesRefAggregatorFunctionSupplier() {
  }

  @Override
  public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
    return CountDistinctExactBytesRefAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
    return CountDistinctExactBytesRefGroupingAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public CountDistinctExactBytesRefAggregatorFunction aggregator(DriverContext driverContext,
      List<Integer> channels) {
    return new CountDistinctExactBytesRefAggregatorFunction(driverContext, channels);
  }

  @Override
  public CountDistinctExactBytesRefGroupingAggregatorFunction groupingAggregator(
      DriverContext driverContext, List<Integer> channels) {
    return new CountDistinctExactBytesRefGroupingAggregatorFunction(channels, driverContext);
  }

  @Override
  public boolean groupingSupportsPartitioning(AggregatorMode mode) {
    return true;
  }

  @Override
  public String describe() {
    return "count_distinct_exact of bytes";
  }
}
