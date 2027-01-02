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
 * {@link AggregatorFunctionSupplier} implementation for {@link MaxIntAggregator}.
 * This class is generated. Edit {@code AggregatorFunctionSupplierImplementer} instead.
 */
public final class MaxIntAggregatorFunctionSupplier implements AggregatorFunctionSupplier {
  public MaxIntAggregatorFunctionSupplier() {
  }

  @Override
  public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
    return MaxIntAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
    return MaxIntGroupingAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public MaxIntAggregatorFunction aggregator(DriverContext driverContext, List<Integer> channels) {
    return new MaxIntAggregatorFunction(driverContext, channels);
  }

  @Override
  public MaxIntGroupingAggregatorFunction groupingAggregator(DriverContext driverContext,
      List<Integer> channels) {
    return new MaxIntGroupingAggregatorFunction(channels, driverContext);
  }

  @Override
  public boolean groupingFreezeEligible() {
    return true;
  }

  @Override
  public boolean groupingSupportsPartitioning(AggregatorMode mode) {
    return true;
  }

  @Override
  public String describe() {
    return "max of ints";
  }
}
