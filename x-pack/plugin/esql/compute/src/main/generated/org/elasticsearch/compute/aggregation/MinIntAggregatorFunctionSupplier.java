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
 * {@link AggregatorFunctionSupplier} implementation for {@link MinIntAggregator}.
 * This class is generated. Edit {@code AggregatorFunctionSupplierImplementer} instead.
 */
public final class MinIntAggregatorFunctionSupplier implements AggregatorFunctionSupplier {
  public MinIntAggregatorFunctionSupplier() {
  }

  @Override
  public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
    return MinIntAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
    return MinIntGroupingAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public MinIntAggregatorFunction aggregator(DriverContext driverContext, List<Integer> channels) {
    return new MinIntAggregatorFunction(driverContext, channels);
  }

  @Override
  public MinIntGroupingAggregatorFunction groupingAggregator(DriverContext driverContext,
      List<Integer> channels) {
    return new MinIntGroupingAggregatorFunction(channels, driverContext);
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
    return "min of ints";
  }
}
