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
 * {@link AggregatorFunctionSupplier} implementation for {@link LastFloatByTimestampAggregator}.
 * This class is generated. Edit {@code AggregatorFunctionSupplierImplementer} instead.
 */
public final class LastFloatByTimestampAggregatorFunctionSupplier implements AggregatorFunctionSupplier {
  public LastFloatByTimestampAggregatorFunctionSupplier() {
  }

  @Override
  public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
    return LastFloatByTimestampAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
    return LastFloatByTimestampGroupingAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public LastFloatByTimestampAggregatorFunction aggregator(DriverContext driverContext,
      List<Integer> channels) {
    return new LastFloatByTimestampAggregatorFunction(driverContext, channels);
  }

  @Override
  public LastFloatByTimestampGroupingAggregatorFunction groupingAggregator(
      DriverContext driverContext, List<Integer> channels) {
    return new LastFloatByTimestampGroupingAggregatorFunction(channels, driverContext);
  }

  @Override
  public boolean groupingFreezeEligible() {
    return true;
  }

  @Override
  public String describe() {
    return LastFloatByTimestampAggregator.describe();
  }
}
