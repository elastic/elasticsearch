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
 * {@link AggregatorFunctionSupplier} implementation for {@link FirstDoubleByTimestampAggregator}.
 * This class is generated. Edit {@code AggregatorFunctionSupplierImplementer} instead.
 */
public final class FirstDoubleByTimestampAggregatorFunctionSupplier implements AggregatorFunctionSupplier {
  public FirstDoubleByTimestampAggregatorFunctionSupplier() {
  }

  @Override
  public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
    return FirstDoubleByTimestampAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
    return FirstDoubleByTimestampGroupingAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public FirstDoubleByTimestampAggregatorFunction aggregator(DriverContext driverContext,
      List<Integer> channels) {
    return new FirstDoubleByTimestampAggregatorFunction(driverContext, channels);
  }

  @Override
  public FirstDoubleByTimestampGroupingAggregatorFunction groupingAggregator(
      DriverContext driverContext, List<Integer> channels) {
    return new FirstDoubleByTimestampGroupingAggregatorFunction(channels, driverContext);
  }

  @Override
  public boolean groupingFreezeEligible() {
    return true;
  }

  @Override
  public String describe() {
    return FirstDoubleByTimestampAggregator.describe();
  }
}
