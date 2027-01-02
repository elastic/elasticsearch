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
 * {@link AggregatorFunctionSupplier} implementation for {@link FirstIntByTimestampAggregator}.
 * This class is generated. Edit {@code AggregatorFunctionSupplierImplementer} instead.
 */
public final class FirstIntByTimestampAggregatorFunctionSupplier implements AggregatorFunctionSupplier {
  public FirstIntByTimestampAggregatorFunctionSupplier() {
  }

  @Override
  public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
    return FirstIntByTimestampAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
    return FirstIntByTimestampGroupingAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public FirstIntByTimestampAggregatorFunction aggregator(DriverContext driverContext,
      List<Integer> channels) {
    return new FirstIntByTimestampAggregatorFunction(driverContext, channels);
  }

  @Override
  public FirstIntByTimestampGroupingAggregatorFunction groupingAggregator(
      DriverContext driverContext, List<Integer> channels) {
    return new FirstIntByTimestampGroupingAggregatorFunction(channels, driverContext);
  }

  @Override
  public boolean groupingFreezeEligible() {
    return true;
  }

  @Override
  public String describe() {
    return FirstIntByTimestampAggregator.describe();
  }
}
