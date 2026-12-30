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
 * {@link AggregatorFunctionSupplier} implementation for {@link StdDevFloatAggregator}.
 * This class is generated. Edit {@code AggregatorFunctionSupplierImplementer} instead.
 */
public final class StdDevFloatAggregatorFunctionSupplier implements AggregatorFunctionSupplier {
  private final boolean stdDev;

  private final boolean allowNonFinite;

  public StdDevFloatAggregatorFunctionSupplier(boolean stdDev, boolean allowNonFinite) {
    this.stdDev = stdDev;
    this.allowNonFinite = allowNonFinite;
  }

  @Override
  public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
    return StdDevFloatAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
    return StdDevFloatGroupingAggregatorFunction.intermediateStateDesc();
  }

  @Override
  public StdDevFloatAggregatorFunction aggregator(DriverContext driverContext,
      List<Integer> channels) {
    return new StdDevFloatAggregatorFunction(driverContext, channels, stdDev, allowNonFinite);
  }

  @Override
  public StdDevFloatGroupingAggregatorFunction groupingAggregator(DriverContext driverContext,
      List<Integer> channels) {
    return new StdDevFloatGroupingAggregatorFunction(channels, driverContext, stdDev, allowNonFinite);
  }

  @Override
  public boolean groupingFreezeEligible() {
    return true;
  }

  @Override
  public String describe() {
    return "std_dev of floats";
  }
}
