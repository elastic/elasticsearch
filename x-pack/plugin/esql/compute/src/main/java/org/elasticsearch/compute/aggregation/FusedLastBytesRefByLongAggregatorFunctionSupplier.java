/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.compute.operator.DriverContext;

import java.util.List;

/**
 * Supplies {@link FusedLastBytesRefByLongGroupingAggregatorFunction}: {@code count} grouped {@code LAST}
 * aggregations of {@code BytesRef} values over one {@code long} sort column, reading raw rows.
 */
public final class FusedLastBytesRefByLongAggregatorFunctionSupplier implements AggregatorFunctionSupplier {
    private final int count;

    public FusedLastBytesRefByLongAggregatorFunctionSupplier(int count) {
        if (count < 2) {
            throw new IllegalArgumentException("fusing LAST needs at least two aggregations, got " + count);
        }
        this.count = count;
    }

    @Override
    public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
        throw new UnsupportedOperationException("fused LAST is only grouped");
    }

    @Override
    public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
        return FusedLastBytesRefByLongGroupingAggregatorFunction.intermediateStateDesc(count);
    }

    @Override
    public AggregatorFunction aggregator(DriverContext driverContext, List<Integer> channels) {
        throw new UnsupportedOperationException("fused LAST is only grouped");
    }

    @Override
    public FusedLastBytesRefByLongGroupingAggregatorFunction groupingAggregator(DriverContext driverContext, List<Integer> channels) {
        if (channels.size() != count + 1) {
            throw new IllegalArgumentException("expected " + count + " value channels and a sort channel, got " + channels);
        }
        return new FusedLastBytesRefByLongGroupingAggregatorFunction(channels, driverContext);
    }

    @Override
    public String describe() {
        return "fused_last_bytes_ref_by_long[" + count + "]";
    }
}
