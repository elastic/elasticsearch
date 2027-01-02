/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.GroupingAggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.operator.DriverContext;

/**
 * Counts the distinct bytes. The intermediate state of a count is its hashes, or its registers once it has many.
 */
@Aggregator({ @IntermediateState(name = "values", type = "INT_BLOCK"), @IntermediateState(name = "registers", type = "BYTES_REF") })
@GroupingAggregator
public class CountDistinctV2BytesRefAggregator {

    public static CountDistinctStates.SingleState initSingle(DriverContext driverContext, int precision) {
        return new CountDistinctStates.SingleState(driverContext, precision);
    }

    public static void combine(CountDistinctStates.SingleState current, BytesRef v) {
        current.collectBytes(v);
    }

    public static void combineIntermediate(CountDistinctStates.SingleState current, IntBlock values, BytesRef registers) {
        current.merge(values, registers);
    }

    public static Block evaluateFinal(CountDistinctStates.SingleState state, DriverContext driverContext) {
        return driverContext.blockFactory().newConstantLongBlockWith(state.cardinality(), 1);
    }

    public static CountDistinctStates.GroupingState initGrouping(DriverContext driverContext, int precision) {
        return new CountDistinctStates.GroupingState(driverContext, precision);
    }

    public static void combine(CountDistinctStates.GroupingState current, int groupId, BytesRef v) {
        current.collectBytes(groupId, v);
    }

    public static GroupingAggregatorFunction.AddInput wrapAddInput(
        GroupingAggregatorFunction.AddInput delegate,
        CountDistinctStates.GroupingState state,
        BytesRefVector values
    ) {
        return new RunsAddInput(delegate) {
            private final BytesRef scratch = new BytesRef();

            @Override
            public void addRuns(int positionOffset, GroupRuns runs) {
                for (int run = 0; run < runs.runCount(); run++) {
                    final int groupId = runs.groupId(run);
                    final int end = positionOffset + runs.end(run);
                    for (int p = positionOffset + runs.start(run); p < end; p++) {
                        state.collectBytes(groupId, values.getBytesRef(p, scratch));
                    }
                }
            }
        };
    }

    public static void combineIntermediate(
        CountDistinctStates.GroupingState current,
        int groupId,
        IntBlock values,
        BytesRef registers,
        int position
    ) {
        current.merge(groupId, values, registers, position);
    }

    public static Block evaluateFinal(
        CountDistinctStates.GroupingState state,
        IntVector selected,
        GroupingAggregatorEvaluationContext ctx
    ) {
        try (LongBlock.Builder builder = ctx.blockFactory().newLongBlockBuilder(selected.getPositionCount())) {
            for (int i = 0; i < selected.getPositionCount(); i++) {
                builder.appendLong(state.cardinality(selected.getInt(i)));
            }
            return builder.build();
        }
    }
}
