/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.GroupingAggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.data.DoubleVector;

@Aggregator({ @IntermediateState(name = "max", type = "DOUBLE"), @IntermediateState(name = "seen", type = "BOOLEAN") })
@GroupingAggregator(supportsPartitioning = true, boundedState = true)
class MaxDoubleAggregator {

    public static double init() {
        return Double.NaN;
    }

    public static double combine(double current, double v) {
        if (Double.isNaN(v)) {
            return current;
        }
        return Double.isNaN(current) ? v : Math.max(current, v);
    }

    public static void combine(DoubleArrayState state, int groupId, double v) {
        state.set(groupId, combine(state.getOrDefault(groupId), v));
    }

    /**
     * Wraps the generated input for a page of doubles without nulls or multivalues, so that group ids that arrive as
     * {@link GroupRuns runs} fold each run into a local, with the same {@link #combine(double, double)} and in the same
     * order as the row by row path, and store it in the state once per run.
     */
    public static GroupingAggregatorFunction.AddInput wrapAddInput(
        GroupingAggregatorFunction.AddInput delegate,
        DoubleArrayState state,
        DoubleVector values
    ) {
        return new RunsAddInput(delegate) {
            @Override
            public void addRuns(int positionOffset, GroupRuns runs) {
                for (int run = 0; run < runs.runCount(); run++) {
                    int groupId = runs.groupId(run);
                    double current = state.getOrDefault(groupId);
                    for (int p = positionOffset + runs.start(run), end = positionOffset + runs.end(run); p < end; p++) {
                        current = combine(current, values.getDouble(p));
                    }
                    state.set(groupId, current);
                }
            }
        };
    }
}
