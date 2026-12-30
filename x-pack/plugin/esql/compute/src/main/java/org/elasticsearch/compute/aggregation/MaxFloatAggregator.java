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
import org.elasticsearch.compute.data.FloatVector;

@Aggregator({ @IntermediateState(name = "max", type = "FLOAT"), @IntermediateState(name = "seen", type = "BOOLEAN") })
@GroupingAggregator(supportsPartitioning = true, boundedState = true)
class MaxFloatAggregator {

    public static float init() {
        return -Float.MAX_VALUE;
    }

    public static float combine(float current, float v) {
        return Math.max(current, v);
    }

    public static void combine(FloatArrayState state, int groupId, float v) {
        state.max(groupId, v);
    }

    /**
     * Wraps the generated input for a page of floats without nulls or multivalues, so that group ids that arrive as
     * {@link GroupRuns runs} take the maximum of each run and touch the state once per run. {@link Math#max} is associative and
     * commutative, so this gives what applying every value to the state in turn gives.
     */
    public static GroupingAggregatorFunction.AddInput wrapAddInput(
        GroupingAggregatorFunction.AddInput delegate,
        FloatArrayState state,
        FloatVector values
    ) {
        return new RunsAddInput(delegate) {
            @Override
            public void addRuns(int positionOffset, GroupRuns runs) {
                for (int run = 0; run < runs.runCount(); run++) {
                    int start = positionOffset + runs.start(run);
                    int end = positionOffset + runs.end(run);
                    float extreme = values.getFloat(start);
                    for (int p = start + 1; p < end; p++) {
                        extreme = Math.max(extreme, values.getFloat(p));
                    }
                    state.max(runs.groupId(run), extreme);
                }
            }
        };
    }
}
