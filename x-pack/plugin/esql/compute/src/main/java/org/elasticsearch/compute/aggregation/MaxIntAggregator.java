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
import org.elasticsearch.compute.data.IntVector;

@Aggregator({ @IntermediateState(name = "max", type = "INT"), @IntermediateState(name = "seen", type = "BOOLEAN") })
@GroupingAggregator(supportsPartitioning = true, boundedState = true)
class MaxIntAggregator {

    public static int init() {
        return Integer.MIN_VALUE;
    }

    public static int combine(int current, int v) {
        return Math.max(current, v);
    }

    public static void combine(IntArrayState state, int groupId, int v) {
        state.max(groupId, v);
    }

    /**
     * Wraps the generated input for a page of ints without nulls or multivalues, so that group ids that arrive as
     * {@link GroupRuns runs} take the maximum of each run and touch the state once per run. {@link Math#max} is associative and
     * commutative, so this gives what applying every value to the state in turn gives.
     */
    public static GroupingAggregatorFunction.AddInput wrapAddInput(
        GroupingAggregatorFunction.AddInput delegate,
        IntArrayState state,
        IntVector values
    ) {
        return new RunsAddInput(delegate) {
            @Override
            public void addRuns(int positionOffset, GroupRuns runs) {
                for (int run = 0; run < runs.runCount(); run++) {
                    int start = positionOffset + runs.start(run);
                    int end = positionOffset + runs.end(run);
                    int extreme = values.getInt(start);
                    for (int p = start + 1; p < end; p++) {
                        extreme = Math.max(extreme, values.getInt(p));
                    }
                    state.max(runs.groupId(run), extreme);
                }
            }
        };
    }
}
