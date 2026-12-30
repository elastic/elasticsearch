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

@Aggregator({ @IntermediateState(name = "min", type = "INT"), @IntermediateState(name = "seen", type = "BOOLEAN") })
@GroupingAggregator(supportsPartitioning = true, boundedState = true)
class MinIntAggregator {

    public static int init() {
        return Integer.MAX_VALUE;
    }

    public static int combine(int current, int v) {
        return Math.min(current, v);
    }

    public static void combine(IntArrayState state, int groupId, int v) {
        state.min(groupId, v);
    }

    /**
     * Wraps the generated input for a page of ints without nulls or multivalues, so that group ids that arrive as
     * {@link GroupRuns runs} take the minimum of each run and touch the state once per run. {@link Math#min} is associative and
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
                        extreme = Math.min(extreme, values.getInt(p));
                    }
                    state.min(runs.groupId(run), extreme);
                }
            }
        };
    }
}
