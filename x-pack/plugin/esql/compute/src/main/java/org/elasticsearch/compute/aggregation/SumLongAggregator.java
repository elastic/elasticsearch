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
import org.elasticsearch.compute.data.LongVector;

@Aggregator(
    value = {
        @IntermediateState(name = "sum", type = "LONG"),
        @IntermediateState(name = "seen", type = "BOOLEAN"),
        @IntermediateState(name = "failed", type = "BOOLEAN") },
    warnExceptions = ArithmeticException.class
)
@GroupingAggregator(boundedState = true)
class SumLongAggregator {

    public static long init() {
        return 0;
    }

    public static long combine(long current, long v) {
        return Math.addExact(current, v);
    }

    /**
     * Wraps the generated input for a page of longs without nulls or multivalues, so that group ids that arrive as
     * {@link GroupRuns runs} read and write the state of a group once per run. Every value is still added to the group's
     * sum with {@link Math#addExact}, in order, because summing the run first would move the point where a sum overflows. A
     * group that already failed skips the run. A run that overflows leaves the state as it was and is replayed row by row
     * through the generated input, which registers the warning and marks the group as failed exactly as before.
     */
    public static GroupingAggregatorFunction.AddInput wrapAddInput(
        GroupingAggregatorFunction.AddInput delegate,
        LongFallibleArrayState state,
        LongVector values
    ) {
        return new RunsAddInput(delegate) {
            @Override
            public void addRuns(int positionOffset, GroupRuns runs) {
                for (int run = 0; run < runs.runCount(); run++) {
                    int groupId = runs.groupId(run);
                    if (state.hasFailed(groupId)) {
                        continue;
                    }
                    long sum = state.getOrDefault(groupId);
                    try {
                        for (int p = positionOffset + runs.start(run), end = positionOffset + runs.end(run); p < end; p++) {
                            sum = combine(sum, values.getLong(p));
                        }
                    } catch (ArithmeticException e) {
                        addRunRowByRow(positionOffset, runs, run);
                        continue;
                    }
                    state.set(groupId, sum);
                }
            }
        };
    }
}
