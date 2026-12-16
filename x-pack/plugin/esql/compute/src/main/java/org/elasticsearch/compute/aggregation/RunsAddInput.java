/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.core.Releasables;

/**
 * An {@link GroupingAggregatorFunction.AddInput} that sends every page of group ids to the generated input it wraps, except
 * the pages that arrive as {@link GroupRuns runs}, which {@link #addRuns} combines itself. It exists so that an aggregator's
 * {@code wrapAddInput} only has to say what it does with a run: the other entry points are the same for all of them.
 */
abstract class RunsAddInput implements GroupingAggregatorFunction.AddInput {
    private final GroupingAggregatorFunction.AddInput delegate;

    RunsAddInput(GroupingAggregatorFunction.AddInput delegate) {
        this.delegate = delegate;
    }

    @Override
    public final void add(int positionOffset, IntArrayBlock groupIds) {
        delegate.add(positionOffset, groupIds);
    }

    @Override
    public final void add(int positionOffset, IntBigArrayBlock groupIds) {
        delegate.add(positionOffset, groupIds);
    }

    @Override
    public final void add(int positionOffset, IntVector groupIds) {
        delegate.add(positionOffset, groupIds);
    }

    /**
     * Send one run to the wrapped input, row by row, for a run the subclass cannot combine on its own, for example a sum whose
     * running total overflows and must report it as the generated input does.
     * @param positionOffset the offset {@link #addRuns} was called with
     * @param runs the runs {@link #addRuns} was called with
     * @param run the index of the run to send
     */
    final void addRunRowByRow(int positionOffset, GroupRuns runs, int run) {
        try (IntVector groupIds = runs.runToVector(run)) {
            delegate.add(positionOffset + runs.start(run), groupIds);
        }
    }

    @Override
    public abstract void addRuns(int positionOffset, GroupRuns runs);

    @Override
    public final void close() {
        Releasables.close(delegate);
    }
}
