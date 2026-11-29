/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.List;

/**
 * Keeps the docs every child keeps. The children run in the order given, each on what the one before kept, and the
 * pass stops as soon as nothing is left in play. Put the cheap native leaves first: an expression behind them reads
 * only their survivors.
 */
public final class AndStage implements PassStage {
    private final List<PassStage> children;

    public AndStage(PassStage... children) {
        this.children = List.of(children);
    }

    @Override
    public void run(Batch batch) throws IOException {
        for (PassStage child : children) {
            if (batch.selection().isEmpty()) {
                return;
            }
            child.run(batch);
        }
    }

    @Override
    public void prepare(LeafReaderContext leaf) throws IOException {
        for (PassStage child : children) {
            child.prepare(leaf);
        }
    }

    @Override
    public int nextCandidate(LeafReaderContext leaf, int from) throws IOException {
        int candidate = from;
        for (PassStage child : children) {
            candidate = Math.max(candidate, child.nextCandidate(leaf, from));
        }
        return candidate;
    }

    @Override
    public void close() {
        Releasables.close(children);
    }
}
