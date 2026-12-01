/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.List;

/**
 * Keeps the docs any child keeps. Each child sees only the docs the children before it rejected, so an expression after a
 * native leaf reads only what the leaf did not already decide. A child keeps a doc only when its predicate is true, so a null or
 * false result of one child leaves the doc to the others, and a doc no child keeps is rejected.
 */
public final class OrStage implements PassStage {
    private final List<PassStage> children;
    private FixedBitSet remaining;
    private FixedBitSet kept;

    public OrStage(PassStage... children) {
        this.children = List.of(children);
    }

    @Override
    public void run(Batch batch) throws IOException {
        Selection selection = batch.selection();
        FixedBitSet bits = selection.bits();
        if (remaining == null || remaining.length() != bits.length()) {
            remaining = new FixedBitSet(bits.length());
            kept = new FixedBitSet(bits.length());
        }
        remaining.clear();
        remaining.or(bits);
        kept.clear();
        for (PassStage child : children) {
            if (remaining.scanIsEmpty()) {
                break;
            }
            selection.replaceBits(remaining);
            child.run(batch);
            kept.or(selection.bits());
            remaining.andNot(selection.bits());
        }
        selection.replaceBits(kept);
    }

    @Override
    public void prepare(LeafReaderContext leaf) throws IOException {
        for (PassStage child : children) {
            child.prepare(leaf);
        }
    }

    @Override
    public int nextCandidate(LeafReaderContext leaf, int from) throws IOException {
        int candidate = DocIdSetIterator.NO_MORE_DOCS;
        for (PassStage child : children) {
            candidate = Math.min(candidate, child.nextCandidate(leaf, from));
        }
        return candidate;
    }

    @Override
    public void close() {
        Releasables.close(children);
    }
}
