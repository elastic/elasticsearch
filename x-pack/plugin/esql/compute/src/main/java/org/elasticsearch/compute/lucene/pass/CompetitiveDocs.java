/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.Selection;
import org.elasticsearch.compute.pass.Window;

import java.io.IOException;

/** Keeps in play only the docs of a window that a collector reports as still competitive. */
public final class CompetitiveDocs {
    private FixedBitSet docs;

    /**
     * Keeps in play only the docs of the window of {@code batch} that {@code competitive} matches. The iterator only moves forward, so
     * one iterator can restrict the consecutive windows of a segment, and it is left on the first doc at or after the end of the window.
     */
    public void restrict(Batch batch, DocIdSetIterator competitive) throws IOException {
        Window window = batch.window();
        Selection selection = batch.selection();
        int from = window.from();
        if (competitive.docID() < from) {
            competitive.advance(from);
        }
        if (competitive.docID() >= window.to()) {
            selection.clear();
            return;
        }
        if (docs == null) {
            docs = new FixedBitSet(selection.bits().length());
        } else {
            docs.clear();
        }
        competitive.intoBitSet(window.to(), docs, from);
        selection.and(docs);
    }
}
