/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.Bits;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.pass.AndStage;
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.PassStage;
import org.elasticsearch.compute.pass.Selection;
import org.elasticsearch.compute.pass.SourcePass;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.List;

/**
 * Produces the batches of one leaf for a source operator. Lucene decides which docs match: the weight of the source's own query is
 * read through a {@link NativeStage}. The pass then narrows each window of matching docs and loads the columns for the docs that
 * remain, and hands the window to the operator, which owns the docs, the columns and the pages built from them.
 */
public final class PassBatches implements Releasable {
    /** Receives each window that has docs left. */
    @FunctionalInterface
    public interface Sink {
        /**
         * Takes the docs of a window that passed, and the columns loaded for them, or {@code null} when the pass carries none. The
         * sink owns the blocks, and must not keep the selection, which is reused for the next window. Returns {@code false} to stop
         * the run, for example when a limit was reached.
         */
        boolean window(Selection passing, @Nullable Block[] carried) throws IOException;
    }

    private final SourcePass pass;
    @Nullable
    private final NativeStage nativeStage;
    private final PassStage root;
    private final int windowSize;
    private final CompetitiveDocs competitiveDocs = new CompetitiveDocs();

    public PassBatches(Weight weight, SourcePass pass, int windowSize) {
        this.pass = pass;
        this.nativeStage = weight.getQuery() instanceof MatchAllDocsQuery ? null : NativeStage.of(weight);
        this.root = nativeStage == null ? pass.root() : new AndStage(nativeStage, pass.root());
        this.windowSize = windowSize;
    }

    public void prepare(LeafReaderContext leaf) throws IOException {
        SegmentStages.prepare(root, leaf);
    }

    public List<ElementType> carriedTypes() {
        return pass.carriedTypes();
    }

    /**
     * Runs the pass over the docs of {@code leaf} from {@code from} up to {@code end}, one window at a time, skipping the windows
     * in which the query has no candidate. A {@code competitive} iterator, when there is one, narrows every window to the docs that are
     * still competitive and ends the run once it is exhausted. Returns the doc to continue from, or
     * {@link DocIdSetIterator#NO_MORE_DOCS} when the leaf is done.
     */
    public int run(LeafReaderContext leaf, @Nullable Bits live, int from, int end, @Nullable DocIdSetIterator competitive, Sink sink)
        throws IOException {
        int maxDoc = leaf.reader().maxDoc();
        int limit = Math.min(end, maxDoc);
        int exhausted = limit >= maxDoc ? DocIdSetIterator.NO_MORE_DOCS : limit;
        Batch batch = pass.batch(windowSize);
        while (from < limit) {
            int next = SegmentStages.nextCandidate(root, leaf, from);
            if (competitive != null) {
                if (competitive.docID() < from) {
                    competitive.advance(from);
                }
                next = Math.max(next, competitive.docID());
            }
            if (next >= limit) {
                return exhausted;
            }
            from = next;
            int to = Math.min(limit, from + windowSize);
            batch.reset(new DocWindow(leaf, from, to), live);
            if (competitive != null) {
                competitiveDocs.restrict(batch, competitive);
            }
            root.run(batch);
            if (batch.selection().isEmpty() == false) {
                Block[] carried = pass.carries() ? pass.carry(batch) : null;
                if (sink.window(batch.selection(), carried) == false) {
                    return to;
                }
            }
            from = to;
        }
        return exhausted;
    }

    @Override
    public void close() {
        Releasables.close(nativeStage, pass);
    }
}
