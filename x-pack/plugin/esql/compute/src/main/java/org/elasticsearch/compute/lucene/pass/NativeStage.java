/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.FixedBitSet;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/**
 * A Lucene query used as a leaf of the tree. The matching docs of a window are loaded into a bit set with
 * {@link DocIdSetIterator#intoBitSet} and intersected with the docs in play, so nothing advances one doc at a time. A
 * query with a two-phase check cannot be loaded in bulk, because its approximation says only that a doc may match. For
 * that query the check runs on the docs still in play and on no others.
 * <p>
 * The leaf only decides which docs match. Its weight is built with {@link ScoreMode#COMPLETE_NO_SCORES} and any score it
 * computes is discarded, so a query whose matching set depends on scores, such as one with a minimum score, is not
 * eligible as a leaf.
 * <p>
 * The scorer is kept for each segment and built again only when a window starts behind it. Deleted docs are not applied
 * here; {@link Batch#reset} keeps them out of play.
 */
public final class NativeStage implements PassStage {
    private final Weight weight;
    private final Map<Integer, SegmentState> segments = new HashMap<>();
    private FixedBitSet scratch;

    /** The weight of {@code query} on {@code searcher}, which many trees can share. A tree must run on that searcher's leaves. */
    public static Weight weight(IndexSearcher searcher, Query query) throws IOException {
        return searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1f);
    }

    public static NativeStage of(IndexSearcher searcher, Query query) throws IOException {
        return of(weight(searcher, query));
    }

    public static NativeStage of(Weight weight) {
        return new NativeStage(weight);
    }

    private NativeStage(Weight weight) {
        this.weight = weight;
    }

    @Override
    public void run(Batch batch) throws IOException {
        DocWindow window = batch.window();
        Selection selection = batch.selection();
        SegmentState state = state(window);
        if (state == null) {
            selection.clear();
            return;
        }
        state.nextFrom = window.to();
        if (state.twoPhase != null) {
            confirm(state, selection);
            return;
        }
        DocIdSetIterator iterator = state.iterator;
        if (iterator.docID() < window.from()) {
            iterator.advance(window.from());
        }
        FixedBitSet bits = selection.bits();
        if (scratch == null || scratch.length() != bits.length()) {
            scratch = new FixedBitSet(bits.length());
        } else {
            scratch.clear();
        }
        if (iterator.docID() < window.to()) {
            iterator.intoBitSet(window.to(), scratch, window.from());
        }
        selection.and(scratch);
    }

    private static void confirm(SegmentState state, Selection selection) throws IOException {
        DocIdSetIterator approximation = state.iterator;
        int[] docs = selection.docs();
        int[] kept = new int[docs.length];
        int next = 0;
        for (int position = 0; position < docs.length; position++) {
            int doc = docs[position];
            if (approximation.docID() < doc) {
                approximation.advance(doc);
            }
            if (approximation.docID() == doc && state.twoPhase.matches()) {
                kept[next++] = position;
            }
        }
        if (next < docs.length) {
            selection.narrowTo(Arrays.copyOf(kept, next));
        }
    }

    @Override
    public void prepare(LeafReaderContext leaf) throws IOException {
        state(new DocWindow(leaf, 0, 0));
    }

    @Override
    public int nextCandidate(LeafReaderContext leaf, int from) throws IOException {
        SegmentState state = state(new DocWindow(leaf, from, from));
        if (state == null) {
            return DocIdSetIterator.NO_MORE_DOCS;
        }
        if (state.iterator.docID() < from) {
            state.iterator.advance(from);
        }
        return state.iterator.docID();
    }

    private SegmentState state(DocWindow window) throws IOException {
        LeafReaderContext leaf = window.leaf();
        SegmentState state = segments.get(leaf.ord);
        if (state != null && window.from() >= state.nextFrom) {
            return state.exhausted ? null : state;
        }
        ScorerSupplier supplier = weight.scorerSupplier(leaf);
        if (supplier == null) {
            segments.put(leaf.ord, SegmentState.EMPTY);
            return null;
        }
        Scorer scorer = supplier.get(Long.MAX_VALUE);
        TwoPhaseIterator twoPhase = scorer.twoPhaseIterator();
        state = new SegmentState(twoPhase == null ? scorer.iterator() : twoPhase.approximation(), twoPhase);
        segments.put(leaf.ord, state);
        return state;
    }

    private static final class SegmentState {
        private static final SegmentState EMPTY = new SegmentState(null, null);

        private final DocIdSetIterator iterator;
        private final TwoPhaseIterator twoPhase;
        private final boolean exhausted;
        private int nextFrom;

        private SegmentState(DocIdSetIterator iterator, TwoPhaseIterator twoPhase) {
            this.iterator = iterator;
            this.twoPhase = twoPhase;
            this.exhausted = iterator == null;
        }
    }
}
