/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.Arrays;

/**
 * Keeps the parents that have a child the child stage keeps, or with {@code negated} the parents that have none. {@code NESTED_ANY} is
 * three-valued, so a parent is false only when every child is definitely false, and {@code NOT} of one that is null is null. A negated
 * stage therefore needs a child stage that keeps every child that is not definitely false, as {@link ExpressionStage#keepingUnknown}
 * does, and no stage that drops a child that might have been null. The parents are
 * the docs of the selection of the batch. Their children are the docs of one nested path that Lucene stores in front of each parent,
 * and they are never put in the selection: the child stage runs on a {@link Batch} of its own, over windows of the child docs of the
 * parents in play, so a child never reaches the docs the pass passes on. A doc of the selection that is not a parent is rejected.
 * <p>
 * The child stage is any {@link PassStage}, so the conjuncts of a child predicate narrow the same child selection one after the other,
 * and what they all keep is a child that satisfies every one of them. {@code null} keeps every child. A parent is matched by the first
 * child that is kept. The children of a matched parent are left out of the windows that follow, so a parent with more children
 * than a window is not read past the window that matched it. Children inside one window are evaluated together.
 * <p>
 * The nested path reduces to the root parent that {@code parents} selects, so the children of several nested objects between two
 * parents all belong to the later one, as {@code NESTED_ANY} reads them.
 */
public final class NestedAnyStage implements PassStage {
    @Nullable
    private final BitSetProducer parents;
    private final BitSetProducer children;
    @Nullable
    private final PassStage childStage;
    private final Batch childBatch;
    private final int childWindow;
    private final boolean negated;
    private final Runnable checkForEarlyTermination;
    private final FixedBitSet mask;
    private final FixedBitSet childDocs;

    /**
     * {@code parents} selects the root docs and {@code children} the docs of the nested path. {@code parents} is {@code null} where
     * every doc the stage is given is a root, as in a shard that holds no nested docs, and then {@code children} finds nothing.
     * {@code childColumns} loads the fields the child stage reads, and the stage closes it. {@code childWindow} is how many doc ids of
     * the leaf one run of the child stage covers.
     */
    public NestedAnyStage(
        @Nullable BitSetProducer parents,
        BitSetProducer children,
        @Nullable PassStage childStage,
        DocColumns childColumns,
        int childWindow,
        boolean negated,
        Runnable checkForEarlyTermination
    ) {
        if (childWindow <= 0) {
            throw new IllegalArgumentException("child window must be positive, got [" + childWindow + "]");
        }
        this.parents = parents;
        this.children = children;
        this.childStage = childStage;
        this.childBatch = new Batch(childWindow, childColumns);
        this.childWindow = childWindow;
        this.negated = negated;
        this.checkForEarlyTermination = checkForEarlyTermination;
        this.mask = new FixedBitSet(childWindow);
        this.childDocs = new FixedBitSet(childWindow);
    }

    @Override
    public void run(Batch batch) throws IOException {
        Selection selection = batch.selection();
        if (selection.isEmpty()) {
            return;
        }
        LeafReaderContext leaf = batch.window().leaf();
        int[] docs = selection.docs();
        BitSet roots = parents == null ? null : parents.getBitSet(leaf);
        BitSet nested = children.getBitSet(leaf);
        if (nested != null && roots == null) {
            throw new IllegalStateException("a leaf with children has no parents");
        }
        int[] positions = new int[docs.length];
        int[] parentDocs = new int[docs.length];
        int parentCount = 0;
        if (parents == null || roots != null) {
            for (int i = 0; i < docs.length; i++) {
                if (parents == null || roots.get(docs[i])) {
                    positions[parentCount] = i;
                    parentDocs[parentCount++] = docs[i];
                }
            }
        }
        boolean[] matched = new boolean[parentCount];
        if (nested != null && parentCount > 0) {
            findMatches(leaf, parentDocs, parentCount, roots, nested, matched);
        }
        int[] kept = new int[parentCount];
        int count = 0;
        for (int i = 0; i < parentCount; i++) {
            if (matched[i] != negated) {
                kept[count++] = positions[i];
            }
        }
        selection.narrowTo(Arrays.copyOf(kept, count));
    }

    private void findMatches(LeafReaderContext leaf, int[] parentDocs, int parentCount, BitSet roots, BitSet nested, boolean[] matched)
        throws IOException {
        int[] firstChild = new int[parentCount];
        for (int i = 0; i < parentCount; i++) {
            firstChild[i] = firstChildOf(roots, parentDocs[i]);
        }
        int maxDoc = leaf.reader().maxDoc();
        int position = 0;
        int from = 0;
        while (position < parentCount) {
            if (matched[position]) {
                position++;
                continue;
            }
            from = Math.max(from, firstChild[position]);
            if (from >= parentDocs[position]) {
                position++;
                continue;
            }
            int to = Math.min(from + childWindow, maxDoc);
            int last = position;
            while (last + 1 < parentCount && firstChild[last + 1] < to) {
                last++;
            }
            checkForEarlyTermination.run();
            runChildWindow(leaf, new DocWindow(leaf, from, to), parentDocs, firstChild, matched, position, last, nested);
            from = to;
        }
    }

    private void runChildWindow(
        LeafReaderContext leaf,
        DocWindow window,
        int[] parentDocs,
        int[] firstChild,
        boolean[] matched,
        int firstParent,
        int lastParent,
        BitSet nested
    ) throws IOException {
        mask.clear();
        for (int p = firstParent; p <= lastParent; p++) {
            int start = Math.max(firstChild[p], window.from());
            int end = Math.min(parentDocs[p], window.to());
            if (start < end) {
                mask.set(start - window.from(), end - window.from());
            }
        }
        childDocs.clear();
        DocIdSetIterator nestedDocs = new BitSetIterator(nested, 0);
        if (nestedDocs.docID() < window.from()) {
            nestedDocs.advance(window.from());
        }
        if (nestedDocs.docID() < window.to()) {
            nestedDocs.intoBitSet(window.to(), childDocs, window.from());
        }
        mask.and(childDocs);
        childBatch.reset(window, leaf.reader().getLiveDocs());
        childBatch.selection().and(mask);
        if (childBatch.selection().isEmpty()) {
            return;
        }
        if (childStage != null) {
            childStage.run(childBatch);
        }
        int p = firstParent;
        for (int survivor : childBatch.selection().docs()) {
            while (parentDocs[p] <= survivor) {
                p++;
            }
            matched[p] = true;
        }
    }

    private static int firstChildOf(BitSet roots, int parent) {
        return parent == 0 ? 0 : roots.prevSetBit(parent - 1) + 1;
    }

    @Override
    public void prepare(LeafReaderContext leaf) throws IOException {
        if (childStage != null) {
            childStage.prepare(leaf);
        }
    }

    @Override
    public int nextCandidate(LeafReaderContext leaf, int from) throws IOException {
        if (negated || childStage == null || parents == null) {
            return from;
        }
        BitSet roots = parents.getBitSet(leaf);
        if (roots == null || children.getBitSet(leaf) == null) {
            return DocIdSetIterator.NO_MORE_DOCS;
        }
        int firstParent = from >= roots.length() ? DocIdSetIterator.NO_MORE_DOCS : roots.nextSetBit(from);
        if (firstParent == DocIdSetIterator.NO_MORE_DOCS) {
            return DocIdSetIterator.NO_MORE_DOCS;
        }
        int child = childStage.nextCandidate(leaf, firstChildOf(roots, firstParent));
        if (child == DocIdSetIterator.NO_MORE_DOCS) {
            return DocIdSetIterator.NO_MORE_DOCS;
        }
        return Math.max(from, roots.nextSetBit(child));
    }

    @Override
    public void close() {
        Releasables.close(childStage, childBatch);
    }
}
