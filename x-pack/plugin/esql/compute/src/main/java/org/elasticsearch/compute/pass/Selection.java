/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.pass;

import org.apache.lucene.util.Bits;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.core.Nullable;

import java.util.ArrayList;
import java.util.List;

/**
 * The positions of one window that are still in play. The methods call a position a doc, because a Lucene source numbers its
 * positions by doc id. They are kept as a bit set, where bit {@code i} is position {@code from + i}, and as an ascending array of
 * doc ids that is worked out from the bits the first time a stage asks. Once there is an array, narrowing by position updates only
 * the array, and the bits are brought up to date the next time somebody reads them. A stage that narrows the selection by position
 * leaves the positions it kept, which lets what was loaded for the docs before be remapped to the docs now by composing those
 * positions, without comparing doc ids. Not thread safe: one driver owns it.
 */
public final class Selection {
    private final FixedBitSet bits;
    private int from;
    private int[] docs;
    private boolean bitsStale;
    private final List<int[]> docsBefore = new ArrayList<>();
    private final List<int[]> keptBefore = new ArrayList<>();

    public Selection(int capacity) {
        this.bits = new FixedBitSet(capacity);
    }

    /** Puts every doc of {@code window} that {@code live} accepts in play, and nothing past the window. */
    public void reset(Window window, @Nullable Bits live) {
        from = window.from();
        bits.clear();
        bits.set(0, window.length());
        if (live != null) {
            live.applyMask(bits, from);
        }
        docs = null;
        bitsStale = false;
        forgetLineage();
    }

    public int from() {
        return from;
    }

    /** The docs in play as bits. A caller reads them and changes them only through the methods of this class. */
    public FixedBitSet bits() {
        if (bitsStale) {
            bits.clear();
            for (int doc : docs) {
                bits.set(doc - from);
            }
            bitsStale = false;
        }
        return bits;
    }

    public boolean isEmpty() {
        return docs != null ? docs.length == 0 : bits.scanIsEmpty();
    }

    public int count() {
        return docs != null ? docs.length : bits.cardinality();
    }

    /** The ascending doc ids of the leaf in play. The array stays the same until the selection is narrowed. */
    public int[] docs() {
        if (docs == null) {
            int[] listed = new int[bits.cardinality()];
            if (listed.length > 0) {
                int written = bits.intoArray(0, bits.length(), from, listed);
                assert written == listed.length : "[" + written + "] docs listed for [" + listed.length + "] bits";
            }
            docs = listed;
        }
        return docs;
    }

    /**
     * Keeps the docs at {@code kept}, ascending positions in {@link #docs()}. A call that keeps every doc changes nothing. The step is
     * remembered, until the selection changes some other way, so {@link #positionsFrom} can map the docs before it to the docs now.
     */
    public void narrowTo(int[] kept) {
        int[] old = docs();
        if (kept.length == old.length) {
            return;
        }
        int[] next = new int[kept.length];
        for (int i = 0; i < kept.length; i++) {
            next[i] = old[kept[i]];
        }
        docsBefore.add(old);
        keptBefore.add(kept);
        docs = next;
        bitsStale = true;
    }

    /** Puts no doc in play. */
    public void clear() {
        bits.clear();
        docs = new int[0];
        bitsStale = false;
        forgetLineage();
    }

    /** Keeps the docs that are also in {@code other}, which has the same layout as {@link #bits()}. */
    public void and(FixedBitSet other) {
        bits().and(other);
        docs = null;
        forgetLineage();
    }

    /** Puts in play exactly the docs in {@code replacement}, which has the same layout as {@link #bits()}. */
    public void replaceBits(FixedBitSet replacement) {
        bits.clear();
        bits.or(replacement);
        docs = null;
        bitsStale = false;
        forgetLineage();
    }

    /**
     * For each doc in play now, its position in {@code earlier}, an array that {@link #docs()} returned before narrowings by
     * position, or {@link #docs()} itself. {@code null} when {@code earlier} is not an array this selection returned since it was
     * last reset or changed some other way.
     */
    @Nullable
    public int[] positionsFrom(int[] earlier) {
        int[] now = docs();
        if (earlier == now) {
            int[] same = new int[now.length];
            for (int i = 0; i < same.length; i++) {
                same[i] = i;
            }
            return same;
        }
        int start = -1;
        for (int i = 0; i < docsBefore.size(); i++) {
            if (docsBefore.get(i) == earlier) {
                start = i;
                break;
            }
        }
        if (start < 0) {
            return null;
        }
        int[] positions = keptBefore.get(start);
        for (int i = start + 1; i < keptBefore.size(); i++) {
            int[] next = keptBefore.get(i);
            int[] composed = new int[next.length];
            for (int j = 0; j < next.length; j++) {
                composed[j] = positions[next[j]];
            }
            positions = composed;
        }
        return positions;
    }

    private void forgetLineage() {
        docsBefore.clear();
        keptBefore.clear();
    }
}
