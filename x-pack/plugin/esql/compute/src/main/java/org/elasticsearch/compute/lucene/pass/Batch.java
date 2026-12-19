/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * What a source pass works on for one window: the window, the {@link Selection} of docs still in play, and the columns loaded for
 * them. A stage asks for a column and gets a block with one position for each doc in play. The first ask loads it from the source;
 * a later ask, after stages have narrowed the selection, is answered from what was loaded by keeping the positions that are still in
 * play, so a field is read once however many stages and the output need it. Moving to the next window releases what was loaded.
 * Not thread safe: one driver owns it.
 */
public final class Batch implements Releasable {
    private final DocColumns source;
    private final Selection selection;
    private final Map<String, Loaded> loaded = new HashMap<>();
    private FixedBitSet competitiveDocs;
    private DocWindow window;
    private PassProfile profile = new PassProfile();
    private boolean closed;

    public Batch(int capacity, DocColumns source) {
        this.source = source;
        this.selection = new Selection(capacity);
    }

    /** Starts the next window with every live doc in play and nothing loaded. */
    public void reset(DocWindow next, Bits live) {
        releaseLoaded();
        window = next;
        selection.reset(next, live);
    }

    public DocWindow window() {
        return window;
    }

    public Selection selection() {
        return selection;
    }

    /**
     * Keeps in play only the docs of this window that {@code competitive} matches. The iterator only moves forward, so one iterator
     * can restrict the consecutive windows of a segment, and it is left on the first doc at or after the end of this window.
     */
    public void restrictTo(DocIdSetIterator competitive) throws IOException {
        int from = window.from();
        if (competitive.docID() < from) {
            competitive.advance(from);
        }
        if (competitive.docID() >= window.to()) {
            selection.clear();
            return;
        }
        if (competitiveDocs == null) {
            competitiveDocs = new FixedBitSet(selection.bits().length());
        } else {
            competitiveDocs.clear();
        }
        competitive.intoBitSet(window.to(), competitiveDocs, from);
        selection.and(competitiveDocs);
    }

    /** {@link #column} for each of {@code fields}, in order. The caller closes the blocks. The selection must not be empty. */
    public Block[] columns(List<String> fields) throws IOException {
        Block[] blocks = new Block[fields.size()];
        boolean loaded = false;
        try {
            for (int i = 0; i < blocks.length; i++) {
                blocks[i] = column(fields.get(i));
            }
            loaded = true;
            return blocks;
        } finally {
            if (loaded == false) {
                Releasables.closeWhileHandlingException(blocks);
            }
        }
    }

    /** The doc ids of the docs in play, as a doc block, see {@link DocColumns#docs}. The caller closes the block. */
    public Block docs() {
        return source.docs(window.leaf(), selection.docs());
    }

    /** {@code field} for each doc in play, one block position per doc. The caller closes the block. The selection must not be empty. */
    public Block column(String field) throws IOException {
        int[] docs = selection.docs();
        Loaded cached = loaded.get(field);
        if (cached != null) {
            if (cached.docs == docs) {
                profile.reused(docs.length);
                cached.block.incRef();
                return cached.block;
            }
            int[] positions = selection.positionsFrom(cached.docs);
            if (positions == null) {
                positions = positionsBetween(cached.docs, docs);
            }
            if (positions != null) {
                profile.reused(docs.length);
                return keep(field, docs, cached.block.filter(false, positions));
            }
            profile.reloaded(docs.length);
        } else {
            profile.loaded(docs.length);
        }
        return keep(field, docs, source.load(field, window.leaf(), docs));
    }

    /** Counts in {@code into}, from now on, the column values asked for: one for each doc in play, for each column. */
    void profileInto(PassProfile into) {
        profile = into;
    }

    private Block keep(String field, int[] docs, Block block) {
        Loaded replaced = loaded.put(field, new Loaded(docs, block));
        if (replaced != null) {
            replaced.block.close();
        }
        block.incRef();
        return block;
    }

    /** Where each of {@code docs} is in {@code from}, or {@code null} if one of them is not there. Both are ascending. */
    private static int[] positionsBetween(int[] from, int[] docs) {
        if (docs.length > from.length) {
            return null;
        }
        int[] positions = new int[docs.length];
        int at = 0;
        for (int i = 0; i < docs.length; i++) {
            while (at < from.length && from[at] < docs[i]) {
                at++;
            }
            if (at == from.length || from[at] != docs[i]) {
                return null;
            }
            positions[i] = at;
        }
        return positions;
    }

    private void releaseLoaded() {
        Releasables.closeWhileHandlingException(Releasables.wrap(loaded.values().stream().map(l -> (Releasable) l.block).toList()));
        loaded.clear();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        releaseLoaded();
        Releasables.close(source);
    }

    private record Loaded(int[] docs, Block block) {}
}
