/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.pass;

import org.apache.lucene.util.Bits;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * What a source pass works on for one window: the window, the {@link Selection} of positions still in play, and the columns loaded
 * for them. A stage asks for a column and gets a block with one value for each position in play. The first ask loads it from the source;
 * a later ask, after stages have narrowed the selection, is answered from what was loaded by keeping the positions that are still in
 * play, so a field is read once however many stages and the output need it. Moving to the next window releases what was loaded.
 * Not thread safe: one driver owns it.
 */
public final class Batch implements Releasable {
    private final BatchColumns source;
    private final Selection selection;
    private final Map<String, Loaded> loaded = new HashMap<>();
    private Window window;
    private boolean closed;

    public Batch(int capacity, BatchColumns source) {
        this.source = source;
        this.selection = new Selection(capacity);
    }

    /** Starts the next window with every live position in play and nothing loaded. */
    public void reset(Window next, @Nullable Bits live) {
        releaseLoaded();
        window = next;
        selection.reset(next, live);
    }

    public Window window() {
        return window;
    }

    public Selection selection() {
        return selection;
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

    /** {@code field} for each position in play, one block position each. The caller closes the block. The selection must not be empty. */
    public Block column(String field) throws IOException {
        int[] docs = selection.docs();
        Loaded cached = loaded.get(field);
        if (cached != null) {
            if (cached.docs == docs) {
                cached.block.incRef();
                return cached.block;
            }
            int[] positions = selection.positionsFrom(cached.docs);
            if (positions == null) {
                positions = positionsBetween(cached.docs, docs);
            }
            if (positions != null) {
                return keep(field, docs, cached.block.filter(false, positions));
            }
        }
        return keep(field, docs, source.load(field, window, docs));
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
    @Nullable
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
