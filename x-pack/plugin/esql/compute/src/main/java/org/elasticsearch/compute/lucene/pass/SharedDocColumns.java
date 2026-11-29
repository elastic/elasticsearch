/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/**
 * Lets the nodes of one tree share what they load. The first node to read a field loads it for the docs it has in play; a
 * later node of the same window has fewer docs in play, which are among those, so it is answered from the loaded block
 * instead of reading the field again. Docs that are not among the loaded ones, such as the next window's, load again and
 * replace what was kept. Each field keeps the block of its last load, so the memory held is one window of one block per
 * field, charged to the breaker like any block. Not thread safe, like the tree that owns it.
 * <p>
 * The arrays of docs a caller passes are kept, so a caller must not change them afterwards. Fields loaded for the same array
 * share it, which lets the positions of a later subset among them be worked out once for all of those fields.
 */
public final class SharedDocColumns implements DocColumns {
    private final DocColumns delegate;
    private final Map<String, Loaded> loaded = new HashMap<>();
    private int[] mappedFrom;
    private int[] mappedDocs;
    private int[] mappedPositions;
    private boolean closed;

    public SharedDocColumns(DocColumns delegate) {
        this.delegate = delegate;
    }

    @Override
    public Block load(String field, LeafReaderContext leaf, int[] docs) throws IOException {
        Loaded cached = loaded.get(field);
        if (cached != null && cached.leaf == leaf) {
            if (cached.docs == docs || Arrays.equals(cached.docs, docs)) {
                cached.block.incRef();
                return cached.block;
            }
            int[] positions = positionsOf(cached.docs, docs);
            if (positions != null) {
                return cached.block.filter(false, positions);
            }
        }
        Block block = delegate.load(field, leaf, docs);
        Loaded replaced = loaded.put(field, new Loaded(leaf, docs, block));
        if (replaced != null) {
            replaced.block.close();
        }
        block.incRef();
        return block;
    }

    private int[] positionsOf(int[] from, int[] docs) {
        if (from == mappedFrom && docs == mappedDocs) {
            return mappedPositions;
        }
        int[] positions = positionsBetween(from, docs);
        mappedFrom = from;
        mappedDocs = docs;
        mappedPositions = positions;
        return positions;
    }

    /** Where each of {@code docs} is in {@code loaded}, or {@code null} if one of them is not there. Both are ascending. */
    private static int[] positionsBetween(int[] loaded, int[] docs) {
        if (docs.length > loaded.length) {
            return null;
        }
        int[] positions = new int[docs.length];
        int at = 0;
        for (int i = 0; i < docs.length; i++) {
            while (at < loaded.length && loaded[at] < docs[i]) {
                at++;
            }
            if (at == loaded.length || loaded[at] != docs[i]) {
                return null;
            }
            positions[i] = at;
        }
        return positions;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        mappedFrom = null;
        mappedDocs = null;
        mappedPositions = null;
        Releasables.close(Releasables.wrap(loaded.values().stream().map(l -> (Releasable) l.block).toList()), delegate);
        loaded.clear();
    }

    private record Loaded(LeafReaderContext leaf, int[] docs, Block block) {}
}
