/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.filter;

import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.List;

/**
 * A tree whose root also carries columns to the page the source emits. The nodes under it read through {@code columns}, which
 * should be a {@link SharedDocColumns}, so a carried column the filter already loaded is taken from what it loaded.
 */
public final class CarryingDocFilter implements DocFilter, CarriesColumns {
    private final DocFilter root;
    private final DocColumns columns;
    private final List<String> fields;
    private final List<ElementType> types;

    public CarryingDocFilter(DocFilter root, DocColumns columns, List<String> fields, List<ElementType> types) {
        if (fields.size() != types.size()) {
            throw new IllegalArgumentException("a type is needed for each carried field");
        }
        this.root = root;
        this.columns = columns;
        this.fields = List.copyOf(fields);
        this.types = List.copyOf(types);
    }

    @Override
    public void filter(DocWindow window, FixedBitSet inPlay) throws IOException {
        root.filter(window, inPlay);
    }

    @Override
    public List<ElementType> carriedTypes() {
        return types;
    }

    @Override
    public Block[] carry(DocWindow window, int[] docs) throws IOException {
        Block[] blocks = new Block[fields.size()];
        boolean loaded = false;
        try {
            for (int i = 0; i < blocks.length; i++) {
                blocks[i] = columns.load(fields.get(i), window.leaf(), docs);
            }
            loaded = true;
            return blocks;
        } finally {
            if (loaded == false) {
                Releasables.closeWhileHandlingException(blocks);
            }
        }
    }

    @Override
    public void close() {
        Releasables.close(root, columns);
    }
}
