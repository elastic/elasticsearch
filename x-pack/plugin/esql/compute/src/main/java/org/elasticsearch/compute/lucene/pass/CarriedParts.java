/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.List;

/**
 * The carried columns of the windows a source operator has collected docs from and not yet put in a page. The docs of a window go
 * to the operator and the columns loaded for them wait here, so a page can be built from the docs and the columns together.
 */
public final class CarriedParts implements Releasable {
    private final List<Block[]> parts = new ArrayList<>();

    /** Keeps the columns of one window, one block per carried column. Takes ownership of the blocks. */
    public void add(Block[] part) {
        parts.add(part);
    }

    /**
     * The columns for the first {@code positions} docs collected since the last call, one block per carried column. The parts are
     * joined and cut to {@code positions}, because a limit can stop the source inside a window. The caller closes the blocks.
     */
    public Block[] take(int positions, List<ElementType> types, BlockFactory blockFactory) {
        if (types.isEmpty()) {
            return new Block[0];
        }
        List<Block[]> taken = new ArrayList<>(parts);
        parts.clear();
        try {
            int available = 0;
            for (Block[] part : taken) {
                available += part[0].getPositionCount();
            }
            if (available < positions) {
                throw new IllegalStateException("[" + available + "] carried positions for [" + positions + "] docs");
            }
            if (taken.size() == 1 && available == positions) {
                Block[] only = taken.get(0);
                taken.clear();
                return only;
            }
            return join(taken, positions, types, blockFactory);
        } finally {
            for (Block[] part : taken) {
                Releasables.closeWhileHandlingException(part);
            }
        }
    }

    private static Block[] join(List<Block[]> parts, int positions, List<ElementType> types, BlockFactory blockFactory) {
        Block[] joined = new Block[types.size()];
        boolean built = false;
        try {
            for (int column = 0; column < joined.length; column++) {
                try (Block.Builder builder = types.get(column).newBlockBuilder(positions, blockFactory)) {
                    int remaining = positions;
                    for (Block[] part : parts) {
                        int count = Math.min(part[column].getPositionCount(), remaining);
                        if (count > 0) {
                            builder.copyFrom(part[column], 0, count);
                            remaining -= count;
                        }
                    }
                    joined[column] = builder.build();
                }
            }
            built = true;
            return joined;
        } finally {
            if (built == false) {
                Releasables.closeWhileHandlingException(joined);
            }
        }
    }

    @Override
    public void close() {
        for (Block[] part : parts) {
            Releasables.closeWhileHandlingException(part);
        }
        parts.clear();
    }
}
