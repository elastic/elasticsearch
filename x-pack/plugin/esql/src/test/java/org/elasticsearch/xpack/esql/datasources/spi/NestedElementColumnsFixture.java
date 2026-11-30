/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/** Reads the {@link NestedElementColumns} layout back to element grain, for assertions. */
public final class NestedElementColumnsFixture {
    private NestedElementColumnsFixture() {}

    /** A cursor over the layout of {@code leaves} leaves at {@code offset} of {@code blocks}. */
    public static NestedElementColumns.Cursor cursor(Block[] blocks, int offset, int leaves) {
        if (offset < 0 || offset + NestedElementColumns.blocks(leaves) > blocks.length) {
            throw new IllegalArgumentException(
                "a layout of [" + leaves + "] leaves at [" + offset + "] does not fit in [" + blocks.length + "] blocks"
            );
        }
        Block[] values = new Block[leaves];
        Block[] counts = new Block[leaves];
        for (int l = 0; l < leaves; l++) {
            values[l] = blocks[offset + 1 + 2 * l];
            counts[l] = blocks[offset + 2 + 2 * l];
        }
        return new NestedElementColumns.Cursor(blocks[offset], values, counts);
    }

    /**
     * Element grain again, which the caller owns.
     *
     * @param elementParents per element, the row it belongs to
     * @param elementValues  per leaf, one position per element
     */
    public record Unfolded(IntVector elementParents, Block[] elementValues) implements Releasable {
        @Override
        public void close() {
            Releasables.closeExpectNoException(elementParents);
            Releasables.closeExpectNoException(elementValues);
        }
    }

    /** The layout at {@code offset} of {@code blocks}, over {@code rows} rows, back at element grain. */
    public static Unfolded unfold(Block[] blocks, int offset, int leaves, int rows, BlockFactory blockFactory) {
        NestedElementColumns.Cursor cursor = cursor(blocks, offset, leaves);
        IntVector.Builder parents = null;
        Block.Builder[] builders = new Block.Builder[leaves];
        Block[] built = new Block[leaves];
        try {
            parents = blockFactory.newIntVectorBuilder(rows);
            for (int l = 0; l < leaves; l++) {
                builders[l] = blocks[offset + 1 + 2 * l].elementType().newBlockBuilder(rows, blockFactory);
            }
            for (int r = 0; r < rows; r++) {
                int elements = cursor.row(r);
                for (int e = 0; e < elements; e++) {
                    parents.appendInt(r);
                    for (int l = 0; l < leaves; l++) {
                        cursor.appendElement(l, builders[l]);
                    }
                    cursor.nextElement();
                }
            }
            for (int l = 0; l < leaves; l++) {
                built[l] = builders[l].build();
            }
            return new Unfolded(parents.build(), built);
        } catch (RuntimeException e) {
            Releasables.closeExpectNoException(built);
            throw e;
        } finally {
            Releasables.closeExpectNoException(parents);
            Releasables.closeExpectNoException(builders);
        }
    }
}
