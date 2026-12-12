/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElements;

/**
 * The children of a dataset's list-of-objects column: the elements a reader packed into that column's own channel of each page
 * ({@link NestedElements}). The elements of a page are unpacked once, when its expansion opens, into one block per requested
 * field with one position per element, and released when the expansion closes. The rows each expanded row repeats carry the
 * column as nulls, so the packed elements of a parent are not copied onto every one of its rows.
 * <p>
 * Every element of the whole page is unpacked at once and held until the expansion closes, charged to the breaker, so the memory
 * an expansion holds follows the number of elements in its input page, not the size of the pages it gives.
 * <p>
 * After the expand the column is all null, and {@link NestedElements#hasElements} reads an all-null column as rows with no
 * elements. So whoever plans this operator must ensure nothing downstream reads the column again: a second expand of it, or of
 * another field packed in it, gives one null row per parent rather than an error.
 */
final class DatasetNestedChildren implements NestedChildSource {
    static final String BREAKER_LABEL = "nested_elements";

    private final DriverContext context;
    private final int channel;
    private final String column;
    private final int[] fieldSlots;
    private final ElementType[] types;
    private final NestedExpander expander;
    private final ElementCursor cursor = new ElementCursor();

    /**
     * Expands the elements packed in {@code channel}, read from {@code column}, into the packed fields {@code fieldSlots}, whose
     * element types are {@code types}.
     */
    DatasetNestedChildren(DriverContext context, int channel, String column, int[] fieldSlots, ElementType[] types) {
        checkFields(column, fieldSlots, types);
        this.context = context;
        this.channel = channel;
        this.column = column;
        this.fieldSlots = fieldSlots.clone();
        this.types = types.clone();
        // Elements of a batch are consecutive, so the cursor records nothing per child.
        this.expander = new NestedExpander(context, BREAKER_LABEL, this.types, 0);
    }

    /** Refuses requested fields {@link NestedElements#unpack} cannot read, so a plan fails before any page is read. */
    static void checkFields(String column, int[] fieldSlots, ElementType[] types) {
        if (fieldSlots.length != types.length) {
            throw new IllegalArgumentException(
                "expected one element type per field of [" + column + "], got [" + types.length + "] for [" + fieldSlots.length + "]"
            );
        }
        for (int f = 0; f < types.length; f++) {
            if (NestedElements.SUPPORTED_TYPES.contains(types[f]) == false) {
                throw new IllegalArgumentException(
                    "NESTED_EXPAND cannot read element fields of type [" + types[f] + "] of [" + column + "]"
                );
            }
            if (fieldSlots[f] < 0) {
                throw new IllegalArgumentException(
                    "element field slot of [" + column + "] must not be negative, got [" + fieldSlots[f] + "]"
                );
            }
        }
    }

    @Override
    public NestedExpansion expand(Page page, int maxRows) {
        Block collection = page.getBlock(channel);
        // Throws, naming the column, for a block that is neither elements nor all null, such as a file holding the column as plain
        // values or a reader that ignored the element request: expanding that to null rows would hide wrong results.
        NestedElements.hasElements(column, collection);
        return expander.expand(collection.getPositionCount(), maxRows, () -> cursor.open(collection));
    }

    @Override
    public Page repeated(Page page) {
        Block[] blocks = new Block[page.getBlockCount()];
        boolean built = false;
        try {
            blocks[channel] = context.blockFactory().newConstantNullBlock(page.getPositionCount());
            for (int b = 0; b < blocks.length; b++) {
                if (b != channel) {
                    Block block = page.getBlock(b);
                    block.incRef();
                    blocks[b] = block;
                }
            }
            Page result = new Page(page.batchMetadata(), blocks);
            built = true;
            page.releaseBlocks();
            return result;
        } finally {
            if (built == false) {
                // The page is not taken, so the caller still releases it: release only the null block and the references taken here.
                Releasables.closeExpectNoException(blocks);
            }
        }
    }

    /** Walks the unpacked elements of one page. The elements of the parents of a batch are consecutive. */
    private final class ElementCursor implements NestedChildCursor {
        /** The elements of the page being expanded; {@code null} between expansions. */
        @Nullable
        private NestedElements.Elements elements;
        /** The next element of the entered parent, and the element after its last. */
        private int nextElement;
        private int parentEnd;
        /** The element recorded as the first child of the current batch. */
        private int batchFirst;
        /** The loaded elements not yet given, from {@code loadNext} up to {@code loadEnd}. */
        private int loadNext;
        private int loadEnd;

        /** Unpacks the elements of {@code collection}, once per page, after the expander allowed the expansion to start. */
        NestedChildCursor open(Block collection) {
            assert elements == null : "the elements of the previous page were not released";
            elements = NestedElements.unpack(collection, types, fieldSlots, context.blockFactory());
            return this;
        }

        @Override
        public boolean enter(int position) {
            int[] firstElement = elements.firstElement();
            nextElement = firstElement[position];
            parentEnd = firstElement[position + 1];
            return parentEnd > nextElement;
        }

        @Override
        public boolean take(int ordinal, int[][] handles) {
            if (ordinal == 0) {
                batchFirst = nextElement;
            }
            nextElement++;
            return nextElement < parentEnd;
        }

        @Override
        public void load(int children, int[][] handles) {
            loadNext = batchFirst;
            loadEnd = batchFirst + children;
        }

        /** All the loaded elements at once, as blocks of their own: a slice of the whole block is that block with a new reference. */
        @Override
        public Block[] loaded() {
            Block[] fields = elements.fields();
            Block[] blocks = new Block[fields.length];
            try {
                for (int f = 0; f < fields.length; f++) {
                    blocks[f] = fields[f].slice(loadNext, loadEnd);
                }
                loadNext = loadEnd;
                Block[] result = blocks;
                blocks = null;
                return result;
            } finally {
                if (blocks != null) {
                    Releasables.closeExpectNoException(blocks);
                }
            }
        }

        @Override
        public void expansionClosed() {
            releaseElements();
        }

        private void releaseElements() {
            NestedElements.Elements held = elements;
            elements = null;
            Releasables.closeExpectNoException(held);
        }
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(cursor::releaseElements, expander);
    }
}
