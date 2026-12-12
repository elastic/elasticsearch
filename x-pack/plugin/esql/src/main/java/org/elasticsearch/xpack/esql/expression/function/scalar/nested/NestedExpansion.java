/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * The rows of the parents of one page: one row per child in parent order, and one row of nulls for a parent without children.
 * It keeps its place in the parents, so a parent with more children than {@code maxRows} is read over several calls. The
 * {@link NestedChildCursor} says which children each parent has and loads their fields.
 */
final class NestedExpansion implements Releasable {
    private static final int MIN_BUFFER_ROWS = 16;

    /** Rows taken between checks for cancellation. */
    private static final int CANCELLATION_CHECK_ROWS = 1024;

    /**
     * A page of rows {@link #next} gives: row {@code i} of the page belongs to the parent at position
     * {@code positions[offset + i]}. {@code fields} holds a block of {@code count} rows for each child field and is owned
     * by the caller. {@code positions} is only valid until the next call to {@link #next}.
     */
    record Rows(int[] positions, int offset, int count, Block[] fields) {}

    private final DriverContext context;
    private final ElementType[] types;
    private final NestedChildCursor cursor;
    private final int parents;
    private final int maxRows;
    private final NestedExpander.Buffers buffers;
    private final Runnable onClose;
    private int[] rowParents;
    private int[] rowChildren;
    private int rows;
    private int children;
    private int nextRow;
    private boolean closed;

    private int parent;
    private boolean entered;
    private boolean hasChildren;

    NestedExpansion(
        DriverContext context,
        ElementType[] types,
        NestedChildCursor cursor,
        int parents,
        int maxRows,
        NestedExpander.Buffers buffers,
        Runnable onClose
    ) {
        this.context = context;
        this.types = types;
        this.cursor = cursor;
        this.parents = parents;
        this.maxRows = maxRows;
        this.buffers = buffers;
        this.onClose = onClose;
        useBuffers();
    }

    private void useBuffers() {
        this.rowParents = buffers.rowParents;
        this.rowChildren = buffers.rowChildren;
    }

    boolean hasNext() {
        return closed == false && (nextRow < rows || parent < parents);
    }

    /**
     * The next rows, at most {@code maxRows} of them, fewer when the cursor gives the children it loaded in several parts.
     */
    Rows next() {
        context.checkForEarlyTermination();
        if (nextRow == rows) {
            fill();
        }
        int start = nextRow;
        if (types.length == 0) {
            nextRow = rows;
            return new Rows(rowParents, start, rows - start, new Block[0]);
        }
        if (children == 0) {
            nextRow = rows;
            return new Rows(rowParents, start, rows - start, nulls(rows - start));
        }
        Block[] loaded = cursor.loaded();
        try {
            assert loadedAsDocumented(loaded);
            int available = loaded[0].getPositionCount();
            int end = start;
            for (int taken = 0; end < rows && (rowChildren[end] < 0 || taken < available); end++) {
                if (rowChildren[end] >= 0) {
                    taken++;
                }
            }
            nextRow = end;
            Block[] fields = fields(loaded, start, end);
            loaded = null;
            return new Rows(rowParents, start, end - start, fields);
        } finally {
            if (loaded != null) {
                Releasables.closeExpectNoException(loaded);
            }
        }
    }

    /** One block per field, all with the same position count, as {@link NestedChildCursor#loaded} promises. */
    private boolean loadedAsDocumented(Block[] loaded) {
        assert loaded.length == types.length : "expected [" + types.length + "] blocks but the cursor gave [" + loaded.length + "]";
        for (Block block : loaded) {
            assert block.getPositionCount() == loaded[0].getPositionCount()
                : "blocks of [" + block.getPositionCount() + "] and [" + loaded[0].getPositionCount() + "] positions";
        }
        return true;
    }

    private Block[] nulls(int count) {
        Block[] nulls = new Block[types.length];
        try {
            for (int f = 0; f < nulls.length; f++) {
                nulls[f] = context.blockFactory().newConstantNullBlock(count);
            }
            Block[] result = nulls;
            nulls = null;
            return result;
        } finally {
            if (nulls != null) {
                Releasables.closeExpectNoException(nulls);
            }
        }
    }

    /** The fields of rows {@code start} to {@code end}, which take their children from {@code loaded} in order. */
    private Block[] fields(Block[] loaded, int start, int end) {
        int count = end - start;
        if (count == loaded[0].getPositionCount()) {
            return loaded;
        }
        Block.Builder[] builders = new Block.Builder[types.length];
        Block[] blocks = new Block[types.length];
        try {
            for (int f = 0; f < builders.length; f++) {
                builders[f] = types[f].newBlockBuilder(count, context.blockFactory());
            }
            int from = 0;
            for (int row = start; row < end;) {
                if (rowChildren[row] < 0) {
                    for (Block.Builder builder : builders) {
                        builder.appendNull();
                    }
                    row++;
                    continue;
                }
                int run = row;
                while (row < end && rowChildren[row] >= 0) {
                    row++;
                }
                for (int f = 0; f < builders.length; f++) {
                    builders[f].copyFrom(loaded[f], from, from + row - run);
                }
                from += row - run;
            }
            for (int f = 0; f < blocks.length; f++) {
                blocks[f] = builders[f].build();
            }
            Releasables.closeExpectNoException(loaded);
            Block[] result = blocks;
            blocks = null;
            return result;
        } finally {
            Releasables.closeExpectNoException(builders);
            if (blocks != null) {
                Releasables.closeExpectNoException(blocks);
            }
        }
    }

    /**
     * Takes the rows of the next {@code maxRows} children and parents without children, and has the cursor load the children.
     * A parent is split across batches only when it has more than {@code maxRows} children. It then starts a batch of its own, and
     * the batch holding its last children ends with it, so it never shares a batch with another parent.
     */
    private void fill() {
        boolean resumed = entered;
        int parentStartRows = 0;
        int parentStartChildren = 0;
        rows = 0;
        children = 0;
        nextRow = 0;
        while (rows < maxRows && parent < parents) {
            if (rows > 0 && rows % CANCELLATION_CHECK_ROWS == 0) {
                context.checkForEarlyTermination();
            }
            if (entered == false) {
                if (resumed) {
                    break;
                }
                entered = true;
                hasChildren = cursor.enter(parent);
                parentStartRows = rows;
                parentStartChildren = children;
            }
            if (rows == rowParents.length) {
                buffers.grow(Math.min(maxRows, Math.max(MIN_BUFFER_ROWS, rows * 2)));
                useBuffers();
            }
            rowParents[rows] = parent;
            if (hasChildren == false) {
                rowChildren[rows++] = -1;
                parent++;
                entered = false;
                continue;
            }
            rowChildren[rows++] = children;
            if (cursor.take(children++, buffers.handles) == false) {
                parent++;
                entered = false;
            }
        }
        if (entered && parentStartRows > 0) {
            rows = parentStartRows;
            children = parentStartChildren;
            entered = false;
        }
        if (types.length > 0 && children > 0) {
            cursor.load(children, buffers.handles);
        }
    }

    @Override
    public void close() {
        if (closed == false) {
            closed = true;
            try {
                cursor.expansionClosed();
            } finally {
                onClose.run();
            }
        }
    }
}
