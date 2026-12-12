/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;

/**
 * Finds the children of each parent of a page and loads their fields, for a {@link NestedExpansion}, which decides the rows.
 * It exists so that children can come from somewhere other than Lucene documents. A cursor lives as long as the source that
 * made it, not as long as one expansion: the source opens it again for each expansion and releases what it holds.
 */
interface NestedChildCursor {
    /**
     * Moves to the first child of the parent at {@code position}. Returns {@code false} when that parent has none. Calling it again
     * for the same position starts that parent over.
     */
    boolean enter(int position);

    /**
     * Records the current child as number {@code ordinal} of the batch, in the {@code ordinal} slot of each array of {@code handles},
     * and moves to the next child of the same parent. Returns {@code false} when the recorded child was the parent's last.
     */
    boolean take(int ordinal, int[][] handles);

    /**
     * Starts loading the fields of the first {@code children} recorded in {@code handles}. Called only when at least one field is
     * read.
     */
    void load(int children, int[][] handles);

    /**
     * The fields of the next loaded children, in the order they were recorded: exactly one block per field, every block with the same
     * position count, between one and all of the children not yet given. Only called when at least one field is read. The caller owns
     * the blocks.
     */
    Block[] loaded();

    /**
     * Called exactly once when the expansion this cursor was opened for closes, whether it gave all its rows, was closed early or
     * failed. A cursor that holds blocks it loaded but has not yet given through {@link #loaded} must release them here, as nobody
     * will ask for them.
     */
    void expansionClosed();
}
