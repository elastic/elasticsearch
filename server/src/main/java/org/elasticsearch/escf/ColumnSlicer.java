/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.sourcebatch.Slicer;

/**
 * A {@link Slicer} over the rows of an {@link EscfColumn}, for the columns that wrap one. It walks one cursor over the column and
 * cuts each window from a copy of the cursor, taken where the window starts, to the cursor.
 *
 * @param <T> the type of the wrapping column
 */
abstract class ColumnSlicer<T> implements Slicer<T> {

    private final EscfColumn column;
    private final EscfColumnCursor rows;
    private int at;

    ColumnSlicer(EscfColumn column) {
        this.column = column;
        this.rows = column.cursor();
        rows.advanceTo(0); // a slice cannot start at a cursor that has not moved
    }

    @Override
    public final void skip(int count) {
        at = Slicer.checkedAdvance(at, count, column.docCount());
        rows.advanceTo(at);
    }

    @Override
    public final T slice(int count) {
        final int from = at;
        final EscfColumnCursor start = rows.copy();
        skip(count);
        return wrap(from, rows.slice(start));
    }

    /** Wraps {@code rows}, the window of the column that starts at row {@code from}. */
    abstract T wrap(int from, EscfColumn rows);
}
