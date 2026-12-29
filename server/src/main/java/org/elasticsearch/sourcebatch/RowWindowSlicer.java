/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

/**
 * The {@link Slicer} of a source whose storage is addressed by row anyway, such as one backed by Java arrays, so that the number of
 * rows it has moved past is all the state it needs.
 *
 * @param <T> the type of the windows
 */
public abstract class RowWindowSlicer<T> implements Slicer<T> {

    private final int rowCount;
    private int at;

    /** @param rowCount the number of rows of the source */
    protected RowWindowSlicer(int rowCount) {
        this.rowCount = rowCount;
    }

    @Override
    public final void skip(int count) {
        at = Slicer.checkedAdvance(at, count, rowCount);
    }

    @Override
    public final T slice(int count) {
        final int from = at;
        at = Slicer.checkedAdvance(at, count, rowCount);
        return doSlice(from, count);
    }

    /** The view over the {@code count} rows from row {@code from} of the source, which are in its bounds. */
    protected abstract T doSlice(int from, int count);
}
