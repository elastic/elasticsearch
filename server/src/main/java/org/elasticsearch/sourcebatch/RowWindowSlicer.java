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
 * The {@link Slicer} of a source whose storage is addressed by row anyway, such as one backed by Java arrays, so that the rows it
 * has moved past are all the state it needs.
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
        at = Slicer.end(at, count, rowCount);
    }

    @Override
    public final T slice(int count) {
        final int from = at;
        at = Slicer.end(at, count, rowCount);
        return window(from, count);
    }

    /** The view over the {@code count} rows from row {@code from}. */
    protected abstract T window(int from, int count);
}
