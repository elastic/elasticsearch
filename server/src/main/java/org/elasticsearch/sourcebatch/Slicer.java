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
 * Cuts consecutive windows off a source, front to back: each call moves past the next rows of the source, either skipping them or
 * returning a view over them. Cutting windows in one forward walk rather than at row numbers leaves the source free to back its
 * slicer with encodings that cannot be addressed by row.
 *
 * @param <T> the type of the windows
 */
public interface Slicer<T> {

    /**
     * Moves past the next {@code count} rows without cutting them.
     *
     * @throws IllegalArgumentException  if {@code count} is negative
     * @throws IndexOutOfBoundsException if fewer than {@code count} rows remain
     */
    void skip(int count);

    /**
     * Returns a view over the next {@code count} rows, sharing the source's backing data, and moves past them.
     *
     * @throws IllegalArgumentException  if {@code count} is negative
     * @throws IndexOutOfBoundsException if fewer than {@code count} rows remain
     */
    T slice(int count);

    /**
     * Checks that {@code count} more rows remain after the first {@code at} of {@code rowCount}, as {@link #skip} and {@link #slice}
     * require, and returns the row past them.
     */
    static int checkedAdvance(int at, int count, int rowCount) {
        if (count < 0) {
            throw new IllegalArgumentException("cannot move a slicer back by [" + count + "] rows");
        }
        if (count > rowCount - at) {
            throw new IndexOutOfBoundsException("cannot move past [" + count + "] rows from row [" + at + "] of [" + rowCount + "]");
        }
        return at + count;
    }
}
