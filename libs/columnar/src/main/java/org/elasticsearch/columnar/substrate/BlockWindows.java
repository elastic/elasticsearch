/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.substrate;

/**
 * Fixed ranges of documents, a power of two in size and starting at document 0, that the columns of a segment line up
 * on: chunks, value blocks and skip entries start where a window starts, so bulk reads, and the compute engine and
 * caches above them, can work one window at a time and touch only that window's data. Writers keep to it as far as
 * their layout allows, and readers do not depend on it.
 *
 * <p>A stream written in document order takes the segment's windows and is told where each document starts; a stream
 * in any other order, such as terms in term order, takes {@link #NONE}. Blocks of a fixed number of values need no
 * telling: on a column with one value per document they end on window starts by construction.
 */
public final class BlockWindows {

    /** For a stream that is not written in document order. */
    public static final BlockWindows NONE = new BlockWindows(-1);

    private final int shift;

    private BlockWindows(int shift) {
        this.shift = shift;
    }

    /** Windows of {@code size} documents, a power of two. */
    public static BlockWindows of(int size) {
        if (size <= 0 || Integer.bitCount(size) != 1) {
            throw new IllegalArgumentException("block window size must be a power of 2, got: " + size);
        }
        return new BlockWindows(Integer.numberOfTrailingZeros(size));
    }

    /** Whether the stream is written in document order. */
    public boolean docOrdered() {
        return shift >= 0;
    }

    /** Documents in a window. */
    public int size() {
        assert docOrdered();
        return 1 << shift;
    }

    /** The window holding {@code doc}. */
    public int windowOf(int doc) {
        assert docOrdered();
        return doc >>> shift;
    }
}
