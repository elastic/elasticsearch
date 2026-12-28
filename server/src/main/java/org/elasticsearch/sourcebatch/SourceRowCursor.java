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
 * A forward-only cursor over the rows of a {@link SourceBatch}. Reading rows in ascending order lets a column-major batch
 * walk each column once instead of addressing every value by row. A caller that needs to read ahead and come back walks a
 * {@link #copy()} ahead.
 *
 * <p>A cursor is not thread-safe.
 */
public interface SourceRowCursor {

    /**
     * Moves to row {@code docIndex} and returns a reader for it. The row must not be before the one the cursor is on. Staying
     * on the current row is allowed, so a caller can read a row again. The reader is only valid until the cursor moves to
     * another row, and reading it after that throws an {@link IllegalStateException}.
     *
     * @throws IndexOutOfBoundsException if {@code docIndex} is out of {@code [0, docCount())}
     * @throws IllegalArgumentException  if {@code docIndex} is before the row the cursor is on
     */
    SourceRow advanceTo(int docIndex);

    /**
     * An independent cursor standing where this one stands, which costs the same however many rows the cursor has passed. A
     * row that this cursor handed out stays tied to this cursor: moving the copy does not invalidate it.
     */
    SourceRowCursor copy();
}
