/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnCursor;
import org.elasticsearch.escf.LuceneBinaryColumn;
import org.elasticsearch.escf.LuceneLongColumn;
import org.elasticsearch.index.engine.IndexOperationBatch;

/**
 * Cuts a window given by row numbers out of a sliceable source, for tests that check one window at a time. Each call skips a fresh
 * {@link Slicer} to the window's start and slices the window; production code instead cuts consecutive windows with one slicer.
 */
public final class SliceTestUtils {

    private SliceTestUtils() {}

    /** Slices rows {@code [from, to)} with {@code slicer}, which stands at the start of its source. */
    public static <T> T slice(Slicer<T> slicer, int from, int to) {
        slicer.skip(from);
        return slicer.slice(to - from);
    }

    public static SourceBatch slice(SourceBatch batch, int from, int to) {
        return slice(batch.slicer(), from, to);
    }

    public static MappedColumns slice(MappedColumns columns, int from, int to) {
        return slice(columns.slicer(), from, to);
    }

    public static IndexOperationBatch slice(IndexOperationBatch batch, int from, int to) {
        return slice(batch.slicer(), from, to);
    }

    public static LuceneLongColumn slice(LuceneLongColumn column, int from, int to) {
        return slice(column.slicer(), from, to);
    }

    public static LuceneBinaryColumn slice(LuceneBinaryColumn column, int from, int to) {
        return slice(column.slicer(), from, to);
    }

    /** Slices rows {@code [from, to)} of {@code column} from a copy of a cursor taken at {@code from} to the cursor at {@code to}. */
    public static EscfColumn slice(EscfColumn column, int from, int to) {
        final EscfColumnCursor rows = column.cursor();
        rows.advanceTo(from);
        final EscfColumnCursor start = rows.copy();
        rows.advanceTo(to);
        return rows.slice(start);
    }
}
