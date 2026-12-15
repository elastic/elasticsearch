/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

/** Reads single rows of a column in tests, each through a fresh {@link EscfColumnCursor}. */
final class ColumnReads {

    private ColumnReads() {}

    /** A fresh cursor over {@code column}, moved to {@code row}. */
    static EscfColumnCursor at(EscfColumn column, int row) {
        final EscfColumnCursor cursor = column.cursor();
        cursor.advanceTo(row);
        return cursor;
    }

    static EscfFloatColumn.FloatCursor at(EscfFloatColumn column, int row) {
        final EscfFloatColumn.FloatCursor cursor = column.cursor();
        cursor.advanceTo(row);
        return cursor;
    }

    static EscfDoubleColumn.DoubleCursor at(EscfDoubleColumn column, int row) {
        final EscfDoubleColumn.DoubleCursor cursor = column.cursor();
        cursor.advanceTo(row);
        return cursor;
    }
}
