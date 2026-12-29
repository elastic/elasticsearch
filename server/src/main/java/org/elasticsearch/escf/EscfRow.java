/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.KeyValueReader;
import org.elasticsearch.sourcebatch.SourceRow;
import org.elasticsearch.sourcebatch.SourceRowCursor;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;

/**
 * A single-row view over an {@link EscfBatch}, handed out by its row {@link Cursor}. Every getter reads through the
 * {@link EscfColumnCursor} of its column, which is moved to the row only when the column is read, so a row costs only the columns
 * that are read from it. The view is only valid while its row cursor stays on the row. Reading it after that throws, as the column
 * cursors it shares with the later rows may have left the row behind.
 */
final class EscfRow implements SourceRow {

    private final Cursor owner;
    private final int docIndex;

    private EscfRow(Cursor owner, int docIndex) {
        this.owner = owner;
        this.docIndex = docIndex;
    }

    /** The cursor of column {@code col}, standing on this row. */
    private EscfColumnCursor column(int col) {
        // the cursor never moves back, so once it has left this row it can't stand on it again
        if (docIndex != owner.at) {
            throw new IllegalStateException("row [" + docIndex + "] is read after its row cursor moved to row [" + owner.at + "]");
        }
        return owner.columnAt(col, docIndex);
    }

    @Override
    public SourceSchema schema() {
        return owner.batch.schema();
    }

    @Override
    public boolean isEmpty() {
        int columnCount = owner.batch.columnCount();
        for (int c = 0; c < columnCount; c++) {
            if (column(c).isPresent()) {
                return false;
            }
        }
        return true;
    }

    // TODO: Remove this once the row-major path (RowSource) is also batch oriented. The batch path sizes all rows in one
    // column sweep through EscfBatch#rowSizesInBytes, which applies the same per-column formula (EscfColumn#sizeInBytes).
    // Summing each row size is inexact.
    @Override
    public int sizeInBytes() {
        int size = 0;
        int columnCount = owner.batch.columnCount();
        for (int col = 0; col < columnCount; col++) {
            size += column(col).sizeInBytes();
        }
        return size;
    }

    @Override
    public byte getTypeByte(int col) {
        if (col < 0 || col >= owner.batch.columnCount()) {
            return SourceValueType.ABSENT;
        }
        return column(col).typeByte();
    }

    @Override
    public boolean isAbsent(int col) {
        if (col < 0 || col >= owner.batch.columnCount()) {
            return true;
        }
        return column(col).isPresent() == false;
    }

    @Override
    public boolean isNull(int col) {
        if (col < 0 || col >= owner.batch.columnCount()) {
            return false;
        }
        return column(col).isNull();
    }

    @Override
    public boolean getBooleanValue(int col) {
        return column(col).booleanValue();
    }

    @Override
    public int getIntValue(int col) {
        return column(col).intValue();
    }

    @Override
    public float getFloatValue(int col) {
        return column(col).floatValue();
    }

    @Override
    public long getLongValue(int col) {
        return column(col).longValue();
    }

    @Override
    public double getDoubleValue(int col) {
        return column(col).doubleValue();
    }

    @Override
    public Text getStringValue(int col) {
        return column(col).stringValue();
    }

    @Override
    public BytesRef getBinaryValue(int col) {
        // a ref of its own per call, as callers may hold on to it
        return column(col).binaryValue(new BytesRef());
    }

    @Override
    public KeyValueReader getKeyValue(int col) {
        return column(col).keyValue();
    }

    @Override
    public ArrayReader getArrayValue(int col) {
        return column(col).arrayValue();
    }

    /**
     * The {@link SourceRowCursor} of an {@link EscfBatch}. It keeps one {@link EscfColumnCursor} per column, created on the
     * first read of the column and moved forward when a later row reads it, so all rows together walk each column they read once.
     *
     * <p>Walking of columns happens lazily on value access.
     * So if a SourceRowCursor is only used to access e.g. 2 out of 100 columns,
     * only those two columns will actually be walked.
     */
    static final class Cursor implements SourceRowCursor {

        private final EscfBatch batch;
        /** The cursor of each column, {@code null} for a column that no row has read yet. */
        private final EscfColumnCursor[] columns;
        /** The row the cursor is on, {@code -1} before the first move. */
        private int at;

        Cursor(EscfBatch batch) {
            this(batch, new EscfColumnCursor[batch.columnCount()], -1);
        }

        private Cursor(EscfBatch batch, EscfColumnCursor[] columns, int at) {
            this.batch = batch;
            this.columns = columns;
            this.at = at;
        }

        @Override
        public SourceRow advanceTo(int docIndex) {
            batch.assertOpen();
            if (docIndex < 0 || docIndex >= batch.docCount()) {
                throw new IndexOutOfBoundsException("docIndex " + docIndex + " out of range [0, " + batch.docCount() + ")");
            }
            if (docIndex < at) {
                throw new IllegalArgumentException("cannot move a row cursor from row [" + at + "] back to row [" + docIndex + "]");
            }
            at = docIndex;
            return new EscfRow(this, docIndex);
        }

        @Override
        public SourceRowCursor copy() {
            batch.assertOpen();
            final EscfColumnCursor[] copies = new EscfColumnCursor[columns.length];
            for (int c = 0; c < columns.length; c++) {
                copies[c] = columns[c] == null ? null : columns[c].copy();
            }
            return new Cursor(batch, copies, at);
        }

        private EscfColumnCursor columnAt(int col, int docIndex) {
            // a cursor created before the batch closed does not go through EscfBatch#column again, which checks this
            batch.assertOpen();
            EscfColumnCursor cursor = columns[col];
            if (cursor == null) {
                columns[col] = batch.column(col).cursor();
                cursor = columns[col];
            }
            cursor.advanceTo(docIndex);
            return cursor;
        }

        @Override
        public String toString() {
            return "EscfRow.Cursor[" + at + "]";
        }
    }
}
