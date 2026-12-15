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
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.sourcebatch.SourceRow;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;

/**
 * A single-row view over an {@link EscfBatch}, handed out by its {@link Cursor}. Every getter reads the row from the cursor of its
 * column, which the row cursor moves forward only when the column is read, so a row touching few columns costs only those. All
 * getters are pure reads. The view is only valid while its row cursor stays on the row; once the cursor moves on, reading the view
 * throws, as the column cursors have left the row behind.
 */
final class EscfRow implements SourceRow {

    private final Cursor owner;
    private final int docIndex;

    private EscfRow(Cursor owner, int docIndex) {
        this.owner = owner;
        this.docIndex = docIndex;
    }

    private EscfColumnCursor column(int col) {
        if (owner.current != this) {
            throw new IllegalStateException("row [" + docIndex + "] is read after its row cursor moved on");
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
        return column(col).binaryValue();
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
     * The {@link SourceBatch.RowCursor} of an {@link EscfBatch}. It keeps one {@link EscfColumnCursor} per column, created and moved
     * forward on the first read of the column in a row, so rows are read in one forward walk over each column they touch. A
     * {@link #copy()} copies the cursors of the columns read so far.
     */
    static final class Cursor implements SourceBatch.RowCursor {

        private final EscfBatch batch;
        private final EscfColumnCursor[] columns;
        /** The last row moved to, which no later row may come before. */
        private int at;
        private EscfRow current;

        Cursor(EscfBatch batch) {
            this.batch = batch;
            this.columns = new EscfColumnCursor[batch.columnCount()];
        }

        private Cursor(EscfBatch batch, EscfColumnCursor[] columns, int at) {
            this.batch = batch;
            this.columns = columns;
            this.at = at;
        }

        @Override
        public SourceRow advanceTo(int docIndex) {
            if (docIndex < 0 || docIndex >= batch.docCount()) {
                throw new IndexOutOfBoundsException("docIndex " + docIndex + " out of range [0, " + batch.docCount() + ")");
            }
            if (docIndex < at) {
                throw new IllegalArgumentException("cannot move a row cursor from row [" + at + "] back to [" + docIndex + "]");
            }
            if (current != null && current.docIndex == docIndex) {
                return current;
            }
            at = docIndex;
            return current = new EscfRow(this, docIndex);
        }

        @Override
        public Cursor copy() {
            final EscfColumnCursor[] copies = new EscfColumnCursor[columns.length];
            for (int c = 0; c < columns.length; c++) {
                copies[c] = columns[c] == null ? null : columns[c].copy();
            }
            return new Cursor(batch, copies, at);
        }

        private EscfColumnCursor columnAt(int col, int docIndex) {
            final EscfColumnCursor cursor = cursor(col);
            cursor.advanceTo(docIndex);
            return cursor;
        }

        private EscfColumnCursor cursor(int col) {
            EscfColumnCursor cursor = columns[col];
            if (cursor == null) {
                cursor = columns[col] = batch.column(col).cursor();
            }
            return cursor;
        }

        @Override
        public String toString() {
            return "EscfRow.Cursor[" + at + "]";
        }
    }
}
