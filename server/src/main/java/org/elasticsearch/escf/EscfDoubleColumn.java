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
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;

/**
 * An ESCF column whose values are all {@code double}s (JSON floats and doubles upcast to 64-bit raw bits). A value
 * whose spelling is not its canonical rendering carries that spelling in {@link #lexicalForms}; {@link #getStringValue}
 * answers with that spelling, and with the canonical {@code Double.toString} rendering for every other row, while
 * {@link #getDoubleValue} is unaffected (see {@link EscfColumnData#lexicalForms()}).
 */
final class EscfDoubleColumn extends AbstractFixed64Column {

    /** One row per document, zero-length where the canonical rendering is the spelling; {@code null} when no row has one. */
    @Nullable
    private final EscfStringColumn lexicalForms;

    EscfDoubleColumn(int docCount, FixedBitSet validity, BytesReference data) {
        this(docCount, validity, data, null);
    }

    EscfDoubleColumn(int docCount, FixedBitSet validity, BytesReference data, @Nullable EscfStringColumn lexicalForms) {
        super(docCount, validity, data, SourceValueType.DOUBLE);
        assert lexicalForms == null || lexicalForms.docCount() == docCount
            : "lexical forms have " + (lexicalForms == null ? 0 : lexicalForms.docCount()) + " rows, column has " + docCount;
        this.lexicalForms = lexicalForms;
    }

    @Override
    public byte kind() {
        return EscfColumnKind.DOUBLE;
    }

    @Override
    byte typeByteForPresent(int row) {
        return SourceValueType.DOUBLE;
    }

    @Override
    float toFloat(long raw) {
        return (float) Double.longBitsToDouble(raw);
    }

    @Override
    public double getDoubleValue(int row) {
        return Double.longBitsToDouble(rawLong(row));
    }

    @Override
    public Text getStringValue(int row) {
        if (hasLexicalForm(row) == false) {
            return new Text(Double.toString(getDoubleValue(row)));
        }
        return lexicalForms.getStringValue(row);
    }

    private boolean hasLexicalForm(int row) {
        return lexicalForms != null && lexicalForms.valueLength(row) > 0;
    }

    @Override
    public EscfColumnCursor cursor() {
        return new DoubleCursor(this);
    }

    /**
     * A cursor over the stored spellings alone, row for row with the values, for a caller that reads the values some other way; a
     * row without a stored spelling has a zero {@link EscfColumnCursor#valueLength()}. {@code null} when no row has one.
     */
    @Nullable
    EscfColumnCursor lexicalFormsCursor() {
        return lexicalForms == null ? null : lexicalForms.cursor();
    }

    /**
     * The cursor of a DOUBLE column. The stored spellings are a column of their own, row for row with the values, so a cursor over
     * them walks along with this one; it is only moved when a spelling is read.
     */
    static final class DoubleCursor extends Fixed64Cursor {

        @Nullable
        private final AbstractVarColumn.VarCursor lexicalForms;

        DoubleCursor(EscfDoubleColumn column) {
            super(column);
            this.lexicalForms = column.lexicalForms == null ? null : new AbstractVarColumn.VarCursor(column.lexicalForms);
        }

        private DoubleCursor(DoubleCursor other) {
            super(other);
            this.lexicalForms = other.lexicalForms == null ? null : other.lexicalForms.copy();
        }

        @Override
        public DoubleCursor copy() {
            return new DoubleCursor(this);
        }

        @Override
        public double doubleValue() {
            return Double.longBitsToDouble(rawLong());
        }

        @Override
        public float floatValue() {
            return (float) doubleValue();
        }

        @Override
        public Text stringValue() {
            final EscfColumnCursor spelling = lexicalForm();
            return spelling == null ? new Text(Double.toString(doubleValue())) : spelling.stringValue();
        }

        /**
         * The stored spelling of the current value, or {@code null} when its canonical rendering is its spelling. As with
         * {@link #binaryValue(BytesRef)}, the returned ref may be {@code scratch} itself, and the bytes it points to must not be
         * modified but stay valid as long as the column does.
         */
        @Nullable
        BytesRef lexicalFormBytes(BytesRef scratch) {
            final EscfColumnCursor spelling = lexicalForm();
            return spelling == null ? null : spelling.binaryValue(scratch);
        }

        /** The cursor over the spellings, moved up to this cursor's {@link #row()}; only for a column that has spellings. */
        private EscfColumnCursor lexicalFormsAtRow() {
            lexicalForms.advanceTo(row());
            return lexicalForms;
        }

        @Nullable
        private EscfColumnCursor lexicalForm() {
            final int row = current();
            if (lexicalForms == null) {
                return null;
            }
            lexicalForms.advanceTo(row);
            return lexicalForms.valueLength() > 0 ? lexicalForms : null;
        }
    }

    @Override
    EscfColumn sliceInternal(@Nullable EscfColumnCursor fromCursor, EscfColumnCursor toCursor) {
        final int from = fromCursor == null ? 0 : fromCursor.row();
        final int count = toCursor.row() - from;
        return new EscfDoubleColumn(
            count,
            windowValidity(validity, from, count),
            data.slice(from * 8, count * 8),
            lexicalForms == null ? null : sliceLexicalForms((DoubleCursor) fromCursor, (DoubleCursor) toCursor)
        );
    }

    /** Cuts the spellings of the rows between the cursors, from the cursors over the spellings that walk along with them. */
    private static EscfStringColumn sliceLexicalForms(@Nullable DoubleCursor from, DoubleCursor to) {
        final EscfColumnCursor end = to.lexicalFormsAtRow();
        return (EscfStringColumn) (from == null ? end.slice() : end.slice(from.lexicalFormsAtRow()));
    }

    @Override
    EscfColumnData toColumnData() {
        return EscfColumnData.ofDouble(docCount, validity, data, lexicalForms == null ? null : lexicalForms.toColumnData());
    }
}
