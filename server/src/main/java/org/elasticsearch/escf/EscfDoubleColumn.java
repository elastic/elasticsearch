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
 * whose spelling is not its canonical rendering carries that spelling in {@link #lexicalForms}; {@link DoubleCursor#stringValue}
 * answers with that spelling, and with the canonical {@code Double.toString} rendering for every other row, while
 * {@link DoubleCursor#doubleValue} is unaffected (see {@link EscfColumnData#lexicalForms()}).
 */
final class EscfDoubleColumn extends AbstractFixed64Column {

    /** One row per value, zero-length where the canonical rendering is the spelling; {@code null} when no value has one. */
    @Nullable
    private final EscfStringColumn lexicalForms;

    EscfDoubleColumn(int docCount, FixedBitSet validity, BytesReference data) {
        this(docCount, validity, data, null);
    }

    EscfDoubleColumn(int docCount, FixedBitSet validity, BytesReference data, @Nullable EscfStringColumn lexicalForms) {
        super(docCount, validity, data);
        assert lexicalForms == null || lexicalForms.docCount() == valueCount
            : "lexical forms have " + (lexicalForms == null ? 0 : lexicalForms.docCount()) + " rows, column has " + valueCount + " values";
        this.lexicalForms = lexicalForms;
    }

    @Override
    public byte kind() {
        return EscfColumnKind.DOUBLE;
    }

    @Override
    float toFloat(long raw) {
        return (float) Double.longBitsToDouble(raw);
    }

    @Override
    public DoubleCursor cursor() {
        return new DoubleCursor(this);
    }

    /**
     * The cursor of a DOUBLE column, which walks the lexical forms, when there are any, in step with the values: the lexical forms
     * hold one row per value, so their cursor stands on the current row's value index.
     */
    static final class DoubleCursor extends Fixed64Cursor {

        @Nullable
        private final EscfColumnCursor lexicalForms;

        DoubleCursor(EscfDoubleColumn column) {
            super(column);
            this.lexicalForms = column.lexicalForms == null ? null : column.lexicalForms.cursor();
        }

        private DoubleCursor(DoubleCursor other) {
            super(other);
            this.lexicalForms = other.lexicalForms == null ? null : other.lexicalForms.copy();
        }

        @Override
        public DoubleCursor copy() {
            return new DoubleCursor(this);
        }

        /** The lexical forms cursor moved to the value boundary this cursor stands at. */
        private EscfColumnCursor lexicalFormsAtBoundary() {
            lexicalForms.advanceTo(valuesBefore());
            return lexicalForms;
        }

        @Override
        byte typeByteForPresent() {
            return SourceValueType.DOUBLE;
        }

        @Override
        public double doubleValue() {
            return Double.longBitsToDouble(rawLong());
        }

        @Override
        public Text stringValue() {
            final EscfColumnCursor spelling = lexicalForm();
            return spelling == null ? new Text(Double.toString(doubleValue())) : spelling.stringValue();
        }

        /** The stored spelling of the current value, or {@code null} when its canonical rendering is its spelling. */
        @Nullable
        BytesRef lexicalFormBytes() {
            final EscfColumnCursor spelling = lexicalForm();
            return spelling == null ? null : spelling.binaryValue();
        }

        @Nullable
        private EscfColumnCursor lexicalForm() {
            if (lexicalForms == null) {
                return null;
            }
            lexicalForms.advanceTo(denseRowIndex());
            return lexicalForms.valueLength() > 0 ? lexicalForms : null;
        }
    }

    @Override
    EscfColumn sliceInternal(EscfColumnCursor from, EscfColumnCursor to) {
        final int start = from.boundary();
        final int count = to.boundary() - start;
        final int valueFrom = from.valuesBefore();
        final int values = to.valuesBefore() - valueFrom;
        final EscfStringColumn slicedLexicalForms = lexicalForms == null
            ? null
            : (EscfStringColumn) ((DoubleCursor) to).lexicalFormsAtBoundary().slice(((DoubleCursor) from).lexicalFormsAtBoundary());
        return new EscfDoubleColumn(
            count,
            windowValidity(validity, start, count),
            data.slice(valueFrom * 8, values * 8),
            slicedLexicalForms
        );
    }

    @Override
    EscfColumnData toColumnData() {
        return EscfColumnData.ofDouble(docCount, validity, data, lexicalForms == null ? null : lexicalForms.toColumnData());
    }
}
