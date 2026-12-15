/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.plugins.internal.MeteringModel;
import org.elasticsearch.sourcebatch.SourceValueType;

/**
 * An column whose values are all booleans, held as the value bitset directly (bit set = {@code true}).
 */
final class EscfBoolColumn extends EscfColumn {

    /**
     * Value bitset (bit set = {@code true}) with one bit per present document, or {@code null} when every value is {@code false}.
     * Always zero-based and covers {@code [0, valueCount)} when non-null.
     */
    private final FixedBitSet values;

    EscfBoolColumn(int docCount, FixedBitSet validity, int valueCount, FixedBitSet values) {
        super(docCount, validity, valueCount);
        // Unlike the builder's bitset, which stops at its last true, this one must span the whole column:
        // bitSet() reads it unguarded. windowBitSet is the only producer today and always widens to count.
        assert values == null || values.length() >= valueCount
            : "bool values bitset of " + values.length() + " bits does not cover " + valueCount + " values";
        this.values = values;
    }

    @Override
    public byte kind() {
        return EscfColumnKind.BOOL;
    }

    @Override
    public EscfColumnCursor cursor() {
        return new BoolCursor();
    }

    private final class BoolCursor extends EscfColumnCursor {
        BoolCursor() {
            super(EscfBoolColumn.this);
        }

        private BoolCursor(BoolCursor other) {
            super(other);
        }

        @Override
        public BoolCursor copy() {
            return new BoolCursor(this);
        }

        @Override
        byte typeByteForPresent() {
            return booleanValue() ? SourceValueType.TRUE : SourceValueType.FALSE;
        }

        @Override
        public boolean booleanValue() {
            // values is null or covers [0, valueCount), so no length guard is needed.
            return values != null && values.get(denseRowIndex());
        }

        // A boolean is one bit, which rounds to 0 bytes (SourceValueType.elemDataSize(TRUE/FALSE) == 0).
        @Override
        int sizeOfPresent() {
            return 0;
        }
    }

    @Override
    public void addSizesInBytes(int[] sizes) {}

    @Override
    public void addMeteredSizes(long[] sizes, MeteringModel model) {
        final long booleanBytes = model.booleanBytes();
        if (validity == null) {
            for (int d = 0; d < docCount; d++) {
                sizes[d] += booleanBytes;
            }
            return;
        }
        final EscfColumnCursor present = cursor();
        while (present.nextPresent()) {
            final int d = present.row();
            sizes[d] += booleanBytes;
        }
    }

    @Override
    EscfColumn sliceInternal(EscfColumnCursor fromCursor, EscfColumnCursor toCursor) {
        final int from = fromCursor.boundary();
        final int count = toCursor.boundary() - from;
        final int valueFrom = fromCursor.valuesBefore();
        final int valueCount = toCursor.valuesBefore() - valueFrom;
        return new EscfBoolColumn(count, windowValidity(validity, from, count), valueCount, windowBitSet(values, valueFrom, valueCount));
    }

    @Override
    EscfColumnData toColumnData() {
        // validity and values are already windowed and zero-based; return them directly.
        return EscfColumnData.ofBool(docCount, validity, valueCount, values);
    }
}
