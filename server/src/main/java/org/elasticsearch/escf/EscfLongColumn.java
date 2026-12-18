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
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.sourcebatch.SourceValueType;

/** An ESCF column whose values are all {@code long}s (JSON ints and longs upcast to 64-bit). */
public final class EscfLongColumn extends AbstractFixed64Column {

    EscfLongColumn(int docCount, FixedBitSet validity, BytesReference data) {
        super(docCount, validity, data, SourceValueType.LONG);
    }

    @Override
    public byte kind() {
        return EscfColumnKind.LONG;
    }

    @Override
    byte typeByteForPresent(int row) {
        return SourceValueType.LONG;
    }

    @Override
    float toFloat(long raw) {
        return (float) raw;
    }

    @Override
    public long getLongValue(int row) {
        return rawLong(row);
    }

    public long longValueAt(int row) {
        return rawLong(row);
    }

    @Override
    public Fixed64Cursor cursor() {
        return new LongCursor(this);
    }

    private static final class LongCursor extends Fixed64Cursor {

        LongCursor(EscfLongColumn column) {
            super(column);
        }

        private LongCursor(LongCursor other) {
            super(other);
        }

        @Override
        public LongCursor copy() {
            return new LongCursor(this);
        }

        @Override
        byte typeByteForPresent() {
            throw new IllegalStateException("typeByteForPresent must never be called for LONG columns, which have a constant type");
        }

        @Override
        public long longValue() {
            return rawLong();
        }

        @Override
        public int intValue() {
            return Math.toIntExact(rawLong());
        }
    }

    @Override
    public DenseLongValuesCursor longValuesCursor() {
        return super.longValuesCursor();
    }

    @Override
    EscfColumn sliceInternal(int from, int count) {
        return new EscfLongColumn(count, windowValidity(validity, from, count), data.slice(from * 8, count * 8));
    }

    @Override
    EscfColumnData toColumnData() {
        return EscfColumnData.ofFixed64(kind(), docCount, validity, data);
    }
}
