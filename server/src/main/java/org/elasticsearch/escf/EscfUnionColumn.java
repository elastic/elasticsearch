/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IntsRef;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.plugins.internal.MeteringModel;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.InlineArrayReader;
import org.elasticsearch.sourcebatch.KeyValueReader;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;
import org.elasticsearch.xcontent.XContentString;

/**
 * A heterogeneous ESCF column: a {@link SourceValueType} vector gives the type of each present row's value, and a
 * dense value buffer delimited by a {@code (valueCount + 1)}-entry offset vector holds the payload. Both hold one entry per
 * present document, in document order. Zero-byte types (NULL/TRUE/FALSE) occupy no payload, fixed numerics (LONG/DOUBLE)
 * occupy 8 bytes, and variable types occupy their offset-delta bytes. Array and key-value rows are stored as
 * inline bytes and read with {@link InlineArrayReader} / {@link KeyValueReader}.
 */
final class EscfUnionColumn extends EscfColumn {

    private final BytesRef typeVec;
    private final IntsRef offsets;
    private final BytesReference data;

    EscfUnionColumn(int docCount, FixedBitSet validity, BytesRef typeVec, IntsRef offsets, BytesReference data) {
        super(docCount, validity, typeVec.length);
        assert offsets.length == valueCount + 1 : "offsets of " + offsets.length + " entries for " + valueCount + " values";
        this.typeVec = typeVec;
        this.offsets = offsets;
        this.data = data;
    }

    @Override
    public byte kind() {
        return EscfColumnKind.UNION;
    }

    @Override
    public EscfColumnCursor cursor() {
        return new UnionCursor();
    }

    /** The cursor of a UNION column, which decodes the row it is on by that row's own type byte. */
    private final class UnionCursor extends EscfColumnCursor {

        UnionCursor() {
            super(EscfUnionColumn.this);
        }

        private UnionCursor(UnionCursor other) {
            super(other);
        }

        @Override
        public UnionCursor copy() {
            return new UnionCursor(this);
        }

        @Override
        byte typeByteForPresent() {
            return byteAt(typeVec, denseRowIndex());
        }

        @Override
        public boolean booleanValue() {
            final byte t = typeByteForPresent();
            if (t == SourceValueType.TRUE) {
                return true;
            }
            if (t == SourceValueType.FALSE) {
                return false;
            }
            throw new IllegalStateException("Doc " + current() + " is not boolean, type=" + SourceValueType.name(t));
        }

        @Override
        public int intValue() {
            // INT values are stored as 4 bytes in the UNION column, so this reads directly rather than
            // narrowing longValue() as the base class does. Caller must have checked typeByte.
            return data.getIntLE(intAt(offsets, denseRowIndex()));
        }

        @Override
        public float floatValue() {
            // FLOAT values are stored as 4 raw bytes (bit-identical IEEE 754), not as a narrowed double.
            // Caller must have checked typeByte.
            return Float.intBitsToFloat(data.getIntLE(intAt(offsets, denseRowIndex())));
        }

        @Override
        public long longValue() {
            return data.getLongLE(intAt(offsets, denseRowIndex()));
        }

        @Override
        public double doubleValue() {
            return Double.longBitsToDouble(data.getLongLE(intAt(offsets, denseRowIndex())));
        }

        @Override
        public Text stringValue() {
            // A numeric row's payload is the raw value, not text: render it canonically for numerics/
            final byte type = typeByteForPresent();
            if (type == SourceValueType.LONG) {
                return new Text(Long.toString(longValue()));
            }
            if (type == SourceValueType.DOUBLE) {
                return new Text(Double.toString(doubleValue()));
            }
            final BytesRef ref = payload(denseRowIndex());
            return new Text(new XContentString.UTF8Bytes(ref.bytes, ref.offset, ref.length));
        }

        @Override
        public BytesRef binaryValue() {
            return payload(denseRowIndex());
        }

        @Override
        public ArrayReader arrayValue() {
            final boolean fixed = typeByteForPresent() == SourceValueType.FIXED_ARRAY;
            // InlineArrayReader takes a byte[]; materialise this one value's bytes (zero-copy when contiguous).
            final BytesRef ref = payload(denseRowIndex());
            return new InlineArrayReader(ref.bytes, ref.offset, ref.length, fixed);
        }

        @Override
        public KeyValueReader keyValue() {
            // KeyValueReader takes a byte[]; materialise this one value's bytes (zero-copy when contiguous).
            final BytesRef ref = payload(denseRowIndex());
            return new KeyValueReader(ref.bytes, ref.offset, ref.length);
        }

        @Override
        int sizeOfPresent() {
            return EscfUnionColumn.this.sizeOfPresent(denseRowIndex());
        }
    }

    /**
     * A union row is multi-valued when it holds more than one leaf value, counting through nested arrays;
     * nulls count only if {@code countNulls}.
     */
    @Override
    public boolean hasMultiValueDoc(boolean countNulls) {
        final EscfColumnCursor rows = cursor();
        while (rows.nextPresent()) {
            final byte type = rows.typeByteForPresent();
            if ((type == SourceValueType.FIXED_ARRAY || type == SourceValueType.UNION_ARRAY)
                && countLeaves(rows.arrayValue(), 0, countNulls) > 1) {
                return true;
            }
        }
        return false;
    }

    private static int countLeaves(ArrayReader reader, int soFar, boolean countNulls) {
        int count = soFar;
        while (count <= 1 && reader.next()) {
            if (reader.isNull()) {
                if (countNulls) {
                    count++;
                }
                continue;
            }
            final byte type = reader.type();
            count = type == SourceValueType.FIXED_ARRAY || type == SourceValueType.UNION_ARRAY
                ? countLeaves(reader.nestedArray(), count, countNulls)
                : count + 1;
        }
        return count;
    }

    // TODO: Union pretty much is a var column with a type byte vector. Refactor to make this extend var column.
    @Override
    public ObjectTupleCursor<BytesRef> bytesRefCursor(boolean retainValues) {
        return new AbstractVarColumn.BytesRefTupleCursor(
            cursor(),
            new AbstractVarColumn.DenseBytesRefValuesCursor(valueCount, offsets, data, retainValues)
        );
    }

    /** The contiguous bytes of the {@code value}-th value, sliced from the payload (zero-copy when contiguous). */
    private BytesRef payload(int value) {
        int off0 = intAt(offsets, value);
        return data.slice(off0, intAt(offsets, value + 1) - off0).toBytesRef();
    }

    @Override
    public void addSizesInBytes(int[] sizes) {
        if (validity == null) {
            for (int d = 0; d < docCount; d++) {
                sizes[d] += sizeOfPresent(d);
            }
            return;
        }
        final EscfColumnCursor present = cursor();
        while (present.nextPresent()) {
            sizes[present.row()] += sizeOfPresent(present.denseRowIndex());
        }
    }

    @Override
    public void addMeteredSizes(long[] sizes, MeteringModel model) {
        final EscfColumnCursor rows = cursor();
        while (rows.nextPresent()) {
            final int d = rows.row();
            sizes[d] += meteredSizeOfPresent(rows, model);
        }
    }

    /**
     * Settled per cell on its type: a string or binary by its payload length, a scalar by the model's constant, and an inline
     * array or object by walking its values.
     */
    private long meteredSizeOfPresent(EscfColumnCursor rows, MeteringModel model) {
        final int value = rows.denseRowIndex();
        final byte type = rows.typeByteForPresent();
        return switch (type) {
            case SourceValueType.STRING -> model.stringBytes(payloadLength(value));
            case SourceValueType.BINARY -> model.binaryBytes(payloadLength(value));
            case SourceValueType.INT, SourceValueType.FLOAT, SourceValueType.LONG, SourceValueType.DOUBLE -> model.numberBytes();
            case SourceValueType.TRUE, SourceValueType.FALSE -> model.booleanBytes();
            case SourceValueType.NULL -> 0;
            case SourceValueType.UNION_ARRAY, SourceValueType.FIXED_ARRAY -> meteredSize(rows.arrayValue(), model);
            case SourceValueType.KEY_VALUE -> meteredSize(rows.keyValue(), model);
            default -> throw new IllegalStateException("unexpected union value type [" + SourceValueType.name(type) + "]");
        };
    }

    private int payloadLength(int value) {
        final int base = offsets.offset + value;
        return offsets.ints[base + 1] - offsets.ints[base];
    }

    /** The size {@code model} charges for the elements {@code array} yields, nested arrays and objects included. */
    private static long meteredSize(ArrayReader array, MeteringModel model) {
        long size = 0;
        while (array.next()) {
            final byte type = array.type();
            size += switch (type) {
                case SourceValueType.STRING -> model.stringBytes(array.valueLength());
                case SourceValueType.INT, SourceValueType.FLOAT, SourceValueType.LONG, SourceValueType.DOUBLE -> model.numberBytes();
                case SourceValueType.TRUE, SourceValueType.FALSE -> model.booleanBytes();
                case SourceValueType.NULL -> 0;
                case SourceValueType.UNION_ARRAY, SourceValueType.FIXED_ARRAY -> meteredSize(array.nestedArray(), model);
                case SourceValueType.KEY_VALUE -> meteredSize(array.nestedKeyValue(), model);
                default -> throw new IllegalStateException("unexpected array element type [" + SourceValueType.name(type) + "]");
            };
        }
        return size;
    }

    /** The size {@code model} charges for the values {@code keyValues} yields; keys are never charged. */
    private static long meteredSize(KeyValueReader keyValues, MeteringModel model) {
        long size = 0;
        while (keyValues.next()) {
            final byte type = keyValues.type();
            size += switch (type) {
                case SourceValueType.STRING -> model.stringBytes(keyValues.valueLength());
                case SourceValueType.INT, SourceValueType.FLOAT, SourceValueType.LONG, SourceValueType.DOUBLE -> model.numberBytes();
                case SourceValueType.TRUE, SourceValueType.FALSE -> model.booleanBytes();
                case SourceValueType.NULL -> 0;
                case SourceValueType.UNION_ARRAY, SourceValueType.FIXED_ARRAY -> meteredSize(keyValues.nestedArray(), model);
                case SourceValueType.KEY_VALUE -> meteredSize(keyValues.nestedKeyValue(), model);
                default -> throw new IllegalStateException("unexpected object value type [" + SourceValueType.name(type) + "]");
            };
        }
        return size;
    }

    /**
     * Every row of a union carries its own type, so the size is settled per cell: a variable-length
     * value (string, binary, inline array or key-value) is its payload length, read from the offset fence
     * posts, and a fixed-width scalar is {@link SourceValueType#elemDataSize} of its type, floored at 0
     * for the zero-byte types.
     */
    private int sizeOfPresent(int value) {
        byte type = byteAt(typeVec, value);
        if (SourceValueType.isVariable(type)) {
            int base = offsets.offset + value;
            return offsets.ints[base + 1] - offsets.ints[base];
        }
        return Math.max(SourceValueType.elemDataSize(type), 0);
    }

    @Override
    EscfColumn sliceInternal(EscfColumnCursor fromCursor, EscfColumnCursor toCursor) {
        final int from = fromCursor.boundary();
        final int count = toCursor.boundary() - from;
        final int valueFrom = fromCursor.valuesBefore();
        final int values = toCursor.valuesBefore() - valueFrom;
        return new EscfUnionColumn(
            count,
            windowValidity(validity, from, count),
            new BytesRef(typeVec.bytes, typeVec.offset + valueFrom, values),
            sliceOffsets(offsets, valueFrom, values),
            data
        );
    }

    @Override
    EscfColumnData toColumnData() {
        BytesReference newData = sliceData(offsets, data, valueCount);
        int[] newOffsets = rebasedOffsets(offsets, valueCount);
        return EscfColumnData.ofUnion(docCount, validity, typeVec, newOffsets, newData);
    }

}
