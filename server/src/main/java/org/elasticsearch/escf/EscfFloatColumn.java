/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefIterator;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.plugins.internal.MeteringModel;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;
import java.util.function.IntConsumer;

/**
 * An ESCF column whose values are all {@code float}s, stored as contiguous little-endian 4-byte slots of their raw
 * IEEE 754 bits ({@code data.getIntLE(d * 4)}). Only the element column of an {@link EscfArrayColumn} has this kind:
 * the encoder writes it for the arrays of fields whose elements it parses straight to float, such as {@code float}
 * {@code dense_vector}s (see {@link EscfColumnKind#FLOAT}).
 *
 * <p>A value reads the same as it would from an {@link EscfDoubleColumn} holding the float widened to a double:
 * {@link #getDoubleValue} widens it and {@link #getStringValue} renders the widened double, so readers see no difference
 * between the two layouts.
 */
final class EscfFloatColumn extends EscfColumn {

    private static final ValueLayout.OfFloat LE_FLOAT = ValueLayout.JAVA_FLOAT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);

    private final BytesReference data;

    EscfFloatColumn(int docCount, FixedBitSet validity, BytesReference data) {
        super(docCount, validity, SourceValueType.FLOAT);
        assert data.length() == (long) docCount * Float.BYTES
            : "float column data length " + data.length() + " != docCount * 4 = " + ((long) docCount * Float.BYTES);
        // We do not handle lifecycle here. Unwrap to reduce indirection.
        this.data = ReleasableBytesReference.unwrap(data);
    }

    @Override
    public byte kind() {
        return EscfColumnKind.FLOAT;
    }

    @Override
    byte typeByteForPresent(int row) {
        return SourceValueType.FLOAT;
    }

    /** The raw little-endian 4-byte slot of {@code row}: the value's {@link Float#floatToRawIntBits} bits. */
    int rawBits(int row) {
        return data.getIntLE(row * Float.BYTES);
    }

    @Override
    public float getFloatValue(int row) {
        return Float.intBitsToFloat(rawBits(row));
    }

    @Override
    public double getDoubleValue(int row) {
        return getFloatValue(row);
    }

    /** The canonical rendering of the value widened to a double, as an {@link EscfDoubleColumn} holding it would answer. */
    @Override
    public Text getStringValue(int row) {
        return new Text(Double.toString(getDoubleValue(row)));
    }

    @Override
    public FloatCursor cursor() {
        return new FloatCursor(this);
    }

    /** The cursor of a FLOAT column, which decodes the raw 4-byte slot of the row it is on. */
    static final class FloatCursor extends EscfColumnCursor {

        FloatCursor(EscfFloatColumn column) {
            super(column);
        }

        private FloatCursor(FloatCursor other) {
            super(other);
        }

        private EscfFloatColumn column() {
            return (EscfFloatColumn) column;
        }

        @Override
        public FloatCursor copy() {
            return new FloatCursor(this);
        }

        @Override
        byte typeByteForPresent() {
            throw new IllegalStateException("typeByteForPresent must never be called for FLOAT columns, which have a constant type");
        }

        /** The raw little-endian 4-byte slot of the current row: the value's {@link Float#floatToRawIntBits} bits. */
        int rawBits() {
            return column().data.getIntLE(current() * Float.BYTES);
        }

        @Override
        public float floatValue() {
            return Float.intBitsToFloat(rawBits());
        }

        @Override
        public double doubleValue() {
            return floatValue();
        }

        /** The canonical rendering of the value widened to a double, as an {@link EscfDoubleColumn} holding it would answer. */
        @Override
        public Text stringValue() {
            return new Text(Double.toString(doubleValue()));
        }

        @Override
        int sizeOfPresent() {
            return Float.BYTES;
        }
    }

    /**
     * Reads the values of rows {@code [from, from + dst.length)} into {@code dst}, chunk by chunk rather than one random access
     * per row. A chunk need not hold whole slots, since a column parsed from serialized bytes starts wherever its payload does.
     * This is the shard's per-vector read, so it keeps its own loop rather than going through {@link #forEachRawBits}.
     */
    void readFloats(int from, float[] dst) {
        int i = 0;
        // the bytes of a slot that straddles two chunks, gathered little-endian
        int partialBits = 0;
        int partialBytes = 0;
        try {
            BytesRefIterator chunks = data.slice(from * Float.BYTES, dst.length * Float.BYTES).iterator();
            BytesRef chunk;
            while ((chunk = chunks.next()) != null) {
                int off = chunk.offset;
                final int end = chunk.offset + chunk.length;
                while (partialBytes > 0 && off < end) {
                    partialBits |= (chunk.bytes[off++] & 0xFF) << (8 * partialBytes);
                    if (++partialBytes == Float.BYTES) {
                        dst[i++] = Float.intBitsToFloat(partialBits);
                        partialBits = 0;
                        partialBytes = 0;
                    }
                }
                // the whole slots of the chunk in one bulk copy, a plain memory copy on little-endian machines
                final int whole = (end - off) / Float.BYTES;
                MemorySegment.copy(MemorySegment.ofArray(chunk.bytes), LE_FLOAT, off, dst, i, whole);
                i += whole;
                off += whole * Float.BYTES;
                while (off < end) {
                    partialBits |= (chunk.bytes[off++] & 0xFF) << (8 * partialBytes);
                    partialBytes++;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        if (i != dst.length || partialBytes != 0) {
            throw new IllegalStateException("read [" + i + "] floats but expected [" + dst.length + "]");
        }
    }

    /**
     * Passes the raw bits of each 4-byte little-endian float slot of {@code bytes} to {@code consumer}, in order, walking the bytes
     * chunk by chunk rather than with one random access per slot, which on paged bytes is a page lookup per slot. A chunk need not
     * hold whole slots, since a column parsed from serialized bytes starts wherever its payload does. Returns the number of slots.
     */
    static int forEachRawBits(BytesReference bytes, IntConsumer consumer) {
        int count = 0;
        // the bytes of a slot that straddles two chunks, gathered little-endian
        int partialBits = 0;
        int partialBytes = 0;
        try {
            BytesRefIterator chunks = bytes.iterator();
            BytesRef chunk;
            while ((chunk = chunks.next()) != null) {
                int off = chunk.offset;
                final int end = chunk.offset + chunk.length;
                while (partialBytes > 0 && off < end) {
                    partialBits |= (chunk.bytes[off++] & 0xFF) << (8 * partialBytes);
                    if (++partialBytes == Float.BYTES) {
                        consumer.accept(partialBits);
                        count++;
                        partialBits = 0;
                        partialBytes = 0;
                    }
                }
                for (; off + Float.BYTES <= end; off += Float.BYTES) {
                    consumer.accept(ByteUtils.readIntLE(chunk.bytes, off));
                    count++;
                }
                while (off < end) {
                    partialBits |= (chunk.bytes[off++] & 0xFF) << (8 * partialBytes);
                    partialBytes++;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        if (partialBytes != 0) {
            throw new IllegalStateException("float slots of [" + bytes.length() + "] bytes are not a multiple of 4");
        }
        return count;
    }

    @Override
    public int sizeInBytes(int row) {
        return isAbsent(row) ? 0 : Float.BYTES;
    }

    @Override
    public void addSizesInBytes(int[] sizes) {
        PresentDocIterator present = presentDocs();
        for (int d = present.nextDoc(); d != DocIdSetIterator.NO_MORE_DOCS; d = present.nextDoc()) {
            sizes[d] += Float.BYTES;
        }
    }

    @Override
    public void addMeteredSizes(long[] sizes, MeteringModel model) {
        final long numberBytes = model.numberBytes();
        PresentDocIterator present = presentDocs();
        for (int d = present.nextDoc(); d != DocIdSetIterator.NO_MORE_DOCS; d = present.nextDoc()) {
            sizes[d] += numberBytes;
        }
    }

    @Override
    EscfColumn sliceInternal(int from, int count) {
        return new EscfFloatColumn(count, windowValidity(validity, from, count), data.slice(from * Float.BYTES, count * Float.BYTES));
    }

    @Override
    EscfColumnData toColumnData() {
        return EscfColumnData.ofFloat(docCount, validity, data);
    }
}
