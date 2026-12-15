/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.document.column.BytesRefValuesCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefIterator;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IntsRef;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.plugins.internal.MeteringModel;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;
import org.elasticsearch.xcontent.XContentString;

import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Shared base for the variable-length columns (STRING and BINARY), whose values are a contiguous
 * {@code data} payload delimited by a {@code (valueCount + 1)}-entry offset vector, with one value per present document
 * ({@code [offsets[v], offsets[v + 1])} within {@code data} for the {@code v}-th value).
 */
abstract class AbstractVarColumn extends EscfColumn {

    final BytesReference data;
    final IntsRef offsets;

    AbstractVarColumn(int docCount, FixedBitSet validity, BytesReference data, IntsRef offsets) {
        super(docCount, validity, offsets.length - 1);
        // We do not handle lifecycle here. Unwrap to reduce indirection.
        this.data = ReleasableBytesReference.unwrap(data);
        this.offsets = offsets;
    }

    abstract AbstractVarColumn newSlice(int count, FixedBitSet sliceValidity, BytesReference sliceData, IntsRef sliceOffsets);

    /**
     * Returns a forward-only {@link ObjectTupleCursor}{@code <BytesRef>} positioned before the first
     * row of this column's window. Absent rows (clear bits in the {@link #validity} bitset) are skipped;
     * present rows are yielded in ascending order.
     *
     * @param retainValues when {@code false} every {@link ObjectTupleCursor#value()} returns the cursor's
     *                     single reusable {@link BytesRef}, valid only until the next
     *                     {@link ObjectTupleCursor#nextDoc()} call — the plain {@code ObjectTupleCursor}
     *                     contract, and allocation-free. When {@code true} each value is a fresh
     *                     {@link BytesRef} that stays valid indefinitely; pass {@code true} only when the
     *                     values must outlive the cursor position.
     */
    @Override
    public final ObjectTupleCursor<BytesRef> bytesRefCursor(boolean retainValues) {
        return new BytesRefTupleCursor(cursor(), new DenseBytesRefValuesCursor(valueCount, this, retainValues));
    }

    /**
     * Returns a {@link BytesRefValuesCursor} over the values of this column's present rows, in row order.
     *
     * @param retainValues when {@code false} every {@link BytesRefValuesCursor#nextValue()} returns the
     *                     cursor's single reusable {@link BytesRef}, valid only until the next
     *                     {@code nextValue()} call — the {@code BytesRefValuesCursor} contract, and
     *                     allocation-free. When {@code true} each value is a fresh {@link BytesRef} that
     *                     stays valid indefinitely.
     */
    final DenseBytesRefValuesCursor bytesRefValuesCursor(boolean retainValues) {
        return new DenseBytesRefValuesCursor(valueCount, this, retainValues);
    }

    @Override
    public final VarCursor cursor() {
        return new VarCursor(this);
    }

    /** The cursor of a STRING or BINARY column, which reads the payload of the row it is on between its offset fence posts. */
    static final class VarCursor extends EscfColumnCursor {

        private final AbstractVarColumn column;
        private final byte type;

        VarCursor(AbstractVarColumn column) {
            super(column);
            this.column = column;
            this.type = column.kind() == EscfColumnKind.STRING ? SourceValueType.STRING : SourceValueType.BINARY;
        }

        private VarCursor(VarCursor other) {
            super(other);
            this.column = other.column;
            this.type = other.type;
        }

        @Override
        public VarCursor copy() {
            return new VarCursor(this);
        }

        @Override
        byte typeByteForPresent() {
            return type;
        }

        @Override
        public BytesRef binaryValue() {
            final int value = denseRowIndex();
            final int off = intAt(column.offsets, value);
            return column.data.slice(off, intAt(column.offsets, value + 1) - off).toBytesRef();
        }

        @Override
        public Text stringValue() {
            if (type != SourceValueType.STRING) {
                throw notA("string");
            }
            final BytesRef ref = binaryValue();
            return new Text(new XContentString.UTF8Bytes(ref.bytes, ref.offset, ref.length));
        }

        @Override
        int valueLength() {
            return column.valueLength(denseRowIndex());
        }

        @Override
        int sizeOfPresent() {
            return valueLength();
        }
    }

    /** The payload length of the {@code value}-th value, read from the offset fence posts alone. */
    private int valueLength(int value) {
        int base = offsets.offset + value;
        return offsets.ints[base + 1] - offsets.ints[base];
    }

    /**
     * The total payload length of the values {@code [from, to)}: the offsets are cumulative, so one subtraction covers the whole
     * range. Used by {@link EscfArrayColumn} to size a row's string elements without visiting them; an array's elements have no
     * absent rows, so their value indices are their rows.
     */
    final int valueLength(int from, int to) {
        return offsets.ints[offsets.offset + to] - offsets.ints[offsets.offset + from];
    }

    @Override
    public final void addSizesInBytes(int[] sizes) {
        final int[] offs = offsets.ints;
        final int base = offsets.offset;
        if (validity == null) {
            for (int d = 0; d < docCount; d++) {
                sizes[d] += offs[base + d + 1] - offs[base + d];
            }
            return;
        }
        final EscfColumnCursor present = cursor();
        while (present.nextPresent()) {
            final int v = present.denseRowIndex();
            sizes[present.row()] += offs[base + v + 1] - offs[base + v];
        }
    }

    @Override
    public final void addMeteredSizes(long[] sizes, MeteringModel model) {
        // Present documents only.
        // An absent row will be skipped but an empty value with a zero-length payload will be deferred to the model.
        final boolean binary = kind() == EscfColumnKind.BINARY;
        if (validity == null) {
            for (int d = 0; d < docCount; d++) {
                sizes[d] += binary ? model.binaryBytes(valueLength(d)) : model.stringBytes(valueLength(d));
            }
            return;
        }
        final EscfColumnCursor present = cursor();
        while (present.nextPresent()) {
            final int length = valueLength(present.denseRowIndex());
            sizes[present.row()] += binary ? model.binaryBytes(length) : model.stringBytes(length);
        }
    }

    @Override
    final EscfColumn sliceInternal(EscfColumnCursor fromCursor, EscfColumnCursor toCursor) {
        final int from = fromCursor.boundary();
        final int count = toCursor.boundary() - from;
        final int valueFrom = fromCursor.valuesBefore();
        final int values = toCursor.valuesBefore() - valueFrom;
        // data is kept full/shared; the slice is expressed by adjusting dataOffsets.offset.
        return newSlice(count, windowValidity(validity, from, count), data, sliceOffsets(offsets, valueFrom, values));
    }

    @Override
    final EscfColumnData toColumnData() {
        BytesReference newData = sliceData(offsets, data, valueCount);
        int[] newOffsets = rebasedOffsets(offsets, valueCount);
        return EscfColumnData.ofVarWidth(kind(), docCount, validity, newOffsets, newData);
    }

    /** Pairs the values of a column's present rows, read in order, with their rows. */
    static final class BytesRefTupleCursor extends ObjectTupleCursor<BytesRef> {
        private final EscfColumnCursor present;
        private final DenseBytesRefValuesCursor values;
        private BytesRef currentValue;

        BytesRefTupleCursor(EscfColumnCursor present, DenseBytesRefValuesCursor values) {
            this.present = present;
            this.values = values;
        }

        @Override
        public int nextDoc() {
            if (present.nextPresent() == false) {
                return DocIdSetIterator.NO_MORE_DOCS;
            }
            currentValue = values.nextValue();
            return present.row();
        }

        @Override
        public BytesRef value() {
            return currentValue;
        }
    }

    static final class DenseBytesRefValuesCursor extends BytesRefValuesCursor {

        private final BytesRefIterator iter;
        private final int[] offsets;
        private final BytesRef value = new BytesRef();
        private final boolean retainValues;
        private byte[] currentBytes = BytesRef.EMPTY_BYTES;
        private byte[] scratch = BytesRef.EMPTY_BYTES;
        private int currentBytesOffset;
        private int currentBytesEnd;
        private int nextOffsetIndex;
        private int valueOffset;
        private int pos;

        DenseBytesRefValuesCursor(int count, AbstractVarColumn column, boolean retainValues) {
            this(count, column.offsets, column.data, retainValues);
        }

        /** Constructs a cursor directly from raw offset and data buffers. */
        DenseBytesRefValuesCursor(int count, IntsRef offsets, BytesReference data, boolean retainValues) {
            super(count);
            this.iter = sliceData(offsets, data, count).iterator();
            this.offsets = offsets.ints;
            this.nextOffsetIndex = offsets.offset + 1;
            this.valueOffset = this.offsets[offsets.offset];
            this.retainValues = retainValues;
        }

        private void nextChunk() {
            try {
                BytesRef chunk = iter.next();
                if (chunk == null) {
                    throw new IllegalStateException("variable-width column data exhausted before all values were read");
                }
                currentBytes = chunk.bytes;
                currentBytesOffset = chunk.offset;
                currentBytesEnd = chunk.offset + chunk.length;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        private BytesRef readNextValue(int valueSize) {
            if (valueSize == 0) {
                value.bytes = BytesRef.EMPTY_BYTES;
                value.offset = 0;
                value.length = 0;
                return value;
            }
            if (currentBytesOffset >= currentBytesEnd) {
                nextChunk();
            }
            int remaining = currentBytesEnd - currentBytesOffset;
            if (valueSize > remaining) {
                return readStraddlingValue(valueSize);
            }
            value.bytes = currentBytes;
            value.offset = currentBytesOffset;
            value.length = valueSize;
            currentBytesOffset += valueSize;
            return value;
        }

        private BytesRef readStraddlingValue(int valueSize) {
            scratch = ArrayUtil.growNoCopy(scratch, valueSize);
            int copied = 0;
            while (copied < valueSize) {
                if (currentBytesOffset >= currentBytesEnd) {
                    nextChunk();
                }
                int toCopy = Math.min(valueSize - copied, currentBytesEnd - currentBytesOffset);
                System.arraycopy(currentBytes, currentBytesOffset, scratch, copied, toCopy);
                currentBytesOffset += toCopy;
                copied += toCopy;
            }
            value.bytes = scratch;
            value.offset = 0;
            value.length = valueSize;
            return value;
        }

        @Override
        public BytesRef nextValue() {
            if (pos >= size()) {
                throw new IllegalStateException("nextValue() called more than size()=" + size() + " times");
            }
            int nextOffset = offsets[nextOffsetIndex++];
            int valueSize = nextOffset - valueOffset;
            valueOffset = nextOffset;
            pos++;
            BytesRef v = readNextValue(valueSize);
            if (retainValues == false) {
                return v;
            }
            // The contiguous fast path points straight into a data chunk, which never changes, so a new
            // header is enough. A straddling value lives in the reusable scratch buffer and must be copied.
            return v.bytes == scratch ? BytesRef.deepCopyOf(v) : new BytesRef(v.bytes, v.offset, v.length);
        }
    }
}
