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
 * {@code data} payload delimited by a {@code (docCount + 1)}-entry offset vector
 * ({@code [offsets[d], offsets[d + 1])} within {@code data}).
 */
abstract class AbstractVarColumn extends EscfColumn {

    final BytesReference data;
    final IntsRef offsets;

    AbstractVarColumn(int docCount, FixedBitSet validity, BytesReference data, IntsRef offsets, byte constantTypeByte) {
        super(docCount, validity, constantTypeByte);
        // We do not handle lifecycle here. Unwrap to reduce indirection.
        this.data = ReleasableBytesReference.unwrap(data);
        this.offsets = offsets;
        assert offsets.length == docCount + 1;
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
        return new BytesRefTupleCursor(presentDocs(), new DenseBytesRefValuesCursor(docCount, this, retainValues));
    }

    /**
     * Returns a dense {@link BytesRefValuesCursor} positioned before the first row of this column's
     * window. The column must be fully present ({@link #validity} {@code == null}); call this only on
     * dense columns.
     *
     * @param retainValues when {@code false} every {@link BytesRefValuesCursor#nextValue()} returns the
     *                     cursor's single reusable {@link BytesRef}, valid only until the next
     *                     {@code nextValue()} call — the {@code BytesRefValuesCursor} contract, and
     *                     allocation-free. When {@code true} each value is a fresh {@link BytesRef} that
     *                     stays valid indefinitely.
     */
    final DenseBytesRefValuesCursor bytesRefValuesCursor(boolean retainValues) {
        assert validity == null : "values cursor is only valid for dense (fully-present) columns";
        return new DenseBytesRefValuesCursor(docCount, this, retainValues);
    }

    @Override
    public final BytesRef getBinaryValue(int row) {
        int off = intAt(offsets, row);
        return data.slice(off, intAt(offsets, row + 1) - off).toBytesRef();
    }

    @Override
    public final VarCursor cursor() {
        return new VarCursor(this);
    }

    /** The cursor of a STRING or BINARY column, which reads the payload of the row it is on between its offset fence posts. */
    static final class VarCursor extends EscfColumnCursor {

        VarCursor(AbstractVarColumn column) {
            super(column);
        }

        private VarCursor(VarCursor other) {
            super(other);
        }

        private AbstractVarColumn column() {
            return (AbstractVarColumn) column;
        }

        @Override
        public VarCursor copy() {
            return new VarCursor(this);
        }

        @Override
        byte typeByteForPresent() {
            throw new IllegalStateException(
                "typeByteForPresent must never be called for STRING or BINARY columns, which have a constant type"
            );
        }

        @Override
        public BytesRef binaryValue() {
            final int row = current();
            final AbstractVarColumn column = column();
            final int off = intAt(column.offsets, row);
            // TODO: benchmark and potentially optimiez this:
            // * we should allow passing in a BytesRef scratch to keep this allocation free
            // * we should consider adding a cursor over BytesReference to more efficiently traverse the pages as we do it only ascending
            // here
            return column.data.slice(off, intAt(column.offsets, row + 1) - off).toBytesRef();
        }

        @Override
        public Text stringValue() {
            if (column.constantTypeByte != SourceValueType.STRING) {
                throw notA("string");
            }
            final BytesRef ref = binaryValue();
            return new Text(new XContentString.UTF8Bytes(ref.bytes, ref.offset, ref.length));
        }

        @Override
        public int valueLength() {
            return column().valueLength(current());
        }

        /**
         * Absent rows need no special casing: the column builder writes no payload for them and repeats the running offset, so
         * their offset delta is zero.
         */
        @Override
        int sizeOfPresent() {
            return valueLength();
        }
    }

    /** The payload length of document {@code row}'s value, read from the offset fence posts alone. */
    final int valueLength(int row) {
        int base = offsets.offset + row;
        return offsets.ints[base + 1] - offsets.ints[base];
    }

    /**
     * The total payload length of the values in rows {@code [from, to)}: the offsets are cumulative,
     * so one subtraction covers the whole range. Used by {@link EscfArrayColumn} to size a row's string
     * elements without visiting them.
     */
    final int valueLength(int from, int to) {
        return offsets.ints[offsets.offset + to] - offsets.ints[offsets.offset + from];
    }

    /**
     * Absent rows need no special casing: the column builder writes no payload for them and repeats the
     * running offset, so their offset delta is zero.
     */
    @Override
    public final int sizeInBytes(int row) {
        assert row >= 0 && row < docCount : "row [" + row + "] out of range [0, " + docCount + ")";
        return valueLength(row);
    }

    @Override
    public final void addSizesInBytes(int[] sizes) {
        // Absent rows have a zero offset delta (see sizeInBytes), so a plain pass over all rows is exact.
        final int[] offs = offsets.ints;
        final int base = offsets.offset;
        for (int d = 0; d < docCount; d++) {
            sizes[d] += offs[base + d + 1] - offs[base + d];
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
        PresentDocIterator present = presentDocs();
        for (int d = present.nextDoc(); d != DocIdSetIterator.NO_MORE_DOCS; d = present.nextDoc()) {
            sizes[d] += binary ? model.binaryBytes(valueLength(d)) : model.stringBytes(valueLength(d));
        }
    }

    @Override
    public final int getValueLength(int row) {
        return valueLength(row);
    }

    @Override
    final EscfColumn sliceInternal(int from, int count) {
        // data is kept full/shared; the slice is expressed by adjusting dataOffsets.offset.
        return newSlice(count, windowValidity(validity, from, count), data, sliceOffsets(offsets, from, count));
    }

    @Override
    final EscfColumnData toColumnData() {
        BytesReference newData = sliceData(offsets, data, docCount);
        int[] newOffsets = rebasedOffsets(offsets, docCount);
        return EscfColumnData.ofVarWidth(kind(), docCount, validity, newOffsets, newData);
    }

    static final class BytesRefTupleCursor extends ObjectTupleCursor<BytesRef> {
        private final PresentDocIterator present;
        private final DenseBytesRefValuesCursor values;
        private int lastRow = -1;
        private BytesRef currentValue;

        BytesRefTupleCursor(PresentDocIterator present, DenseBytesRefValuesCursor values) {
            this.present = present;
            this.values = values;
        }

        @Override
        public int nextDoc() {
            int doc = present.nextDoc();
            if (doc == DocIdSetIterator.NO_MORE_DOCS) {
                return doc;
            }
            int toSkip = doc - lastRow - 1; // absent rows between the previous present row and this one
            if (toSkip > 0) {
                values.skip(toSkip);
            }
            currentValue = values.nextValue();
            lastRow = doc;
            return doc;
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

        /** Advances past {@code n} values without reading them. */
        void skip(int n) {
            pos += n;
            nextOffsetIndex += n;
            // end offset of the last skipped row = start of the next row to read
            int newOffset = offsets[nextOffsetIndex - 1];
            int byteDelta = newOffset - valueOffset; // 0 when every skipped row is absent (zero-width offsets)
            valueOffset = newOffset;
            while (byteDelta > 0) {
                if (currentBytesOffset >= currentBytesEnd) {
                    nextChunk();
                }
                int toSkip = Math.min(byteDelta, currentBytesEnd - currentBytesOffset);
                currentBytesOffset += toSkip;
                byteDelta -= toSkip;
            }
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
