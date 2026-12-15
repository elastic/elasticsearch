/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.LongValuesCursor;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefIterator;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.plugins.internal.MeteringModel;

import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Shared base for the fixed-width 64-bit columns (LONG and DOUBLE), whose values are contiguous
 * little-endian 8-byte slots ({@code data.getLongLE(d * 8)}).
 */
abstract class AbstractFixed64Column extends EscfColumn {

    protected final BytesReference data;

    AbstractFixed64Column(int docCount, FixedBitSet validity, BytesReference data) {
        super(docCount, validity);
        assert assertDataValid(docCount, data);
        // We do not handle lifecycle here. Unwrap to reduce indirection.
        this.data = ReleasableBytesReference.unwrap(data);
    }

    /**
     * Returns a new dense {@link DenseLongValuesCursor} positioned before the first row of this
     * column's window. The column must be fully present ({@link #validity} {@code == null}); call
     * this only on dense columns (e.g. array children).
     */
    DenseLongValuesCursor longValuesCursor() {
        assert validity == null : "values cursor is only valid for dense (fully-present) columns";
        return new DenseLongValuesCursor(docCount, this);
    }

    /** The value stored in {@code raw}, the raw 8-byte slot of a row, narrowed to a float. */
    abstract float toFloat(long raw);

    /**
     * Narrows the values of rows {@code [from, from + dst.length)} to floats into {@code dst}, reading the slots chunk by chunk
     * rather than one random access per row.
     */
    private void readFloats(int from, float[] dst) {
        int i = 0;
        try {
            BytesRefIterator chunks = data.slice(from * 8, dst.length * 8).iterator();
            BytesRef chunk;
            while ((chunk = chunks.next()) != null) {
                // every chunk holds whole slots (see assertDataValid), and so does a slice starting on a slot
                if ((chunk.length & 7) != 0) {
                    throw new IllegalStateException("float column chunk length " + chunk.length + " is not a multiple of 8");
                }
                for (int off = chunk.offset, end = chunk.offset + chunk.length; off < end; off += 8) {
                    dst[i++] = toFloat(ByteUtils.readLongLE(chunk.bytes, off));
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        if (i != dst.length) {
            throw new IllegalStateException("read [" + i + "] floats but expected [" + dst.length + "]");
        }
    }

    @Override
    public abstract Fixed64Cursor cursor();

    /** The cursor of a fixed-64 column, which decodes the raw 8-byte slot of the row it is on. */
    abstract static class Fixed64Cursor extends EscfColumnCursor {

        private final AbstractFixed64Column column;

        Fixed64Cursor(AbstractFixed64Column column) {
            super(column);
            this.column = column;
        }

        Fixed64Cursor(Fixed64Cursor other) {
            super(other);
            this.column = other.column;
        }

        @Override
        public abstract Fixed64Cursor copy();

        /** The raw little-endian 8-byte slot of the current row. */
        final long rawLong() {
            return column.data.getLongLE(current() * 8);
        }

        /**
         * Narrows the values of the current row and the rows after it to floats into {@code dst}, which must not be empty, and
         * leaves the cursor on the last row read. Reads the slots chunk by chunk rather than one row at a time.
         */
        final void readFloats(float[] dst) {
            final int from = current();
            column.readFloats(from, dst);
            advanceTo(from + dst.length - 1);
        }

        @Override
        final int sizeOfPresent() {
            return Long.BYTES;
        }
    }

    @Override
    public final void addSizesInBytes(int[] sizes) {
        if (validity == null) {
            for (int d = 0; d < docCount; d++) {
                sizes[d] += Long.BYTES;
            }
            return;
        }
        final EscfColumnCursor present = cursor();
        while (present.nextPresent()) {
            final int d = present.row();
            sizes[d] += Long.BYTES;
        }
    }

    @Override
    public final void addMeteredSizes(long[] sizes, MeteringModel model) {
        final long numberBytes = model.numberBytes();
        if (validity == null) {
            for (int d = 0; d < docCount; d++) {
                sizes[d] += numberBytes;
            }
            return;
        }
        final EscfColumnCursor present = cursor();
        while (present.nextPresent()) {
            final int d = present.row();
            sizes[d] += numberBytes;
        }
    }

    /**
     * Returns a new {@link LongTupleCursor} positioned before the first row of this column's window.
     * Absent rows (tracked by the {@link #validity} bitset) are skipped; present rows are yielded in
     * ascending order. Dense columns (no absent rows) iterate every row without any bitset overhead.
     *
     * <p>The yielded {@code longValue()} is the <em>raw 64-bit stored word</em>: for a
     * {@link EscfLongColumn} that is the long value; for a {@link EscfDoubleColumn} that is
     * {@code Double.doubleToRawLongBits(d)}.
     */
    @Override
    public LongTupleCursor longCursor() {
        return new LongCursor(this);
    }

    private static boolean assertDataValid(int docCount, BytesReference data) {
        assert data.length() == (long) docCount * 8
            : "fixed-64 column data length " + data.length() + " != docCount * 8 = " + ((long) docCount * 8);
        try {
            BytesRefIterator iter = data.iterator();
            BytesRef chunk;
            while ((chunk = iter.next()) != null) {
                assert chunk.length % 8 == 0 : "chunk length " + chunk.length + " is not a multiple of 8";
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return true;
    }

    private static final class LongCursor extends LongTupleCursor {
        private final EscfColumnCursor present;
        private final DenseLongValuesCursor values;
        private int lastRow = -1;
        private long currentValue;

        LongCursor(AbstractFixed64Column column) {
            this.present = column.cursor();
            this.values = new DenseLongValuesCursor(column.docCount, column);
        }

        @Override
        public int nextDoc() {
            int doc = present.nextPresent() ? present.row() : DocIdSetIterator.NO_MORE_DOCS;
            if (doc == DocIdSetIterator.NO_MORE_DOCS) {
                return doc;
            }
            int toSkip = doc - lastRow - 1;
            if (toSkip > 0) {
                values.skip(toSkip);
            }
            currentValue = values.nextLong();
            lastRow = doc;
            return doc;
        }

        @Override
        public long longValue() {
            return currentValue;
        }
    }

    /**
     * A forward-only, dense (no absent-row skipping) cursor over the raw 64-bit words of a
     * {@link AbstractFixed64Column}. The caller is responsible for skipping absent rows; this cursor
     * always advances exactly one word per call. See {@link LongCursor} for the sparse wrapper.
     */
    static final class DenseLongValuesCursor extends LongValuesCursor {
        private final BytesRefIterator iter;
        private byte[] currentBytes = BytesRef.EMPTY_BYTES;
        private int currentBytesOffset;
        private int currentBytesEnd;
        private int pos;

        DenseLongValuesCursor(int count, AbstractFixed64Column column) {
            super(count);
            this.iter = column.data.iterator();
            if (count > 0) {
                nextChunk();
            }
        }

        private void nextChunk() {
            try {
                BytesRef chunk = iter.next();
                if ((chunk.length & 7) != 0) {
                    throw new IllegalStateException("long column chunk length " + chunk.length + " is not a multiple of 8");
                }
                currentBytes = chunk.bytes;
                currentBytesOffset = chunk.offset;
                currentBytesEnd = chunk.offset + chunk.length;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        private long readNextLong() {
            if (currentBytesOffset >= currentBytesEnd) {
                nextChunk();
            }
            long val = ByteUtils.readLongLE(currentBytes, currentBytesOffset);
            currentBytesOffset += 8;
            return val;
        }

        /** Advances past {@code n} values without reading them. */
        void skip(int n) {
            pos += n;
            while (n > 0) {
                if (currentBytesOffset >= currentBytesEnd) {
                    nextChunk();
                }
                int longsAvailable = (currentBytesEnd - currentBytesOffset) >> 3;
                int toSkip = Math.min(n, longsAvailable);
                currentBytesOffset += toSkip << 3;
                n -= toSkip;
            }
        }

        @Override
        public long nextLong() {
            if (pos >= size()) {
                throw new IllegalStateException("nextLong() called more than size()=" + size() + " times");
            }
            pos++;
            return readNextLong();
        }

        @Override
        public void fillDocValues(long[] dst, int offset, int length) {
            if (pos + length > size()) {
                throw new IllegalStateException("fill of " + length + " from pos " + pos + " exceeds size()=" + size());
            }
            pos += length;
            int end = offset + length;
            while (offset < end) {
                if (currentBytesOffset >= currentBytesEnd) {
                    nextChunk();
                }
                int longsAvailable = (currentBytesEnd - currentBytesOffset) >> 3;
                int toRead = Math.min(end - offset, longsAvailable);
                for (int i = 0; i < toRead; i++) {
                    dst[offset++] = ByteUtils.readLongLE(currentBytes, currentBytesOffset);
                    currentBytesOffset += 8;
                }
            }
        }
    }
}
