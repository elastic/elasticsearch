/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.IntroSorter;

import java.io.IOException;
import java.util.Arrays;

/**
 * The intervals of {@link IntervalSkip} under one way of cutting the entries, kept by {@link IntervalSkipWriter}. It
 * writes them when they serve the column better than its filters do.
 */
final class IntervalSet {

    private final BytesRefBuilder base;
    private byte[] arena = new byte[1 << 12];
    private int arenaLength;
    private int[] lowerOffsets = new int[64];
    private int[] lowerLengths = new int[64];
    private int[] upperOffsets = new int[64];
    private int[] upperLengths = new int[64];
    private int[] intervalEntries = new int[64];
    private int intervals;
    private long[] entrySlots = new long[64];
    private int[] entryDocs = new int[64];
    private int entries;
    private boolean disabled;
    private int[] order;
    private int[] highest;
    private int[] blockOffsets;
    private ByteBuffersDataOutput encoded;

    IntervalSet(BytesRefBuilder base) {
        this.base = base;
    }

    boolean disabled() {
        return disabled;
    }

    /** Starts the entry at {@code slot}, held by {@code doc}, and returns its number. */
    int beginEntry(long slot, int doc) {
        if (disabled) {
            return -1;
        }
        entrySlots = ArrayUtil.grow(entrySlots, entries + 1);
        entryDocs = ArrayUtil.grow(entryDocs, entries + 1);
        entrySlots[entries] = slot;
        entryDocs[entries] = doc;
        return entries;
    }

    /** Closes the entry {@link #beginEntry} opened. */
    void endEntry() {
        if (disabled) {
            return;
        }
        entries++;
        if (intervals > IntervalSkipWriter.MAX_INTERVALS) {
            disabled = true;
            release();
        }
    }

    private void release() {
        arena = new byte[0];
        lowerOffsets = lowerLengths = upperOffsets = upperLengths = intervalEntries = new int[0];
        entrySlots = new long[0];
        entryDocs = new int[0];
    }

    void addInterval(int entry, BytesRef lower, BytesRef upper) {
        if (intervals == lowerOffsets.length) {
            final int size = intervals + (intervals >> 1);
            lowerOffsets = Arrays.copyOf(lowerOffsets, size);
            lowerLengths = Arrays.copyOf(lowerLengths, size);
            upperOffsets = Arrays.copyOf(upperOffsets, size);
            upperLengths = Arrays.copyOf(upperLengths, size);
            intervalEntries = Arrays.copyOf(intervalEntries, size);
        }
        arena = ArrayUtil.grow(arena, arenaLength + lower.length + upper.length);
        System.arraycopy(lower.bytes, lower.offset, arena, arenaLength, lower.length);
        lowerOffsets[intervals] = arenaLength;
        lowerLengths[intervals] = lower.length;
        arenaLength += lower.length;
        System.arraycopy(upper.bytes, upper.offset, arena, arenaLength, upper.length);
        upperOffsets[intervals] = arenaLength;
        upperLengths[intervals] = upper.length;
        arenaLength += upper.length;
        intervalEntries[intervals++] = entry;
    }

    /**
     * Whether the intervals rule out well and take fewer bytes than {@code filterBytes}, the filters of the column. How well
     * is the entries besides its own that a value of the column falls in, which is each one a chunk to read in vain.
     */
    boolean worthwhile(long filterBytes) throws IOException {
        if (disabled || intervals == 0) {
            return false;
        }
        prepare();
        final long bytes = (long) entries * IntervalSkip.ENTRY_BYTES + (long) blockOffsets.length * IntervalSkip.BLOCK_BYTES + encoded
            .size() + base.length() + IntervalSkip.TRAILER_BYTES;
        if (bytes >= filterBytes) {
            return false;
        }
        final int samples = Math.min(IntervalSkipWriter.SAMPLES, intervals);
        long extra = 0;
        for (int s = 0; s < samples; s++) {
            final int row = (int) ((long) s * intervals / samples);
            final int interval = order[row];
            extra += covering(arena, lowerOffsets[interval], lowerLengths[interval]) - 1;
        }
        return (double) extra / samples <= IntervalSkipWriter.MAX_EXTRA_ENTRIES;
    }

    /** Orders the intervals by lower bound and works out how they are written. */
    private void prepare() throws IOException {
        if (order != null) {
            return;
        }
        final int[] rows = new int[intervals];
        for (int i = 0; i < intervals; i++) {
            rows[i] = i;
        }
        new IntroSorter() {
            private int pivot;

            @Override
            protected void setPivot(int i) {
                pivot = rows[i];
            }

            @Override
            protected int comparePivot(int j) {
                return compareLower(pivot, rows[j]);
            }

            @Override
            protected void swap(int i, int j) {
                final int tmp = rows[i];
                rows[i] = rows[j];
                rows[j] = tmp;
            }

            @Override
            protected int compare(int i, int j) {
                return compareLower(rows[i], rows[j]);
            }
        }.sort(0, intervals);
        order = rows;
        highest = new int[intervals];
        int top = 0;
        for (int row = 0; row < intervals; row++) {
            if (row > 0 && compareBytes(upperOffsets[order[row]], upperLengths[order[row]], order[top]) > 0) {
                top = row;
            }
            highest[row] = top;
        }
        encode();
    }

    /**
     * Writes the intervals in blocks of {@link IntervalSkip#BLOCK_ROWS} rows. A block opens with its first lower bound
     * and the highest upper bound up to its end, which a search reads to know whether to look further back. A row is its
     * lower bound against the one before, its entry against the one before, and its upper bound against its own lower.
     */
    private void encode() throws IOException {
        final int blocks = (intervals + IntervalSkip.BLOCK_ROWS - 1) / IntervalSkip.BLOCK_ROWS;
        blockOffsets = new int[blocks];
        encoded = new ByteBuffersDataOutput();
        final BytesRef baseValue = base.get();
        int top = 0;
        for (int block = 0; block < blocks; block++) {
            final int from = block * IntervalSkip.BLOCK_ROWS;
            final int to = Math.min(intervals, from + IntervalSkip.BLOCK_ROWS);
            for (int row = from; row < to; row++) {
                if (compareUpper(order[row], order[top]) > 0) {
                    top = row;
                }
            }
            blockOffsets[block] = Math.toIntExact(encoded.size());
            final int first = order[from];
            writeBound(arena, lowerOffsets[first], lowerLengths[first], baseValue.bytes, baseValue.offset, baseValue.length);
            writeBound(arena, upperOffsets[order[top]], upperLengths[order[top]], arena, lowerOffsets[first], lowerLengths[first]);
            int previous = first;
            int previousEntry = 0;
            for (int row = from; row < to; row++) {
                final int interval = order[row];
                if (row == from) {
                    encoded.writeVInt(intervalEntries[interval]);
                } else {
                    writeBound(
                        arena,
                        lowerOffsets[interval],
                        lowerLengths[interval],
                        arena,
                        lowerOffsets[previous],
                        lowerLengths[previous]
                    );
                    encoded.writeZInt(intervalEntries[interval] - previousEntry);
                }
                writeBound(arena, upperOffsets[interval], upperLengths[interval], arena, lowerOffsets[interval], lowerLengths[interval]);
                previous = interval;
                previousEntry = intervalEntries[interval];
            }
        }
    }

    /** Writes {@code value} as the length it shares with {@code reference} and the bytes after. */
    private void writeBound(byte[] value, int offset, int length, byte[] reference, int referenceOffset, int referenceLength)
        throws IOException {
        final int common = Arrays.mismatch(value, offset, offset + length, reference, referenceOffset, referenceOffset + referenceLength);
        final int shared = common < 0 ? Math.min(length, referenceLength) : common;
        encoded.writeVInt(shared);
        encoded.writeVInt(length - shared);
        encoded.writeBytes(value, offset + shared, length - shared);
    }

    private int compareUpper(int a, int b) {
        return Arrays.compareUnsigned(
            arena,
            upperOffsets[a],
            upperOffsets[a] + upperLengths[a],
            arena,
            upperOffsets[b],
            upperOffsets[b] + upperLengths[b]
        );
    }

    private int compareLower(int a, int b) {
        return Arrays.compareUnsigned(
            arena,
            lowerOffsets[a],
            lowerOffsets[a] + lowerLengths[a],
            arena,
            lowerOffsets[b],
            lowerOffsets[b] + lowerLengths[b]
        );
    }

    /** Compares the bytes at {@code offset} with the upper bound of the interval at the row {@code top}. */
    private int compareBytes(int offset, int length, int topInterval) {
        return Arrays.compareUnsigned(
            arena,
            offset,
            offset + length,
            arena,
            upperOffsets[topInterval],
            upperOffsets[topInterval] + upperLengths[topInterval]
        );
    }

    /** The intervals that hold the bytes at {@code offset}. */
    private int covering(byte[] bytes, int offset, int length) {
        int low = 0;
        int high = intervals - 1;
        int last = -1;
        while (low <= high) {
            final int middle = (low + high) >>> 1;
            final int interval = order[middle];
            if (Arrays.compareUnsigned(
                arena,
                lowerOffsets[interval],
                lowerOffsets[interval] + lowerLengths[interval],
                bytes,
                offset,
                offset + length
            ) <= 0) {
                last = middle;
                low = middle + 1;
            } else {
                high = middle - 1;
            }
        }
        int count = 0;
        for (int row = last; row >= 0; row--) {
            final int top = order[highest[row]];
            if (Arrays.compareUnsigned(
                arena,
                upperOffsets[top],
                upperOffsets[top] + upperLengths[top],
                bytes,
                offset,
                offset + length
            ) < 0) {
                break;
            }
            final int interval = order[row];
            if (Arrays.compareUnsigned(
                arena,
                upperOffsets[interval],
                upperOffsets[interval] + upperLengths[interval],
                bytes,
                offset,
                offset + length
            ) >= 0) {
                count++;
            }
        }
        return count;
    }

    /** Appends the region to {@code skipIndex}; call it only after {@link #worthwhile} said yes. */
    StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex) throws IOException {
        prepare();
        final long offset = skipIndex.getFilePointer();
        for (int entry = 0; entry < entries; entry++) {
            skipIndex.writeLong(entrySlots[entry]);
            skipIndex.writeInt(entryDocs[entry]);
        }
        for (int blockOffset : blockOffsets) {
            skipIndex.writeInt(blockOffset);
        }
        encoded.copyTo(skipIndex);
        final BytesRef baseValue = base.get();
        skipIndex.writeBytes(baseValue.bytes, baseValue.offset, baseValue.length);
        skipIndex.writeInt(baseValue.length);
        skipIndex.writeInt(intervals);
        final long payload = (long) blockOffsets.length * IntervalSkip.BLOCK_BYTES + encoded.size() + baseValue.length
            + IntervalSkip.TRAILER_BYTES;
        return new StringColumnMetadata.Plain.Skipper(IntervalSkip.ID, offset, entries, payload);
    }
}
