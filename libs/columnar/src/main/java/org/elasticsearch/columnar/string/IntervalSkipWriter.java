/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefArray;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.BytesRefIterator;
import org.apache.lucene.util.Counter;
import org.apache.lucene.util.IntroSorter;

import java.io.IOException;
import java.util.Arrays;

/**
 * Collects the intervals of {@link IntervalSkip} while {@link BloomSkipWriter} takes the slots, and writes them when they
 * serve the column better than its filters do. An entry is cut into at most {@link #INTERVALS_PER_ENTRY} intervals at
 * the widest gaps between its sorted values. The values stay in memory, so a column of more intervals than
 * {@link #MAX_INTERVALS} gives them up.
 */
final class IntervalSkipWriter {

    static final int INTERVALS_PER_ENTRY = 4;

    static final int MAX_INTERVALS = 1 << 19;

    /** The most entries that hold a value, besides the one that does, that a value of the column may fall in on average. */
    static final double MAX_EXTRA_ENTRIES = 2.0;

    private static final int SAMPLES = 512;

    private final BytesRefBuilder last = new BytesRefBuilder();
    private final BytesRefBuilder base = new BytesRefBuilder();
    private final BytesRefArray pending = new BytesRefArray(Counter.newCounter());
    private final BytesRefArray sorted = new BytesRefArray(Counter.newCounter());
    private final BytesRefBuilder first = new BytesRefBuilder();
    private final BytesRefBuilder second = new BytesRefBuilder();
    private final long[] topScores = new long[INTERVALS_PER_ENTRY - 1];
    private final int[] topGaps = new int[INTERVALS_PER_ENTRY - 1];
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
    private boolean hasBase;
    private boolean disabled;
    private int[] order;
    private int[] highest;
    private int[] encodedOffsets;
    private long encodedLength;

    /** Takes the value the next {@link #addLast} adds to the entry. */
    void setLast(BytesRef value) {
        last.copyBytes(value);
        if (hasBase == false) {
            base.copyBytes(value);
            hasBase = true;
        }
    }

    void addLast() {
        if (disabled == false) {
            pending.append(last.get());
        }
    }

    /** Closes the entry that starts at {@code slot}, held by {@code doc}, and cuts its values into intervals. */
    void endEntry(long slot, int doc) {
        if (disabled) {
            return;
        }
        entrySlots = ArrayUtil.grow(entrySlots, entries + 1);
        entryDocs = ArrayUtil.grow(entryDocs, entries + 1);
        entrySlots[entries] = slot;
        entryDocs[entries] = doc;
        cut(entries);
        entries++;
        pending.clear();
        if (intervals > MAX_INTERVALS) {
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

    private void cut(int entry) {
        sorted.clear();
        final BytesRefIterator values = pending.iterator(BytesRef::compareTo);
        try {
            BytesRef previous = null;
            for (BytesRef value = values.next(); value != null; value = values.next()) {
                if (previous == null || previous.equals(value) == false) {
                    sorted.append(value);
                    previous = sorted.get(first, sorted.size() - 1);
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("values held in memory cannot fail to read", e);
        }
        final int count = sorted.size();
        if (count == 0) {
            return;
        }
        // The widest gaps, kept as the pairs of a few that beat the rest.
        int kept = 0;
        for (int i = 0; i + 1 < count; i++) {
            final long score = gap(sorted.get(first, i), sorted.get(second, i + 1));
            if (kept < topScores.length) {
                topScores[kept] = score;
                topGaps[kept++] = i;
            } else {
                int weakest = 0;
                for (int k = 1; k < kept; k++) {
                    if (topScores[k] < topScores[weakest]) {
                        weakest = k;
                    }
                }
                if (score > topScores[weakest]) {
                    topScores[weakest] = score;
                    topGaps[weakest] = i;
                }
            }
        }
        Arrays.sort(topGaps, 0, kept);
        int start = 0;
        for (int k = 0; k <= kept; k++) {
            final int end = k < kept ? topGaps[k] : count - 1;
            addInterval(entry, sorted.get(first, start), sorted.get(second, end));
            start = end + 1;
        }
    }

    /**
     * A stand-in for the distance between two values in order: a shorter shared prefix is a wider gap, then the difference
     * of the bytes that follow it.
     */
    private static long gap(BytesRef lower, BytesRef upper) {
        final int common = Arrays.mismatch(
            lower.bytes,
            lower.offset,
            lower.offset + lower.length,
            upper.bytes,
            upper.offset,
            upper.offset + upper.length
        );
        final int shared = common < 0 ? lower.length : common;
        final int step = byteAt(upper, shared) - byteAt(lower, shared);
        final int next = byteAt(upper, shared + 1) - byteAt(lower, shared + 1);
        return ((long) (Integer.MAX_VALUE - shared) << 17) | (step * 512L + next + 255);
    }

    private static int byteAt(BytesRef value, int index) {
        return index < value.length ? value.bytes[value.offset + index] & 0xff : 0;
    }

    private void addInterval(int entry, BytesRef lower, BytesRef upper) {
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
    boolean worthwhile(long filterBytes) {
        if (disabled || intervals == 0) {
            return false;
        }
        prepare();
        final long bytes = (long) entries * IntervalSkip.ENTRY_BYTES + (long) intervals * IntervalSkip.ROW_BYTES + encodedLength + base
            .length() + IntervalSkip.TRAILER_BYTES;
        if (bytes >= filterBytes) {
            return false;
        }
        final int samples = Math.min(SAMPLES, intervals);
        long extra = 0;
        for (int s = 0; s < samples; s++) {
            final int row = (int) ((long) s * intervals / samples);
            final int interval = order[row];
            extra += covering(arena, lowerOffsets[interval], lowerLengths[interval]) - 1;
        }
        return (double) extra / samples <= MAX_EXTRA_ENTRIES;
    }

    /** Orders the intervals by lower bound and works out how they are written. */
    private void prepare() {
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
        encodedOffsets = new int[intervals];
        int top = 0;
        long offset = 0;
        for (int row = 0; row < intervals; row++) {
            final int interval = order[row];
            if (row > 0 && compareBytes(upperOffsets[interval], upperLengths[interval], order[top]) > 0) {
                top = row;
            }
            highest[row] = top;
            encodedOffsets[row] = Math.toIntExact(offset);
            offset += encodedLength(lowerOffsets[interval], lowerLengths[interval]);
            offset += encodedLength(upperOffsets[interval], upperLengths[interval]);
        }
        encodedLength = offset;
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

    private int sharedWithBase(int offset, int length) {
        final BytesRef baseValue = base.get();
        final int common = Arrays.mismatch(
            arena,
            offset,
            offset + length,
            baseValue.bytes,
            baseValue.offset,
            baseValue.offset + baseValue.length
        );
        return common < 0 ? length : common;
    }

    private long encodedLength(int offset, int length) {
        final int shared = sharedWithBase(offset, length);
        return vintLength(shared) + vintLength(length - shared) + (length - shared);
    }

    private static int vintLength(int value) {
        return value < 1 << 7 ? 1 : value < 1 << 14 ? 2 : value < 1 << 21 ? 3 : value < 1 << 28 ? 4 : 5;
    }

    /** Appends the region to {@code skipIndex}; call it only after {@link #worthwhile} said yes. */
    StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex) throws IOException {
        prepare();
        final long offset = skipIndex.getFilePointer();
        for (int entry = 0; entry < entries; entry++) {
            skipIndex.writeLong(entrySlots[entry]);
            skipIndex.writeInt(entryDocs[entry]);
        }
        for (int row = 0; row < intervals; row++) {
            skipIndex.writeInt(intervalEntries[order[row]]);
            skipIndex.writeInt(encodedOffsets[row]);
            skipIndex.writeInt(highest[row]);
        }
        for (int row = 0; row < intervals; row++) {
            final int interval = order[row];
            writeBound(skipIndex, lowerOffsets[interval], lowerLengths[interval]);
            writeBound(skipIndex, upperOffsets[interval], upperLengths[interval]);
        }
        final BytesRef baseValue = base.get();
        skipIndex.writeBytes(baseValue.bytes, baseValue.offset, baseValue.length);
        skipIndex.writeInt(baseValue.length);
        skipIndex.writeInt(intervals);
        final long payload = (long) intervals * IntervalSkip.ROW_BYTES + encodedLength + baseValue.length + IntervalSkip.TRAILER_BYTES;
        return new StringColumnMetadata.Plain.Skipper(IntervalSkip.ID, offset, entries, payload);
    }

    private void writeBound(IndexOutput out, int offset, int length) throws IOException {
        final int shared = sharedWithBase(offset, length);
        out.writeVInt(shared);
        out.writeVInt(length - shared);
        out.writeBytes(arena, offset + shared, length - shared);
    }
}
