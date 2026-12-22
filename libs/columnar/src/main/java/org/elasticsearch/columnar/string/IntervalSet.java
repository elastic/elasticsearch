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
import java.util.List;

/**
 * The intervals of {@link IntervalSkip} under one way of cutting the entries, kept by {@link IntervalSkipWriter}. The
 * entries are cut into partitions, and a partition is sorted and encoded as soon as it is full, so the writer holds the
 * intervals of one partition in full and the others in their encoded form. It writes them when they serve the column
 * better than its filters do.
 */
final class IntervalSet {

    private final BytesRefBuilder base;
    private final int partitionLimit;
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
    private int partitionEntries;
    private final ByteBuffersDataOutput sealed = new ByteBuffersDataOutput();
    private long[] partitionStarts = new long[8];
    private int[] partitionCounts = new int[8];
    private int partitions;
    private boolean disabled;

    IntervalSet(BytesRefBuilder base, int partitionLimit) {
        this.base = base;
        this.partitionLimit = partitionLimit;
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

    /** Closes the entry {@link #beginEntry} opened, and the partition if it is full; returns whether it did. */
    boolean endEntry() throws IOException {
        if (disabled) {
            return false;
        }
        entries++;
        partitionEntries++;
        boolean full = false;
        if (partitionEntries >= partitionLimit || intervals >= IntervalSkipWriter.PARTITION_INTERVALS) {
            seal();
            full = true;
        }
        if (heldBytes() > IntervalSkipWriter.MAX_HELD_BYTES) {
            disable();
        }
        return full;
    }

    /** The bytes the region would take for the entries so far, not counting the partition being filled. */
    long encodedBytes() {
        return (long) entries * IntervalSkip.ENTRY_BYTES + (long) partitions * IntervalSkip.PARTITION_BYTES + sealed.size();
    }

    /** An estimate of the heap the intervals hold. */
    private long heldBytes() {
        return encodedBytes() + (long) intervals * 56 + arenaLength;
    }

    void disable() {
        disabled = true;
        arena = new byte[0];
        lowerOffsets = lowerLengths = upperOffsets = upperLengths = intervalEntries = new int[0];
        entrySlots = new long[0];
        entryDocs = new int[0];
        sealed.reset();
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
     * Whether the intervals, and {@code alongsideBytes} of small filters, if any, take fewer bytes than {@code filterBytes},
     * the filters of the column, and rule out well enough, which is at most {@code maxExtras} extra entries. How well
     * is the entries besides its own that a value of the column falls in, which is each one a chunk to read in vain. It is
     * measured on {@code samples}, values of the column, by the search a query makes.
     */
    boolean worthwhile(long filterBytes, long alongsideBytes, double maxExtras, List<BytesRef> samples) throws IOException {
        if (disabled) {
            return false;
        }
        seal();
        if (partitions == 0 || encodedBytes() + base.length() + IntervalSkip.TRAILER_BYTES + alongsideBytes >= filterBytes) {
            return false;
        }
        return samples.isEmpty() == false && extras(samples) <= maxExtras;
    }

    /** The entries besides its own that a sample falls in, on average, among the partitions sealed so far. */
    double extras(List<BytesRef> samples) throws IOException {
        if (samples.isEmpty() || partitions == 0) {
            return 0;
        }
        final IntervalLookup lookup = lookup();
        long extra = 0;
        for (BytesRef sample : samples) {
            extra += lookup.entriesHolding(sample).length - 1;
        }
        return (double) extra / samples.size();
    }

    private IntervalLookup lookup() {
        final BytesRef baseValue = base.get();
        return new IntervalLookup(
            sealed.toDataInput(),
            Arrays.copyOf(partitionStarts, partitions),
            Arrays.copyOf(partitionCounts, partitions),
            sealed.size(),
            Arrays.copyOfRange(baseValue.bytes, baseValue.offset, baseValue.offset + baseValue.length),
            entries
        );
    }

    /** Sorts and encodes the intervals of the partition being filled, and starts the next. */
    private void seal() throws IOException {
        if (intervals > 0) {
            if (partitions == partitionStarts.length) {
                partitionStarts = Arrays.copyOf(partitionStarts, partitions * 2);
                partitionCounts = Arrays.copyOf(partitionCounts, partitions * 2);
            }
            partitionStarts[partitions] = sealed.size();
            partitionCounts[partitions++] = intervals;
            encode(sort());
        }
        arenaLength = 0;
        intervals = 0;
        partitionEntries = 0;
    }

    /** The intervals of the partition in order of the lower bound. */
    private int[] sort() {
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
        return rows;
    }

    /**
     * Writes the partition: a table of block offsets, then the intervals in blocks of {@link IntervalSkip#BLOCK_ROWS} rows. A
     * block opens with its first lower bound and the highest upper bound up to its end, which a search reads to know whether
     * to look further back. A row is its lower bound against the one before, its entry against the one before, and its upper
     * bound against its own lower.
     */
    private void encode(int[] order) throws IOException {
        final int blocks = (intervals + IntervalSkip.BLOCK_ROWS - 1) / IntervalSkip.BLOCK_ROWS;
        final int[] blockOffsets = new int[blocks];
        final ByteBuffersDataOutput data = new ByteBuffersDataOutput();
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
            blockOffsets[block] = Math.toIntExact(data.size());
            final int first = order[from];
            writeBound(data, arena, lowerOffsets[first], lowerLengths[first], baseValue.bytes, baseValue.offset, baseValue.length);
            writeBound(data, arena, upperOffsets[order[top]], upperLengths[order[top]], arena, lowerOffsets[first], lowerLengths[first]);
            int previous = first;
            int previousEntry = 0;
            for (int row = from; row < to; row++) {
                final int interval = order[row];
                if (row == from) {
                    data.writeVInt(intervalEntries[interval]);
                } else {
                    writeBound(
                        data,
                        arena,
                        lowerOffsets[interval],
                        lowerLengths[interval],
                        arena,
                        lowerOffsets[previous],
                        lowerLengths[previous]
                    );
                    data.writeZInt(intervalEntries[interval] - previousEntry);
                }
                writeBound(
                    data,
                    arena,
                    upperOffsets[interval],
                    upperLengths[interval],
                    arena,
                    lowerOffsets[interval],
                    lowerLengths[interval]
                );
                previous = interval;
                previousEntry = intervalEntries[interval];
            }
        }
        for (int blockOffset : blockOffsets) {
            sealed.writeInt(blockOffset);
        }
        data.copyTo(sealed);
    }

    /** Writes {@code value} as the length it shares with {@code reference} and the bytes after. */
    private static void writeBound(
        ByteBuffersDataOutput out,
        byte[] value,
        int offset,
        int length,
        byte[] reference,
        int referenceOffset,
        int referenceLength
    ) throws IOException {
        final int common = Arrays.mismatch(value, offset, offset + length, reference, referenceOffset, referenceOffset + referenceLength);
        final int shared = common < 0 ? Math.min(length, referenceLength) : common;
        out.writeVInt(shared);
        out.writeVInt(length - shared);
        out.writeBytes(value, offset + shared, length - shared);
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

    /** Appends the region to {@code skipIndex}, with what {@code filters} adds to it; call it only after {@link #worthwhile} said yes. */
    StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex, IntervalSkip.Filters filters) throws IOException {
        seal();
        final long offset = skipIndex.getFilePointer();
        for (int entry = 0; entry < entries; entry++) {
            skipIndex.writeLong(entrySlots[entry]);
            skipIndex.writeInt(entryDocs[entry]);
        }
        for (int partition = 0; partition < partitions; partition++) {
            skipIndex.writeLong(partitionStarts[partition]);
            skipIndex.writeInt(partitionCounts[partition]);
        }
        sealed.copyTo(skipIndex);
        final BytesRef baseValue = base.get();
        skipIndex.writeBytes(baseValue.bytes, baseValue.offset, baseValue.length);
        skipIndex.writeInt(baseValue.length);
        skipIndex.writeInt(partitions);
        final long filterBytes = filters.appendTo(skipIndex);
        skipIndex.writeLong(filterBytes);
        final long payload = (long) partitions * IntervalSkip.PARTITION_BYTES + sealed.size() + baseValue.length
            + IntervalSkip.TRAILER_BYTES + filterBytes + IntervalSkip.FILTERS_TRAILER_BYTES;
        return new StringColumnMetadata.Plain.Skipper(IntervalSkip.ID, offset, entries, payload);
    }
}
