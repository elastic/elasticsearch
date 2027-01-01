/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.codec.tsdb.es95.runtable;

import org.apache.lucene.store.DataInput;
import org.apache.lucene.util.packed.DirectMonotonicReader;
import org.apache.lucene.util.packed.DirectMonotonicWriter;

import java.io.IOException;

/**
 * What the metadata of a monotonic column says about each of its blocks, without reading the column: where
 * the bytes of a value are and which values the first entry of a block can hold.
 *
 * <p>A run table is read through such columns, and a read should touch, and a prefetch fetch, only the part
 * of a column the docs at hand need. Two things stand in the way. A lookup of the run that contains a doc is
 * a binary search over {@code startDoc[]}, whose probes are spread over the whole column: the bounds here
 * confine it to the block or two that can hold the run. And only the column's metadata knows where the
 * bytes of an entry are. Both come from the per-block metadata {@link DirectMonotonicWriter} writes, which
 * {@link DirectMonotonicReader.Meta} keeps to itself, so {@link #read} parses the same bytes a second time.
 */
final class MonotonicBlocks {

    /** Bytes {@link DirectMonotonicWriter} writes to the meta stream for one block. */
    private static final int META_BYTES_PER_BLOCK = Long.BYTES + Integer.BYTES + Long.BYTES + Byte.BYTES;

    /** The most bytes one read of a packed entry touches. */
    private static final int MAX_ENTRY_READ_BYTES = Long.BYTES;

    private final int blockShift;
    private final long numEntries;
    /** Per block, a value at or below every entry of the block. */
    private final long[] lowerBounds;
    /** Per block, a value at or above the block's first entry. */
    private final long[] firstEntryUpperBounds;
    /** Per block, the offset of its bytes within the column. */
    private final long[] offsets;
    private final byte[] bitsPerEntry;
    private final long length;

    private MonotonicBlocks(
        int blockShift,
        long numEntries,
        long[] lowerBounds,
        long[] firstEntryUpperBounds,
        long[] offsets,
        byte[] bitsPerEntry,
        long length
    ) {
        this.blockShift = blockShift;
        this.numEntries = numEntries;
        this.lowerBounds = lowerBounds;
        this.firstEntryUpperBounds = firstEntryUpperBounds;
        this.offsets = offsets;
        this.bitsPerEntry = bitsPerEntry;
        this.length = length;
    }

    /** Number of meta bytes of a column of {@code numEntries} entries. */
    static int metaBytes(long numEntries, int blockShift) {
        return numBlocks(numEntries, blockShift) * META_BYTES_PER_BLOCK;
    }

    private static int numBlocks(long numEntries, int blockShift) {
        return Math.toIntExact((numEntries + (1L << blockShift) - 1) >>> blockShift);
    }

    /**
     * Parses the metadata of a column of {@code numEntries} entries that is {@code length} bytes long.
     *
     * @param meta positioned at the column's {@link DirectMonotonicWriter} metadata
     */
    static MonotonicBlocks read(final DataInput meta, long numEntries, int blockShift, long length) throws IOException {
        final int numBlocks = numBlocks(numEntries, blockShift);
        final long[] lowerBounds = new long[numBlocks];
        final long[] firstEntryUpperBounds = new long[numBlocks];
        final long[] offsets = new long[numBlocks];
        final byte[] bitsPerEntry = new byte[numBlocks];
        for (int block = 0; block < numBlocks; block++) {
            // An entry is min + (long) (averageIncrement * indexInBlock) + delta, with 0 <= delta < 2^bits and a
            // non-negative increment, so min bounds every entry of the block from below and min + 2^bits - 1 bounds
            // its first entry from above.
            final long min = meta.readLong();
            meta.readInt();
            offsets[block] = meta.readLong();
            final byte bits = meta.readByte();
            bitsPerEntry[block] = bits;
            lowerBounds[block] = min;
            firstEntryUpperBounds[block] = bits >= Long.SIZE - 1 ? Long.MAX_VALUE : min + (1L << bits) - 1;
        }
        return new MonotonicBlocks(blockShift, numEntries, lowerBounds, firstEntryUpperBounds, offsets, bitsPerEntry, length);
    }

    /**
     * The first entry that can be the last one at or below {@code value}: the first entry of the last block that
     * certainly starts at or below it.
     */
    long firstIndex(long value) {
        return (long) firstBlock(value) << blockShift;
    }

    /**
     * The last entry that can be the last one at or below {@code value}: the last entry of the last block that can
     * start at or below it.
     */
    long lastIndex(long value) {
        return Math.min(numEntries, (lastBlock(value) + 1L) << blockShift) - 1;
    }

    /** Offset, within the column, of the bytes of the blocks that can hold the last entry at or below {@code value}. */
    long startOffset(long value) {
        return offsets[firstBlock(value)];
    }

    /** End offset, within the column, of the bytes of the blocks that can hold the last entry at or below {@code value}. */
    long endOffset(long value) {
        final int block = lastBlock(value);
        return block + 1 < offsets.length ? offsets[block + 1] : length;
    }

    /**
     * Offset, within the column, of the bytes a read of entry {@code index} starts at, or {@code -1} if the read
     * touches no bytes, which is the case in a block of evenly spaced entries.
     */
    long entryStartOffset(long index) {
        final int block = (int) (index >>> blockShift);
        final int bits = bitsPerEntry[block];
        if (bits == 0) {
            return -1;
        }
        return offsets[block] + (((index & ((1L << blockShift) - 1)) * bits) >>> 3);
    }

    /** End offset, within the column, of the bytes a read that starts at {@code entryStartOffset} can touch. */
    long entryEndOffset(long entryStartOffset) {
        return Math.min(length, entryStartOffset + MAX_ENTRY_READ_BYTES);
    }

    // The bounds of neighbouring blocks are not ordered among themselves, so both scan every block. A column has
    // one block per 2^blockShift entries, a few dozen at most.
    private int firstBlock(long value) {
        for (int block = firstEntryUpperBounds.length - 1; block > 0; block--) {
            if (firstEntryUpperBounds[block] <= value) {
                return block;
            }
        }
        return 0;
    }

    private int lastBlock(long value) {
        for (int block = lowerBounds.length - 1; block > 0; block--) {
            if (lowerBounds[block] <= value) {
                return block;
            }
        }
        return 0;
    }
}
