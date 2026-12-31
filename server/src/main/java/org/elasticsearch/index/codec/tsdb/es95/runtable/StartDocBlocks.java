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
 * What the metadata of a {@code startDoc[]} column says about each of its blocks, without reading the column:
 * where the block's bytes are and which docs its first run can start at.
 *
 * <p>A lookup of the run that contains a doc is a binary search over {@code startDoc[]}, whose probes are
 * spread over the whole column. These bounds confine the search to the block or two that can hold the run,
 * so a reader only touches, and a prefetch only has to fetch, that part of the column. They come from the
 * per-block metadata {@link DirectMonotonicWriter} writes, which {@link DirectMonotonicReader.Meta} keeps
 * to itself, so {@link #read} parses the same bytes a second time.
 */
final class StartDocBlocks {

    /** Bytes {@link DirectMonotonicWriter} writes to the meta stream for one block: min, average increment, offset and bits per value. */
    private static final int META_BYTES_PER_BLOCK = Long.BYTES + Integer.BYTES + Long.BYTES + Byte.BYTES;

    private final int blockShift;
    private final int numRuns;
    /** Per block, a doc at or before the first doc of every run of the block. */
    private final long[] lowerBounds;
    /** Per block, a doc at or after the first doc of the block's first run. */
    private final long[] firstRunUpperBounds;
    /** Per block, the offset of its bytes within the column. */
    private final long[] offsets;
    private final long length;

    private StartDocBlocks(int blockShift, int numRuns, long[] lowerBounds, long[] firstRunUpperBounds, long[] offsets, long length) {
        this.blockShift = blockShift;
        this.numRuns = numRuns;
        this.lowerBounds = lowerBounds;
        this.firstRunUpperBounds = firstRunUpperBounds;
        this.offsets = offsets;
        this.length = length;
    }

    /** Number of meta bytes of a column of {@code numRuns} values. */
    static int metaBytes(int numRuns, int blockShift) {
        return numBlocks(numRuns, blockShift) * META_BYTES_PER_BLOCK;
    }

    private static int numBlocks(int numRuns, int blockShift) {
        return (int) ((numRuns + (1L << blockShift) - 1) >>> blockShift);
    }

    /**
     * Parses the metadata of a column of {@code numRuns} values that is {@code length} bytes long.
     *
     * @param meta positioned at the column's {@link DirectMonotonicWriter} metadata
     */
    static StartDocBlocks read(final DataInput meta, int numRuns, int blockShift, long length) throws IOException {
        final int numBlocks = numBlocks(numRuns, blockShift);
        final long[] lowerBounds = new long[numBlocks];
        final long[] firstRunUpperBounds = new long[numBlocks];
        final long[] offsets = new long[numBlocks];
        for (int block = 0; block < numBlocks; block++) {
            // A value is min + (long) (averageIncrement * indexInBlock) + delta, with 0 <= delta < 2^bitsPerValue and a
            // non-negative increment, so min bounds every value of the block from below and min + 2^bitsPerValue - 1
            // bounds its first value from above.
            final long min = meta.readLong();
            meta.readInt();
            offsets[block] = meta.readLong();
            final int bitsPerValue = meta.readByte();
            lowerBounds[block] = min;
            firstRunUpperBounds[block] = bitsPerValue >= Long.SIZE - 1 ? Long.MAX_VALUE : min + (1L << bitsPerValue) - 1;
        }
        return new StartDocBlocks(blockShift, numRuns, lowerBounds, firstRunUpperBounds, offsets, length);
    }

    /** The first run that can contain {@code doc}: the first run of the last block that certainly starts at or before it. */
    int firstRun(int doc) {
        return firstBlock(doc) << blockShift;
    }

    /** The last run that can contain {@code doc}: the last run of the last block that can start at or before it. */
    int lastRun(int doc) {
        return (int) Math.min(numRuns, (lastBlock(doc) + 1L) << blockShift) - 1;
    }

    /** Offset, within the column, of the bytes of the blocks that can hold the run of {@code doc}. */
    long startOffset(int doc) {
        return offsets[firstBlock(doc)];
    }

    /** End offset, within the column, of the bytes of the blocks that can hold the run of {@code doc}. */
    long endOffset(int doc) {
        final int block = lastBlock(doc);
        return block + 1 < offsets.length ? offsets[block + 1] : length;
    }

    // The bounds of neighbouring blocks are not ordered among themselves, so both scan every block. A column has
    // one block per 2^blockShift runs, a few dozen at most.
    private int firstBlock(int doc) {
        for (int block = firstRunUpperBounds.length - 1; block > 0; block--) {
            if (firstRunUpperBounds[block] <= doc) {
                return block;
            }
        }
        return 0;
    }

    private int lastBlock(int doc) {
        for (int block = lowerBounds.length - 1; block > 0; block--) {
            if (lowerBounds[block] <= doc) {
                return block;
            }
        }
        return 0;
    }
}
