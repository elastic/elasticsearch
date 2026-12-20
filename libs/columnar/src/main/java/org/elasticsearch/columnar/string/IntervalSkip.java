/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;

import java.io.IOException;

/**
 * A region of a few intervals for each entry, where an entry is the slots that start in one compressed chunk. The values
 * of a column in no order can still be in runs, as the ids a node generates are, so the values of a chunk fall in a few
 * clusters. The writer keeps for each entry the intervals that bound its clusters, and a query for a term skips an entry
 * none of whose intervals holds the term. It takes far less than a filter does, and it serves a column of runs only, so
 * the writer of {@link BloomSkip} builds both and keeps this one when it rules out well enough.
 *
 * <p>The region is a directory, a table of partitions, the partitions, then the base. The directory has an entry for each
 * chunk: its first slot and its first document. The chunks are cut into partitions, so the writer holds the intervals of
 * one at a time. The table has the start and the count of intervals of each partition. A partition is a table of block
 * offsets and the blocks. Its intervals are sorted by lower bound and cut into blocks of {@link #BLOCK_ROWS}. A block opens
 * with its first lower bound and the highest upper bound up to its end, which a search for the intervals that hold a term
 * walks back by. Each row after that is its lower bound against the one before, its entry against the one before and its
 * upper bound against its own lower bound. A bound is the length it shares with the one it is against, then the bytes
 * after; the first lower bound is against the base, the first value of the column. A search tries every partition. The
 * base and two ints, its length and the count of partitions, end the intervals.
 *
 * <p>Where the runs of the column overlap, so that intervals alone keep many chunks for a term, the intervals are followed by
 * a small filter for each chunk, which rules out most of those. They are the offset of each filter, one more for the end,
 * then the filters, which are as the filters of {@link BloomSkip}. A long ends the region with the bytes of both, and zero
 * where there are no filters.
 */
final class IntervalSkip implements PlainSkipKind {

    static final byte ID = 5;

    /** The bits for each distinct value of the small filters that may follow the intervals. */
    static final int LIGHT_BITS = 6;

    /** The bytes that end the region: the bytes of the small filters before them, or zero. */
    static final int FILTERS_TRAILER_BYTES = Long.BYTES;

    /** Reads a region of intervals; it cannot write, as {@link BloomSkip} writes it when it is the better. */
    static final IntervalSkip INSTANCE = new IntervalSkip();

    /** The first slot and the first document of an entry. */
    static final int ENTRY_BYTES = Long.BYTES + Integer.BYTES;

    /** The rows in a block of the table. */
    static final int BLOCK_ROWS = 16;

    /** The offset of a block in its partition. */
    static final int BLOCK_BYTES = Integer.BYTES;

    /** The start of a partition and its count of intervals. */
    static final int PARTITION_BYTES = Long.BYTES + Integer.BYTES;

    /** The base length and the count of partitions, which end the region. */
    static final int TRAILER_BYTES = 2 * Integer.BYTES;

    /** What follows the intervals in the region: the small filters, and the bytes they took, which may be none. */
    @FunctionalInterface
    interface Filters {

        Filters NONE = out -> 0;

        long appendTo(IndexOutput out) throws IOException;
    }

    private IntervalSkip() {}

    /** Whether {@code kind} is the region of intervals. */
    static boolean isIntervals(byte kind) {
        return kind == ID;
    }

    @Override
    public byte id() {
        return ID;
    }

    @Override
    public Writer newWriter(Directory directory, IOContext context, String dataName, long numValues) {
        throw new IllegalStateException("a region of intervals is written by the writer of filters, which chooses it");
    }

    @Override
    public Reader newReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        return new IntervalSkipReader(skipper, numValues, skipIndex);
    }
}
