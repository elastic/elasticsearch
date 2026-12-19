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

import java.io.IOException;

/**
 * A region of a few intervals for each entry, where an entry is the slots that start in one compressed chunk. The values
 * of a column in no order can still be in runs, as the ids a node generates are, so the values of a chunk fall in a few
 * clusters. The writer keeps for each entry the intervals that bound its clusters, and a query for a term skips an entry
 * none of whose intervals holds the term. It takes far less than a filter does, and it serves a column of runs only, so
 * the writer of {@link BloomSkip} builds both and keeps this one when it rules out well enough.
 *
 * <p>The region is a directory, a table of intervals, then their bounds. The directory has an entry for each chunk:
 * its first slot and its first document. The table has a row for each interval, in order of the lower bound: the entry
 * it bounds, the offset of its bounds, and the row with the highest upper bound among the rows up to and including
 * this one, which a search for the intervals that hold a term walks back by. A bound is stored as the length it shares
 * with the base, the first value of the column, then the bytes after. The base and two ints, its length and the
 * count of intervals, end the region.
 */
final class IntervalSkip implements PlainSkipKind {

    static final byte ID = 5;

    /** Reads a region of intervals; it cannot write, as {@link BloomSkip} writes it when it is the better. */
    static final IntervalSkip INSTANCE = new IntervalSkip();

    /** The first slot and the first document of an entry. */
    static final int ENTRY_BYTES = Long.BYTES + Integer.BYTES;

    /** The entry, the offset of the bounds and the row of the highest upper bound. */
    static final int ROW_BYTES = 3 * Integer.BYTES;

    /** The base length and the count of intervals, which end the region. */
    static final int TRAILER_BYTES = 2 * Integer.BYTES;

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
