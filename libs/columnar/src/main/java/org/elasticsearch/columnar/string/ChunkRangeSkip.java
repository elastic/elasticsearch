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
 * The kind for a plain column whose values are not in order. Each entry, one compressed chunk, records a lower and an
 * upper bound of the values it owns. Entries are not in order, so a reader checks them one at a time.
 *
 * <p>With {@code s} the number of bytes the smallest and the largest value of an entry share, capped at
 * {@link #MAX_SHARED_BYTES}, both bounds are cut to {@code s + b} bytes, where {@code b} is
 * {@link AdaptivePlainSkip#boundBytes()}. A lower bound is a prefix, so it is never above the smallest value. An upper
 * bound that was cut is rounded up, so it is never below the largest value. Cutting after the shared part keeps entries
 * apart whose values start with the same long text.
 *
 * <p>Every value of an entry lies within its bounds, so a query that lies outside them matches none. The bounds may be
 * wider than the values, so a query inside them can still match none, and they never show that a value matches.
 *
 * <p>A reader uses the bounds for range and prefix queries. A query for a term or for any of a set of terms is left to a
 * membership filter and reads the column as it does without bounds. Documents are walked through
 * {@link PlainRangePresence}, which checks each one against the chunks the query keeps. A query that rules out no chunk,
 * or few, reads the same values as without bounds and still pays that check on every document, so it can be slower than
 * on a column that has none.
 *
 * <p>The region is a directory of {@link #ENTRY_BYTES} per entry, followed by a payload. An entry records its first
 * slot, the document that holds it, its flags, the length of the prefix its two bounds share, the length of what
 * follows that prefix in each bound, and where in the payload it starts. The payload of an entry is the shared prefix,
 * then the rest of the lower bound, then the rest of the upper bound.
 */
final class ChunkRangeSkip implements PlainSkipKind {

    static final byte ID = 4;

    /** Reads any region; it has no bound length, so it cannot write. */
    static final ChunkRangeSkip INSTANCE = new ChunkRangeSkip(0);

    /** The most bytes of the prefix that the smallest and the largest value share that a bound is extended by. */
    static final int MAX_SHARED_BYTES = 256;

    /**
     * The longest bound a region can hold. A reader rejects a longer one as corrupt, so this is part of the format and may
     * not shrink. The writer's limits, {@link #MAX_SHARED_BYTES} and {@link AdaptivePlainSkip#MAX_BOUND_BYTES}, may change
     * as long as their sum stays within it.
     */
    static final int MAX_BOUND_LENGTH = 512;

    /** The entry owns no value, only nulls. */
    static final byte NO_VALUES = 1;

    /** The upper bound has no finite value: every byte it would keep of the largest value is {@code 0xFF}. */
    static final byte UNBOUNDED_ABOVE = 2;

    static final int ENTRY_BYTES = Long.BYTES + Integer.BYTES + Byte.BYTES + 3 * Short.BYTES + Long.BYTES;

    static final int DOC_FIELD = Long.BYTES;
    static final int FLAGS_FIELD = DOC_FIELD + Integer.BYTES;
    static final int SHARED_LENGTH_FIELD = FLAGS_FIELD + Byte.BYTES;
    static final int LOWER_LENGTH_FIELD = SHARED_LENGTH_FIELD + Short.BYTES;
    static final int UPPER_LENGTH_FIELD = LOWER_LENGTH_FIELD + Short.BYTES;
    static final int OFFSET_FIELD = UPPER_LENGTH_FIELD + Short.BYTES;

    private final int boundBytes;

    private ChunkRangeSkip(int boundBytes) {
        this.boundBytes = boundBytes;
    }

    /** The kind that writes bounds of {@code boundBytes} bytes beyond what the smallest and the largest value share. */
    static ChunkRangeSkip forWriting(int boundBytes) {
        return new ChunkRangeSkip(boundBytes);
    }

    @Override
    public byte id() {
        return ID;
    }

    @Override
    public Writer newWriter(Directory directory, IOContext context, String dataName, long numValues) {
        if (boundBytes == 0) {
            throw new IllegalStateException("a kind made for reading has no bound length to write with");
        }
        return new ChunkRangeWriter(directory, context, dataName, numValues, boundBytes);
    }

    @Override
    public Reader newReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        return new ChunkRangeReader(skipper, numValues, skipIndex);
    }

    @Override
    public long regionLength(int entryCount, long payloadLength) {
        return (long) ENTRY_BYTES * entryCount + payloadLength;
    }
}
