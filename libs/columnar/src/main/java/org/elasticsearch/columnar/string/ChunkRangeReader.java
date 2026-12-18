/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.BytesRef;

import java.io.IOException;
import java.util.Arrays;

/**
 * Reads the region of {@link ChunkRangeSkip}. The entries are not in order, so {@link #nextCandidate} checks them one at
 * a time, and a candidate run is never known to end before the last entry.
 */
final class ChunkRangeReader extends SlotDirectoryReader {

    private final byte[] lower = new byte[ChunkRangeSkip.MAX_BOUND_LENGTH];
    private final byte[] upper = new byte[ChunkRangeSkip.MAX_BOUND_LENGTH];
    private int lowerLength;
    private int upperLength;

    ChunkRangeReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        super(skipper, numValues, skipIndex, 0, ChunkRangeSkip.ENTRY_BYTES, "chunk ranges");
    }

    @Override
    public boolean mayExclude(PlainSkipQuery query) {
        return query.terms() == null;
    }

    @Override
    public boolean excludes(int entry, PlainSkipQuery query) throws IOException {
        if (query.terms() != null) {
            return false;
        }
        checkEntry(entry);
        final long at = entryPosition(entry);
        final byte flags = region.readByte(at + ChunkRangeSkip.FLAGS_FIELD);
        if (flags == ChunkRangeSkip.NO_VALUES) {
            return true;
        }
        if (flags != 0 && flags != ChunkRangeSkip.UNBOUNDED_ABOVE) {
            throw corrupt(entry, "unknown flags [" + flags + "]");
        }
        readBounds(entry, at);
        final boolean upperFinite = flags == 0;
        return query.prefix() != null ? excludesPrefix(query.prefix(), upperFinite) : excludesRange(query, upperFinite);
    }

    private boolean excludesPrefix(BytesRef prefix, boolean upperFinite) {
        if (upperFinite && compare(upper, upperLength, prefix) < 0) {
            return true;
        }
        return compare(lower, lowerLength, prefix) > 0 && startsWith(lower, lowerLength, prefix) == false;
    }

    private boolean excludesRange(PlainSkipQuery query, boolean upperFinite) {
        if (query.lower() != null && upperFinite) {
            final int comparison = compare(upper, upperLength, query.lower());
            if (comparison < 0 || (comparison == 0 && query.includeLower() == false)) {
                return true;
            }
        }
        if (query.upper() != null) {
            final int comparison = compare(lower, lowerLength, query.upper());
            return comparison > 0 || (comparison == 0 && query.includeUpper() == false);
        }
        return false;
    }

    /** A bound may be cut or rounded up, so it never proves that a value matches. */
    @Override
    public boolean includes(int entry, PlainSkipQuery query) {
        return false;
    }

    @Override
    public int nextCandidate(int fromEntry, PlainSkipQuery query) throws IOException {
        for (int entry = Math.max(fromEntry, 0); entry < entryCount(); entry++) {
            if (excludes(entry, query) == false) {
                return entry;
            }
        }
        return entryCount();
    }

    @Override
    public int candidatesEnd(int fromEntry, PlainSkipQuery query) {
        return entryCount();
    }

    private void readBounds(int entry, long at) throws IOException {
        final int shared = region.readShort(at + ChunkRangeSkip.SHARED_LENGTH_FIELD);
        final int lowerRest = region.readShort(at + ChunkRangeSkip.LOWER_LENGTH_FIELD);
        final int upperRest = region.readShort(at + ChunkRangeSkip.UPPER_LENGTH_FIELD);
        final long offset = region.readLong(at + ChunkRangeSkip.OFFSET_FIELD);
        final long length = (long) shared + lowerRest + upperRest;
        if (shared < 0
            || lowerRest < 0
            || upperRest < 0
            || shared + lowerRest > ChunkRangeSkip.MAX_BOUND_LENGTH
            || shared + upperRest > ChunkRangeSkip.MAX_BOUND_LENGTH
            || offset < 0
            || offset > payloadLength - length) {
            throw corrupt(entry, "the bounds are outside the region");
        }
        final long start = payloadStart + offset;
        region.readBytes(start, lower, 0, shared + lowerRest);
        System.arraycopy(lower, 0, upper, 0, shared);
        region.readBytes(start + shared + lowerRest, upper, shared, upperRest);
        lowerLength = shared + lowerRest;
        upperLength = shared + upperRest;
    }

    private static int compare(byte[] bound, int length, BytesRef other) {
        return Arrays.compareUnsigned(bound, 0, length, other.bytes, other.offset, other.offset + other.length);
    }

    private static boolean startsWith(byte[] bound, int length, BytesRef prefix) {
        return length >= prefix.length
            && Arrays.equals(bound, 0, prefix.length, prefix.bytes, prefix.offset, prefix.offset + prefix.length);
    }
}
