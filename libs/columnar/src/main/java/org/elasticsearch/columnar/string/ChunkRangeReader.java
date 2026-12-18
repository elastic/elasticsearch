/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.lucene.util.BytesRef;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/**
 * Reads the region of {@link ChunkRangeSkip}. The entries are not in order, so {@link #nextCandidate} checks them one at
 * a time, and a candidate run is never known to end before the last entry.
 */
final class ChunkRangeReader implements PlainSkipKind.Reader {

    private final RandomAccessInput region;
    private final int entryCount;
    private final long numValues;
    private final long payloadStart;
    private final long payloadLength;

    private final byte[] lower = new byte[ChunkRangeSkip.MAX_BOUND_LENGTH];
    private final byte[] upper = new byte[ChunkRangeSkip.MAX_BOUND_LENGTH];
    private int lowerLength;
    private int upperLength;

    ChunkRangeReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        this.entryCount = skipper.entryCount();
        this.numValues = numValues;
        this.payloadLength = skipper.payloadLength();
        this.payloadStart = (long) entryCount * ChunkRangeSkip.ENTRY_BYTES;
        final long room = skipIndex.length() - payloadStart;
        if (skipper.dataOffset() < 0 || payloadLength < 0 || payloadLength > room || skipper.dataOffset() > room - payloadLength) {
            throw new CorruptIndexException(
                "plain skip chunk ranges at [" + skipper.dataOffset() + "] with [" + entryCount + "] entries are outside the skip index",
                skipIndex
            );
        }
        this.region = skipIndex.randomAccessSlice(skipper.dataOffset(), payloadStart + payloadLength);
    }

    @Override
    public int entryCount() {
        return entryCount;
    }

    @Override
    public int firstDoc(int entry) throws IOException {
        return region.readInt(position(entry) + ChunkRangeSkip.DOC_FIELD);
    }

    @Override
    public long firstSlot(int entry) throws IOException {
        final long slot = region.readLong(position(entry));
        if (slot < 0 || slot >= numValues || (entry == 0 && slot != 0)) {
            throw corrupt("the first slot of the entry [" + entry + "] is [" + slot + "] of [" + numValues + "]");
        }
        return slot;
    }

    @Override
    public long endSlot(int entry) throws IOException {
        return entry + 1 < entryCount ? firstSlot(entry + 1) : numValues;
    }

    @Override
    public int entryOf(long slot) throws IOException {
        int low = 0;
        int high = entryCount - 1;
        while (low < high) {
            final int middle = (low + high + 1) >>> 1;
            if (firstSlot(middle) <= slot) {
                low = middle;
            } else {
                high = middle - 1;
            }
        }
        return low;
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
        final long at = position(entry);
        final byte flags = region.readByte(at + ChunkRangeSkip.FLAGS_FIELD);
        if (flags == ChunkRangeSkip.NO_VALUES) {
            return true;
        }
        if (flags != 0 && flags != ChunkRangeSkip.UNBOUNDED_ABOVE) {
            throw corrupt("the entry [" + entry + "] has unknown flags [" + flags + "]");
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
        for (int entry = Math.max(fromEntry, 0); entry < entryCount; entry++) {
            if (excludes(entry, query) == false) {
                return entry;
            }
        }
        return entryCount;
    }

    @Override
    public int candidatesEnd(int fromEntry, PlainSkipQuery query) {
        return entryCount;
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
            throw corrupt("the bounds of the entry [" + entry + "] are outside its region");
        }
        final long start = payloadStart + offset;
        region.readBytes(start, lower, 0, shared + lowerRest);
        System.arraycopy(lower, 0, upper, 0, shared);
        region.readBytes(start + shared + lowerRest, upper, shared, upperRest);
        lowerLength = shared + lowerRest;
        upperLength = shared + upperRest;
    }

    private long position(int entry) {
        Objects.checkIndex(entry, entryCount);
        return (long) entry * ChunkRangeSkip.ENTRY_BYTES;
    }

    private CorruptIndexException corrupt(String message) {
        return new CorruptIndexException(message, region.toString());
    }

    private static int compare(byte[] bound, int length, BytesRef other) {
        return Arrays.compareUnsigned(bound, 0, length, other.bytes, other.offset, other.offset + other.length);
    }

    private static boolean startsWith(byte[] bound, int length, BytesRef prefix) {
        return length >= prefix.length
            && Arrays.equals(bound, 0, prefix.length, prefix.bytes, prefix.offset, prefix.offset + prefix.length);
    }
}
