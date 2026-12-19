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
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;

import java.io.IOException;
import java.util.Arrays;

/**
 * Reads the region of {@link IntervalSkip}. A term query finds the intervals that hold the term by searching the table,
 * and the entries of those are the only ones that may hold it. Entries are in slot order but the table is not, so the
 * entries a query keeps are worked out once and searched. A query that is no term rules out none.
 */
final class IntervalSkipReader implements PlainSkipKind.Reader {

    private static final int[] NONE = new int[0];

    private final RandomAccessInput region;
    private final int entryCount;
    private final long numValues;
    private final int intervalCount;
    private final long tableBase;
    private final long boundsBase;
    private final long boundsLength;
    private final byte[] base;
    private PlainSkipQuery candidatesQuery;
    private int[] candidates;

    IntervalSkipReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        this.entryCount = skipper.entryCount();
        this.numValues = numValues;
        final long room = skipIndex.length() - skipper.dataOffset();
        final long directory = (long) entryCount * IntervalSkip.ENTRY_BYTES;
        final long length = directory + skipper.payloadLength();
        if (skipper.dataOffset() < 0 || length > room || skipper.payloadLength() < IntervalSkip.TRAILER_BYTES) {
            throw corruptRegion(skipper, skipIndex);
        }
        this.region = skipIndex.randomAccessSlice(skipper.dataOffset(), length);
        this.intervalCount = region.readInt(length - Integer.BYTES);
        final int baseLength = region.readInt(length - IntervalSkip.TRAILER_BYTES);
        final long table = (long) intervalCount * IntervalSkip.ROW_BYTES;
        final long bounds = length - IntervalSkip.TRAILER_BYTES - baseLength - directory - table;
        if (intervalCount < 0 || baseLength < 0 || bounds < 0) {
            throw corruptRegion(skipper, skipIndex);
        }
        this.tableBase = directory;
        this.boundsBase = directory + table;
        this.boundsLength = bounds;
        this.base = new byte[baseLength];
        for (int i = 0; i < baseLength; i++) {
            base[i] = region.readByte(boundsBase + bounds + i);
        }
    }

    private static CorruptIndexException corruptRegion(StringColumnMetadata.Plain.Skipper skipper, IndexInput skipIndex) {
        return new CorruptIndexException(
            "plain skip intervals at [" + skipper.dataOffset() + "] with [" + skipper.entryCount() + "] entries are outside the skip index",
            skipIndex
        );
    }

    @Override
    public int entryCount() {
        return entryCount;
    }

    @Override
    public int firstDoc(int entry) throws IOException {
        checkEntry(entry);
        final int doc = region.readInt((long) entry * IntervalSkip.ENTRY_BYTES + Long.BYTES);
        if (doc < 0) {
            throw corrupt(entry, "the entry starts at the document [" + doc + "]");
        }
        return doc;
    }

    @Override
    public long firstSlot(int entry) throws IOException {
        checkEntry(entry);
        final long slot = region.readLong((long) entry * IntervalSkip.ENTRY_BYTES);
        if (slot < 0 || slot >= numValues || (entry == 0 && slot != 0)) {
            throw corrupt(entry, "the first slot is [" + slot + "] of [" + numValues + "]");
        }
        return slot;
    }

    @Override
    public long endSlot(int entry) throws IOException {
        final long first = firstSlot(entry);
        final long end = entry + 1 < entryCount ? firstSlot(entry + 1) : numValues;
        if (end <= first) {
            throw corrupt(entry, "the entry ends at the slot [" + end + "] after starting at [" + first + "]");
        }
        return end;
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
        if (slot < firstSlot(low) || slot >= endSlot(low)) {
            throw corrupt(low, "the slot [" + slot + "] is outside the entry");
        }
        return low;
    }

    @Override
    public boolean excludes(int entry, PlainSkipQuery query) throws IOException {
        checkEntry(entry);
        final int[] kept = candidatesOf(query);
        return kept != null && Arrays.binarySearch(kept, entry) < 0;
    }

    @Override
    public boolean includes(int entry, PlainSkipQuery query) {
        return false;
    }

    @Override
    public boolean mayExclude(PlainSkipQuery query) {
        return isTermQuery(query);
    }

    @Override
    public int nextCandidate(int fromEntry, PlainSkipQuery query) throws IOException {
        final int from = Math.max(fromEntry, 0);
        final int[] kept = candidatesOf(query);
        if (kept == null) {
            return Math.min(from, entryCount);
        }
        int at = Arrays.binarySearch(kept, from);
        if (at < 0) {
            at = -at - 1;
        }
        return at < kept.length ? kept[at] : entryCount;
    }

    @Override
    public int candidatesEnd(int fromEntry, PlainSkipQuery query) {
        // The entries have no order, so any entry after this one may hold the term.
        return entryCount;
    }

    private static boolean isTermQuery(PlainSkipQuery query) {
        return query != null
            && query.terms() != null
            && query.terms().isEmpty() == false
            && query.terms().size() <= BloomSkip.ANY_OF_MAX_TERMS;
    }

    /** The entries, in order, with an interval that holds a term of {@code query}; null where the intervals cannot help. */
    private int[] candidatesOf(PlainSkipQuery query) throws IOException {
        if (isTermQuery(query) == false) {
            return null;
        }
        if (query != candidatesQuery) {
            int[] found = NONE;
            int count = 0;
            for (BytesRef term : query.terms()) {
                final int[] holding = entriesHolding(term);
                found = ArrayUtil.grow(found, count + holding.length);
                System.arraycopy(holding, 0, found, count, holding.length);
                count += holding.length;
            }
            Arrays.sort(found, 0, count);
            int distinct = 0;
            for (int i = 0; i < count; i++) {
                if (i == 0 || found[i] != found[i - 1]) {
                    found[distinct++] = found[i];
                }
            }
            candidates = Arrays.copyOf(found, distinct);
            candidatesQuery = query;
        }
        return candidates;
    }

    /** The entries whose intervals hold {@code term}. */
    private int[] entriesHolding(BytesRef term) throws IOException {
        int low = 0;
        int high = intervalCount - 1;
        int last = -1;
        while (low <= high) {
            final int middle = (low + high) >>> 1;
            if (compareBound(boundOffset(middle), term) <= 0) {
                last = middle;
                low = middle + 1;
            } else {
                high = middle - 1;
            }
        }
        int[] found = NONE;
        int count = 0;
        for (int row = last; row >= 0; row--) {
            final int top = region.readInt(rowPosition(row) + 2L * Integer.BYTES);
            if (top < 0 || top > row) {
                throw corrupt(0, "the row [" + row + "] has the highest upper bound at the row [" + top + "]");
            }
            final long topUpper = upperOffset(top);
            if (compareBound(topUpper, term) < 0) {
                break;
            }
            if (compareBound(upperOffset(row), term) >= 0) {
                final int entry = region.readInt(rowPosition(row));
                if (entry < 0 || entry >= entryCount) {
                    throw corrupt(entry, "the interval at the row [" + row + "] bounds an entry outside [0, " + entryCount + ")");
                }
                found = ArrayUtil.grow(found, count + 1);
                found[count++] = entry;
            }
        }
        return Arrays.copyOf(found, count);
    }

    private long rowPosition(int row) {
        return tableBase + (long) row * IntervalSkip.ROW_BYTES;
    }

    /** Where the lower bound of the interval at {@code row} is. */
    private long boundOffset(int row) throws IOException {
        final int offset = region.readInt(rowPosition(row) + Integer.BYTES);
        if (offset < 0 || offset >= boundsLength) {
            throw corrupt(0, "the bounds of the row [" + row + "] are at [" + offset + "] of [" + boundsLength + "]");
        }
        return boundsBase + offset;
    }

    /** Where the upper bound of the interval at {@code row} is, after its lower one. */
    private long upperOffset(int row) throws IOException {
        long position = boundOffset(row);
        final int shared = readVInt(position);
        position += vintLength(shared);
        final int suffix = readVInt(position);
        return position + vintLength(suffix) + suffix;
    }

    /** The sign of the bound at {@code position} against {@code term}, comparing the bytes as unsigned. */
    private int compareBound(long position, BytesRef term) throws IOException {
        final int shared = readVInt(position);
        position += vintLength(shared);
        final int suffix = readVInt(position);
        position += vintLength(suffix);
        if (shared < 0 || shared > base.length || suffix < 0 || position + suffix > boundsBase + boundsLength) {
            throw corrupt(0, "a bound of [" + shared + "] shared bytes and [" + suffix + "] more is outside the region");
        }
        final int length = shared + suffix;
        final int common = Math.min(length, term.length);
        for (int i = 0; i < common; i++) {
            final int bound = (i < shared ? base[i] : region.readByte(position + i - shared)) & 0xff;
            final int other = term.bytes[term.offset + i] & 0xff;
            if (bound != other) {
                return bound < other ? -1 : 1;
            }
        }
        return Integer.compare(length, term.length);
    }

    private int readVInt(long position) throws IOException {
        int value = 0;
        for (int shift = 0; shift < 35; shift += 7) {
            final byte b = region.readByte(position++);
            value |= (b & 0x7f) << shift;
            if (b >= 0) {
                return value;
            }
        }
        throw corrupt(0, "a variable length int is too long");
    }

    private static int vintLength(int value) {
        return value < 1 << 7 ? 1 : value < 1 << 14 ? 2 : value < 1 << 21 ? 3 : value < 1 << 28 ? 4 : 5;
    }

    private void checkEntry(int entry) throws CorruptIndexException {
        if (entry < 0 || entry >= entryCount) {
            throw new CorruptIndexException("plain skip entry [" + entry + "] is outside [0, " + entryCount + ")", region.toString());
        }
    }

    private CorruptIndexException corrupt(int entry, String reason) {
        return new CorruptIndexException("invalid plain skip entry [" + entry + "]: " + reason, region.toString());
    }
}
