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
import org.elasticsearch.columnar.membership.Hash64;
import org.elasticsearch.columnar.membership.MembershipFilterBuilder;
import org.elasticsearch.columnar.membership.MembershipProbe;

import java.io.IOException;
import java.util.Arrays;

/**
 * Reads the region of {@link IntervalSkip}. A term query finds the intervals that hold the term by searching the partitions,
 * and the entries of those are the only ones that may hold it. Entries are in slot order but the table is not, so the
 * entries a query keeps are worked out once and searched. A query that is no term rules out none. Where the region has a
 * small filter for each entry after the intervals, it rules out more of the entries the intervals keep.
 */
final class IntervalSkipReader implements PlainSkipKind.Reader {

    private static final int[] NONE = new int[0];

    private final RandomAccessInput region;
    private final int entryCount;
    private final long numValues;
    private final IntervalLookup lookup;
    private final long filtersBase;
    private final long filtersEnd;
    private PlainSkipQuery candidatesQuery;
    private int[] candidates;

    IntervalSkipReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        this.entryCount = skipper.entryCount();
        this.numValues = numValues;
        final long room = skipIndex.length() - skipper.dataOffset();
        final long directory = (long) entryCount * IntervalSkip.ENTRY_BYTES;
        final long length = directory + skipper.payloadLength();
        if (skipper.dataOffset() < 0
            || length > room
            || skipper.payloadLength() < IntervalSkip.TRAILER_BYTES + IntervalSkip.FILTERS_TRAILER_BYTES) {
            throw corruptRegion(skipper, skipIndex);
        }
        this.region = skipIndex.randomAccessSlice(skipper.dataOffset(), length);
        final long filterBytes = region.readLong(length - IntervalSkip.FILTERS_TRAILER_BYTES);
        final long intervalsEnd = length - IntervalSkip.FILTERS_TRAILER_BYTES - filterBytes;
        final long offsets = (long) (entryCount + 1) * Long.BYTES;
        if (filterBytes < 0
            || (filterBytes > 0 && filterBytes < offsets + (long) entryCount * MembershipFilterBuilder.BUCKET_BYTES)
            || intervalsEnd < directory + IntervalSkip.TRAILER_BYTES) {
            throw corruptRegion(skipper, skipIndex);
        }
        this.filtersBase = filterBytes == 0 ? -1 : intervalsEnd;
        this.filtersEnd = length - IntervalSkip.FILTERS_TRAILER_BYTES;
        final int partitionCount = region.readInt(intervalsEnd - Integer.BYTES);
        final int baseLength = region.readInt(intervalsEnd - IntervalSkip.TRAILER_BYTES);
        final long table = (long) partitionCount * IntervalSkip.PARTITION_BYTES;
        final long partitionsBase = directory + table;
        final long partitionsEnd = intervalsEnd - IntervalSkip.TRAILER_BYTES - baseLength;
        if (partitionCount < 0 || baseLength < 0 || partitionsEnd < partitionsBase) {
            throw corruptRegion(skipper, skipIndex);
        }
        final byte[] base = new byte[baseLength];
        for (int i = 0; i < baseLength; i++) {
            base[i] = region.readByte(partitionsEnd + i);
        }
        final long[] starts = new long[partitionCount];
        final int[] counts = new int[partitionCount];
        long previous = -1;
        for (int partition = 0; partition < partitionCount; partition++) {
            final long at = directory + (long) partition * IntervalSkip.PARTITION_BYTES;
            final long start = region.readLong(at);
            counts[partition] = region.readInt(at + Long.BYTES);
            if (start <= previous || start < 0 || partitionsBase + start >= partitionsEnd || counts[partition] <= 0) {
                throw corruptRegion(skipper, skipIndex);
            }
            starts[partition] = partitionsBase + start;
            previous = start;
        }
        this.lookup = new IntervalLookup(region, starts, counts, partitionsEnd, base, entryCount);
    }

    private static CorruptIndexException corruptRegion(StringColumnMetadata.Plain.Skipper skipper, IndexInput skipIndex) {
        return new CorruptIndexException(
            "plain skip intervals at [" + skipper.dataOffset() + "] with [" + skipper.entryCount() + "] entries are outside the skip index",
            skipIndex
        );
    }

    /** Whether the intervals are followed by a small filter for each entry. */
    boolean hasFilters() {
        return filtersBase >= 0;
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
                final int[] holding = lookup.entriesHolding(term);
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
            if (filtersBase >= 0) {
                distinct = filtered(found, distinct, query);
            }
            candidates = Arrays.copyOf(found, distinct);
            candidatesQuery = query;
        }
        return candidates;
    }

    /** Keeps, of the first {@code count} entries, those whose small filter may hold a term of {@code query}. */
    private int filtered(int[] entries, int count, PlainSkipQuery query) throws IOException {
        final long[] hashes = new long[query.terms().size()];
        int at = 0;
        for (BytesRef term : query.terms()) {
            hashes[at++] = Hash64.ofBytes(term);
        }
        final MembershipProbe probe = MembershipProbe.of(hashes);
        final long filters = filtersBase + (long) (entryCount + 1) * Long.BYTES;
        int kept = 0;
        for (int i = 0; i < count; i++) {
            final int entry = entries[i];
            final long start = region.readLong(filtersBase + (long) entry * Long.BYTES);
            final long end = region.readLong(filtersBase + (long) (entry + 1) * Long.BYTES);
            final long bytes = end - start;
            if (start < 0
                || filters + end > filtersEnd
                || bytes <= 0
                || bytes > MembershipFilterBuilder.MAX_FILTER_BYTES
                || bytes % MembershipFilterBuilder.BUCKET_BYTES != 0) {
                throw corrupt(entry, "the filter spans [" + start + ", " + end + ") of the filters");
            }
            if (probe.mayContainAny(region, filters + start, (int) bytes)) {
                entries[kept++] = entry;
            }
        }
        return kept;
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
