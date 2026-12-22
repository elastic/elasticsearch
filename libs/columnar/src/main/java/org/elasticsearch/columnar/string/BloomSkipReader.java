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
import org.elasticsearch.columnar.membership.Hash64;
import org.elasticsearch.columnar.membership.MembershipFilterBuilder;
import org.elasticsearch.columnar.membership.MembershipProbe;

import java.io.IOException;

/**
 * Reads the region of {@link BloomSkip}. An entry is ruled out when its filter holds none of the values of a term query.
 * Entries are in slot order but say nothing about the order of the values, so a query that is no term rules out none.
 */
final class BloomSkipReader implements PlainSkipKind.Reader {

    private final RandomAccessInput region;
    private final int entryCount;
    private final long numValues;
    private final long filtersBase;
    private final long filtersLength;
    private final long segmentBase;
    private final int segmentBytes;
    private final int groupSize;
    private final int groupCount;
    private final long groupsBase;
    private final long groupFiltersLength;
    private int cachedGroup = -1;
    private PlainSkipQuery groupQuery;
    private boolean cachedGroupExcludes;
    private final boolean escapes;
    private PlainSkipQuery probedQuery;
    private MembershipProbe probe;
    private PlainSkipQuery segmentQuery;
    private boolean segmentExcludes;

    BloomSkipReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        this.entryCount = skipper.entryCount();
        this.numValues = numValues;
        this.escapes = skipper.kind() == BloomSkip.ESCAPES_ID;
        final long room = skipIndex.length() - skipper.dataOffset();
        this.filtersBase = (long) entryCount * BloomSkip.ENTRY_BYTES;
        final long payload = skipper.payloadLength();
        final long length = filtersBase + payload;
        final boolean hasSegment = skipper.kind() == BloomSkip.SEGMENT_ID;
        if (skipper.dataOffset() < 0
            || length > room
            || payload < (long) entryCount * MembershipFilterBuilder.BUCKET_BYTES
            || (hasSegment && payload < BloomSkip.SEGMENT_TRAILER_BYTES + MembershipFilterBuilder.BUCKET_BYTES)) {
            throw corruptRegion(skipper, entryCount, skipIndex);
        }
        this.region = skipIndex.randomAccessSlice(skipper.dataOffset(), length);
        if (hasSegment) {
            final int bytes = region.readInt(length - Integer.BYTES);
            final long groupBytes = region.readLong(length - Integer.BYTES - Long.BYTES);
            final int size = region.readInt(length - BloomSkip.SEGMENT_TRAILER_BYTES);
            if (groupBytes < 0 || size < 0 || (groupBytes == 0) != (size == 0)) {
                throw corruptRegion(skipper, entryCount, skipIndex);
            }
            final long chunkFilters = payload - BloomSkip.SEGMENT_TRAILER_BYTES - bytes - groupBytes;
            if (bytes <= 0
                || bytes % MembershipFilterBuilder.BUCKET_BYTES != 0
                || chunkFilters < (long) entryCount * MembershipFilterBuilder.BUCKET_BYTES) {
                throw corruptRegion(skipper, entryCount, skipIndex);
            }
            this.segmentBytes = bytes;
            this.filtersLength = chunkFilters;
            this.groupSize = size;
            this.groupsBase = filtersBase + chunkFilters;
            this.groupCount = size == 0 ? 0 : (int) ((entryCount + (long) size - 1) / size);
            this.groupFiltersLength = groupBytes == 0 ? 0 : groupBytes - (long) (groupCount + 1) * Long.BYTES;
            if (groupBytes != 0 && groupFiltersLength < (long) groupCount * MembershipFilterBuilder.BUCKET_BYTES) {
                throw corruptRegion(skipper, entryCount, skipIndex);
            }
            this.segmentBase = groupsBase + groupBytes;
        } else {
            this.groupSize = 0;
            this.groupCount = 0;
            this.groupFiltersLength = 0;
            this.groupsBase = 0;
            this.segmentBytes = 0;
            this.filtersLength = payload;
            this.segmentBase = 0;
        }
    }

    private static CorruptIndexException corruptRegion(StringColumnMetadata.Plain.Skipper skipper, int entryCount, IndexInput skipIndex) {
        return new CorruptIndexException(
            "plain skip filters at [" + skipper.dataOffset() + "] with [" + entryCount + "] entries are outside the skip index",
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
        final int doc = region.readInt(entryPosition(entry) + BloomSkip.DOC_FIELD);
        if (doc < 0) {
            throw corrupt(entry, "the entry starts at the document [" + doc + "]");
        }
        return doc;
    }

    @Override
    public long firstSlot(int entry) throws IOException {
        checkEntry(entry);
        final long slot = region.readLong(entryPosition(entry));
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
        final MembershipProbe probe = probeOf(query);
        if (probe == null) {
            return false;
        }
        final long start = filterOffset(entry);
        final long end = entry + 1 < entryCount ? filterOffset(entry + 1) : filtersLength;
        final long bytes = end - start;
        if (start < 0
            || (entry == 0 && start != 0)
            || end > filtersLength
            || bytes <= 0
            || bytes > MembershipFilterBuilder.MAX_FILTER_BYTES
            || bytes % MembershipFilterBuilder.BUCKET_BYTES != 0) {
            throw corrupt(entry, "the filter spans [" + start + ", " + end + ") of [" + filtersLength + "] bytes");
        }
        return probe.mayContainAny(region, filtersBase + start, (int) bytes) == false;
    }

    @Override
    public boolean mayExclude(PlainSkipQuery query) {
        return probeOf(query) != null;
    }

    /**
     * The probe for the terms of {@code query}, or null where the filters cannot help: the query is null, holds no terms, or
     * holds more than they pay for. A probe reads a bucket a term in each entry, and the more terms there are the likelier an
     * entry holds one. Terms that are all held keep about {@code 1 - (1 - 1/e)^n} of {@code e} entries, so the filters pay while the
     * terms are no more than the entries, which measured about even at twice that, and are capped where the probes alone
     * cost too much. The escapes are asked about by interval, not for every entry, so only the cap holds them back.
     */
    private MembershipProbe probeOf(PlainSkipQuery query) {
        if (query != probedQuery) {
            final var terms = query == null ? null : query.terms();
            if (terms == null
                || terms.isEmpty()
                || terms.size() > (escapes ? BloomSkip.ANY_OF_MAX_TERMS : Math.min(entryCount, BloomSkip.ANY_OF_MAX_TERMS))) {
                probe = null;
            } else {
                final long[] hashes = new long[terms.size()];
                int at = 0;
                for (BytesRef term : terms) {
                    hashes[at++] = Hash64.ofBytes(term);
                }
                probe = MembershipProbe.of(hashes);
            }
            probedQuery = query;
        }
        return probe;
    }

    @Override
    public boolean includes(int entry, PlainSkipQuery query) {
        return false;
    }

    @Override
    public int nextCandidate(int fromEntry, PlainSkipQuery query) throws IOException {
        if (segmentExcludes(query)) {
            return entryCount;
        }
        int entry = Math.max(fromEntry, 0);
        while (entry < entryCount) {
            if (groupSize > 0) {
                final int group = entry / groupSize;
                if (groupExcludes(group, query)) {
                    entry = (group + 1) * groupSize;
                    continue;
                }
            }
            if (excludes(entry, query) == false) {
                break;
            }
            entry++;
        }
        return Math.min(entry, entryCount);
    }

    /** Whether the filter of the group holds none of the terms, which rules out its entries with one probe. */
    private boolean groupExcludes(int group, PlainSkipQuery query) throws IOException {
        final MembershipProbe probe = probeOf(query);
        if (probe == null) {
            return false;
        }
        if (query == groupQuery && group == cachedGroup) {
            return cachedGroupExcludes;
        }
        final long start = region.readLong(groupsBase + (long) group * Long.BYTES);
        final long end = region.readLong(groupsBase + (long) (group + 1) * Long.BYTES);
        final long bytes = end - start;
        if (start < 0
            || end > groupFiltersLength
            || bytes <= 0
            || bytes % MembershipFilterBuilder.BUCKET_BYTES != 0
            || bytes > MembershipFilterBuilder.MAX_FILTER_BYTES) {
            throw corrupt(group * groupSize, "the group filter spans [" + start + ", " + end + ") of [" + groupFiltersLength + "] bytes");
        }
        final long filters = groupsBase + (long) (groupCount + 1) * Long.BYTES;
        cachedGroupExcludes = probe.mayContainAny(region, filters + start, (int) bytes) == false;
        groupQuery = query;
        cachedGroup = group;
        return cachedGroupExcludes;
    }

    /** Whether the filter of all the values holds none of the terms, which rules out every entry with one probe. */
    private boolean segmentExcludes(PlainSkipQuery query) throws IOException {
        if (segmentBytes == 0) {
            return false;
        }
        final MembershipProbe probe = probeOf(query);
        if (probe == null) {
            return false;
        }
        if (query != segmentQuery) {
            segmentExcludes = probe.mayContainAny(region, segmentBase, segmentBytes) == false;
            segmentQuery = query;
        }
        return segmentExcludes;
    }

    @Override
    public int candidatesEnd(int fromEntry, PlainSkipQuery query) {
        // The entries have no order, so any entry after this one may hold the term.
        return entryCount;
    }

    private void checkEntry(int entry) throws CorruptIndexException {
        if (entry < 0 || entry >= entryCount) {
            throw new CorruptIndexException("plain skip entry [" + entry + "] is outside [0, " + entryCount + ")", region.toString());
        }
    }

    private long entryPosition(int entry) {
        return (long) entry * BloomSkip.ENTRY_BYTES;
    }

    private long filterOffset(int entry) throws IOException {
        return region.readLong(entryPosition(entry) + BloomSkip.OFFSET_FIELD);
    }

    private CorruptIndexException corrupt(int entry, String reason) {
        return new CorruptIndexException("invalid plain skip entry [" + entry + "]: " + reason, region.toString());
    }
}
