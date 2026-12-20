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
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.IOUtils;
import org.elasticsearch.columnar.membership.Hash64;
import org.elasticsearch.columnar.membership.MembershipFilterBuilder;

import java.io.IOException;
import java.util.Arrays;

/**
 * Writes the region of {@link BloomSkip}. An entry is written when the next one starts, so a column of one entry writes
 * nothing. A column whose values ascend writes nothing either, since {@link SortedSeparatorsSkip} serves it better, but
 * that is known only at the end, so the directory and the filters wait in temporary files until {@code finish} appends
 * them to the skip index, or drops them. An entry holds the hashes of its values until it is written, so its filter is
 * sized for the values it has, not for the most it could have.
 */
final class BloomSkipWriter implements PlainSkipKind.Writer {

    private final Directory directory;
    private final IOContext context;
    private final String dataName;
    private final long numValues;
    private final int bitsPerValue;
    private final boolean escapes;
    private final MembershipFilterBuilder segment;
    private final IntervalSkipWriter intervals;
    private final BytesRefBuilder previous = new BytesRefBuilder();
    private long[] hashes = new long[256];
    private int hashCount;
    private IndexOutput directoryOutput;
    private IndexOutput filtersOutput;
    private IndexOutput groupsOutput;
    private IndexOutput lightOutput;
    private String lightName;
    private long lightLength;
    private long[] lightOffsets = new long[16];
    private String groupsName;
    private long[] groupHashes = new long[256];
    private int groupHashCount;
    private int groupEntries;
    private long groupsLength;
    private long[] groupOffsets = new long[16];
    private int groupCount;
    private String directoryName;
    private String filtersName;
    private long filtersLength;
    private long nextAddress;
    private int ownerChunk = -1;
    private int started;
    private int written;
    private long pendingSlot;
    private int pendingDoc;
    private long lastHash;
    private boolean lastAdded;
    private boolean ordered = true;
    private boolean hasPrevious;
    private int direction;

    BloomSkipWriter(
        Directory directory,
        IOContext context,
        String dataName,
        int bitsPerValue,
        long numValues,
        boolean escapes,
        boolean segmentFilter
    ) {
        this.directory = directory;
        this.context = context;
        this.dataName = dataName;
        this.numValues = numValues;
        this.bitsPerValue = bitsPerValue;
        this.escapes = escapes;
        // Every value goes to the filter as it arrives, so the slots bound its size and none is kept; an unknown count has no bound.
        this.segment = segmentFilter && escapes == false && numValues > 0
            ? new MembershipFilterBuilder(
                MembershipFilterBuilder.filterBytes(numValues, Math.max(8, bitsPerValue / 2), BloomSkip.SEGMENT_MAX_BYTES),
                numValues
            )
            : null;
        this.intervals = segment == null ? null : new IntervalSkipWriter();
    }

    @Override
    public void add(long address, int doc, int chunk, BytesRef value, boolean repeat) throws IOException {
        if (address != nextAddress) {
            throw new IllegalStateException("slot [" + address + "] arrived when [" + nextAddress + "] was expected");
        }
        if (chunk < ownerChunk) {
            throw new IllegalStateException("slot [" + address + "] is owned by the chunk [" + chunk + "] after [" + ownerChunk + "]");
        }
        nextAddress++;
        if (chunk != ownerChunk) {
            startEntry(address, doc);
            ownerChunk = chunk;
        }
        if (repeat == false) {
            if (value == null) {
                // A null is no term, and a column holding one is not in order.
                unorder();
                return;
            }
            lastHash = Hash64.ofBytes(value);
            lastAdded = false;
            if (intervals != null) {
                intervals.setLast(value);
            }
            if (ordered && escapes == false) {
                trackOrder(value);
            }
        }
        // A repeat that opens an entry still has to be in it, as the value before it was added to the entry before.
        if (lastAdded == false) {
            addHash(lastHash);
            if (segment != null) {
                segment.add(lastHash);
                intervals.addLast();
            }
            lastAdded = true;
        }
    }

    @Override
    public void addRepeat(long address, int doc, int chunk) throws IOException {
        add(address, doc, chunk, null, true);
    }

    @Override
    public boolean ascending() {
        return escapes == false && ordered && direction >= 0;
    }

    @Override
    public StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex) throws IOException {
        if (numValues != PlainSkipKind.UNKNOWN_VALUES && nextAddress != numValues) {
            throw new IllegalStateException("took [" + nextAddress + "] slots for [" + numValues + "] expected");
        }
        try {
            // The region of a plain column is of no use to a column of one chunk, or one that its bounds serve better.
            if (started == 0 || (escapes == false && (started < 2 || ascending()))) {
                return null;
            }
            flush();
            flushGroup();
            if (intervals != null) {
                final long total = filtersLength + groupsLength + segment.filterBytes();
                StringColumnMetadata.Plain.Skipper skipper = intervals.finishIfWorthwhile(total, skipIndex);
                if (skipper != null) {
                    return skipper;
                }
                if (lightOutput != null) {
                    final long alongside = (long) (written + 1) * Long.BYTES + lightLength;
                    skipper = intervals.finishIfWorthwhileWithFilters(total, alongside, skipIndex, this::appendLightFilters);
                    if (skipper != null) {
                        return skipper;
                    }
                }
            }
            final IndexOutput groupsStaged = groupsOutput;
            groupsOutput = null;
            IOUtils.close(groupsStaged);
            final IndexOutput directoryStaged = directoryOutput;
            final IndexOutput filtersStaged = filtersOutput;
            directoryOutput = null;
            filtersOutput = null;
            IOUtils.close(directoryStaged, filtersStaged);
            final long offset = skipIndex.getFilePointer();
            append(directoryName, skipIndex);
            append(filtersName, skipIndex);
            long groupBytes = 0;
            // A column of one group has nothing to skip that its segment filter does not.
            if (segment != null && written > BloomSkip.GROUP_SIZE) {
                // The offset of each group, and one more for the end, then the filters.
                groupOffsets[groupCount] = groupsLength;
                for (int i = 0; i <= groupCount; i++) {
                    skipIndex.writeLong(groupOffsets[i]);
                }
                append(groupsName, skipIndex);
                groupBytes = (long) (groupCount + 1) * Long.BYTES + groupsLength;
            }
            if (segment != null) {
                final int segmentBytes = segment.filterBytes();
                segment.writeTo(skipIndex);
                skipIndex.writeInt(groupBytes == 0 ? 0 : BloomSkip.GROUP_SIZE);
                skipIndex.writeLong(groupBytes);
                skipIndex.writeInt(segmentBytes);
                final long payload = filtersLength + groupBytes + segmentBytes + BloomSkip.SEGMENT_TRAILER_BYTES;
                return new StringColumnMetadata.Plain.Skipper(BloomSkip.SEGMENT_ID, offset, written, payload);
            }
            return new StringColumnMetadata.Plain.Skipper(escapes ? BloomSkip.ESCAPES_ID : BloomSkip.ID, offset, written, filtersLength);
        } finally {
            close();
        }
    }

    @Override
    public void close() throws IOException {
        final IndexOutput directoryStaged = directoryOutput;
        final IndexOutput filtersStaged = filtersOutput;
        directoryOutput = null;
        filtersOutput = null;
        final IndexOutput groupsStaged = groupsOutput;
        groupsOutput = null;
        final IndexOutput lightStaged = lightOutput;
        lightOutput = null;
        try {
            IOUtils.close(directoryStaged, filtersStaged, groupsStaged, lightStaged);
        } finally {
            if (lightName != null) {
                IOUtils.deleteFilesIgnoringExceptions(directory, lightName);
                lightName = null;
            }
            if (groupsName != null) {
                IOUtils.deleteFilesIgnoringExceptions(directory, groupsName);
                groupsName = null;
            }
            // Both names outlive the outputs, so a failed copy still removes both files.
            if (directoryName != null) {
                IOUtils.deleteFilesIgnoringExceptions(directory, directoryName);
            }
            if (filtersName != null) {
                IOUtils.deleteFilesIgnoringExceptions(directory, filtersName);
            }
            directoryName = null;
            filtersName = null;
        }
    }

    /** Appends the offsets and the small filters of the entries, and returns the bytes they take. */
    private long appendLightFilters(IndexOutput skipIndex) throws IOException {
        final IndexOutput staged = lightOutput;
        lightOutput = null;
        IOUtils.close(staged);
        lightOffsets = Arrays.copyOf(lightOffsets, written + 1);
        lightOffsets[written] = lightLength;
        for (int i = 0; i <= written; i++) {
            skipIndex.writeLong(lightOffsets[i]);
        }
        append(lightName, skipIndex);
        lightName = null;
        return (long) (written + 1) * Long.BYTES + lightLength;
    }

    private void append(String staged, IndexOutput skipIndex) throws IOException {
        try (IndexInput in = directory.openInput(staged, IOContext.READONCE)) {
            skipIndex.copyBytes(in, in.length());
        } finally {
            IOUtils.deleteFilesIgnoringExceptions(directory, staged);
        }
    }

    private void trackOrder(BytesRef value) throws IOException {
        if (hasPrevious) {
            final int comparison = value.compareTo(previous.get());
            if (comparison != 0) {
                final int step = comparison > 0 ? 1 : -1;
                if (direction == 0) {
                    direction = step;
                } else if (direction != step) {
                    unorder();
                    return;
                }
            }
        }
        previous.copyBytes(value);
        hasPrevious = true;
    }

    private void unorder() {
        ordered = false;
    }

    private void startEntry(long slot, int doc) throws IOException {
        if (started > 0) {
            flush();
        }
        started++;
        pendingSlot = slot;
        pendingDoc = doc;
        hashCount = 0;
        lastAdded = false;
    }

    private void addHash(long hash) {
        if (hashCount == hashes.length) {
            hashes = Arrays.copyOf(hashes, hashCount * 2);
        }
        hashes[hashCount++] = hash;
    }

    /** Writes the filter of the entries since the last group, which hold the hashes of all their distinct values. */
    private void flushGroup() throws IOException {
        if (groupEntries == 0) {
            return;
        }
        if (groupsOutput == null) {
            groupsOutput = directory.createTempOutput(dataName, "columnar-plain-membership-groups", context);
            groupsName = groupsOutput.getName();
        }
        final int bytes = MembershipFilterBuilder.filterBytes(groupHashCount, BloomSkip.GROUP_BITS);
        final MembershipFilterBuilder filter = new MembershipFilterBuilder(bytes, groupHashCount);
        for (int i = 0; i < groupHashCount; i++) {
            filter.add(groupHashes[i]);
        }
        filter.writeTo(groupsOutput);
        if (groupCount + 2 > groupOffsets.length) {
            groupOffsets = Arrays.copyOf(groupOffsets, groupOffsets.length * 2);
        }
        groupOffsets[groupCount++] = groupsLength;
        groupsLength += bytes;
        groupHashCount = 0;
        groupEntries = 0;
    }

    /** Writes the small filter of the entry that ends, which goes with its intervals where they alone rule out too little. */
    private void writeLightFilter(int distinct) throws IOException {
        if (lightOutput == null) {
            lightOutput = directory.createTempOutput(dataName, "columnar-plain-membership-light", context);
            lightName = lightOutput.getName();
        }
        final int bytes = MembershipFilterBuilder.filterBytes(distinct, IntervalSkip.LIGHT_BITS);
        final MembershipFilterBuilder filter = new MembershipFilterBuilder(bytes, distinct);
        for (int i = 0; i < distinct; i++) {
            filter.add(hashes[i]);
        }
        if (written == lightOffsets.length) {
            lightOffsets = Arrays.copyOf(lightOffsets, written * 2);
        }
        lightOffsets[written] = lightLength;
        filter.writeTo(lightOutput);
        lightLength += bytes;
    }

    /**
     * Writes the entry that ends, with a filter for its distinct values. The filter size is known only now, so the directory
     * cannot go first in the skip index without staging both.
     */
    private void flush() throws IOException {
        if (directoryOutput == null) {
            directoryOutput = directory.createTempOutput(dataName, "columnar-plain-membership-directory", context);
            directoryName = directoryOutput.getName();
            filtersOutput = directory.createTempOutput(dataName, "columnar-plain-membership-filters", context);
            filtersName = filtersOutput.getName();
        }
        Arrays.sort(hashes, 0, hashCount);
        int distinct = 0;
        for (int i = 0; i < hashCount; i++) {
            if (i == 0 || hashes[i] != hashes[i - 1]) {
                hashes[distinct++] = hashes[i];
            }
        }
        final int filterBytes = MembershipFilterBuilder.filterBytes(distinct, bitsPerValue);
        final MembershipFilterBuilder filter = new MembershipFilterBuilder(filterBytes, distinct);
        for (int i = 0; i < distinct; i++) {
            filter.add(hashes[i]);
        }
        if (segment != null) {
            if (groupHashCount + distinct > groupHashes.length) {
                groupHashes = Arrays.copyOf(groupHashes, Math.max(groupHashes.length * 2, groupHashCount + distinct));
            }
            System.arraycopy(hashes, 0, groupHashes, groupHashCount, distinct);
            groupHashCount += distinct;
            if (++groupEntries == BloomSkip.GROUP_SIZE) {
                flushGroup();
            }
        }
        if (intervals != null) {
            if (intervals.active()) {
                writeLightFilter(distinct);
            }
            intervals.endEntry(pendingSlot, pendingDoc, filtersLength);
        }
        directoryOutput.writeLong(pendingSlot);
        directoryOutput.writeInt(pendingDoc);
        directoryOutput.writeLong(filtersLength);
        filter.writeTo(filtersOutput);
        filtersLength += filterBytes;
        written++;
    }
}
