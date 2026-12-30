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
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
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
    private final BytesRefBuilder previous = new BytesRefBuilder();
    private long[] hashes = new long[256];
    private int hashCount;
    private final SlotSequence slots = new SlotSequence();
    private StagedRegionFiles staged;
    private long filtersLength;
    private int started;
    private int written;
    private long pendingSlot;
    private int pendingDoc;
    private long lastHash;
    private boolean lastAdded;
    private boolean ordered = true;
    private boolean hasPrevious;
    private int direction;

    BloomSkipWriter(Directory directory, IOContext context, String dataName, int bitsPerValue, long numValues, boolean escapes) {
        this.directory = directory;
        this.context = context;
        this.dataName = dataName;
        this.numValues = numValues;
        this.bitsPerValue = bitsPerValue;
        this.escapes = escapes;
    }

    @Override
    public void add(long address, int doc, int chunk, BytesRef value, boolean repeat) throws IOException {
        if (slots.take(address, chunk)) {
            startEntry(address, doc);
        }
        if (repeat == false) {
            if (value == null) {
                // A null is no term, and a column holding one is not in order.
                unorder();
                return;
            }
            lastHash = Hash64.ofBytes(value);
            lastAdded = false;
            if (ordered && escapes == false) {
                trackOrder(value);
            }
        }
        // A repeat that opens an entry still has to be in it, as the value before it was added to the entry before.
        if (lastAdded == false) {
            addHash(lastHash);
            lastAdded = true;
        }
    }

    @Override
    public void addRepeat(long address, int doc, int chunk, BytesRef previous) throws IOException {
        add(address, doc, chunk, null, true);
    }

    @Override
    public boolean ascending() {
        return escapes == false && ordered && direction >= 0;
    }

    @Override
    public StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex, boolean searchBisects) throws IOException {
        slots.requireAll(numValues);
        try {
            // The region of a plain column is of no use to a column of one chunk, or one that its bounds serve better.
            if (started == 0 || (escapes == false && (started < 2 || ascending()))) {
                return null;
            }
            flush();
            final long offset = skipIndex.getFilePointer();
            staged.appendTo(skipIndex);
            return new StringColumnMetadata.Plain.Skipper(escapes ? BloomSkip.ESCAPES_ID : BloomSkip.ID, offset, written, filtersLength);
        } finally {
            close();
        }
    }

    @Override
    public void close() throws IOException {
        if (staged != null) {
            final StagedRegionFiles closing = staged;
            staged = null;
            closing.close();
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

    /**
     * Writes the entry that ends, with a filter for its distinct values. The filter size is known only now, so the directory
     * cannot go first in the skip index without staging both.
     */
    private void flush() throws IOException {
        if (staged == null) {
            staged = StagedRegionFiles.create(
                directory,
                context,
                dataName,
                "columnar-plain-membership-directory",
                "columnar-plain-membership-filters"
            );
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
        staged.directory().writeLong(pendingSlot);
        staged.directory().writeInt(pendingDoc);
        staged.directory().writeLong(filtersLength);
        filter.writeTo(staged.payload());
        filtersLength += filterBytes;
        written++;
    }
}
