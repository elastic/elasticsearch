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

import java.io.IOException;

/**
 * The reader of a skip region that is a directory of fixed size entries followed by a payload. Each entry starts with the
 * first slot it covers and the document that holds that slot, so the readers of every kind find entries the same way and
 * check the directory the same way. A subclass adds what it takes to rule an entry out and where its own fields lie in the
 * entry and in the payload.
 *
 * <p>The directory is not trusted. A slot outside the column, a first entry that does not start at slot zero, an entry
 * that ends before it starts and a slot that no entry covers are all reported as corrupt.
 */
abstract class SlotDirectoryReader implements PlainSkipKind.Reader {

    /** Where an entry holds its document, after its first slot. */
    static final int DOC_FIELD = Long.BYTES;

    protected final RandomAccessInput region;
    protected final long payloadStart;
    protected final long payloadLength;
    private final int entryCount;
    private final long numValues;
    private final int headerBytes;
    private final int entryBytes;

    /**
     * @param skipper     where the region starts in the skip index, and how many entries and payload bytes it has
     * @param headerBytes the bytes before the directory
     * @param entryBytes  the bytes of an entry
     * @param kind        names the kind in the message about a region that does not fit in the skip index
     */
    SlotDirectoryReader(
        StringColumnMetadata.Plain.Skipper skipper,
        long numValues,
        IndexInput skipIndex,
        int headerBytes,
        int entryBytes,
        String kind
    ) throws IOException {
        this.entryCount = skipper.entryCount();
        this.numValues = numValues;
        this.headerBytes = headerBytes;
        this.entryBytes = entryBytes;
        this.payloadLength = skipper.payloadLength();
        this.payloadStart = headerBytes + (long) entryCount * entryBytes;
        final long room = skipIndex.length() - payloadStart;
        if (skipper.dataOffset() < 0 || payloadLength < 0 || payloadLength > room || skipper.dataOffset() > room - payloadLength) {
            throw new CorruptIndexException(
                "plain skip "
                    + kind
                    + " at ["
                    + skipper.dataOffset()
                    + "] with ["
                    + entryCount
                    + "] entries and ["
                    + payloadLength
                    + "] payload bytes are outside the skip index of ["
                    + skipIndex.length()
                    + "] bytes",
                skipIndex
            );
        }
        this.region = skipIndex.randomAccessSlice(skipper.dataOffset(), payloadStart + payloadLength);
    }

    @Override
    public final int entryCount() {
        return entryCount;
    }

    @Override
    public final int firstDoc(int entry) throws IOException {
        checkEntry(entry);
        final int doc = region.readInt(entryPosition(entry) + DOC_FIELD);
        if (doc < 0) {
            throw corrupt(entry, "the entry starts at the document [" + doc + "]");
        }
        return doc;
    }

    @Override
    public final long firstSlot(int entry) throws IOException {
        checkEntry(entry);
        final long slot = region.readLong(entryPosition(entry));
        if (slot < 0 || slot >= numValues || (entry == 0 && slot != 0)) {
            throw corrupt(entry, "the first slot is [" + slot + "] of [" + numValues + "]");
        }
        return slot;
    }

    @Override
    public final long endSlot(int entry) throws IOException {
        final long first = firstSlot(entry);
        final long end = entry + 1 < entryCount ? firstSlot(entry + 1) : numValues;
        if (end <= first) {
            throw corrupt(entry, "the entry ends at the slot [" + end + "] after starting at [" + first + "]");
        }
        return end;
    }

    @Override
    public final int entryOf(long slot) throws IOException {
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

    protected final void checkEntry(int entry) throws CorruptIndexException {
        if (entry < 0 || entry >= entryCount) {
            throw new CorruptIndexException("plain skip entry [" + entry + "] is outside [0, " + entryCount + ")", region.toString());
        }
    }

    /** Where {@code entry} starts in the region. It does not check the entry. */
    protected final long entryPosition(int entry) {
        return headerBytes + (long) entry * entryBytes;
    }

    protected final CorruptIndexException corrupt(int entry, String reason) {
        return new CorruptIndexException("invalid plain skip entry [" + entry + "]: " + reason, region.toString());
    }
}
