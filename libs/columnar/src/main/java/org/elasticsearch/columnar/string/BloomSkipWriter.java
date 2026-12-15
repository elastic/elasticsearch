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

/**
 * Writes the region of {@link BloomSkip}. An entry is written when the next one starts, so a column of one entry writes
 * nothing. A column whose values ascend writes nothing either, since {@link SortedSeparatorsSkip} serves it better, but
 * that is known only at the end: until a value arrives out of order the entries wait in a temporary file, which is
 * copied into the skip index then or dropped at the end. Created on the first entry that completes, a column that is
 * not sorted creates none.
 */
final class BloomSkipWriter implements PlainSkipKind.Writer {

    private final Directory directory;
    private final IOContext context;
    private final String dataName;
    private final long numValues;
    private final MembershipFilterBuilder filter;
    private final BytesRefBuilder previous = new BytesRefBuilder();
    private IndexOutput staged;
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

    BloomSkipWriter(Directory directory, IOContext context, String dataName, int filterBytes, long entryCapacity, long numValues) {
        this.directory = directory;
        this.context = context;
        this.dataName = dataName;
        this.numValues = numValues;
        this.filter = new MembershipFilterBuilder(filterBytes, entryCapacity);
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
        if (value == null) {
            // A null is no term, and a column holding one is not in order.
            unorder();
            return;
        }
        if (repeat == false) {
            lastHash = Hash64.ofBytes(value);
            lastAdded = false;
            if (ordered) {
                trackOrder(value);
            }
        }
        // A repeat that opens an entry still has to be in it, as the value before it was added to the entry before.
        if (lastAdded == false) {
            filter.add(lastHash);
            lastAdded = true;
        }
    }

    @Override
    public void addRepeat(long address, int doc, int chunk) throws IOException {
        add(address, doc, chunk, null, true);
    }

    @Override
    public boolean ascending() {
        return ordered && direction >= 0;
    }

    @Override
    public StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex) throws IOException {
        if (nextAddress != numValues) {
            throw new IllegalStateException("took [" + nextAddress + "] slots for [" + numValues + "] expected");
        }
        try {
            if (started < 2 || ascending()) {
                return null;
            }
            flush();
            final String name = staged.getName();
            IOUtils.close(staged);
            staged = null;
            final long offset = skipIndex.getFilePointer();
            skipIndex.writeInt(filter.filterBytes());
            try (IndexInput in = directory.openInput(name, IOContext.READONCE)) {
                skipIndex.copyBytes(in, in.length());
            } finally {
                IOUtils.deleteFilesIgnoringExceptions(directory, name);
            }
            return new StringColumnMetadata.Plain.Skipper(BloomSkip.ID, offset, written, (long) written * filter.filterBytes());
        } finally {
            close();
        }
    }

    @Override
    public void close() throws IOException {
        if (staged != null) {
            final String name = staged.getName();
            try {
                IOUtils.close(staged);
            } finally {
                staged = null;
                IOUtils.deleteFilesIgnoringExceptions(directory, name);
            }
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
        filter.reset();
        lastAdded = false;
    }

    private void flush() throws IOException {
        if (staged == null) {
            staged = directory.createTempOutput(dataName, "columnar-plain-membership", context);
        }
        staged.writeLong(pendingSlot);
        staged.writeInt(pendingDoc);
        filter.writeTo(staged);
        written++;
    }
}
