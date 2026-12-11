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

import java.io.Closeable;
import java.io.IOException;

/**
 * A way of writing and reading the skip region of a plain column. The column's metadata records the {@link #id()} of
 * the kind that wrote the region, and a reader finds the kind from it, so a region is always read by the kind that wrote
 * it and a new kind never changes how an existing one is read. An id is never reused once shipped.
 *
 * <p>A region is a list of entries. Each entry owns a contiguous range of the column's slots, and the entries together
 * cover all of them. A reader answers which entries a query rules out; the caller still compares the values of the
 * slots in the entries that are kept.
 */
interface PlainSkipKind {

    /**
     * The id recorded in column metadata. Zero is reserved for a column that records nothing, and
     * {@link StringColumnMetadata.Plain.Skipper#REJECTED} for one that records that no region is worth having.
     */
    byte id();

    Writer newWriter(Directory directory, IOContext context, String dataName, long numValues, StringColumnOptions options)
        throws IOException;

    Reader newReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException;

    /**
     * The bytes a region of {@code entryCount} entries and {@code payloadLength} payload bytes takes in the skip-index
     * file. Column metadata records only those two, so each kind accounts for its own header and directory.
     */
    long regionLength(int entryCount, long payloadLength);

    /** The kind that wrote a region with this id. */
    static PlainSkipKind forId(byte id) {
        return switch (id) {
            case SortedSeparatorsSkip.ID -> SortedSeparatorsSkip.INSTANCE;
            case ChunkRangeSkip.ID -> ChunkRangeSkip.INSTANCE;
            default -> throw new IllegalArgumentException("unknown plain skip kind [" + id + "]");
        };
    }

    /** Takes the slots of a column in order, then appends the region they describe to the skip-index file. */
    interface Writer extends Closeable {

        /**
         * Takes the slot at {@code address}, held by {@code doc} and owned by {@code chunk}; a null {@code value} is a
         * null slot. {@code repeat} says that the value equals the one before it.
         */
        void add(long address, int doc, int chunk, BytesRef value, boolean repeat) throws IOException;

        /**
         * Takes a slot whose value equals the one before it. It is {@link #add} with {@code previous}, that value as the
         * caller already holds it, and {@code repeat} true. The slot before it must hold a value, not a null.
         */
        void addRepeat(long address, int doc, int chunk, BytesRef previous) throws IOException;

        /** Whether the values taken so far are in ascending order. */
        boolean ascending();

        /**
         * Appends the region to {@code skipIndex} and returns where it went. Returns null if the column records
         * nothing, or {@link StringColumnMetadata.Plain.Skipper#REJECTION} if it records that no region is worth having.
         */
        StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex) throws IOException;
    }

    /** Reads a region. An instance follows one query and is not shared. */
    interface Reader {

        int entryCount();

        int firstDoc(int entry) throws IOException;

        long firstSlot(int entry) throws IOException;

        /** The slot after the last one {@code entry} owns. */
        long endSlot(int entry) throws IOException;

        /** The entry that owns {@code slot}. */
        int entryOf(long slot) throws IOException;

        /** Whether the region proves that no slot {@code entry} owns can match {@code query}. */
        boolean excludes(int entry, PlainSkipQuery query) throws IOException;

        /** Whether the region proves that every value of every slot {@code entry} owns matches {@code query}. */
        boolean includes(int entry, PlainSkipQuery query) throws IOException;

        /** The first entry at or after {@code fromEntry} that {@code query} does not rule out, or {@link #entryCount()}. */
        int nextCandidate(int fromEntry, PlainSkipQuery query) throws IOException;

        /**
         * The first entry at or after {@code fromEntry}, which must be a candidate, that lies after every entry
         * {@code query} can touch, or {@link #entryCount()}.
         */
        int candidatesEnd(int fromEntry, PlainSkipQuery query) throws IOException;
    }
}
