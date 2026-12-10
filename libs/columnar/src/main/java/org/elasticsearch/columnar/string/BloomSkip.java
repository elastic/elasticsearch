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

import java.io.IOException;

/**
 * A region of Bloom filters, one per entry, and an entry is the slots that start in one compressed chunk. A query for a
 * term skips an entry whose filter says that the term is not there, so it does not decompress the chunk.
 *
 * <p>The region is a header holding the bytes of a filter, then the entries, each of the same size: the first slot, the
 * first document, and the filter. The entries stream into the skip index as the column is written, so only one is held.
 * The values are in no order, so the entries say nothing about a range or a prefix. A column whose values ascend takes
 * no region, so its entries wait in a temporary file until the first value out of order, which a column that is not
 * sorted meets at once.
 */
final class BloomSkip implements PlainSkipKind {

    static final byte ID = 2;

    /** Reads any region; it has no output, so it cannot write. */
    static final BloomSkip INSTANCE = new BloomSkip(null, 0, 0);

    static final int HEADER_BYTES = Integer.BYTES;

    /** The first slot, then the first document, before the filter. */
    static final int ENTRY_HEADER_BYTES = Long.BYTES + Integer.BYTES;

    static final int DOC_FIELD = Long.BYTES;

    private final IndexOutput skipIndex;
    private final int filterBytes;
    private final long entryCapacity;

    private BloomSkip(IndexOutput skipIndex, int filterBytes, long entryCapacity) {
        this.skipIndex = skipIndex;
        this.filterBytes = filterBytes;
        this.entryCapacity = entryCapacity;
    }

    /**
     * The kind that writes into {@code skipIndex} filters of {@code filterBytes} bytes, each for {@code entryCapacity}
     * values; an entry that takes more is written as a filter that answers "maybe" to everything.
     */
    static BloomSkip forWriting(IndexOutput skipIndex, int filterBytes, long entryCapacity) {
        return new BloomSkip(skipIndex, filterBytes, entryCapacity);
    }

    static long entryBytes(int filterBytes) {
        return ENTRY_HEADER_BYTES + (long) filterBytes;
    }

    @Override
    public byte id() {
        return ID;
    }

    @Override
    public Writer newWriter(Directory directory, IOContext context, String dataName, long numValues) {
        if (skipIndex == null) {
            throw new IllegalStateException("a kind made for reading has no output to write to");
        }
        return new BloomSkipWriter(directory, context, dataName, skipIndex, filterBytes, entryCapacity, numValues);
    }

    @Override
    public Reader newReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        return new BloomSkipReader(skipper, numValues, skipIndex);
    }
}
