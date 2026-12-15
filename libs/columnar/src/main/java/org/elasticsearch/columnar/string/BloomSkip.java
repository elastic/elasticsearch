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

import java.io.IOException;

/**
 * A region of Bloom filters, one per entry, and an entry is the slots that start in one compressed chunk. A query for a
 * term skips an entry whose filter says that the term is not there, so it does not decompress the chunk.
 *
 * <p>The region is a directory, then the filters. The directory has a fixed-size entry for each filter: the first slot,
 * the first document, and the offset of the filter among the filters. A filter takes whole buckets, sized for the
 * distinct values of its chunk, so it ends where the next one starts, and the last one at the end of the region. The
 * writer stages both in temporary files and appends the region to the skip index in {@code finish}. The values are in no
 * order, so the entries say nothing about a range or a prefix. A column whose values ascend takes no region.
 */
final class BloomSkip implements PlainSkipKind {

    static final byte ID = 2;

    /** The most terms of a set query that are put to the filters of the chunks, whatever the column holds. */
    static final int ANY_OF_MAX_TERMS = 256;

    /** Reads any region; it has no bits per value, so it cannot write. */
    static final BloomSkip INSTANCE = new BloomSkip(0);

    /** The first slot, the first document and the offset of the filter. */
    static final int ENTRY_BYTES = Long.BYTES + Integer.BYTES + Long.BYTES;

    static final int DOC_FIELD = Long.BYTES;

    static final int OFFSET_FIELD = Long.BYTES + Integer.BYTES;

    private final int bitsPerValue;

    private BloomSkip(int bitsPerValue) {
        this.bitsPerValue = bitsPerValue;
    }

    /** The kind that writes each filter with {@code bitsPerValue} bits for each distinct value of its entry. */
    static BloomSkip forWriting(int bitsPerValue) {
        return new BloomSkip(bitsPerValue);
    }

    @Override
    public byte id() {
        return ID;
    }

    @Override
    public Writer newWriter(Directory directory, IOContext context, String dataName, long numValues) {
        if (bitsPerValue == 0) {
            throw new IllegalStateException("a kind made for reading has no bits per value to write with");
        }
        return new BloomSkipWriter(directory, context, dataName, bitsPerValue, numValues);
    }

    @Override
    public Reader newReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        return new BloomSkipReader(skipper, numValues, skipIndex);
    }
}
