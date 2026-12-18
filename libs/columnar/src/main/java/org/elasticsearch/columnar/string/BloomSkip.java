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
 *
 * <p>A region of {@link #SEGMENT_ID} has two more levels after the filters of the chunks, so a term that is not in a large
 * column is ruled out without a probe of each chunk. First the groups: the offsets of the filters of {@link #GROUP_SIZE}
 * consecutive entries, then those filters, each of the union of its entries. Then one filter of all the values. A trailer
 * ends the region with the group size, the bytes of the groups, and the bytes of the filter of all values. A column of
 * fewer entries than a group has no groups, and a group size of 0 says so.
 *
 * <p>The group offsets are longs, as the groups of a large column may total more than an int holds.
 *
 * <p>The escaped values of a dictionary column take the same region as {@link #ESCAPES_ID}: an entry is
 * the escapes of a chunk, and the slots are the escapes. Such a region is always wanted, even of one entry,
 * and the column's documents say which entries an interval of them reaches.
 */
final class BloomSkip implements PlainSkipKind {

    static final byte ID = 2;

    /** The id of the region of the escaped values of a dictionary column. */
    static final byte ESCAPES_ID = 3;

    /** The id of the region of a plain column that ends with a filter of all its values, after those of its chunks. */
    static final byte SEGMENT_ID = 4;

    /** The most bytes of the filter of all the values of a column. */
    static final int SEGMENT_MAX_BYTES = 1 << 26;

    /** The bytes that end such a region: the group size, the bytes of the group filters and the bytes of the filter of all values. */
    static final int SEGMENT_TRAILER_BYTES = 2 * Integer.BYTES + Long.BYTES;

    /** The chunks that share a group filter, which a query tests before the filters of its chunks. */
    static final int GROUP_SIZE = 32;

    /** The bits for each distinct value of a group filter. */
    static final int GROUP_BITS = 16;

    /** The most terms of a set query that are put to the filters of the chunks, whatever the column holds. */
    static final int ANY_OF_MAX_TERMS = 256;

    /** Reads any region of a plain column; it has no bits per value, so it cannot write. */
    static final BloomSkip INSTANCE = new BloomSkip(ID, 0);

    /** Reads a region that ends with a filter of all values; it has no bits per value, so it cannot write. */
    static final BloomSkip SEGMENT = new BloomSkip(SEGMENT_ID, 0);

    /** Reads any region of escapes; it has no bits per value, so it cannot write. */
    static final BloomSkip ESCAPES = new BloomSkip(ESCAPES_ID, 0);

    /** The first slot, the first document and the offset of the filter. */
    static final int ENTRY_BYTES = Long.BYTES + Integer.BYTES + Long.BYTES;

    static final int DOC_FIELD = Long.BYTES;

    static final int OFFSET_FIELD = Long.BYTES + Integer.BYTES;

    private final byte id;
    private final int bitsPerValue;

    private BloomSkip(byte id, int bitsPerValue) {
        this.id = id;
        this.bitsPerValue = bitsPerValue;
    }

    /** Whether {@code kind} is one of the regions of filters. */
    static boolean isBloom(byte kind) {
        return kind == ID || kind == ESCAPES_ID || kind == SEGMENT_ID;
    }

    /** The kind that writes each filter with {@code bitsPerValue} bits for each distinct value of its entry. */
    static BloomSkip forWriting(int bitsPerValue) {
        return new BloomSkip(ID, bitsPerValue);
    }

    /** The kind that writes each filter with {@code bitsPerValue} bits, then one more of all the values of the column. */
    static BloomSkip forWritingWithSegmentFilter(int bitsPerValue) {
        return new BloomSkip(SEGMENT_ID, bitsPerValue);
    }

    /** The kind that writes the filters of the escaped values of a dictionary column. */
    static BloomSkip forWritingEscapes(int bitsPerValue) {
        return new BloomSkip(ESCAPES_ID, bitsPerValue);
    }

    @Override
    public byte id() {
        return id;
    }

    @Override
    public Writer newWriter(Directory directory, IOContext context, String dataName, long numValues) {
        if (bitsPerValue == 0) {
            throw new IllegalStateException("a kind made for reading has no bits per value to write with");
        }
        return new BloomSkipWriter(directory, context, dataName, bitsPerValue, numValues, id == ESCAPES_ID, id == SEGMENT_ID);
    }

    @Override
    public Reader newReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        return new BloomSkipReader(skipper, numValues, skipIndex);
    }
}
