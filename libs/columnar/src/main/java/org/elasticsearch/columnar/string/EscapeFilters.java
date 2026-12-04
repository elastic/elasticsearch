/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;

import java.io.IOException;

/**
 * Where the Bloom filters of a dictionary column's escaped values are in the skip index. An entry holds up to
 * {@link #CAPACITY} consecutive escaped values and the documents from the first to the last of them, so a document
 * outside every entry has no escape. The region is a header int with the bytes of one filter, then fixed-stride entries
 * of int first document, int last document and the filter.
 *
 * @param dataOffset  where the region starts in the skip index
 * @param entryCount  entries in the region
 * @param filterBytes bytes of one filter
 */
record EscapeFilters(long dataOffset, int entryCount, int filterBytes) {

    /** Escaped values an entry holds before the next one starts. */
    static final int CAPACITY = 2048;

    static final int HEADER_BYTES = 4;
    static final int ENTRY_HEADER_BYTES = 8;

    static long entryBytes(int filterBytes) {
        return ENTRY_HEADER_BYTES + (long) filterBytes;
    }

    long regionBytes() {
        return HEADER_BYTES + entryCount * entryBytes(filterBytes);
    }

    void writeTo(DataOutput out) throws IOException {
        out.writeVLong(dataOffset);
        out.writeVInt(entryCount);
        out.writeVInt(filterBytes);
    }

    static EscapeFilters readFrom(DataInput in) throws IOException {
        return new EscapeFilters(in.readVLong(), in.readVInt(), in.readVInt());
    }
}
