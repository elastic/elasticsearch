/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.membership.Hash64;
import org.elasticsearch.columnar.membership.MembershipFilterBuilder;

import java.io.IOException;

/**
 * Writes the {@link EscapeFilters} of a dictionary column straight into the skip index as its escaped values arrive. Nothing
 * else writes the skip index while a dictionary column is walked, so the entries are contiguous. A column with no escape
 * writes nothing.
 */
final class EscapeFilterWriter {

    private final IndexOutput skipIndex;
    private final MembershipFilterBuilder filter;
    private long offset = -1;
    private int entries;
    private int inEntry;
    private int firstDoc;
    private int lastDoc;

    EscapeFilterWriter(IndexOutput skipIndex, int bitsPerValue) {
        this.skipIndex = skipIndex;
        final int filterBytes = MembershipFilterBuilder.filterBytes(EscapeFilters.CAPACITY, bitsPerValue);
        this.filter = new MembershipFilterBuilder(filterBytes, EscapeFilters.CAPACITY);
    }

    void add(int doc, BytesRef value) throws IOException {
        if (offset < 0) {
            offset = skipIndex.getFilePointer();
            skipIndex.writeInt(filter.filterBytes());
        }
        if (inEntry == 0) {
            firstDoc = doc;
        }
        lastDoc = doc;
        filter.add(Hash64.ofBytes(value));
        if (++inEntry == EscapeFilters.CAPACITY) {
            flush();
        }
    }

    /** The filters written, or null when no value escaped. */
    EscapeFilters finish() throws IOException {
        if (offset < 0) {
            return null;
        }
        if (inEntry > 0) {
            flush();
        }
        return new EscapeFilters(offset, entries, filter.filterBytes());
    }

    private void flush() throws IOException {
        skipIndex.writeInt(firstDoc);
        skipIndex.writeInt(lastDoc);
        filter.writeTo(skipIndex);
        filter.reset();
        inEntry = 0;
        entries++;
    }
}
