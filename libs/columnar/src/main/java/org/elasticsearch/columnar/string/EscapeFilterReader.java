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
import org.elasticsearch.columnar.membership.MembershipFilterBuilder;
import org.elasticsearch.columnar.membership.MembershipProbe;

import java.io.IOException;

/** Answers whether the escaped values of a span of documents may include a value, from the filters of {@link EscapeFilters}. */
final class EscapeFilterReader {

    /** Entries one question looks at before it answers "maybe", so that a question over a wide span stays cheap. */
    private static final int MAX_ENTRIES_PROBED = 64;

    private final RandomAccessInput region;
    private final int entryCount;
    private final int filterBytes;
    private final long entryBytes;

    EscapeFilterReader(EscapeFilters meta, IndexInput skipIndex) throws IOException {
        this.entryCount = meta.entryCount();
        this.filterBytes = meta.filterBytes();
        if (entryCount <= 0
            || filterBytes <= 0
            || filterBytes > MembershipFilterBuilder.MAX_FILTER_BYTES
            || filterBytes % MembershipFilterBuilder.BUCKET_BYTES != 0
            || meta.dataOffset() < 0
            || meta.dataOffset() + meta.regionBytes() > skipIndex.length()) {
            throw new CorruptIndexException("escape filters " + meta + " are outside the skip index", skipIndex);
        }
        this.entryBytes = EscapeFilters.entryBytes(filterBytes);
        this.region = skipIndex.randomAccessSlice(meta.dataOffset(), meta.regionBytes());
    }

    /**
     * Whether an escaped value of the documents {@code fromDoc} to {@code toDoc}, both included, may be one the probe is
     * for. A null probe is for any value, so it is whether any value escaped in them.
     */
    boolean mayContain(int fromDoc, int toDoc, MembershipProbe probe) throws IOException {
        // The first entry that ends at or after the span; entries end in document order.
        int low = 0;
        int high = entryCount;
        while (low < high) {
            final int middle = (low + high) >>> 1;
            if (lastDoc(middle) < fromDoc) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        int probed = 0;
        for (int entry = low; entry < entryCount && firstDoc(entry) <= toDoc; entry++) {
            if (probe == null || ++probed > MAX_ENTRIES_PROBED) {
                return true;
            }
            if (probe.mayContainAny(region, filterOffset(entry), filterBytes)) {
                return true;
            }
        }
        return false;
    }

    private long position(int entry) {
        return EscapeFilters.HEADER_BYTES + entry * entryBytes;
    }

    private long filterOffset(int entry) {
        return position(entry) + EscapeFilters.ENTRY_HEADER_BYTES;
    }

    private int firstDoc(int entry) throws IOException {
        return region.readInt(position(entry));
    }

    private int lastDoc(int entry) throws IOException {
        return region.readInt(position(entry) + Integer.BYTES);
    }
}
