/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.codec.tsdb.es95.runtable;

import org.apache.lucene.store.IndexInput;

import java.io.IOException;

/**
 * Prefetches the byte ranges of one column that a batch reads, given in ascending order. Ranges that are close
 * to each other go out as one request: fetching the gap between them is cheaper than a second request.
 */
final class PrefetchRanges {

    private static final int MERGE_GAP_BYTES = 4096;

    private final IndexInput data;
    private final long columnStart;
    private long start = -1;
    private long end = -1;
    private boolean prefetched = false;

    /** @param columnStart absolute offset in {@code data} that the offsets of the ranges are relative to */
    PrefetchRanges(final IndexInput data, long columnStart) {
        this.data = data;
        this.columnStart = columnStart;
    }

    /** Adds {@code [rangeStart, rangeEnd)}, which starts at or after the start of every range added before it. */
    void add(long rangeStart, long rangeEnd) throws IOException {
        assert rangeStart >= start : "ranges must be added in ascending order";
        if (rangeEnd <= rangeStart) {
            return;
        }
        if (start == -1) {
            start = rangeStart;
            end = rangeEnd;
        } else if (rangeStart > end + MERGE_GAP_BYTES) {
            finish();
            start = rangeStart;
            end = rangeEnd;
        } else {
            end = Math.max(end, rangeEnd);
        }
    }

    /**
     * Prefetches what is still pending.
     *
     * @return whether any range was prefetched since this instance was created
     */
    boolean finish() throws IOException {
        if (start != -1) {
            data.prefetch(columnStart + start, end - start);
            prefetched = true;
            start = -1;
        }
        return prefetched;
    }
}
