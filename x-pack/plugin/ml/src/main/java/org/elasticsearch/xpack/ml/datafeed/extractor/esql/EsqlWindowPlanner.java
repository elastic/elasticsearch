/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Plans consecutive, gap-free windows over [start, end) aligned to multiples of the bucket span. A multi-bucket planner sizes each
 * window from the rows the previous one returned. A window that reaches the row limit is split, down to the minimum window length.
 */
final class EsqlWindowPlanner {

    private final long end;
    private final long bucketSpanMs;
    private final boolean multiBucket;
    private final long maxBuckets;
    private final long maxRowsPerWindow;
    private final long minWindowMs;
    private final Deque<SearchInterval> requeued = new ArrayDeque<>();

    private long cursor;
    private long bucketsPerWindow = 1;
    private boolean pinnedToSingleBucket;
    private SearchInterval current;

    EsqlWindowPlanner(
        long start,
        long end,
        long bucketSpanMs,
        boolean multiBucket,
        long maxSpanMs,
        long minWindowMs,
        long maxRowsPerWindow
    ) {
        this.cursor = start;
        this.end = end;
        this.bucketSpanMs = bucketSpanMs;
        this.multiBucket = multiBucket;
        this.maxBuckets = Math.max(1, maxSpanMs / bucketSpanMs);
        this.maxRowsPerWindow = maxRowsPerWindow;
        this.minWindowMs = minWindowMs;
    }

    /** Moves the start of the remaining windows forward to {@code startMs}; an earlier time has no effect. */
    void skipTo(long startMs) {
        cursor = Math.min(end, Math.max(cursor, startMs));
    }

    boolean hasNext() {
        return requeued.isEmpty() == false || cursor < end;
    }

    SearchInterval next() {
        if (requeued.isEmpty() == false) {
            current = requeued.poll();
            return current;
        }
        long windowEnd = Math.min(end, (Math.floorDiv(cursor, bucketSpanMs) + bucketsPerWindow) * bucketSpanMs);
        current = new SearchInterval(cursor, windowEnd);
        cursor = windowEnd;
        return current;
    }

    /** Records how many rows {@code window} returned and sizes the next multi-bucket window from it. */
    void onWindowRead(SearchInterval window, long rows) {
        if (multiBucket == false || pinnedToSingleBucket) {
            return;
        }
        long rowsPerBucket = rows / bucketsCovered(window);
        bucketsPerWindow = rowsPerBucket == 0 ? maxBuckets : Math.max(1, Math.min(maxBuckets, maxRowsPerWindow / 2 / rowsPerBucket));
    }

    /** Whether the last window covers more than one bucket. */
    boolean isCurrentMultiBucket() {
        return current != null && bucketsCovered(current) > 1;
    }

    /** Whether the last window reached the row limit and can still be split. */
    boolean isOverWindowLimit(long rows) {
        return current != null && rows >= maxRowsPerWindow && (isCurrentMultiBucket() || canHalve(current));
    }

    /** Re-queues the last window as smaller windows: single buckets for a multi-bucket window, two halves otherwise. */
    void splitCurrent() {
        if (isCurrentMultiBucket()) {
            splitCurrentIntoSingleBuckets();
            return;
        }
        assert canHalve(current) : "the window is at its minimum length";
        long middle = current.startMs() + (current.endMs() - current.startMs()) / 2;
        // The halves go before the other re-queued windows, so windows stay in time order.
        requeued.addFirst(new SearchInterval(middle, current.endMs()));
        requeued.addFirst(new SearchInterval(current.startMs(), middle));
    }

    private boolean canHalve(SearchInterval window) {
        return (window.endMs() - window.startMs()) / 2 >= minWindowMs;
    }

    /** Re-queues the last window as single-bucket windows and resumes planning from one bucket per window. */
    private void splitCurrentIntoSingleBuckets() {
        assert current != null && bucketsCovered(current) > 1 : "only a multi-bucket window can be split";
        assert requeued.isEmpty() : "the last window must not come from the requeue";
        long from = current.startMs();
        while (from < current.endMs()) {
            long to = Math.min(current.endMs(), (Math.floorDiv(from, bucketSpanMs) + 1) * bucketSpanMs);
            requeued.add(new SearchInterval(from, to));
            from = to;
        }
        bucketsPerWindow = 1;
    }

    /** Keeps every later window at one bucket, because a wider window failed on memory and row counts do not predict it. */
    void pinToSingleBucket() {
        pinnedToSingleBucket = true;
    }

    private long bucketsCovered(SearchInterval window) {
        return Math.floorDiv(window.endMs() - 1, bucketSpanMs) - Math.floorDiv(window.startMs(), bucketSpanMs) + 1;
    }
}
