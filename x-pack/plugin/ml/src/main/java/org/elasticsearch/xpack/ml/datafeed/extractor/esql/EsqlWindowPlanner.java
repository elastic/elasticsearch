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
 * window from the rows the previous one returned. A multi-bucket window that reaches the row limit is read again with half its
 * buckets. A window of one bucket or less is halved at a multiple of the minimum window length. A maximum span below the bucket span
 * cuts each bucket into windows of that span. After a window of one bucket or less is halved, later windows keep the halved length,
 * also in the next bucket, so a dense stream does not hit the row limit again on every bucket. A short window that holds at least
 * half the row limit also caps the length of later windows. A window under half the row limit doubles the length again, up to the
 * maximum span or the bucket span, so sparse data after a dense spike does not stay in short windows. A memory breaker trip reads
 * the window again with half its length and caps later windows at that length, so sparse data after the trip does not grow the
 * windows back to the length that tripped. Windows that wait to be read are cut at the cap too. The cap doubles after a number of
 * successful reads, and each trip doubles that number, so a trip caused by short node memory pressure does not limit the rest of
 * a long lookback, and a trip that always repeats comes back less and less often.
 */
final class EsqlWindowPlanner {

    private static final long MAX_READS_BEFORE_REGROW = 1024;

    private final long end;
    private final long bucketSpanMs;
    private final boolean multiBucket;
    private final long maxSpanMs;
    private final long minWindowMs;
    private final long maxBucketCeiling;
    private final long maxSubBucketCapMs;
    private final Deque<SearchInterval> requeued = new ArrayDeque<>();

    private long cursor;
    private long bucketsPerWindow = 1;
    private long bucketCeiling;
    private long subBucketCapMs;
    private long subBucketWindowMs;
    private long readsBeforeRegrow = 1;
    private long readsSinceTrip;
    private SearchInterval current;

    EsqlWindowPlanner(long start, long end, long bucketSpanMs, boolean multiBucket, long maxSpanMs, long minWindowMs) {
        this.cursor = start;
        this.end = end;
        this.bucketSpanMs = bucketSpanMs;
        this.multiBucket = multiBucket;
        this.maxSpanMs = maxSpanMs;
        this.maxBucketCeiling = Math.max(1, maxSpanMs / bucketSpanMs);
        this.bucketCeiling = maxBucketCeiling;
        this.minWindowMs = minWindowMs;
        this.maxSubBucketCapMs = maxSpanMs < bucketSpanMs
            ? Math.max(minWindowMs, Math.floorDiv(maxSpanMs, minWindowMs) * minWindowMs)
            : Long.MAX_VALUE;
        this.subBucketCapMs = maxSubBucketCapMs;
        this.subBucketWindowMs = subBucketCapMs;
    }

    /** Moves the start of the remaining windows forward to {@code startMs}; an earlier time has no effect. Returns whether it moved. */
    boolean skipTo(long startMs) {
        long moved = Math.min(end, Math.max(cursor, startMs));
        boolean advanced = moved > cursor;
        cursor = moved;
        return advanced;
    }

    /** Whether halves of a split window wait to be read. A skip must not jump over them. */
    boolean hasRequeued() {
        return requeued.isEmpty() == false;
    }

    boolean hasNext() {
        return requeued.isEmpty() == false || cursor < end;
    }

    SearchInterval next() {
        if (requeued.isEmpty() == false) {
            current = requeued.poll();
            if (current.endMs() - current.startMs() > subBucketCapMs) {
                // A breaker trip lowered the cap after this window was queued, so reading it whole would trip again.
                long cut = current.startMs() + subBucketCapMs;
                requeued.addFirst(new SearchInterval(cut, current.endMs()));
                current = new SearchInterval(current.startMs(), cut);
            }
            return current;
        }
        if (current == null && multiBucket == false && end - cursor <= maxSpanMs) {
            // A real-time cycle is not cut at job bucket boundaries: the first attempt is one query. Only a capped read splits it.
            current = new SearchInterval(cursor, end);
            cursor = end;
            return current;
        }
        long windowEnd = Math.min(end, (Math.floorDiv(cursor, bucketSpanMs) + bucketsPerWindow) * bucketSpanMs);
        if (windowEnd - cursor > subBucketWindowMs) {
            windowEnd = cursor + subBucketWindowMs;
        }
        current = new SearchInterval(cursor, windowEnd);
        cursor = windowEnd;
        return current;
    }

    /** Records that {@code window} holds {@code rows} rows and sizes the next window from it. */
    void onWindowRead(SearchInterval window, long rows, long rowLimit) {
        if (window == current) {
            regrowCapsAfterReads();
        }
        long length = window.endMs() - window.startMs();
        if (subBucketWindowMs < subBucketCapMs && rows < rowLimit / 2) {
            // Doubling keeps the length a multiple of the minimum window length. At the bucket span the length no longer limits
            // windows, so it goes back to the cap, which also lets multi-bucket windows grow again.
            long doubled = 2 * subBucketWindowMs;
            subBucketWindowMs = doubled >= Math.min(subBucketCapMs, bucketSpanMs) ? subBucketCapMs : doubled;
        } else if (window == current && rows >= rowLimit / 2 && length < Math.min(subBucketWindowMs, bucketSpanMs)) {
            // A planned window holds half the row limit, so twice its length would reach the limit. The summary and gap probe pass
            // other intervals, whose length is not a multiple of the minimum window length, so they never cap.
            subBucketWindowMs = length;
        }
        if (multiBucket == false) {
            return;
        }
        // Scale by length, not by buckets covered, so a window shorter than a bucket does not underestimate the rows per bucket.
        long rowsPerBucket = rows * bucketSpanMs / length;
        bucketsPerWindow = rowsPerBucket == 0 ? bucketCeiling : Math.max(1, Math.min(bucketCeiling, rowLimit / 2 / rowsPerBucket));
    }

    /** Whether the last window covers more than one bucket. */
    boolean isCurrentMultiBucket() {
        return current != null && bucketsCovered(current) > 1;
    }

    /** Whether the last window reached the row limit and can still be split. */
    boolean isOverWindowLimit(long rows, long rowLimit) {
        return rows >= rowLimit && canSplitCurrent();
    }

    /** Whether the last window covers more than one bucket or is longer than the minimum window length. */
    boolean canSplitCurrent() {
        return current != null && (isCurrentMultiBucket() || halfOf(current) > current.startMs());
    }

    /** Plans the last window again as smaller windows: half its buckets for a multi-bucket window, two halves otherwise. */
    void splitCurrent() {
        if (isCurrentMultiBucket()) {
            readCurrentAgain(bucketsCovered(current) / 2);
            return;
        }
        long middle = halfOf(current);
        assert middle > current.startMs() : "the window is at its minimum length";
        // The full length reached the row limit, so the windows after this one start from the halved length.
        subBucketWindowMs = Math.min(subBucketWindowMs, middle - current.startMs());
        // The halves go before the other re-queued windows, so windows stay in time order.
        requeued.addFirst(new SearchInterval(middle, current.endMs()));
        requeued.addFirst(new SearchInterval(current.startMs(), middle));
    }

    /** The middle of {@code window}, rounded down to a multiple of the minimum window length. */
    private long halfOf(SearchInterval window) {
        long middle = window.startMs() + (window.endMs() - window.startMs()) / 2;
        return Math.floorDiv(middle, minWindowMs) * minWindowMs;
    }

    /**
     * Plans the last window again with half its length after a memory breaker trip, and caps later windows at that length. Without
     * the cap, sparse data after the trip would grow the windows back and trip the breaker again.
     */
    void splitCurrentAfterBreaker() {
        readsBeforeRegrow = Math.min(2 * readsBeforeRegrow, MAX_READS_BEFORE_REGROW);
        readsSinceTrip = 0;
        if (isCurrentMultiBucket()) {
            bucketCeiling = Math.max(1, Math.min(bucketCeiling, bucketsCovered(current) / 2));
            readCurrentAgain(bucketCeiling);
            return;
        }
        splitCurrent();
        subBucketCapMs = Math.min(subBucketCapMs, subBucketWindowMs);
    }

    /** Doubles the caps from a breaker trip after enough successful reads. A cap at its maximum has nothing to regrow. */
    private void regrowCapsAfterReads() {
        if ((bucketCeiling < maxBucketCeiling || subBucketCapMs < maxSubBucketCapMs) && ++readsSinceTrip >= readsBeforeRegrow) {
            bucketCeiling = Math.min(maxBucketCeiling, 2 * bucketCeiling);
            subBucketCapMs = subBucketCapMs > maxSubBucketCapMs / 2 ? maxSubBucketCapMs : 2 * subBucketCapMs;
            readsSinceTrip = 0;
        }
    }

    private void readCurrentAgain(long buckets) {
        assert isCurrentMultiBucket() && requeued.isEmpty() : "a multi-bucket window never comes from the requeue";
        cursor = current.startMs();
        bucketsPerWindow = buckets;
    }

    private long bucketsCovered(SearchInterval window) {
        return Math.floorDiv(window.endMs() - 1, bucketSpanMs) - Math.floorDiv(window.startMs(), bucketSpanMs) + 1;
    }
}
