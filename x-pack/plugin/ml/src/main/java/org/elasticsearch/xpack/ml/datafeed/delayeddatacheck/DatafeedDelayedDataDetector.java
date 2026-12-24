/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.xpack.core.action.util.PageParams;
import org.elasticsearch.xpack.core.ml.action.GetBucketsAction;
import org.elasticsearch.xpack.core.ml.job.results.Bucket;
import org.elasticsearch.xpack.core.ml.utils.Intervals;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataDetectorFactory.BucketWithMissingData;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;

import static org.elasticsearch.xpack.core.ClientHelper.ML_ORIGIN;

/**
 * Compares the job's finalized bucket event counts over a given window with the counts that a {@link BucketEventCounter}
 * reports for the datafeed source now, to determine if any data is missing.
 * <p>
 * The detector keeps, in memory only, the highest count read for each bucket and the time of the read that last saw the count rise
 * above it. The first complete check after a start builds this history. A bucket that already misses data at that first read has
 * no rise time, because the rise could have happened at any time before. A read that is not complete does not change the history.
 * A node move or restart loses the history, so one warning can repeat.
 */
public class DatafeedDelayedDataDetector implements DelayedDataDetector {

    private final long bucketSpan;
    private final long window;
    private final String jobId;
    private final Client client;
    private final BucketEventCounter bucketEventCounter;
    private final LongSupplier currentTimeMillis;
    // Bucket start in epoch milliseconds to the read history of that bucket. Only the datafeed job thread runs the check.
    private final Map<Long, BucketReadHistory> history = new HashMap<>();
    private boolean firstCheckDone;

    /**
     * The read history of one bucket.
     * @param highestCount the highest event count of all complete reads. A lower read that recovers later is not a rise.
     * @param lastReadTimeMs the time of the last complete read
     * @param riseTimeMs the time of the read that last saw the count rise above the highest count, or {@code null} if no read saw a rise
     */
    record BucketReadHistory(long highestCount, long lastReadTimeMs, Long riseTimeMs) {}

    DatafeedDelayedDataDetector(long bucketSpan, long window, String jobId, Client client, BucketEventCounter bucketEventCounter) {
        this(bucketSpan, window, jobId, client, bucketEventCounter, System::currentTimeMillis);
    }

    DatafeedDelayedDataDetector(
        long bucketSpan,
        long window,
        String jobId,
        Client client,
        BucketEventCounter bucketEventCounter,
        LongSupplier currentTimeMillis
    ) {
        this.bucketSpan = bucketSpan;
        this.window = window;
        this.jobId = jobId;
        this.client = client;
        this.bucketEventCounter = Objects.requireNonNull(bucketEventCounter);
        this.currentTimeMillis = Objects.requireNonNull(currentTimeMillis);
    }

    // visible for testing
    BucketEventCounter getBucketEventCounter() {
        return bucketEventCounter;
    }

    /**
     * Returns finalized buckets in {@code [latestFinalizedBucketMs - window, latestFinalizedBucketMs)} whose current event count
     * exceeds their finalized event count. Each result carries the delay from the bucket end to the read that last saw its count
     * rise, if known. Blocks; run it on an appropriate thread pool.
     */
    @Override
    public List<BucketWithMissingData> detectMissingData(long latestFinalizedBucketMs) {
        return detectMissingData(latestFinalizedBucketMs, Long.MIN_VALUE, Long.MAX_VALUE);
    }

    /**
     * Same as {@link #detectMissingData(long)}, but counts the source events only for the buckets in {@code [readStartMs, readEndMs)}.
     * A bucket outside that range uses the highest count of earlier reads, and is not reported if no read since the start saw it.
     */
    @Override
    public List<BucketWithMissingData> detectMissingData(long latestFinalizedBucketMs, long readStartMs, long readEndMs) {
        final long end = Intervals.alignToFloor(latestFinalizedBucketMs, bucketSpan);
        final long start = Intervals.alignToFloor(latestFinalizedBucketMs - window, bucketSpan);

        if (end <= start) {
            return Collections.emptyList();
        }
        final long readStart = Intervals.alignToFloor(Math.max(readStartMs, start), bucketSpan);
        final long readEnd = Intervals.alignToCeil(Math.min(readEndMs, end), bucketSpan);

        List<Bucket> finalizedBuckets = checkBucketEvents(start, end);
        BucketEventCounter.BucketEventCounts read = readStart < readEnd
            ? bucketEventCounter.countBucketEvents(readStart, readEnd)
            : new BucketEventCounter.BucketEventCounts(Map.of(), false);
        Map<Long, Long> currentCounts = read.counts();
        long readTimeMs = currentTimeMillis.getAsLong();
        history.keySet().removeIf(bucketStartMs -> bucketStartMs < start);

        List<BucketWithMissingData> missingData = new ArrayList<>();
        for (Bucket bucket : finalizedBuckets) {
            long bucketStartMs = bucket.getEpoch() * 1000;
            BucketReadHistory bucketHistory;
            long missing;
            if (bucketStartMs >= readStart && bucketStartMs < readEnd) {
                missing = calculateMissing(currentCounts, bucket);
                bucketHistory = read.complete() ? updateHistory(bucket, currentCounts, missing, readTimeMs) : history.get(bucketStartMs);
            } else {
                bucketHistory = history.get(bucketStartMs);
                if (bucketHistory == null) {
                    continue;
                }
                missing = bucketHistory.highestCount() - bucket.getEventCount();
            }
            // We only care about the situation when data is added to the indices
            // Older data could have been removed from the indices, and should not be considered "missing data"
            if (missing > 0) {
                long bucketEndMs = bucketStartMs + bucketSpan;
                Long riseTimeMs = bucketHistory == null ? null : bucketHistory.riseTimeMs();
                Long observedDelayMs = riseTimeMs == null ? null : riseTimeMs - bucketEndMs;
                missingData.add(BucketWithMissingData.fromMissingAndBucket(missing, bucket, observedDelayMs));
            }
        }
        // Only a complete read of the whole window builds the history.
        firstCheckDone |= read.complete() && readStart == start && readEnd == end;
        return missingData;
    }

    private BucketReadHistory updateHistory(Bucket bucket, Map<Long, Long> currentCounts, long missing, long readTimeMs) {
        long bucketStartMs = bucket.getEpoch() * 1000;
        long count = currentCounts.getOrDefault(bucketStartMs, 0L);
        BucketReadHistory previous = history.get(bucketStartMs);
        BucketReadHistory updated;
        if (previous == null) {
            // The datafeed read this bucket with its finalized count. A bucket that is new since the last check and has more events
            // now got them before this read. At the first check the rise time is unknown.
            updated = new BucketReadHistory(count, readTimeMs, firstCheckDone && missing > 0 ? readTimeMs : null);
        } else if (count > previous.highestCount()) {
            updated = new BucketReadHistory(count, readTimeMs, readTimeMs);
        } else {
            updated = new BucketReadHistory(previous.highestCount(), readTimeMs, previous.riseTimeMs());
        }
        history.put(bucketStartMs, updated);
        return updated;
    }

    @Override
    public long getWindow() {
        return window;
    }

    private List<Bucket> checkBucketEvents(long start, long end) {
        GetBucketsAction.Request request = new GetBucketsAction.Request(jobId);
        request.setStart(Long.toString(start));
        request.setEnd(Long.toString(end));
        request.setSort("timestamp");
        request.setDescending(false);
        request.setExcludeInterim(true);
        request.setPageParams(new PageParams(0, (int) ((end - start) / bucketSpan)));

        try (ThreadContext.StoredContext ignore = client.threadPool().getThreadContext().stashWithOrigin(ML_ORIGIN)) {
            GetBucketsAction.Response response = client.execute(GetBucketsAction.INSTANCE, request).actionGet();
            return response.getBuckets().results();
        }
    }

    private static long calculateMissing(Map<Long, Long> currentCounts, Bucket bucket) {
        return currentCounts.getOrDefault(bucket.getEpoch() * 1000, 0L) - bucket.getEventCount();
    }
}
