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
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor.DocCounts;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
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
    // Bucket start in epoch milliseconds to the documents counted when the datafeed searched the bucket.
    private final Map<Long, DocCounts> searchCounts = new HashMap<>();
    // A bucket that starts before the first search since the detector started was searched in part, so it has no counts.
    private long firstSearchStartMs = Long.MAX_VALUE;
    // Buckets that a failed run posted in part. Later runs see only the rest of them, so their counts stay unknown.
    private final Set<Long> unknownCountBuckets = new HashSet<>();

    /**
     * The read history of one bucket.
     * @param highestCount the highest event count of all complete reads. A lower read that recovers later is not a rise.
     * @param lastReadTimeMs the time of the last complete read that saw the highest count
     * @param riseTimeMs the time of the read that last saw the count rise above the highest count, or {@code null} if no read saw a rise
     * @param readBeforeRiseTimeMs the last read time before that rise, or {@code null} if no check read the bucket before it
     */
    record BucketReadHistory(long highestCount, long lastReadTimeMs, Long riseTimeMs, Long readBeforeRiseTimeMs) {}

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
     * exceeds their finalized event count. Each result carries the late part of the gap, which is the count that the datafeed search
     * could not see, and the delay from the bucket end to the read that last saw its count rise, if known. A bucket with an incomplete
     * search is left out. Blocks; run it on an appropriate thread pool.
     */
    @Override
    public List<BucketWithMissingData> detectMissingData(long latestFinalizedBucketMs) {
        final long end = Intervals.alignToFloor(latestFinalizedBucketMs, bucketSpan);
        final long start = Intervals.alignToFloor(latestFinalizedBucketMs - window, bucketSpan);

        if (end <= start) {
            return Collections.emptyList();
        }

        List<Bucket> finalizedBuckets = checkBucketEvents(start, end);
        BucketEventCounter.BucketEventCounts read = bucketEventCounter.countBucketEvents(start, end);
        Map<Long, Long> currentCounts = read.counts();
        long readTimeMs = currentTimeMillis.getAsLong();
        history.keySet().removeIf(bucketStartMs -> bucketStartMs < start);
        searchCounts.keySet().removeIf(bucketStartMs -> bucketStartMs < start);
        unknownCountBuckets.removeIf(bucketStartMs -> bucketStartMs < start);

        List<BucketWithMissingData> missingData = new ArrayList<>();
        for (Bucket bucket : finalizedBuckets) {
            DocCounts searched = unknownCountBuckets.contains(bucket.getEpoch() * 1000) ? null : searchCounts.get(bucket.getEpoch() * 1000);
            if (searched != null && searched.incomplete()) {
                continue;
            }
            long missing = calculateMissing(currentCounts, bucket);
            long late = searched == null
                ? missing
                : Math.max(0, currentCounts.getOrDefault(bucket.getEpoch() * 1000, 0L) - Math.max(searched.inScope(), searched.sent()));
            BucketReadHistory bucketHistory = read.complete()
                ? updateHistory(bucket, currentCounts, late, readTimeMs)
                : history.get(bucket.getEpoch() * 1000);
            // We only care about the situation when data is added to the indices
            // Older data could have been removed from the indices, and should not be considered "missing data"
            if (missing > 0) {
                long bucketEndMs = bucket.getEpoch() * 1000 + bucketSpan;
                // Only the late part of the gap says how long the data takes to become searchable.
                Long riseTimeMs = bucketHistory == null || late <= 0 ? null : bucketHistory.riseTimeMs();
                Long observedDelayMs = riseTimeMs == null ? null : riseTimeMs - bucketEndMs;
                Long delayBeforeRiseMs = riseTimeMs == null || bucketHistory.readBeforeRiseTimeMs() == null
                    ? null
                    : bucketHistory.readBeforeRiseTimeMs() - bucketEndMs;
                missingData.add(BucketWithMissingData.fromMissingLateAndBucket(missing, late, bucket, observedDelayMs, delayBeforeRiseMs));
            }
        }
        firstCheckDone |= read.complete();
        return missingData;
    }

    private BucketReadHistory updateHistory(Bucket bucket, Map<Long, Long> currentCounts, long late, long readTimeMs) {
        long bucketStartMs = bucket.getEpoch() * 1000;
        long count = currentCounts.getOrDefault(bucketStartMs, 0L);
        BucketReadHistory previous = history.get(bucketStartMs);
        BucketReadHistory updated;
        if (previous == null) {
            // The datafeed read this bucket with its finalized count. A bucket that is new since the last check and has more events
            // now got them before this read. At the first check the rise time is unknown.
            updated = new BucketReadHistory(count, readTimeMs, firstCheckDone && late > 0 ? readTimeMs : null, null);
        } else if (count > previous.highestCount()) {
            updated = new BucketReadHistory(count, readTimeMs, readTimeMs, previous.lastReadTimeMs());
        } else if (count == previous.highestCount()) {
            updated = new BucketReadHistory(count, readTimeMs, previous.riseTimeMs(), previous.readBeforeRiseTimeMs());
        } else {
            // A lower read can miss documents that were already searchable, so it is no lower bound for a later rise.
            updated = previous;
        }
        history.put(bucketStartMs, updated);
        return updated;
    }

    // visible for testing
    int searchCountsSize() {
        return searchCounts.size();
    }

    @Override
    public long getWindow() {
        return window;
    }

    @Override
    public void recordSearchRun(long startMs, Map<Long, DocCounts> countsByBucket) {
        firstSearchStartMs = Math.min(firstSearchStartMs, startMs);
        countsByBucket.forEach((bucketStartMs, counts) -> {
            if (bucketStartMs >= firstSearchStartMs && unknownCountBuckets.contains(bucketStartMs) == false) {
                searchCounts.merge(bucketStartMs, counts, DocCounts::plus);
            }
        });
    }

    @Override
    public void markCountsUnknown(long startMs, long endMs) {
        firstSearchStartMs = Math.min(firstSearchStartMs, startMs);
        if (bucketSpan <= 0) {
            return;
        }
        // Buckets older than the check window are never checked, and a lookback run can span many more of them.
        long from = Math.max(Intervals.alignToFloor(startMs, bucketSpan), Intervals.alignToFloor(endMs - window, bucketSpan));
        for (long bucketStartMs = Math.max(from, firstSearchStartMs); bucketStartMs < endMs; bucketStartMs += bucketSpan) {
            searchCounts.remove(bucketStartMs);
            unknownCountBuckets.add(bucketStartMs);
        }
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
