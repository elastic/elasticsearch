/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.action.util.QueryPage;
import org.elasticsearch.xpack.core.ml.action.GetBucketsAction;
import org.elasticsearch.xpack.core.ml.job.results.Bucket;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataDetectorFactory.BucketWithMissingData;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class DatafeedDelayedDataDetectorTests extends ESTestCase {

    private static final long BUCKET_SPAN_MS = 60_000L;
    private static final long WINDOW_MS = 600_000L;
    private static final long LATEST_FINALIZED_BUCKET_MS = 3_600_000L;

    private ThreadPool threadPool;

    @Before
    public void startThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void terminateThreadPool() {
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
    }

    public void testBucketsWithUnchangedOrRemovedDocsShouldNotBeReported() {
        Bucket unchanged = newBucket(LATEST_FINALIZED_BUCKET_MS - 3 * BUCKET_SPAN_MS, 5L);
        Bucket withMissing = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        Bucket dataRemoved = newBucket(LATEST_FINALIZED_BUCKET_MS - BUCKET_SPAN_MS, 5L);
        Map<Long, Long> currentCounts = Map.of(
            unchanged.getTimestamp().getTime(),
            5L,
            withMissing.getTimestamp().getTime(),
            7L,
            dataRemoved.getTimestamp().getTime(),
            3L
        );
        DatafeedDelayedDataDetector detector = new DatafeedDelayedDataDetector(
            BUCKET_SPAN_MS,
            WINDOW_MS,
            "job",
            clientRespondingWith(List.of(unchanged, withMissing, dataRemoved)),
            (start, end) -> new BucketEventCounter.BucketEventCounts(currentCounts, true),
            () -> LATEST_FINALIZED_BUCKET_MS
        );

        List<BucketWithMissingData> missing = detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        assertThat(missing, equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, withMissing))));
    }

    public void testWindowSmallerThanOneBucketShouldNotCountEvents() {
        DatafeedDelayedDataDetector detector = new DatafeedDelayedDataDetector(
            BUCKET_SPAN_MS,
            BUCKET_SPAN_MS / 2,
            "job",
            clientRespondingWith(List.of()),
            (start, end) -> {
                throw new AssertionError("events must not be counted when the window is empty");
            },
            () -> LATEST_FINALIZED_BUCKET_MS
        );

        assertThat(detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS + 3 * BUCKET_SPAN_MS / 4), empty());
    }

    public void testSingleLossShouldGiveAStableDelayAcrossLaterChecks() {
        Bucket bucket = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        long bucketEnd = bucket.getTimestamp().getTime() + BUCKET_SPAN_MS;
        Map<Long, Long> counts = new HashMap<>(Map.of(bucket.getTimestamp().getTime(), 3L));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS);
        DatafeedDelayedDataDetector detector = detector(() -> List.of(bucket), counts, now);

        assertThat(detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS), empty());

        counts.put(bucket.getTimestamp().getTime(), 7L);
        now.set(LATEST_FINALIZED_BUCKET_MS + 5 * BUCKET_SPAN_MS);
        long riseSeenAt = now.get();
        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, bucket, riseSeenAt - bucketEnd)))
        );

        now.set(LATEST_FINALIZED_BUCKET_MS + 9 * BUCKET_SPAN_MS);
        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, bucket, riseSeenAt - bucketEnd)))
        );
    }

    public void testCountRisingTwiceShouldUseTheLaterRise() {
        Bucket bucket = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        long bucketEnd = bucket.getTimestamp().getTime() + BUCKET_SPAN_MS;
        Map<Long, Long> counts = new HashMap<>(Map.of(bucket.getTimestamp().getTime(), 3L));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS);
        DatafeedDelayedDataDetector detector = detector(() -> List.of(bucket), counts, now);
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        counts.put(bucket.getTimestamp().getTime(), 5L);
        now.set(LATEST_FINALIZED_BUCKET_MS + 3 * BUCKET_SPAN_MS);
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        counts.put(bucket.getTimestamp().getTime(), 8L);
        now.set(LATEST_FINALIZED_BUCKET_MS + 6 * BUCKET_SPAN_MS);
        long laterRiseSeenAt = now.get();
        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(5L, bucket, laterRiseSeenAt - bucketEnd)))
        );
    }

    public void testBucketsMissingDataOnTheFirstReadShouldHaveNoDelay() {
        Bucket bucket = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        Map<Long, Long> counts = new HashMap<>(Map.of(bucket.getTimestamp().getTime(), 7L));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS);
        DatafeedDelayedDataDetector detector = detector(() -> List.of(bucket), counts, now);

        List<BucketWithMissingData> firstRead = detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);
        now.set(LATEST_FINALIZED_BUCKET_MS + 5 * BUCKET_SPAN_MS);
        List<BucketWithMissingData> secondRead = detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        assertThat(firstRead, equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, bucket))));
        assertThat(secondRead.get(0).getObservedDelayMs(), nullValue());
        assertThat(secondRead.get(0).getMissingDocumentCount(), equalTo(4L));
    }

    public void testBucketFirstReadAfterTheFirstCheckShouldUseThatRead() {
        Bucket older = newBucket(LATEST_FINALIZED_BUCKET_MS - 3 * BUCKET_SPAN_MS, 3L);
        Bucket newer = newBucket(LATEST_FINALIZED_BUCKET_MS - BUCKET_SPAN_MS, 2L);
        long newerEnd = newer.getTimestamp().getTime() + BUCKET_SPAN_MS;
        Map<Long, Long> counts = new HashMap<>(Map.of(older.getTimestamp().getTime(), 3L, newer.getTimestamp().getTime(), 6L));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS);
        List<Bucket> finalized = new ArrayList<>(List.of(older));
        DatafeedDelayedDataDetector detector = detector(() -> List.copyOf(finalized), counts, now);
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        finalized.add(newer);
        now.set(LATEST_FINALIZED_BUCKET_MS + 4 * BUCKET_SPAN_MS);
        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, newer, now.get() - newerEnd)))
        );
    }

    public void testLowerReadShouldNotBeABaseForALaterRise() {
        Bucket bucket = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        long bucketEnd = bucket.getTimestamp().getTime() + BUCKET_SPAN_MS;
        Map<Long, Long> counts = new HashMap<>(Map.of(bucket.getTimestamp().getTime(), 3L));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS);
        DatafeedDelayedDataDetector detector = detector(() -> List.of(bucket), counts, now);
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        counts.put(bucket.getTimestamp().getTime(), 7L);
        now.set(LATEST_FINALIZED_BUCKET_MS + 3 * BUCKET_SPAN_MS);
        long riseSeenAt = now.get();
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        counts.put(bucket.getTimestamp().getTime(), 5L);
        now.set(LATEST_FINALIZED_BUCKET_MS + 5 * BUCKET_SPAN_MS);
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        counts.put(bucket.getTimestamp().getTime(), 7L);
        now.set(LATEST_FINALIZED_BUCKET_MS + 7 * BUCKET_SPAN_MS);
        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, bucket, riseSeenAt - bucketEnd)))
        );
    }

    public void testPartialReadShouldNotChangeTheHistory() {
        Bucket bucket = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        long bucketEnd = bucket.getTimestamp().getTime() + BUCKET_SPAN_MS;
        Map<Long, Long> counts = new HashMap<>(Map.of(bucket.getTimestamp().getTime(), 3L));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS);
        AtomicBoolean complete = new AtomicBoolean(true);
        DatafeedDelayedDataDetector detector = detector(() -> List.of(bucket), counts, now, complete);
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        counts.put(bucket.getTimestamp().getTime(), 7L);
        complete.set(false);
        now.set(LATEST_FINALIZED_BUCKET_MS + 3 * BUCKET_SPAN_MS);
        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, bucket)))
        );

        complete.set(true);
        now.set(LATEST_FINALIZED_BUCKET_MS + 5 * BUCKET_SPAN_MS);
        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, bucket, now.get() - bucketEnd)))
        );
    }

    public void testPartialFirstReadShouldNotBuildTheHistory() {
        Bucket bucket = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        Map<Long, Long> counts = new HashMap<>(Map.of(bucket.getTimestamp().getTime(), 7L));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS);
        AtomicBoolean complete = new AtomicBoolean(false);
        List<Bucket> finalized = new ArrayList<>();
        DatafeedDelayedDataDetector detector = detector(() -> List.copyOf(finalized), counts, now, complete);
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        // The first complete read builds the history, so a bucket that already misses data has no delay
        finalized.add(bucket);
        complete.set(true);
        now.set(LATEST_FINALIZED_BUCKET_MS + 5 * BUCKET_SPAN_MS);
        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, bucket)))
        );
    }

    public void testRangeReadShouldCountOnlyTheRangeAndKeepTheHighestCountOfOtherBuckets() {
        Bucket outside = newBucket(LATEST_FINALIZED_BUCKET_MS - 3 * BUCKET_SPAN_MS, 3L);
        Bucket inside = newBucket(LATEST_FINALIZED_BUCKET_MS - BUCKET_SPAN_MS, 2L);
        long insideEnd = inside.getTimestamp().getTime() + BUCKET_SPAN_MS;
        Map<Long, Long> counts = new HashMap<>(Map.of(outside.getTimestamp().getTime(), 5L, inside.getTimestamp().getTime(), 2L));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS);
        List<long[]> readRanges = new ArrayList<>();
        DatafeedDelayedDataDetector detector = new DatafeedDelayedDataDetector(
            BUCKET_SPAN_MS,
            WINDOW_MS,
            "job",
            clientRespondingWith(List.of(outside, inside)),
            (start, end) -> {
                readRanges.add(new long[] { start, end });
                Map<Long, Long> read = new HashMap<>();
                counts.forEach((bucketStartMs, count) -> {
                    if (bucketStartMs >= start && bucketStartMs < end) {
                        read.put(bucketStartMs, count);
                    }
                });
                return new BucketEventCounter.BucketEventCounts(read, true);
            },
            now::get
        );
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        counts.put(inside.getTimestamp().getTime(), 6L);
        now.set(LATEST_FINALIZED_BUCKET_MS + 4 * BUCKET_SPAN_MS);
        long rangeStart = inside.getTimestamp().getTime();
        List<BucketWithMissingData> missing = detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS, rangeStart, insideEnd);

        assertThat(readRanges.get(1)[0], equalTo(rangeStart));
        assertThat(readRanges.get(1)[1], equalTo(insideEnd));
        assertThat(
            missing,
            equalTo(
                List.of(
                    BucketWithMissingData.fromMissingAndBucket(2L, outside),
                    BucketWithMissingData.fromMissingAndBucket(4L, inside, now.get() - insideEnd)
                )
            )
        );
    }

    public void testRangeReadShouldNotReportABucketThatWasNeverRead() {
        Bucket outside = newBucket(LATEST_FINALIZED_BUCKET_MS - 3 * BUCKET_SPAN_MS, 3L);
        Map<Long, Long> counts = new HashMap<>(Map.of(outside.getTimestamp().getTime(), 5L));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS);
        DatafeedDelayedDataDetector detector = detector(() -> List.of(outside), counts, now);

        long rangeStart = LATEST_FINALIZED_BUCKET_MS - BUCKET_SPAN_MS;
        assertThat(detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS, rangeStart, LATEST_FINALIZED_BUCKET_MS), empty());
    }

    private DatafeedDelayedDataDetector detector(Supplier<List<Bucket>> finalizedBuckets, Map<Long, Long> counts, AtomicLong now) {
        return detector(finalizedBuckets, counts, now, new AtomicBoolean(true));
    }

    private DatafeedDelayedDataDetector detector(
        Supplier<List<Bucket>> finalizedBuckets,
        Map<Long, Long> counts,
        AtomicLong now,
        AtomicBoolean complete
    ) {
        return new DatafeedDelayedDataDetector(
            BUCKET_SPAN_MS,
            WINDOW_MS,
            "job",
            clientRespondingWith(finalizedBuckets),
            (start, end) -> new BucketEventCounter.BucketEventCounts(Map.copyOf(counts), complete.get()),
            now::get
        );
    }

    private static Bucket newBucket(long epochMs, long eventCount) {
        Bucket bucket = new Bucket("job", new Date(epochMs), BUCKET_SPAN_MS / 1000);
        bucket.setEventCount(eventCount);
        return bucket;
    }

    /**
     * A client that returns the given finalized buckets for the job.
     */
    private Client clientRespondingWith(List<Bucket> finalizedBuckets) {
        return clientRespondingWith(() -> finalizedBuckets);
    }

    private Client clientRespondingWith(Supplier<List<Bucket>> finalizedBucketsSupplier) {
        return new NoOpClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked")
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == GetBucketsAction.INSTANCE) {
                    List<Bucket> finalizedBuckets = finalizedBucketsSupplier.get();
                    listener.onResponse(
                        (Response) new GetBucketsAction.Response(
                            new QueryPage<>(finalizedBuckets, finalizedBuckets.size(), Bucket.RESULTS_FIELD)
                        )
                    );
                } else {
                    throw new AssertionError("unexpected action [" + action.name() + "]");
                }
            }
        };
    }
}
