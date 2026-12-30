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
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor.DocCounts;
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
        long readBeforeRise = LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS - bucketEnd;
        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingLateAndBucket(4L, 4L, bucket, riseSeenAt - bucketEnd, readBeforeRise)))
        );

        now.set(LATEST_FINALIZED_BUCKET_MS + 9 * BUCKET_SPAN_MS);
        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingLateAndBucket(4L, 4L, bucket, riseSeenAt - bucketEnd, readBeforeRise)))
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
            equalTo(
                List.of(
                    BucketWithMissingData.fromMissingLateAndBucket(
                        5L,
                        5L,
                        bucket,
                        laterRiseSeenAt - bucketEnd,
                        LATEST_FINALIZED_BUCKET_MS + 3 * BUCKET_SPAN_MS - bucketEnd
                    )
                )
            )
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
            equalTo(
                List.of(
                    BucketWithMissingData.fromMissingLateAndBucket(
                        4L,
                        4L,
                        bucket,
                        riseSeenAt - bucketEnd,
                        LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS - bucketEnd
                    )
                )
            )
        );
    }

    public void testLowerReadShouldNotMoveTheReadBeforeTheRise() {
        Bucket bucket = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        long bucketEnd = bucket.getTimestamp().getTime() + BUCKET_SPAN_MS;
        Map<Long, Long> counts = new HashMap<>(Map.of(bucket.getTimestamp().getTime(), 3L));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS);
        DatafeedDelayedDataDetector detector = detector(() -> List.of(bucket), counts, now);
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        now.set(LATEST_FINALIZED_BUCKET_MS + 3 * BUCKET_SPAN_MS);
        long lastReadWithoutRise = now.get();
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        counts.put(bucket.getTimestamp().getTime(), 2L);
        now.set(LATEST_FINALIZED_BUCKET_MS + 5 * BUCKET_SPAN_MS);
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        counts.put(bucket.getTimestamp().getTime(), 7L);
        now.set(LATEST_FINALIZED_BUCKET_MS + 7 * BUCKET_SPAN_MS);
        BucketWithMissingData expected = BucketWithMissingData.fromMissingLateAndBucket(
            4L,
            4L,
            bucket,
            now.get() - bucketEnd,
            lastReadWithoutRise - bucketEnd
        );
        assertThat(detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS), equalTo(List.of(expected)));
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
            equalTo(
                List.of(
                    BucketWithMissingData.fromMissingLateAndBucket(
                        4L,
                        4L,
                        bucket,
                        now.get() - bucketEnd,
                        LATEST_FINALIZED_BUCKET_MS + BUCKET_SPAN_MS - bucketEnd
                    )
                )
            )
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

    public void testGapOfLateDocumentsOnlyShouldRecordARiseAndBeLate() {
        Result result = secondCheckWithSearchCounts(new DocCounts(3, 3, false), 7L);

        assertThat(
            result.missing(),
            equalTo(
                List.of(
                    BucketWithMissingData.fromMissingLateAndBucket(
                        4L,
                        4L,
                        result.bucket(),
                        result.readTimeMs() - result.bucketEndMs(),
                        null
                    )
                )
            )
        );
    }

    public void testGapOutsideTheDatafeedScopeShouldNotRecordARiseOrBeLate() {
        // The aggregation left 4 documents out, so the scope count is above the sent count and the counter equals the scope count.
        Result result = secondCheckWithSearchCounts(new DocCounts(7, 3, false), 7L);

        assertThat(result.missing(), equalTo(List.of(BucketWithMissingData.fromMissingLateAndBucket(4L, 0L, result.bucket(), null, null))));
    }

    public void testGapOfDocumentsTheJobDroppedShouldNotRecordARiseOrBeLate() {
        // All 7 documents were sent, and the job analyzed 3.
        Result result = secondCheckWithSearchCounts(new DocCounts(7, 7, false), 7L);

        assertThat(result.missing(), equalTo(List.of(BucketWithMissingData.fromMissingLateAndBucket(4L, 0L, result.bucket(), null, null))));
    }

    public void testMixedGapShouldOnlyCountDocumentsAboveTheScopeAsLate() {
        // 5 documents were in scope, 3 were sent, and the job analyzed 3. 3 more became searchable after the search.
        Result result = secondCheckWithSearchCounts(new DocCounts(5, 3, false), 8L);

        assertThat(
            result.missing(),
            equalTo(
                List.of(
                    BucketWithMissingData.fromMissingLateAndBucket(
                        5L,
                        3L,
                        result.bucket(),
                        result.readTimeMs() - result.bucketEndMs(),
                        null
                    )
                )
            )
        );
    }

    public void testSentCountAboveTheScopeCountShouldBeTheBaseOfTheLatePart() {
        // A multi-valued field can send more documents than the scope holds.
        Result result = secondCheckWithSearchCounts(new DocCounts(5, 6, false), 8L);

        assertThat(result.missing().get(0).getLateDocumentCount(), equalTo(2L));
    }

    public void testBucketWithoutSearchCountsShouldTreatTheWholeGapAsLate() {
        Result result = secondCheckWithSearchCounts(null, 7L);

        assertThat(
            result.missing(),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, result.bucket(), result.readTimeMs() - result.bucketEndMs())))
        );
    }

    public void testBucketWithAnIncompleteSearchShouldBeLeftOut() {
        Result result = secondCheckWithSearchCounts(new DocCounts(3, 3, true), 7L);

        assertThat(result.missing(), empty());
    }

    public void testBucketSearchedInPartBeforeTheFirstRecordedRunShouldHaveNoCounts() {
        Bucket bucket = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        Map<Long, Long> counts = new HashMap<>(Map.of(bucket.getTimestamp().getTime(), 7L));
        DatafeedDelayedDataDetector detector = detector(() -> List.of(bucket), counts, new AtomicLong(LATEST_FINALIZED_BUCKET_MS));
        // The run started inside the bucket, so the counts are for the second half of it only.
        detector.recordSearchRun(bucket.getTimestamp().getTime() + 1, Map.of(bucket.getTimestamp().getTime(), new DocCounts(7, 7, false)));

        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, bucket)))
        );
    }

    public void testBucketOfAFailedRunShouldKeepTheWholeGapAsLateWhenARetryRecordsItsRest() {
        Bucket bucket = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        long bucketMs = bucket.getTimestamp().getTime();
        Map<Long, Long> counts = new HashMap<>(Map.of(bucketMs, 7L));
        DatafeedDelayedDataDetector detector = detector(() -> List.of(bucket), counts, new AtomicLong(LATEST_FINALIZED_BUCKET_MS));
        detector.recordSearchRun(bucketMs - BUCKET_SPAN_MS, Map.of());
        detector.markCountsUnknown(bucketMs, bucketMs + BUCKET_SPAN_MS);
        // The retry searched only the second half of the bucket.
        detector.recordSearchRun(bucketMs + 1, Map.of(bucketMs, new DocCounts(1, 1, false)));

        assertThat(
            detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS),
            equalTo(List.of(BucketWithMissingData.fromMissingAndBucket(4L, bucket)))
        );
    }

    public void testSearchCountsOlderThanTheWindowShouldBePruned() {
        long oldBucketMs = LATEST_FINALIZED_BUCKET_MS - 2 * WINDOW_MS;
        Bucket recent = newBucket(LATEST_FINALIZED_BUCKET_MS - 2 * BUCKET_SPAN_MS, 3L);
        Map<Long, Long> counts = new HashMap<>(Map.of(recent.getTimestamp().getTime(), 7L));
        DatafeedDelayedDataDetector detector = detector(() -> List.of(recent), counts, new AtomicLong(LATEST_FINALIZED_BUCKET_MS));
        detector.recordSearchRun(0, Map.of(oldBucketMs, new DocCounts(1, 1, false)));
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        assertThat(detector.searchCountsSize(), equalTo(0));
    }

    private record Result(List<BucketWithMissingData> missing, Bucket bucket, long bucketEndMs, long readTimeMs) {}

    /**
     * Runs a first check without the bucket, then a second check that reads the bucket for the first time. The bucket has a final
     * event count of 3 and the given search counts, and the counter returns {@code currentCount}.
     */
    private Result secondCheckWithSearchCounts(DocCounts searched, long currentCount) {
        Bucket older = newBucket(LATEST_FINALIZED_BUCKET_MS - 3 * BUCKET_SPAN_MS, 3L);
        Bucket newer = newBucket(LATEST_FINALIZED_BUCKET_MS - BUCKET_SPAN_MS, 3L);
        long newerStartMs = newer.getTimestamp().getTime();
        Map<Long, Long> counts = new HashMap<>(Map.of(older.getTimestamp().getTime(), 3L, newerStartMs, currentCount));
        AtomicLong now = new AtomicLong(LATEST_FINALIZED_BUCKET_MS);
        List<Bucket> finalized = new ArrayList<>(List.of(older));
        DatafeedDelayedDataDetector detector = detector(() -> List.copyOf(finalized), counts, now);
        if (searched != null) {
            detector.recordSearchRun(0, Map.of(newerStartMs, searched));
        }
        detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS);

        finalized.add(newer);
        now.set(LATEST_FINALIZED_BUCKET_MS + 4 * BUCKET_SPAN_MS);
        return new Result(detector.detectMissingData(LATEST_FINALIZED_BUCKET_MS), newer, newerStartMs + BUCKET_SPAN_MS, now.get());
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
