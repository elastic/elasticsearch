/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlClusterInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.core.esql.action.EsqlResponse;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor.DataSummary;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor.Result;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class EsqlWindowedDataExtractorTests extends ESTestCase {

    private static final long SPAN = 900_000L;
    private static final String TIME_FIELD = "time";
    private static final String QUERY = "FROM x";

    public void testRowsPostedInBucketOrder() throws IOException {
        // The summary counts 1 row, so the first window spans the whole range and its rows arrive shuffled.
        FakeEsql esql = new FakeEsql((start, end) -> List.of(3 * SPAN, SPAN, 2 * SPAN, SPAN + 5, 2 * SPAN + 5));
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 4 * SPAN, 10_000);

        EsqlResult result = (EsqlResult) extractor.next();

        assertThat(result.searchInterval(), equalTo(new SearchInterval(0, 4 * SPAN)));
        assertThat(times(result), contains(SPAN, SPAN + 5, 2 * SPAN, 2 * SPAN + 5, 3 * SPAN));
        assertThat(result.rowCount(), equalTo(5L));
        assertThat(extractor.hasNext(), equalTo(false));
    }

    public void testMultiBucketWindowOverRowLimitShouldBeReadAgainWithHalfItsBuckets() throws IOException {
        // 3 rows in each of 8 buckets and a limit of 10: 8 and 4 buckets reach the limit, 2 buckets do not.
        List<Long> times = new ArrayList<>();
        for (long bucket = 0; bucket < 8; bucket++) {
            times.addAll(List.of(bucket * SPAN, bucket * SPAN + 1, bucket * SPAN + 2));
        }
        FakeEsql esql = rawRows(times);
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 8 * SPAN, 10);

        assertThat(readAllTimes(extractor), equalTo(times));
        assertThat(
            esql.reads.subList(0, 4),
            contains(
                new SearchInterval(0, 8 * SPAN),
                new SearchInterval(0, 4 * SPAN),
                new SearchInterval(0, 2 * SPAN),
                new SearchInterval(2 * SPAN, 3 * SPAN)
            )
        );
        assertThat(extractor.getIncompleteSearchInterval().isPresent(), equalTo(false));
    }

    public void testLookbackSummaryShouldSizeTheFirstWindowToHalfTheRowLimit() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> List.of(start));
        // 10 rows per bucket and a limit of 1000: the first window covers 50 buckets.
        esql.summary = new DataSummary(0L, 100 * SPAN - 1, 1000);
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 100 * SPAN, 1000);

        extractor.next();

        assertThat(esql.reads, contains(new SearchInterval(0, 50 * SPAN)));
    }

    public void testTruncatedSingleBucketIsIncomplete() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> manyRows(start, 5_000));
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 2 * SPAN, 5_000);

        EsqlResult first = (EsqlResult) extractor.next();
        extractor.next();

        assertThat(first.rowCount(), equalTo(5_000L));
        // A bucket at the minimum window length is not split, because its rows must come from one query.
        assertThat(esql.reads, contains(new SearchInterval(0, 2 * SPAN), new SearchInterval(0, SPAN), new SearchInterval(SPAN, 2 * SPAN)));
        // Both buckets are truncated, so the interval covers both.
        assertThat(extractor.getIncompleteSearchInterval().get(), equalTo(new SearchInterval(0, 2 * SPAN)));
    }

    public void testTruncatedWindowsAroundACompleteWindowShouldReportTheCoveringInterval() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> manyRows(start, start == SPAN ? 10 : 5_000));
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 3 * SPAN, 5_000);

        while (extractor.hasNext()) {
            extractor.next();
        }

        assertThat(extractor.getIncompleteSearchInterval().get(), equalTo(new SearchInterval(0, 3 * SPAN)));
    }

    public void testRawBucketOverRowLimitShouldBeReadInHalves() throws IOException {
        // 6 rows in bucket 0 and a limit of 4: [0, SPAN) and [0, SPAN / 2) reach the limit and are split.
        List<Long> times = List.of(100L, 200L, SPAN / 4 + 100, SPAN / 4 + 200, SPAN / 2 + 100, SPAN / 2 + 200);
        FakeEsql esql = rawRows(times);
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, SPAN, 1, 4);

        assertThat(readAllTimes(extractor), equalTo(times));
        assertThat(
            esql.reads,
            contains(
                new SearchInterval(0, SPAN),
                new SearchInterval(0, SPAN / 2),
                new SearchInterval(0, SPAN / 4),
                new SearchInterval(SPAN / 4, SPAN / 2),
                new SearchInterval(SPAN / 2, SPAN)
            )
        );
        assertThat(extractor.getIncompleteSearchInterval().isPresent(), equalTo(false));
    }

    public void testRawRowsAtOneMillisecondOverRowLimitShouldBePostedInPartAndBeIncomplete() throws IOException {
        // 3 rows share one timestamp and the limit is 2, so halving stops at a 1 ms window.
        FakeEsql esql = rawRows(List.of(100L, 100L, 100L));
        esql.esqlRowLimit = 2;
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, SPAN, 1, 2);

        assertThat(readAllTimes(extractor), equalTo(List.of(100L, 100L)));
        assertThat(extractor.getIncompleteSearchInterval().get(), equalTo(new SearchInterval(100, 101)));
    }

    public void testCancelDropsBufferedRows() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> List.of(0L, 1L, 2L));
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, SPAN, 10_000);
        esql.beforeResponse = extractor::cancel;

        EsqlResult result = (EsqlResult) extractor.next();

        assertThat(result.data().isPresent(), equalTo(false));
        assertThat(result.rowCount(), equalTo(0L));
        assertThat(extractor.hasNext(), equalTo(false));
        assertThat(esql.queries.isCancelled(), equalTo(true));
    }

    public void testSkippedClusterFailsTheWindowAndKeepsItsState() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> List.of(start));
        esql.skippedOnRead = 2;
        // The summary counts 10000 rows per bucket, so each window is one bucket.
        esql.summary = new DataSummary(0L, 2 * SPAN - 1, 20_000);
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 2 * SPAN, 10_000);

        Result first = extractor.next();
        expectThrows(ResourceNotFoundException.class, extractor::next);

        assertThat(times(first), contains(0L));
        assertThat(first.linkedClusterStates(), empty());
        assertThat(
            extractor.getLinkedClusterStates(),
            contains(new LinkedClusterState("remote", LinkedClusterState.Status.SKIPPED, null, 0L))
        );
    }

    public void testLookbackSkipsToEarliestData() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> List.of(1000 * SPAN + 5));
        esql.summary = new DataSummary(1000 * SPAN + 5, 1000 * SPAN + 5, 1);
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 2000 * SPAN, 10_000);

        Result result = extractor.next();

        assertThat(esql.reads.get(0).startMs(), equalTo(1000 * SPAN));
        assertThat(times(result), contains(1000 * SPAN + 5));
    }

    public void testNoDataEndsAfterSummary() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> List.of(start));
        esql.summary = new DataSummary(null, null, 0);
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 2000 * SPAN, 10_000);

        Result result = extractor.next();

        assertThat(result.data().isPresent(), equalTo(false));
        assertThat(result.searchInterval(), equalTo(new SearchInterval(0, 2000 * SPAN)));
        assertThat(esql.reads, empty());
        assertThat(extractor.hasNext(), equalTo(false));
    }

    public void testRealtimeWindowIssuesNoSummaryQuery() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> List.of(start));
        esql.noSummary = true;
        EsqlWindowedDataExtractor extractor = new EsqlWindowedDataExtractor(
            esql.newQueries(0, SPAN),
            SPAN,
            false,
            1000 * SPAN,
            SPAN,
            10_000
        );

        assertThat(times(extractor.next()), contains(0L));
    }

    public void testNextAfterCancelReturnsEmptyResult() throws IOException {
        EsqlWindowedDataExtractor extractor = extractor(new FakeEsql((start, end) -> List.of(start)), 0, SPAN, 10_000);
        extractor.cancel();

        Result result = extractor.next();

        assertThat(result.data().isPresent(), equalTo(false));
        assertThat(result.searchInterval(), equalTo(new SearchInterval(0, 0)));
    }

    public void testFailedReadThrowsAndLeavesNoIncompleteInterval() {
        FakeEsql esql = new FakeEsql((start, end) -> { throw new IllegalStateException("boom"); });
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, SPAN, 10_000);

        expectThrows(IllegalStateException.class, extractor::next);

        assertThat(extractor.getIncompleteSearchInterval().isPresent(), equalTo(false));
    }

    public void testBreakerOnMultiBucketWindowFallsBack() throws IOException {
        // The summary sizes the first window to the whole range, which trips the breaker. Each trip halves the window and the second
        // one caps later windows at one bucket. The empty bucket 0 is skipped.
        FakeEsql esql = new FakeEsql((start, end) -> {
            if (end - start > SPAN) {
                throw new CircuitBreakingException("too big", CircuitBreaker.Durability.TRANSIENT);
            }
            return start < SPAN ? List.of() : List.of(start);
        });
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 4 * SPAN, 10_000);

        Result second = extractor.next();
        Result third = extractor.next();
        Result fourth = extractor.next();

        assertThat(
            esql.reads,
            contains(
                new SearchInterval(0, 4 * SPAN),
                new SearchInterval(0, 2 * SPAN),
                new SearchInterval(0, SPAN),
                new SearchInterval(SPAN, 2 * SPAN),
                new SearchInterval(2 * SPAN, 3 * SPAN),
                new SearchInterval(3 * SPAN, 4 * SPAN)
            )
        );
        assertThat(times(second), contains(SPAN));
        assertThat(times(third), contains(2 * SPAN));
        assertThat(times(fourth), contains(3 * SPAN));
        assertThat(extractor.hasNext(), equalTo(false));
        assertThat(extractor.getIncompleteSearchInterval().isPresent(), equalTo(false));
    }

    public void testBreakerShouldCapLaterWindowsAtHalfTheTrippedWidth() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> {
            if (end - start > SPAN) {
                throw new CircuitBreakingException("too big", CircuitBreaker.Durability.TRANSIENT);
            }
            return List.of(start);
        });
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 2000 * SPAN, 10_000);

        while (extractor.hasNext()) {
            extractor.next();
        }

        // Sparse buckets regrow the window after every read, so only the cap keeps wide reads from tripping again and again. Each
        // trip halves the cap, which takes about 11 trips for 2000 buckets. The cap then doubles back after a growing number of reads,
        // so a trip that always repeats comes back about once every 1024 reads, and 2000 reads add one or two more.
        long wideReads = esql.reads.stream().filter(r -> r.endMs() - r.startMs() > SPAN).count();
        assertThat(wideReads, greaterThan(1L));
        assertThat(wideReads, lessThanOrEqualTo(12L));
    }

    public void testBreakerOnSingleBucketShouldReadInHalves() throws IOException {
        List<Long> times = List.of(100L, 300_000L, 500_000L, 800_000L);
        long limit = SPAN / 4;
        FakeEsql esql = new FakeEsql((start, end) -> {
            if (end - start > limit) {
                throw new CircuitBreakingException("too big", CircuitBreaker.Durability.TRANSIENT);
            }
            return times.stream().filter(time -> time >= start && time < end).toList();
        });
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, SPAN, 1, 10_000);

        assertThat(readAllTimes(extractor), equalTo(times));
        assertThat(
            esql.reads,
            contains(
                new SearchInterval(0, SPAN),
                new SearchInterval(0, SPAN / 2),
                new SearchInterval(0, SPAN / 4),
                new SearchInterval(SPAN / 4, SPAN / 2),
                // The queued sibling [SPAN / 2, SPAN) is longer than the cap, so it is cut before it can trip again.
                new SearchInterval(SPAN / 2, 3 * SPAN / 4),
                new SearchInterval(3 * SPAN / 4, SPAN)
            )
        );
        assertThat(extractor.getIncompleteSearchInterval().isPresent(), equalTo(false));
    }

    public void testBreakerCapShouldGrowBackAfterSuccessfulReads() throws IOException {
        // Node memory pressure trips the first 6 reads: 100, 50, 25, 12, 6 and 3 buckets, so the cap falls to one bucket. The
        // pressure then ends. The cap must not keep the remaining buckets at one bucket forever.
        int[] reads = { 0 };
        FakeEsql esql = new FakeEsql((start, end) -> {
            if (reads[0]++ < 6) {
                throw new CircuitBreakingException("[parent] Data too large", CircuitBreaker.Durability.TRANSIENT);
            }
            return List.of(start);
        });
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 100 * SPAN, 10_000);

        while (extractor.hasNext()) {
            extractor.next();
        }

        long widestAfterTrips = esql.reads.stream().skip(6).mapToLong(r -> r.endMs() - r.startMs()).max().getAsLong();
        assertThat(widestAfterTrips, greaterThan(SPAN));
    }

    public void testBreakerOnSingleBucketFailsOnce() {
        CircuitBreakingException breaker = new CircuitBreakingException("too big", CircuitBreaker.Durability.TRANSIENT);
        RemoteTransportException wrapper = new RemoteTransportException("wrapper", breaker);
        FakeEsql esql = new FakeEsql((start, end) -> { throw wrapper; });
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 2 * SPAN, 10_000);

        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, extractor::next);

        assertThat(e.status(), equalTo(RestStatus.TOO_MANY_REQUESTS));
        assertThat(e.getCause(), equalTo(wrapper));
        assertThat(
            e.getMessage(),
            equalTo(Messages.getMessage(Messages.DATAFEED_ESQL_WINDOW_MEMORY, Instant.ofEpochMilli(0), Instant.ofEpochMilli(SPAN)))
        );
        assertThat(esql.reads, contains(new SearchInterval(0, 2 * SPAN), new SearchInterval(0, SPAN)));
        assertThat(extractor.getIncompleteSearchInterval().isPresent(), equalTo(false));
    }

    public void testSummaryBreakerShouldReadFromStartWithoutSkip() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> List.of(start));
        esql.summaryFailure = new CircuitBreakingException("too big", CircuitBreaker.Durability.TRANSIENT);
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 4 * SPAN, 10_000);

        Result first = extractor.next();

        assertThat(esql.reads, contains(new SearchInterval(0, SPAN)));
        assertThat(times(first), contains(0L));
    }

    public void testSummaryBreakerShouldMakeGapProbesWaitLonger() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> List.of());
        esql.summaryFailure = new CircuitBreakingException("too big", CircuitBreaker.Durability.TRANSIENT);
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 16 * SPAN, SPAN, SPAN, 10_000);

        while (extractor.hasNext()) {
            extractor.next();
        }

        // A maximum span of one bucket keeps the 16 empty windows apart. The summary and the probes after windows 1, 5 and 13 trip, and
        // each trip doubles the wait.
        assertThat(esql.reads.size(), equalTo(16));
        assertThat(esql.summaryReads.size(), equalTo(4));
    }

    public void testBreakerOnRealTimeWindowOverTwoBucketsSplitsAtTheBucketBoundary() throws IOException {
        long start = SPAN / 2;
        long end = SPAN + SPAN / 2;
        FakeEsql esql = new FakeEsql((startMs, endMs) -> {
            long startBucket = Math.floorDiv(startMs, SPAN);
            long endBucket = Math.floorDiv(endMs - 1, SPAN);
            if (startBucket != endBucket) {
                throw new CircuitBreakingException("too big", CircuitBreaker.Durability.TRANSIENT);
            }
            return List.of(startMs);
        });
        EsqlWindowedDataExtractor extractor = extractor(esql, start, end, 10_000);

        Result firstHalf = extractor.next();
        Result secondHalf = extractor.next();

        assertThat(esql.summaryReads, empty());
        assertThat(esql.reads, contains(new SearchInterval(start, end), new SearchInterval(start, SPAN), new SearchInterval(SPAN, end)));
        assertThat(times(firstHalf), contains(start));
        assertThat(times(secondHalf), contains(SPAN));
        assertThat(extractor.hasNext(), equalTo(false));
        assertThat(extractor.getIncompleteSearchInterval().isPresent(), equalTo(false));
    }

    public void testSparseLookbackShouldSkipAnInteriorGapAndTheTrailingGap() throws IOException {
        long day = 86_400_000L;
        FakeEsql esql = rawRows(List.of(100L, day + 100));
        esql.rangeSummary = true;
        // A 1 s window is the span cap, so walking the 24 h gap would take 86,400 queries.
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 2 * day, 1000, 1, 10_000);

        assertThat(readAllTimes(extractor), equalTo(List.of(100L, day + 100)));
        assertThat(esql.reads.size(), lessThan(10));
        assertThat(esql.summaryReads.size(), lessThan(4));
        assertThat(esql.summaryReads.get(esql.summaryReads.size() - 1).endMs(), equalTo(2 * day));
    }

    public void testQueryWithoutRowsAfterTheFirstWindowShouldSkipToTheEnd() throws IOException {
        FakeEsql esql = rawRows(List.of(100L));
        esql.rangeSummary = true;
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 86_400_000L, 1000, 1, 10_000);

        assertThat(readAllTimes(extractor), equalTo(List.of(100L)));
        assertThat(esql.reads.size(), lessThan(6));
    }

    public void testQueryWithPipedCommandsShouldSkipGaps() throws IOException {
        FakeEsql esql = rawRows(List.of(10 * SPAN + 100, 50 * SPAN + 100));
        esql.rangeSummary = true;
        esql.query = "FROM x | WHERE true | KEEP @timestamp, value | EVAL value = 2 * value";
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 100 * SPAN, 10_000);

        assertThat(readAllTimes(extractor), equalTo(List.of(10 * SPAN + 100, 50 * SPAN + 100)));
        assertThat(esql.reads.get(0).startMs(), equalTo(10 * SPAN));
    }

    public void testSkippedClusterInAGapProbeShouldFailTheExtraction() {
        long day = 86_400_000L;
        FakeEsql esql = rawRows(List.of(100L, day + 100));
        esql.rangeSummary = true;
        esql.skippedOnSummary = 2;
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 2 * day, 1000, 1, 10_000);

        expectThrows(ResourceNotFoundException.class, () -> readAllTimes(extractor));
    }

    public void testBreakerInAGapProbeShouldBackOffAndKeepReading() throws IOException {
        FakeEsql esql = rawRows(List.of(100L, 3 * SPAN + 100));
        esql.rangeSummary = true;
        esql.breakerFromSummary = 2;
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 4 * SPAN, 1000, 1, 10_000);

        assertThat(readAllTimes(extractor), equalTo(List.of(100L, 3 * SPAN + 100)));
        // 2,700 empty windows of 1 second lie between the rows. The wait doubles on each trip, so the probes stay near a dozen.
        assertThat(esql.summaryReads.size(), greaterThan(2));
        assertThat(esql.summaryReads.size(), lessThanOrEqualTo(12));
    }

    public void testRealtimeCycleLongerThanAJobBucketShouldBeOneQuery() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> List.of());
        esql.noSummary = true;
        long end = 12 * 300_000L;
        EsqlWindowedDataExtractor extractor = new EsqlWindowedDataExtractor(
            esql.newQueries(0, end),
            300_000L,
            false,
            1000 * 300_000L,
            1,
            10_000
        );

        extractor.next();

        assertThat(esql.reads, contains(new SearchInterval(0, end)));
        assertThat(extractor.hasNext(), equalTo(false));
    }

    public void testRowsStreamShouldKeepResponseOrderInsideABucketAndSurviveDestroy() throws IOException {
        FakeEsql esql = new FakeEsql((start, end) -> List.of(2 * SPAN + 5, SPAN + 5, SPAN, 2 * SPAN));
        EsqlWindowedDataExtractor extractor = extractor(esql, 0, 4 * SPAN, 10_000);

        Result result = extractor.next();
        extractor.destroy();

        StringBuilder expected = new StringBuilder();
        for (long time : new long[] { SPAN + 5, SPAN, 2 * SPAN + 5, 2 * SPAN }) {
            expected.append("{\"time\":").append(time).append(",\"count\":1}\n");
        }
        // The serializer separates the rows of one response with a space, so compare the lines without it.
        String actual = new String(result.data().get().readAllBytes(), StandardCharsets.UTF_8).replace("\n ", "\n");
        assertThat(actual.stripLeading(), equalTo(expected.toString()));
    }

    private static EsqlWindowedDataExtractor extractor(FakeEsql esql, long start, long end, long rowLimit) {
        return extractor(esql, start, end, SPAN, rowLimit);
    }

    private static EsqlWindowedDataExtractor extractor(FakeEsql esql, long start, long end, long minWindowMs, long rowLimit) {
        return extractor(esql, start, end, 1000 * SPAN, minWindowMs, rowLimit);
    }

    private static EsqlWindowedDataExtractor extractor(
        FakeEsql esql,
        long start,
        long end,
        long maxSpanMs,
        long minWindowMs,
        long rowLimit
    ) {
        boolean multiBucket = end - start > SPAN;
        return new EsqlWindowedDataExtractor(esql.newQueries(start, end), SPAN, multiBucket, maxSpanMs, minWindowMs, rowLimit);
    }

    /** Answers each window with the rows of {@code times} inside it, like a raw query filtered on the time field. */
    private static FakeEsql rawRows(List<Long> times) {
        return new FakeEsql((start, end) -> times.stream().filter(time -> time >= start && time < end).toList());
    }

    private static List<Long> readAllTimes(EsqlWindowedDataExtractor extractor) throws IOException {
        List<Long> all = new ArrayList<>();
        while (extractor.hasNext()) {
            Result result = extractor.next();
            if (result.data().isPresent()) {
                all.addAll(times((EsqlResult) result));
            }
        }
        return all;
    }

    private static List<Long> manyRows(long start, int count) {
        List<Long> times = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            times.add(start);
        }
        return times;
    }

    private static List<Long> times(Result result) throws IOException {
        List<Long> times = new ArrayList<>();
        if (result.data().isPresent()) {
            String ndjson = new String(result.data().get().readAllBytes(), StandardCharsets.UTF_8);
            for (String line : ndjson.split("\n")) {
                times.add(Long.parseLong(line.replaceAll(".*\"" + TIME_FIELD + "\":(\\d+).*", "$1")));
            }
        }
        return times;
    }

    /**
     * Answers the queries of a real {@link EsqlDataExtractor} through its query runner. A window query returns the row times the
     * function gives for the window range. The summary query returns {@link #summary}, which by default starts at the extraction start.
     */
    private static final class FakeEsql {
        final List<SearchInterval> reads = new ArrayList<>();
        final List<SearchInterval> summaryReads = new ArrayList<>();
        final BiFunction<Long, Long, List<Long>> timesForWindow;
        DataSummary summary;
        boolean noSummary;
        RuntimeException summaryFailure;
        /** Answers each summary query from the rows of its own range, like a real probe, instead of from {@link #summary}. */
        boolean rangeSummary;
        String query = QUERY;
        int skippedOnSummary = -1;
        int breakerFromSummary = -1;
        int skippedOnRead = -1;
        /** ES|QL returns at most this many rows for a window query. */
        int esqlRowLimit = Integer.MAX_VALUE;
        Runnable beforeResponse = () -> {};
        EsqlDataExtractor queries;

        FakeEsql(BiFunction<Long, Long, List<Long>> timesForWindow) {
            this.timesForWindow = timesForWindow;
        }

        EsqlDataExtractor newQueries(long start, long end) {
            if (summary == null && noSummary == false) {
                summary = new DataSummary(start, end, 1);
            }
            Client client = mock(Client.class);
            when(client.threadPool()).thenReturn(mock(ThreadPool.class));
            var context = new EsqlDataExtractorContext("job", query, TIME_FIELD, start, end, Map.of(), null, null, null);
            queries = new EsqlDataExtractor(client, context, mock(DatafeedTimingStatsReporter.class), (sent, filter, params) -> {
                RangeQueryBuilder range = (RangeQueryBuilder) filter;
                long from = ((Number) range.from()).longValue();
                long to = ((Number) range.to()).longValue();
                if (sent.equals(EsqlDataExtractorQueryUtils.summaryQuery(query))) {
                    summaryReads.add(new SearchInterval(from, to));
                    if (breakerFromSummary > 0 && summaryReads.size() >= breakerFromSummary) {
                        // On a multi-node cluster the breaker failure arrives wrapped.
                        throw new RemoteTransportException(
                            "wrapper",
                            new CircuitBreakingException("too big", CircuitBreaker.Durability.TRANSIENT)
                        );
                    }
                    return summaryResponse(from, to, summaryReads.size() == skippedOnSummary);
                }
                reads.add(new SearchInterval(from, to));
                List<EsqlClusterInfo> clusters = reads.size() == skippedOnRead
                    ? List.of(new EsqlClusterInfo("remote", "x", EsqlClusterInfo.Status.SKIPPED))
                    : List.of();
                List<List<Object>> rows = new ArrayList<>();
                for (long time : timesForWindow.apply(from, to)) {
                    if (time >= from && time < to && rows.size() < esqlRowLimit) {
                        String iso = Instant.ofEpochMilli(time).toString();
                        rows.add(List.of(iso, 1L));
                    }
                }
                beforeResponse.run();
                return response(List.of(column(TIME_FIELD, "date"), column("count", "long")), rows, clusters);
            });
            return queries;
        }

        private EsqlQueryResponse summaryResponse(long from, long to, boolean skipped) {
            if (summaryFailure != null) {
                throw summaryFailure;
            }
            if (noSummary) {
                throw new AssertionError("no summary expected");
            }
            DataSummary summary = rangeSummary ? summaryOf(from, to) : this.summary;
            List<EsqlClusterInfo> clusters = skipped
                ? List.of(new EsqlClusterInfo("remote", "x", EsqlClusterInfo.Status.SKIPPED))
                : List.of();
            List<List<Object>> rows = summary.hasData()
                ? List.of(
                    List.of(
                        Instant.ofEpochMilli(summary.earliestTime()).toString(),
                        Instant.ofEpochMilli(summary.latestTime()).toString(),
                        summary.totalHits()
                    )
                )
                : List.of();
            return response(
                List.of(column("earliest_time", "date"), column("latest_time", "date"), column("total_hits", "long")),
                rows,
                clusters
            );
        }

        private DataSummary summaryOf(long from, long to) {
            List<Long> inRange = timesForWindow.apply(from, to).stream().filter(time -> time >= from && time < to).sorted().toList();
            return inRange.isEmpty()
                ? new DataSummary(null, null, 0)
                : new DataSummary(inRange.get(0), inRange.get(inRange.size() - 1), inRange.size());
        }
    }

    @SuppressWarnings("unchecked")
    private static EsqlQueryResponse response(List<ColumnInfo> columns, List<List<Object>> rows, List<EsqlClusterInfo> clusters) {
        EsqlResponse response = mock(EsqlResponse.class);
        doReturn(columns).when(response).columns();
        doReturn(clusters).when(response).clusters();
        when(response.rows()).thenReturn((Iterable<Iterable<Object>>) (Iterable<?>) rows);
        when(response.column(anyInt())).thenAnswer(invocation -> {
            int index = invocation.getArgument(0);
            return rows.stream().map(row -> row.get(index)).toList();
        });
        return new TestEsqlQueryResponse(response);
    }

    private static ColumnInfo column(String name, String outputType) {
        ColumnInfo col = mock(ColumnInfo.class);
        when(col.name()).thenReturn(name);
        when(col.outputType()).thenReturn(outputType);
        return col;
    }

    /** The core response type is abstract. Only its wrapped response is read. */
    private static final class TestEsqlQueryResponse extends EsqlQueryResponse {
        private final EsqlResponse esqlResponse;

        TestEsqlQueryResponse(EsqlResponse esqlResponse) {
            this.esqlResponse = esqlResponse;
        }

        @Override
        protected EsqlResponse responseInternal() {
            return esqlResponse;
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("not needed in tests");
        }
    }
}
