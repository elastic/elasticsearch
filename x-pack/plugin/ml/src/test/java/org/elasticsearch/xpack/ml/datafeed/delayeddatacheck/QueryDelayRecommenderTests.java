/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.ml.job.results.Bucket;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataDetectorFactory.BucketWithMissingData;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.QueryDelayMeasurement.Result;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.QueryDelayRecommender.Recommendation;

import java.util.Date;
import java.util.List;
import java.util.OptionalLong;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class QueryDelayRecommenderTests extends ESTestCase {

    private static final long MINUTE_MS = TimeValue.timeValueMinutes(1).millis();
    private static final long HOUR_MS = TimeValue.timeValueHours(1).millis();
    private static final long QUERY_DELAY_MS = TimeValue.timeValueSeconds(90).millis();
    private static final long WINDOW_MS = 2 * HOUR_MS;
    private static final long CHECK_INTERVAL_MS = 15 * MINUTE_MS;
    private static final String LATEST_BUCKET = "2026-12-22T10:00:00.000Z";

    public void testSnapUpShouldRoundUpToTheNextStep() {
        assertThat(QueryDelayRecommender.snapUp(1), equalTo(MINUTE_MS));
        assertThat(QueryDelayRecommender.snapUp(MINUTE_MS), equalTo(MINUTE_MS));
        assertThat(QueryDelayRecommender.snapUp(MINUTE_MS + 1), equalTo(2 * MINUTE_MS));
        assertThat(QueryDelayRecommender.snapUp(4 * MINUTE_MS), equalTo(5 * MINUTE_MS));
        assertThat(QueryDelayRecommender.snapUp(31 * MINUTE_MS), equalTo(45 * MINUTE_MS));
        assertThat(QueryDelayRecommender.snapUp(61 * MINUTE_MS), equalTo(90 * MINUTE_MS));
        assertThat(QueryDelayRecommender.snapUp(2 * HOUR_MS + 1), equalTo(3 * HOUR_MS));
        assertThat(QueryDelayRecommender.snapUp(13 * HOUR_MS), equalTo(24 * HOUR_MS));
        assertThat(QueryDelayRecommender.snapUp(25 * HOUR_MS), equalTo(48 * HOUR_MS));
    }

    public void testRecommendShouldUseTheLargestObservedDelay() {
        List<BucketWithMissingData> missing = List.of(missing(4 * MINUTE_MS), missing(12 * MINUTE_MS), missing(7 * MINUTE_MS));

        Recommendation recommendation = QueryDelayRecommender.recommend(missing, QUERY_DELAY_MS, WINDOW_MS, CHECK_INTERVAL_MS, 0);

        assertThat(recommendation, equalTo(new Recommendation(15 * MINUTE_MS, false)));
    }

    public void testRecommendShouldExcludeBucketsWithoutHistory() {
        List<BucketWithMissingData> missing = List.of(missing(null), missing(4 * MINUTE_MS));

        Recommendation recommendation = QueryDelayRecommender.recommend(missing, QUERY_DELAY_MS, WINDOW_MS, CHECK_INTERVAL_MS, 0);

        assertThat(recommendation, equalTo(new Recommendation(5 * MINUTE_MS, false)));
    }

    public void testRecommendShouldReturnNullWhenNoBucketHasHistory() {
        List<BucketWithMissingData> missing = List.of(missing(null), missing(null));

        assertThat(QueryDelayRecommender.recommend(missing, QUERY_DELAY_MS, WINDOW_MS, CHECK_INTERVAL_MS, 0), nullValue());
    }

    public void testRecommendShouldIgnoreBucketsWhoseGapIsNotLate() {
        // A scope gap bucket with a large delay must not change the value, and neither must it trigger the window limit.
        BucketWithMissingData notLate = BucketWithMissingData.fromMissingLateAndBucket(
            5,
            0,
            new Bucket("job", new Date(0), 60),
            WINDOW_MS,
            null
        );
        List<BucketWithMissingData> missing = List.of(notLate, missing(4 * MINUTE_MS));

        Recommendation recommendation = QueryDelayRecommender.recommend(missing, QUERY_DELAY_MS, WINDOW_MS, CHECK_INTERVAL_MS, 0);

        assertThat(recommendation, equalTo(new Recommendation(5 * MINUTE_MS, false)));
        assertThat(QueryDelayRecommender.recommend(List.of(notLate), QUERY_DELAY_MS, WINDOW_MS, CHECK_INTERVAL_MS, 0), nullValue());
    }

    public void testRecommendShouldBeAtLeastOneMinuteAboveTheQueryDelay() {
        List<BucketWithMissingData> missing = List.of(missing(QUERY_DELAY_MS + 1));

        Recommendation recommendation = QueryDelayRecommender.recommend(missing, QUERY_DELAY_MS, WINDOW_MS, CHECK_INTERVAL_MS, 0);

        // 90s + 1m = 2.5m, which snaps up to 3m
        assertThat(recommendation, equalTo(new Recommendation(3 * MINUTE_MS, false)));
    }

    public void testRecommendShouldReportTheWindowWhenTheDelayReachesTheWindowLimit() {
        List<BucketWithMissingData> missing = List.of(missing(WINDOW_MS - CHECK_INTERVAL_MS));

        Recommendation recommendation = QueryDelayRecommender.recommend(missing, QUERY_DELAY_MS, WINDOW_MS, CHECK_INTERVAL_MS, 0);

        assertThat(recommendation, equalTo(new Recommendation(WINDOW_MS, true)));
    }

    public void testStrictBoundShouldAddTheFirstChunkLead() {
        // With frequency 5m and bucket span 15m, the first chunk of a bucket is searched 10m before the bucket ends.
        List<BucketWithMissingData> missing = List.of(missing(4 * MINUTE_MS));

        Recommendation recommendation = QueryDelayRecommender.recommend(
            missing,
            QUERY_DELAY_MS,
            WINDOW_MS,
            CHECK_INTERVAL_MS,
            10 * MINUTE_MS
        );

        assertThat(recommendation, equalTo(new Recommendation(15 * MINUTE_MS, false)));
    }

    public void testMeasuredRiseShouldGiveTheValue() {
        Result measured = new Result(OptionalLong.of(4 * MINUTE_MS), false);

        Recommendation recommendation = QueryDelayRecommender.fromMeasurement(
            measured,
            strict(),
            List.of(),
            0,
            QUERY_DELAY_MS,
            WINDOW_MS,
            CHECK_INTERVAL_MS
        );

        assertThat(recommendation, equalTo(new Recommendation(5 * MINUTE_MS, false)));
    }

    public void testMeasurementWithoutRiseShouldUseTheStrictBound() {
        Result measured = new Result(OptionalLong.empty(), false);

        Recommendation recommendation = QueryDelayRecommender.fromMeasurement(
            measured,
            strict(),
            List.of(),
            0,
            QUERY_DELAY_MS,
            WINDOW_MS,
            CHECK_INTERVAL_MS
        );

        assertThat(recommendation, equalTo(strict()));
    }

    public void testRiseAtTheEndOfTheYoungRangeShouldUseTheStrictBound() {
        Result measured = new Result(OptionalLong.of(CHECK_INTERVAL_MS), true);

        Recommendation recommendation = QueryDelayRecommender.fromMeasurement(
            measured,
            strict(),
            List.of(),
            0,
            QUERY_DELAY_MS,
            WINDOW_MS,
            CHECK_INTERVAL_MS
        );

        assertThat(recommendation, equalTo(strict()));
    }

    public void testCheckRiseAfterTheMeasuredDelayShouldAddItsStrictBound() {
        // A check saw no rise at 10m, after the measured 4m. The rise at 20m plus the 5m lead of the first chunk gives 24.9m.
        Result measured = new Result(OptionalLong.of(4 * MINUTE_MS), false);

        Recommendation recommendation = fromMeasurement(measured, checkRise(20 * MINUTE_MS, 10 * MINUTE_MS), 5 * MINUTE_MS);

        assertThat(recommendation, equalTo(new Recommendation(30 * MINUTE_MS, false)));
    }

    public void testCheckRiseShouldCountFromTheMeasuredDelayPlusTheRunOffset() {
        long measuredMs = 4 * MINUTE_MS;
        Result measured = new Result(OptionalLong.of(measuredMs), false);
        long offsetMs = QueryDelayMeasurement.RUN_OFFSET_MS;

        Recommendation atBound = fromMeasurement(measured, checkRise(20 * MINUTE_MS, measuredMs + offsetMs), 0);
        Recommendation belowBound = fromMeasurement(measured, checkRise(20 * MINUTE_MS, measuredMs + offsetMs - 1), 0);

        assertThat(atBound, equalTo(new Recommendation(20 * MINUTE_MS, false)));
        assertThat(belowBound, equalTo(new Recommendation(5 * MINUTE_MS, false)));
    }

    public void testCheckRiseWithoutAReadBeforeItShouldNotCount() {
        Result measured = new Result(OptionalLong.of(4 * MINUTE_MS), false);

        Recommendation recommendation = fromMeasurement(measured, checkRise(20 * MINUTE_MS, null), 0);

        assertThat(recommendation, equalTo(new Recommendation(5 * MINUTE_MS, false)));
    }

    public void testMessageWithRecommendation() {
        String message = QueryDelayRecommender.message(12, LATEST_BUCKET, new Recommendation(15 * MINUTE_MS, false), QUERY_DELAY_MS);

        assertThat(
            message,
            equalTo(
                "Datafeed has missed 12 documents due to ingest latency, latest bucket with missing data is [2026-12-22T10:00:00.000Z]. "
                    + "Set query_delay to at least [15m] (currently [1.5m]) or find the cause of the delay."
            )
        );
    }

    public void testMessageAtWindowLimitShouldAskToIncreaseCheckWindow() {
        String message = QueryDelayRecommender.message(12, LATEST_BUCKET, new Recommendation(WINDOW_MS, true), QUERY_DELAY_MS);

        assertThat(
            message,
            equalTo(
                "Datafeed has missed 12 documents due to ingest latency, latest bucket with missing data is [2026-12-22T10:00:00.000Z]. "
                    + "Set query_delay to at least [2h] (currently [1.5m]) or find the cause of the delay. "
                    + "Increase check_window to measure longer delays."
            )
        );
    }

    public void testMessageWithoutRecommendation() {
        String message = QueryDelayRecommender.message(12, LATEST_BUCKET, null, QUERY_DELAY_MS);

        assertThat(
            message,
            equalTo(
                "Datafeed has missed 12 documents due to ingest latency, latest bucket with missing data is [2026-12-22T10:00:00.000Z]. "
                    + "Find the cause of the delay or increase query_delay (currently [1.5m])."
            )
        );
    }

    public void testValueCreepingWithinOneStepShouldNotRewarn() {
        QueryDelayRecommender recommender = new QueryDelayRecommender();
        recommender.warned(recommend(11 * MINUTE_MS), 0);

        assertThat(recommender.isStepUp(recommend(14 * MINUTE_MS), HOUR_MS), is(false));
    }

    public void testStepUpShouldRewarn() {
        QueryDelayRecommender recommender = new QueryDelayRecommender();
        recommender.warned(recommend(11 * MINUTE_MS), 0);

        assertThat(recommender.isStepUp(recommend(16 * MINUTE_MS), HOUR_MS), is(true));
    }

    public void testDropShouldNotRewarn() {
        QueryDelayRecommender recommender = new QueryDelayRecommender();
        recommender.warned(recommend(16 * MINUTE_MS), 0);

        assertThat(recommender.isStepUp(recommend(4 * MINUTE_MS), HOUR_MS), is(false));
        assertThat(recommender.isStepUp(null, HOUR_MS), is(false));
    }

    public void testFirstValueAfterWarningWithoutValueShouldRewarn() {
        QueryDelayRecommender recommender = new QueryDelayRecommender();
        recommender.warned(null, 0);

        assertThat(recommender.isStepUp(recommend(4 * MINUTE_MS), HOUR_MS), is(true));
    }

    public void testLastWarnedValueShouldBeHeldForOneDay() {
        QueryDelayRecommender recommender = new QueryDelayRecommender();
        recommender.warned(recommend(16 * MINUTE_MS), 0);

        assertThat(recommender.isStepUp(recommend(4 * MINUTE_MS), 24 * HOUR_MS - 1), is(false));
        assertThat(recommender.isStepUp(recommend(4 * MINUTE_MS), 24 * HOUR_MS), is(true));
    }

    private static Recommendation fromMeasurement(Result measured, BucketWithMissingData checkRise, long firstChunkLeadMs) {
        return QueryDelayRecommender.fromMeasurement(
            measured,
            strict(),
            List.of(checkRise),
            firstChunkLeadMs,
            QUERY_DELAY_MS,
            WINDOW_MS,
            CHECK_INTERVAL_MS
        );
    }

    private static BucketWithMissingData checkRise(long observedDelayMs, Long delayBeforeRiseMs) {
        return BucketWithMissingData.fromMissingLateAndBucket(1, 1, new Bucket("job", new Date(0), 60), observedDelayMs, delayBeforeRiseMs);
    }

    private static Recommendation strict() {
        return new Recommendation(30 * MINUTE_MS, false);
    }

    private static Recommendation recommend(long observedDelayMs) {
        return QueryDelayRecommender.recommend(List.of(missing(observedDelayMs)), QUERY_DELAY_MS, WINDOW_MS, CHECK_INTERVAL_MS, 0);
    }

    private static BucketWithMissingData missing(Long observedDelayMs) {
        Bucket bucket = new Bucket("job", new Date(0), 60);
        return BucketWithMissingData.fromMissingAndBucket(1, bucket, observedDelayMs);
    }
}
