/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataDetectorFactory.BucketWithMissingData;

import java.util.List;
import java.util.Objects;

/**
 * Recommends a {@code query_delay} from the delays that the delayed data check observed, and decides when a higher
 * recommendation must be written to the audit log again.
 * <p>
 * The strict bound is the largest delay from a bucket end to the check that last saw the bucket's count rise. The check that
 * sees a rise is the first time the late documents are known to be searchable, so this value is always enough for the documents
 * seen so far. The current check time is not used: it grows at every check for the same loss. A {@link QueryDelayMeasurement}
 * gives a closer value.
 */
public class QueryDelayRecommender {

    static final long REWARN_BASELINE_TTL_MS = TimeValue.timeValueHours(24).millis();

    private static final long MINUTE_MS = TimeValue.timeValueMinutes(1).millis();
    private static final long HOUR_MS = TimeValue.timeValueHours(1).millis();
    private static final long DAY_MS = TimeValue.timeValueDays(1).millis();
    private static final long[] STEPS_MS = {
        MINUTE_MS,
        2 * MINUTE_MS,
        3 * MINUTE_MS,
        5 * MINUTE_MS,
        10 * MINUTE_MS,
        15 * MINUTE_MS,
        20 * MINUTE_MS,
        30 * MINUTE_MS,
        45 * MINUTE_MS,
        HOUR_MS,
        90 * MINUTE_MS,
        2 * HOUR_MS,
        3 * HOUR_MS,
        4 * HOUR_MS,
        6 * HOUR_MS,
        8 * HOUR_MS,
        12 * HOUR_MS,
        DAY_MS };

    /**
     * A recommended query delay.
     * @param queryDelayMs the recommended query delay, a value from the step list
     * @param atWindowLimit {@code true} if the observed delay reached the check window, so the real delay can be longer
     */
    public record Recommendation(long queryDelayMs, boolean atWindowLimit) {}

    @Nullable
    private Long lastWarnedQueryDelayMs;
    private long lastWarnedTimeMs;

    /**
     * Returns the strict bound for the given buckets with missing data, or {@code null} if no bucket has an observed delay.
     * @param firstChunkLeadMs how long before the bucket end the datafeed searches the first chunk of a bucket
     */
    @Nullable
    public static Recommendation recommend(
        List<BucketWithMissingData> missingData,
        long queryDelayMs,
        long windowMs,
        long checkIntervalMs,
        long firstChunkLeadMs
    ) {
        long maxDelayMs = missingData.stream()
            // A gap that is not late does not say anything about the delay.
            .filter(bucket -> bucket.getLateDocumentCount() > 0)
            .map(BucketWithMissingData::getObservedDelayMs)
            .filter(Objects::nonNull)
            .mapToLong(Long::longValue)
            .max()
            .orElse(-1);
        if (maxDelayMs < 0) {
            return null;
        }
        // A rise in a bucket can come from its first chunk, which the datafeed searched before the bucket end.
        return recommend(maxDelayMs + firstChunkLeadMs, queryDelayMs, windowMs, checkIntervalMs);
    }

    /**
     * Returns the value of a measurement. Without a measured rise, or with a rise at the end of the young range, the measured delay
     * can be too short, so the strict bound applies.
     * @param missingData the buckets of the last check. Their rises count when they came later than the measured delay.
     */
    @Nullable
    public static Recommendation fromMeasurement(
        QueryDelayMeasurement.Result measured,
        @Nullable Recommendation strictBound,
        List<BucketWithMissingData> missingData,
        long firstChunkLeadMs,
        long queryDelayMs,
        long windowMs,
        long checkIntervalMs
    ) {
        if (measured.riseAgeMs().isEmpty() || measured.reachedYoungRangeEnd()) {
            return strictBound;
        }
        long measuredMs = measured.riseAgeMs().getAsLong();
        long delayMs = measuredMs;
        for (BucketWithMissingData bucket : missingData) {
            Long beforeRiseMs = bucket.getDelayBeforeRiseMs();
            // A check that saw no rise at an age above the measured value means that the young reads missed these documents.
            if (bucket.getLateDocumentCount() > 0
                && beforeRiseMs != null
                && beforeRiseMs - QueryDelayMeasurement.RUN_OFFSET_MS >= measuredMs) {
                delayMs = Math.max(delayMs, bucket.getObservedDelayMs() - QueryDelayMeasurement.RUN_OFFSET_MS + firstChunkLeadMs);
            }
        }
        return recommend(delayMs, queryDelayMs, windowMs, checkIntervalMs);
    }

    private static Recommendation recommend(long delayMs, long queryDelayMs, long windowMs, long checkIntervalMs) {
        if (delayMs >= windowMs - checkIntervalMs) {
            return new Recommendation(windowMs, true);
        }
        return new Recommendation(snapUp(Math.max(delayMs, queryDelayMs + MINUTE_MS)), false);
    }

    /**
     * Rounds up to the next step: 1, 2, 3, 5, 10, 15, 20, 30, 45 minutes, 1, 1.5, 2, 3, 4, 6, 8, 12 hours, then whole days.
     */
    static long snapUp(long delayMs) {
        for (long step : STEPS_MS) {
            if (delayMs <= step) {
                return step;
            }
        }
        return ((delayMs + DAY_MS - 1) / DAY_MS) * DAY_MS;
    }

    /**
     * Returns the missing data message. Without a recommendation the message asks to find the cause of the delay.
     */
    public static String message(
        long missingDocumentCount,
        String latestBucketWithMissingData,
        @Nullable Recommendation recommendation,
        long queryDelayMs
    ) {
        String currentQueryDelay = TimeValue.timeValueMillis(queryDelayMs).toString();
        if (recommendation == null) {
            return Messages.getMessage(
                Messages.JOB_AUDIT_DATAFEED_MISSING_DATA_NO_RECOMMENDATION,
                missingDocumentCount,
                latestBucketWithMissingData,
                currentQueryDelay
            );
        }
        String msg = Messages.getMessage(
            Messages.JOB_AUDIT_DATAFEED_MISSING_DATA,
            missingDocumentCount,
            latestBucketWithMissingData,
            TimeValue.timeValueMillis(recommendation.queryDelayMs()).toString(),
            currentQueryDelay
        );
        return recommendation.atWindowLimit() ? msg + " " + Messages.JOB_AUDIT_DATAFEED_MISSING_DATA_INCREASE_CHECK_WINDOW : msg;
    }

    /**
     * Returns {@code true} if the recommendation is a step above the last warned value. The last warned value is held for 24 hours.
     * A lower or equal value never counts as a step up.
     */
    public boolean isStepUp(@Nullable Recommendation recommendation, long nowMs) {
        if (recommendation == null) {
            return false;
        }
        if (lastWarnedQueryDelayMs == null || nowMs - lastWarnedTimeMs >= REWARN_BASELINE_TTL_MS) {
            return true;
        }
        return recommendation.queryDelayMs() > lastWarnedQueryDelayMs;
    }

    /**
     * Records that a warning with the given recommendation was written. A warning without a value keeps the last warned value.
     */
    public void warned(@Nullable Recommendation recommendation, long nowMs) {
        if (recommendation != null) {
            lastWarnedQueryDelayMs = recommendation.queryDelayMs();
            lastWarnedTimeMs = nowMs;
        }
    }
}
