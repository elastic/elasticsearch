/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.core.Nullable;

/**
 * When the delayed data check reads the datafeed source. Spans shorter than {@link #AGE_LADDER_MIN_BUCKET_SPAN_MS} get a full window
 * check every {@link #checkInterval}. Longer spans read, after each realtime run, only the buckets whose age crossed a step of the
 * age ladder. A ladder read costs one query, so at short spans the fixed cost per query makes it more expensive than a full check.
 */
public final class DelayedDataCheckSchedule {

    /** The shortest bucket span that uses the age ladder. */
    static final long AGE_LADDER_MIN_BUCKET_SPAN_MS = 3_600_000L;

    /** A time range {@code [startMs, endMs)} of whole buckets to read. */
    public record ReadRange(long startMs, long endMs) {}

    private DelayedDataCheckSchedule() {}

    /**
     * Returns the time between two full window checks: {@code min(maxIntervalMs, windowMs - frequencyMs)}, or 0 to check after every
     * realtime run. A bucket must not leave the window between two checks, and the realtime search reads up to one frequency later
     * than the check, so the interval leaves one frequency of the window.
     */
    public static long checkInterval(long maxIntervalMs, long windowMs, long frequencyMs) {
        return Math.max(0L, Math.min(maxIntervalMs, windowMs - frequencyMs));
    }

    /** Returns whether a job with this bucket span reads the age ladder instead of the full window. */
    public static boolean usesAgeLadder(long bucketSpanMs) {
        return bucketSpanMs >= AGE_LADDER_MIN_BUCKET_SPAN_MS;
    }

    /**
     * Returns the one range that covers every bucket in {@code [windowStartMs, windowEndMs)} whose age crossed a step
     * {@code frequencyMs * 2^k} after {@code previousRunMs} and up to {@code nowMs}, or {@code null} if no age crossed a step.
     * The age of a bucket is the time since its end.
     */
    @Nullable
    public static ReadRange ageLadderRange(
        long previousRunMs,
        long nowMs,
        long windowStartMs,
        long windowEndMs,
        long bucketSpanMs,
        long frequencyMs
    ) {
        assert bucketSpanMs > 0 && frequencyMs > 0 : "bucket span and frequency must be positive";
        long firstMs = -1;
        long lastEndMs = -1;
        for (long bucketStartMs = windowStartMs; bucketStartMs < windowEndMs; bucketStartMs += bucketSpanMs) {
            long bucketEndMs = bucketStartMs + bucketSpanMs;
            if (crossedStep(previousRunMs - bucketEndMs, nowMs - bucketEndMs, frequencyMs)) {
                if (firstMs < 0) {
                    firstMs = bucketStartMs;
                }
                lastEndMs = bucketEndMs;
            }
        }
        return firstMs < 0 ? null : new ReadRange(firstMs, lastEndMs);
    }

    /** Returns whether a step {@code frequencyMs * 2^k} lies in {@code (ageBeforeMs, ageNowMs]}. */
    private static boolean crossedStep(long ageBeforeMs, long ageNowMs, long frequencyMs) {
        long step = frequencyMs;
        while (step <= ageBeforeMs) {
            step *= 2;
        }
        return step <= ageNowMs;
    }
}
