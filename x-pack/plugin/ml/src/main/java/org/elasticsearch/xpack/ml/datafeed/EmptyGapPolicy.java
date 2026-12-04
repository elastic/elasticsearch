/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.utils.Intervals;

/**
 * Decides when the empty stretch between two records is long enough that autodetect must not write one empty bucket result per bucket
 * span across it. {@link DatafeedJob} skips such a gap with flushes, and the ES|QL extractor splits its response at it so the skip can
 * run between the two records. Both ask this class, so the split and the skip cannot disagree.
 */
public final class EmptyGapPolicy {

    // Bounds the empty bucket results one advance flush writes into a single refresh window of the results index.
    // A larger flood can exhaust the heap of the shard.
    public static final long MAX_EMPTY_BUCKETS_TO_MATERIALISE = 10_000;

    private EmptyGapPolicy() {}

    /** The job's latency in milliseconds, 0 when it has none. */
    public static long latencyMs(AnalysisConfig analysisConfig) {
        TimeValue latency = analysisConfig.getLatency();
        return latency == null ? 0 : latency.millis();
    }

    /** The end of the bucket that holds the record. */
    public static long bucketEndMs(long recordTimeMs, long bucketSpanMs) {
        return Intervals.alignToCeil(recordTimeMs + 1, bucketSpanMs);
    }

    /**
     * Where the empty gap after a record starts: the end of the bucket holding the record plus the latency, because autodetect
     * finalizes that bucket only then.
     */
    public static long gapStartMs(long recordTimeMs, long bucketSpanMs, long latencyMs) {
        return bucketEndMs(recordTimeMs, bucketSpanMs) + latencyMs;
    }

    /** True when the gap from {@code gapStartMs} to {@code timeMs} holds more buckets than may be written. */
    public static boolean exceedsLimit(long gapStartMs, long timeMs, long bucketSpanMs) {
        return (Intervals.alignToFloor(timeMs, bucketSpanMs) - gapStartMs) / bucketSpanMs > MAX_EMPTY_BUCKETS_TO_MATERIALISE;
    }

    /** True when {@code nextRecordMs} follows {@code previousRecordMs} after a gap that {@link DatafeedJob} skips. */
    public static boolean isLongGapBetweenRecords(long previousRecordMs, long nextRecordMs, long bucketSpanMs, long latencyMs) {
        return exceedsLimit(gapStartMs(previousRecordMs, bucketSpanMs, latencyMs), nextRecordMs, bucketSpanMs);
    }
}
