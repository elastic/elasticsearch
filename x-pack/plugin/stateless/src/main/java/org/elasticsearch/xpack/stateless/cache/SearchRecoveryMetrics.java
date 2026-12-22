/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.telemetry.metric.DoubleHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.Map;

/// Metrics describing how a search shard recovery relates to the cache warming it triggers.
public record SearchRecoveryMetrics(DoubleHistogram waitDurationHistogram, DoubleHistogram warmDurationHistogram) {

    private static final String METRIC_PREFIX = "es.blob_cache_warming.search_recovery.";

    /// How long the recovery waited for warming before it resumed, which is zero if it did not wait. The wait ends with a
    /// [SearchRecoveryWaitOutcome].
    public static final String WAIT_DURATION_METRIC = METRIC_PREFIX + "wait_for_resume_duration.histogram";

    /// How long warming took, irrespective of whether the recovery resumed earlier.
    public static final String WARM_DURATION_METRIC = METRIC_PREFIX + "warm_duration.histogram";

    public static SearchRecoveryMetrics register(MeterRegistry registry) {
        // these use a "double" histogram with the "second" time unit (rather than a "long" histogram with a "millisecond" time unit),
        // because the default bucket limits set by the APM agent for histograms are very low (max is 131072)
        return new SearchRecoveryMetrics(
            registry.registerDoubleHistogram(
                WAIT_DURATION_METRIC,
                "Time search shard recovery waited for blob cache warming before resuming, broken down by "
                    + SearchRecoveryMetricAttributes.METRIC_ATTRIBUTES_DESCRIPTION,
                "s"
            ),
            registry.registerDoubleHistogram(
                WARM_DURATION_METRIC,
                "Time taken for blob cache warming to complete during search shard recovery, broken down by "
                    + SearchRecoveryMetricAttributes.METRIC_ATTRIBUTES_DESCRIPTION,
                "s"
            )
        );
    }

    /// Records a search recovery that waited for warming from `startedMillis` until `endedMillis` (on the thread pool's relative clock)
    /// before it resumed.
    void recordWaitDuration(long startedMillis, long endedMillis, SearchRecoveryMetricAttributes attributes) {
        waitDurationHistogram.record((endedMillis - startedMillis) / 1000.0, attributes.toMap());
    }

    /// Records a search recovery that did not wait for warming, so its wait lasted no time.
    void recordNoWait(Map<String, Object> attributes) {
        waitDurationHistogram.record(0.0, attributes);
    }

    /// Records that warming took `durationSeconds`.
    void recordWarmDuration(double durationSeconds, Map<String, Object> attributes) {
        warmDurationHistogram.record(durationSeconds, attributes);
    }
}
