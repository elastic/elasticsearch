/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.telemetry.metric.DoubleHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.function.LongSupplier;

/// Metrics describing how a search shard recovery relates to the cache warming it triggers.
public class SearchRecoveryMetrics {

    private static final String METRIC_PREFIX = "es.blob_cache_warming.search_recovery.";

    /// How long the recovery waited for warming before it resumed, which is zero if it did not wait. The wait ends with a
    /// [SearchRecoveryWaitOutcome].
    public static final String WAIT_DURATION_METRIC = METRIC_PREFIX + "wait_for_resume_duration.histogram";

    /// How long warming took, irrespective of whether the recovery resumed earlier.
    public static final String WARM_DURATION_METRIC = METRIC_PREFIX + "warm_duration.histogram";

    private final DoubleHistogram waitDurationHistogram;
    private final DoubleHistogram warmDurationHistogram;

    SearchRecoveryMetrics(MeterRegistry registry) {
        // these use a "double" histogram with the "second" time unit (rather than a "long" histogram with a "millisecond" time unit),
        // because the default bucket limits set by the APM agent for histograms are very low (max is 131072)
        this.waitDurationHistogram = registry.registerDoubleHistogram(
            WAIT_DURATION_METRIC,
            "Time search shard recovery waited for blob cache warming before resuming, broken down by "
                + SearchRecoveryMetricAttributes.METRIC_ATTRIBUTES_DESCRIPTION,
            "s"
        );
        this.warmDurationHistogram = registry.registerDoubleHistogram(
            WARM_DURATION_METRIC,
            "Time taken for blob cache warming to complete during search shard recovery, broken down by "
                + SearchRecoveryMetricAttributes.METRIC_ATTRIBUTES_DESCRIPTION,
            "s"
        );
    }

    /// Records a search recovery that did not wait for warming, so its wait lasted no time.
    void recordNoWait(SearchRecoveryMetricAttributes attributes) {
        assert attributes.outcome() == SearchRecoveryWaitOutcome.NO_WAIT;
        waitDurationHistogram.record(0.0, attributes.toMap());
    }

    /// Records a search recovery that waited for warming from `startedMillis` until `endedMillis` (on the thread pool's relative clock)
    /// before it resumed.
    void recordWaitDuration(long startedMillis, long endedMillis, SearchRecoveryMetricAttributes attributes) {
        waitDurationHistogram.record((endedMillis - startedMillis) / 1000.0, attributes.toMap());
    }

    /// Records that warming took from `startedMillis` until `endedMillis` (on the thread pool's relative clock).
    void recordWarmDuration(long startedMillis, long endedMillis, SearchRecoveryMetricAttributes attributes) {
        warmDurationHistogram.record((endedMillis - startedMillis) / 1000.0, attributes.toMap());
    }

    /// Wraps `listener` so that [#WARM_DURATION_METRIC] records how long warming took, from this call until `listener` completes, even
    /// if the recovery resumed earlier on a timeout. The attributes are only known once the recovery wait has ended, which can be after
    /// warming completed, so recording waits for `metricAttributesListener`. The end time is read when `listener` completes.
    ActionListener<Void> recordWarmDurationOnCompletion(
        LongSupplier relativeTimeInMillis,
        SubscribableListener<SearchRecoveryMetricAttributes> metricAttributesListener,
        ActionListener<Void> listener
    ) {
        final long startedMillis = relativeTimeInMillis.getAsLong();
        return ActionListener.runBefore(listener, () -> {
            final long endedMillis = relativeTimeInMillis.getAsLong();
            metricAttributesListener.andThenAccept(attributes -> recordWarmDuration(startedMillis, endedMillis, attributes));
        });
    }
}
