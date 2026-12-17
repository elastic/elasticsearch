/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery.metering;

import org.elasticsearch.telemetry.metric.DoubleHistogram;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.xpack.stateless.recovery.RelocationSourceMetrics;

import java.util.Map;

/// Collects timing histograms for the primary shard relocation protocol in stateless deployments.
///
/// Tracks the duration of each phase on both the relocation source (initial flush, permit acquisition,
/// second flush, handoff) and the relocation target (pre-recovery, indexing shard state read, engine open),
/// as well as how long the source waited for the target's prewarm response.
/// Registered only on index nodes; search nodes do not participate in primary relocation.
public class StatelessPrimaryRelocationMetricsCollector {

    // The total relocation duration is already covered by es.recovery.shard.total.time (target-side recovery timer);
    // these phases break it down further.
    public static final String RELOCATION_INITIAL_FLUSH_TIME_METRIC_IN_SECONDS = "es.recovery.shard.primary.relocation.initial_flush.time";
    public static final String RELOCATION_ACQUIRE_PERMITS_TIME_METRIC_IN_SECONDS =
        "es.recovery.shard.primary.relocation.acquire_permits.time";
    public static final String RELOCATION_SECOND_FLUSH_TIME_METRIC_IN_SECONDS = "es.recovery.shard.primary.relocation.second_flush.time";
    // The second flush above spans the flush and the wait for its upload; these isolate the flush itself and its local-file closes.
    public static final String RELOCATION_FINAL_FLUSH_ONLY_TIME_METRIC_IN_SECONDS =
        "es.recovery.shard.primary.relocation.final_flush_only.time";
    public static final String RELOCATION_FINAL_FLUSH_LOCAL_FILE_CLOSE_TIME_METRIC_IN_SECONDS =
        "es.recovery.shard.primary.relocation.final_flush.local_file_close.time";
    public static final String RELOCATION_FINAL_FLUSH_LOCAL_FILE_CLOSE_COUNT_METRIC =
        "es.recovery.shard.primary.relocation.final_flush.local_file_close.count";
    public static final String RELOCATION_HANDOFF_TIME_METRIC_IN_SECONDS = "es.recovery.shard.primary.relocation.handoff.time";
    public static final String RELOCATION_INDEXING_BLOCKED_TIME_METRIC_IN_SECONDS =
        "es.recovery.shard.primary.relocation.indexing_blocked.time";
    public static final String RELOCATION_TARGET_PRE_RECOVERY_TIME_METRIC_IN_SECONDS =
        "es.recovery.shard.primary.relocation.target.pre_recovery.time";
    public static final String RELOCATION_TARGET_READ_INDEXING_SHARD_STATE_TIME_METRIC_IN_SECONDS =
        "es.recovery.shard.primary.relocation.target.read_indexing_shard_state.time";
    public static final String RELOCATION_TARGET_OPEN_ENGINE_TIME_METRIC_IN_SECONDS =
        "es.recovery.shard.primary.relocation.target.open_engine.time";
    public static final String RELOCATION_SOURCE_PREWARM_WAIT_TIME_METRIC_IN_SECONDS =
        "es.recovery.shard.primary.relocation.source.prewarm_wait.time";
    public static final String PREWARM_WAIT_OUTCOME_ATTRIBUTE_KEY = "es_prewarm_wait_outcome";

    /** captures the outcome of the target's prewarm response */
    public enum PrewarmWaitOutcome {
        /** target replied successfully before the timeout */
        COMPLETED("completed"),
        /** the timeout expired on the source before the target replied */
        TIMED_OUT("timed_out"),
        /** the target replied with a failure */
        FAILED("failed"),
        /** no prewarm was sent to the target */
        NOT_SENT("not_sent");

        private final String attributeValue;

        PrewarmWaitOutcome(String attributeValue) {
            this.attributeValue = attributeValue;
        }

        public String attributeValue() {
            return attributeValue;
        }
    }

    public static final StatelessPrimaryRelocationMetricsCollector NOOP = new StatelessPrimaryRelocationMetricsCollector(
        MeterRegistry.NOOP
    );

    private final DoubleHistogram relocationInitialFlushDurationMetric;
    private final DoubleHistogram relocationAcquirePermitsDurationMetric;
    private final DoubleHistogram relocationSecondFlushDurationMetric;
    private final DoubleHistogram relocationHandoffDurationMetric;
    private final DoubleHistogram relocationIndexingBlockedDurationMetric;
    private final DoubleHistogram relocationTargetPreRecoveryDurationMetric;
    private final DoubleHistogram relocationTargetReadIndexingShardStateDurationMetric;
    private final DoubleHistogram relocationTargetOpenEngineDurationMetric;
    private final DoubleHistogram relocationPrewarmWaitDurationMetric;
    private final DoubleHistogram relocationFinalFlushOnlyDurationMetric;
    private final DoubleHistogram relocationFinalFlushLocalFileCloseDurationMetric;
    private final LongHistogram relocationFinalFlushLocalFileCloseCountMetric;

    public StatelessPrimaryRelocationMetricsCollector(MeterRegistry meterRegistry) {
        relocationFinalFlushOnlyDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_FINAL_FLUSH_ONLY_TIME_METRIC_IN_SECONDS,
            "Time spent in the flush after acquiring permits, without the wait for its upload, measured on the source",
            "seconds"
        );
        relocationFinalFlushLocalFileCloseDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_FINAL_FLUSH_LOCAL_FILE_CLOSE_TIME_METRIC_IN_SECONDS,
            "Time the shard spent closing local index inputs (shared-arena close handshakes) during the flush after acquiring permits",
            "seconds"
        );
        relocationFinalFlushLocalFileCloseCountMetric = meterRegistry.registerLongHistogram(
            RELOCATION_FINAL_FLUSH_LOCAL_FILE_CLOSE_COUNT_METRIC,
            "Number of local index inputs the shard closed during the flush after acquiring permits",
            "count"
        );
        relocationInitialFlushDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_INITIAL_FLUSH_TIME_METRIC_IN_SECONDS,
            "Time spent in the initial flush before acquiring all primary operation permits, measured on the source",
            "seconds"
        );
        relocationAcquirePermitsDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_ACQUIRE_PERMITS_TIME_METRIC_IN_SECONDS,
            "Time spent acquiring all primary operation permits during relocation, measured on the source",
            "seconds"
        );
        relocationSecondFlushDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_SECOND_FLUSH_TIME_METRIC_IN_SECONDS,
            "Time spent in the second flush after acquiring permits, measured on the source",
            "seconds"
        );
        relocationHandoffDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_HANDOFF_TIME_METRIC_IN_SECONDS,
            "Round-trip duration of the primary relocation handoff context phase, measured on the source",
            "seconds"
        );
        relocationIndexingBlockedDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_INDEXING_BLOCKED_TIME_METRIC_IN_SECONDS,
            "Time during which indexing is blocked during relocation (acquiring permits, second flush and handoff), "
                + "measured on the source",
            "seconds"
        );
        relocationTargetPreRecoveryDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_TARGET_PRE_RECOVERY_TIME_METRIC_IN_SECONDS,
            "Time spent in IndexShard#preRecovery during primary relocation handoff on the target",
            "seconds"
        );
        relocationTargetReadIndexingShardStateDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_TARGET_READ_INDEXING_SHARD_STATE_TIME_METRIC_IN_SECONDS,
            "Time spent in ObjectStoreService#readIndexingShardState (BCC chain walk) during primary relocation handoff on the target",
            "seconds"
        );
        relocationTargetOpenEngineDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_TARGET_OPEN_ENGINE_TIME_METRIC_IN_SECONDS,
            "Time spent opening the engine (and activating with primary context) during primary relocation handoff on the target",
            "seconds"
        );
        relocationPrewarmWaitDurationMetric = meterRegistry.registerDoubleHistogram(
            RELOCATION_SOURCE_PREWARM_WAIT_TIME_METRIC_IN_SECONDS,
            "Time spent waiting for the target's response, broken down by [" + PREWARM_WAIT_OUTCOME_ATTRIBUTE_KEY + "]",
            "seconds"
        );
    }

    public void recordRelocationSourceMetrics(RelocationSourceMetrics metrics) {
        relocationInitialFlushDurationMetric.record(metrics.initialFlushDurationInMillis() / 1000.0);
        relocationAcquirePermitsDurationMetric.record(metrics.acquirePermitsDurationInMillis() / 1000.0);
        relocationSecondFlushDurationMetric.record(metrics.secondFlushDurationInMillis() / 1000.0);
        relocationHandoffDurationMetric.record(metrics.handoffDurationInMillis() / 1000.0);
        relocationIndexingBlockedDurationMetric.record(metrics.indexingBlockedDurationInMillis() / 1000.0);
    }

    /// Records the flush after acquiring permits on its own: its duration and the local-file closes it did.
    public void recordRelocationSourceFinalFlush(long durationInMillis, long localFileCloseCount, long localFileCloseNanos) {
        relocationFinalFlushOnlyDurationMetric.record(durationInMillis / 1000.0);
        relocationFinalFlushLocalFileCloseDurationMetric.record(localFileCloseNanos / 1_000_000_000.0);
        relocationFinalFlushLocalFileCloseCountMetric.record(localFileCloseCount);
    }

    public void recordRelocationTargetPreRecoveryDuration(long durationInMillis) {
        relocationTargetPreRecoveryDurationMetric.record(durationInMillis / 1000.0);
    }

    public void recordRelocationTargetReadIndexingShardStateDuration(long durationInMillis) {
        relocationTargetReadIndexingShardStateDurationMetric.record(durationInMillis / 1000.0);
    }

    public void recordRelocationTargetOpenEngineDuration(long durationInMillis) {
        relocationTargetOpenEngineDurationMetric.record(durationInMillis / 1000.0);
    }

    public void recordRelocationSourcePrewarmWait(long durationInMillis, PrewarmWaitOutcome outcome) {
        relocationPrewarmWaitDurationMetric.record(
            durationInMillis / 1000.0,
            Map.of(PREWARM_WAIT_OUTCOME_ATTRIBUTE_KEY, outcome.attributeValue())
        );
    }
}
