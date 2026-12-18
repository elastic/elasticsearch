/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.ThreadedActionListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.telemetry.metric.DoubleHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeout.TimeoutContext;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;

import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.SEARCH_RECOVERY_WAIT_DURATION_METRIC;
import static org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY;

/// Owns the waits of search shard recoveries on cache warming: the registry of the shards that are waiting, the timeout task that
/// re-evaluates a wait, and the metrics and log lines that describe how each wait ended.
///
/// It knows nothing about how warming is done: [SharedBlobCacheWarmingService] decides what to warm, and this class decides when
/// the recovery stops waiting for it. It is kept apart so that the wait, which only needs the thread pool, the timeout calculation and
/// the metrics, can be read and tested without the warming machinery.
final class SearchRecoveryWarmingWaitService {

    // Deliberately the logger of SharedBlobCacheWarmingService, which logged these lines before this class was extracted, so that the log
    // category, and any logger level that was set for it, stay the same.
    private static final Logger logger = LogManager.getLogger(SharedBlobCacheWarmingService.class);

    static final String SEARCH_RECOVERY_WARM_DURATION_METRIC = "es.blob_cache_warming.search_recovery.warm_duration.histogram";
    static final String SEARCH_RECOVERY_TIMEOUT_CONTEXT_ATTRIBUTE_KEY = "es_search_recovery_timeout_context";
    static final String SEARCH_RECOVERY_SHARD_SIZE_ATTRIBUTE_KEY = "es_shard_size";
    static final String SEARCH_RECOVERY_LOG_FIELD_PREFIX = "elasticsearch.search_recovery.";
    private static final String SEARCH_RECOVERY_METRIC_ATTRIBUTES_DESCRIPTION = "the ["
        + SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY
        + "] wait outcome, the ["
        + SEARCH_RECOVERY_TIMEOUT_CONTEXT_ATTRIBUTE_KEY
        + "] timeout context and the ["
        + SEARCH_RECOVERY_SHARD_SIZE_ATTRIBUTE_KEY
        + "] shard data set size bucket";

    private final ThreadPool threadPool;
    private final SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService;
    private final long nodeStartRelativeMillis;
    private final DoubleHistogram searchRecoveryWarmDurationMetric;
    private final DoubleHistogram searchRecoveryWaitDurationMetric;

    /// Shards whose search recovery is currently blocked waiting for warming (see [#startRecoveryWait]), with the way to end that wait,
    /// which closing the shard ([#onShardClosing]) or a request to cancel its recovery ([#onRecoveryCancellationRequested]) uses.
    // package-private for tests
    final ConcurrentMap<IndexShard, Consumer<SearchRecoveryWaitOutcome>> shardsAwaitingRecoveryWarming = ConcurrentCollections
        .newConcurrentMap();

    SearchRecoveryWarmingWaitService(
        ThreadPool threadPool,
        MeterRegistry meterRegistry,
        SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
    ) {
        this.threadPool = threadPool;
        this.searchRecoveryTimeoutCalculationService = searchRecoveryTimeoutCalculationService;
        // JvmInfo reports the JVM start as absolute time, while uptimes are measured on the relative clock, which has an arbitrary origin
        final long jvmAgeMillis = Math.max(0L, threadPool.absoluteTimeInMillis() - JvmInfo.jvmInfo().getStartTime());
        this.nodeStartRelativeMillis = threadPool.relativeTimeInMillis() - jvmAgeMillis;
        // these use a "double" histogram with the "second" time unit (rather than a "long" histogram with a "millisecond" time unit),
        // because the default bucket limits set by the APM agent for histograms are very low (max is 131072)
        this.searchRecoveryWarmDurationMetric = meterRegistry.registerDoubleHistogram(
            SEARCH_RECOVERY_WARM_DURATION_METRIC,
            "Time taken for blob cache warming to complete during search shard recovery, broken down by "
                + SEARCH_RECOVERY_METRIC_ATTRIBUTES_DESCRIPTION,
            "s"
        );
        this.searchRecoveryWaitDurationMetric = meterRegistry.registerDoubleHistogram(
            SEARCH_RECOVERY_WAIT_DURATION_METRIC,
            "Time search shard recovery waited for blob cache warming before resuming, broken down by "
                + SEARCH_RECOVERY_METRIC_ATTRIBUTES_DESCRIPTION,
            "s"
        );
    }

    /// Starts the wait of the search recovery of `shard` on warming, and returns the listener that warming completes, as
    /// described for [SharedBlobCacheWarmingService#searchRecoveryWarmingListener]. In addition to what that method does,
    /// `metricAttributesListener` is completed with the metric attributes of the wait once it has ended.
    ActionListener<Void> startRecoveryWait(
        SearchRecoveryTimeout initialPlan,
        Supplier<ClusterState> clusterStateSupplier,
        IndexShard shard,
        BlobStoreCacheDirectory directory,
        long bytesToWarm,
        String shardSizeBucket,
        ActionListener<Map<String, Object>> metricAttributesListener,
        AtomicBoolean recoveryCancelled,
        ActionListener<Void> resumeRecoveryListener
    ) {
        assert initialPlan.awaitWarming();
        final long startedMillis = threadPool.relativeTimeInMillis();
        final long bytesWarmedAtStart = directory.totalBytesWarmedFromObjectStore();
        // The first of the events to complete `recoveryWait` decides the recorded outcome and metric attributes. The others are
        // discarded. Events:
        // - timeout: the scheduled task (possibly re-evaluated) completes it with TIMEOUT
        // - warming completing or failing (the listener passed to warmSearchCacheAndTimeIt): completes it with WARMING_COMPLETE
        // - shard closing (onShardClosing, or SearchRecoveryWaitOutcome#forShardLifecycle below if the shard closed before this wait was
        // registered): completes it with SHARD_CLOSED
        // - recovery cancellation requested (onRecoveryCancellationRequested, or SearchRecoveryWaitOutcome#forShardLifecycle below if it
        // was requested before this wait was registered): completes it with RECOVERY_CANCELLED
        final SubscribableListener<SearchRecoveryWaitResult> recoveryWait = new SubscribableListener<>();

        final var timeoutTask = new ReevaluatingTimeoutTask(
            clusterStateSupplier,
            shard,
            bytesToWarm,
            () -> directory.totalBytesWarmedFromObjectStore() - bytesWarmedAtStart,
            startedMillis,
            shardSizeBucket,
            initialPlan,
            recoveryWait
        );

        // Registered before the caller enqueues any warming, and deregistered however the wait ends. The registration carries the way to
        // end the wait, so that something other than the timeout or the warming (see [#onShardClosing]) completes it with the wait's
        // metric attributes filled in.
        final Consumer<SearchRecoveryWaitOutcome> endWait = outcome -> recoveryWait.onResponse(timeoutTask.waitResult(outcome, null));
        shardsAwaitingRecoveryWarming.put(shard, endWait);
        recoveryWait.addListener(ActionListener.running(() -> shardsAwaitingRecoveryWarming.remove(shard, endWait)));
        recoveryWait.addListener(metricAttributesListener.map(result -> result.metricAttributes().toMap()));
        recoveryWait.addListener(ActionListener.wrap(result -> {
            if (result.metricAttributes().outcome() == SearchRecoveryWaitOutcome.RECOVERY_CANCELLED) {
                recoveryCancelled.set(true);
            }
        }, e -> {
            assert false : e; // the wait is only ever completed with a result: a warming failure travels inside it
        }));

        timeoutTask.scheduleNextTimeoutReevaluation(initialPlan);

        final ActionListener<Void> resumeRecoveryByForkingToGeneric = new ThreadedActionListener<>(
            threadPool.generic(),
            resumeRecoveryListener
        );

        final ActionListener<SearchRecoveryWaitResult> recordOutcomeThenForkResumeToGeneric = resumeRecoveryByForkingToGeneric
            .delegateFailureAndWrap((delegate, result) -> {
                final var metricAttributes = result.metricAttributes();
                final var outcome = metricAttributes.outcome();
                assert outcome != SearchRecoveryWaitOutcome.NO_WAIT : "NO_WAIT is not recorded by a recovery wait";
                if (outcome.isTimeout()) {
                    final long dataSetSizeInBytes = directory.estimateDataSetSizeInBytes();
                    final long bytesWarmed = directory.totalBytesWarmedFromObjectStore() - bytesWarmedAtStart;
                    final String contextDescription = metricAttributes.timeoutContext().description();
                    // Note that bytesWarmed covers every object store warm on this directory, including the header/footer regions that
                    // are not part of the offline warming targets counted by bytesToWarm, so the two are not a ratio.
                    final long nowMillis = threadPool.relativeTimeInMillis();
                    final TimeValue totalWait = TimeValue.timeValueMillis(nowMillis - startedMillis);
                    final int otherShardsAwaitingWarming = shardsAwaitingRecoveryWarming.size();
                    final TimeValue nodeUptime = TimeValue.timeValueMillis(nowMillis - nodeStartRelativeMillis);
                    logger.warn(
                        new ESLogMessage(
                            "Search shard recovery cache warming timed out after [{}] ({}) for {}, "
                                + "shard data set size [{}], bytes to warm [{}], bytes warmed [{}], "
                                + "[{}] other shards awaiting warming, node uptime [{}]",
                            totalWait,
                            contextDescription,
                            shard.shardId(),
                            ByteSizeValue.ofBytes(dataSetSizeInBytes),
                            ByteSizeValue.ofBytes(bytesToWarm),
                            ByteSizeValue.ofBytes(bytesWarmed),
                            otherShardsAwaitingWarming,
                            nodeUptime
                        ).field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "shard", shard.shardId().toString())
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "warming_wait_millis", totalWait.millis())
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "warming_timeout_context", contextDescription)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "data_set_size_bytes", dataSetSizeInBytes)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "bytes_to_warm", bytesToWarm)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "bytes_warmed", bytesWarmed)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "other_shards_awaiting_warming", otherShardsAwaitingWarming)
                            .field(SEARCH_RECOVERY_LOG_FIELD_PREFIX + "node_uptime_millis", nodeUptime.millis())
                    );
                }
                if (outcome == SearchRecoveryWaitOutcome.SHARD_CLOSED || outcome == SearchRecoveryWaitOutcome.RECOVERY_CANCELLED) {
                    logger.debug("Search shard recovery cache warming wait for {} ended early: [{}]", shard.shardId(), outcome);
                }
                recordSearchRecoveryWaitDuration(startedMillis, metricAttributes);
                if (result.warmingFailure() == null) {
                    delegate.onResponse(null);
                } else {
                    delegate.onFailure(result.warmingFailure());
                }
            });

        // Best-effort inline cleanup on every completion path; the result is intentionally ignored. If the timeout won, the task has
        // already fired and cancel() is a no-op; if warming won or failed, the latest task is still pending and cancel() stops it.
        // The outcome is already decided by SubscribableListener regardless, so a redundant or too-late cancel is harmless.
        recoveryWait.addListener(ActionListener.runBefore(recordOutcomeThenForkResumeToGeneric, timeoutTask::cancel));

        // {@link #onShardClosing} and {@link #onRecoveryCancellationRequested} miss a wait registered after they ran. The shard is CLOSED
        // before the first is called, and the cancellation flag is set before the second is, so checking the shard after registering means
        // either this check or the hook ends the wait. Done after subscribing so the outcome is recorded.
        final var lifecycleOutcome = SearchRecoveryWaitOutcome.forShardLifecycle(shard);
        if (lifecycleOutcome != null) {
            logger.debug(
                "{} ending the wait on search recovery warming, the shard closed "
                    + "or its recovery was cancelled before the wait started: [{}]",
                shard.shardId(),
                lifecycleOutcome
            );
            endWait.accept(lifecycleOutcome);
            return ActionListener.noop();
        }

        // warming finishing completes the wait with WARMING_COMPLETE, unless something else did first; a warming failure that beats the
        // timeout counts as WARMING_COMPLETE too, since the warming side ended the wait first, and propagates after the wait metric is
        // recorded.
        return new ActionListener<>() {
            @Override
            public void onResponse(Void ignored) {
                recoveryWait.onResponse(timeoutTask.waitResult(SearchRecoveryWaitOutcome.WARMING_COMPLETE, null));
            }

            @Override
            public void onFailure(Exception e) {
                recoveryWait.onResponse(timeoutTask.waitResult(SearchRecoveryWaitOutcome.WARMING_COMPLETE, e));
            }
        };
    }

    /// Ends the wait of the shard's search recovery on warming, if it is waiting, because the shard is closing. The recovery holds the
    /// shard lock for as long as it waits. Warming does not need the store, so it carries on in the background.
    ///
    /// Must be called once the shard is `CLOSED`, so that the resumed recovery fails.
    ///
    /// @param shard the shard that is closing
    void onShardClosing(IndexShard shard) {
        endRecoveryWait(shard, SearchRecoveryWaitOutcome.SHARD_CLOSED);
    }

    /// Ends the wait of the shard's search recovery on warming, if it is waiting, because cancellation of its recovery was requested.
    /// Without this the recovery, and the shard lock it holds, would only stop once the wait timed out.
    ///
    /// @param shard the shard whose recovery cancellation was requested
    void onRecoveryCancellationRequested(IndexShard shard) {
        endRecoveryWait(shard, SearchRecoveryWaitOutcome.RECOVERY_CANCELLED);
    }

    private void endRecoveryWait(IndexShard shard, SearchRecoveryWaitOutcome outcome) {
        final var endWait = shardsAwaitingRecoveryWarming.get(shard);
        if (endWait != null) {
            logger.debug("{} ending the wait on search recovery warming: [{}]", shard.shardId(), outcome);
            endWait.accept(outcome);
        }
    }

    /// The metric attributes of a search recovery that does not wait for warming.
    Map<String, Object> noWaitAttributes(TimeoutContext timeoutContext, String shardSizeBucket) {
        return new SearchRecoveryMetricAttributes(SearchRecoveryWaitOutcome.NO_WAIT, timeoutContext, shardSizeBucket).toMap();
    }

    /// Records [#searchRecoveryWaitDurationMetric] for a search recovery that did not wait for warming, so its wait lasted no time.
    void recordNoWait(Map<String, Object> metricAttributes) {
        searchRecoveryWaitDurationMetric.record(0.0, metricAttributes);
    }

    /// Wraps `listener` (the one passed to [SharedBlobCacheWarmingService#warmSearchCacheAndTimeIt]) so that
    /// [#searchRecoveryWarmDurationMetric] records how long warming took, measured from this call (warming starts right after it),
    /// irrespective of whether recovery itself resumed earlier due to a timeout. Recording waits for `attrs`, because the timeout
    /// may still win the recovery wait after warming completed.
    ActionListener<Void> recordWarmDurationOnCompletion(SubscribableListener<Map<String, Object>> attrs, ActionListener<Void> listener) {
        final long startedMillis = threadPool.relativeTimeInMillis();
        return ActionListener.runBefore(listener, () -> {
            final double durationSeconds = (threadPool.relativeTimeInMillis() - startedMillis) / 1000.0;
            attrs.andThenAccept(attributes -> searchRecoveryWarmDurationMetric.record(durationSeconds, attributes));
        });
    }

    private class ReevaluatingTimeoutTask implements Runnable {

        private final Supplier<ClusterState> clusterStateSupplier;
        private final IndexShard shard;
        private final long bytesToWarm;
        private final LongSupplier bytesWarmedSoFar;
        private final long startedMillis;
        private final String shardSizeBucket;
        private final SubscribableListener<SearchRecoveryWaitResult> recoveryWait;

        private volatile SearchRecoveryTimeout latestPlan;
        /// Whether re-evaluation extended the wait at least once; only written by the (sequentially scheduled) task runs.
        private volatile boolean extended;
        private volatile Scheduler.ScheduledCancellable scheduledTask;

        private ReevaluatingTimeoutTask(
            Supplier<ClusterState> clusterStateSupplier,
            IndexShard shard,
            long bytesToWarm,
            LongSupplier bytesWarmedSoFar,
            long startedMillis,
            String shardSizeBucket,
            SearchRecoveryTimeout initialPlan,
            SubscribableListener<SearchRecoveryWaitResult> recoveryWait
        ) {
            this.clusterStateSupplier = clusterStateSupplier;
            this.shard = shard;
            this.bytesToWarm = bytesToWarm;
            this.bytesWarmedSoFar = bytesWarmedSoFar;
            this.startedMillis = startedMillis;
            this.shardSizeBucket = shardSizeBucket;
            // Set up front, not in #scheduleNextTimeoutReevaluation, because the wait may end (and read #latestPlan for its metric
            // attributes) before that is first called.
            this.latestPlan = initialPlan;
            this.recoveryWait = recoveryWait;
        }

        private void scheduleNextTimeoutReevaluation(SearchRecoveryTimeout plan) {
            latestPlan = plan;
            scheduledTask = threadPool.schedule(this, plan.timeout(), threadPool.generic());
            // If recoveryWait completed meanwhile, the cancel() triggered by its completion missed this task. Checking only after
            // assigning scheduledTask guarantees that either this check or that cancel() sees it.
            if (recoveryWait.isDone()) {
                scheduledTask.cancel();
            }
        }

        @Override
        public void run() {
            // cancel() on the scheduled task is best-effort: if this command was already dequeued when cancel() ran, it
            // executes anyway. Skipping the work in that case avoids a pointless re-evaluation and a second completion of recoveryWait.
            if (recoveryWait.isDone()) {
                return;
            }
            // Shard lifecycle is decided here, not by the timeout calculation: a shard that is going away did not time out.
            final var lifecycleOutcome = SearchRecoveryWaitOutcome.forShardLifecycle(shard);
            if (lifecycleOutcome != null) {
                recoveryWait.onResponse(waitResult(lifecycleOutcome, null));
                return;
            }
            try {
                final var elapsed = TimeValue.timeValueMillis(threadPool.relativeTimeInMillis() - startedMillis);
                final var extendedPlan = searchRecoveryTimeoutCalculationService.extendedTimeout(
                    clusterStateSupplier.get(),
                    shard,
                    bytesToWarm,
                    bytesWarmedSoFar.getAsLong(),
                    latestPlan,
                    elapsed
                );
                if (extendedPlan.awaitWarming()) {
                    logTimeoutExtension(latestPlan, extendedPlan, elapsed);
                    extended = true;
                    scheduleNextTimeoutReevaluation(extendedPlan);
                    return;
                }
            } catch (Exception e) {
                // offline warming should not fail the recovery, so ignore the exception
                logger.warn("Search shard recovery offline warming failed.", e);
            }
            recoveryWait.onResponse(
                waitResult(extended ? SearchRecoveryWaitOutcome.TIMEOUT : SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED, null)
            );
        }

        private SearchRecoveryWaitResult waitResult(SearchRecoveryWaitOutcome outcome, @Nullable Exception warmingFailure) {
            return new SearchRecoveryWaitResult(
                new SearchRecoveryMetricAttributes(outcome, latestPlan.timeoutContext(), shardSizeBucket),
                warmingFailure
            );
        }

        private void logTimeoutExtension(SearchRecoveryTimeout previousPlan, final SearchRecoveryTimeout plan, final TimeValue elapsed) {
            logger.info(
                "Search shard recovery cache warming timeout extended by [{}] ({} -> {}) for [{}]. Total timeout: [{}]",
                plan.timeout(),
                previousPlan.timeoutContext().description(),
                plan.timeoutContext().description(),
                shard.shardId(),
                TimeValue.timeValueMillis(elapsed.millis() + plan.timeout().millis())
            );
        }

        private void cancel() {
            scheduledTask.cancel();
        }
    }

    /// Records [#searchRecoveryWaitDurationMetric] for a wait that started at `startedMillis`.
    private void recordSearchRecoveryWaitDuration(long startedMillis, SearchRecoveryMetricAttributes metricAttributes) {
        searchRecoveryWaitDurationMetric.record((threadPool.relativeTimeInMillis() - startedMillis) / 1000.0, metricAttributes.toMap());
    }

    private static final long SHARD_SIZE_100MIB = ByteSizeUnit.MB.toBytes(100);
    private static final long SHARD_SIZE_1GIB = ByteSizeUnit.GB.toBytes(1);
    private static final long SHARD_SIZE_10GIB = ByteSizeUnit.GB.toBytes(10);
    private static final long SHARD_SIZE_50GIB = ByteSizeUnit.GB.toBytes(50);

    static String shardSizeBucket(long dataSetSizeInBytes) {
        assert dataSetSizeInBytes >= 0 : "was " + dataSetSizeInBytes;
        if (dataSetSizeInBytes <= SHARD_SIZE_100MIB) {
            return "<=100MiB";
        } else if (dataSetSizeInBytes <= SHARD_SIZE_1GIB) {
            return "<=1GiB";
        } else if (dataSetSizeInBytes <= SHARD_SIZE_10GIB) {
            return "<=10GiB";
        } else if (dataSetSizeInBytes <= SHARD_SIZE_50GIB) {
            return "<=50GiB";
        } else {
            return ">50GiB";
        }
    }

    /// Shared by [#searchRecoveryWaitDurationMetric] and [#searchRecoveryWarmDurationMetric] so that both histograms of a search shard
    /// recovery break down the same way.
    private record SearchRecoveryMetricAttributes(
        SearchRecoveryWaitOutcome outcome,
        TimeoutContext timeoutContext,
        String shardSizeBucket
    ) {
        Map<String, Object> toMap() {
            return Map.of(
                SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY,
                outcome.name(),
                SEARCH_RECOVERY_TIMEOUT_CONTEXT_ATTRIBUTE_KEY,
                timeoutContext.name(),
                SEARCH_RECOVERY_SHARD_SIZE_ATTRIBUTE_KEY,
                shardSizeBucket
            );
        }
    }

    /// Whichever event ends the search recovery wait first (the timeout, warming completing or failing, or the shard closing) decides all
    /// of it at once, so that the metric attributes cannot change while the others are still running.
    private record SearchRecoveryWaitResult(SearchRecoveryMetricAttributes metricAttributes, @Nullable Exception warmingFailure) {}
}
