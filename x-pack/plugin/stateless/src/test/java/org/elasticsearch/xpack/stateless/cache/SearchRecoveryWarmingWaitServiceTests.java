/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeout.TimeoutContext;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.CapturingScheduleThreadPool;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Delayed;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.LongFunction;
import java.util.function.Supplier;

import static org.apache.logging.log4j.Level.INFO;
import static org.apache.logging.log4j.Level.WARN;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.test.MockLog.assertThatLogger;
import static org.elasticsearch.test.NodeRoles.onlyRole;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.assertSearchRecoveryAttributes;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.mockDirectory;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.mockIndexShard;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.newClusterSettings;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_LOG_FIELD_PREFIX;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/// Tests for [SearchRecoveryWarmingWaitService]: how the wait of a search recovery on warming ends (warming completing, the timeout
/// elapsing or being extended, the shard closing, the recovery being cancelled) and what the wait records when it does.
///
/// The wait is driven directly, with no warming behind it: the tests complete the listener that
/// [SearchRecoveryWarmingWaitService#registerRecoveryWait] returns themselves. That [SharedBlobCacheWarmingService] hands the right
/// warming and signals to the wait is covered by [SearchShardRecoveryWarmingTests]; the timeout calculation by
/// [SearchRecoveryTimeoutCalculationServiceTests].
public class SearchRecoveryWarmingWaitServiceTests extends ESTestCase {

    /// For tests in which the cluster state supplier given to the wait is never called.
    private static final Supplier<ClusterState> UNUSED_CLUSTER_STATE_SUPPLIER = () -> {
        fail("Cluster state called unexpectedly");
        return null;
    };

    /// For tests that do not look at whether the recovery was cancelled: the callback given to the wait does nothing.
    private static final Runnable IGNORE_RECOVERY_CANCELLED = () -> {};

    private static SearchRecoveryWarmingWaitService newWaitService(ThreadPool threadPool) {
        return newWaitService(threadPool, MeterRegistry.NOOP);
    }

    /// A wait service with the default settings, under which the wait is not re-evaluated when its timeout fires.
    private static SearchRecoveryWarmingWaitService newWaitService(ThreadPool threadPool, MeterRegistry meterRegistry) {
        final var clusterSettings = newClusterSettings(Settings.EMPTY);
        // Mocked only because the timeout calculation cannot be built without a cache service. The wait never reads from it: with
        // re-evaluation disabled the calculation ends the wait before it looks at the cache.
        final var cacheService = Mockito.mock(StatelessSharedBlobCacheService.class);
        return new SearchRecoveryWarmingWaitService(
            threadPool,
            meterRegistry,
            new SearchRecoveryTimeoutCalculationService(
                cacheService,
                threadPool,
                clusterSettings,
                onlyRole(DiscoveryNodeRole.SEARCH_ROLE),
                ByteSizeValue.ZERO,
                TelemetryProvider.NOOP
            )
        );
    }

    /// [SearchRecoveryWarmingWaitService] whose [SearchRecoveryTimeoutCalculationService#searchRecoveryTimeout] calls are delegated to
    /// a supplied function, so re-evaluation loop tests can inject any sequence of plans without building cluster state.
    private static SearchRecoveryWarmingWaitService newReevaluatingService(
        ThreadPool threadPool,
        Settings settings,
        Supplier<SearchRecoveryTimeout> planSupplier
    ) {
        return newReevaluatingService(threadPool, settings, bytesToWarm -> planSupplier.get());
    }

    /// Like the overload taking a plan supplier, but the plan is computed from the `totalBytesToWarm` that the re-evaluation passes in.
    private static SearchRecoveryWarmingWaitService newReevaluatingService(
        ThreadPool threadPool,
        Settings settings,
        LongFunction<SearchRecoveryTimeout> planForBytesToWarm
    ) {
        return newReevaluatingService(threadPool, settings, (bytesToWarm, previous) -> planForBytesToWarm.apply(bytesToWarm));
    }

    /// Like the overload taking a plan supplier, but the plan is computed from both the `totalBytesToWarm` and the `previous` plan that
    /// the re-evaluation passes in.
    private static SearchRecoveryWarmingWaitService newReevaluatingService(
        ThreadPool threadPool,
        Settings settings,
        BiFunction<Long, SearchRecoveryTimeout, SearchRecoveryTimeout> planForBytesToWarmAndPreviousPlan
    ) {
        return newReevaluatingService(threadPool, settings, MeterRegistry.NOOP, planForBytesToWarmAndPreviousPlan);
    }

    /// Like the overload taking a plan function, with the given meter registry so that tests can assert on the recorded metrics.
    private static SearchRecoveryWarmingWaitService newReevaluatingService(
        ThreadPool threadPool,
        Settings settings,
        MeterRegistry meterRegistry,
        BiFunction<Long, SearchRecoveryTimeout, SearchRecoveryTimeout> planForBytesToWarmAndPreviousPlan
    ) {
        final var clusterSettings = newClusterSettings(settings);
        // Mocked only because the timeout calculation cannot be built without a cache service. The wait never reads from it: the
        // planning that would is overridden below.
        final var cacheService = Mockito.mock(StatelessSharedBlobCacheService.class);
        return new SearchRecoveryWarmingWaitService(
            threadPool,
            meterRegistry,
            new SearchRecoveryTimeoutCalculationService(
                cacheService,
                threadPool,
                clusterSettings,
                onlyRole(DiscoveryNodeRole.SEARCH_ROLE),
                ByteSizeValue.ZERO,
                TelemetryProvider.NOOP
            ) {
                @Override
                public SearchRecoveryTimeout searchRecoveryTimeout(
                    ClusterState state,
                    IndexShard indexShard,
                    long totalBytesToWarm,
                    @Nullable SearchRecoveryTimeout previous,
                    SourceShardWarmingInfo sourceShardWarmingInfo
                ) {
                    return planForBytesToWarmAndPreviousPlan.apply(totalBytesToWarm, previous);
                }
            }
        );
    }

    /// [TestThreadPool] for re-evaluation loop tests. Unlike [CapturingScheduleThreadPool], each call to
    /// [#schedule] replaces the previous captured task, so tests can step through every cycle of the loop by
    /// popping and running one task at a time.
    ///
    /// A `null` result from [#drainTask()] means no task was scheduled, i.e. the timeout fired rather than rescheduling.
    private static class ReevaluationThreadPool extends TestThreadPool {
        private final AtomicReference<Runnable> pendingTask = new AtomicReference<>();
        private final AtomicLong currentTimeMillis = new AtomicLong();
        private final AtomicReference<AtomicBoolean> latestTaskCancelled = new AtomicReference<>(new AtomicBoolean());
        private volatile boolean rejectSchedules;

        ReevaluationThreadPool(String name) {
            super(name, StatelessPlugin.statelessExecutorBuilders(Settings.EMPTY, true));
        }

        /// Makes every following [#schedule] fail, as the scheduler does once the node is shutting down.
        void rejectSchedules() {
            rejectSchedules = true;
        }

        @Override
        public long relativeTimeInMillis() {
            return currentTimeMillis.get();
        }

        @Override
        public ScheduledCancellable schedule(Runnable task, TimeValue delay, Executor executor) {
            if (rejectSchedules) {
                throw new EsRejectedExecutionException("simulated: the scheduler is shut down", true);
            }
            pendingTask.set(() -> {
                currentTimeMillis.addAndGet(delay.millis());
                task.run();
            });
            final var cancelled = new AtomicBoolean();
            latestTaskCancelled.set(cancelled);
            return new ScheduledCancellable() {
                @Override
                public long getDelay(TimeUnit unit) {
                    throw new AssertionError("not used");
                }

                @Override
                public int compareTo(Delayed o) {
                    throw new AssertionError("not used");
                }

                @Override
                public boolean cancel() {
                    return cancelled.compareAndSet(false, true);
                }

                @Override
                public boolean isCancelled() {
                    return cancelled.get();
                }
            };
        }

        /// Whether the task scheduled last has been cancelled.
        boolean latestTaskCancelled() {
            return latestTaskCancelled.get().get();
        }

        Runnable drainTask() {
            return pendingTask.getAndSet(null);
        }
    }

    private static IndexShard randomMockIndexShard() {
        return mockIndexShard(
            TestShardRouting.newShardRouting(
                new ShardId(randomIdentifier(), IndexMetadata.INDEX_UUID_NA_VALUE, 0),
                randomIdentifier(),
                false,
                STARTED,
                ShardRouting.Role.SEARCH_ONLY
            )
        );
    }

    /// When the scheduled command fires for a shard that was closed, the wait ends with `SHARD_CLOSED` instead of
    /// `TIMEOUT_NOT_EXTENDED`, recovery is resumed, and no "timed out" warning is logged.
    public void testRegisterRecoveryWaitRecordsShardClosedOutcome() {
        final var shard = randomMockIndexShard();
        final var shardState = new AtomicReference<>(IndexShardState.RECOVERING);
        // the mock shard is stubbed because the lifecycle state is what the expiring task must react to
        when(shard.state()).thenAnswer(invocation -> shardState.get());
        // not closed when the wait is registered (that would end it at once), closed by the time the scheduled command fires
        assertShardLifecycleOutcome(shard, () -> shardState.set(IndexShardState.CLOSED), SearchRecoveryWaitOutcome.SHARD_CLOSED);
    }

    /// When the scheduled command fires for a shard whose recovery was cancelled, the wait ends with `RECOVERY_CANCELLED` instead of
    /// `TIMEOUT_NOT_EXTENDED`, recovery is resumed, and no "timed out" warning is logged.
    public void testRegisterRecoveryWaitRecordsRecoveryCancelledOutcome() {
        final var shard = randomMockIndexShard();
        final var cancellationRequested = new AtomicBoolean();
        // the mock shard is stubbed because the lifecycle state is what the expiring task must react to
        when(shard.state()).thenReturn(IndexShardState.RECOVERING);
        when(shard.isRecoveryCancellationRequested()).thenAnswer(invocation -> cancellationRequested.get());
        // not cancelled when the wait is registered (that would end it at once), cancelled by the time the scheduled command fires
        assertShardLifecycleOutcome(shard, () -> cancellationRequested.set(true), SearchRecoveryWaitOutcome.RECOVERY_CANCELLED);
    }

    /// Registers the wait, then runs `changeShardBeforeTimeout`, so that the shard changes only after the registration, and then fires the
    /// scheduled timeout command, which must end the wait with `expectedOutcome`.
    private void assertShardLifecycleOutcome(
        IndexShard shard,
        Runnable changeShardBeforeTimeout,
        SearchRecoveryWaitOutcome expectedOutcome
    ) {
        final var meterRegistry = new RecordingMeterRegistry();
        final var recoveryCancelled = new AtomicBoolean();
        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            var service = newWaitService(threadPool, meterRegistry);
            var resume = new PlainActionFuture<Void>();
            service.registerRecoveryWait(
                new SearchRecoveryTimeout(
                    TimeValue.timeValueMillis(randomLongBetween(1, 100_000)),
                    TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY
                ),
                () -> null, // unused in this test case: the shard lifecycle check precedes any re-evaluation
                shard,
                mockDirectory(),
                randomNonNegativeLong(),
                ActionListener.noop(),
                () -> recoveryCancelled.set(true),
                resume
            );
            final var expiry = threadPool.drainTask();
            assertThat(expiry, notNullValue());
            assertThat(
                "the wait must still be open after registration, so that the timeout task is what ends it",
                service.shardsAwaitingRecoveryWarming.containsKey(shard),
                is(true)
            );
            changeShardBeforeTimeout.run();
            assertThatLogger(() -> {
                expiry.run();
                safeGet(resume);
            },
                SearchRecoveryWarmingWaitService.class,
                new MockLog.UnseenEventExpectation(
                    "no timeout warning for a shard that is going away",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    "Search shard recovery cache warming timed out*"
                )
            );
            assertThat("the timeout was not extended: no new timeout task was scheduled", threadPool.drainTask(), nullValue());
        }
        List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            expectedOutcome,
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
            "<=100MiB"
        );
        // only a cancelled recovery makes the warming stop: a closed shard does not, as closing its store stops the warming anyway
        assertThat(recoveryCancelled.get(), is(expectedOutcome == SearchRecoveryWaitOutcome.RECOVERY_CANCELLED));
    }

    /// Deterministic regression test for https://github.com/elastic/elasticsearch/issues/154033: the timeout command fires first
    /// and decides the race, yet the subsequent best-effort cancel() of the scheduled task reports success (which can genuinely
    /// happen, see [CapturingScheduleThreadPool]). The recorded outcome must be `TIMEOUT_NOT_EXTENDED` regardless of what cancel() reports,
    /// and the warming listener completing afterward must not record a second measurement.
    public void testRegisterRecoveryWaitRecordsTimeoutOutcomeEvenWhenCancelReportsSuccess() {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            var service = newWaitService(threadPool, meterRegistry);
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                () -> null, // unused in this test case: re-evaluation is disabled, so the cluster state is never read
                randomMockIndexShard(),
                mockDirectory(),
                randomNonNegativeLong(),
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            // deterministic here: the timeout cannot fire on its own, the test holds the captured command
            assertFalse(resume.isDone());
            Runnable timeoutCommand = threadPool.scheduledCommand.get();
            assertNotNull(timeoutCommand);
            timeoutCommand.run();
            safeGet(resume);
            // warming completes after losing the race: a discarded no-op
            warmingListener.onResponse(null);
        }
        List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED,
            TimeoutContext.RESHARD_SPLIT_TARGET,
            "<=100MiB"
        );
    }

    /// Deterministic counterpart of [#testRegisterRecoveryWaitRecordsTimeoutOutcomeEvenWhenCancelReportsSuccess]: warming
    /// completes before the timeout fires, so the outcome must be `WARMING_COMPLETE`, and the timeout command firing late must not
    /// record a second measurement.
    public void testRegisterRecoveryWaitRecordsWarmingCompleteOutcomeWhenWarmingWins() {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            var service = newWaitService(threadPool, meterRegistry);
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                UNUSED_CLUSTER_STATE_SUPPLIER,
                randomMockIndexShard(),
                mockDirectory(),
                randomNonNegativeLong(),
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            warmingListener.onResponse(null);
            safeGet(resume);
            // the timeout fires after losing the race: a discarded no-op
            threadPool.scheduledCommand.get().run();
        }
        List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            SearchRecoveryWaitOutcome.WARMING_COMPLETE,
            TimeoutContext.RESHARD_SPLIT_TARGET,
            "<=100MiB"
        );
    }

    public void testRegisterRecoveryWaitRegistersShardOnlyWhileRecoveryAwaitsWarming() {
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            var service = newWaitService(threadPool);
            var indexShard = randomMockIndexShard();
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                () -> null, // unused in this test case: re-evaluation is disabled, so the cluster state is never read
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            assertTrue(service.shardsAwaitingRecoveryWarming.containsKey(indexShard));

            switch (between(0, 2)) {
                case 0 -> warmingListener.onResponse(null);
                case 1 -> warmingListener.onFailure(new ElasticsearchException(randomAlphaOfLength(10)));
                case 2 -> threadPool.scheduledCommand.get().run();
                default -> throw new AssertionError("unexpected case");
            }
            assertTrue(service.shardsAwaitingRecoveryWarming.isEmpty());
        }
    }

    /// Closing the shard ends the wait at once, instead of holding the recovery (and so the store reference that keeps the shard lock)
    /// until warming completes or times out. The warming and the timeout that lose the race afterwards are discarded no-ops, and only
    /// one wait measurement is recorded, attributed to `SHARD_CLOSED`.
    public void testOnShardClosingEndsRecoveryWaitAndRecordsOutcome() {
        final var meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            final var service = newWaitService(threadPool, meterRegistry);
            final var indexShard = randomMockIndexShard();
            final PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                UNUSED_CLUSTER_STATE_SUPPLIER,
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            assertFalse(resume.isDone());
            assertTrue(service.shardsAwaitingRecoveryWarming.containsKey(indexShard));

            // another shard closing does not end this shard's wait
            service.onShardClosing(randomMockIndexShard());
            assertFalse(resume.isDone());
            assertTrue(service.shardsAwaitingRecoveryWarming.containsKey(indexShard));

            service.onShardClosing(indexShard);

            safeGet(resume);
            assertFalse(service.shardsAwaitingRecoveryWarming.containsKey(indexShard));
            // warming and the timeout fire after losing the race: discarded no-ops
            warmingListener.onResponse(null);
            threadPool.scheduledCommand.get().run();
        }
        final List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            SearchRecoveryWaitOutcome.SHARD_CLOSED,
            TimeoutContext.RESHARD_SPLIT_TARGET,
            "<=100MiB"
        );
    }

    /// A request to cancel the recovery ends the wait at once with `RECOVERY_CANCELLED`. Another shard's request, a repeated request,
    /// and the warming and the timeout that lose the race afterwards are no-ops.
    public void testOnRecoveryCancellationRequestedEndsRecoveryWaitAndRecordsOutcome() {
        final var meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            final var service = newWaitService(threadPool, meterRegistry);
            final var indexShard = randomMockIndexShard();
            final PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var recoveryCancelled = new AtomicBoolean();
            final var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                UNUSED_CLUSTER_STATE_SUPPLIER,
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                ActionListener.noop(),
                () -> recoveryCancelled.set(true),
                resume
            );
            assertThat(resume.isDone(), is(false));
            assertThat(service.shardsAwaitingRecoveryWarming.containsKey(indexShard), is(true));

            // another shard's cancellation does not end this shard's wait
            service.onRecoveryCancellationRequested(randomMockIndexShard());
            assertThat(resume.isDone(), is(false));
            assertThat(recoveryCancelled.get(), is(false));

            service.onRecoveryCancellationRequested(indexShard);

            safeGet(resume);
            assertThat(recoveryCancelled.get(), is(true));
            assertThat(service.shardsAwaitingRecoveryWarming, anEmptyMap());
            // a repeated request, warming and the timeout fire after losing the race: discarded no-ops
            service.onRecoveryCancellationRequested(indexShard);
            warmingListener.onResponse(null);
            threadPool.scheduledCommand.get().run();
        }
        assertSingleWaitOutcome(meterRegistry, SearchRecoveryWaitOutcome.RECOVERY_CANCELLED, TimeoutContext.RESHARD_SPLIT_TARGET);
    }

    /// If the shard closed before the wait was registered, [SearchRecoveryWarmingWaitService#onShardClosing] found nothing to end. The
    /// wait must then end as soon as it is registered, instead of holding the recovery until warming completes or times out.
    public void testWaitEndsImmediatelyWhenShardClosedBeforeItWasRegistered() {
        final var meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            final var service = newWaitService(threadPool, meterRegistry);
            final var indexShard = randomMockIndexShard();
            // The shard is CLOSED by the time its recovery reaches the warming wait; the mocked shard has no state otherwise.
            when(indexShard.state()).thenReturn(IndexShardState.CLOSED);

            // onShardClosing ran before the registration, so it is a no-op
            service.onShardClosing(indexShard);
            assertTrue(service.shardsAwaitingRecoveryWarming.isEmpty());

            final PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                UNUSED_CLUSTER_STATE_SUPPLIER,
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );

            safeGet(resume);
            assertTrue(service.shardsAwaitingRecoveryWarming.isEmpty());
            // warming and the timeout fire after losing the race: discarded no-ops
            warmingListener.onResponse(null);
            threadPool.scheduledCommand.get().run();
        }
        final List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            SearchRecoveryWaitOutcome.SHARD_CLOSED,
            TimeoutContext.RESHARD_SPLIT_TARGET,
            "<=100MiB"
        );
    }

    /// If cancellation of the recovery was requested before the wait was registered,
    /// [SearchRecoveryWarmingWaitService#onRecoveryCancellationRequested]
    /// found nothing to end. The wait must then end as soon as it is registered, instead of holding the recovery until warming completes
    /// or times out.
    public void testWaitEndsImmediatelyWhenRecoveryCancellationWasRequestedBeforeItWasRegistered() {
        final var meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            final var service = newWaitService(threadPool, meterRegistry);
            final var indexShard = randomMockIndexShard();
            // The cancellation is requested by the time the recovery reaches the warming wait; the mocked shard has no state otherwise.
            when(indexShard.isRecoveryCancellationRequested()).thenReturn(true);

            // the hook ran before the registration, so it is a no-op
            service.onRecoveryCancellationRequested(indexShard);
            assertThat(service.shardsAwaitingRecoveryWarming, anEmptyMap());

            final PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var recoveryCancelled = new AtomicBoolean();
            final var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                UNUSED_CLUSTER_STATE_SUPPLIER,
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                ActionListener.noop(),
                () -> recoveryCancelled.set(true),
                resume
            );

            safeGet(resume);
            assertThat(recoveryCancelled.get(), is(true));
            assertThat(service.shardsAwaitingRecoveryWarming, anEmptyMap());
            // warming and the timeout fire after losing the race: discarded no-ops
            warmingListener.onResponse(null);
            threadPool.scheduledCommand.get().run();
        }
        assertSingleWaitOutcome(meterRegistry, SearchRecoveryWaitOutcome.RECOVERY_CANCELLED, TimeoutContext.RESHARD_SPLIT_TARGET);
    }

    /// A cancellation that arrives once the wait has ended by any other outcome than a cancellation finds nothing to end, and does not
    /// signal the warming to stop: the recovery has resumed and may not notice it, so the warming must continue for a shard that goes on
    /// to start.
    public void testLateRecoveryCancellationRequestDoesNotStopWarming() {
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            final var service = newWaitService(threadPool);
            final var indexShard = randomMockIndexShard();
            final PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var recoveryCancelled = new AtomicBoolean();
            final var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                () -> null, // the firing timeout reads the cluster state, but re-evaluation is disabled, so its content is never used
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                ActionListener.noop(),
                () -> recoveryCancelled.set(true),
                resume
            );

            switch (randomIntBetween(0, 2)) {
                // warming completes
                case 0 -> warmingListener.onResponse(null);
                // timeout fires
                case 1 -> threadPool.scheduledCommand.get().run();
                // shard closes
                case 2 -> service.onShardClosing(indexShard);
                default -> throw new AssertionError("unexpected");
            }
            safeGet(resume);
            service.onRecoveryCancellationRequested(indexShard);

            assertThat(recoveryCancelled.get(), is(false));
        }
    }

    /// A warming failure that beats the timeout must propagate to the resume listener and still record the wait metric (attributed
    /// to `WARMING_COMPLETE`, since the warming side won the race), preserving the behavior that predates the race fix.
    public void testRegisterRecoveryWaitWarmingFailurePropagatesAndRecordsMetric() {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            var service = newWaitService(threadPool, meterRegistry);
            var failure = new ElasticsearchException(randomAlphaOfLength(10));
            Exception thrown = safeAwaitFailure(
                Void.class,
                resumeListener -> service.registerRecoveryWait(
                    new SearchRecoveryTimeout(
                        TimeValue.timeValueMillis(randomLongBetween(1, 100_000)),
                        TimeoutContext.RESHARD_SPLIT_TARGET
                    ),
                    UNUSED_CLUSTER_STATE_SUPPLIER,
                    randomMockIndexShard(),
                    mockDirectory(),
                    randomNonNegativeLong(),
                    ActionListener.noop(),
                    IGNORE_RECOVERY_CANCELLED,
                    resumeListener
                ).onFailure(failure)
            );
            assertSame(failure, thrown);
        }
        List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            SearchRecoveryWaitOutcome.WARMING_COMPLETE,
            TimeoutContext.RESHARD_SPLIT_TARGET,
            "<=100MiB"
        );
    }

    /// With re-evaluation enabled, the loop reschedules as long as the remaining grace budget exceeds the abort threshold.
    /// Once the budget is exhausted, it timeouts instead of rescheduling.
    public void testReevaluationLoopReschedulesWithinBudgetAndTerminatesWhenExhausted() {
        final var budget = TimeValue.timeValueMillis(500);
        final var sliceSize = TimeValue.timeValueMillis(200);
        final var abortThreshold = TimeValue.timeValueMillis(50);
        final var settings = Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING.getKey(), budget)
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                abortThreshold
            )
            .build();

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final SearchRecoveryWarmingWaitService service = newReevaluatingService(
                threadPool,
                settings,
                () -> new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN)
            );
            final var resume = new PlainActionFuture<Void>();
            service.registerRecoveryWait(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );

            final var task1 = threadPool.drainTask();
            assertThat("initial schedule must exist", task1, notNullValue());
            assertThat(resume.isDone(), is(false));

            task1.run(); // eval 1: remaining=300 → reschedule
            assertThat("race must not fire after eval 1", resume.isDone(), is(false));
            final var task2 = threadPool.drainTask();
            assertThat("eval 1 must reschedule", task2, notNullValue());

            task2.run(); // eval 2: remaining=100 → reschedule
            assertThat("race must not fire after eval 2", resume.isDone(), is(false));
            final var task3 = threadPool.drainTask();
            assertThat("eval 2 must reschedule", task3, notNullValue());

            task3.run(); // eval 3: remaining=0 → time out
            safeGet(resume);
            assertThat("no reschedule after budget exhausted", threadPool.drainTask(), nullValue());
        }
    }

    /// When warming completes while a re-evaluation is in flight, the listener's cancel() has already run by the time the re-evaluation
    /// schedules its next slice, so the re-evaluation must cancel that task itself instead of leaving it queued until it fires.
    public void testReevaluationCancelsTaskScheduledAfterWarmingCompleted() {
        final var sliceSize = TimeValue.timeValueMillis(200);
        final var settings = Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                TimeValue.timeValueMillis(50)
            )
            .build();

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final var warmingListener = new AtomicReference<ActionListener<Void>>();
            final var service = newReevaluatingService(threadPool, settings, () -> {
                // warming completes while the re-evaluation is computing its plan
                warmingListener.get().onResponse(null);
                return new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN);
            });
            final var resume = new PlainActionFuture<Void>();
            warmingListener.set(
                service.registerRecoveryWait(
                    new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                    () -> null, // unused in this test case
                    randomMockIndexShard(),
                    mockDirectory(),
                    0L,
                    ActionListener.noop(),
                    IGNORE_RECOVERY_CANCELLED,
                    resume
                )
            );

            threadPool.drainTask().run();
            safeGet(resume);
            assertThat("the task scheduled after the race completed must be cancelled", threadPool.latestTaskCancelled(), is(true));
        }
    }

    /// The cluster-state supplier passed to [SearchRecoveryWarmingWaitService#registerRecoveryWait] is called
    /// lazily on each re-evaluation, not captured once at the start. This is the mechanism that allows a recovery waiting
    /// for warming to react to a node shutdown that was registered after the wait began.
    ///
    /// The test verifies by switching the plan between re-evaluations: the INFO log on the first re-evaluation must
    /// reflect the new plan's context, not the one that was current when the listener was built.
    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingWaitService:DEBUG",
        reason = "the wait logs how it ended or was extended at DEBUG"
    )
    public void testReevaluationLoopPicksUpUpdatedPlanOnEachExpiry() {
        final var budget = TimeValue.timeValueMillis(1_000);
        final var sliceSize = TimeValue.timeValueMillis(300);
        final var abortThreshold = TimeValue.timeValueMillis(50);
        final var settings = Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING.getKey(), budget)
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                abortThreshold
            )
            .build();

        final var planRef = new AtomicReference<>(
            new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN)
        );

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final SearchRecoveryWarmingWaitService service = newReevaluatingService(threadPool, settings, planRef::get);
            final var resume = new PlainActionFuture<Void>();
            service.registerRecoveryWait(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );

            final var task = threadPool.drainTask();
            assertThat(task, notNullValue());

            // switch the plan before the first re-evaluation fires — the supplier must be read lazily
            planRef.set(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_CLUSTER_SHUTDOWN_METADATA_PRESENT)
            );

            assertThatLogger(
                task,
                SearchRecoveryWarmingWaitService.class,
                new MockLog.SeenEventExpectation(
                    "INFO log must reflect the updated context, not the one current at listener-build time",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    INFO,
                    "*timeout extended*cluster shutdown metadata present*"
                )
            );
        }
    }

    /// Each re-evaluation is given the bytes still to warm, i.e. the bytes to warm at the start minus what has been warmed from the
    /// object store since then, never below zero. The stand-in plan mimics the data-volume heuristic: while more than half of the bytes
    /// are still to be warmed it returns a zero timeout, which ends the wait; once warming has progressed it returns an extension.
    public void testReevaluationLoopUsesBytesStillToWarm() {
        final long bytesToWarm = 1_000L;
        final var budget = TimeValue.timeValueMillis(1_000);
        final var sliceSize = TimeValue.timeValueMillis(200);
        final var settings = Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING.getKey(), budget)
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                TimeValue.timeValueMillis(50)
            )
            .build();

        // (a) nothing warmed yet: still all bytes to warm, the plan ends the wait
        // (b) some bytes warmed: the plan extends, and a later re-evaluation sees fewer bytes remaining
        // (c) more bytes warmed than targeted (the directory counter also covers other reads): remaining is clamped to zero
        final var warmedFromObjectStore = new AtomicLong();
        final var bytesRemainingSeen = new ArrayList<Long>();
        final LongFunction<SearchRecoveryTimeout> plan = bytesRemaining -> {
            bytesRemainingSeen.add(bytesRemaining);
            return bytesRemaining > bytesToWarm / 2
                ? new SearchRecoveryTimeout(TimeValue.ZERO, TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_DATA_VOLUME)
                : new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE);
        };

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final var service = newReevaluatingService(threadPool, settings, plan);
            final var directory = mock(BlobStoreCacheDirectory.class);
            when(directory.totalBytesWarmedFromObjectStore()).thenAnswer(invocation -> warmedFromObjectStore.get());

            // a
            final var timedOut = new PlainActionFuture<Void>();
            service.registerRecoveryWait(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                directory,
                bytesToWarm,
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                timedOut
            );
            threadPool.drainTask().run();
            safeGet(timedOut);
            assertThat(bytesRemainingSeen, contains(bytesToWarm));
            assertThat("a zero timeout must end the wait", threadPool.drainTask(), nullValue());

            // b, c: bytes warmed before the listener is built do not count towards it
            bytesRemainingSeen.clear();
            warmedFromObjectStore.set(10_000L);
            final var resume = new PlainActionFuture<Void>();
            service.registerRecoveryWait(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                directory,
                bytesToWarm,
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            final var task1 = threadPool.drainTask();
            warmedFromObjectStore.addAndGet(600L);
            task1.run(); // 400 bytes remaining → extended
            assertThat(resume.isDone(), is(false));
            final var task2 = threadPool.drainTask();
            assertThat("the first re-evaluation must have rescheduled", task2, notNullValue());
            warmedFromObjectStore.addAndGet(5_000L);
            task2.run(); // overcounted → clamped to 0 remaining → extended due to equal share
            assertThat(bytesRemainingSeen, contains(400L, 0L));
            assertThat(resume.isDone(), is(false));
            assertThat("the second re-evaluation must have rescheduled", threadPool.drainTask(), notNullValue());
        }
    }

    public void testReevaluationLoopPassesLatestPlanAsPreviousPlan() {
        final var settings = Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING.getKey(), TimeValue.timeValueSeconds(10))
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                TimeValue.timeValueMillis(50)
            )
            .build();

        final var initialPlan = new SearchRecoveryTimeout(
            TimeValue.timeValueMillis(300),
            TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN
        );
        // Distinct shares tell the plans apart. All of them fit in the budget, so each one is used as is when extending.
        final var firstReevaluatedPlan = new SearchRecoveryTimeout(
            TimeValue.timeValueMillis(200),
            TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE,
            3_000.0
        );
        final var secondReevaluatedPlan = new SearchRecoveryTimeout(
            TimeValue.timeValueMillis(200),
            TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE,
            2_000.0
        );
        final var thirdReevaluatedPlan = new SearchRecoveryTimeout(
            TimeValue.timeValueMillis(200),
            TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE,
            1_000.0
        );
        final var reevaluatedPlans = List.of(firstReevaluatedPlan, secondReevaluatedPlan, thirdReevaluatedPlan);
        final var previousPlansSeen = new ArrayList<SearchRecoveryTimeout>();

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final var service = newReevaluatingService(threadPool, settings, (bytesToWarm, previous) -> {
                previousPlansSeen.add(previous);
                return reevaluatedPlans.get(previousPlansSeen.size() - 1);
            });
            final var resume = new PlainActionFuture<Void>();
            final var warmingListener = service.registerRecoveryWait(
                initialPlan,
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );

            for (int i = 0; i < reevaluatedPlans.size(); i++) {
                threadPool.drainTask().run();
                assertThat("re-evaluation " + (i + 1) + " must have extended the wait", resume.isDone(), is(false));
            }
            warmingListener.onResponse(null);
            safeGet(resume);
        }

        assertThat(previousPlansSeen, contains(initialPlan, firstReevaluatedPlan, secondReevaluatedPlan));
    }

    /// When warming finishes while a re-evaluation is still pending, recovery completes immediately with
    /// [SearchRecoveryWaitOutcome#WARMING_COMPLETE].
    public void testReevaluationWarmingFinishesWhileReEvaluationLoopIsPending() {
        final var budget = TimeValue.timeValueMillis(1_000);
        final var sliceSize = TimeValue.timeValueMillis(200);
        final var abortThreshold = TimeValue.timeValueMillis(50);
        final var settings = Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING.getKey(), budget)
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                abortThreshold
            )
            .build();

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final var service = newReevaluatingService(
                threadPool,
                settings,
                () -> new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE)
            );
            final var resume = new PlainActionFuture<Void>();
            final var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );

            final var task = threadPool.drainTask();
            assertThat(task, notNullValue());
            task.run(); // re-eval 1: reschedule
            assertThat("re-evaluation must have rescheduled", threadPool.drainTask(), notNullValue());
            assertThat(resume.isDone(), is(false));

            // warming finishes first while a re-evaluation command is still pending
            warmingListener.onResponse(null);
            safeGet(resume);
        }
    }

    /// Cancelling the scheduled task is best-effort: a command the scheduler already handed to the generic pool still runs. When it does
    /// after warming completed, it should do nothing: no re-evaluation, no new task, and the recorded outcome stays as it was.
    public void testReevaluationDoesNothingWhenWarmingCompletedBeforeExpiry() {
        final var sliceSize = TimeValue.timeValueMillis(200);
        final var settings = Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                TimeValue.timeValueMillis(50)
            )
            .build();

        final var reevaluations = new AtomicInteger();
        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final var service = newReevaluatingService(threadPool, settings, () -> {
                reevaluations.incrementAndGet();
                return new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE);
            });
            final var resume = new PlainActionFuture<Void>();
            final var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            final var expiry = threadPool.drainTask();
            assertThat(expiry, notNullValue());

            warmingListener.onResponse(null);
            safeGet(resume);

            expiry.run(); // as if it was already running when the task was cancelled
            assertThat("no re-evaluation after warming completed", reevaluations.get(), is(0));
            assertThat("no task scheduled after warming completed", threadPool.drainTask(), nullValue());
        }
    }

    /// Offline warming must not fail the recovery: when the scheduler rejects the next slice of an extended wait, as it does while the
    /// node is shutting down, it is logged and the wait ends as a timeout, so recovery resumes instead of waiting for warming to finish.
    public void testRejectedRescheduleEndsTheWaitAsTimeout() {
        final var sliceSize = TimeValue.timeValueMillis(200);
        final var settings = Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                TimeValue.timeValueMillis(50)
            )
            .build();
        final var meterRegistry = new RecordingMeterRegistry();

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final var service = newReevaluatingService(
                threadPool,
                settings,
                meterRegistry,
                (bytesToWarm, previous) -> new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE)
            );
            final var resume = new PlainActionFuture<Void>();
            service.registerRecoveryWait(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            final var expiry = threadPool.drainTask();
            assertThat(expiry, notNullValue());

            // the re-evaluation extends the wait, but the scheduler refuses the next slice
            threadPool.rejectSchedules();
            assertThatLogger(() -> {
                expiry.run();
                safeGet(resume);
            },
                SearchRecoveryWarmingWaitService.class,
                new MockLog.SeenEventExpectation(
                    "the failure is logged",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    "Search shard recovery offline warming failed."
                ),
                new MockLog.SeenEventExpectation(
                    "the wait ends as a timeout",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    "cache warming timed out after [" + sliceSize.getStringRep() + "]"
                )
            );
            assertThat("no task scheduled after the failure", threadPool.drainTask(), nullValue());
        }
        // Documents current behavior: `extended` is set to true before the next re-evaluation is scheduled. When the thread pool rejects
        // that scheduling, the timeout is never actually extended, yet the wait is reported as `TIMEOUT` rather than `TIMEOUT_NOT_EXTENDED`
        assertSingleWaitOutcome(
            meterRegistry,
            SearchRecoveryWaitOutcome.TIMEOUT,
            TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE
        );
    }

    /// A wait whose timeout was extended and then expired records `TIMEOUT`.
    public void testWaitOutcomeIsTimeoutWhenExtendedTimeoutExpires() {
        final var extension = new SearchRecoveryTimeout(
            TimeValue.timeValueMillis(200),
            TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE,
            1_000.0
        );
        // the first re-evaluation extends the wait, every later one ends it
        final var reevaluations = new AtomicInteger();
        final var meterRegistry = new RecordingMeterRegistry();

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final var service = newReevaluatingService(
                threadPool,
                waitOutcomeTestSettings(),
                meterRegistry,
                (bytesToWarm, previous) -> reevaluations.getAndIncrement() == 0 ? extension : SearchRecoveryTimeout.skip()
            );
            final var resume = startSearchRecoveryWait(service);

            threadPool.drainTask().run();
            assertThat("the first expiry extended the wait", resume.isDone(), is(false));
            threadPool.drainTask().run();
            safeGet(resume);
        }
        assertSingleWaitOutcome(meterRegistry, SearchRecoveryWaitOutcome.TIMEOUT, extension.timeoutContext());
    }

    /// A wait whose first expiry is not extended records `TIMEOUT_NOT_EXTENDED`.
    public void testWaitOutcomeIsTimeoutNotExtendedWhenFirstTimeoutIsNotExtended() {
        final var meterRegistry = new RecordingMeterRegistry();

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final var service = newReevaluatingService(
                threadPool,
                waitOutcomeTestSettings(),
                meterRegistry,
                (bytesToWarm, previous) -> SearchRecoveryTimeout.skip()
            );
            final var resume = startSearchRecoveryWait(service);

            threadPool.drainTask().run();
            safeGet(resume);
        }
        assertSingleWaitOutcome(
            meterRegistry,
            SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED,
            TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN
        );
    }

    private static Settings waitOutcomeTestSettings() {
        return Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING.getKey(), TimeValue.timeValueSeconds(10))
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                TimeValue.timeValueMillis(50)
            )
            .build();
    }

    private PlainActionFuture<Void> startSearchRecoveryWait(final SearchRecoveryWarmingWaitService service) {
        final var resume = new PlainActionFuture<Void>();
        service.registerRecoveryWait(
            new SearchRecoveryTimeout(
                TimeValue.timeValueMillis(300),
                TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN
            ),
            () -> null, // unused in this test case
            randomMockIndexShard(),
            mockDirectory(),
            0L,
            ActionListener.noop(),
            IGNORE_RECOVERY_CANCELLED,
            resume
        );
        return resume;
    }

    private static void assertSingleWaitOutcome(
        final RecordingMeterRegistry meterRegistry,
        final SearchRecoveryWaitOutcome expectedOutcome,
        final TimeoutContext expectedTimeoutContext
    ) {
        final var measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(measurements.getFirst(), expectedOutcome, expectedTimeoutContext, "<=100MiB");
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingWaitService:DEBUG",
        reason = "the wait logs how it ended or was extended at DEBUG"
    )
    public void testTimeoutLogsAfterExtensionReportTotalWaitAndLatestContext() {
        final var settings = Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING.getKey(), TimeValue.timeValueSeconds(10))
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                TimeValue.timeValueMillis(50)
            )
            .build();
        final var shardId = new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 2);
        final var initialPlan = new SearchRecoveryTimeout(
            TimeValue.timeValueMillis(300),
            TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN
        );
        final var extension = new SearchRecoveryTimeout(
            TimeValue.timeValueMillis(200),
            TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE,
            1_000.0
        );
        // the first re-evaluation extends the wait, the second one ends it
        final var reevaluatedPlans = List.of(extension, SearchRecoveryTimeout.skip());
        final var reevaluations = new AtomicInteger();
        final var meterRegistry = new RecordingMeterRegistry();

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final var service = newReevaluatingService(
                threadPool,
                settings,
                meterRegistry,
                (bytesToWarm, previous) -> reevaluatedPlans.get(reevaluations.getAndIncrement())
            );
            final var resume = new PlainActionFuture<Void>();
            service.registerRecoveryWait(
                initialPlan,
                () -> null, // unused in this test case
                mockIndexShard(
                    TestShardRouting.newShardRouting(shardId, randomIdentifier(), false, STARTED, ShardRouting.Role.SEARCH_ONLY)
                ),
                mockDirectory(),
                0L,
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );

            final var firstExpiry = threadPool.drainTask();
            assertThatLogger(
                firstExpiry,
                SearchRecoveryWarmingWaitService.class,
                new MockLog.SeenEventExpectation(
                    "extension reports the previous and the new context and the total timeout so far",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    INFO,
                    "Search shard recovery cache warming timeout extended by [200ms] ("
                        + initialPlan.timeoutContext().description()
                        + " -> "
                        + extension.timeoutContext().description()
                        + ") for [[logs][2]]. Total timeout: [500ms]"
                )
            );
            assertThat(resume.isDone(), is(false));

            final var secondExpiry = threadPool.drainTask();
            assertThatLogger(() -> {
                secondExpiry.run();
                safeGet(resume);
            },
                SearchRecoveryWarmingWaitService.class,
                new MockLog.SeenEventExpectation(
                    "timeout reports the total wait and the context of the last plan waited on",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    "Search shard recovery cache warming timed out after [500ms] ("
                        + extension.timeoutContext().description()
                        + ") for [logs][2], shard data set size [0b], bytes to warm [0b], bytes warmed [0b]"
                ),
                new MockLog.SeenEventExpectation(
                    "total wait field",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    SEARCH_RECOVERY_LOG_FIELD_PREFIX + "warming_wait_millis=\"500\""
                ),
                new MockLog.SeenEventExpectation(
                    "timeout context field",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    SEARCH_RECOVERY_LOG_FIELD_PREFIX + "warming_timeout_context=\"" + extension.timeoutContext().description() + '"'
                )
            );
        }
        final List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertThat(measurements.getFirst().getDouble(), equalTo(0.5D));
        assertSearchRecoveryAttributes(measurements.getFirst(), SearchRecoveryWaitOutcome.TIMEOUT, extension.timeoutContext(), "<=100MiB");
    }

    /// Warming ends the wait while a re-evaluation is still computing the next plan, and that re-evaluation then extends the wait with
    /// another timeout context anyway. The recorded context must be the one of the plan the wait was on when warming ended it.
    public void testWarmingEndingWaitDuringReevaluationKeepsContextOfPlanWaitedOn() {
        final var settings = Settings.builder()
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING.getKey(), TimeValue.timeValueSeconds(10))
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                TimeValue.timeValueMillis(50)
            )
            .build();
        final var initialPlan = new SearchRecoveryTimeout(
            TimeValue.timeValueMillis(300),
            TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN
        );
        final var extension = new SearchRecoveryTimeout(
            TimeValue.timeValueMillis(200),
            TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE,
            1_000.0
        );
        final var extensionAfterWaitEnded = new SearchRecoveryTimeout(
            TimeValue.timeValueMillis(200),
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY
        );
        final var warmingListener = new AtomicReference<ActionListener<Void>>();
        final var reevaluations = new AtomicInteger();
        final var meterRegistry = new RecordingMeterRegistry();

        try (var threadPool = new ReevaluationThreadPool(getTestName())) {
            final var service = newReevaluatingService(threadPool, settings, meterRegistry, (bytesToWarm, previous) -> {
                if (reevaluations.getAndIncrement() == 0) {
                    return extension;
                }
                warmingListener.get().onResponse(null);
                return extensionAfterWaitEnded;
            });
            final var resume = new PlainActionFuture<Void>();
            warmingListener.set(
                service.registerRecoveryWait(
                    initialPlan,
                    () -> null, // unused in this test case
                    randomMockIndexShard(),
                    mockDirectory(),
                    0L,
                    ActionListener.noop(),
                    IGNORE_RECOVERY_CANCELLED,
                    resume
                )
            );

            threadPool.drainTask().run();
            assertThat(resume.isDone(), is(false));
            threadPool.drainTask().run();
            safeGet(resume);
        }
        final List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            SearchRecoveryWaitOutcome.WARMING_COMPLETE,
            extension.timeoutContext(),
            "<=100MiB"
        );
    }

    /// The timeout branch reports how much of the shard was warmed before the deadline: the shard's data set size, the bytes offline
    /// warming was targeting, and the bytes actually warmed since the listener was built. It also reports the other shards awaiting
    /// warming and the node uptime.
    public void testRegisterRecoveryWaitLogsWarmingProgressOnTimeout() {
        final var dataSetSize = ByteSizeValue.ofGb(4);
        final var bytesToWarm = ByteSizeValue.ofMb(512);
        final var bytesWarmedBefore = ByteSizeValue.ofMb(128);
        final var bytesWarmed = ByteSizeValue.ofMb(64);
        final var shardId = new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 2);
        final var timeout = TimeValue.timeValueSeconds(30);
        final var timeoutContext = TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_DATA_VOLUME;
        final int otherShardsAwaitingWarming = between(0, 5);
        final var uptimeBeforeRecovery = TimeValue.timeValueSeconds(10);
        final var uptimeAtTimeout = TimeValue.timeValueMillis(uptimeBeforeRecovery.millis() + timeout.millis());

        // the JVM starts at the origin of the simulated time, so the node uptime only advances with the simulated time
        try (var threadPool = new CapturingScheduleThreadPool(getTestName()) {
            @Override
            public long absoluteTimeInMillis() {
                return JvmInfo.jvmInfo().getStartTime() + relativeTimeInMillis();
            }
        }) {
            final var service = newWaitService(threadPool);
            for (int i = 0; i < otherShardsAwaitingWarming; i++) {
                service.shardsAwaitingRecoveryWarming.put(randomMockIndexShard(), outcome -> {});
            }
            threadPool.advanceTime(uptimeBeforeRecovery);
            final var resume = new PlainActionFuture<Void>();
            final var warmingListener = service.registerRecoveryWait(
                new SearchRecoveryTimeout(timeout, timeoutContext),
                () -> null, // unused in this test case
                mockIndexShard(
                    TestShardRouting.newShardRouting(shardId, randomIdentifier(), false, STARTED, ShardRouting.Role.SEARCH_ONLY)
                ),
                // the baseline is read when the listener is built, so only the 64mb warmed afterwards must be reported
                mockDirectory(dataSetSize.getBytes(), bytesWarmedBefore.getBytes(), bytesWarmedBefore.getBytes() + bytesWarmed.getBytes()),
                bytesToWarm.getBytes(),
                ActionListener.noop(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            assertThatLogger(() -> {
                threadPool.scheduledCommand.get().run();
                safeGet(resume);
            },
                SearchRecoveryWarmingWaitService.class,
                new MockLog.SeenEventExpectation(
                    "warming timeout reporting sizes",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    "Search shard recovery cache warming timed out after [30s] ("
                        + timeoutContext.description()
                        + ") for [logs][2], "
                        + "shard data set size [4gb], bytes to warm [512mb], bytes warmed [64mb], "
                        + "["
                        + otherShardsAwaitingWarming
                        + "] other shards awaiting warming, node uptime ["
                        + uptimeAtTimeout
                        + "]"
                ),
                new MockLog.SeenEventExpectation(
                    "other shards awaiting warming field",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    SEARCH_RECOVERY_LOG_FIELD_PREFIX + "other_shards_awaiting_warming=\"" + otherShardsAwaitingWarming + '"'
                ),
                new MockLog.SeenEventExpectation(
                    "node uptime field",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    SEARCH_RECOVERY_LOG_FIELD_PREFIX + "node_uptime_millis=\"" + uptimeAtTimeout.millis() + '"'
                ),
                new MockLog.SeenEventExpectation(
                    "data set size field",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    SEARCH_RECOVERY_LOG_FIELD_PREFIX + "data_set_size_bytes=\"" + dataSetSize.getBytes() + '"'
                ),
                new MockLog.SeenEventExpectation(
                    "bytes to warm field",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    SEARCH_RECOVERY_LOG_FIELD_PREFIX + "bytes_to_warm=\"" + bytesToWarm.getBytes() + '"'
                ),
                new MockLog.SeenEventExpectation(
                    "bytes warmed field",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    SEARCH_RECOVERY_LOG_FIELD_PREFIX + "bytes_warmed=\"" + bytesWarmed.getBytes() + '"'
                )
            );
            // warming completing after losing the race is discarded, so it must not log a second timeout
            assertThatLogger(
                () -> warmingListener.onResponse(null),
                SearchRecoveryWarmingWaitService.class,
                new MockLog.UnseenEventExpectation(
                    "no timeout warning for the discarded event",
                    SearchRecoveryWarmingWaitService.class.getCanonicalName(),
                    WARN,
                    "Search shard recovery cache warming timed out"
                )
            );
        }
    }
}
