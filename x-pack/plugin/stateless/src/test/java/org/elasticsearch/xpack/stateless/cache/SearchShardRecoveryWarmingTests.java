/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsThreadPoolExecutor;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.instrumentation.HttpServerInstrumentation;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.telemetry.tracing.Tracer;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeout.TimeoutContext;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.CapturingScheduleThreadPool;
import org.elasticsearch.xpack.stateless.cache.WarmingTargets.WarmingTarget;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.mockito.Mockito;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.elasticsearch.cluster.metadata.Metadata.DEFAULT_PROJECT_ID;
import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.test.NodeRoles.onlyRole;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.assertSearchRecoveryAttributes;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.clusterStateInitializingSearchReplicaWithActivePeer;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.clusterStateOneSearchReplica;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.initializingSearchReplica;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.mockDirectory;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.mockIndexShard;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.newClusterSettings;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link SharedBlobCacheWarmingService#warmCacheForSearchShardRecovery} and the offline warming around it: what it warms,
 * and how it hands that warming to the wait of the recovery. How such a wait ends is covered by
 * {@link SearchRecoveryWarmingWaitServiceTests}, and the timeout calculation by {@link SearchRecoveryTimeoutCalculationServiceTests}.
 */
public class SearchShardRecoveryWarmingTests extends ESTestCase {

    private static TelemetryProvider telemetryProvider(MeterRegistry meterRegistry) {
        return new TelemetryProvider() {
            @Override
            public Tracer getTracer() {
                return Tracer.NOOP;
            }

            @Override
            public MeterRegistry getMeterRegistry() {
                return meterRegistry;
            }

            @Override
            public HttpServerInstrumentation getHttpServerInstrumentation() {
                return HttpServerInstrumentation.NOOP;
            }

            @Override
            public void attemptFlush() {}
        };
    }

    /**
     * {@link SharedBlobCacheWarmingService} with {@link SharedBlobCacheWarmingService#warmCacheForShardOpen} completing inline and
     * {@link SharedBlobCacheWarmingService#warmSearchCacheOffline} stubbed to wait on {@code blockWarmLatch}
     * before completing the listener, so that recorded warming-duration metrics are observably non-zero.
     */
    private static SharedBlobCacheWarmingService newWarmingService(
        ThreadPool threadPool,
        TelemetryProvider telemetryProvider,
        @Nullable CountDownLatch startWarmLatch,
        @Nullable CountDownLatch blockWarmLatch
    ) {
        return newWarmingService(threadPool, telemetryProvider, Settings.EMPTY, startWarmLatch, blockWarmLatch);
    }

    private static SharedBlobCacheWarmingService newWarmingService(
        ThreadPool threadPool,
        TelemetryProvider telemetryProvider,
        Settings settings,
        @Nullable CountDownLatch startWarmLatch,
        @Nullable CountDownLatch blockWarmLatch
    ) {
        ClusterSettings clusterSettings = newClusterSettings(settings);
        final var cacheService = Mockito.mock(StatelessSharedBlobCacheService.class);
        return new SharedBlobCacheWarmingService(
            cacheService,
            threadPool,
            telemetryProvider,
            clusterSettings,
            new SearchRecoveryTimeoutCalculationService(
                cacheService,
                threadPool,
                clusterSettings,
                onlyRole(DiscoveryNodeRole.SEARCH_ROLE),
                ByteSizeValue.ZERO,
                TelemetryProvider.NOOP
            )
        ) {
            @Override
            protected void warmCacheForShardOpen(
                WarmingType type,
                IndexShard indexShard,
                StatelessCompoundCommit commit,
                BlobStoreCacheDirectory directory,
                boolean preWarmForIdLookup,
                BooleanSupplier recoveryCancelled,
                ActionListener<Void> listener
            ) {
                listener.onResponse(null);
            }

            @Override
            protected void warmSearchCacheOffline(
                IndexShard indexShard,
                StatelessCompoundCommit commit,
                BlobStoreCacheDirectory directory,
                WarmingRatioProvider warmingRatioProvider,
                @Nullable WarmingTargets warmingTargets,
                BooleanSupplier recoveryCancelled,
                ActionListener<Void> listener
            ) {
                threadPool.generic().submit(() -> {
                    try {
                        if (startWarmLatch != null) {
                            startWarmLatch.countDown();
                        }
                        if (blockWarmLatch != null) {
                            blockWarmLatch.await();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    listener.onResponse(null);
                });
            }
        };
    }

    public void testWarmCacheForSearchShardRecoveryNullEndOffsetsUsesResumesRecoveryBeforeWarmingCompletes() throws Exception {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        long warmDurationMillis = randomLongBetween(50, 100);
        Settings threadPoolSettings = Settings.builder().put(ThreadPool.ESTIMATED_TIME_INTERVAL_SETTING.getKey(), 0).build();
        try (
            var threadPool = new TestThreadPool(
                getTestName(),
                threadPoolSettings,
                StatelessPlugin.statelessExecutorBuilders(Settings.EMPTY, true)
            )
        ) {
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            CountDownLatch startWarmLatch = new CountDownLatch(1);
            CountDownLatch blockWarmLatch = new CountDownLatch(1);
            var service = newWarmingService(threadPool, telemetryProvider(meterRegistry), startWarmLatch, blockWarmLatch);
            ClusterState state = clusterStateOneSearchReplica("idx", STARTED);
            ShardId shardId = new ShardId("idx", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
            ShardRouting self = state.routingTable(DEFAULT_PROJECT_ID).shardRoutingTable(shardId).replicaShards().getFirst();
            service.warmCacheForSearchShardRecovery(
                () -> state,
                mockIndexShard(self),
                null,
                mockDirectory(ByteSizeValue.ofGb(4).getBytes(), 0L, 0L),
                mock(WarmingRatioProvider.class),
                null,
                SourceShardWarmingInfo.NOT_REQUESTED,
                ActionListener.noop(),
                resume
            );
            // recovery is resumed
            assertTrue(resume.isDone());
            // make sure warming started running
            safeAwait(startWarmLatch);
            // warming still runs
            assertBusy(() -> assertThat(((EsThreadPoolExecutor) threadPool.generic()).getActiveCount(), equalTo(1)));
            Thread.sleep(warmDurationMillis);
            // warming is unblocked
            blockWarmLatch.countDown();
            safeGet(resume);
        }
        {
            List<Measurement> measurements = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryMetrics.WAIT_DURATION_METRIC);
            assertThat(measurements, hasSize(1));
            Measurement measurement = measurements.getFirst();
            assertThat(measurement.getDouble(), equalTo(0.0D));
            assertSearchRecoveryAttributes(measurement, SearchRecoveryWaitOutcome.NO_WAIT, TimeoutContext.SKIP, "<=10GiB");
        }
        Measurement warm = assertSingleDurationMeasurementAtLeast(
            meterRegistry,
            SearchRecoveryMetrics.WARM_DURATION_METRIC,
            warmDurationMillis
        );
        assertSearchRecoveryAttributes(warm, SearchRecoveryWaitOutcome.NO_WAIT, TimeoutContext.SKIP, "<=10GiB");
    }

    /**
     * Same routing layout as
     * {@link SearchRecoveryTimeoutCalculationServiceTests#testSearchRecoveryNonRelocationWaitsWhenAnotherActiveCopy}:
     * {@link ShardRoutingState#INITIALIZING} self search replica with a started search peer; warming uses the race listener
     * when {@code endOffsetsToWarm} is set.
     */
    public void testWarmCacheForSearchShardRecoveryWithReplica() throws Exception {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        long warmDurationMillis = randomLongBetween(50, 100);
        Settings threadPoolSettings = Settings.builder().put(ThreadPool.ESTIMATED_TIME_INTERVAL_SETTING.getKey(), 0).build();
        try (
            var threadPool = new TestThreadPool(
                getTestName(),
                threadPoolSettings,
                StatelessPlugin.statelessExecutorBuilders(Settings.EMPTY, true)
            )
        ) {
            CountDownLatch startWarmLatch = new CountDownLatch(1);
            CountDownLatch blockWarmLatch = new CountDownLatch(1);
            PlainActionFuture<Void> resume = new PlainActionFuture<>() {
                @Override
                public void onResponse(Void result) {
                    ThreadPool.assertCurrentThreadPool(ThreadPool.Names.GENERIC);
                    super.onResponse(result);
                }
            };
            var service = newWarmingService(threadPool, telemetryProvider(meterRegistry), startWarmLatch, blockWarmLatch);
            ClusterState state = clusterStateInitializingSearchReplicaWithActivePeer("idx");
            ShardId shardId = new ShardId("idx", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
            ShardRouting self = initializingSearchReplica(state, shardId);
            final var warmingTargets = new WarmingTargets();
            warmingTargets.add(
                new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)),
                WarmingTarget.withUnknownTimestamp(1L, 1L)
            );
            service.warmCacheForSearchShardRecovery(
                () -> state,
                mockIndexShard(self),
                null,
                mockDirectory(ByteSizeValue.ofGb(20).getBytes(), 0L, 0L),
                mock(WarmingRatioProvider.class),
                warmingTargets,
                SourceShardWarmingInfo.NOT_REQUESTED,
                ActionListener.noop(),
                resume
            );
            // recovery is NOT resumed
            assertFalse(resume.isDone());
            // make sure warming started running
            safeAwait(startWarmLatch);
            // warming still runs
            assertBusy(() -> assertThat(((EsThreadPoolExecutor) threadPool.generic()).getActiveCount(), equalTo(1)));
            Thread.sleep(warmDurationMillis);
            // warming is unblocked
            blockWarmLatch.countDown();
            safeGet(resume);
        }
        Measurement wait = assertSingleDurationMeasurementAtLeast(
            meterRegistry,
            SearchRecoveryMetrics.WAIT_DURATION_METRIC,
            warmDurationMillis
        );
        assertSearchRecoveryAttributes(
            wait,
            SearchRecoveryWaitOutcome.WARMING_COMPLETE,
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
            "<=50GiB"
        );
        Measurement warm = assertSingleDurationMeasurementAtLeast(
            meterRegistry,
            SearchRecoveryMetrics.WARM_DURATION_METRIC,
            warmDurationMillis
        );
        assertSearchRecoveryAttributes(
            warm,
            SearchRecoveryWaitOutcome.WARMING_COMPLETE,
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
            "<=50GiB"
        );
    }

    /**
     * Same shard layout as {@link SearchRecoveryTimeoutCalculationServiceTests#testSearchRecoverySkipsWhenOnlyPrimaryActive}:
     * {@link SearchRecoveryTimeoutCalculationService#searchRecoveryTimeout} skips, so {@code warmCacheForSearchShardRecovery} resumes
     * recovery synchronously (fire-and-forget warming) even when {@code endOffsetsToWarm} is set.
     */
    public void testWarmCacheForSearchShardRecoveryNoOtherActive() throws Exception {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        long warmDurationMillis = randomLongBetween(50, 100);
        Settings threadPoolSettings = Settings.builder().put(ThreadPool.ESTIMATED_TIME_INTERVAL_SETTING.getKey(), 0).build();
        try (
            var threadPool = new TestThreadPool(
                getTestName(),
                threadPoolSettings,
                StatelessPlugin.statelessExecutorBuilders(Settings.EMPTY, true)
            )
        ) {
            CountDownLatch startWarmLatch = new CountDownLatch(1);
            CountDownLatch blockWarmLatch = new CountDownLatch(1);
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            var service = newWarmingService(threadPool, telemetryProvider(meterRegistry), startWarmLatch, blockWarmLatch);
            ClusterState state = clusterStateOneSearchReplica("idx", INITIALIZING);
            ShardId shardId = new ShardId("idx", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
            ShardRouting self = state.routingTable(DEFAULT_PROJECT_ID).shardRoutingTable(shardId).replicaShards().getFirst();
            final var warmingTargets = new WarmingTargets();
            warmingTargets.add(
                new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)),
                WarmingTarget.withUnknownTimestamp(1L, 1L)
            );
            service.warmCacheForSearchShardRecovery(
                () -> state,
                mockIndexShard(self),
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                warmingTargets,
                SourceShardWarmingInfo.NOT_REQUESTED,
                ActionListener.noop(),
                resume
            );
            // recovery resumed (synchronously)
            assertTrue(resume.isDone());
            // make sure warming started running
            safeAwait(startWarmLatch);
            // warming still runs
            assertBusy(() -> assertThat(((EsThreadPoolExecutor) threadPool.generic()).getActiveCount(), equalTo(1)));
            Thread.sleep(warmDurationMillis);
            // warming is unblocked
            blockWarmLatch.countDown();
            safeGet(resume);
        }
        {
            List<Measurement> measurements = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryMetrics.WAIT_DURATION_METRIC);
            assertThat(measurements, hasSize(1));
            Measurement measurement = measurements.getFirst();
            assertThat(measurement.getDouble(), equalTo(0.0D));
            assertSearchRecoveryAttributes(measurement, SearchRecoveryWaitOutcome.NO_WAIT, TimeoutContext.SKIP, "<=100MiB");
        }
        Measurement warm = assertSingleDurationMeasurementAtLeast(
            meterRegistry,
            SearchRecoveryMetrics.WARM_DURATION_METRIC,
            warmDurationMillis
        );
        assertSearchRecoveryAttributes(warm, SearchRecoveryWaitOutcome.NO_WAIT, TimeoutContext.SKIP, "<=100MiB");
    }

    /**
     * Configures {@link SharedBlobCacheWarmingService#SEARCH_RECOVERY_WARMING_TIMEOUT_NON_RELOCATION_SETTING} (the timeout that applies
     * to this test's non-relocation, another-active-copy routing) so short that it always fires before the listener passed in
     * (simulating warming) is ever completed: the wait outcome must be {@code TIMEOUT_NOT_EXTENDED}, also on the warm duration recorded
     * once the warming finishes afterwards.
     */
    public void testWarmCacheForSearchShardRecoveryRecordsTimedOutOutcome() throws Exception {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        long waitMillis = randomLongBetween(1, 10);
        // only fire the timeout when the the test runs the captured command, so win the race against warming
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            CountDownLatch startWarmLatch = new CountDownLatch(1);
            CountDownLatch blockWarmLatch = new CountDownLatch(1);
            Settings settings = Settings.builder()
                .put(
                    SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_NON_RELOCATION_SETTING.getKey(),
                    TimeValue.timeValueMillis(waitMillis)
                )
                .build();
            var service = newWarmingService(threadPool, telemetryProvider(meterRegistry), settings, startWarmLatch, blockWarmLatch);
            ClusterState state = clusterStateInitializingSearchReplicaWithActivePeer("idx");
            ShardId shardId = new ShardId("idx", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
            ShardRouting self = initializingSearchReplica(state, shardId);
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var warmingTargets = new WarmingTargets();
            warmingTargets.add(
                new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)),
                new WarmingTarget(1L, 1L, 1L)
            );
            service.warmCacheForSearchShardRecovery(
                () -> state,
                mockIndexShard(self),
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                warmingTargets,
                SourceShardWarmingInfo.NOT_REQUESTED,
                ActionListener.noop(),
                resume
            );
            // make sure warming started running
            safeAwait(startWarmLatch);
            // warming is blocked and the timeout cannot fire on its own
            assertFalse(resume.isDone());

            // the timeout fires while warming is still blocked
            Runnable timeoutCommand = threadPool.scheduledCommand.get();
            assertNotNull(timeoutCommand);
            timeoutCommand.run();
            safeGet(resume);

            // warming is unblocked
            blockWarmLatch.countDown();
        }
        Measurement warm = assertSingleDurationMeasurementAtLeast(meterRegistry, SearchRecoveryMetrics.WARM_DURATION_METRIC, waitMillis);
        assertSearchRecoveryAttributes(
            warm,
            SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED,
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
            "<=100MiB"
        );
        Measurement wait = assertSingleDurationMeasurementAtLeast(meterRegistry, SearchRecoveryMetrics.WAIT_DURATION_METRIC, waitMillis);
        assertSearchRecoveryAttributes(
            wait,
            SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED,
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
            "<=100MiB"
        );
    }

    /**
     * Warming finishes, but the timeout fires before warming gets to end the recovery wait, so the timeout wins. The warm duration is
     * measured before the timeout fired, yet it must be attributed to the timeout like the wait duration.
     */
    public void testWarmDurationTakesOutcomeOfTimeoutThatWinsAfterWarmingFinished() {
        final var meterRegistry = new RecordingMeterRegistry();
        final long waitMillis = randomLongBetween(1, 10);
        final var settings = Settings.builder()
            .put(
                SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_NON_RELOCATION_SETTING.getKey(),
                TimeValue.timeValueMillis(waitMillis)
            )
            .build();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            final var scheduledTimeout = threadPool.scheduledCommand;
            final var clusterSettings = newClusterSettings(settings);
            final var cacheService = Mockito.mock(StatelessSharedBlobCacheService.class);
            final var service = new SharedBlobCacheWarmingService(
                cacheService,
                threadPool,
                telemetryProvider(meterRegistry),
                clusterSettings,
                new SearchRecoveryTimeoutCalculationService(
                    cacheService,
                    threadPool,
                    clusterSettings,
                    onlyRole(DiscoveryNodeRole.SEARCH_ROLE),
                    ByteSizeValue.ZERO,
                    TelemetryProvider.NOOP
                )
            ) {
                @Override
                protected void warmSearchCacheAndTimeIt(
                    IndexShard indexShard,
                    StatelessCompoundCommit commit,
                    BlobStoreCacheDirectory directory,
                    WarmingRatioProvider warmingRatioProvider,
                    @Nullable WarmingTargets warmingTargets,
                    Runnable onShardOpenReady,
                    SubscribableListener<SearchRecoveryMetricAttributes> warmDurationAttributes,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> fullWarmingListener
                ) {
                    super.warmSearchCacheAndTimeIt(
                        indexShard,
                        commit,
                        directory,
                        warmingRatioProvider,
                        warmingTargets,
                        onShardOpenReady,
                        warmDurationAttributes,
                        recoveryCancelled,
                        ActionListener.runBefore(fullWarmingListener, () -> scheduledTimeout.get().run())
                    );
                }

                @Override
                protected void warmCacheForShardOpen(
                    WarmingType type,
                    IndexShard indexShard,
                    StatelessCompoundCommit commit,
                    BlobStoreCacheDirectory directory,
                    boolean preWarmForIdLookup,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> listener
                ) {
                    listener.onResponse(null);
                }

                @Override
                protected void warmSearchCacheOffline(
                    IndexShard indexShard,
                    StatelessCompoundCommit commit,
                    BlobStoreCacheDirectory directory,
                    WarmingRatioProvider warmingRatioProvider,
                    @Nullable WarmingTargets warmingTargets,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> listener
                ) {
                    listener.onResponse(null);
                }
            };
            ClusterState state = clusterStateInitializingSearchReplicaWithActivePeer("idx");
            ShardId shardId = new ShardId("idx", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var warmingTargets = new WarmingTargets();
            warmingTargets.add(
                new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)),
                new WarmingTarget(1L, 1L, 1L)
            );
            service.warmCacheForSearchShardRecovery(
                () -> state,
                mockIndexShard(initializingSearchReplica(state, shardId)),
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                warmingTargets,
                SourceShardWarmingInfo.NOT_REQUESTED,
                ActionListener.noop(),
                resume
            );
            safeGet(resume);
        }
        final List<Measurement> warm = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryMetrics.WARM_DURATION_METRIC);
        assertThat(warm, hasSize(1));
        // measured when warming finished, before the timeout advanced the simulated time
        assertThat(warm.getFirst().getDouble(), equalTo(0.0D));
        assertSearchRecoveryAttributes(
            warm.getFirst(),
            SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED,
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
            "<=100MiB"
        );
        Measurement wait = assertSingleDurationMeasurementAtLeast(meterRegistry, SearchRecoveryMetrics.WAIT_DURATION_METRIC, waitMillis);
        assertSearchRecoveryAttributes(
            wait,
            SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED,
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
            "<=100MiB"
        );
    }

    /// When the recovery is cancelled while it waits for warming, the warming should stop too, instead of reading from the object store
    /// for a recovery that is going to fail. The wait ending does not stop it: the wait sets a "recovery cancelled" signal, and the warming
    /// checks that signal. This test checks that [SharedBlobCacheWarmingService#warmCacheForSearchShardRecovery] gives both warmings the
    /// signal that the wait sets, and not some other one.
    public void testRecoveryCancellationRequestSignalsAllWarmingTheRecoveryWaitsOn() {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.start();
            final var warmForShardOpenSignal = fixture.warmForShardOpenRecoveryCancelled.get();
            final var warmOfflineSignal = fixture.warmOfflineRecoveryCancelled.get();
            assertThat(warmForShardOpenSignal.getAsBoolean(), is(false));
            assertThat(warmOfflineSignal.getAsBoolean(), is(false));

            fixture.service.onRecoveryCancellationRequested(fixture.indexShard);

            safeGet(fixture.fullWarming);
            assertThat(warmForShardOpenSignal.getAsBoolean(), is(true));
            assertThat(warmOfflineSignal.getAsBoolean(), is(true));

            // the warmings that lost the race complete afterwards: they must not change the outcome of the wait that the cancellation
            // ended, and the warm duration, recorded only once they are both done, takes that outcome too
            fixture.warmForShardOpenListener().onResponse(null);
            fixture.warmOfflineListener().onResponse(null);
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.RECOVERY_CANCELLED);
            fixture.assertSingleWarmDurationOutcome(SearchRecoveryWaitOutcome.RECOVERY_CANCELLED);
        }
    }

    public void testShardSizeBucket() {
        assertThat(SearchRecoveryMetricAttributes.shardSizeBucket(0L), equalTo("<=100MiB"));
        assertThat(SearchRecoveryMetricAttributes.shardSizeBucket(ByteSizeValue.ofMb(100).getBytes()), equalTo("<=100MiB"));
        assertThat(SearchRecoveryMetricAttributes.shardSizeBucket(ByteSizeValue.ofMb(100).getBytes() + 1), equalTo("<=1GiB"));
        assertThat(SearchRecoveryMetricAttributes.shardSizeBucket(ByteSizeValue.ofGb(1).getBytes()), equalTo("<=1GiB"));
        assertThat(SearchRecoveryMetricAttributes.shardSizeBucket(ByteSizeValue.ofGb(1).getBytes() + 1), equalTo("<=10GiB"));
        assertThat(SearchRecoveryMetricAttributes.shardSizeBucket(ByteSizeValue.ofGb(10).getBytes()), equalTo("<=10GiB"));
        assertThat(SearchRecoveryMetricAttributes.shardSizeBucket(ByteSizeValue.ofGb(10).getBytes() + 1), equalTo("<=50GiB"));
        assertThat(SearchRecoveryMetricAttributes.shardSizeBucket(ByteSizeValue.ofGb(50).getBytes()), equalTo("<=50GiB"));
        assertThat(SearchRecoveryMetricAttributes.shardSizeBucket(ByteSizeValue.ofGb(50).getBytes() + 1), equalTo(">50GiB"));
        assertThat(
            SearchRecoveryMetricAttributes.shardSizeBucket(ByteSizeValue.ofTb(randomIntBetween(1, 100)).getBytes()),
            equalTo(">50GiB")
        );
    }

    public void testTwoPhaseWarmingCompletesShardOpenReadyBeforeOffline() {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.start();
            assertNotNull(fixture.warmForShardOpenListener());
            assertNotNull(fixture.warmOfflineListener());
            assertFalse(fixture.shardOpenReady.isDone());
            assertFalse(fixture.fullWarming.isDone());
            assertTrue(fixture.isAwaitingWarming());

            fixture.warmForShardOpenListener().onResponse(null);
            safeGet(fixture.shardOpenReady);
            assertFalse(fixture.fullWarming.isDone());
            assertTrue(fixture.isAwaitingWarming());

            fixture.warmOfflineListener().onResponse(null);
            safeGet(fixture.fullWarming);
            fixture.assertBothRanOnGenericInOrder();
            assertFalse(fixture.isAwaitingWarming());
            assertTrue(fixture.awaitingWarmingEmpty());
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.WARMING_COMPLETE);
            fixture.assertSingleWarmDurationOutcome(SearchRecoveryWaitOutcome.WARMING_COMPLETE);
        }
    }

    public void testTwoPhaseWarmingWhenOfflineFinishesBeforeShardOpenReady() {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.holdShardOpenReady();
            fixture.start();
            fixture.warmOfflineListener().onResponse(null);
            assertFalse(fixture.shardOpenReady.isDone());
            assertFalse(fixture.fullWarming.isDone());
            assertTrue(fixture.isAwaitingWarming());

            fixture.warmForShardOpenListener().onResponse(null);
            fixture.awaitShardOpenReadyEntered();
            assertFalse(
                "expected fullWarming to wait until shardOpenReady returns, but fullWarming completed early",
                fixture.fullWarming.isDone()
            );
            assertThat(fixture.fullWarmingCalls.get(), equalTo(0));

            fixture.releaseShardOpenReady();
            safeGet(fixture.shardOpenReady);
            safeGet(fixture.fullWarming);
            fixture.assertBothRanOnGenericInOrder();
            assertTrue(fixture.awaitingWarmingEmpty());
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.WARMING_COMPLETE);
            fixture.assertSingleWarmDurationOutcome(SearchRecoveryWaitOutcome.WARMING_COMPLETE);
        }
    }

    public void testSharedTimeoutUnblocksBothListenersOnce() {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.holdShardOpenReady();
            fixture.start();
            assertFalse(fixture.shardOpenReady.isDone());
            assertFalse(fixture.fullWarming.isDone());

            fixture.timeoutCommand().run();
            fixture.awaitShardOpenReadyEntered();
            assertFalse(
                "expected fullWarming to wait until shardOpenReady returns, but fullWarming completed early",
                fixture.fullWarming.isDone()
            );
            assertThat(fixture.fullWarmingCalls.get(), equalTo(0));

            fixture.releaseShardOpenReady();
            safeGet(fixture.shardOpenReady);
            safeGet(fixture.fullWarming);
            fixture.assertBothRanOnGenericInOrder();
            assertTrue(fixture.awaitingWarmingEmpty());

            // Late background completion after timeout must be a no-op.
            assertThat(fixture.warmDurations(), empty());
            fixture.warmForShardOpenListener().onResponse(null);
            fixture.warmOfflineListener().onResponse(null);
            fixture.close();
            fixture.assertEachListenerCalledOnce();
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED);
            fixture.assertSingleWarmDurationOutcome(SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED);
        }
    }

    public void testTimeoutBetweenShardOpenAndOfflineWarmingUnblocksFullWarmingOnce() {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.start();
            fixture.warmForShardOpenListener().onResponse(null);
            safeGet(fixture.shardOpenReady);
            assertFalse(fixture.fullWarming.isDone());
            assertTrue(fixture.isAwaitingWarming());

            fixture.timeoutCommand().run();

            safeGet(fixture.fullWarming);
            fixture.assertBothRanOnGenericInOrder();
            assertTrue(fixture.awaitingWarmingEmpty());

            fixture.warmOfflineListener().onResponse(null);
            fixture.close();
            fixture.assertEachListenerCalledOnce();
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED);
            fixture.assertSingleWarmDurationOutcome(SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED);
        }
    }

    /// Closing the shard ends the recovery wait while warming carries on in the background. The warm duration, recorded once that
    /// warming finishes, takes the `SHARD_CLOSED` outcome that ended the wait, like the wait duration.
    public void testShardClosingDuringTwoPhaseWarmingAttributesWarmDurationToShardClosed() {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.start();
            assertTrue(fixture.isAwaitingWarming());

            fixture.service.onShardClosing(fixture.indexShard);
            safeGet(fixture.shardOpenReady);
            safeGet(fixture.fullWarming);
            fixture.assertBothRanOnGenericInOrder();
            assertTrue(fixture.awaitingWarmingEmpty());
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.SHARD_CLOSED);
            assertThat(fixture.warmDurations(), empty());

            fixture.warmForShardOpenListener().onResponse(null);
            fixture.warmOfflineListener().onResponse(null);
            fixture.close();
            fixture.assertEachListenerCalledOnce();
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.SHARD_CLOSED);
            fixture.assertSingleWarmDurationOutcome(SearchRecoveryWaitOutcome.SHARD_CLOSED);
        }
    }

    public void testShardOpenAndOfflineWarmingFailureRouting() {
        final boolean failWarmForShardOpen = randomBoolean();
        final boolean completeOfflineFirst = randomBoolean();
        final var failure = new ElasticsearchException(randomAlphaOfLength(10));
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.holdShardOpenReady();
            fixture.start();
            Runnable completeWarmForShardOpen = failWarmForShardOpen
                ? () -> fixture.warmForShardOpenListener().onFailure(failure)
                : () -> fixture.warmForShardOpenListener().onResponse(null);
            Runnable completeWarmOffline = failWarmForShardOpen
                ? () -> fixture.warmOfflineListener().onResponse(null)
                : () -> fixture.warmOfflineListener().onFailure(failure);

            if (completeOfflineFirst) {
                completeWarmOffline.run();
                completeWarmForShardOpen.run();
            } else {
                completeWarmForShardOpen.run();
                completeWarmOffline.run();
            }

            fixture.awaitShardOpenReadyEntered();
            assertFalse(
                "expected fullWarming failure to wait until shardOpenReady returns, but fullWarming completed early",
                fixture.fullWarming.isDone()
            );
            assertThat(fixture.fullWarmingCalls.get(), equalTo(0));

            fixture.releaseShardOpenReady();
            safeGet(fixture.shardOpenReady);
            Exception thrown = expectThrows(ElasticsearchException.class, () -> fixture.fullWarming.actionGet(SAFE_AWAIT_TIMEOUT));
            assertSame(failure, thrown);
            fixture.assertBothRanOnGenericInOrder();
            assertTrue(fixture.awaitingWarmingEmpty());
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.WARMING_COMPLETE);
            fixture.assertSingleWarmDurationOutcome(SearchRecoveryWaitOutcome.WARMING_COMPLETE);
        }
    }

    public void testStartAndAwaitSearchRecoveryOfflineWarming() throws Exception {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.startWithEarlyEngineOpen();
            assertTrue(fixture.service.pendingOfflineWarmings.containsKey(fixture.indexShard));
            assertTrue(fixture.isAwaitingWarming());

            // Shard-open warming completes while offline warming is still in flight.
            fixture.warmForShardOpenListener().onResponse(null);
            safeGet(fixture.shardOpenReady);
            assertThat(fixture.shardOpenReadyExecutor.get(), equalTo(ThreadPool.Names.GENERIC));
            assertTrue(
                "pending entry must stay until offline warming completes",
                fixture.service.pendingOfflineWarmings.containsKey(fixture.indexShard)
            );
            assertTrue(fixture.isAwaitingWarming());

            final var offlineWarmingAwait = new PlainActionFuture<Void>();
            fixture.service.awaitSearchRecoveryOfflineWarming(fixture.indexShard, offlineWarmingAwait);
            assertFalse("await must stay pending while offline warming is running", offlineWarmingAwait.isDone());

            fixture.warmOfflineListener().onResponse(null);
            safeGet(offlineWarmingAwait);
            assertBusy(() -> assertTrue(fixture.service.pendingOfflineWarmings.isEmpty()));
            assertTrue(fixture.awaitingWarmingEmpty());
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.WARMING_COMPLETE);
        }
    }

    public void testAwaitSearchRecoveryOfflineWarmingCompletesImmediatelyWhenWarmingAlreadyFinished() throws Exception {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.startWithEarlyEngineOpen();

            // Both shard-open and offline warming finish before awaitSearchRecoveryOfflineWarming is called
            // (this also verifies automatic cleanup with no explicit abort if await is never called).
            fixture.warmForShardOpenListener().onResponse(null);
            safeGet(fixture.shardOpenReady);
            assertTrue(fixture.service.pendingOfflineWarmings.containsKey(fixture.indexShard));
            fixture.warmOfflineListener().onResponse(null);
            assertBusy(() -> assertTrue(fixture.service.pendingOfflineWarmings.isEmpty()));
            assertTrue(fixture.awaitingWarmingEmpty());
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.WARMING_COMPLETE);

            final var offlineWarmingAwait = new PlainActionFuture<Void>();
            fixture.service.awaitSearchRecoveryOfflineWarming(fixture.indexShard, offlineWarmingAwait);
            assertTrue("await must complete immediately when offline warming already finished", offlineWarmingAwait.isDone());
            safeGet(offlineWarmingAwait);
        }
    }

    public void testEarlyEngineOpenTimeoutCompletesAwaitAndCleansUpPendingEntry() throws Exception {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.startWithEarlyEngineOpen();

            fixture.warmForShardOpenListener().onResponse(null);
            safeGet(fixture.shardOpenReady);

            final var offlineWarmingAwait = new PlainActionFuture<Void>();
            fixture.service.awaitSearchRecoveryOfflineWarming(fixture.indexShard, offlineWarmingAwait);
            assertFalse(offlineWarmingAwait.isDone());

            fixture.timeoutCommand().run();
            safeGet(offlineWarmingAwait);
            assertBusy(() -> assertTrue(fixture.service.pendingOfflineWarmings.isEmpty()));
            assertTrue(fixture.awaitingWarmingEmpty());

            // Late offline warming completion after timeout must be a no-op.
            fixture.warmOfflineListener().onResponse(null);
            assertTrue(fixture.service.pendingOfflineWarmings.isEmpty());
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED);
        }
    }

    public void testAwaitSearchRecoveryOfflineWarmingFailsWhenShardClosesDuringOfflineWarming() throws Exception {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.startWithEarlyEngineOpen();

            fixture.warmForShardOpenListener().onResponse(null);
            safeGet(fixture.shardOpenReady);

            final var offlineWarmingAwait = new PlainActionFuture<Void>();
            fixture.service.awaitSearchRecoveryOfflineWarming(fixture.indexShard, offlineWarmingAwait);
            assertFalse(offlineWarmingAwait.isDone());

            // Shard closes while offline warming is in flight; once warming drains, await fails fast with
            // IndexShardClosedException instead of continuing to PIT handoff.
            when(fixture.indexShard.state()).thenReturn(IndexShardState.CLOSED);
            fixture.warmOfflineListener().onResponse(null);
            expectThrows(IndexShardClosedException.class, () -> offlineWarmingAwait.actionGet(SAFE_AWAIT_TIMEOUT));
            assertBusy(() -> assertTrue(fixture.service.pendingOfflineWarmings.isEmpty()));

            // Calling await on a closed shard when no pending entry exists also fails fast.
            final var awaitAfterCleanup = new PlainActionFuture<Void>();
            fixture.service.awaitSearchRecoveryOfflineWarming(fixture.indexShard, awaitAfterCleanup);
            expectThrows(IndexShardClosedException.class, () -> awaitAfterCleanup.actionGet(SAFE_AWAIT_TIMEOUT));
        }
    }

    public void testEarlyEngineOpenNoWaitCleansUpPendingEntry() throws Exception {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            // Exercise the worst-case ordering of the NO_WAIT race where awaitSearchRecoveryOfflineWarming runs
            // before warmCacheForSearchShardRecovery invokes fullWarmingListener (in production this is a concurrent race
            // on the generic executor).
            final var offlineWarmingAwait = new PlainActionFuture<Void>();
            final var shardOpenDone = new PlainActionFuture<Void>();
            fixture.service.startSearchRecoveryWarmingWithEarlyEngineOpen(
                () -> fixture.state,
                fixture.indexShard,
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                null,
                SourceShardWarmingInfo.NOT_REQUESTED,
                ActionListener.wrap(ignored -> {
                    fixture.service.awaitSearchRecoveryOfflineWarming(fixture.indexShard, offlineWarmingAwait);
                    shardOpenDone.onResponse(null);
                }, shardOpenDone::onFailure)
            );
            safeGet(shardOpenDone);
            safeGet(offlineWarmingAwait);
            assertBusy(() -> assertTrue(fixture.service.pendingOfflineWarmings.isEmpty()));
            // null end targets mean no warming plan was computed, so the recovery wait is skipped rather than timed
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.NO_WAIT, TimeoutContext.SKIP);
        }
    }

    public void testOfflineWarmingFailureDoesNotFailRecovery() throws Exception {
        try (var fixture = new TwoPhaseWarmingFixture(getTestName())) {
            fixture.startWithEarlyEngineOpen();

            fixture.warmForShardOpenListener().onResponse(null);
            safeGet(fixture.shardOpenReady);

            final var offlineWarmingAwait = new PlainActionFuture<Void>();
            fixture.service.awaitSearchRecoveryOfflineWarming(fixture.indexShard, offlineWarmingAwait);
            assertFalse(offlineWarmingAwait.isDone());

            final Exception failure = randomFrom(
                new AlreadyClosedException("File chunk is evicted"),
                new RuntimeException("simulated warming failure")
            );
            fixture.warmOfflineListener().onFailure(failure);
            safeGet(offlineWarmingAwait);
            assertBusy(() -> assertTrue(fixture.service.pendingOfflineWarmings.isEmpty()));
            assertTrue(fixture.awaitingWarmingEmpty());
            fixture.assertSingleWaitOutcome(SearchRecoveryWaitOutcome.WARMING_COMPLETE);
        }
    }

    private static final class TwoPhaseWarmingFixture implements AutoCloseable {
        final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        final CapturingScheduleThreadPool threadPool;
        final SharedBlobCacheWarmingService service;
        final ClusterState state;
        final IndexShard indexShard;
        final AtomicReference<ActionListener<Void>> warmForShardOpenListener = new AtomicReference<>();
        final AtomicReference<ActionListener<Void>> warmOfflineListener = new AtomicReference<>();
        // the signal that each of the two warmings is given to stop early when the recovery that waits on it is cancelled
        final AtomicReference<BooleanSupplier> warmForShardOpenRecoveryCancelled = new AtomicReference<>();
        final AtomicReference<BooleanSupplier> warmOfflineRecoveryCancelled = new AtomicReference<>();
        final AtomicReference<String> shardOpenReadyExecutor = new AtomicReference<>();
        final AtomicReference<String> fullWarmingExecutor = new AtomicReference<>();
        final AtomicInteger shardOpenReadyCalls = new AtomicInteger();
        final AtomicInteger fullWarmingCalls = new AtomicInteger();
        final AtomicBoolean shardOpenReadyFinished = new AtomicBoolean(false);
        final AtomicBoolean fullWarmingSawShardOpenReadyFinished = new AtomicBoolean(false);
        final AtomicReference<CountDownLatch> shardOpenReadyEntered = new AtomicReference<>();
        final AtomicReference<CountDownLatch> allowShardOpenReadyFinish = new AtomicReference<>();
        final AtomicBoolean closed = new AtomicBoolean(false);
        final PlainActionFuture<Void> shardOpenReady = new PlainActionFuture<>() {
            @Override
            public void onResponse(Void result) {
                shardOpenReadyCalls.incrementAndGet();
                shardOpenReadyExecutor.set(EsExecutors.executorName(Thread.currentThread()));
                CountDownLatch entered = shardOpenReadyEntered.get();
                if (entered != null) {
                    entered.countDown();
                    safeAwait(allowShardOpenReadyFinish.get());
                }
                shardOpenReadyFinished.set(true);
                super.onResponse(result);
            }
        };
        final PlainActionFuture<Void> fullWarming = new PlainActionFuture<>() {
            @Override
            public void onResponse(Void result) {
                fullWarmingCalls.incrementAndGet();
                fullWarmingExecutor.set(EsExecutors.executorName(Thread.currentThread()));
                fullWarmingSawShardOpenReadyFinished.set(shardOpenReadyFinished.get());
                super.onResponse(result);
            }

            @Override
            public void onFailure(Exception e) {
                fullWarmingCalls.incrementAndGet();
                fullWarmingExecutor.set(EsExecutors.executorName(Thread.currentThread()));
                fullWarmingSawShardOpenReadyFinished.set(shardOpenReadyFinished.get());
                super.onFailure(e);
            }
        };

        TwoPhaseWarmingFixture(String testName) {
            final var clusterSettings = newClusterSettings(
                Settings.builder()
                    .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), false)
                    .build()
            );
            final var cacheService = Mockito.mock(StatelessSharedBlobCacheService.class);
            this.state = clusterStateInitializingSearchReplicaWithActivePeer("idx");
            ShardId shardId = new ShardId("idx", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
            this.indexShard = mockIndexShard(initializingSearchReplica(state, shardId));
            when(this.indexShard.state()).thenReturn(IndexShardState.RECOVERING);
            this.threadPool = new CapturingScheduleThreadPool(testName);
            this.service = new SharedBlobCacheWarmingService(
                cacheService,
                threadPool,
                telemetryProvider(meterRegistry),
                clusterSettings,
                new SearchRecoveryTimeoutCalculationService(
                    cacheService,
                    threadPool,
                    clusterSettings,
                    onlyRole(DiscoveryNodeRole.SEARCH_ROLE),
                    ByteSizeValue.ZERO,
                    TelemetryProvider.NOOP
                )
            ) {
                @Override
                protected void warmCacheForShardOpen(
                    WarmingType type,
                    IndexShard indexShard,
                    StatelessCompoundCommit commit,
                    BlobStoreCacheDirectory directory,
                    boolean preWarmForIdLookup,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> listener
                ) {
                    warmForShardOpenRecoveryCancelled.set(recoveryCancelled);
                    assertTrue(
                        "expected a single warmCacheForShardOpen call, but it was called more than once",
                        warmForShardOpenListener.compareAndSet(null, listener)
                    );
                }

                @Override
                protected void warmSearchCacheOffline(
                    IndexShard indexShard,
                    StatelessCompoundCommit commit,
                    BlobStoreCacheDirectory directory,
                    WarmingRatioProvider warmingRatioProvider,
                    @Nullable WarmingTargets warmingTargets,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> listener
                ) {
                    assertNotNull(
                        "expected warmCacheForShardOpen to be called before warmSearchCacheOffline, but it had not been called",
                        warmForShardOpenListener.get()
                    );
                    warmOfflineRecoveryCancelled.set(recoveryCancelled);
                    assertTrue(
                        "expected a single warmSearchCacheOffline call, but it was called more than once",
                        warmOfflineListener.compareAndSet(null, listener)
                    );
                }
            };
        }

        void start() {
            final var warmingTargets = new WarmingTargets();
            warmingTargets.add(
                new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)),
                WarmingTarget.withUnknownTimestamp(1L, 1L)
            );
            service.warmCacheForSearchShardRecovery(
                () -> state,
                indexShard,
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                warmingTargets,
                SourceShardWarmingInfo.NOT_REQUESTED,
                shardOpenReady,
                fullWarming
            );
        }

        void startWithEarlyEngineOpen() {
            final var warmingTargets = new WarmingTargets();
            warmingTargets.add(
                new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)),
                WarmingTarget.withUnknownTimestamp(1L, 1L)
            );
            service.startSearchRecoveryWarmingWithEarlyEngineOpen(
                () -> state,
                indexShard,
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                warmingTargets,
                SourceShardWarmingInfo.NOT_REQUESTED,
                shardOpenReady
            );
        }

        void holdShardOpenReady() {
            shardOpenReadyEntered.set(new CountDownLatch(1));
            allowShardOpenReadyFinish.set(new CountDownLatch(1));
        }

        void awaitShardOpenReadyEntered() {
            safeAwait(shardOpenReadyEntered.get());
        }

        void releaseShardOpenReady() {
            allowShardOpenReadyFinish.get().countDown();
        }

        ActionListener<Void> warmForShardOpenListener() {
            return warmForShardOpenListener.get();
        }

        ActionListener<Void> warmOfflineListener() {
            return warmOfflineListener.get();
        }

        Runnable timeoutCommand() {
            Runnable command = threadPool.scheduledCommand.get();
            assertNotNull(command);
            return command;
        }

        boolean isAwaitingWarming() {
            return service.recoveryWaitService.shardsAwaitingRecoveryWarming.containsKey(indexShard);
        }

        boolean awaitingWarmingEmpty() {
            return service.recoveryWaitService.shardsAwaitingRecoveryWarming.isEmpty();
        }

        void assertBothRanOnGenericInOrder() {
            assertThat(shardOpenReadyExecutor.get(), equalTo(ThreadPool.Names.GENERIC));
            assertThat(fullWarmingExecutor.get(), equalTo(ThreadPool.Names.GENERIC));
            assertTrue(
                "expected shardOpenReady to finish before fullWarming, but fullWarming ran first",
                fullWarmingSawShardOpenReadyFinished.get()
            );
        }

        void assertEachListenerCalledOnce() {
            assertThat(shardOpenReadyCalls.get(), equalTo(1));
            assertThat(fullWarmingCalls.get(), equalTo(1));
        }

        void assertSingleWaitOutcome(SearchRecoveryWaitOutcome expected) {
            assertSingleWaitOutcome(expected, TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY);
        }

        void assertSingleWaitOutcome(SearchRecoveryWaitOutcome expected, TimeoutContext expectedTimeoutContext) {
            List<Measurement> measurements = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryMetrics.WAIT_DURATION_METRIC);
            assertThat(measurements, hasSize(1));
            assertSearchRecoveryAttributes(measurements.getFirst(), expected, expectedTimeoutContext, "<=100MiB");
        }

        List<Measurement> warmDurations() {
            return meterRegistry.getRecorder().getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryMetrics.WARM_DURATION_METRIC);
        }

        void assertSingleWarmDurationOutcome(SearchRecoveryWaitOutcome expected) {
            assertThat(warmDurations(), hasSize(1));
            assertSearchRecoveryAttributes(
                warmDurations().getFirst(),
                expected,
                TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
                "<=100MiB"
            );
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                CountDownLatch release = allowShardOpenReadyFinish.get();
                if (release != null) {
                    release.countDown();
                }
                threadPool.close();
            }
        }
    }

    /**
     * Asserts that exactly one measurement was recorded for {@code metricName} and that its value (in seconds) is at least
     * {@code minMillis} (the artificial delay every caller injects via {@link #newWarmingService}) and, generously,
     * under a minute (catches gross unit/overflow errors without being sensitive to CI slowness). Returns the measurement so callers
     * can additionally assert on its attributes.
     */
    private static Measurement assertSingleDurationMeasurementAtLeast(
        RecordingMeterRegistry meterRegistry,
        String metricName,
        long minMillis
    ) {
        List<Measurement> measurements = meterRegistry.getRecorder().getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, metricName);
        assertThat(measurements, hasSize(1));
        Measurement measurement = measurements.getFirst();
        assertThat(measurement.getDouble(), greaterThanOrEqualTo(minMillis / 1000.0));
        assertThat(measurement.getDouble(), lessThan(TimeValue.timeValueMinutes(1).millis() / 1000.0));
        return measurement;
    }
}
