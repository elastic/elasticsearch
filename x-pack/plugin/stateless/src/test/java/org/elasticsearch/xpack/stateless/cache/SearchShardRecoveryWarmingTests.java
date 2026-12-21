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
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.EsThreadPoolExecutor;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.instrumentation.HttpServerInstrumentation;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.telemetry.tracing.Tracer;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeout.TimeoutContext;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.WarmTarget;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.logging.log4j.Level.INFO;
import static org.apache.logging.log4j.Level.WARN;
import static org.elasticsearch.cluster.metadata.Metadata.DEFAULT_PROJECT_ID;
import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.test.MockLog.assertThatLogger;
import static org.elasticsearch.test.NodeRoles.onlyRole;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.clusterStateInitializingSearchReplicaWithActivePeer;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.clusterStateOneSearchReplica;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.initializingSearchReplica;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.mockIndexShard;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_LOG_FIELD_PREFIX;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link SharedBlobCacheWarmingService#warmCacheForSearchShardRecovery} and
 * {@link SharedBlobCacheWarmingService#searchRecoveryWarmingListener}. The timeout calculation itself is covered by
 * {@link SearchRecoveryTimeoutCalculationServiceTests}.
 */
public class SearchShardRecoveryWarmingTests extends ESTestCase {

    /** For tests in which the cluster state supplier given to the warming listener is never called. */
    private static final Supplier<ClusterState> UNUSED_CLUSTER_STATE_SUPPLIER = () -> {
        fail("Cluster state called unexpectedly");
        return null;
    };

    /// For tests that do not look at whether the recovery was cancelled: the callback given to the warming listener does nothing.
    private static final Runnable IGNORE_RECOVERY_CANCELLED = () -> {};

    private static Set<Setting<?>> warmingServiceSettings() {
        return Stream.concat(
            ClusterSettings.BUILT_IN_CLUSTER_SETTINGS.stream(),
            Stream.of(
                SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP,
                SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_OPEN_ENGINE_DURING_WARMING_ENABLED_SETTING,
                SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_WITH_SHUTDOWN_SETTING,
                SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_SETTING,
                SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_NON_RELOCATION_SETTING,
                SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RESHARD_TARGET_SETTING,
                SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_GRACE_PERIOD_CAP_SETTING,
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING,
                SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_SOURCE_SHUTDOWN_SHARE_FACTOR_SETTING,
                SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_CACHE_RATIO_SETTING,
                SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_FILTER_SOURCE_SHARDS_BY_TARGET_SETTING,
                SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING,
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING,
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING,
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_SHARE_SLOTS_WITH_SHUTTING_DOWN_NODES_SETTING,
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_OTHER_NODE_SHUTDOWN_GRACE_ELAPSED_TIMEOUT_SETTING,
                DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING,
                SharedBlobCacheWarmingService.UPLOAD_PREWARM_MAX_SIZE_SETTING,
                SharedBlobCacheWarmingService.WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING,
                SharedBlobCacheWarmingService.WARM_BYTE_RANGE_PER_FILE_CONCURRENCY_SETTING,
                SharedBlobCacheWarmingService.PREWARM_INDEX_SHARD_FOR_ID_LOOKUPS_SETTING
            )
        ).collect(Collectors.toSet());
    }

    private static ClusterSettings newClusterSettings(Settings settings) {
        return new ClusterSettings(settings, warmingServiceSettings());
    }

    private static SharedBlobCacheWarmingService newWarmingService(ThreadPool threadPool) {
        return newWarmingService(threadPool, TelemetryProvider.NOOP);
    }

    private static SharedBlobCacheWarmingService newWarmingService(ThreadPool threadPool, TelemetryProvider telemetryProvider) {
        return newWarmingService(threadPool, telemetryProvider, null, null);
    }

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
                Type type,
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
                @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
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

    /**
     * A stand-in for the directory being warmed. {@link SharedBlobCacheWarmingService#searchRecoveryWarmingListener} only reads two
     * counters off it, but the real {@link BlobStoreCacheDirectory} implementations need a live shared blob cache, an object store and a
     * commit installed via {@code updateCommit} before those counters mean anything, none of which these tests set up. The warmed-bytes
     * counter is stubbed with two consecutive values: the baseline read when the listener is built, then the value read when the timeout
     * fires.
     */
    private static BlobStoreCacheDirectory mockDirectory(long dataSetSizeInBytes, long bytesWarmedAtStart, long bytesWarmedAtTimeout) {
        BlobStoreCacheDirectory directory = mock(BlobStoreCacheDirectory.class);
        when(directory.estimateDataSetSizeInBytes()).thenReturn(dataSetSizeInBytes);
        when(directory.totalBytesWarmedFromObjectStore()).thenReturn(bytesWarmedAtStart, bytesWarmedAtTimeout);
        return directory;
    }

    /** A {@link #mockDirectory} with zeroed counters, for tests that do not assert on the timeout log message. */
    private static BlobStoreCacheDirectory mockDirectory() {
        return mockDirectory(0L, 0L, 0L);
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
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
            assertThat(measurements, hasSize(1));
            Measurement measurement = measurements.getFirst();
            assertThat(measurement.getDouble(), equalTo(0.0D));
            assertSearchRecoveryAttributes(measurement, SearchRecoveryWaitOutcome.NO_WAIT, TimeoutContext.SKIP, "<=10GiB");
        }
        Measurement warm = assertSingleDurationMeasurementAtLeast(
            meterRegistry,
            SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WARM_DURATION_METRIC,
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
            service.warmCacheForSearchShardRecovery(
                () -> state,
                mockIndexShard(self),
                null,
                mockDirectory(ByteSizeValue.ofGb(20).getBytes(), 0L, 0L),
                mock(WarmingRatioProvider.class),
                Map.of(
                    new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)),
                    WarmTarget.withUnknownTimestamp(1L, 1L)
                ),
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
            SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC,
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
            SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WARM_DURATION_METRIC,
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
            service.warmCacheForSearchShardRecovery(
                () -> state,
                mockIndexShard(self),
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                Map.of(
                    new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)),
                    WarmTarget.withUnknownTimestamp(1L, 1L)
                ),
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
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
            assertThat(measurements, hasSize(1));
            Measurement measurement = measurements.getFirst();
            assertThat(measurement.getDouble(), equalTo(0.0D));
            assertSearchRecoveryAttributes(measurement, SearchRecoveryWaitOutcome.NO_WAIT, TimeoutContext.SKIP, "<=100MiB");
        }
        Measurement warm = assertSingleDurationMeasurementAtLeast(
            meterRegistry,
            SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WARM_DURATION_METRIC,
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
    public void testSearchRecoveryWarmingListenerRecordsTimedOutOutcome() throws Exception {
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
            service.warmCacheForSearchShardRecovery(
                () -> state,
                mockIndexShard(self),
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                Map.of(new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)), new WarmTarget(1L, 1L, 1L)),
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
        Measurement warm = assertSingleDurationMeasurementAtLeast(
            meterRegistry,
            SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WARM_DURATION_METRIC,
            waitMillis
        );
        assertSearchRecoveryAttributes(
            warm,
            SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED,
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
            "<=100MiB"
        );
        Measurement wait = assertSingleDurationMeasurementAtLeast(
            meterRegistry,
            SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC,
            waitMillis
        );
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
                    @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
                    Runnable onShardOpenReady,
                    SubscribableListener<Map<String, Object>> warmDurationAttributes,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> fullWarmingListener
                ) {
                    super.warmSearchCacheAndTimeIt(
                        indexShard,
                        commit,
                        directory,
                        warmingRatioProvider,
                        endTargetsToWarm,
                        onShardOpenReady,
                        warmDurationAttributes,
                        recoveryCancelled,
                        ActionListener.runBefore(fullWarmingListener, () -> scheduledTimeout.get().run())
                    );
                }

                @Override
                protected void warmCacheForShardOpen(
                    Type type,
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
                    @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> listener
                ) {
                    listener.onResponse(null);
                }
            };
            ClusterState state = clusterStateInitializingSearchReplicaWithActivePeer("idx");
            ShardId shardId = new ShardId("idx", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            service.warmCacheForSearchShardRecovery(
                () -> state,
                mockIndexShard(initializingSearchReplica(state, shardId)),
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                Map.of(new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)), new WarmTarget(1L, 1L, 1L)),
                SourceShardWarmingInfo.NOT_REQUESTED,
                ActionListener.noop(),
                resume
            );
            safeGet(resume);
        }
        final List<Measurement> warm = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WARM_DURATION_METRIC);
        assertThat(warm, hasSize(1));
        // measured when warming finished, before the timeout advanced the simulated time
        assertThat(warm.getFirst().getDouble(), equalTo(0.0D));
        assertSearchRecoveryAttributes(
            warm.getFirst(),
            SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED,
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
            "<=100MiB"
        );
        Measurement wait = assertSingleDurationMeasurementAtLeast(
            meterRegistry,
            SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC,
            waitMillis
        );
        assertSearchRecoveryAttributes(
            wait,
            SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED,
            TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY,
            "<=100MiB"
        );
    }

    /// [TestThreadPool] that captures the single command handed to [ThreadPool#schedule] instead of scheduling it, so tests decide
    /// deterministically whether and when the "timeout" fires. Its cancellable always reports a successful cancellation, mimicking
    /// the real-life window in which a scheduled task's command has already been dispatched to its target executor but the JDK
    /// future is not yet marked done, so a concurrent cancel() still "wins" (see https://github.com/elastic/elasticsearch/issues/154033).
    ///
    /// Time is simulated: [#relativeTimeInMillis()] only advances by the delay of a captured command when the test runs it, so the
    /// elapsed time seen by the code under test is deterministic.
    private static class CapturingScheduleThreadPool extends TestThreadPool {
        final AtomicReference<Runnable> scheduledCommand = new AtomicReference<>();
        private final AtomicLong currentTimeMillis = new AtomicLong();

        CapturingScheduleThreadPool(String name) {
            super(name, StatelessPlugin.statelessExecutorBuilders(Settings.EMPTY, true));
        }

        void advanceTime(TimeValue time) {
            currentTimeMillis.addAndGet(time.millis());
        }

        @Override
        public long relativeTimeInMillis() {
            return currentTimeMillis.get();
        }

        @Override
        public ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
            assertTrue("expected a single scheduled task", scheduledCommand.compareAndSet(null, () -> {
                currentTimeMillis.addAndGet(delay.millis());
                command.run();
            }));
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
                    return true;
                }

                @Override
                public boolean isCancelled() {
                    return true;
                }
            };
        }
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
    public void testSearchRecoveryWarmingListenerRecordsShardClosedOutcome() {
        final var shard = randomMockIndexShard();
        final var shardState = new AtomicReference<>(IndexShardState.RECOVERING);
        // the mock shard is stubbed because the lifecycle state is what the expiring task must react to
        when(shard.state()).thenAnswer(invocation -> shardState.get());
        // not closed when the wait is registered (that would end it at once), closed by the time the scheduled command fires
        assertShardLifecycleOutcome(shard, () -> shardState.set(IndexShardState.CLOSED), SearchRecoveryWaitOutcome.SHARD_CLOSED);
    }

    /// When the scheduled command fires for a shard whose recovery was cancelled, the wait ends with `RECOVERY_CANCELLED` instead of
    /// `TIMEOUT_NOT_EXTENDED`, recovery is resumed, and no "timed out" warning is logged.
    public void testSearchRecoveryWarmingListenerRecordsRecoveryCancelledOutcome() {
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
            var service = newWarmingService(threadPool, telemetryProvider(meterRegistry));
            var resume = new PlainActionFuture<Void>();
            service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(
                    TimeValue.timeValueMillis(randomLongBetween(1, 100_000)),
                    TimeoutContext.NON_RELOCATION_ANOTHER_ACTIVE_COPY
                ),
                () -> null, // unused in this test case: the shard lifecycle check precedes any re-evaluation
                shard,
                mockDirectory(),
                randomNonNegativeLong(),
                () -> recoveryCancelled.set(true),
                resume
            );
            final var expiry = threadPool.drainTask();
            assertThat(expiry, notNullValue());
            assertThat(
                "the wait must still be open after registration, so that the timeout task is what ends it",
                service.recoveryWaitService.shardsAwaitingRecoveryWarming.containsKey(shard),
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
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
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
    public void testSearchRecoveryWarmingListenerRecordsTimeoutOutcomeEvenWhenCancelReportsSuccess() {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            var service = newWarmingService(threadPool, telemetryProvider(meterRegistry));
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                () -> null, // unused in this test case: re-evaluation is disabled, so the cluster state is never read
                randomMockIndexShard(),
                mockDirectory(),
                randomNonNegativeLong(),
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
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            SearchRecoveryWaitOutcome.TIMEOUT_NOT_EXTENDED,
            TimeoutContext.RESHARD_SPLIT_TARGET,
            "<=100MiB"
        );
    }

    /// Deterministic counterpart of [#testSearchRecoveryWarmingListenerRecordsTimeoutOutcomeEvenWhenCancelReportsSuccess]: warming
    /// completes before the timeout fires, so the outcome must be `WARMING_COMPLETE`, and the timeout command firing late must not
    /// record a second measurement.
    public void testSearchRecoveryWarmingListenerRecordsWarmingCompleteOutcomeWhenWarmingWins() {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            var service = newWarmingService(threadPool, telemetryProvider(meterRegistry));
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                UNUSED_CLUSTER_STATE_SUPPLIER,
                randomMockIndexShard(),
                mockDirectory(),
                randomNonNegativeLong(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            warmingListener.onResponse(null);
            safeGet(resume);
            // the timeout fires after losing the race: a discarded no-op
            threadPool.scheduledCommand.get().run();
        }
        List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            SearchRecoveryWaitOutcome.WARMING_COMPLETE,
            TimeoutContext.RESHARD_SPLIT_TARGET,
            "<=100MiB"
        );
    }

    public void testSearchRecoveryWarmingListenerRegistersShardOnlyWhileRecoveryAwaitsWarming() {
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            var service = newWarmingService(threadPool);
            var indexShard = randomMockIndexShard();
            PlainActionFuture<Void> resume = new PlainActionFuture<>();
            var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                () -> null, // unused in this test case: re-evaluation is disabled, so the cluster state is never read
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            assertTrue(service.recoveryWaitService.shardsAwaitingRecoveryWarming.containsKey(indexShard));

            switch (between(0, 2)) {
                case 0 -> warmingListener.onResponse(null);
                case 1 -> warmingListener.onFailure(new ElasticsearchException(randomAlphaOfLength(10)));
                case 2 -> threadPool.scheduledCommand.get().run();
                default -> throw new AssertionError("unexpected case");
            }
            assertTrue(service.recoveryWaitService.shardsAwaitingRecoveryWarming.isEmpty());
        }
    }

    /// Closing the shard ends the wait at once, instead of holding the recovery (and so the store reference that keeps the shard lock)
    /// until warming completes or times out. The warming and the timeout that lose the race afterwards are discarded no-ops, and only
    /// one wait measurement is recorded, attributed to `SHARD_CLOSED`.
    public void testOnShardClosingEndsRecoveryWaitAndRecordsOutcome() {
        final var meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            final var service = newWarmingService(threadPool, telemetryProvider(meterRegistry));
            final var indexShard = randomMockIndexShard();
            final PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                UNUSED_CLUSTER_STATE_SUPPLIER,
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );
            assertFalse(resume.isDone());
            assertTrue(service.recoveryWaitService.shardsAwaitingRecoveryWarming.containsKey(indexShard));

            // another shard closing does not end this shard's wait
            service.onShardClosing(randomMockIndexShard());
            assertFalse(resume.isDone());
            assertTrue(service.recoveryWaitService.shardsAwaitingRecoveryWarming.containsKey(indexShard));

            service.onShardClosing(indexShard);

            safeGet(resume);
            assertFalse(service.recoveryWaitService.shardsAwaitingRecoveryWarming.containsKey(indexShard));
            // warming and the timeout fire after losing the race: discarded no-ops
            warmingListener.onResponse(null);
            threadPool.scheduledCommand.get().run();
        }
        final List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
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
            final var service = newWarmingService(threadPool, telemetryProvider(meterRegistry));
            final var indexShard = randomMockIndexShard();
            final PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var recoveryCancelled = new AtomicBoolean();
            final var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                UNUSED_CLUSTER_STATE_SUPPLIER,
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                () -> recoveryCancelled.set(true),
                resume
            );
            assertThat(resume.isDone(), is(false));
            assertThat(service.recoveryWaitService.shardsAwaitingRecoveryWarming.containsKey(indexShard), is(true));

            // another shard's cancellation does not end this shard's wait
            service.onRecoveryCancellationRequested(randomMockIndexShard());
            assertThat(resume.isDone(), is(false));
            assertThat(recoveryCancelled.get(), is(false));

            service.onRecoveryCancellationRequested(indexShard);

            safeGet(resume);
            assertThat(recoveryCancelled.get(), is(true));
            assertThat(service.recoveryWaitService.shardsAwaitingRecoveryWarming, anEmptyMap());
            // a repeated request, warming and the timeout fire after losing the race: discarded no-ops
            service.onRecoveryCancellationRequested(indexShard);
            warmingListener.onResponse(null);
            threadPool.scheduledCommand.get().run();
        }
        assertSingleWaitOutcome(meterRegistry, SearchRecoveryWaitOutcome.RECOVERY_CANCELLED, TimeoutContext.RESHARD_SPLIT_TARGET);
    }

    /// If the shard closed before the wait was registered, [SharedBlobCacheWarmingService#onShardClosing] found nothing to end. The wait
    /// must then end as soon as it is registered, instead of holding the recovery until warming completes or times out.
    public void testWaitEndsImmediatelyWhenShardClosedBeforeItWasRegistered() {
        final var meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            final var service = newWarmingService(threadPool, telemetryProvider(meterRegistry));
            final var indexShard = randomMockIndexShard();
            // The shard is CLOSED by the time its recovery reaches the warming wait; the mocked shard has no state otherwise.
            when(indexShard.state()).thenReturn(IndexShardState.CLOSED);

            // onShardClosing ran before the registration, so it is a no-op
            service.onShardClosing(indexShard);
            assertTrue(service.recoveryWaitService.shardsAwaitingRecoveryWarming.isEmpty());

            final PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                UNUSED_CLUSTER_STATE_SUPPLIER,
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                IGNORE_RECOVERY_CANCELLED,
                resume
            );

            safeGet(resume);
            assertTrue(service.recoveryWaitService.shardsAwaitingRecoveryWarming.isEmpty());
            // warming and the timeout fire after losing the race: discarded no-ops
            warmingListener.onResponse(null);
            threadPool.scheduledCommand.get().run();
        }
        final List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            SearchRecoveryWaitOutcome.SHARD_CLOSED,
            TimeoutContext.RESHARD_SPLIT_TARGET,
            "<=100MiB"
        );
    }

    /// If cancellation of the recovery was requested before the wait was registered,
    /// [SharedBlobCacheWarmingService#onRecoveryCancellationRequested]
    /// found nothing to end. The wait must then end as soon as it is registered, instead of holding the recovery until warming completes
    /// or times out.
    public void testWaitEndsImmediatelyWhenRecoveryCancellationWasRequestedBeforeItWasRegistered() {
        final var meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            final var service = newWarmingService(threadPool, telemetryProvider(meterRegistry));
            final var indexShard = randomMockIndexShard();
            // The cancellation is requested by the time the recovery reaches the warming wait; the mocked shard has no state otherwise.
            when(indexShard.isRecoveryCancellationRequested()).thenReturn(true);

            // the hook ran before the registration, so it is a no-op
            service.onRecoveryCancellationRequested(indexShard);
            assertThat(service.recoveryWaitService.shardsAwaitingRecoveryWarming, anEmptyMap());

            final PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var recoveryCancelled = new AtomicBoolean();
            final var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                UNUSED_CLUSTER_STATE_SUPPLIER,
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
                () -> recoveryCancelled.set(true),
                resume
            );

            safeGet(resume);
            assertThat(recoveryCancelled.get(), is(true));
            assertThat(service.recoveryWaitService.shardsAwaitingRecoveryWarming, anEmptyMap());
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
            final var service = newWarmingService(threadPool);
            final var indexShard = randomMockIndexShard();
            final PlainActionFuture<Void> resume = new PlainActionFuture<>();
            final var recoveryCancelled = new AtomicBoolean();
            final var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 100_000)), TimeoutContext.RESHARD_SPLIT_TARGET),
                () -> null, // the firing timeout reads the cluster state, but re-evaluation is disabled, so its content is never used
                indexShard,
                mockDirectory(),
                randomNonNegativeLong(),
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

    /// A warming failure that beats the timeout must propagate to the resume listener and still record the wait metric (attributed
    /// to `WARMING_COMPLETE`, since the warming side won the race), preserving the behavior that predates the race fix.
    public void testSearchRecoveryWarmingListenerWarmingFailurePropagatesAndRecordsMetric() {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        try (var threadPool = new CapturingScheduleThreadPool(getTestName())) {
            var service = newWarmingService(threadPool, telemetryProvider(meterRegistry));
            var failure = new ElasticsearchException(randomAlphaOfLength(10));
            Exception thrown = safeAwaitFailure(
                Void.class,
                resumeListener -> service.searchRecoveryWarmingListener(
                    new SearchRecoveryTimeout(
                        TimeValue.timeValueMillis(randomLongBetween(1, 100_000)),
                        TimeoutContext.RESHARD_SPLIT_TARGET
                    ),
                    UNUSED_CLUSTER_STATE_SUPPLIER,
                    randomMockIndexShard(),
                    mockDirectory(),
                    randomNonNegativeLong(),
                    IGNORE_RECOVERY_CANCELLED,
                    resumeListener
                ).onFailure(failure)
            );
            assertSame(failure, thrown);
        }
        List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(
            measurements.getFirst(),
            SearchRecoveryWaitOutcome.WARMING_COMPLETE,
            TimeoutContext.RESHARD_SPLIT_TARGET,
            "<=100MiB"
        );
    }

    /// [SharedBlobCacheWarmingService] whose [SearchRecoveryTimeoutCalculationService#searchRecoveryTimeout] calls are delegated to
    /// a supplied function, so re-evaluation loop tests can inject any sequence of plans without building cluster state.
    /// `warmSearchCacheAndTimeIt` is a no-op; tests drive the listener directly via
    /// [SharedBlobCacheWarmingService#searchRecoveryWarmingListener].
    private static SharedBlobCacheWarmingService newReevaluatingService(
        ThreadPool threadPool,
        Settings settings,
        Supplier<SearchRecoveryTimeout> planSupplier
    ) {
        return newReevaluatingService(threadPool, settings, bytesToWarm -> planSupplier.get());
    }

    /// Like the overload taking a plan supplier, but the plan is computed from the `totalBytesToWarm` that the re-evaluation passes in.
    private static SharedBlobCacheWarmingService newReevaluatingService(
        ThreadPool threadPool,
        Settings settings,
        LongFunction<SearchRecoveryTimeout> planForBytesToWarm
    ) {
        return newReevaluatingService(threadPool, settings, (bytesToWarm, previous) -> planForBytesToWarm.apply(bytesToWarm));
    }

    /// Like the overload taking a plan supplier, but the plan is computed from both the `totalBytesToWarm` and the `previous` plan that
    /// the re-evaluation passes in.
    private static SharedBlobCacheWarmingService newReevaluatingService(
        ThreadPool threadPool,
        Settings settings,
        BiFunction<Long, SearchRecoveryTimeout, SearchRecoveryTimeout> planForBytesToWarmAndPreviousPlan
    ) {
        return newReevaluatingService(threadPool, settings, TelemetryProvider.NOOP, planForBytesToWarmAndPreviousPlan);
    }

    /// Like the overload taking a plan function, with the given telemetry so that tests can assert on the recorded metrics.
    private static SharedBlobCacheWarmingService newReevaluatingService(
        ThreadPool threadPool,
        Settings settings,
        TelemetryProvider telemetryProvider,
        BiFunction<Long, SearchRecoveryTimeout, SearchRecoveryTimeout> planForBytesToWarmAndPreviousPlan
    ) {
        final var clusterSettings = newClusterSettings(settings);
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
        ) {
            @Override
            protected void warmSearchCacheAndTimeIt(
                IndexShard indexShard,
                StatelessCompoundCommit commit,
                BlobStoreCacheDirectory directory,
                WarmingRatioProvider warmingRatioProvider,
                @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
                Runnable onShardOpenReady,
                SubscribableListener<Map<String, Object>> warmDurationAttributes,
                BooleanSupplier recoveryCancelled,
                ActionListener<Void> fullWarmingListener
            ) {}
        };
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
            final SharedBlobCacheWarmingService service = newReevaluatingService(
                threadPool,
                settings,
                () -> new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN)
            );
            final var resume = new PlainActionFuture<Void>();
            service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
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
                service.searchRecoveryWarmingListener(
                    new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                    () -> null, // unused in this test case
                    randomMockIndexShard(),
                    mockDirectory(),
                    0L,
                    IGNORE_RECOVERY_CANCELLED,
                    resume
                )
            );

            threadPool.drainTask().run();
            safeGet(resume);
            assertThat("the task scheduled after the race completed must be cancelled", threadPool.latestTaskCancelled(), is(true));
        }
    }

    /// The cluster-state supplier passed to [SharedBlobCacheWarmingService#searchRecoveryWarmingListener] is called
    /// lazily on each re-evaluation, not captured once at the start. This is the mechanism that allows a recovery waiting
    /// for warming to react to a node shutdown that was registered after the wait began.
    ///
    /// The test verifies by switching the plan between re-evaluations: the INFO log on the first re-evaluation must
    /// reflect the new plan's context, not the one that was current when the listener was built.
    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService:DEBUG",
        reason = "the timeout extension is logged at DEBUG"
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
            final SharedBlobCacheWarmingService service = newReevaluatingService(threadPool, settings, planRef::get);
            final var resume = new PlainActionFuture<Void>();
            service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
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
            service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                directory,
                bytesToWarm,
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
            service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                directory,
                bytesToWarm,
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
            final var warmingListener = service.searchRecoveryWarmingListener(
                initialPlan,
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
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
            final var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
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
            final var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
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
                telemetryProvider(meterRegistry),
                (bytesToWarm, previous) -> new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_EQUAL_SHARE)
            );
            final var resume = new PlainActionFuture<Void>();
            service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(sliceSize, TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN),
                () -> null, // unused in this test case
                randomMockIndexShard(),
                mockDirectory(),
                0L,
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
                telemetryProvider(meterRegistry),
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
                telemetryProvider(meterRegistry),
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

    private PlainActionFuture<Void> startSearchRecoveryWait(final SharedBlobCacheWarmingService service) {
        final var resume = new PlainActionFuture<Void>();
        service.searchRecoveryWarmingListener(
            new SearchRecoveryTimeout(
                TimeValue.timeValueMillis(300),
                TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN
            ),
            () -> null, // unused in this test case
            randomMockIndexShard(),
            mockDirectory(),
            0L,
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
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        assertSearchRecoveryAttributes(measurements.getFirst(), expectedOutcome, expectedTimeoutContext, "<=100MiB");
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService:DEBUG",
        reason = "the timeout extension is logged at DEBUG"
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
                telemetryProvider(meterRegistry),
                (bytesToWarm, previous) -> reevaluatedPlans.get(reevaluations.getAndIncrement())
            );
            final var resume = new PlainActionFuture<Void>();
            service.searchRecoveryWarmingListener(
                initialPlan,
                () -> null, // unused in this test case
                mockIndexShard(
                    TestShardRouting.newShardRouting(shardId, randomIdentifier(), false, STARTED, ShardRouting.Role.SEARCH_ONLY)
                ),
                mockDirectory(),
                0L,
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
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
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
            final var service = newReevaluatingService(threadPool, settings, telemetryProvider(meterRegistry), (bytesToWarm, previous) -> {
                if (reevaluations.getAndIncrement() == 0) {
                    return extension;
                }
                warmingListener.get().onResponse(null);
                return extensionAfterWaitEnded;
            });
            final var resume = new PlainActionFuture<Void>();
            warmingListener.set(
                service.searchRecoveryWarmingListener(
                    initialPlan,
                    () -> null, // unused in this test case
                    randomMockIndexShard(),
                    mockDirectory(),
                    0L,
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
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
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
    public void testSearchRecoveryWarmingListenerLogsWarmingProgressOnTimeout() {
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
            final var service = newWarmingService(threadPool);
            for (int i = 0; i < otherShardsAwaitingWarming; i++) {
                service.recoveryWaitService.shardsAwaitingRecoveryWarming.put(randomMockIndexShard(), outcome -> {});
            }
            threadPool.advanceTime(uptimeBeforeRecovery);
            final var resume = new PlainActionFuture<Void>();
            final var warmingListener = service.searchRecoveryWarmingListener(
                new SearchRecoveryTimeout(timeout, timeoutContext),
                () -> null, // unused in this test case
                mockIndexShard(
                    TestShardRouting.newShardRouting(shardId, randomIdentifier(), false, STARTED, ShardRouting.Role.SEARCH_ONLY)
                ),
                // the baseline is read when the listener is built, so only the 64mb warmed afterwards must be reported
                mockDirectory(dataSetSize.getBytes(), bytesWarmedBefore.getBytes(), bytesWarmedBefore.getBytes() + bytesWarmed.getBytes()),
                bytesToWarm.getBytes(),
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
                    Type type,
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
                    @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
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
            service.warmCacheForSearchShardRecovery(
                () -> state,
                indexShard,
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                Map.of(
                    new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)),
                    WarmTarget.withUnknownTimestamp(1L, 1L)
                ),
                SourceShardWarmingInfo.NOT_REQUESTED,
                shardOpenReady,
                fullWarming
            );
        }

        void startWithEarlyEngineOpen() {
            service.startSearchRecoveryWarmingWithEarlyEngineOpen(
                () -> state,
                indexShard,
                null,
                mockDirectory(),
                mock(WarmingRatioProvider.class),
                Map.of(
                    new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(0, 1)),
                    WarmTarget.withUnknownTimestamp(1L, 1L)
                ),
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
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WAIT_DURATION_METRIC);
            assertThat(measurements, hasSize(1));
            assertSearchRecoveryAttributes(measurements.getFirst(), expected, expectedTimeoutContext, "<=100MiB");
        }

        List<Measurement> warmDurations() {
            return meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchRecoveryWarmingWaitService.SEARCH_RECOVERY_WARM_DURATION_METRIC);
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

    private static void assertSearchRecoveryAttributes(
        Measurement measurement,
        SearchRecoveryWaitOutcome outcome,
        TimeoutContext timeoutContext,
        String shardSizeBucket
    ) {
        assertThat(
            measurement.attributes(),
            equalTo(
                Map.of(
                    SearchRecoveryWaitOutcome.SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY,
                    outcome.name(),
                    SearchRecoveryMetricAttributes.SEARCH_RECOVERY_TIMEOUT_CONTEXT_ATTRIBUTE_KEY,
                    timeoutContext.name(),
                    SearchRecoveryMetricAttributes.SEARCH_RECOVERY_SHARD_SIZE_ATTRIBUTE_KEY,
                    shardSizeBucket
                )
            )
        );
    }
}
