/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeout.TimeoutContext;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Delayed;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.cluster.metadata.Metadata.DEFAULT_PROJECT_ID;
import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.RELOCATING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.test.ESTestCase.assertThat;
import static org.elasticsearch.test.ESTestCase.assertTrue;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

final class SearchRecoveryWarmingTestUtils {

    private SearchRecoveryWarmingTestUtils() {}

    static IndexShard mockIndexShard(ShardRouting self) {
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.routingEntry()).thenReturn(self);
        when(indexShard.shardId()).thenReturn(self.shardId());
        return indexShard;
    }

    /// One primary-replica pair: [ShardRouting.Role#INDEX_ONLY] primary, [ShardRouting.Role#SEARCH_ONLY] replica.
    static ClusterState clusterStateOneSearchReplica(String indexName, ShardRoutingState replicaState) {
        return ClusterStateCreationUtils.state(
            DEFAULT_PROJECT_ID,
            indexName,
            true,
            STARTED,
            ShardRouting.Role.INDEX_ONLY,
            List.of(new Tuple<>(replicaState, ShardRouting.Role.SEARCH_ONLY))
        );
    }

    /// [ShardRouting.Role#INDEX_ONLY] primary and two [ShardRouting.Role#SEARCH_ONLY] replicas: an active
    /// peer and an [ShardRoutingState#INITIALIZING] copy (the shard under recovery). The index
    /// primary is not searchable, so the peer supplies the other active search copy.
    static ClusterState clusterStateInitializingSearchReplicaWithActivePeer(String indexName) {
        return ClusterStateCreationUtils.state(
            DEFAULT_PROJECT_ID,
            indexName,
            true,
            STARTED,
            ShardRouting.Role.INDEX_ONLY,
            List.of(
                new Tuple<>(randomFrom(STARTED, RELOCATING), ShardRouting.Role.SEARCH_ONLY),
                new Tuple<>(INITIALIZING, ShardRouting.Role.SEARCH_ONLY)
            )
        );
    }

    /// The [ShardRoutingState#INITIALIZING] search replica (second replica) from
    /// [#clusterStateInitializingSearchReplicaWithActivePeer].
    static ShardRouting initializingSearchReplica(ClusterState state, ShardId shardId) {
        var replicas = state.routingTable(DEFAULT_PROJECT_ID).shardRoutingTable(shardId).replicaShards();
        assert replicas.size() == 2 : replicas;
        assert replicas.get(1).initializing();
        return replicas.get(1);
    }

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

    static ClusterSettings newClusterSettings(Settings settings) {
        return new ClusterSettings(settings, warmingServiceSettings());
    }

    /// A mocked [BlobStoreCacheDirectory] with the given data set size. Its warmed-bytes counter returns `bytesWarmedAtStart` on the
    /// first read, which is the baseline taken when a wait is registered, and `bytesWarmedAtTimeout` on every read after that.
    static BlobStoreCacheDirectory mockDirectory(long dataSetSizeInBytes, long bytesWarmedAtStart, long bytesWarmedAtTimeout) {
        BlobStoreCacheDirectory directory = mock(BlobStoreCacheDirectory.class);
        when(directory.estimateDataSetSizeInBytes()).thenReturn(dataSetSizeInBytes);
        when(directory.totalBytesWarmedFromObjectStore()).thenReturn(bytesWarmedAtStart, bytesWarmedAtTimeout);
        return directory;
    }

    /** A {@link #mockDirectory} with zeroed counters, for tests that do not assert on the timeout log message. */
    static BlobStoreCacheDirectory mockDirectory() {
        return mockDirectory(0L, 0L, 0L);
    }

    static void assertSearchRecoveryAttributes(
        Measurement measurement,
        SearchRecoveryWaitOutcome outcome,
        TimeoutContext timeoutContext,
        String shardSizeBucket
    ) {
        assertThat(
            measurement.attributes(),
            equalTo(
                Map.of(
                    SearchRecoveryMetricAttributes.OUTCOME_ATTRIBUTE_KEY,
                    outcome.name(),
                    SearchRecoveryMetricAttributes.TIMEOUT_CONTEXT_ATTRIBUTE_KEY,
                    timeoutContext.name(),
                    SearchRecoveryMetricAttributes.SHARD_SIZE_ATTRIBUTE_KEY,
                    shardSizeBucket
                )
            )
        );
    }

    /// The sum of all the measurements that `registry` recorded for the long instrument `name`. For an up-down counter this is its
    /// current value, because each measurement is a change of the counter.
    static long measurementsTotal(RecordingMeterRegistry registry, InstrumentType type, String name) {
        return registry.getRecorder().getMeasurements(type, name).stream().mapToLong(Measurement::getLong).sum();
    }

    /// [TestThreadPool] that captures the single command handed to [TestThreadPool#schedule] instead of scheduling it, so tests decide
    /// deterministically whether and when the "timeout" fires. Its cancellable always reports a successful cancellation, mimicking
    /// the real-life window in which a scheduled task's command has already been dispatched to its target executor but the JDK
    /// future is not yet marked done, so a concurrent cancel() still "wins" (see https://github.com/elastic/elasticsearch/issues/154033).
    ///
    /// Time is simulated: [#relativeTimeInMillis()] only advances by the delay of a captured command when the test runs it, so the
    /// elapsed time seen by the code under test is deterministic.
    static class CapturingScheduleThreadPool extends TestThreadPool {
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
}
