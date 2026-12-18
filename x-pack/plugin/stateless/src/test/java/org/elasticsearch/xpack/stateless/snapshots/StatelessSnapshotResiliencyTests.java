/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.snapshots;

import org.apache.lucene.index.IndexCommit;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.admin.indices.refresh.TransportShardRefreshAction;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.blobcache.BlobCacheMetrics;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateUpdateTask;
import org.elasticsearch.cluster.EmptyClusterInfoService;
import org.elasticsearch.cluster.coordination.CoordinationMetadata.VotingConfiguration;
import org.elasticsearch.cluster.coordination.CoordinationState;
import org.elasticsearch.cluster.coordination.ElectionStrategy;
import org.elasticsearch.cluster.coordination.LeaderHeartbeatService;
import org.elasticsearch.cluster.coordination.PreVoteCollector;
import org.elasticsearch.cluster.coordination.Reconfigurator;
import org.elasticsearch.cluster.coordination.stateless.AtomicRegisterPreVoteCollector;
import org.elasticsearch.cluster.coordination.stateless.SingleNodeReconfigurator;
import org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService;
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.routing.allocation.SnapshotRestoreAllocationSettings;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDecider;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.version.CompatibilityVersions;
import org.elasticsearch.common.blobstore.BlobStore;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.unit.RatioValue;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.discovery.DiscoveryModule;
import org.elasticsearch.env.Environment;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettingProvider;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.engine.EngineFactory;
import org.elasticsearch.index.engine.MergeMetrics;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.index.store.ThreadLocalDirectoryMetricHolder;
import org.elasticsearch.index.translog.TranslogConfig;
import org.elasticsearch.indices.cluster.IndexRemovalReason;
import org.elasticsearch.indices.recovery.CompositeRecoverySchedulingListener;
import org.elasticsearch.indices.recovery.DataNodeRecoveryThrottlingSettings;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.indices.recovery.StatelessPrimaryRelocationAction;
import org.elasticsearch.indices.recovery.StatelessUnpromotableRelocationAction;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugins.ClusterPlugin;
import org.elasticsearch.plugins.EnginePlugin;
import org.elasticsearch.plugins.MockPluginsService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.plugins.internal.DocumentParsingProvider;
import org.elasticsearch.repositories.SnapshotShardContextFactory;
import org.elasticsearch.snapshots.SnapshotResiliencyTestHelper.TestClusterNodes;
import org.elasticsearch.snapshots.SnapshotResiliencyTestHelper.TestClusterNodes.TransportInterceptorFactory;
import org.elasticsearch.snapshots.SnapshotResiliencyTests;
import org.elasticsearch.snapshots.SnapshotsInfoService;
import org.elasticsearch.snapshots.SnapshotsService;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.IndexShardCacheWarmer;
import org.elasticsearch.xpack.stateless.StatelessComponents;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.action.GetVirtualBatchedCompoundCommitChunkMetrics;
import org.elasticsearch.xpack.stateless.action.TransportGetVirtualBatchedCompoundCommitChunkAction;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.allocation.StatelessAllocationDecider;
import org.elasticsearch.xpack.stateless.allocation.StatelessExistingShardsAllocator;
import org.elasticsearch.xpack.stateless.allocation.StatelessIndexSettingProvider;
import org.elasticsearch.xpack.stateless.allocation.StatelessShardRoutingRoleStrategy;
import org.elasticsearch.xpack.stateless.cache.DefaultWarmingRatioProviderFactory;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcher;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcherDynamicSettings;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcherMetrics;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeoutCalculationService;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.cache.WarmingRatioProvider;
import org.elasticsearch.xpack.stateless.cache.WarmingRatioProviderFactory;
import org.elasticsearch.xpack.stateless.cache.reader.AtomicMutableObjectStoreUploadTracker;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReaderService;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessElectionStrategy;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessHeartbeatStore;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessPersistedClusterStateService;
import org.elasticsearch.xpack.stateless.cluster.coordination.TransportConsistentClusterStateReadAction;
import org.elasticsearch.xpack.stateless.commits.BCCHeaderReadExecutor;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.BlobUploadSource;
import org.elasticsearch.xpack.stateless.commits.ClosedShardService;
import org.elasticsearch.xpack.stateless.commits.GetVirtualBatchedCompoundCommitChunksPressure;
import org.elasticsearch.xpack.stateless.commits.HollowShardsService;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitCleaner;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.HollowShardsMetrics;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;
import org.elasticsearch.xpack.stateless.engine.IndexEngineDynamicSettings;
import org.elasticsearch.xpack.stateless.engine.RefreshManagerService;
import org.elasticsearch.xpack.stateless.engine.SearchEngine;
import org.elasticsearch.xpack.stateless.engine.StatelessReaderHeapMetrics;
import org.elasticsearch.xpack.stateless.engine.translog.TranslogRecoveryMetrics;
import org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryMetrics;
import org.elasticsearch.xpack.stateless.lucene.IndexBlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.lucene.StatelessCommitRef;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.recovery.PITRelocationService;
import org.elasticsearch.xpack.stateless.recovery.PitRelocationMetrics;
import org.elasticsearch.xpack.stateless.recovery.RecoveryCommitRegistrationHandler;
import org.elasticsearch.xpack.stateless.recovery.RemoveRefreshClusterBlockService;
import org.elasticsearch.xpack.stateless.recovery.StatelessIndexNodeRecoveryListener;
import org.elasticsearch.xpack.stateless.recovery.StatelessPrimaryRelocationSourceService;
import org.elasticsearch.xpack.stateless.recovery.StatelessPrimaryRelocationTargetService;
import org.elasticsearch.xpack.stateless.recovery.StatelessSearchNodeRecoveryListener;
import org.elasticsearch.xpack.stateless.recovery.TransportRegisterCommitForRecoveryAction;
import org.elasticsearch.xpack.stateless.recovery.TransportSendRecoveryCommitRegistrationAction;
import org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationAction;
import org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationHandoffAction;
import org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationPrewarmAction;
import org.elasticsearch.xpack.stateless.recovery.TransportStatelessUnpromotableRelocationAction;
import org.elasticsearch.xpack.stateless.recovery.metering.StatelessPrimaryRelocationMetricsCollector;
import org.elasticsearch.xpack.stateless.reshard.ReshardIndexService;
import org.elasticsearch.xpack.stateless.reshard.ReshardSearchFilters;
import org.elasticsearch.xpack.stateless.reshard.SplitSourceService;
import org.elasticsearch.xpack.stateless.reshard.SplitTargetService;
import org.elasticsearch.xpack.stateless.utils.SearchShardSizeCollector;
import org.elasticsearch.xpack.stateless.utils.StatelessCommitServiceProvider;
import org.elasticsearch.xpack.stateless.utils.StatelessPrimaryRelocationMetricsCollectorProvider;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING;
import static org.elasticsearch.cluster.ESAllocationTestCase.createShardsAllocator;
import static org.elasticsearch.cluster.ESAllocationTestCase.randomAllocationDeciders;
import static org.elasticsearch.test.ActionListenerUtils.anyActionListener;
import static org.elasticsearch.xpack.stateless.commits.HollowShardsService.STATELESS_HOLLOW_INDEX_SHARDS_ENABLED;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@LuceneTestCase.SuppressFileSystems(value = "ExtrasFS") // TranslogReplicatorReader does not allow random extra files
public class StatelessSnapshotResiliencyTests extends SnapshotResiliencyTests {

    private static final TimeValue SHORT_TRANSLOG_FLUSH_INTERVAL = TimeValue.timeValueMillis(10);

    private static class StatelessDeterministicTaskQueue extends DeterministicTaskQueue {

        private static final Set<String> EXECUTOR_NAMES_TO_USE_DIRECT_EXECUTOR = Set.of(
            StatelessThreadPools.CLUSTER_STATE_READ_WRITE_THREAD_POOL,
            StatelessThreadPools.SHARD_READ_THREAD_POOL,
            StatelessThreadPools.SHARD_WRITE_THREAD_POOL,
            StatelessThreadPools.FILL_VIRTUAL_BATCHED_COMPOUND_COMMIT_CACHE_THREAD_POOL,
            StatelessThreadPools.GET_VIRTUAL_BATCHED_COMPOUND_COMMIT_CHUNK_THREAD_POOL,
            ThreadPool.Names.REFRESH
        );

        StatelessDeterministicTaskQueue(TaskSelectionPolicy selectionPolicy) {
            super(selectionPolicy);
        }

        @Override
        public ThreadPool getThreadPool(Function<Runnable, Runnable> runnableWrapper) {
            return new StatelessDeterministicThreadPool(runnableWrapper);
        }

        private class StatelessDeterministicThreadPool extends DeterministicThreadPool {

            protected StatelessDeterministicThreadPool(Function<Runnable, Runnable> runnableWrapper) {
                super(runnableWrapper);
            }

            @Override
            public ExecutorService executor(String name) {
                // There are places in stateless code where a thread blocks waiting for a future to complete, where the future
                // is submitted to a different executor. This does not work with the single thread execution model of
                // DeterministicTaskQueue. So instead of submitting the task to a different thread pool, we execute it directly
                // inline so that the future is ready when the waiting thread checks for its completion.
                if (EXECUTOR_NAMES_TO_USE_DIRECT_EXECUTOR.contains(name)) {
                    logger.debug("--> using direct executor for [{}] executor", name);
                    return EsExecutors.DIRECT_EXECUTOR_SERVICE;
                } else {
                    return forkingExecutor;
                }
            }

            @Override
            public ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                // Schedule a task immediately if the delay is within 10ms. A current known case for this is to schedule
                // translog upload right away so that indexing operations, which wait for translog upload, can complete
                // with `runAllRunnableTasks` without advancing time.
                // Exception: in case wall clock time moves back, SnapshotFinalization reschedules itself to wait for the clock to advance
                // so snapshots don't look as if they finished into the future. Collapsing that delay to zero causes an infinite spin loop.
                final boolean isSnapshotFinalization = command.getClass()
                    .getName()
                    .equals(SnapshotsService.class.getName() + "$SnapshotFinalization");
                final var actualDelay = delay.compareTo(SHORT_TRANSLOG_FLUSH_INTERVAL) <= 0 && isSnapshotFinalization == false
                    ? TimeValue.ZERO
                    : delay;
                return super.schedule(command, actualDelay, executor);
            }
        }
    }

    @Override
    protected DeterministicTaskQueue createDeterministicTaskQueue(DeterministicTaskQueue.TaskSelectionPolicy selectionPolicy) {
        return new StatelessDeterministicTaskQueue(selectionPolicy);
    }

    @Override
    protected void disruptMasterNode() {
        testClusterNodes.randomMasterNode().ifPresent(masterNode -> {
            final String electedMasterId = masterNode.clusterService().state().nodes().getMasterNodeId();
            if (masterNode.node().getId().equals(electedMasterId)) {
                // In stateless, ungraceful master failover is effectively a full cluster restart which does not
                // preserve the non-persisted part of the cluster state (e.g. SnapshotsInProgress). Use graceful abdication
                // instead. It is triggered by a shutdown marker which is removed when the master failover completes.
                ((StatelessNodes.StatelessNode) masterNode).gracefullyAbdicate();
            } else {
                if (randomBoolean()) {
                    testClusterNodes.disconnectNode(masterNode);
                } else {
                    masterNode.restart();
                }
            }
        });
    }

    @Override
    protected void setupTestCluster(
        int masterNodes,
        int dataNodes,
        TransportInterceptorFactory transportInterceptorFactory,
        boolean monotonicSnapshotEndTime
    ) {
        testClusterNodes = new StatelessNodes(
            masterNodes,
            dataNodes,
            tempDir,
            deterministicTaskQueue,
            transportInterceptorFactory,
            expectedWarnings -> assertWarnings(expectedWarnings)
        ) {
            @Override
            protected Settings nodeSettings(DiscoveryNode node) {
                return Settings.builder()
                    .put(super.nodeSettings(node))
                    .put(SnapshotsService.SNAPSHOT_MONOTONIC_END_TIME_SETTING.getKey(), monotonicSnapshotEndTime)
                    .build();
            }
        };
        startCluster();
    }

    @Override
    protected VotingConfiguration createVotingConfiguration() {
        return VotingConfiguration.of(
            testClusterNodes.nodes()
                .values()
                .stream()
                .map(TestClusterNodes.TestClusterNode::node)
                .filter(DiscoveryNode::isMasterNode)
                .findFirst()
                .orElseThrow()
        );
    }

    @Override
    protected Settings defaultIndexSettings(int shards) {
        return Settings.builder()
            .put(super.defaultIndexSettings(shards))
            .put("index.number_of_replicas", 1) // always need a replica for search
            .put("index.refresh_interval", -1) // disable refreshes to avoid background operations during tests
            .build();
    }

    class StatelessNodes extends TestClusterNodes {

        StatelessNodes(
            int masterNodes,
            int dataNodes,
            Path tempDir,
            DeterministicTaskQueue deterministicTaskQueue,
            TransportInterceptorFactory transportInterceptorFactory,
            Consumer<String[]> warningConsumer
        ) {
            super(masterNodes, dataNodes, tempDir, deterministicTaskQueue, transportInterceptorFactory, warningConsumer);
            if (dataNodes > 0) {
                // Always start one search node if there is any index node
                nodes.computeIfAbsent("search-node-0", nodeName -> {
                    try {
                        return newNode(nodeName, DiscoveryNodeRole.SEARCH_ROLE, transportInterceptorFactory);
                    } catch (IOException e) {
                        throw new AssertionError(e);
                    }
                });
            }
        }

        @Override
        protected DiscoveryNodeRole dataNodeRole() {
            return DiscoveryNodeRole.INDEX_ROLE;
        }

        @Override
        protected StatelessNode newNode(String nodeName, DiscoveryNodeRole role, TransportInterceptorFactory transportInterceptorFactory)
            throws IOException {
            final StatelessNode statelessNode = newNode(
                DiscoveryNodeUtils.builder(ESTestCase.randomAlphaOfLength(10)).name(nodeName).roles(Collections.singleton(role)).build(),
                transportInterceptorFactory
            );
            statelessNode.init();
            return statelessNode;
        }

        @Override
        protected StatelessNode newNode(DiscoveryNode node, TransportInterceptorFactory transportInterceptorFactory) throws IOException {
            return new StatelessNode(node, transportInterceptorFactory);
        }

        @Override
        protected Settings nodeSettings(DiscoveryNode node) {
            final Settings.Builder builder = Settings.builder();
            builder.put(StatelessPlugin.STATELESS_ENABLED.getKey(), true)
                .put(StoreHeartbeatService.HEARTBEAT_FREQUENCY.getKey(), "1s")
                .put(StoreHeartbeatService.MAX_MISSED_HEARTBEATS.getKey(), 1)
                .put(TranslogReplicator.FLUSH_INTERVAL_SETTING.getKey(), SHORT_TRANSLOG_FLUSH_INTERVAL)
                .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
                .put(DiscoveryModule.ELECTION_STRATEGY_SETTING.getKey(), StatelessElectionStrategy.NAME)
                .put(RecoverySettings.INDICES_RECOVERY_USE_SNAPSHOTS_SETTING.getKey(), false)
                .put(SearchCommitPrefetcherDynamicSettings.PREFETCH_COMMITS_UPON_NOTIFICATIONS_ENABLED_SETTING.getKey(), false)
                .put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.FS)
                .put(ObjectStoreService.BUCKET_SETTING.getKey(), "bucket")
                .put(ObjectStoreService.BASE_PATH_SETTING.getKey(), "object_store")
                .put("node.roles", node.getRoles().stream().map(DiscoveryNodeRole::roleName).collect(Collectors.joining(",")));

            if (node.canContainData()) {
                // cache only uses up to 0.1% disk to be friendly with default region size
                builder.put(SHARED_CACHE_SIZE_SETTING.getKey(), new RatioValue(randomDoubleBetween(0.0d, 0.1d, false)).toString());
            }
            return builder.build();
        }

        @Override
        protected Set<Setting<?>> clusterSettings() {
            final var res = new HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
            res.add(SearchCommitPrefetcherDynamicSettings.PREFETCH_COMMITS_UPON_NOTIFICATIONS_ENABLED_SETTING);
            res.add(SearchCommitPrefetcherDynamicSettings.PREFETCH_SEARCH_IDLE_TIME_SETTING);
            res.add(SearchCommitPrefetcherDynamicSettings.PREFETCH_METRICS_ENABLED_SETTING);
            res.add(SearchCommitPrefetcher.BACKGROUND_PREFETCH_ENABLED_SETTING);
            res.add(SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING);
            res.add(SearchCommitPrefetcher.PREFETCH_REQUEST_SIZE_LIMIT_INDEX_NODE_SETTING);
            res.add(SearchCommitPrefetcher.FORCE_PREFETCH_SETTING);
            res.add(SearchCommitPrefetcherDynamicSettings.FORCE_PREFETCH_MERGE_BLOBS_SETTING);
            res.add(SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP);
            res.add(SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_OPEN_ENGINE_DURING_WARMING_ENABLED_SETTING);
            res.add(SharedBlobCacheWarmingService.UPLOAD_PREWARM_MAX_SIZE_SETTING);
            res.add(SharedBlobCacheWarmingService.WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING);
            res.add(SharedBlobCacheWarmingService.WARM_BYTE_RANGE_PER_FILE_CONCURRENCY_SETTING);
            res.add(SharedBlobCacheWarmingService.PREWARM_INDEX_SHARD_FOR_ID_LOOKUPS_SETTING);
            res.add(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_WITH_SHUTDOWN_SETTING);
            res.add(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_SETTING);
            res.add(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_NON_RELOCATION_SETTING);
            res.add(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RESHARD_TARGET_SETTING);
            res.add(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_GRACE_PERIOD_CAP_SETTING);
            res.add(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_SOURCE_SHUTDOWN_SHARE_FACTOR_SETTING);
            res.add(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING);
            res.add(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING);
            res.add(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING);
            res.add(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_SHARE_SLOTS_WITH_SHUTTING_DOWN_NODES_SETTING);
            res.add(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_OTHER_NODE_SHUTDOWN_GRACE_ELAPSED_TIMEOUT_SETTING);
            res.add(SearchRecoveryTimeoutCalculationService.SEARCH_OFFLINE_WARMING_SOURCE_WARMING_INFO_ENABLED_SETTING);
            res.add(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_CACHE_RATIO_SETTING);
            res.add(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_FILTER_SOURCE_SHARDS_BY_TARGET_SETTING);
            res.add(SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING);
            res.add(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING);
            res.add(TransportStatelessPrimaryRelocationAction.SLOW_RELOCATION_THRESHOLD_SETTING);
            res.add(TransportStatelessPrimaryRelocationAction.SLOW_HANDOFF_THRESHOLD_SETTING);
            res.add(TransportStatelessPrimaryRelocationAction.ID_LOOKUP_RECENCY_THRESHOLD_SETTING);
            res.add(TransportStatelessPrimaryRelocationAction.ID_LOOKUP_PREWARM_MAX_SEGMENTS_SETTING);
            res.add(SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT);
            res.add(StatelessSnapshotSettings.STATELESS_SNAPSHOT_ENABLED_SETTING);
            res.add(StatelessSnapshotSettings.STATELESS_SNAPSHOT_WAIT_FOR_ACTIVE_PRIMARY_TIMEOUT_SETTING);
            res.add(StatelessSnapshotSettings.RELOCATION_DURING_SNAPSHOT_ENABLED_SETTING);
            res.add(RemoveRefreshClusterBlockService.EXPIRE_AFTER_SETTING);
            res.add(StatelessSharedBlobCacheService.STATELESS_CACHE_EVICT_OBSOLETE_REGIONS_ENABLED_SETTING);
            res.add(StatelessSharedBlobCacheService.STATELESS_CACHE_EVICT_OBSOLETE_REGIONS_INDEXING_ENABLED_SETTING);
            res.add(StatelessSharedBlobCacheService.STATELESS_CACHE_DEMOTE_CLOSED_SHARD_REGIONS_ENABLED_SETTING);
            res.add(StatelessSharedBlobCacheService.STATELESS_CACHE_EVICT_DELETED_INDEX_REGIONS_ENABLED_SETTING);
            res.add(StatelessPrimaryRelocationSourceService.PRE_FLUSH_SLOW_UPLOAD_QUEUE_THRESHOLD_SETTING);
            res.add(StatelessPrimaryRelocationSourceService.PREWARM_WAIT_TIMEOUT_SETTING);
            res.add(StatelessPrimaryRelocationSourceService.TRANSFER_HOLLOW_COMMIT_METADATA_SETTING);
            res.add(DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_OUTGOING_RECOVERIES_PER_HEAP_GB_SETTING);
            res.add(DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_OUTGOING_RECOVERIES_SETTING);
            return Set.copyOf(res);
        }

        @Override
        protected PluginsService createPluginsService(Settings settings, Environment environment) {
            return new MockPluginsService(settings, environment, List.of(TestStatelessPlugin.class));
        }

        @Override
        public boolean canUsurpCurrentMaster() {
            return false;
        }

        class StatelessNode extends TestClusterNodes.TestClusterNode {

            private TestStatelessPlugin testStatelessPlugin;
            private StatelessPrimaryRelocationSourceService primaryRelocationService;
            private Map<ActionType<?>, TransportAction<?, ?>> actions;
            private ActionFilters actionFilters;

            StatelessNode(DiscoveryNode node, TransportInterceptorFactory transportInterceptorFactory) {
                super(node, transportInterceptorFactory);
            }

            @Override
            protected void doInit(Map<ActionType<?>, TransportAction<?, ?>> actions, ActionFilters actionFilters) {
                // Make sure bootstrapping removes global cluster block
                clusterService().addListener(
                    new GatewayService(settings, rerouteService, clusterService(), new StatelessShardRoutingRoleStrategy(), threadPool)
                );
                final var pluginServices = mock(Plugin.PluginServices.class);
                when(pluginServices.client()).thenReturn(client);
                when(pluginServices.nodeEnvironment()).thenReturn(nodeEnv);
                when(pluginServices.repositoriesService()).thenReturn(repositoriesService);
                when(pluginServices.threadPool()).thenReturn(threadPool);
                when(pluginServices.clusterService()).thenReturn(clusterService());
                when(pluginServices.indicesService()).thenReturn(indicesService);
                when(pluginServices.projectResolver()).thenReturn(projectResolver);
                testStatelessPlugin = pluginsService.filterPlugins(TestStatelessPlugin.class).findFirst().orElseThrow();
                testStatelessPlugin.createComponents(pluginServices);
                actions.putAll(getActions(actionFilters));
                this.actions = actions;
                this.actionFilters = actionFilters;
            }

            @Override
            protected SnapshotShardContextFactory createSnapshotShardContextFactory() {
                final var plugin = mock(StatelessPlugin.class);
                when(plugin.getClusterService()).thenReturn(clusterService());
                when(plugin.getIndicesService()).thenReturn(indicesService);
                when(plugin.getCommitService()).thenReturn(testStatelessPlugin.statelessCommitService);
                when(plugin.shardBlobContainerFunc()).thenReturn((shardId, primaryTerm) -> {
                    final BlobStore blobStore = testStatelessPlugin.objectStoreService.getProjectBlobStore(shardId);
                    final var shardBasePath = testStatelessPlugin.objectStoreService.shardBasePath(shardId);
                    return blobStore.blobContainer(shardBasePath.add(String.valueOf(primaryTerm)));
                });
                when(plugin.getSnapshotsCommitService()).thenReturn(testStatelessPlugin.snapshotsCommitService);
                return new StatelessSnapshotShardContextFactory(plugin);
            }

            @Override
            protected boolean shouldExecuteTransportRunnableInline(Runnable runnable) {
                // Search→index VBCC chunk fetch can sit under a blocking wait; schedule on the DTQ would deadlock.
                return runnable.toString().contains("[" + TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]]");
            }

            @Override
            public void start(ClusterState initialState) {
                super.start(initialState);
                // registered here rather than in doInit since it needs the coordinator, which is only created on start
                actions.put(
                    TransportConsistentClusterStateReadAction.TYPE,
                    new TransportConsistentClusterStateReadAction(
                        transportService(),
                        actionFilters,
                        clusterService(),
                        testStatelessPlugin.consistencyService,
                        coordinator()
                    )
                );
                testStatelessPlugin.objectStoreService.start();
                testStatelessPlugin.statelessCommitService.start();
                testStatelessPlugin.translogReplicator.start();
                testStatelessPlugin.consistencyService.start();
            }

            @Override
            public void stop() {
                if (primaryRelocationService != null) {
                    primaryRelocationService.stop();
                }
                testStatelessPlugin.consistencyService.stop();
                testStatelessPlugin.translogReplicator.stop();
                testStatelessPlugin.statelessCommitService.stop();
                testStatelessPlugin.storeHeartbeatService.stop();
                testStatelessPlugin.objectStoreService.stop();
                testStatelessPlugin.cacheService.close();
                super.stop();
                // StatelessPrimaryRelocationSourceService::close should be called after IndicesService has already
                // closed all shards.
                if (primaryRelocationService != null) {
                    primaryRelocationService.close();
                }
            }

            @Override
            protected Set<IndexSettingProvider> getIndexSettingProviders() {
                final var statelessIndexSettingProvider = new StatelessIndexSettingProvider();
                return Set.of(statelessIndexSettingProvider);
            }

            private Map<ActionType<?>, TransportAction<?, ?>> getActions(ActionFilters actionFilters) {
                final var primaryRelocationMetricsCollectorProvider = new StatelessPrimaryRelocationMetricsCollectorProvider(
                    StatelessPrimaryRelocationMetricsCollector.NOOP
                );
                primaryRelocationService = new StatelessPrimaryRelocationSourceService(
                    settings,
                    clusterService(),
                    transportService().getThreadPool(),
                    indicesService,
                    testStatelessPlugin.hollowShardsService,
                    new StatelessCommitServiceProvider(testStatelessPlugin.statelessCommitService),
                    mock(IndexShardCacheWarmer.class),
                    HollowShardsMetrics.NOOP,
                    primaryRelocationMetricsCollectorProvider,
                    client,
                    ByteSizeValue.ofBytes(Long.MAX_VALUE)
                );
                final var primaryRelocationTargetService = new StatelessPrimaryRelocationTargetService(
                    clusterService(),
                    transportService().getThreadPool(),
                    indicesService,
                    new StatelessCommitServiceProvider(testStatelessPlugin.statelessCommitService),
                    mock(IndexShardCacheWarmer.class),
                    primaryRelocationMetricsCollectorProvider
                );
                final var transportPrimaryRelocationAction = new TransportStatelessPrimaryRelocationAction(
                    transportService(),
                    actionFilters,
                    indicesService,
                    new CompositeRecoverySchedulingListener(),
                    primaryRelocationService,
                    peerRecoveryTargetService,
                    primaryRelocationMetricsCollectorProvider
                );
                primaryRelocationService.start();
                return Map.of(
                    TransportNewCommitNotificationAction.TYPE,
                    new TransportNewCommitNotificationAction(
                        clusterService(),
                        transportService(),
                        shardStateAction,
                        actionFilters,
                        indicesService,
                        mock(SearchShardSizeCollector.class)
                    ),
                    TransportSendRecoveryCommitRegistrationAction.TYPE,
                    new TransportSendRecoveryCommitRegistrationAction(clusterService(), transportService(), indicesService, actionFilters),
                    TransportRegisterCommitForRecoveryAction.TYPE,
                    new TransportRegisterCommitForRecoveryAction(transportService(), indicesService, clusterService(), actionFilters),
                    StatelessPrimaryRelocationAction.TYPE,
                    transportPrimaryRelocationAction,
                    TransportStatelessPrimaryRelocationPrewarmAction.TYPE,
                    new TransportStatelessPrimaryRelocationPrewarmAction(transportService(), actionFilters, primaryRelocationTargetService),
                    TransportStatelessPrimaryRelocationHandoffAction.TYPE,
                    new TransportStatelessPrimaryRelocationHandoffAction(
                        transportService(),
                        actionFilters,
                        peerRecoveryTargetService,
                        primaryRelocationTargetService
                    ),
                    StatelessUnpromotableRelocationAction.TYPE,
                    new TransportStatelessUnpromotableRelocationAction(
                        transportService(),
                        clusterService(),
                        actionFilters,
                        indicesService,
                        peerRecoveryTargetService,
                        projectResolver,
                        searchService,
                        new PITRelocationService(),
                        new StatelessComponents(mock(TranslogReplicator.class), testStatelessPlugin.objectStoreService),
                        new PitRelocationMetrics(MeterRegistry.NOOP),
                        testStatelessPlugin.cacheWarmingService
                    ),
                    TransportShardRefreshAction.TYPE,
                    new TransportShardRefreshAction(
                        settings,
                        transportService(),
                        clusterService(),
                        indicesService,
                        threadPool,
                        shardStateAction,
                        actionFilters,
                        projectResolver
                    ),
                    TransportGetVirtualBatchedCompoundCommitChunkAction.TYPE,
                    new TransportGetVirtualBatchedCompoundCommitChunkAction(
                        actionFilters,
                        bigArrays,
                        transportService(),
                        indicesService,
                        clusterService(),
                        mock(GetVirtualBatchedCompoundCommitChunksPressure.class),
                        new StatelessCommitServiceProvider(testStatelessPlugin.statelessCommitService),
                        projectResolver,
                        GetVirtualBatchedCompoundCommitChunkMetrics.NOOP
                    ),
                    TransportGetShardSnapshotCommitInfoAction.TYPE,
                    new TransportGetShardSnapshotCommitInfoAction(
                        clusterService(),
                        transportService(),
                        actionFilters,
                        testStatelessPlugin.snapshotsCommitService
                    )
                );
            }

            @Override
            protected AllocationService createAllocationService(Settings settings, SnapshotsInfoService snapshotsInfoService) {
                final ClusterSettings clusterSettings = new ClusterSettings(
                    settings,
                    Sets.addToCopy(
                        ClusterSettings.BUILT_IN_CLUSTER_SETTINGS,
                        SnapshotRestoreAllocationSettings.SNAPSHOT_RESTORE_ALLOCATION_ENABLED
                    )
                );
                final AllocationService allocationService = new AllocationService(
                    randomAllocationDeciders(settings, clusterSettings, List.of(new ClusterPlugin() {
                        @Override
                        public Collection<AllocationDecider> createAllocationDeciders(Settings settings, ClusterSettings clusterSettings) {
                            return List.of(new StatelessAllocationDecider());
                        }
                    })),
                    createShardsAllocator(settings),
                    EmptyClusterInfoService.INSTANCE,
                    snapshotsInfoService,
                    new StatelessShardRoutingRoleStrategy(),
                    clusterSettings
                );
                allocationService.setExistingShardsAllocators(
                    Map.of(StatelessPlugin.NAME, new StatelessExistingShardsAllocator(clusterSettings))
                );
                return allocationService;
            }

            @Override
            protected Supplier<CoordinationState.PersistedState> getPersistedStateSupplier(ClusterState initialState, DiscoveryNode node) {
                final var persistedClusterStateService = new StatelessPersistedClusterStateService(
                    nodeEnv,
                    namedXContentRegistry,
                    clusterService().getClusterSettings(),
                    threadPool::relativeTimeInMillis,
                    () -> testStatelessPlugin.statelessElectionStrategy,
                    () -> testStatelessPlugin.objectStoreService,
                    threadPool,
                    CompatibilityVersions.EMPTY,
                    () -> false
                );

                final CoordinationState.PersistedState persistedState;
                try {
                    persistedState = persistedClusterStateService.createPersistedState(settings, node);
                } catch (IOException e) {
                    assert false;
                    throw new UncheckedIOException(e);
                }
                return () -> persistedState;
            }

            @Override
            protected ElectionStrategy createElectionStrategy() {
                return testStatelessPlugin.statelessElectionStrategy;
            }

            @Override
            protected LeaderHeartbeatService getLeaderHeartbeatService() {
                return testStatelessPlugin.storeHeartbeatService;
            }

            @Override
            protected Reconfigurator createReconfigurator() {
                return new SingleNodeReconfigurator(clusterService().getSettings(), clusterService().getClusterSettings());
            }

            @Override
            protected PreVoteCollector.Factory createPrevoteCollector() {
                return (
                    transportService,
                    startElection,
                    updateMaxTermSeen,
                    electionStrategy,
                    nodeHealthService,
                    leaderHeartbeatService) -> new AtomicRegisterPreVoteCollector(
                        (StoreHeartbeatService) leaderHeartbeatService,
                        startElection
                    );
            }

            void gracefullyAbdicate() {
                final String masterNodeId = node().getId();

                // Submit a cluster state update to put the master node in shutdown mode, triggering abdication
                clusterService().submitUnbatchedStateUpdateTask("add shutdown for test", new ClusterStateUpdateTask() {
                    @Override
                    public ClusterState execute(ClusterState currentState) {
                        return currentState.copyAndUpdateMetadata(
                            metadata -> metadata.putCustom(
                                NodesShutdownMetadata.TYPE,
                                new NodesShutdownMetadata(
                                    Map.of(
                                        masterNodeId,
                                        SingleNodeShutdownMetadata.builder()
                                            .setNodeId(masterNodeId)
                                            .setType(SingleNodeShutdownMetadata.Type.RESTART)
                                            .setStartedAtMillis(0L)
                                            .setReason("master failover for test")
                                            .build()
                                    )
                                )
                            )
                        );
                    }

                    @Override
                    public void onFailure(Exception e) {
                        throw new AssertionError("failed to add shutdown metadata", e);
                    }
                });

                // Schedule removal of the shutdown metadata once a different master has been elected
                scheduleRemoveShutdownMetadata(masterNodeId);
            }

            private void scheduleRemoveShutdownMetadata(String oldMasterNodeId) {
                scheduleSoon(new Runnable() {
                    @Override
                    public void run() {
                        // Wait until all nodes agree on a new master that is not the old one
                        String newMasterName = null;
                        for (TestClusterNode node : nodes().values()) {
                            final String masterNodeId = node.clusterService().state().nodes().getMasterNodeId();
                            if (masterNodeId == null || masterNodeId.equals(oldMasterNodeId)) {
                                scheduleSoon(this);
                                return;
                            }
                            if (newMasterName == null) {
                                newMasterName = node.clusterService().state().nodes().getMasterNode().getName();
                            }
                        }
                        // All nodes agree on the new master, submit task to remove shutdown metadata
                        nodes().get(newMasterName)
                            .clusterService()
                            .submitUnbatchedStateUpdateTask("remove shutdown for test", new ClusterStateUpdateTask() {
                                @Override
                                public ClusterState execute(ClusterState currentState) {
                                    return currentState.copyAndUpdateMetadata(
                                        metadata -> metadata.putCustom(NodesShutdownMetadata.TYPE, new NodesShutdownMetadata(Map.of()))
                                    );
                                }

                                @Override
                                public void onFailure(Exception e) {
                                    throw new AssertionError("failed to remove shutdown metadata", e);
                                }
                            });
                    }
                });
            }
        }
    }

    public static class TestStatelessPlugin extends Plugin implements EnginePlugin {

        private static final Logger logger = LogManager.getLogger(TestStatelessPlugin.class);

        private final Settings settings;
        private final boolean hasIndexRole;
        private final boolean hasMasterRole;
        private final boolean hasSearchRole;
        private ProjectResolver projectResolver;
        private ThreadPool threadPool;
        private Executor bccHeaderReadExecutor;
        private Client client;
        private ClusterService clusterService;
        private ObjectStoreService objectStoreService;
        private StatelessSharedBlobCacheService cacheService;
        private CacheBlobReaderService cacheBlobReaderService;
        private SharedBlobCacheWarmingService cacheWarmingService;
        private StatelessElectionStrategy statelessElectionStrategy;
        private StoreHeartbeatService storeHeartbeatService;
        private StatelessClusterConsistencyService consistencyService;
        private StatelessCommitService statelessCommitService;
        private SnapshotsCommitService snapshotsCommitService;
        private ClosedShardService closedShardService;
        private TranslogReplicator translogReplicator;
        private HollowShardsService hollowShardsService;
        private ReshardIndexService reshardIndexService;
        private SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService;
        private WarmingRatioProviderFactory warmingRatioProviderFactory;

        public TestStatelessPlugin(Settings settings) {
            this.settings = settings;
            this.hasIndexRole = DiscoveryNode.hasRole(settings, DiscoveryNodeRole.INDEX_ROLE);
            this.hasMasterRole = DiscoveryNode.isMasterNode(settings);
            this.hasSearchRole = DiscoveryNode.hasRole(settings, DiscoveryNodeRole.SEARCH_ROLE);
        }

        @Override
        public Collection<?> createComponents(PluginServices services) {
            this.projectResolver = services.projectResolver();
            this.threadPool = services.threadPool();
            this.bccHeaderReadExecutor = new BCCHeaderReadExecutor(settings, threadPool, MeterRegistry.NOOP);
            this.client = services.client();
            this.clusterService = services.clusterService();

            this.objectStoreService = new ObjectStoreService(
                settings,
                services.repositoriesService(),
                threadPool,
                clusterService,
                projectResolver,
                MeterRegistry.NOOP
            );
            this.cacheService = new StatelessSharedBlobCacheService(
                services.nodeEnvironment(),
                settings,
                threadPool,
                BlobCacheMetrics.NOOP,
                clusterService,
                services.indicesService(),
                new ThreadLocalDirectoryMetricHolder<>(BlobStoreCacheDirectoryMetrics::new)
            );

            this.cacheBlobReaderService = new CacheBlobReaderService(
                settings,
                cacheService,
                client,
                threadPool,
                TestUtils.unmeteredFillCacheMemoryPressure(settings, threadPool)
            );
            this.searchRecoveryTimeoutCalculationService = new SearchRecoveryTimeoutCalculationService(
                cacheService,
                threadPool,
                clusterService.getClusterSettings(),
                clusterService.getSettings(),
                ByteSizeValue.ZERO,
                TelemetryProvider.NOOP
            );
            this.cacheWarmingService = new SharedBlobCacheWarmingService(
                cacheService,
                threadPool,
                TelemetryProvider.NOOP,
                clusterService.getClusterSettings(),
                searchRecoveryTimeoutCalculationService
            ) {
                @Override
                public void warmCacheBeforeUpload(BlobUploadSource source, ActionListener<Void> listener) {
                    listener.onResponse(null);
                }

                @Override
                protected void warmCacheMerge(
                    String mergeId,
                    ShardId shardId,
                    Store store,
                    List<SegmentCommitInfo> segmentsToMerge,
                    Function<String, BlobLocation> blobLocationResolver,
                    BooleanSupplier mergeCancelled,
                    ActionListener<Void> listener
                ) {
                    listener.onResponse(null);
                }

                @Override
                protected void warmCacheForShardOpen(
                    Type type,
                    IndexShard indexShard,
                    StatelessCompoundCommit commit,
                    BlobStoreCacheDirectory directory,
                    boolean preWarmForIdLookup,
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
                    ActionListener<Void> listener
                ) {
                    listener.onResponse(null);
                }
            };

            this.statelessElectionStrategy = new StatelessElectionStrategy(objectStoreService::getClusterStateBlobContainer, threadPool) {
                @Override
                protected Executor getExecutor() {
                    return EsExecutors.DIRECT_EXECUTOR_SERVICE;
                }
            };
            this.storeHeartbeatService = StoreHeartbeatService.create(
                new StatelessHeartbeatStore(objectStoreService::getClusterStateHeartbeatContainer, threadPool),
                threadPool,
                settings,
                statelessElectionStrategy::getCurrentLeaseTerm
            );
            this.consistencyService = new StatelessClusterConsistencyService(
                clusterService,
                statelessElectionStrategy,
                threadPool,
                settings
            );
            this.statelessCommitService = new StatelessCommitService(
                settings,
                objectStoreService,
                clusterService,
                services.indicesService(),
                client,
                new StatelessCommitCleaner(consistencyService, threadPool, objectStoreService, client),
                cacheService,
                cacheWarmingService,
                TelemetryProvider.NOOP
            );
            clusterService.addListener(statelessCommitService);
            this.snapshotsCommitService = new SnapshotsCommitService(
                clusterService,
                services.indicesService(),
                statelessCommitService,
                threadPool,
                MeterRegistry.NOOP
            );
            clusterService.addListener(snapshotsCommitService);
            this.closedShardService = new ClosedShardService();
            this.translogReplicator = new TranslogReplicator(
                threadPool,
                settings,
                objectStoreService,
                consistencyService,
                projectResolver.supportsMultipleProjects()
            );

            hollowShardsService = mock(HollowShardsService.class);
            // Let hollowShardsService pass on mutable operation check
            doAnswer(invocation -> {
                ActionListener<Void> listener = invocation.getArgument(3);
                listener.onResponse(null);
                return null;
            }).when(hollowShardsService).beforeMutableOperation(any(), anyBoolean(), any(), anyActionListener());
            when(hollowShardsService.isHollowShard(any(ShardId.class))).thenReturn(false);
            when(hollowShardsService.isHollowableIndexShard(any(IndexShard.class), anyBoolean())).thenReturn(false);

            // Let reshardIndexService pass on refresh check
            reshardIndexService = mock(ReshardIndexService.class);
            doAnswer(invocation -> {
                ActionListener<Void> listener = invocation.getArgument(1);
                listener.onResponse(null);
                return null;
            }).when(reshardIndexService).maybeAwaitSplit(any(ShardId.class), anyActionListener());

            if (hasMasterRole) {
                return List.of(new RemoveRefreshClusterBlockService(settings, clusterService, threadPool));
            }
            warmingRatioProviderFactory = shardId -> mock(WarmingRatioProvider.class);
            return List.of();
        }

        @Override
        public void onIndexModule(IndexModule indexModule) {
            if (hasIndexRole) {
                indexModule.addIndexEventListener(new IndexEventListener() {

                    @Override
                    public void afterIndexShardCreated(IndexShard indexShard) {
                        statelessCommitService.register(indexShard.shardId(), indexShard.getOperationPrimaryTerm(), () -> {
                            final var shardRouting = indexShard.routingEntry();
                            return shardRouting.initializing() && shardRouting.recoverySource().getType() != RecoverySource.Type.PEER;
                        }, () -> indexShard.mapperService().mappingLookup(), indexShard::addGlobalCheckpointListener, () -> {
                            Engine engineOrNull = indexShard.getEngineOrNull();
                            if (engineOrNull instanceof IndexEngine engine) {
                                engine.syncTranslogReplicator(ActionListener.noop());
                            } else if (engineOrNull == null) {
                                throw new AlreadyClosedException("engine is closed");
                            } else {
                                throw new AssertionError("Engine is " + engineOrNull);
                            }
                        });
                        statelessCommitService.registerCommitNotificationSuccessListener(indexShard.shardId(), (gen) -> {
                            indexShard.withEngineOrNull(engine -> {
                                if (engine instanceof IndexEngine e) {
                                    e.commitSuccess(gen);
                                }
                                return null;
                            });
                        });
                    }

                    @Override
                    public void beforeIndexShardRecovery(
                        IndexShard indexShard,
                        IndexSettings indexSettings,
                        ActionListener<Void> listener
                    ) {
                        // Mirrors StatelessIndexNodeLifecycleListener, which registers with the translog replicator when recovery starts
                        ActionListener.run(listener, l -> {
                            translogReplicator.register(indexShard.shardId(), indexShard.getOperationPrimaryTerm(), seqNo -> {
                                var engine = indexShard.getEngineOrNull();
                                if (engine instanceof IndexEngine indexEngine) {
                                    indexEngine.objectStorePersistedSeqNoConsumer().accept(seqNo);
                                    try {
                                        if (indexShard.routingEntry().state() != ShardRoutingState.INITIALIZING) {
                                            indexShard.updateLocalCheckpointForShard(
                                                indexShard.routingEntry().allocationId().getId(),
                                                indexEngine.getPersistedLocalCheckpoint()
                                            );
                                        }
                                    } catch (Exception e) {
                                        logger.debug(() -> "Failed to update local checkpoint", e);
                                    }
                                }
                            });
                            l.onResponse(null);
                        });
                    }

                    @Override
                    public void beforeIndexRemoved(IndexService indexService, IndexRemovalReason reason) {
                        if (reason == IndexRemovalReason.DELETED) {
                            statelessCommitService.markIndexDeleting(
                                indexService.shardIds().stream().map(id -> new ShardId(indexService.index(), id)).toList()
                            );
                        }
                    }

                    @Override
                    public void afterIndexShardClosed(ShardId shardId, IndexShard indexShard, Settings indexSettings) {
                        if (indexShard != null) {
                            statelessCommitService.unregisterCommitNotificationSuccessListener(shardId);
                            statelessCommitService.closeShard(shardId);
                            snapshotsCommitService.releaseCommitsAndRemoveShardAfterShardClosed(shardId);
                        }
                    }

                    @Override
                    public void afterIndexShardDeleted(ShardId shardId, Settings indexSettings) {
                        statelessCommitService.delete(shardId);
                    }

                    @Override
                    public void onStoreClosed(ShardId shardId) {
                        statelessCommitService.unregister(shardId);
                        translogReplicator.unregister(shardId);
                    }
                });
                indexModule.setIndexCommitListener(createIndexCommitListener());
                indexModule.setDirectoryWrapper((in, shardRouting) -> {
                    if (shardRouting.isPromotableToPrimary()) {
                        Lucene.cleanLuceneIndex(in);
                        var indexCacheDirectory = new IndexBlobStoreCacheDirectory(cacheService, shardRouting.shardId());
                        return new IndexDirectory(in, indexCacheDirectory, statelessCommitService::onGenerationalFileDeletion, true);
                    } else {
                        return in;
                    }
                });
            }

            if (hasSearchRole) {
                indexModule.addIndexEventListener(new IndexEventListener() {
                    @Override
                    public void onStoreClosed(ShardId shardId) {
                        closedShardService.onStoreClose(shardId);
                    }
                });
                indexModule.setDirectoryWrapper((in, shardRouting) -> {
                    if (shardRouting.isSearchable()) {
                        in.close();
                        return new SearchDirectory(
                            cacheService,
                            cacheBlobReaderService,
                            new AtomicMutableObjectStoreUploadTracker(),
                            shardRouting.shardId(),
                            randomBoolean(),
                            indexModule.indexSettings().getIndexVersionCreated()
                        );
                    } else {
                        return in;
                    }
                });
            }

            if (hasIndexRole) {
                indexModule.addIndexEventListener(
                    new StatelessIndexNodeRecoveryListener(
                        threadPool,
                        statelessCommitService,
                        objectStoreService,
                        translogReplicator,
                        cacheWarmingService,
                        hollowShardsService,
                        mock(SplitTargetService.class),
                        mock(SplitSourceService.class),
                        projectResolver,
                        bccHeaderReadExecutor,
                        cacheService,
                        snapshotsCommitService,
                        StatelessPrimaryRelocationMetricsCollector.NOOP
                    )
                );
            }
            if (hasSearchRole) {
                indexModule.addIndexEventListener(
                    new StatelessSearchNodeRecoveryListener(
                        objectStoreService,
                        new RecoveryCommitRegistrationHandler(client, clusterService),
                        cacheWarmingService,
                        projectResolver,
                        bccHeaderReadExecutor,
                        clusterService,
                        warmingRatioProviderFactory,
                        client
                    )
                );
            }
        }

        private Engine.IndexCommitListener createIndexCommitListener() {
            return new Engine.IndexCommitListener() {
                @Override
                public void onNewCommit(
                    ShardId shardId,
                    Store store,
                    long primaryTerm,
                    Engine.IndexCommitRef indexCommitRef,
                    Set<String> additionalFiles
                ) {
                    final long translogRecoveryStartFile;
                    final long translogReleaseEndFile;
                    try {
                        Map<String, String> userData = indexCommitRef.getIndexCommit().getUserData();
                        String startFile = userData.get(StatelessCompoundCommit.TRANSLOG_RECOVERY_START_FILE);
                        String releaseFile = userData.get(IndexEngine.TRANSLOG_RELEASE_END_FILE);
                        if (startFile == null) {
                            assert releaseFile == null : "release file is set to " + releaseFile + " but start file is not set";
                            translogRecoveryStartFile = translogReplicator.getMaxUploadedFile() + 1;
                            translogReleaseEndFile = -1;
                        } else {
                            translogRecoveryStartFile = Long.parseLong(startFile);
                            if (releaseFile == null) {
                                translogReleaseEndFile = translogRecoveryStartFile;
                            } else {
                                translogReleaseEndFile = Long.parseLong(releaseFile);
                            }
                        }
                    } catch (IOException e) {
                        assert false : e; // should never happen, none of the Lucene implementations throw this.
                        throw new UncheckedIOException(e);
                    }

                    statelessCommitService.onCommitCreation(
                        new StatelessCommitRef(
                            shardId,
                            indexCommitRef,
                            additionalFiles,
                            primaryTerm,
                            translogRecoveryStartFile,
                            translogReleaseEndFile
                        )
                    );
                }

                @Override
                public void onIndexCommitDelete(ShardId shardId, IndexCommit deletedCommit) {
                    statelessCommitService.markCommitDeleted(shardId, deletedCommit.getGeneration());
                }
            };
        }

        @Override
        public Optional<EngineFactory> getEngineFactory(IndexSettings indexSettings) {
            return Optional.of(config -> {
                TranslogConfig translogConfig = config.getTranslogConfig();
                translogReplicator.setBigArrays(translogConfig.getBigArrays());
                if (config.isPromotableToPrimary()) {
                    TranslogConfig newTranslogConfig = new TranslogConfig(
                        translogConfig.getShardId(),
                        translogConfig.getTranslogPath(),
                        translogConfig.getIndexSettings(),
                        translogConfig.getBigArrays(),
                        translogConfig.getBufferSize(),
                        translogConfig.getDiskIoBufferPool(),
                        translogReplicator.listenerFor(translogConfig.getShardId()),
                        false // translog is replicated to the object store, no need fsync that
                    );

                    EngineConfig newConfig = EngineConfig.builder(config)
                        .translogConfig(newTranslogConfig)
                        .indexDeletionPolicyWrapper(policy -> policy)
                        .build();

                    return new IndexEngine(
                        newConfig,
                        translogReplicator,
                        objectStoreService::getTranslogBlobContainer,
                        statelessCommitService,
                        mock(HollowShardsService.class),
                        cacheWarmingService,
                        new RefreshManagerService.Noop(),
                        reshardIndexService,
                        statelessCommitService.getCommitBlobsDependenciesResolverForShard(newConfig.getShardId()),
                        DocumentParsingProvider.EMPTY_INSTANCE,
                        new IndexEngine.EngineMetrics(TranslogRecoveryMetrics.NOOP, MergeMetrics.NOOP, HollowShardsMetrics.NOOP),
                        new IndexEngineDynamicSettings(
                            new ClusterSettings(
                                newConfig.getIndexSettings().getNodeSettings(),
                                Sets.addToCopy(
                                    ClusterSettings.BUILT_IN_CLUSTER_SETTINGS,
                                    IndexEngine.MERGE_FORCE_REFRESH_SIZE,
                                    IndexEngine.MERGE_BACKLOG_THROTTLE_FACTOR
                                )
                            )
                        ),
                        shardId -> true,
                        statelessCommitService.getShardLocalCommitsTracker(newConfig.getShardId()).shardLocalReadersTracker()
                    );
                } else {
                    return new SearchEngine(
                        config,
                        closedShardService,
                        cacheService,
                        clusterService.getClusterSettings(),
                        mock(SearchCommitPrefetcher.PrefetchExecutor.class), // prefetch is disabled
                        new SearchCommitPrefetcherDynamicSettings(clusterService.getClusterSettings()),
                        NoopCircuitBreaker.INSTANCE,
                        StatelessReaderHeapMetrics.NOOP,
                        new ReshardSearchFilters(Settings.EMPTY),
                        SearchCommitPrefetcherMetrics.NOOP
                    );
                }
            });
        }
    }
}
