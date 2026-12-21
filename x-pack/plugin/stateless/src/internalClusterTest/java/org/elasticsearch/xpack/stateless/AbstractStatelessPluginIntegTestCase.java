/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.node.stats.NodeStats;
import org.elasticsearch.action.admin.cluster.node.stats.NodesStatsResponse;
import org.elasticsearch.action.admin.cluster.snapshots.create.CreateSnapshotResponse;
import org.elasticsearch.action.admin.indices.stats.CommonStatsFlags;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.blobcache.BlobCachePlugin;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.ClusterStateUpdateTask;
import org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.decider.ConcurrentRebalanceAllocationDecider;
import org.elasticsearch.cluster.routing.allocation.decider.ThrottlingAllocationDecider;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.fs.FsBlobContainer;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.unit.RatioValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.discovery.DiscoveryModule;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.MergeMetrics;
import org.elasticsearch.index.recovery.RecoveryStats;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.IndexingMemoryController;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.indices.recovery.CompositeRecoverySchedulingListener;
import org.elasticsearch.indices.recovery.DataNodeRecoveryThrottlingSettings;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.indices.recovery.TestRecoverySchedulingListener;
import org.elasticsearch.node.NodeRoleSettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.repositories.RepositoryStats;
import org.elasticsearch.repositories.RepositoryStatsSnapshot;
import org.elasticsearch.snapshots.SnapshotInfo;
import org.elasticsearch.snapshots.SnapshotState;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.allocation.StatelessThrottlingConcurrentRecoveriesAllocationDecider;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcherDynamicSettings;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeoutCalculationService;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.cache.WarmingRatioProvider;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessElectionStrategy;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobUploadSource;
import org.elasticsearch.xpack.stateless.commits.HollowShardsService;
import org.elasticsearch.xpack.stateless.commits.MergeBlob;
import org.elasticsearch.xpack.stateless.commits.MergeBlobInjector;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitCleaner;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.HollowIndexEngine;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator;
import org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicatorReader;
import org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicatorTestUtils;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreTestUtils;
import org.elasticsearch.xpack.stateless.recovery.StatelessPrimaryRelocationSourceService;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.elasticsearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.elasticsearch.action.support.WriteRequest.RefreshPolicy.WAIT_UNTIL;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.stateless.StatelessPlugin.MERGE_BLOBS_ENABLED;
import static org.elasticsearch.xpack.stateless.commits.HollowShardsService.STATELESS_HOLLOW_INDEX_SHARDS_ENABLED;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0, numClientNodes = 0)
public abstract class AbstractStatelessPluginIntegTestCase extends ESIntegTestCase {

    @Override
    protected boolean addMockInternalEngine() {
        return false;
    }

    @Override
    protected boolean forceSingleDataPath() {
        return true;
    }

    @Override
    protected boolean addMockFSIndexStore() {
        return false;
    }

    @Override
    protected boolean autoManageVotingExclusions() {
        return false;
    }

    private int uploadMaxCommits;
    private boolean useBasePath;
    private boolean hollowIndexShardsDisabled;
    private boolean hollowIndexShardsZeroTtl;
    // TODO(szybia): remove once merge blobs are uploaded for real
    private MockLog mergeBlobLogCapture;
    // Drawn once per test so that all nodes share the same recovery throttling configuration
    // Note that individual tests can override those settings.
    private Settings recoveryThrottlingSettings = Settings.EMPTY;

    @Before
    public void setup() {
        uploadMaxCommits = randomBoolean()
            ? between(1, 10)
            : StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getDefault(Settings.EMPTY);
        useBasePath = randomBoolean();
        if (randomBoolean()) {
            // Randomly disable hollow shards
            hollowIndexShardsDisabled = true;
        } else if (randomBoolean()) {
            // Randomly make TTL zero for hollowing shards
            hollowIndexShardsZeroTtl = true;
        }
        if (randomBoolean()) {
            recoveryThrottlingSettings = randomDataNodeRecoveryThrottlingSettings();
            logger.info(
                "Configuring data node recovery throttling settings (individual tests then may override some of them): {}",
                recoveryThrottlingSettings
            );
        }
        if (MERGE_BLOBS_ENABLED) {
            final boolean injectMergeBlobs = randomBoolean();
            MergeBlobInjector.resetWithEnabledAndRandomSeed(injectMergeBlobs, randomLong());
            if (injectMergeBlobs) {
                mergeBlobLogCapture = MockLog.capture("");
                mergeBlobLogCapture.addExpectation(new NoMergeBlobWarningExpectation());
            }
        }
    }

    @After
    public void afterTest() throws Exception {
        // This works for stateless as we build a new cluster for each TEST. However, if we move to SUITE this might need to be in
        // AfterClass depending on the test's needs.
        waitForMergesToFinish();
        // Release translog buffer pages left by shards that closed before their post-write sync, else the breaker check fails
        for (StatelessComponents components : internalCluster().getInstances(StatelessComponents.class)) {
            TranslogReplicatorTestUtils.requestSyncFlush(components.getTranslogReplicator());
        }
        // TODO(szybia): remove once merge blobs are uploaded for real
        if (MERGE_BLOBS_ENABLED && mergeBlobLogCapture != null) {
            try {
                assertInjectedMergeBlobsStillPresent();
            } catch (Throwable t) {
                try {
                    assertNoMergeBlobLoggingWarnings();
                } catch (Throwable suppressed) {
                    t.addSuppressed(suppressed);
                }
                throw t;
            }
            assertNoMergeBlobLoggingWarnings();
        }
    }

    private static void waitForMergesToFinish() throws Exception {
        InternalTestCluster internalTestCluster = internalCluster();
        Iterable<MergeMetrics> mergeMetrics = internalTestCluster.getInstances(MergeMetrics.class);
        assertBusy(
            () -> assertThat(
                StreamSupport.stream(mergeMetrics.spliterator(), false)
                    .mapToLong(m -> m.getQueuedMergeSizeInBytes() + m.getRunningMergeSizeInBytes())
                    .sum(),
                equalTo(0L)
            )
        );
    }

    public int getUploadMaxCommits() {
        return uploadMaxCommits;
    }

    /// Merge blobs are never deleted, so every injected blob must still be readable unchanged, unless its index was deleted or its
    /// shard id no longer exists (whole directories are deleted in both cases).
    // TODO(szybia): remove once merge blobs are uploaded for real
    private static void assertInjectedMergeBlobsStillPresent() throws Exception {
        if (internalCluster().size() == 0) {
            return;
        }
        final var components = internalCluster().getInstances(StatelessComponents.class).iterator();
        if (components.hasNext() == false) {
            return;
        }
        // any node will do, they all share one object store
        final ObjectStoreService objectStoreService = components.next().getObjectStoreService();
        // a blob scheduled right after an upload may still be in flight when the test ends, hence assertBusy
        assertBusy(() -> {
            final ClusterState state = internalCluster().clusterService().state();
            final List<String> problems = new ArrayList<>();
            // re-read on every attempt: a blob is registered before its write and unregistered if the write fails
            for (var blob : MergeBlobInjector.injected()) {
                final var indexMetadata = state.metadata().findIndex(blob.shardId().getIndex());
                if (indexMetadata.isEmpty() || blob.shardId().id() >= indexMetadata.get().getNumberOfShards()) {
                    continue;
                }
                try (
                    InputStream in = objectStoreService.getProjectBlobContainer(blob.shardId(), blob.primaryTerm())
                        .readBlob(OperationPurpose.INDICES, blob.blobName())
                ) {
                    if (Arrays.equals(in.readAllBytes(), blob.bytes()) == false) {
                        problems.add(blob + " has different content");
                    }
                } catch (Exception e) {
                    problems.add(blob + " cannot be read: " + e);
                }
            }
            assertThat("injected merge blobs missing or modified", problems, empty());
        });
    }

    // TODO(szybia): remove once merge blobs are uploaded for real
    private void assertNoMergeBlobLoggingWarnings() {
        if (mergeBlobLogCapture == null) {
            return;
        }
        try (var capture = mergeBlobLogCapture) {
            mergeBlobLogCapture = null;
            capture.assertAllExpectationsMatched();
        }
    }

    /// Check there's no >= WARN logs that mention a merge blob. Only works for tests which don't define their own [MockLog].
    private static class NoMergeBlobWarningExpectation implements MockLog.LoggingExpectation {
        private final List<String> seen = new CopyOnWriteArrayList<>();

        @Override
        public void match(LogEvent event) {
            if (event.getLevel().isMoreSpecificThan(Level.WARN) == false) {
                return;
            }
            final String message = event.getMessage().getFormattedMessage();
            final Throwable thrown = event.getThrown();
            if (message.contains(MergeBlob.PREFIX) || (thrown != null && ExceptionsHelper.stackTrace(thrown).contains(MergeBlob.PREFIX))) {
                seen.add("[" + event.getLoggerName() + "] " + message + (thrown != null ? " (" + thrown + ")" : ""));
            }
        }

        @Override
        public void assertMatched() {
            assertThat("WARN or ERROR logs mentioning a merge blob", seen, empty());
        }
    }

    public static final String SYSTEM_INDEX_NAME = ".sys-idx";

    protected void createSystemIndex(Settings indexSettings) {
        createIndex(SYSTEM_INDEX_NAME, indexSettings);
    }

    public static class SystemIndexTestPlugin extends Plugin implements SystemIndexPlugin {

        @Override
        public Collection<SystemIndexDescriptor> getSystemIndexDescriptors(Settings settings) {
            return List.of(
                SystemIndexDescriptor.builder()
                    .setIndexPattern(SYSTEM_INDEX_NAME + "*")
                    .setDescription("Test system indices")
                    .setType(SystemIndexDescriptor.Type.INTERNAL_UNMANAGED)
                    .build()
            );
        }

        @Override
        public String getFeatureName() {
            return SystemIndexTestPlugin.class.getSimpleName();
        }

        @Override
        public String getFeatureDescription() {
            return "A simple test plugin with test indices";
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final var plugins = new ArrayList<Class<? extends Plugin>>();
        plugins.addAll(super.nodePlugins());
        plugins.addAll(getRequiredNodePlugins(addMockFsRepository()));
        return List.copyOf(plugins);
    }

    public static Collection<Class<? extends Plugin>> getRequiredNodePlugins(boolean addMockFsRepository) {
        var plugins = new ArrayList<Class<? extends Plugin>>();
        plugins.add(BlobCachePlugin.class);
        plugins.add(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(MockTransportService.TestPlugin.class);
        plugins.add(SystemIndexTestPlugin.class);
        if (addMockFsRepository) {
            plugins.add(ConcurrentMultiPartUploadsMockFsRepository.Plugin.class);
        }
        return List.copyOf(plugins);
    }

    public static class NoopSharedBlobCacheWarmingService extends SharedBlobCacheWarmingService {
        public NoopSharedBlobCacheWarmingService(
            StatelessSharedBlobCacheService cacheService,
            ThreadPool threadPool,
            ClusterSettings clusterSettings,
            SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
        ) {
            super(cacheService, threadPool, TelemetryProvider.NOOP, clusterSettings, searchRecoveryTimeoutCalculationService);
        }

        @Override
        protected void warmCacheForShardOpen(
            Type type,
            IndexShard indexShard,
            StatelessCompoundCommit commit,
            BlobStoreCacheDirectory blobStoreCacheDirectory,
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
            BlobStoreCacheDirectory blobStoreCacheDirectory,
            WarmingRatioProvider warmingRatioProvider,
            @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
            BooleanSupplier recoveryCancelled,
            ActionListener<Void> listener
        ) {
            listener.onResponse(null);
        }

        @Override
        public void warmCacheBeforeUpload(BlobUploadSource source, ActionListener<Void> listener) {
            listener.onResponse(null);
        }
    }

    @Override
    protected void beforeIndexDeletion() throws Exception {
        if (internalCluster().size() > 0) {
            flush(".*", "*"); // clear out index commits that could be held by current VBCC
        }
        super.beforeIndexDeletion();
    }

    protected static OperationPurpose operationPurpose;

    @BeforeClass
    public static void setupClass() {
        operationPurpose = randomFrom(OperationPurpose.values());
    }

    /**
     * Indicate if the test should use a mocked FS repository implementation that supports concurrent multipart uploads
     */
    protected boolean addMockFsRepository() {
        return true;
    }

    public static void createRepository(Logger logger, String repoName, String type, Settings.Builder settings, boolean verify) {
        logger.info("--> creating or updating repository [{}] [{}]", repoName, type);
        assertAcked(
            clusterAdmin().preparePutRepository(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, repoName)
                .setVerify(verify)
                .setType(type)
                .setSettings(settings)
        );
    }

    protected void createRepository(String repoName, String type) {
        createRepository(logger, repoName, type);
    }

    public static void createRepository(Logger logger, String repoName, String type) {
        createRepository(logger, repoName, type, randomRepositorySettings(), true);
    }

    protected void deleteRepository(String repoName) {
        assertAcked(clusterAdmin().prepareDeleteRepository(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, repoName));
    }

    protected SnapshotInfo createSnapshot(String repositoryName, String snapshot, List<String> indices, List<String> featureStates) {
        logger.info("--> creating snapshot [{}] of {} in [{}]", snapshot, indices, repositoryName);
        final CreateSnapshotResponse response = clusterAdmin().prepareCreateSnapshot(TEST_REQUEST_TIMEOUT, repositoryName, snapshot)
            .setIndices(indices.toArray(Strings.EMPTY_ARRAY))
            .setWaitForCompletion(true)
            .setFeatureStates(featureStates.toArray(Strings.EMPTY_ARRAY))
            .get();

        final SnapshotInfo snapshotInfo = response.getSnapshotInfo();
        assertThat(snapshotInfo.state(), is(SnapshotState.SUCCESS));
        assertThat(snapshotInfo.successfulShards(), equalTo(snapshotInfo.totalShards()));
        assertThat(snapshotInfo.failedShards(), equalTo(0));
        return snapshotInfo;
    }

    private static Settings.Builder randomRepositorySettings() {
        final Settings.Builder settings = Settings.builder();
        settings.put("location", randomRepoPath()).put("compress", randomBoolean());
        return settings;
    }

    protected String getFsRepoSanitizedBucketName() {
        return getTestName().replaceAll("[^0-9a-zA-Z-_]", "_") + "_bucket";
    }

    /**
     * Set a very high {@link StoreHeartbeatService#MAX_MISSED_HEARTBEATS} value by default so that the cluster does not recover from an
     * <i>unexpected</i> master failover before the whole suite times out. Tests that expect to see a master failover should generally use
     * {@link #shutdownMasterNodeGracefully} to trigger the usual graceful abdication process. If a test really needs to simulate an abrupt
     * master failure then it should adjust the heartbeat configuration by setting both {@link StoreHeartbeatService#MAX_MISSED_HEARTBEATS}
     * and {@link StoreHeartbeatService#HEARTBEAT_FREQUENCY} to ensure that the test cluster recovers without undue delay.
     */
    private static final int DEFAULT_TEST_MAX_MISSED_HEARTBEATS = 1000;

    protected Settings.Builder nodeSettings() {
        final Settings.Builder builder = Settings.builder()
            .put(StatelessPlugin.STATELESS_ENABLED.getKey(), true)
            .put(DiscoveryModule.ELECTION_STRATEGY_SETTING.getKey(), StatelessElectionStrategy.NAME)
            .put(RecoverySettings.INDICES_RECOVERY_USE_SNAPSHOTS_SETTING.getKey(), false)
            .put(ObjectStoreService.BUCKET_SETTING.getKey(), getFsRepoSanitizedBucketName())
            .put(StoreHeartbeatService.MAX_MISSED_HEARTBEATS.getKey(), DEFAULT_TEST_MAX_MISSED_HEARTBEATS)
            .put(StatelessCommitService.STATELESS_COMMIT_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            // Tests expect the blobs of deleted indices to be deleted promptly
            .put(StatelessCommitCleaner.DELETED_INDEX_BLOB_DELETION_DELAY_SETTING.getKey(), TimeValue.ZERO);
        // Defines a default object store type, which can be overridden by test suites
        if (addMockFsRepository() && randomBoolean()) {
            builder.put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK);
            builder.put(randomConcurrentMultiPartSettings(random(), logger));
        } else {
            builder.put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.FS);
        }
        if (useBasePath) {
            builder.put(ObjectStoreService.BASE_PATH_SETTING.getKey(), "base_path");
        }
        builder.put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), getUploadMaxCommits());
        if (hollowIndexShardsDisabled) {
            builder.put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false);
        } else if (hollowIndexShardsZeroTtl) {
            builder.put(HollowShardsService.SETTING_HOLLOW_INGESTION_DS_NON_WRITE_TTL.getKey(), TimeValue.ZERO);
            builder.put(HollowShardsService.SETTING_HOLLOW_INGESTION_TTL.getKey(), TimeValue.ZERO);
        }
        builder.put(StatelessPrimaryRelocationSourceService.TRANSFER_HOLLOW_COMMIT_METADATA_SETTING.getKey(), randomBoolean());
        // Chosen for every node so that the tests cover both ways of ordering the fetches of the offline warming.
        builder.put(SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING.getKey(), randomBoolean());
        if (randomBoolean()) {
            builder.put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(),
                randomBoolean()
            );
        }
        builder.put(SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), randomBoolean());
        builder.put(recoveryThrottlingSettings);
        return builder;
    }

    /// Randomized values for all the data node recovery throttling (DNRT) settings.
    ///
    /// DNRT replaces the master-side recovery throttling, so this hands the throttling over to the data nodes and
    /// unthrottles the master-side deciders. See [DataNodeRecoveryThrottlingSettings] for effective limits.
    private static Settings randomDataNodeRecoveryThrottlingSettings() {
        return Settings.builder()
            .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES_SETTING.getKey(), Integer.MAX_VALUE)
            .put(
                ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey(),
                Integer.MAX_VALUE
            )
            .put(
                ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING.getKey(),
                Integer.MAX_VALUE
            )
            .put(
                ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING.getKey(),
                Integer.MAX_VALUE
            )
            .put(
                StatelessThrottlingConcurrentRecoveriesAllocationDecider.MIN_HEAP_REQUIRED_FOR_CONCURRENT_PRIMARY_RECOVERIES_SETTING
                    .getKey(),
                ByteSizeValue.ZERO
            )
            .put(
                StatelessThrottlingConcurrentRecoveriesAllocationDecider.CONCURRENT_PRIMARY_RECOVERIES_PER_HEAP_GB.getKey(),
                Integer.MAX_VALUE
            )
            .put(ConcurrentRebalanceAllocationDecider.CLUSTER_ROUTING_ALLOCATION_CLUSTER_CONCURRENT_REBALANCE_SETTING.getKey(), -1)
            .put(DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey(), between(1, 10))
            // Tests run with a 512MB heap by default (`tests.heap.size`), so this yields a heap-based limit between 1 and 10
            .put(
                DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_INCOMING_RECOVERIES_PER_HEAP_GB_SETTING.getKey(),
                randomDoubleBetween(1, 20, true)
            )
            .put(
                DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_NON_CRITICAL_INCOMING_RECOVERIES_PROPORTION_SETTING.getKey(),
                between(50, 100) + "%"
            )
            .put(DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_OUTGOING_RECOVERIES_SETTING.getKey(), between(1, 10))
            // Heap-based limit between 1 and 10, as for the incoming side above
            .put(
                DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_OUTGOING_RECOVERIES_PER_HEAP_GB_SETTING.getKey(),
                randomDoubleBetween(1, 20, true)
            )
            .build();
    }

    protected String startSearchNode() {
        return startSearchNode(Settings.EMPTY);
    }

    protected String startSearchNode(Settings extraSettings) {
        return internalCluster().startNode(settingsForRoles(DiscoveryNodeRole.SEARCH_ROLE).put(extraSettings));
    }

    protected String startSearchNode(StatelessMockRepositoryStrategy strategy) {
        return startSearchNode(Settings.EMPTY, strategy);
    }

    protected String startSearchNode(Settings extraSettings, StatelessMockRepositoryStrategy strategy) {
        var nodeName = internalCluster().startNode(settingsForRoles(DiscoveryNodeRole.SEARCH_ROLE).put(extraSettings));
        setNodeRepositoryStrategy(nodeName, strategy);
        return nodeName;
    }

    protected List<String> startSearchNodes(int numOfNodes) {
        return startSearchNodes(numOfNodes, Settings.EMPTY);
    }

    protected List<String> startSearchNodes(int numOfNodes, Settings extraSettings) {
        final List<String> nodes = new ArrayList<>(numOfNodes);
        for (int i = 0; i < numOfNodes; i++) {
            nodes.add(startSearchNode(extraSettings));
        }
        return List.copyOf(nodes);
    }

    protected String startIndexNode() {
        return startIndexNode(Settings.EMPTY);
    }

    protected String startIndexNode(Settings extraSettings) {
        return internalCluster().startNode(settingsForRoles(DiscoveryNodeRole.INDEX_ROLE).put(extraSettings));
    }

    protected String startIndexNode(Settings extraSettings, StatelessMockRepositoryStrategy strategy) {
        var nodeName = internalCluster().startNode(settingsForRoles(DiscoveryNodeRole.INDEX_ROLE).put(extraSettings));
        setNodeRepositoryStrategy(nodeName, strategy);
        return nodeName;
    }

    protected List<String> startIndexNodes(int numOfNodes) {
        return startIndexNodes(numOfNodes, Settings.EMPTY);
    }

    protected List<String> startIndexNodes(int numOfNodes, Settings extraSettings) {
        final List<String> nodes = new ArrayList<>(numOfNodes);
        for (int i = 0; i < numOfNodes; i++) {
            nodes.add(startIndexNode(extraSettings));
        }
        return List.copyOf(nodes);
    }

    protected Settings.Builder settingsForRoles(DiscoveryNodeRole... roles) {
        var builder = Settings.builder()
            .putList(NodeRoleSettings.NODE_ROLES_SETTING.getKey(), Arrays.stream(roles).map(DiscoveryNodeRole::roleName).toList());

        // when changing those values, keep in mind that multiple nodes with their own caches can be created by integration tests which can
        // also be executed concurrently.
        if (frequently()) {
            if (randomBoolean()) {
                // region is between 1 page (4kb) to 8 pages (32kb)
                var regionPages = randomIntBetween(1, 8);
                builder.put(SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes((long) regionPages * SharedBytes.PAGE_SIZE));
                // cache is between 1 and 256 regions (max. possible cache size is 8mb)
                builder.put(
                    SHARED_CACHE_SIZE_SETTING.getKey(),
                    ByteSizeValue.ofBytes((long) randomIntBetween(regionPages, 256) * SharedBytes.PAGE_SIZE)
                );
            } else {
                if (randomBoolean()) {
                    // region is between 8 pages (32kb) to 256 pages (1mb)
                    var regionPages = randomIntBetween(8, 256);
                    builder.put(
                        SHARED_CACHE_REGION_SIZE_SETTING.getKey(),
                        ByteSizeValue.ofBytes((long) regionPages * SharedBytes.PAGE_SIZE)
                    );
                }
                // cache only uses up to 0.1% disk to be friendly with default region size
                builder.put(SHARED_CACHE_SIZE_SETTING.getKey(), new RatioValue(randomDoubleBetween(0.0d, 0.1d, false)).toString());
            }
        } else {
            // no cache (a single region does not even fit in the cache)
            builder.put(SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(1L));
        }

        // Add settings from nodeSettings last, allowing them to take precedence over the randomly generated values
        return builder.put(nodeSettings().build());
    }

    protected String startMasterOnlyNode() {
        return startMasterOnlyNode(Settings.EMPTY);
    }

    protected String startMasterOnlyNode(Settings extraSettings) {
        return internalCluster().startMasterOnlyNode(nodeSettings().put(extraSettings).build());
    }

    protected String startMasterAndIndexNode() {
        return startMasterAndIndexNode(Settings.EMPTY);
    }

    protected String startMasterAndIndexNode(Settings extraSettings) {
        return internalCluster().startNode(
            settingsForRoles(DiscoveryNodeRole.MASTER_ROLE, DiscoveryNodeRole.INDEX_ROLE).put(extraSettings)
        );
    }

    protected String startMasterAndIndexNode(Settings extraSettings, StatelessMockRepositoryStrategy strategy) {
        var nodeName = startMasterAndIndexNode(extraSettings);
        setNodeRepositoryStrategy(nodeName, strategy);
        return nodeName;
    }

    protected String startMasterAndIndexNode(StatelessMockRepositoryStrategy strategy) {
        return startMasterAndIndexNode(Settings.EMPTY, strategy);
    }

    protected String startMasterOnlyNode(StatelessMockRepositoryStrategy strategy) {
        var nodeName = startMasterOnlyNode(Settings.EMPTY);
        setNodeRepositoryStrategy(nodeName, strategy);
        return nodeName;
    }

    protected void setNodeRepositoryStrategy(String nodeName, StatelessMockRepositoryStrategy strategy) {
        ObjectStoreService objectStoreService = getObjectStoreService(nodeName);
        ObjectStoreTestUtils.getObjectStoreStatelessMockRepository(objectStoreService).setStrategy(strategy);
    }

    protected void setProjectRepositoryStrategy(String nodeName, ProjectId projectId, StatelessMockRepositoryStrategy strategy) {
        ObjectStoreService objectStoreService = getObjectStoreService(nodeName);
        ObjectStoreTestUtils.getProjectObjectStoreStatelessMockRepository(projectId, objectStoreService).setStrategy(strategy);
    }

    protected void setNodeRepositoryFailureStrategy(
        String node,
        boolean failReads,
        boolean failWrites,
        Map<OperationPurpose, String> filePatternPerPurposeToFail
    ) {
        setNodeRepositoryFailureStrategy(node, failReads, failWrites, filePatternPerPurposeToFail, Long.MAX_VALUE, Set.of());
    }

    /**
     * Modifies the object store strategy on the given node to throw IOExceptions on reads and/or writes, depending on the parameters.
     * The filePatternPerPurposeToFail map can be used to specify regex patterns for blob names per OperationPurpose that should fail.
     * If a purpose is not in the map, no failures will be thrown for that purpose.
     *
     * The excludedExecutorNamesList set can be used to specify a set of executor names that should be excluded from failures.
     */
    protected void setNodeRepositoryFailureStrategy(
        String node,
        boolean failReads,
        boolean failWrites,
        Map<OperationPurpose, String> filePatternPerPurposeToFail,
        long maxNumberOfFailures,
        Set<String> excludedExecutorNamesList
    ) {
        setNodeRepositoryStrategy(node, new StatelessMockRepositoryStrategy() {
            private final AtomicLong failureCounter = new AtomicLong();

            private void failIfNeeded(OperationPurpose purpose, String blobName) throws IOException {
                String filePattern = filePatternPerPurposeToFail.get(purpose);
                if (filePattern != null && blobName.matches(filePattern)) {
                    if (excludedExecutorNamesList.contains(EsExecutors.executorName(Thread.currentThread())) == false) {
                        if (failureCounter.incrementAndGet() <= maxNumberOfFailures) {
                            throw new IOException("Random IOException");
                        }
                    }
                }
            }

            @Override
            public InputStream blobContainerReadBlob(
                CheckedSupplier<InputStream, IOException> originalSupplier,
                OperationPurpose purpose,
                String blobName
            ) throws IOException {
                if (failReads) {
                    failIfNeeded(purpose, blobName);
                }
                return super.blobContainerReadBlob(originalSupplier, purpose, blobName);
            }

            @Override
            public InputStream blobContainerReadBlob(
                CheckedSupplier<InputStream, IOException> originalSupplier,
                OperationPurpose purpose,
                String blobName,
                long position,
                long length
            ) throws IOException {
                if (failReads) {
                    failIfNeeded(purpose, blobName);
                }
                return super.blobContainerReadBlob(originalSupplier, purpose, blobName, position, length);
            }

            @Override
            public void blobContainerWriteBlob(
                CheckedRunnable<IOException> originalRunnable,
                OperationPurpose purpose,
                String blobName,
                InputStream inputStream,
                long blobSize,
                boolean failIfAlreadyExists
            ) throws IOException {
                if (failWrites) {
                    failIfNeeded(purpose, blobName);
                }
                super.blobContainerWriteBlob(originalRunnable, purpose, blobName, inputStream, blobSize, failIfAlreadyExists);
            }

            @Override
            public void blobContainerWriteBlob(
                CheckedRunnable<IOException> originalRunnable,
                OperationPurpose purpose,
                String blobName,
                BytesReference bytes,
                boolean failIfAlreadyExists
            ) throws IOException {
                if (failWrites) {
                    failIfNeeded(purpose, blobName);
                }
                super.blobContainerWriteBlob(originalRunnable, purpose, blobName, bytes, failIfAlreadyExists);
            }

            @Override
            public void blobContainerWriteBlobAtomic(
                CheckedRunnable<IOException> originalRunnable,
                OperationPurpose purpose,
                String blobName,
                long blobSize,
                BlobContainer.BlobMultiPartInputStreamProvider provider,
                boolean failIfAlreadyExists,
                Executor executor
            ) throws IOException {
                if (failWrites) {
                    failIfNeeded(purpose, blobName);
                }
                super.blobContainerWriteBlobAtomic(originalRunnable, purpose, blobName, blobSize, provider, failIfAlreadyExists, executor);
            }

            @Override
            public void blobContainerWriteMetadataBlob(
                CheckedRunnable<IOException> original,
                OperationPurpose purpose,
                String blobName,
                boolean failIfAlreadyExists,
                boolean atomic,
                CheckedConsumer<OutputStream, IOException> writer
            ) throws IOException {
                if (failWrites) {
                    failIfNeeded(purpose, blobName);
                }
                super.blobContainerWriteMetadataBlob(original, purpose, blobName, failIfAlreadyExists, atomic, writer);
            }

            @Override
            public void blobContainerWriteBlobAtomic(
                CheckedRunnable<IOException> originalRunnable,
                OperationPurpose purpose,
                String blobName,
                InputStream inputStream,
                long blobSize,
                boolean failIfAlreadyExists
            ) throws IOException {
                if (failWrites) {
                    failIfNeeded(purpose, blobName);
                }
                super.blobContainerWriteBlobAtomic(originalRunnable, purpose, blobName, inputStream, blobSize, failIfAlreadyExists);
            }

            @Override
            public void blobContainerWriteBlobAtomic(
                CheckedRunnable<IOException> originalRunnable,
                OperationPurpose purpose,
                String blobName,
                BytesReference bytes,
                boolean failIfAlreadyExists
            ) throws IOException {
                if (failWrites) {
                    failIfNeeded(purpose, blobName);
                }
                super.blobContainerWriteBlobAtomic(originalRunnable, purpose, blobName, bytes, failIfAlreadyExists);
            }
        });
    }

    protected StatelessMockRepositoryStrategy getNodeRepositoryStrategy(String nodeName) {
        ObjectStoreService objectStoreService = getObjectStoreService(nodeName);
        return ObjectStoreTestUtils.getObjectStoreStatelessMockRepository(objectStoreService).getStrategy();
    }

    protected static BulkResponse indexDocs(String indexName, int numDocs) {
        return indexDocs(indexName, numDocs, UnaryOperator.identity());
    }

    /**
     * Initiates and waits for the elected-master to gracefully abdicate to another master-eligible node before shutting it down.
     * Graceful shutdown can only be successful if there is at least one other master-eligible node to which to abdicate.
     * Note: it is asserted that no other nodes in the cluster are preparing to shut down.
     *
     * @return the name of the master node that is shut down.
     */
    public static String shutdownMasterNodeGracefully() throws Exception {
        String masterNodeName = masterNodeAbdicatesForGracefulShutdown();
        internalCluster().stopNode(masterNodeName);
        return masterNodeName;
    }

    /**
     * Initiates and waits for the elected-master to gracefully abdicate to another master-eligible node before restarting it.
     * Graceful shutdown can only be successful if there is at least one other master-eligible node to which to abdicate.
     * Note: it is asserted that no other nodes in the cluster are preparing to shut down.
     *
     * @return the name of the restarted master node.
     */
    public static String restartMasterNodeGracefully() throws Exception {
        String masterNodeName = masterNodeAbdicatesForGracefulShutdown();
        internalCluster().restartNode(masterNodeName);
        return masterNodeName;
    }

    /**
     * Waits for all the nodes flagged for shutdown to no longer be master.
     * Asserts that there is at least one master eligible node NOT in shutdown.
     * It is safe to call this method when no nodes are in shutdown and {@code expectNodesInShutdown=false}: it will simply return once an
     * elected master node is detected.
     * @param expectNodesInShutdown true if the caller expects one or more nodes to be in shutdown, false if there might be nodes in
     *                              shutdown, but it is ok if there are none.
     * @return The elected master node name.
     */
    public String waitForAnyShuttingDownMasterNodesToAbdicateAndElectANewMaster(boolean expectNodesInShutdown) throws Exception {
        final var masterName = new AtomicReference<String>();
        final var allMasterEligibleNodesInShutdownErrorString = new AtomicReference<String>();
        final var nodeIdsToNamesMap = nodeIdsToNames();
        final var masterNodeNames = internalCluster().masterEligibleNodeNames();

        final Function<Set<String>, Boolean> allMasterEligibleNodesInShutdown = (shuttingDownNodeIds) -> {
            final var shuttingDownNodesNames = shuttingDownNodeIds.stream().map(nodeIdsToNamesMap::get).collect(Collectors.toSet());
            final var shuttingDownMasterNodeNames = shuttingDownNodesNames.stream()
                .filter(masterNodeNames::contains)
                .collect(Collectors.toSet());

            // Ensure that there is at least one master-eligible node not in shutdown.
            if (masterNodeNames.size() > shuttingDownMasterNodeNames.size()) {
                return false;
            }

            allMasterEligibleNodesInShutdownErrorString.set(Strings.format("""
                    Master node(s) cannot abdicate gracefully on shutdown when there are no other master-eligible nodes.
                    Nodes with shutdown set [%s]. All nodes with master role [%s]. Master nodes with shutdown set [%s].
                """, shuttingDownNodesNames, masterNodeNames, shuttingDownMasterNodeNames));
            return true;
        };

        // Wait for an elected master that is not shutting down.
        final var newMasterListener = ClusterServiceUtils.addTemporaryStateListener(state -> {
            final var shuttingDownNodeIds = state.metadata().nodeShutdowns().getAllNodeIds();

            if (expectNodesInShutdown) {

                if (shuttingDownNodeIds.isEmpty()) {
                    return false;
                }

                // Exit from the state listener early if we detect that all master eligible nodes are in shutdown.
                if (allMasterEligibleNodesInShutdown.apply(shuttingDownNodeIds)) {
                    return true;
                }
            }

            final var newMasterNode = state.nodes().getMasterNode();
            if (Optional.ofNullable(newMasterNode).map(m -> shuttingDownNodeIds.contains(m.getId()) == false).orElse(false)) {
                masterName.set(newMasterNode.getName());
                return true;
            }

            return false;
        });

        safeAwait(newMasterListener);

        if (allMasterEligibleNodesInShutdownErrorString.get() != null) {
            fail(allMasterEligibleNodesInShutdownErrorString.get());
        }

        return masterName.get();
    }

    /**
     * Initiates and waits for the elected-master to gracefully abdicate to another master-eligible node.
     * Note: it is asserted that no other nodes in the cluster are preparing to shut down.
     *
     * @return the name of the master node that abdicated.
     */
    protected static String masterNodeAbdicatesForGracefulShutdown() {
        // Ensure that there is at least one other master role node to which the current master can abdicate.
        assertThat(
            "Master node cannot abdicate gracefully on shutdown when there is no other master-eligible node",
            internalCluster().numMasterNodes(),
            greaterThan(1)
        );

        final String masterNodeName = internalCluster().getMasterName();

        // Create a listener for new master elections.
        final var nextMasterElectedLatch = new CountDownLatch(1);
        final ClusterStateListener newMasterListener = clusterChangedEvent -> {
            if (clusterChangedEvent.localNodeMaster()) {
                nextMasterElectedLatch.countDown();
            }
        };
        // Add the master election listener to all the not-current-master nodes.
        for (var clusterService : internalCluster().getInstances(ClusterService.class)) {
            if (clusterService.localNode().getName().equals(masterNodeName) == false) {
                clusterService.addListener(newMasterListener);
            }
        }

        // Update the cluster state as a PutShutdown action would, so the node will abdicate its role as master in preparation for shutdown.
        internalCluster().getInstance(ClusterService.class, masterNodeName)
            .submitUnbatchedStateUpdateTask("add shutdown for test", new ClusterStateUpdateTask() {
                @Override
                public ClusterState execute(ClusterState currentState) {
                    assertThat(currentState.metadata().nodeShutdowns().getAll().size(), equalTo(0));

                    // Create a new map for shutdown state and add the master node as preparing to restart.
                    var shutdownMetadata = Map.of(
                        currentState.nodes().getMasterNodeId(),
                        SingleNodeShutdownMetadata.builder()
                            .setNodeId(currentState.nodes().getMasterNodeId())
                            .setType(SingleNodeShutdownMetadata.Type.RESTART)
                            .setStartedAtMillis(randomNonNegativeLong())
                            .setReason("master failover for test")
                            .build()
                    );

                    return currentState.copyAndUpdateMetadata(
                        metadata -> metadata.putCustom(NodesShutdownMetadata.TYPE, new NodesShutdownMetadata(shutdownMetadata))
                    );
                }

                @Override
                public void onFailure(Exception e) {
                    fail(e);
                }
            });

        // Wait for one of the other master-eligible nodes to be elected as the new master.
        safeAwait(nextMasterElectedLatch);

        // Remove the cluster service listeners.
        for (var clusterService : internalCluster().getInstances(ClusterService.class)) {
            if (clusterService.localNode().getName().equals(masterNodeName) == false) {
                clusterService.removeListener(newMasterListener);
            }
        }

        // Remove the shutdown state for the old master.
        internalCluster().getInstance(ClusterService.class, internalCluster().getMasterName())
            .submitUnbatchedStateUpdateTask("remove shutdown for test", new ClusterStateUpdateTask() {
                @Override
                public ClusterState execute(ClusterState currentState) {
                    assertThat(currentState.metadata().nodeShutdowns().getAll().size(), equalTo(1));

                    // Install an empty map of nodes-to-shutdown-metadata, thus moving the old master node out of shut down mode.
                    return currentState.copyAndUpdateMetadata(
                        metadata -> metadata.putCustom(NodesShutdownMetadata.TYPE, new NodesShutdownMetadata(Map.of()))
                    );
                }

                @Override
                public void onFailure(Exception e) {
                    fail(e);
                }
            });

        return masterNodeName;
    }

    protected static BulkResponse indexDocs(String indexName, int numDocs, Supplier<String> docIdSupplier) {
        return indexDocs(indexName, numDocs, UnaryOperator.identity(), docIdSupplier, null);
    }

    protected static BulkResponse indexDocs(String indexName, int numDocs, UnaryOperator<BulkRequestBuilder> requestOperator) {
        return indexDocs(indexName, numDocs, requestOperator, null, null);
    }

    protected static <T> BulkResponse indexDocs(
        String indexName,
        int numDocs,
        UnaryOperator<BulkRequestBuilder> bulkRequestOperator,
        @Nullable Supplier<String> docIdSupplier,
        @Nullable Supplier<Map<String, ?>> sourceSupplier
    ) {
        return indexDocs(indexName, numDocs, bulkRequestOperator, docIdSupplier, sourceSupplier, true);
    }

    protected static <T> BulkResponse indexDocs(
        String indexName,
        int numDocs,
        UnaryOperator<BulkRequestBuilder> bulkRequestOperator,
        @Nullable Supplier<String> docIdSupplier,
        @Nullable Supplier<Map<String, ?>> sourceSupplier,
        boolean assertNoFailures
    ) {
        final var client = client();
        var bulkRequest = client.prepareBulk();
        for (int i = 0; i < numDocs; i++) {
            var indexRequest = client.prepareIndex(indexName);
            if (docIdSupplier != null) {
                indexRequest.setId(Objects.requireNonNull(docIdSupplier.get()));
            }
            Map<String, ?> source;
            if (sourceSupplier == null) {
                source = Map.of("field", randomUnicodeOfCodepointLengthBetween(1, 25));
            } else {
                source = sourceSupplier.get();
            }
            bulkRequest.add(indexRequest.setSource(source));
        }
        var bulkResponse = bulkRequestOperator.apply(bulkRequest).get();
        if (assertNoFailures) {
            assertNoFailures(bulkResponse);
        }
        return bulkResponse;
    }

    protected void indexDocsAndRefresh(String indexName, int numDocs) throws Exception {
        indexDocsAndRefresh(client(), indexName, numDocs);
    }

    protected void indexDocsAndRefresh(Client client, String indexName, int numDocs) throws Exception {
        var bulkRequest = client.prepareBulk();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(new IndexRequest(indexName).source("field", randomUnicodeOfCodepointLengthBetween(1, 25)));
        }
        boolean bulkRefreshes = randomBoolean();
        if (bulkRefreshes) {
            bulkRequest.setRefreshPolicy(randomFrom(IMMEDIATE, WAIT_UNTIL));
        }
        assertNoFailures(bulkRequest.get());
        if (bulkRefreshes == false) {
            assertNoFailures(client.admin().indices().prepareRefresh(indexName).execute().get());
        }
    }

    protected static ObjectStoreService getCurrentMasterObjectStoreService() {
        return internalCluster().getCurrentMasterNodeInstance(StatelessComponents.class).getObjectStoreService();
    }

    protected static ObjectStoreService getObjectStoreService(String nodeName) {
        return internalCluster().getInstance(StatelessComponents.class, nodeName).getObjectStoreService();
    }

    protected static List<RepositoryStats> getRepositoryStats() {
        return StreamSupport.stream(internalCluster().getInstances(StatelessComponents.class).spliterator(), false)
            .map(components -> components.getObjectStoreService().stats())
            .toList();
    }

    protected static List<RepositoryStats> getObsRepositoryStats() {
        return StreamSupport.stream(internalCluster().getInstances(RepositoriesService.class).spliterator(), false)
            .map(AbstractStatelessPluginIntegTestCase::computeObsRepositoryStats)
            .toList();
    }

    protected static RepositoryStats computeObsRepositoryStats(RepositoriesService repositoriesService) {
        final List<RepositoryStatsSnapshot> repositoryStatsSnapshots = repositoriesService.repositoriesStats();
        final Set<String> repositoryTypes = repositoryStatsSnapshots.stream()
            .map(repositoryStatsSnapshot -> repositoryStatsSnapshot.getRepositoryInfo().type)
            .collect(Collectors.toUnmodifiableSet());
        assert repositoryTypes.size() <= 1 : "expect at most a single repository type, but got " + repositoryTypes;
        return repositoryStatsSnapshots.stream()
            .map(RepositoryStatsSnapshot::getRepositoryStats)
            .reduce(RepositoryStats::merge)
            .orElse(RepositoryStats.EMPTY_STATS);
    }

    protected static TranslogReplicator getTranslogReplicator(String nodeName) {
        return internalCluster().getInstance(StatelessComponents.class, nodeName).getTranslogReplicator();
    }

    protected static void indexDocumentsThenFlushOrRefreshOrForceMerge(String indexName) {
        indexDocumentsThenFlushOrRefreshOrForceMerge(indexName, () -> {}, () -> {}, () -> {});
    }

    protected static void indexDocumentsThenFlushOrRefreshOrForceMerge(
        String indexName,
        Runnable afterFlush,
        Runnable afterRefresh,
        Runnable afterForceMerge
    ) {
        final int iters = randomIntBetween(1, 20);
        for (int i = 0; i < iters; i++) {
            indexDocs(indexName, randomIntBetween(1, 100));
            switch (randomInt(2)) {
                case 0 -> {
                    client().admin().indices().prepareFlush(indexName).setForce(randomBoolean()).get();
                    afterFlush.run();
                }
                case 1 -> {
                    client().admin().indices().prepareRefresh(indexName).get();
                    afterRefresh.run();
                }
                case 2 -> {
                    client().admin().indices().prepareForceMerge(indexName).get();
                    afterForceMerge.run();
                }
            }
        }
    }

    protected static DiscoveryNode findIndexNode(Index index, int shardId) {
        for (IndicesService indicesService : internalCluster().getDataNodeInstances(IndicesService.class)) {
            if (DiscoveryNode.hasRole(indicesService.clusterService().getSettings(), DiscoveryNodeRole.INDEX_ROLE)) {
                IndexService indexService = indicesService.indexService(index);
                if (indexService != null) {
                    IndexShard shardOrNull = indexService.getShardOrNull(shardId);
                    if (shardOrNull != null && shardOrNull.isActive()) {
                        assertTrue(shardOrNull.routingEntry().primary());
                        return indicesService.clusterService().localNode();
                    }
                }
            }
        }
        throw new AssertionError("Cannot finding indexing node for: " + shardId);
    }

    protected static IndexShard findIndexShard(String indexName) {
        final Map<Index, Integer> indices = resolveIndices();
        Index index = indices.entrySet().stream().filter(e -> e.getKey().getName().equals(indexName)).findAny().get().getKey();
        IndexShard indexShard = findIndexShard(index, 0);
        return indexShard;
    }

    protected static IndexShard findIndexShard(Index index, int shardId) {
        return findShard(index, shardId, DiscoveryNodeRole.INDEX_ROLE, ShardRouting.Role.INDEX_ONLY);
    }

    protected static IndexShard findSearchShard(String indexName) {
        final Map<Index, Integer> indices = resolveIndices();
        Index index = indices.entrySet().stream().filter(e -> e.getKey().getName().equals(indexName)).findAny().get().getKey();
        IndexShard indexShard = findSearchShard(index, 0);
        return indexShard;
    }

    protected static IndexShard findSearchShard(Index index, int shardId) {
        return findShard(index, shardId, DiscoveryNodeRole.SEARCH_ROLE, ShardRouting.Role.SEARCH_ONLY);
    }

    protected static IndexShard findShard(Index index, int shardId, DiscoveryNodeRole nodeRole, ShardRouting.Role shardRole) {
        IndexShard shardOrNull = findShardOrNull(index, shardId, nodeRole, shardRole);
        if (shardOrNull == null) {
            throw new AssertionError(
                "IndexShard instance not found for shard "
                    + new ShardId(index, shardId)
                    + " on nodes with ["
                    + nodeRole.roleName()
                    + "] role"
            );
        }
        return shardOrNull;
    }

    protected static IndexShard findShardOrNull(Index index, int shardId, DiscoveryNodeRole nodeRole, ShardRouting.Role shardRole) {
        for (IndicesService indicesService : internalCluster().getDataNodeInstances(IndicesService.class)) {
            if (DiscoveryNode.hasRole(indicesService.clusterService().getSettings(), nodeRole)) {
                IndexService indexService = indicesService.indexService(index);
                if (indexService != null) {
                    IndexShard shard = indexService.getShardOrNull(shardId);
                    if (shard != null) {
                        assertThat("Unexpected shard role", shard.routingEntry().role(), equalTo(shardRole));
                        return shard;
                    }
                }
            }
        }
        return null;
    }

    protected static IndexShard findIndexShard(Index index, int shardId, String nodeName) {
        return findShard(index, shardId, nodeName, ShardRouting.Role.INDEX_ONLY);
    }

    protected static IndexShard findSearchShard(Index index, int shardId, String nodeName) {
        return findShard(index, shardId, nodeName, ShardRouting.Role.SEARCH_ONLY);
    }

    private static IndexShard findShard(Index index, int shardId, String nodeName, ShardRouting.Role expectedRole) {
        IndicesService indicesService = internalCluster().getInstance(IndicesService.class, nodeName);
        IndexService indexService = indicesService.indexService(index);
        if (indexService != null) {
            IndexShard shard = indexService.getShardOrNull(shardId);
            if (shard != null) {
                assertThat("Unexpected shard role", shard.routingEntry().role(), equalTo(expectedRole));
                return shard;
            }
        }
        throw new AssertionError("IndexShard instance not found for shard " + new ShardId(index, shardId) + " on node [" + nodeName + ']');
    }

    @SuppressWarnings("unchecked")
    protected static <E extends Engine> E getShardEngine(IndexShard indexShard, Class<E> engineClass) {
        var engine = indexShard.getEngineOrNull();
        assertThat(engine, notNullValue());
        assertThat(engine, instanceOf(engineClass));
        return (E) engine;
    }

    protected static Map<Index, Integer> resolveIndices() {
        return client().admin()
            .indices()
            .prepareGetIndex(TEST_REQUEST_TIMEOUT)
            .setIndicesOptions(IndicesOptions.LENIENT_EXPAND_OPEN_HIDDEN)
            .get()
            .getSettings()
            .values()
            .stream()
            .collect(
                Collectors.toUnmodifiableMap(
                    settings -> new Index(
                        settings.get(IndexMetadata.SETTING_INDEX_PROVIDED_NAME),
                        settings.get(IndexMetadata.SETTING_INDEX_UUID)
                    ),
                    settings -> settings.getAsInt(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 0)
                )
            );
    }

    protected static void assertReplicatedTranslogConsistentWithShards() throws Exception {
        final Map<Index, Integer> indices = resolveIndices();
        assertThat(indices.isEmpty(), is(false));

        for (Map.Entry<Index, Integer> entry : indices.entrySet()) {
            assertThat(entry.getValue(), greaterThan(0));
            for (int shardId = 0; shardId < entry.getValue(); shardId++) {
                DiscoveryNode indexNode = findIndexNode(entry.getKey(), shardId);
                IndexShard indexShard = findIndexShard(entry.getKey(), shardId);
                final ShardId objShardId = new ShardId(entry.getKey(), shardId);

                // Check that the translog on the object store contains the correct sequence numbers and number of operations
                var indexObjectStoreService = getObjectStoreService(indexNode.getName());
                var reader = new TranslogReplicatorReader(indexObjectStoreService.getTranslogBlobContainer(), objShardId);
                long maxSeqNo = SequenceNumbers.NO_OPS_PERFORMED;
                long totalOps = 0;
                Translog.Operation next = reader.next();
                while (next != null) {
                    maxSeqNo = SequenceNumbers.max(maxSeqNo, next.seqNo());
                    totalOps++;
                    next = reader.next();
                }
                assertThat(maxSeqNo, equalTo(indexShard.seqNoStats().getMaxSeqNo()));
                assertThat(totalOps, equalTo(indexShard.seqNoStats().getMaxSeqNo() + 1));
            }
        }
    }

    /**
     * List all finalized BCC blobs in the blob container, exclude any temporary BCC blobs present for in-progress
     * atomic writes.
     *
     * @param blobContainer An BlobContainer that extends or delegates to a {@link FsBlobContainer}
     * @return The list of finalized BCC blobs in that container
     */
    protected Set<String> listBccBlobsWithAbsolutePath(BlobContainer blobContainer) throws IOException {
        var blobContainerPath = blobContainer.path().buildAsString();
        return listBccBlobNames(blobContainer).stream()
            .filter(blob -> FsBlobContainer.isTempBlobName(blob.substring(blob.lastIndexOf('/') + 1)) == false)
            .map(blob -> blobContainerPath + blob)
            .collect(Collectors.toSet());
    }

    protected static Set<String> listBccBlobNames(BlobContainer blobContainer) throws IOException {
        return blobContainer.listBlobs(operationPurpose)
            .keySet()
            .stream()
            .filter(BccBlob::startsWithBlobPrefix)
            .collect(Collectors.toSet());
    }

    protected static BlobContainer getShardCommitsContainerForCurrentPrimaryTerm(String indexName, String indexNode, int shardId) {
        var indexObjectStoreService = getObjectStoreService(indexNode);
        var primaryTerm = client().admin()
            .cluster()
            .prepareState(TEST_REQUEST_TIMEOUT)
            .get()
            .getState()
            .metadata()
            .getProject()
            .index(indexName)
            .primaryTerm(shardId);
        return indexObjectStoreService.getProjectBlobContainer(new ShardId(resolveIndex(indexName), shardId), primaryTerm);
    }

    protected void flushNoForceNoWait(String... indexNames) {
        client().admin().indices().prepareFlush(indexNames).setForce(false).setWaitIfOngoing(false).get(TimeValue.timeValueSeconds(10));
    }

    /**
     * Waits for all relocations and force merge all indices in the cluster to 1 segment.
     * Optionally, asserts that there is indeed a single segment on indexing shards only.
     */
    @Override
    protected BroadcastResponse forceMerge(boolean assertOneSegmentOnPrimaries) {
        var forceMergeResponse = super.forceMerge(false);
        if (assertOneSegmentOnPrimaries) {
            // after a force merge there should only be 1 segment per shard
            var shardsWithMultipleSegments = getShardSegments().stream()
                .filter(shardSegments -> shardSegments.getShardRouting().isPromotableToPrimary())
                .filter(shardSegments -> shardSegments.getSegments().size() > 1)
                .toList();
            assertTrue(
                "there are primary shards with multiple segments " + shardsWithMultipleSegments,
                shardsWithMultipleSegments.isEmpty()
            );
        }
        return forceMergeResponse;
    }

    protected static void assertNodeHasNoCurrentRecoveries(String nodeName) {
        NodesStatsResponse nodesStatsResponse = clusterAdmin().prepareNodesStats(nodeName)
            .clear()
            .setIndices(new CommonStatsFlags(CommonStatsFlags.Flag.Recovery))
            .get();
        assertThat(nodesStatsResponse.getNodes(), hasSize(1));
        NodeStats nodeStats = nodesStatsResponse.getNodes().get(0);
        final RecoveryStats recoveryStats = nodeStats.getIndices().getRecoveryStats();
        assertThat(recoveryStats.currentAsSource(), equalTo(0));
        assertThat(recoveryStats.currentAsTarget(), equalTo(0));
    }

    protected static PrimaryTermAndGeneration getIndexingShardTermAndGeneration(String indexName, int shardId) {
        final var indexShard = findIndexShard(resolveIndex(indexName), shardId);
        final var engineOrNull = indexShard.getEngineOrNull();
        assertThat(engineOrNull, notNullValue());
        return new PrimaryTermAndGeneration(indexShard.getOperationPrimaryTerm(), ((IndexEngine) engineOrNull).getCurrentGeneration());
    }

    /**
     * Call this when the blobs you want listed have been fully uploaded, e.g., after a flush,
     * or call this in a loop (e.g., assertBusy) to check that some blobs have been deleted.
     *
     * If blobs are being uploaded, some non-conforming filenames may not be listed, e.g., if they
     * have partial names like the temporary "pending-" prefixed blobs that {@link FsBlobContainer}
     * uses to do atomic uploads.
     */
    protected static Set<PrimaryTermAndGeneration> listBlobsTermAndGenerations(ShardId shardId) throws Exception {
        Set<PrimaryTermAndGeneration> set = new HashSet<>();
        var objectStoreService = getObjectStoreService(internalCluster().getRandomNodeName());
        var indexBlobContainer = objectStoreService.getProjectBlobContainer(shardId);
        for (var entry : indexBlobContainer.children(operationPurpose).entrySet()) {
            var primaryTerm = Long.parseLong(entry.getKey());
            Set<String> statelessCompoundCommits = entry.getValue().listBlobs(operationPurpose).keySet();
            statelessCompoundCommits.forEach(filename -> {
                if (BccBlob.startsWithBlobPrefix(filename)) {
                    set.add(new PrimaryTermAndGeneration(primaryTerm, BccBlob.parseGenerationFromBlobName(filename)));
                }
            });
        }
        return set;
    }

    protected static long[] getPrimaryTerms(Client client, String indexName) {
        var response = client.admin().cluster().prepareState(TEST_REQUEST_TIMEOUT).get();
        var state = response.getState();

        var indexMetadata = state.metadata().getProject().index(indexName);
        long[] primaryTerms = new long[indexMetadata.getNumberOfShards()];
        for (int i = 0; i < primaryTerms.length; i++) {
            primaryTerms[i] = indexMetadata.primaryTerm(i);
        }
        return primaryTerms;
    }

    protected static <T> T findPlugin(String nodeName, Class<T> pluginType) {
        return internalCluster().getInstance(PluginsService.class, nodeName)
            .filterPlugins(pluginType)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Plugin not found: " + pluginType.getName()));
    }

    protected static TestTelemetryPlugin getTelemetryPlugin(String node) {
        return findPlugin(node, TestTelemetryPlugin.class);
    }

    protected static long getTotalLongCounterValue(String name, TestTelemetryPlugin telemetryPlugin) {
        return telemetryPlugin.getLongCounterMeasurement(name).stream().mapToLong(Measurement::getLong).sum();
    }

    protected static long getTotalLongUpDownCounterValue(String name, TestTelemetryPlugin telemetryPlugin) {
        return telemetryPlugin.getLongUpDownCounterMeasurement(name).stream().mapToLong(Measurement::getLong).sum();
    }

    protected static long getTotalLongHistogramValue(String name, TestTelemetryPlugin telemetryPlugin) {
        return telemetryPlugin.getLongHistogramMeasurement(name).stream().mapToLong(Measurement::getLong).sum();
    }

    protected static long getLastLongGaugeValue(String name, TestTelemetryPlugin telemetryPlugin) {
        List<Measurement> measurements = telemetryPlugin.getLongGaugeMeasurement(name);
        return measurements.isEmpty() ? 0L : measurements.get(measurements.size() - 1).getLong();
    }

    protected static long getLastLongAsyncGaugeValue(String name, TestTelemetryPlugin telemetryPlugin) {
        List<Measurement> measurements = telemetryPlugin.getLongAsyncGaugeMeasurement(name);
        return measurements.isEmpty() ? 0L : measurements.get(measurements.size() - 1).getLong();
    }

    protected static Settings disableIndexingDiskAndMemoryControllersNodeSettings() {
        return Settings.builder()
            .put(IndexingMemoryController.SHARD_MEMORY_INTERVAL_TIME_SETTING.getKey(), TimeValue.timeValueHours(1L))
            .put(IndexingDiskController.INDEXING_DISK_INTERVAL_TIME_SETTING.getKey(), TimeValue.MINUS_ONE)
            .build();
    }

    /// Settings that lift the data node recovery throttling (DNRT) limits on incoming recoveries.
    protected static Settings unthrottledIncomingRecoveryNodeSettings() {
        return Settings.builder()
            .put(DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey(), Integer.MAX_VALUE)
            .put(
                DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_INCOMING_RECOVERIES_PER_HEAP_GB_SETTING.getKey(),
                Double.MAX_VALUE
            )
            .put(
                DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_NON_CRITICAL_INCOMING_RECOVERIES_PROPORTION_SETTING.getKey(),
                "100%"
            )
            .build();
    }

    /// Settings that lift the data node recovery throttling (DNRT) limits on outgoing recoveries.
    protected static Settings unthrottledOutgoingRecoveryNodeSettings() {
        return Settings.builder()
            .put(DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_OUTGOING_RECOVERIES_SETTING.getKey(), Integer.MAX_VALUE)
            .put(
                DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_OUTGOING_RECOVERIES_PER_HEAP_GB_SETTING.getKey(),
                Double.MAX_VALUE
            )
            .build();
    }

    protected Settings randomHollowIndexNodeSettings() {
        var indexingNodeSettingsBuilder = Settings.builder();
        final var hollowEnabled = randomBoolean();
        if (hollowEnabled) {
            indexingNodeSettingsBuilder = indexingNodeSettingsBuilder.put(
                HollowShardsService.STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(),
                true
            )
                .put(HollowShardsService.SETTING_HOLLOW_INGESTION_DS_NON_WRITE_TTL.getKey(), TimeValue.ZERO)
                .put(HollowShardsService.SETTING_HOLLOW_INGESTION_TTL.getKey(), TimeValue.ZERO);
        } else {
            indexingNodeSettingsBuilder = indexingNodeSettingsBuilder.put(
                HollowShardsService.STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(),
                false
            );
        }
        return indexingNodeSettingsBuilder.build();
    }

    /**
     * Relocate non-hollow index shards from {@code indexNodeA} to {@code indexNodeB} and hollow them on the target.
     *
     * Preconditions:
     * <ul>
     * <li>The cluster contains exactly two {@link DiscoveryNodeRole#INDEX_ROLE} nodes.</li>
     * <li>{@code indexName} has {@code index.routing.allocation.exclude._name} setting set to {@code indexNodeB}. This is later
     *     updated to indexNodeA to hollow the shards.</li>
     * </ul>
     */
    protected void hollowShards(String indexName, int numberOfShards, String indexNodeA, String indexNodeB) throws Exception {
        // assert cluster does not have more indexing nodes, and index settings exclude indexNodeB
        final var state = clusterAdmin().prepareState(TEST_REQUEST_TIMEOUT).clear().setNodes(true).setMetadata(true).get().getState();
        final Set<String> indexingNodeNames = new HashSet<>();
        for (DiscoveryNode node : state.nodes()) {
            if (node.hasRole(DiscoveryNodeRole.INDEX_ROLE.roleName())) {
                indexingNodeNames.add(node.getName());
            }
        }
        assertThat(
            "we expect exactly two indexing nodes in the cluster (no other index-role nodes)",
            indexingNodeNames,
            equalTo(Set.of(indexNodeA, indexNodeB))
        );

        var indexMetadata = state.metadata().getProject().index(indexName);
        assertThat("index [" + indexName + "] must exist", indexMetadata, notNullValue());
        String excludeNames = indexMetadata.getSettings().get(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name");
        assertThat(
            "index [" + indexName + "] must set [index.routing.allocation.exclude._name] so primaries stay off [" + indexNodeB + "]",
            excludeNames,
            equalTo(indexNodeB)
        );

        final var hollowShardsServiceA = internalCluster().getInstance(HollowShardsService.class, indexNodeA);
        final var index = resolveIndex(indexName);
        for (int i = 0; i < numberOfShards; i++) {
            var indexShard = findIndexShard(index, i);
            assertThat(indexShard.getEngineOrNull(), instanceOf(IndexEngine.class));
            var indexEngine = (IndexEngine) indexShard.getEngineOrNull();
            assertFalse(indexEngine.isLastCommitHollow());
            assertBusy(() -> assertTrue(hollowShardsServiceA.isHollowableIndexShard(indexShard)));
        }

        logger.debug("--> relocating {} hollowable shards from {} to {}", numberOfShards, indexNodeA, indexNodeB);
        updateIndexSettings(Settings.builder().put(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", indexNodeA), indexName);
        internalCluster().awaitNodesInclude(indexName, nodes -> nodes.contains(indexNodeA) == false && nodes.contains(indexNodeB));
        ensureGreen(indexName);

        var hollowShardsServiceB = internalCluster().getInstance(HollowShardsService.class, indexNodeB);
        for (int i = 0; i < numberOfShards; i++) {
            var indexShard = findIndexShard(index, i);
            assertThat(indexShard.getEngineOrNull(), instanceOf(HollowIndexEngine.class));
            hollowShardsServiceB.ensureHollowShard(indexShard.shardId(), true);
        }
    }

    protected static Settings randomConcurrentMultiPartSettings(Random random, Logger logger) {
        // 1KiB minimum to trigger a lot of concurrent uploads. The other values are the approximate 75th, 90th, 95th and 99th percentiles
        // of the batched compound commit blobs generated by IT tests
        var threshold = ByteSizeValue.of(randomFrom(1, 32, 64, 128, 512), ByteSizeUnit.KB);
        ByteSizeValue partSize;
        if (threshold.getBytes() == 1024L) {
            partSize = ByteSizeValue.of(randomLongBetween(512L, 1024L), ByteSizeUnit.BYTES);
        } else {
            partSize = ByteSizeValue.of(randomLongBetween(4096L, threshold.getBytes()), ByteSizeUnit.BYTES);
        }
        logger.info("using concurrent multipart upload with threshold [{}] and part size [{}]", threshold.getBytes(), partSize.getBytes());
        return Settings.builder()
            .put(ConcurrentMultiPartUploadsMockFsRepository.MULTIPART_UPLOAD_THRESHOLD_SIZE, threshold)
            .put(ConcurrentMultiPartUploadsMockFsRepository.MULTIPART_UPLOAD_PART_SIZE, partSize)
            .build();
    }

    /// Waits until the recovery stats of each node, summed over its shards, match the node's predicate. The predicates are
    /// re-evaluated on every recovery scheduling change on those nodes, so transient states (e.g. a full queue) can be observed.
    protected void awaitRecoveryCountStats(Map<String, Predicate<RecoveryStats>> predicatePerNode) {
        final var conditionLatch = new CountDownLatch(1);
        final var success = new AtomicBoolean();

        final Map<String, IndicesService> indicesServices = new ConcurrentHashMap<>();
        final Map<String, CompositeRecoverySchedulingListener> schedulingListeners = new ConcurrentHashMap<>();
        for (final var nodeName : predicatePerNode.keySet()) {
            indicesServices.put(nodeName, internalCluster().getInstance(IndicesService.class, nodeName));
            schedulingListeners.put(nodeName, internalCluster().getInstance(CompositeRecoverySchedulingListener.class, nodeName));
        }

        final var listener = new TestRecoverySchedulingListener() {
            @Override
            public void onRecoverySchedulingChange() {
                if (success.get()) {
                    return;
                }
                for (final var nodePredicate : predicatePerNode.entrySet()) {
                    final var stats = new RecoveryStats();
                    for (IndexService indexService : indicesServices.get(nodePredicate.getKey())) {
                        for (IndexShard shard : indexService) {
                            stats.add(shard.recoveryStats());
                        }
                    }
                    if (nodePredicate.getValue().test(stats) == false) {
                        return;
                    }
                }
                success.set(true);
                conditionLatch.countDown();
            }
        };

        for (final var nodeName : predicatePerNode.keySet()) {
            schedulingListeners.get(nodeName).addListener(listener);
        }
        try {
            listener.onRecoverySchedulingChange(); // check in case conditions were already met
            safeAwait(conditionLatch);
        } finally {
            for (final var nodeName : predicatePerNode.keySet()) {
                schedulingListeners.get(nodeName).removeListener(listener);
            }
        }
    }

    protected static RecoveryStats getRecoveryStats(String node) {
        return clusterAdmin().prepareNodesStats(node)
            .clear()
            .setIndices(new CommonStatsFlags(CommonStatsFlags.Flag.Recovery))
            .get()
            .getNodes()
            .getFirst()
            .getIndices()
            .getRecoveryStats();
    }
}
