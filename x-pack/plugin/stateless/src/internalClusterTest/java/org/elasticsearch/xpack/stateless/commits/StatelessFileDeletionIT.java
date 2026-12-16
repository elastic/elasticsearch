/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.logging.log4j.Level;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteRequest;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.action.admin.cluster.reroute.TransportClusterRerouteAction;
import org.elasticsearch.action.admin.cluster.snapshots.create.CreateSnapshotResponse;
import org.elasticsearch.action.admin.indices.close.CloseIndexRequest;
import org.elasticsearch.action.admin.indices.delete.DeleteIndexRequest;
import org.elasticsearch.action.admin.indices.open.OpenIndexRequest;
import org.elasticsearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.SearchType;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.coordination.ApplyCommitRequest;
import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.coordination.LagDetector;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.command.CancelAllocationCommand;
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.elasticsearch.cluster.routing.allocation.decider.EnableAllocationDecider;
import org.elasticsearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.discovery.MasterNotDiscoveredException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.seqno.SeqNoStats;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.RecoveryClusterStateDelayListeners;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.internal.PitReaderContext;
import org.elasticsearch.snapshots.SnapshotInfo;
import org.elasticsearch.snapshots.SnapshotState;
import org.elasticsearch.snapshots.mockstore.MockRepository;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.disruption.BlockClusterStateProcessing;
import org.elasticsearch.test.junit.annotations.TestIssueLogging;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TestTransportChannel;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportSettings;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.action.GetVirtualBatchedCompoundCommitChunkRequest;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationRequest;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationResponse;
import org.elasticsearch.xpack.stateless.action.TransportGetVirtualBatchedCompoundCommitChunkAction;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.cluster.coordination.TransportConsistentClusterStateReadAction;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.engine.SearchEngine;
import org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator;
import org.elasticsearch.xpack.stateless.lucene.BlobCacheIndexInput;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.IndexBlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreTestUtils;
import org.elasticsearch.xpack.stateless.objectstore.gc.ObjectStoreGCTask;
import org.elasticsearch.xpack.stateless.recovery.TransportRegisterCommitForRecoveryAction;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.cluster.action.shard.ShardStateAction.SHARD_STARTED_ACTION_NAME;
import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_INTERVAL_SETTING;
import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING;
import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_TIMEOUT_SETTING;
import static org.elasticsearch.cluster.coordination.LeaderChecker.LEADER_CHECK_INTERVAL_SETTING;
import static org.elasticsearch.cluster.coordination.LeaderChecker.LEADER_CHECK_RETRY_COUNT_SETTING;
import static org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService.HEARTBEAT_FREQUENCY;
import static org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService.MAX_MISSED_HEARTBEATS;
import static org.elasticsearch.discovery.PeerFinder.DISCOVERY_FIND_PEERS_INTERVAL_SETTING;
import static org.elasticsearch.index.query.QueryBuilders.matchAllQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailuresAndResponse;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.SHARD_INACTIVITY_DURATION_TIME_SETTING;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.SHARD_INACTIVITY_MONITOR_INTERVAL_TIME_SETTING;
import static org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryTestUtils.getCacheService;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.OBJECT_STORE_FILE_DELETION_DELAY;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationHandoffAction.PRIMARY_CONTEXT_HANDOFF_ACTION_NAME;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.Mockito.mock;

public class StatelessFileDeletionIT extends AbstractStatelessPluginIntegTestCase {

    /**
     * A {@code Stateless} implementation that can block snapshot threads from opening {@link BlobCacheIndexInput} instances and
     * await on upload and BCC release completion.
     */
    public static class TestStatelessPlugin extends TestUtils.StatelessPluginWithTrialLicense {

        public final Semaphore snapshotBlocker = new Semaphore(Integer.MAX_VALUE);
        public final AtomicBoolean shouldDeleteShardFiles = new AtomicBoolean(true);

        private final AtomicReference<CountDownLatch> uploadAndBccReleaseLatch = new AtomicReference<>();

        public TestStatelessPlugin(Settings settings) {
            super(settings);
        }

        @Override
        protected IndexBlobStoreCacheDirectory createIndexBlobStoreCacheDirectory(
            StatelessSharedBlobCacheService cacheService,
            ShardId shardId
        ) {
            return new IndexBlobStoreCacheDirectory(cacheService, shardId) {

                @Override
                public IndexInput openInput(String name, IOContext context) throws IOException {
                    if (Objects.equals(EsExecutors.executorName(Thread.currentThread()), ThreadPool.Names.SNAPSHOT)) {
                        safeAcquire(snapshotBlocker);
                        try {
                            return super.openInput(name, context);
                        } finally {
                            snapshotBlocker.release();
                        }
                    }
                    return super.openInput(name, context);
                }
            };
        }

        public Releasable blockSnapshots() {
            safeAcquire(Integer.MAX_VALUE, snapshotBlocker);
            return () -> {
                if (snapshotBlocker.availablePermits() == 0) {
                    unblockSnapshots();
                }
            };
        }

        public void unblockSnapshots() {
            assert snapshotBlocker.availablePermits() == 0;
            snapshotBlocker.release(Integer.MAX_VALUE);
        }

        @Override
        protected StatelessCommitService createStatelessCommitService(
            Settings settings,
            ObjectStoreService objectStoreService,
            ClusterService clusterService,
            IndicesService indicesService,
            Client client,
            StatelessCommitCleaner commitCleaner,
            StatelessSharedBlobCacheService cacheService,
            SharedBlobCacheWarmingService cacheWarmingService,
            TelemetryProvider telemetryProvider
        ) {
            return new StatelessCommitService(
                settings,
                objectStoreService,
                clusterService,
                indicesService,
                client,
                commitCleaner,
                cacheService,
                cacheWarmingService,
                telemetryProvider
            ) {

                @Override
                public void readVirtualBatchedCompoundCommitChunk(GetVirtualBatchedCompoundCommitChunkRequest request, StreamOutput output)
                    throws IOException {
                    // While awaiting on upload and BCC release, we want to prevent a VBCC chunk request to acquire a reference
                    // to the BCC. We, therefore, block on the latch. As the BCC would have been already uploaded upon release,
                    // no reference will be acquired and the search node will be notified to fetch it from the blob store.
                    final var latch = uploadAndBccReleaseLatch.get();
                    if (latch != null) {
                        safeAwait(latch);
                    }
                    super.readVirtualBatchedCompoundCommitChunk(request, output);
                }

                @Override
                ActionListener<BccUploadResult> newUploadTaskListener(
                    ShardCommitState commitState,
                    VirtualBatchedCompoundCommit virtualBcc,
                    BlobReference blobReference
                ) {
                    return ActionListener.runAfter(super.newUploadTaskListener(commitState, virtualBcc, blobReference), () -> {
                        var latch = uploadAndBccReleaseLatch.get();
                        if (latch != null) {
                            latch.countDown();
                        }
                    });
                }
            };
        }

        public Runnable awaiterOnUploadAndBccRelease() {
            final var latch = new CountDownLatch(1);
            if (uploadAndBccReleaseLatch.compareAndSet(null, latch)) {
                return () -> {
                    safeAwait(latch);
                    uploadAndBccReleaseLatch.set(null);
                };
            } else {
                throw new IllegalStateException("Awaiter onUploadAndBccRelease already exist");
            }
        }

        @Override
        protected ObjectStoreService createObjectStoreService(
            Settings settings,
            RepositoriesService repositoriesService,
            ThreadPool threadPool,
            ClusterService clusterService,
            ProjectResolver projectResolver,
            MeterRegistry meterRegistry
        ) {
            return new ObjectStoreService(settings, repositoriesService, threadPool, clusterService, projectResolver, meterRegistry) {
                @Override
                public void asyncDeleteShardFile(StaleCompoundCommit staleCompoundCommit) {
                    if (shouldDeleteShardFiles.get()) {
                        super.asyncDeleteShardFile(staleCompoundCommit);
                    }
                }
            };
        }
    }

    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(TestStatelessPlugin.class);
        plugins.add(MockRepository.Plugin.class);
        return plugins;
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
            .put(FOLLOWER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
            .put(FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
            .put(DISCOVERY_FIND_PEERS_INTERVAL_SETTING.getKey(), "100ms")
            .put(LEADER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
            .put(LEADER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
            .put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), "1s")
            .put(TransportSettings.CONNECT_TIMEOUT.getKey(), "5s")
            .put(StatelessClusterConsistencyService.DELAYED_CLUSTER_CONSISTENCY_INTERVAL_SETTING.getKey(), "100ms")
            .put(disableIndexingDiskAndMemoryControllersNodeSettings());
    }

    public void testSnapshotRetainsCommits() throws Exception {
        startMasterOnlyNode();
        var indexNode = startIndexNode();
        ensureStableCluster(2);

        boolean fastRefresh = randomBoolean();
        final var indexName = fastRefresh ? SYSTEM_INDEX_NAME : randomIdentifier();
        final var settings = indexSettings(1, 0).put(IndexSettings.INDEX_FAST_REFRESH_SETTING.getKey(), fastRefresh)
            .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
            .put(IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING.getKey(), ByteSizeValue.ofGb(1L))
            .build();
        if (fastRefresh) {
            createSystemIndex(settings);
        } else {
            createIndex(indexName, settings);
        }
        ensureGreen(indexName);

        indexDocsAndFlush(indexName);
        final var genA = getIndexingShardTermAndGeneration(indexName, 0);
        indexDocsAndFlush(indexName);
        final var genB = getIndexingShardTermAndGeneration(indexName, 0);

        final var indexShard = findIndexShard(indexName);

        createRepository(logger, "test-repo", "fs");

        final Thread snapshot = new Thread(() -> {
            try {
                String snapshotName = "test-snap-0";
                CreateSnapshotResponse createSnapshotResponse = client().admin()
                    .cluster()
                    .prepareCreateSnapshot(TEST_REQUEST_TIMEOUT, "test-repo", snapshotName)
                    .setIncludeGlobalState(true)
                    .setWaitForCompletion(true)
                    .get();
                final SnapshotInfo snapshotInfo = createSnapshotResponse.getSnapshotInfo();
                assertThat(snapshotInfo.successfulShards(), is(snapshotInfo.totalShards()));
                assertThat(snapshotInfo.state(), is(SnapshotState.SUCCESS));
            } catch (Throwable e) {
                throw new AssertionError(e);
            }
        });

        var plugin = internalCluster().getInstance(PluginsService.class, indexNode)
            .filterPlugins(TestStatelessPlugin.class)
            .findFirst()
            .get();
        try (Releasable ignored = plugin.blockSnapshots()) {
            logger.info("Starting snapshot");
            snapshot.start();
            assertBusy(() -> assertTrue(plugin.snapshotBlocker.hasQueuedThreads()));

            logger.info("Indexing more docs");
            indexDocsAndFlush(indexName);
            final var genC = getIndexingShardTermAndGeneration(indexName, 0);
            indexDocsAndFlush(indexName);
            final var genD = getIndexingShardTermAndGeneration(indexName, 0);

            // force merge to one segment
            logger.info("Force merging");
            var forceMerge = client().admin().indices().prepareForceMerge(indexName).setMaxNumSegments(1).setFlush(false).get();
            assertThat(forceMerge.getSuccessfulShards(), equalTo(1));
            logger.info("Flushing");
            flush(indexName);
            final var genE = getIndexingShardTermAndGeneration(indexName, 0);

            assertBusy(() -> {
                var blobCommits = listBlobsTermAndGenerations(indexShard.shardId());
                // genA and genB retained due to being referenced by the snapshot. genE retained as latest commit.
                assertThat(blobCommits, hasItems(genA, genB, genE));
                // genC and genD have been merged away and not referenced by anything.
                assertThat(blobCommits, not(hasItems(genC, genD)));
            });

            // Evict everything from the indexing node's cache
            logger.info("Evicting cache");
            BlobStoreCacheDirectory indexShardBlobStoreCacheDirectory = BlobStoreCacheDirectory.unwrapDirectory(
                indexShard.store().directory()
            );
            getCacheService(indexShardBlobStoreCacheDirectory).forceEvict((key) -> true);

            logger.info("Unblocking snapshot");
            plugin.unblockSnapshots();
            snapshot.join();

            assertBusy(() -> {
                var blobCommits = listBlobsTermAndGenerations(indexShard.shardId());
                // genE retained as latest commit.
                assertThat(blobCommits, hasItems(genE));
                // genB and genC are ultimately deleted after the snapshot has ended.
                assertThat(blobCommits, not(hasItems(genA, genB)));
            });
        }
    }

    public void testActiveTranslogFilesArePrunedAfterCommit() throws Exception {
        startMasterOnlyNode();

        String indexNode = startIndexNode();
        ensureStableCluster(2);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexName,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1L)).build()
        );
        ensureGreen(indexName);

        final int iters = randomIntBetween(1, 20);
        for (int i = 0; i < iters; i++) {
            indexDocs(indexName, randomIntBetween(1, 100));
        }

        var translogReplicator = getTranslogReplicator(indexNode);

        Set<TranslogReplicator.BlobTranslogFile> activeTranslogFiles = translogReplicator.getActiveTranslogFiles();
        assertThat(activeTranslogFiles.size(), greaterThan(0));

        var indexObjectStoreService = getObjectStoreService(indexNode);
        assertTranslogBlobsExist(activeTranslogFiles, indexObjectStoreService);

        flush(indexName);

        assertBusy(() -> {
            assertThat(translogReplicator.getActiveTranslogFiles().size(), equalTo(0));
            assertTranslogBlobsDoNotExist(activeTranslogFiles, indexObjectStoreService);
        });
    }

    public void testActiveTranslogFilesNotPrunedOnNodeStop() throws Exception {
        startMasterOnlyNode();

        String indexNode = startIndexNode();

        ensureStableCluster(2);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexName,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1L)).build()
        );
        ensureGreen(indexName);

        final int iters = randomIntBetween(1, 20);
        for (int i = 0; i < iters; i++) {
            indexDocs(indexName, randomIntBetween(1, 100));
        }

        var translogReplicator = getTranslogReplicator(indexNode);

        Set<TranslogReplicator.BlobTranslogFile> activeTranslogFiles = translogReplicator.getActiveTranslogFiles();
        assertThat(activeTranslogFiles.size(), greaterThan(0));

        var indexObjectStoreService = getObjectStoreService(indexNode);
        var blobContainer = indexObjectStoreService.getTranslogBlobContainer();

        internalCluster().stopNode(indexNode);

        // The files should be pruned from memory, even though they will stay on the object store.
        assertBusy(() -> assertThat(translogReplicator.getActiveTranslogFiles().size(), equalTo(0)));

        for (TranslogReplicator.BlobTranslogFile translogFile : activeTranslogFiles) {
            assertTrue(blobContainer.blobExists(operationPurpose, translogFile.blobName()));
        }
        // Start a new node to take over the shards or else the test will hang for a while in teardown
        startIndexNode();
    }

    public void testActiveTranslogFilesNotPrunedOnFailure() throws Exception {
        startMasterOnlyNode();

        String indexNode = startIndexNode();
        ensureStableCluster(2);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexName,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1L)).build()
        );
        ensureGreen(indexName);

        final int iters = randomIntBetween(1, 20);
        for (int i = 0; i < iters; i++) {
            indexDocs(indexName, randomIntBetween(1, 100));
        }

        var translogReplicator = getTranslogReplicator(indexNode);

        Set<TranslogReplicator.BlobTranslogFile> activeTranslogFiles = translogReplicator.getActiveTranslogFiles();
        assertThat(activeTranslogFiles.size(), greaterThan(0));

        var indexObjectStoreService = getObjectStoreService(indexNode);
        var blobContainer = indexObjectStoreService.getTranslogBlobContainer();

        Exception shardFailed = new Exception("Shard Failed");
        if (randomBoolean()) {
            ShardStateAction instance = internalCluster().getInstance(ShardStateAction.class, indexNode);
            PlainActionFuture<Void> listener = new PlainActionFuture<>();
            instance.localShardFailed(findIndexShard(indexName).routingEntry(), "test failure", shardFailed, listener);
            listener.actionGet();
        } else {
            internalCluster().getInstance(IndicesService.class, indexNode)
                .getShardOrNull(findIndexShard(indexName).shardId())
                .getEngineOrNull()
                .failEngine("test", shardFailed);
        }

        // Pause to wait async delete complete if it is scheduled
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(50));

        // The files should be pruned from memory, even though they will stay on the object store.
        assertBusy(() -> assertThat(translogReplicator.getActiveTranslogFiles().size(), equalTo(0)));

        for (TranslogReplicator.BlobTranslogFile translogFile : activeTranslogFiles) {
            assertTrue(blobContainer.blobExists(operationPurpose, translogFile.blobName()));
        }
    }

    public void testActiveTranslogFilesArePrunedAfterRelocation() throws Exception {
        startMasterOnlyNode();

        int deleteDelayMillis = rarely() ? randomIntBetween(500, 1000) : 0;
        var indexNodeA = startIndexNode(
            Settings.builder().put(OBJECT_STORE_FILE_DELETION_DELAY.getKey(), TimeValue.timeValueMillis(deleteDelayMillis)).build()
        );

        ensureStableCluster(2);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexName,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1L)).build()
        );
        ensureGreen(indexName);

        String indexNodeB = startIndexNode();
        ensureStableCluster(3);

        final int iters = randomIntBetween(1, 20);
        for (int i = 0; i < iters; i++) {
            indexDocs(indexName, randomIntBetween(1, 100));
        }

        var translogReplicator = getTranslogReplicator(indexNodeA);

        Set<TranslogReplicator.BlobTranslogFile> activeTranslogFiles = translogReplicator.getActiveTranslogFiles();
        assertThat(activeTranslogFiles.size(), greaterThan(0));

        var indexObjectStoreService = getObjectStoreService(indexNodeA);
        assertTranslogBlobsExist(activeTranslogFiles, indexObjectStoreService);

        long millisBeforeDeletions = System.currentTimeMillis();
        updateIndexSettings(Settings.builder().put("index.routing.allocation.require._name", indexNodeB), indexName);

        ensureGreen(indexName);

        assertBusy(() -> {
            assertThat(translogReplicator.getActiveTranslogFiles().size(), equalTo(0));
            assertTranslogBlobsDoNotExist(activeTranslogFiles, indexObjectStoreService);
        });
        long millisForDeletions = System.currentTimeMillis() - millisBeforeDeletions;
        assertThat("delete delay should have taken effect", millisForDeletions, greaterThan((long) deleteDelayMillis));
    }

    public void testActiveTranslogFilesArePrunedCaseWithMultipleShards() throws Exception {
        startMasterOnlyNode();

        String indexNode = startIndexNode();
        ensureStableCluster(2);

        final String indexNameA = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        final String indexNameB = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexNameA,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1L)).build()
        );
        createIndex(
            indexNameB,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1L)).build()
        );
        ensureGreen(indexNameA, indexNameB);

        final int iters = randomIntBetween(1, 20);
        for (int i = 0; i < iters; i++) {
            indexDocs(indexNameA, randomIntBetween(1, 100));
            indexDocs(indexNameB, randomIntBetween(1, 100));
        }

        var translogReplicator = getTranslogReplicator(indexNode);
        var objectStoreService = getObjectStoreService(indexNode);

        Set<TranslogReplicator.BlobTranslogFile> activeTranslogFiles = translogReplicator.getActiveTranslogFiles();
        logger.info("--> activeTranslogFiles {}", activeTranslogFiles);
        assertThat(activeTranslogFiles.size(), greaterThan(0));

        flush(indexNameA);

        HashSet<TranslogReplicator.BlobTranslogFile> toDelete = new HashSet<>();
        Set<TranslogReplicator.BlobTranslogFile> stillActive = translogReplicator.getActiveTranslogFiles();
        for (TranslogReplicator.BlobTranslogFile file : activeTranslogFiles) {
            if (stillActive.contains(file) == false) {
                toDelete.add(file);
            }
        }

        assertBusy(() -> {
            assertThat(translogReplicator.getActiveTranslogFiles().size(), greaterThan(0));
            assertTranslogBlobsDoNotExist(toDelete, objectStoreService);
        });

        // TODO: Implement the mechanism to allow translog file prune when index deleted
        if (true) {
            flush(indexNameB);
        } else {
            // If meanwhile the index is deleted, we should still be able to clean up the translog blobs, since
            // the other index is committed.
            assertAcked(indicesAdmin().delete(new DeleteIndexRequest(indexNameB)).actionGet());
        }

        assertBusy(() -> {
            assertThat(translogReplicator.getActiveTranslogFiles(), empty());

            assertTranslogBlobsDoNotExist(activeTranslogFiles, objectStoreService);
        });
    }

    public void testStaleNodeDoesNotDeleteFile() throws Exception {
        String masterNode = startMasterOnlyNode(
            Settings.builder()
                .put(FOLLOWER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
                .put(FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
                .build()
        );
        String indexNodeA = startIndexNode(
            Settings.builder()
                .put(DISCOVERY_FIND_PEERS_INTERVAL_SETTING.getKey(), "100ms")
                .put(LEADER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
                .put(LEADER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
                .build()
        );
        ensureStableCluster(2);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexName,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1L)).build()
        );
        ensureGreen(indexName);

        final int iters = randomIntBetween(1, 20);
        for (int i = 0; i < iters; i++) {
            indexDocs(indexName, randomIntBetween(1, 100));
        }

        SeqNoStats beforeSeqNoStats = client(indexNodeA).admin().indices().prepareStats(indexName).get().getShards()[0].getSeqNoStats();

        String indexNodeB = startIndexNode();

        ensureStableCluster(3);

        var translogReplicator = getTranslogReplicator(indexNodeA);

        Set<TranslogReplicator.BlobTranslogFile> activeTranslogFiles = translogReplicator.getActiveTranslogFiles();
        assertThat(activeTranslogFiles.size(), greaterThan(0));

        final MockTransportService indexNodeTransportService = MockTransportService.getInstance(indexNodeA);
        final MockTransportService masterTransportService = MockTransportService.getInstance(internalCluster().getMasterName());
        ObjectStoreService indexNodeAObjectStoreService = getObjectStoreService(indexNodeA);
        ObjectStoreService indexNodeBObjectStoreService = getObjectStoreService(indexNodeB);
        MockRepository repository = ObjectStoreTestUtils.getObjectStoreMockRepository(indexNodeBObjectStoreService);
        repository.setBlockOnAnyFiles();

        final PlainActionFuture<Void> removedNode = new PlainActionFuture<>();

        final ClusterService masterClusterService = internalCluster().getCurrentMasterNodeInstance(ClusterService.class);
        masterClusterService.addListener(clusterChangedEvent -> {
            if (removedNode.isDone() == false
                && clusterChangedEvent.nodesDelta().removedNodes().stream().anyMatch(d -> d.getName().equals(indexNodeA))) {
                removedNode.onResponse(null);
            }
        });

        try {
            masterTransportService.addUnresponsiveRule(indexNodeTransportService);
            removedNode.actionGet();

            // Slight delay to allow the new node to start recovering from an old commit before the new commit is triggered
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(200));

            client(indexNodeA).admin().indices().prepareFlush(indexName).execute().actionGet();

            assertBusy(() -> { assertThat(translogReplicator.getActiveTranslogFiles().size(), equalTo(0)); });
            assertTranslogBlobsExist(activeTranslogFiles, indexNodeAObjectStoreService);

        } finally {
            masterTransportService.clearAllRules();
        }

        assertThat(translogReplicator.getActiveTranslogFiles().size(), equalTo(0));
        assertTranslogBlobsExist(activeTranslogFiles, indexNodeAObjectStoreService);

        repository.unblock();

        assertBusy(() -> assertTranslogBlobsDoNotExist(activeTranslogFiles, indexNodeAObjectStoreService));

        ensureGreen(indexName);

        SeqNoStats afterSeqNoStats = client(indexNodeB).admin().indices().prepareStats(indexName).get().getShards()[0].getSeqNoStats();
        assertEquals(beforeSeqNoStats.getMaxSeqNo(), afterSeqNoStats.getMaxSeqNo());
    }

    public void testStaleCommitsArePrunedAfterBeingReleased() throws Exception {
        startMasterOnlyNode();
        int deleteDelayMillis = rarely() ? randomIntBetween(500, 1000) : 0;
        var indexNode = startIndexNode(
            Settings.builder().put(OBJECT_STORE_FILE_DELETION_DELAY.getKey(), TimeValue.timeValueMillis(deleteDelayMillis)).build()
        );
        startSearchNode();
        var indexName = randomIdentifier();
        createIndex(indexName, 1, 1);
        ensureGreen(indexName);

        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNode, 0);

        int totalIndexedDocs = 0;
        int numberOfCommitsBeforeMerge = 3;
        for (int i = 0; i < numberOfCommitsBeforeMerge; i++) {
            totalIndexedDocs += indexDocsAndFlush(indexName);
        }

        var bccBlobsBeforeMerging = listBccBlobsWithAbsolutePath(shardCommitsContainer);

        long millisBeforeDeletions = System.currentTimeMillis();
        forceMerge();
        // We need to refresh so the local index reader releases the reference from the previous commit
        assertNoFailures(client().admin().indices().prepareRefresh(indexName).execute().get());

        assertBusy(() -> {
            var bccBlobsAfterMerging = listBccBlobsWithAbsolutePath(shardCommitsContainer);
            assertThat(Sets.intersection(bccBlobsBeforeMerging, bccBlobsAfterMerging), empty());
        });
        long millisForDeletions = System.currentTimeMillis() - millisBeforeDeletions;
        assertThat("delete delay should have taken effect", millisForDeletions, greaterThan((long) deleteDelayMillis));
        assertThat(
            SearchResponseUtils.getTotalHitsValue(prepareSearch(indexName).setQuery(matchAllQuery())),
            equalTo((long) totalIndexedDocs)
        );
    }

    public void testCommitsAreRetainedUntilScrollCloses() throws Exception {
        testCommitsRetainementWithSearchScroll(TestSearchScrollCase.COMMITS_RETAINED_UNTIL_SCROLL_CLOSES);
    }

    public void testCommitsAreDroppedAfterScrollClosesAndIndexingInactivity() throws Exception {
        testCommitsRetainementWithSearchScroll(TestSearchScrollCase.COMMITS_DROPPED_AFTER_SCROLL_CLOSES_AND_INDEXING_INACTIVITY);
    }

    public void testCommitsOfScrollAreDeletedAfterIndexIsClosedAndOpened() throws Exception {
        testCommitsRetainementWithSearchScroll(TestSearchScrollCase.COMMITS_OF_SCROLL_DELETED_AFTER_INDEX_CLOSED_AND_OPENED);
    }

    public void testAllCommitsDeletedAfterIndexIsDeleted() throws Exception {
        testCommitsRetainementWithSearchScroll(TestSearchScrollCase.ALL_COMMITS_DELETED_AFTER_INDEX_DELETED);
    }

    private enum TestSearchScrollCase {
        COMMITS_RETAINED_UNTIL_SCROLL_CLOSES,
        COMMITS_DROPPED_AFTER_SCROLL_CLOSES_AND_INDEXING_INACTIVITY,
        COMMITS_OF_SCROLL_DELETED_AFTER_INDEX_CLOSED_AND_OPENED,
        ALL_COMMITS_DELETED_AFTER_INDEX_DELETED
    }

    private void testCommitsRetainementWithSearchScroll(TestSearchScrollCase testCase) throws Exception {
        startMasterOnlyNode();
        var indexNode = startIndexNode(
            testCase == TestSearchScrollCase.COMMITS_DROPPED_AFTER_SCROLL_CLOSES_AND_INDEXING_INACTIVITY
                ? Settings.builder()
                    .put(SHARD_INACTIVITY_MONITOR_INTERVAL_TIME_SETTING.getKey(), "100ms")
                    .put(SHARD_INACTIVITY_DURATION_TIME_SETTING.getKey(), "100ms")
                    .build()
                : Settings.EMPTY
        );
        var searchNode = startSearchNode();
        AtomicInteger countNewCommitNotifications = new AtomicInteger();
        AtomicReference<Set<PrimaryTermAndGeneration>> termAndGensInUse = new AtomicReference<>();
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                handler.messageReceived(request, new TransportChannel() {
                    @Override
                    public String getProfileName() {
                        return "default";
                    }

                    @Override
                    public void sendResponse(TransportResponse response) {
                        countNewCommitNotifications.incrementAndGet();
                        termAndGensInUse.set(((NewCommitNotificationResponse) response).getPrimaryTermAndGenerationsInUse());
                        channel.sendResponse(response);
                    }

                    @Override
                    public void sendResponse(Exception exception) {
                        channel.sendResponse(exception);
                    }
                }, task);
            });

        var indexName = randomIdentifier();
        createIndex(indexName, 1, 1);
        ensureGreen(indexName);

        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNode, 0);
        var initialBccBlobs = listBccBlobsWithAbsolutePath(shardCommitsContainer);

        int totalIndexedDocs = 0;

        var numDocsBeforeOpenScroll = indexDocsAndFlush(indexName);
        totalIndexedDocs += numDocsBeforeOpenScroll;

        // We need to disregard the first empty commit
        var bccBlobsUsedForScroll = Sets.difference(listBccBlobsWithAbsolutePath(shardCommitsContainer), initialBccBlobs);

        assertNoFailures(client().admin().indices().prepareRefresh(indexName).execute().get());
        final AtomicReference<String> currentScrollId = new AtomicReference<>();
        assertResponse(
            prepareSearch(indexName).setQuery(QueryBuilders.matchAllQuery()).setSize(1).setScroll(TimeValue.timeValueMinutes(2)),
            scrollSearchResponse -> currentScrollId.set(scrollSearchResponse.getScrollId())
        );

        var numberOfCommitsAfterOpeningScroll = randomIntBetween(3, 5);
        for (int i = 0; i < numberOfCommitsAfterOpeningScroll; i++) {
            totalIndexedDocs += indexDocsAndFlush(indexName);
        }

        forceMerge();
        // We need to refresh so the local index reader releases the reference from the previous commit
        assertNoFailures(client().admin().indices().prepareRefresh(indexName).execute().get());

        // We request 1 document per search request
        int numberOfScrollRequests = numDocsBeforeOpenScroll - 1;
        for (int i = 0; i < numberOfScrollRequests; i++) {
            assertResponse(client().prepareSearchScroll(currentScrollId.get()).setScroll(TimeValue.timeValueMinutes(2)), searchResponse -> {
                var hit = searchResponse.getHits().getHits()[0];
                assertThat(hit, is(notNullValue()));
                currentScrollId.set(searchResponse.getScrollId());
            });
        }

        assertThat(
            SearchResponseUtils.getTotalHitsValue(prepareSearch(indexName).setQuery(matchAllQuery())),
            equalTo((long) totalIndexedDocs)
        );

        var bccBlobsBeforeReleasingScroll = listBccBlobsWithAbsolutePath(shardCommitsContainer);
        assertThat(bccBlobsBeforeReleasingScroll.containsAll(bccBlobsUsedForScroll), is(true));

        var indexShardCommitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        var shardId = new ShardId(resolveIndex(indexName), 0);
        var latestUploadedBcc = indexShardCommitService.getLatestUploadedBcc(shardId);
        assertNotNull(latestUploadedBcc);
        // Wait for search node to respond to all new commit notifications
        assertBusy(() -> assertTrue(termAndGensInUse.get().contains(latestUploadedBcc.primaryTermAndGeneration())));

        var newCommitNotificationsBeforeReleasingScroll = countNewCommitNotifications.get();
        switch (testCase) {
            case COMMITS_RETAINED_UNTIL_SCROLL_CLOSES:
                client().prepareClearScroll().addScrollId(currentScrollId.get()).get();
                // Trigger a new flush so the index shard cleans the unused files after the search node responds with the used commits
                totalIndexedDocs += indexDocsAndFlush(indexName);
                break;
            case COMMITS_DROPPED_AFTER_SCROLL_CLOSES_AND_INDEXING_INACTIVITY:
                client().prepareClearScroll().addScrollId(currentScrollId.get()).get();
                // New commit notifications should be sent from the inactive indexing shard so that ultimately the new commit notification
                // responses do not contain the search's open readers anymore, and the shard cleans unused files.
                break;
            case COMMITS_OF_SCROLL_DELETED_AFTER_INDEX_CLOSED_AND_OPENED:
                assertAcked(indicesAdmin().close(new CloseIndexRequest(indexName)).actionGet());
                client().prepareClearScroll().addScrollId(currentScrollId.get()).get();
                assertAcked(indicesAdmin().open(new OpenIndexRequest(indexName)).actionGet());
                break;
            case ALL_COMMITS_DELETED_AFTER_INDEX_DELETED:
                assertAcked(indicesAdmin().delete(new DeleteIndexRequest(indexName)).actionGet());
                // all BCC blobs should be deleted
                assertBusy(() -> { assertThat(listBccBlobsWithAbsolutePath(shardCommitsContainer), empty()); });
                return;
            default:
                assert false : "unknown test case " + testCase;
        }

        // Check that scroll's BCC blobs are deleted
        assertBusy(() -> {
            var bccBlobsAfterReleasingScroll = listBccBlobsWithAbsolutePath(shardCommitsContainer);
            assertThat(Sets.intersection(bccBlobsUsedForScroll, bccBlobsAfterReleasingScroll), empty());
        });

        // For most cases we expect at least one additional newCommitNotification response after releasing the scroll.
        // Except for the close/open case, where notifications induced by the forced flush (in
        // TransportVerifyShardBeforeCloseAction.executeShardOperation) may race with the search shard closing and may not be counted.
        if (testCase != TestSearchScrollCase.COMMITS_OF_SCROLL_DELETED_AFTER_INDEX_CLOSED_AND_OPENED) {
            assertThat(countNewCommitNotifications.get(), greaterThan(newCommitNotificationsBeforeReleasingScroll));
        }

        if (testCase == TestSearchScrollCase.COMMITS_DROPPED_AFTER_SCROLL_CLOSES_AND_INDEXING_INACTIVITY) {
            // The last notification response should no longer contain blobs used for scroll
            assertThat(
                Sets.intersection(
                    bccBlobsUsedForScroll.stream()
                        .map(name -> name.substring(name.lastIndexOf('/') + 1))
                        .map(BccBlob::parseGenerationFromBlobName)
                        .collect(Collectors.toUnmodifiableSet()),
                    termAndGensInUse.get().stream().map(PrimaryTermAndGeneration::generation).collect(Collectors.toUnmodifiableSet())
                ),
                empty()
            );
            // Verify that there is no more new commit notifications sent
            int currentCount = countNewCommitNotifications.get();
            indexShardCommitService.updateCommitUseTrackingForInactiveShards(() -> Long.MAX_VALUE);
            assertThat(countNewCommitNotifications.get(), equalTo(currentCount));
        }

        // Check that a new search returns all docs
        refresh(indexName);
        assertThat(
            SearchResponseUtils.getTotalHitsValue(prepareSearch(indexName).setQuery(matchAllQuery())),
            equalTo((long) totalIndexedDocs)
        );
    }

    public void testDeleteIndexAfterFlush() throws Exception {
        var indexNode = startMasterAndIndexNode();
        startSearchNode();
        var indexName = randomIdentifier();
        createIndex(indexName, 1, 1);
        ensureGreen(indexName);
        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNode, 0);
        indexDocsAndFlush(indexName);
        assertAcked(indicesAdmin().delete(new DeleteIndexRequest(indexName)).actionGet());
        assertBusy(() -> { assertThat(listBccBlobsWithAbsolutePath(shardCommitsContainer), empty()); });
    }

    @TestLogging(
        reason = "verifying shutdown doesn't cause warnings",
        value = "org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService:WARN"
    )
    public void testDeleteIndexWhileNodeStopping() {
        // Make the fail-over happen fast enough after the master node stops
        final Settings heartbeatSettings = Settings.builder()
            .put(HEARTBEAT_FREQUENCY.getKey(), "1s")
            .put(MAX_MISSED_HEARTBEATS.getKey(), 2)
            .build();
        var indexNode = startMasterAndIndexNode(heartbeatSettings);
        var searchNode = startSearchNode();
        var indexName = randomIdentifier();
        createIndex(indexName, 1, 1);
        ensureGreen(indexName);
        startMasterAndIndexNode(heartbeatSettings);

        indexDocsAndFlush(indexName);
        indexDocsAndFlush(indexName);

        final var startBarrier = new CyclicBarrier(3);

        var client = client(searchNode);
        final var indexDocsAndFlushThread = new Thread(() -> {
            try {
                safeAwait(startBarrier);
                var bulkRequest = client.prepareBulk();
                IntStream.rangeClosed(0, randomIntBetween(10, 20))
                    .mapToObj(ignored -> new IndexRequest(indexName).source("field", randomUnicodeOfCodepointLengthBetween(1, 25)))
                    .forEach(bulkRequest::add);
                var bulkResponse = bulkRequest.get();
                for (var item : bulkResponse.getItems()) {
                    if (item.getFailure() != null) {
                        // can happen while node is stopped
                        assertThat(item.getFailure().getStatus(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
                    }
                }
                flush(indexName); // asserts that shard failures are equal to RestStatus.SERVICE_UNAVAILABLE
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        });

        final var forceMergeThread = new Thread(() -> {
            try {
                safeAwait(startBarrier);
                client.admin().indices().prepareForceMerge(indexName).setMaxNumSegments(1).get();
            } catch (ClusterBlockException | MasterNotDiscoveredException e) {
                // can happen while node is stopped
                assertThat(e.status(), equalTo(RestStatus.SERVICE_UNAVAILABLE));
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        });

        MockLog.assertThatLogger(() -> {
            try {
                indexDocsAndFlushThread.start();
                forceMergeThread.start();
                safeAwait(startBarrier);
                internalCluster().stopNode(indexNode);
                indexDocsAndFlushThread.join();
                forceMergeThread.join();
            } catch (Exception e) {
                fail(e);
            }
        },
            ObjectStoreService.class,
            new MockLog.UnseenEventExpectation(
                "warnings",
                ObjectStoreService.class.getCanonicalName(),
                Level.WARN,
                "exception while attempting to delete blob files*"
            )
        );

        // no assertions really, just checking that this doesn't trip anything in ObjectStoreService; we can do more when ES-7400 is done.
    }

    public void testDeleteIndexAfterRecovery() throws Exception {
        startMasterOnlyNode();
        // This test exposes a race between index deletion and relocation described in #150474.
        // In production commit files are eventually deleted by `StaleIndicesGCService` so we enable it in the test too.
        final var indexNodeSettings = nodeSettings().put(ObjectStoreGCTask.GC_INTERVAL_SETTING.getKey(), TimeValue.timeValueSeconds(1))
            .build();

        final var indexNodeA = startIndexNode(indexNodeSettings);
        final var searchNodeA = startSearchNode();
        var indexName = randomIdentifier();
        createIndex(indexName, 1, 1);
        ensureGreen(indexName);
        var totalIndexedDocs = indexDocsAndFlush(indexName);
        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNodeA, 0);

        startIndexNode(indexNodeSettings);
        startSearchNode();
        ensureStableCluster(5);
        final var excludeIndexOrSearchNode = randomBoolean();
        String nodeToExclude = excludeIndexOrSearchNode ? indexNodeA : searchNodeA;
        boolean excludeOrStop = randomBoolean();
        logger.info(
            "--> {} {} node {}",
            excludeOrStop ? "excluding" : "stopping",
            excludeIndexOrSearchNode ? "index" : "search",
            nodeToExclude
        );
        if (excludeOrStop) {
            updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", nodeToExclude), indexName);
            if (randomBoolean()) {
                internalCluster().awaitNodeVacated(indexName, nodeToExclude);
            }
        } else {
            internalCluster().stopNode(nodeToExclude);
        }

        logger.info("--> deleting index");
        assertAcked(indicesAdmin().delete(new DeleteIndexRequest(indexName)).actionGet());
        assertBusy(() -> assertThat(listBccBlobsWithAbsolutePath(shardCommitsContainer), empty())); // all BCC blobs should be deleted
    }

    public void testDeleteIndexAfterPrimaryRelocation() throws Exception {
        startMasterOnlyNode();
        final var indexNodeA = startIndexNode();
        final var searchNodeA = startSearchNode();
        var indexName = randomIdentifier();
        createIndex(indexName, 1, 1);
        ensureGreen(indexName);
        var totalIndexedDocs = indexDocsAndFlush(indexName);
        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNodeA, 0);

        startIndexNode();
        ensureStableCluster(4);

        logger.info("--> excluding {}", indexNodeA);
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", indexNodeA), indexName);
        internalCluster().awaitNodeVacated(indexName, indexNodeA);

        logger.info("--> deleting index");
        assertAcked(indicesAdmin().delete(new DeleteIndexRequest(indexName)).actionGet());
        assertBusy(() -> assertThat(listBccBlobsWithAbsolutePath(shardCommitsContainer), empty())); // all BCC blobs should be deleted
    }

    public void testBlobsNotDeletedDuringSuccessfulRelocation() throws Exception {
        verifyBlobDeletionDeferredDuringRelocation(true);
    }

    @TestIssueLogging(
        issueUrl = "https://github.com/elastic/elasticsearch/issues/166242",
        value = "org.elasticsearch.xpack.stateless.commits.StatelessCommitService:TRACE,"
            + "org.elasticsearch.xpack.stateless.commits.StatelessCommitCleaner:DEBUG,"
            + "org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService:TRACE,"
            + "org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService:DEBUG,"
            + "org.elasticsearch.index.engine.Engine:TRACE"
    )
    public void testBlobsNotDeletedDuringFailedRelocation() throws Exception {
        verifyBlobDeletionDeferredDuringRelocation(false);
    }

    private void verifyBlobDeletionDeferredDuringRelocation(boolean relocationSucceeds) throws Exception {
        startMasterOnlyNode();
        final var indexNodeA = startIndexNode();
        startSearchNode();
        ensureStableCluster(3);

        var indexName = randomIndexName();
        // We sometimes want relocation to fail, no need to retry it
        createIndex(indexName, indexSettings(1, 1).put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), 0).build());
        ensureGreen(indexName);
        final var indexShard = findIndexShard(indexName);
        final var indexNodeB = startIndexNode();
        ensureStableCluster(4);
        // Prevent indexNodeB from deleting shard files so that deletions can only be from indexNodeA
        findPlugin(indexNodeB, TestStatelessPlugin.class).shouldDeleteShardFiles.set(false);

        final var indexEngine = (IndexEngine) indexShard.getEngineOrNull();
        final var commitService = indexEngine.getStatelessCommitService();
        final var shardLocalReadersTracker = commitService.getShardLocalCommitsTracker(indexShard.shardId()).shardLocalReadersTracker();

        // Step 1: Create multiple commits and track their Lucene generations
        final var readers = new ArrayList<DirectoryReader>();
        final Runnable acquireLocalReaderForCurrentCommit = () -> {
            final var reader = mock(DirectoryReader.class);
            shardLocalReadersTracker.onLocalReaderOpened(
                reader,
                commitService.getCommitBlobsDependenciesResolverForShard(indexShard.shardId())
                    .resolveReferencedBlobsForCommit(indexEngine.getCurrentGeneration())
            );
            readers.add(reader);
        };
        acquireLocalReaderForCurrentCommit.run(); // acquire for the initial commit
        int totalDocs = 0;
        int numberOfCommitsBeforeMerge = 3;
        for (int i = 0; i < numberOfCommitsBeforeMerge; i++) {
            totalDocs += indexDocsAndFlush(indexName);
            acquireLocalReaderForCurrentCommit.run();
        }

        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNodeA, 0);
        final var bccBlobsBeforeMerge = listBccBlobNames(shardCommitsContainer);
        assertThat(bccBlobsBeforeMerge, not(empty()));
        logger.info("--> BCC blobs before merge: {}", bccBlobsBeforeMerge);
        final long lastGenerationBeforeMerge = indexEngine.getCurrentGeneration();

        // Step 2: Force merge supersedes old commits. No deletion due to locally acquired readers
        logger.info("--> force merging to a single segment");
        forceMerge(true);
        flush(indexName);
        final Set<String> bccBlobsAfterMerge = listBccBlobNames(shardCommitsContainer);
        logger.info("--> BCC blobs after merge: {}", bccBlobsAfterMerge);
        assertThat(bccBlobsAfterMerge, hasItems(bccBlobsBeforeMerge.toArray(new String[0])));

        // The search shard releases its references to the superseded commits only once it has acknowledged the post-merge commit, which
        // happens asynchronously after the flush above returns. Wait for that so that the locally acquired readers are the only remaining
        // references to the pre-merge blobs; otherwise releasing those readers in step 4 would not make the blobs eligible for deletion.
        assertBusy(() -> {
            final var commitsInUseBySearchNodes = commitService.getSearchNodesPerCommit(indexShard.shardId()).keySet();
            assertThat(
                "search nodes still reference pre-merge commits: " + commitsInUseBySearchNodes,
                commitsInUseBySearchNodes.stream().filter(gen -> gen.generation() <= lastGenerationBeforeMerge).toList(),
                empty()
            );
        });

        // Step 3: Trigger relocation and block the primary context handoff to keep the shard in RELOCATING state
        var handOffStarted = new CountDownLatch(1);
        var proceedWithHandOff = new CountDownLatch(1);
        MockTransportService.getInstance(indexNodeB)
            .addRequestHandlingBehavior(PRIMARY_CONTEXT_HANDOFF_ACTION_NAME, (handler, request, channel, task) -> {
                handOffStarted.countDown();
                safeAwait(proceedWithHandOff);
                if (relocationSucceeds) {
                    handler.messageReceived(request, channel, task);
                } else {
                    channel.sendResponse(new ElasticsearchException("test fails handoff on purpose"));
                }
            });
        logger.info("--> triggering relocation");
        ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(indexName, 0, indexNodeA, indexNodeB, ProjectId.DEFAULT));
        safeAwait(handOffStarted);

        // Step 4: Release local readers of old commits while the shard is RELOCATING. Commits deletion should be deferred.
        // The engine's own readers share this tracker with the mock readers. One that still references a pre-merge BCC keeps that blob
        // alive after the mock readers are released, so log what every open reader references (see #166242).
        logger.info(
            "--> BCCs referenced by open local readers before releasing the [{}] mock readers: {}",
            readers.size(),
            shardLocalReadersTracker.getOpenReaders().values()
        );
        logger.info("--> releasing local readers of old commits");
        readers.forEach(shardLocalReadersTracker::onLocalReaderClosed);
        logger.info(
            "--> BCCs referenced by open local readers after releasing the mock readers: {}",
            shardLocalReadersTracker.getOpenReaders().values()
        );
        final Set<String> bccBlobsAfterReleasingLocalReaders = listBccBlobNames(shardCommitsContainer);
        logger.info("--> BCC blobs after releasing local readers: {}", bccBlobsAfterReleasingLocalReaders);
        assertThat(bccBlobsAfterReleasingLocalReaders, hasItems(bccBlobsBeforeMerge.toArray(new String[0])));

        // Step 5: Complete or fail the relocation and the commits are deleted accordingly
        proceedWithHandOff.countDown();
        ensureGreen(indexName);

        if (relocationSucceeds) {
            // The old primary discards deferred stale blob deletions on successful relocation. We prevent indexNodeB from deleting shard
            // files.
            // Therefore old commits should still exist
            assertThat(
                "old commit blobs should not be deleted by old primary after successful relocation",
                listBccBlobNames(shardCommitsContainer),
                hasItems(bccBlobsBeforeMerge.toArray(String[]::new))
            );
        } else {
            // The old primary reprocesses deferred stale blob deletions on failed relocation and deletes old commits
            try {
                assertBusy(() -> {
                    final var remaining = listBccBlobNames(shardCommitsContainer);
                    assertThat(
                        remaining + " still contains some of " + bccBlobsBeforeMerge,
                        Sets.intersection(remaining, bccBlobsBeforeMerge),
                        empty()
                    );
                });
            } catch (AssertionError e) {
                // Report which reference still holds each surviving blob before failing. A blob that is still in the object store but
                // no longer in the index node view has been released and is stuck in the delete path instead (see #166242).
                logger.info(
                    "--> BCCs referenced by open local readers after the failed relocation: {}",
                    shardLocalReadersTracker.getOpenReaders().values()
                );
                logBlobRetention("after the failed relocation", commitService, indexShard.shardId(), shardCommitsContainer);
                throw e;
            }
        }

        assertHitCount(prepareSearch(indexName).setQuery(matchAllQuery()), totalDocs);
        findPlugin(indexNodeB, TestStatelessPlugin.class).shouldDeleteShardFiles.set(true);
    }

    /**
     * Exercises the scenario that caused the original sporadic CI failure for
     * {@link #testBlobsNotDeletedDuringFailedRelocation} (issue #158959): the search node has not yet
     * acknowledged the post-merge commit when the relocation runs, so it still holds the pre-merge blobs.
     * Because the search-node hold prevents the blobs from reaching a zero reference count during
     * RELOCATING, they are never added to the deferred-deletion list and therefore survive
     * {@code markRelocationFailed}. They are finally reclaimed once the delayed notification is processed
     * and the search node's hold is dropped, proving that no blobs are permanently lost.
     */
    public void testBlobsDeletedAfterFailedRelocationWhenCommitNotificationIsDelayed() throws Exception {
        startMasterOnlyNode();
        final var indexNodeA = startIndexNode();
        final var searchNode = startSearchNode();
        ensureStableCluster(3);

        var indexName = randomIndexName();
        createIndex(indexName, indexSettings(1, 1).put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), 0).build());
        ensureGreen(indexName);
        final var indexShard = findIndexShard(indexName);
        final var indexNodeB = startIndexNode();
        ensureStableCluster(4);
        findPlugin(indexNodeB, TestStatelessPlugin.class).shouldDeleteShardFiles.set(false);

        final var indexEngine = (IndexEngine) indexShard.getEngineOrNull();
        final var commitService = indexEngine.getStatelessCommitService();
        final var shardLocalReadersTracker = commitService.getShardLocalCommitsTracker(indexShard.shardId()).shardLocalReadersTracker();

        // Step 1: Create multiple commits and register mock local readers to pin pre-merge blobs.
        final var readers = new ArrayList<DirectoryReader>();
        final Runnable acquireLocalReaderForCurrentCommit = () -> {
            final var reader = mock(DirectoryReader.class);
            shardLocalReadersTracker.onLocalReaderOpened(
                reader,
                commitService.getCommitBlobsDependenciesResolverForShard(indexShard.shardId())
                    .resolveReferencedBlobsForCommit(indexEngine.getCurrentGeneration())
            );
            readers.add(reader);
        };
        acquireLocalReaderForCurrentCommit.run();
        int totalDocs = 0;
        for (int i = 0; i < 3; i++) {
            totalDocs += indexDocsAndFlush(indexName);
            acquireLocalReaderForCurrentCommit.run();
        }

        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNodeA, 0);
        final var bccBlobsBeforeMerge = listBccBlobNames(shardCommitsContainer);
        assertThat(bccBlobsBeforeMerge, not(empty()));
        final long lastGenerationBeforeMerge = indexEngine.getCurrentGeneration();

        // Step 2: Intercept post-merge notifications on the search node to keep it on the pre-merge commit.
        final var notificationCaptured = new CountDownLatch(1);
        final var delayedNotifications = new LinkedBlockingQueue<CheckedRunnable<Exception>>();
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                var notification = asInstanceOf(NewCommitNotificationRequest.class, request);
                if (notification.getGeneration() > lastGenerationBeforeMerge) {
                    delayedNotifications.add(() -> handler.messageReceived(request, channel, task));
                    notificationCaptured.countDown();
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });

        // Step 3: Force merge and flush. Post-merge notification is captured; search node stays on the pre-merge commit.
        forceMerge(true);
        flush(indexName);
        safeAwait(notificationCaptured);

        // Step 4: Trigger relocation, release local readers while RELOCATING, then fail the handoff.
        // The search node's hold keeps the pre-merge blobs above zero ref count so they never enter the deferred list.
        var handOffStarted = new CountDownLatch(1);
        var proceedWithHandOff = new CountDownLatch(1);
        MockTransportService.getInstance(indexNodeB)
            .addRequestHandlingBehavior(PRIMARY_CONTEXT_HANDOFF_ACTION_NAME, (handler, request, channel, task) -> {
                handOffStarted.countDown();
                safeAwait(proceedWithHandOff);
                channel.sendResponse(new ElasticsearchException("test fails handoff on purpose"));
            });
        ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(indexName, 0, indexNodeA, indexNodeB, ProjectId.DEFAULT));
        safeAwait(handOffStarted);
        readers.forEach(shardLocalReadersTracker::onLocalReaderClosed);
        proceedWithHandOff.countDown();
        ensureGreen(indexName);
        // Wait until markRelocationFailed has processed the deferred list: the initial commit's blob (held only
        // by its mock reader) should be deleted, while the user-flush blobs (still held by the search node)
        // must survive. Using assertBusy because the actual deletion is asynchronous.
        assertBusy(() -> {
            final var remaining = listBccBlobNames(shardCommitsContainer);
            // At least one pre-merge blob was reclaimed by markRelocationFailed via the deferred list
            assertThat(
                "no pre-merge blob was deleted by markRelocationFailed; deferred list may be empty",
                Sets.difference(bccBlobsBeforeMerge, remaining),
                not(empty())
            );
            // The blobs still held by the search node survived the failed relocation
            assertThat(
                "all pre-merge blobs were deleted; search-node hold did not protect them",
                Sets.intersection(remaining, bccBlobsBeforeMerge),
                not(empty())
            );
        });

        // Step 5: Release the delayed notification. The search node drops its hold on the pre-merge blobs;
        // their ref count reaches zero while the shard is RUNNING, so they are deleted immediately.
        CheckedRunnable<Exception> delayed;
        while ((delayed = delayedNotifications.poll()) != null) {
            delayed.run();
        }
        assertBusy(() -> assertThat(Sets.intersection(listBccBlobNames(shardCommitsContainer), bccBlobsBeforeMerge), empty()));

        assertHitCount(prepareSearch(indexName).setQuery(matchAllQuery()), totalDocs);
        findPlugin(indexNodeB, TestStatelessPlugin.class).shouldDeleteShardFiles.set(true);
    }

    public void testStaleNodeDoesNotDeleteCommitFiles() throws Exception {
        startMasterOnlyNode(
            Settings.builder()
                .put(FOLLOWER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
                .put(FOLLOWER_CHECK_TIMEOUT_SETTING.getKey(), "100ms")
                .put(FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
                .build()
        );
        String indexNodeA = startIndexNode(
            Settings.builder()
                // This prevents triggering an election in the isolated node once the link between it and the master is blackholed
                .put(LEADER_CHECK_RETRY_COUNT_SETTING.getKey(), "200")
                .build()
        );
        ensureStableCluster(2);

        var indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(indexName, 1, 0);
        ensureGreen(indexName);

        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNodeA, 0);
        var initialBccBlobs = listBccBlobsWithAbsolutePath(shardCommitsContainer);

        final int numberOfSegments = randomIntBetween(2, 5);
        for (int i = 0; i < numberOfSegments; i++) {
            indexDocs(indexName, randomIntBetween(1, 100));
            flush(indexName);
        }

        var indexNodeB = startIndexNode();
        ensureStableCluster(3);

        var shardId = new ShardId(resolveIndex(indexName), 0);

        // We need to disregard the first empty commit that's deleted right away
        var bccBlobsBeforeTriggeringForceMerge = Sets.difference(listBccBlobsWithAbsolutePath(shardCommitsContainer), initialBccBlobs);

        final MockTransportService indexNodeTransportService = MockTransportService.getInstance(indexNodeA);
        final MockTransportService masterTransportService = MockTransportService.getInstance(internalCluster().getMasterName());

        var primaryShardNodeRemoved = new PlainActionFuture<>();
        var shardRelocated = new PlainActionFuture<>();
        internalCluster().getCurrentMasterNodeInstance(ClusterService.class).addListener(clusterChangedEvent -> {
            if (primaryShardNodeRemoved.isDone() == false
                && clusterChangedEvent.nodesDelta().removedNodes().stream().anyMatch(d -> d.getName().equals(indexNodeA))) {
                primaryShardNodeRemoved.onResponse(null);
            }
            if (shardRelocated.isDone() == false) {
                var clusterState = clusterChangedEvent.state();
                var primaryShard = clusterState.routingTable().shardRoutingTable(shardId).primaryShard();
                if (primaryShard.started() && primaryShard.currentNodeId().equals(clusterState.nodes().resolveNode(indexNodeB).getId())) {
                    shardRelocated.onResponse(null);
                }
            }
        });

        var rejoinedCluster = new PlainActionFuture<>();
        internalCluster().getInstance(ClusterService.class, indexNodeA).addListener(clusterChangedEvent -> {
            if (rejoinedCluster.isDone() == false) {
                if (clusterChangedEvent.previousState().nodes().getMasterNode() == null
                    && clusterChangedEvent.state().nodes().getMasterNode() != null) {
                    rejoinedCluster.onResponse(null);
                }
            }
        });

        masterTransportService.addUnresponsiveRule(indexNodeTransportService);
        primaryShardNodeRemoved.actionGet();

        // Trigger a force merge in the stale primary to force a "possible" deletion of the previous commits
        var forceMergeFuture = client(indexNodeA).admin().indices().prepareForceMerge(indexName).setMaxNumSegments(1).execute();

        // Ensure that the shard is relocated to indexNodeB
        shardRelocated.get();

        // The consistency check reads the blob store and notices that it's behind and waits until there's a new cluster state update
        masterTransportService.clearAllRules();

        forceMergeFuture.get();
        // The consistency check is executed in an observer that's applied before the listener that triggers this future
        rejoinedCluster.get();

        var bccBlobsAfterNodeIsStale = listBccBlobsWithAbsolutePath(shardCommitsContainer);
        assertThat(bccBlobsAfterNodeIsStale.containsAll(bccBlobsBeforeTriggeringForceMerge), is(true));
    }

    /**
     * An indexing node that is still a member of the cluster, but lags behind applying cluster states, must not delete the commits
     * of a shard whose primary was failed and reassigned to another node, since the new primary depends on them.
     */
    public void testNodeWithStaleClusterStateDoesNotDeleteCommitsOfReassignedPrimary() throws Exception {
        var masterNode = startMasterOnlyNode(
            // keep the lagging node in the cluster
            Settings.builder().put(LagDetector.CLUSTER_FOLLOWER_LAG_TIMEOUT_SETTING.getKey(), TimeValue.timeValueHours(1)).build()
        );
        var indexNodeA = startIndexNode();
        var indexNodeB = startIndexNode();
        ensureStableCluster(3);

        var indexName = randomIdentifier();
        createIndex(
            indexName,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                .put(IndexMetadata.INDEX_ROUTING_REQUIRE_GROUP_PREFIX + "._name", indexNodeA)
                .build()
        );
        ensureGreen(indexName);
        var shardId = new ShardId(resolveIndex(indexName), 0);
        var primaryTermOnA = clusterService().state().metadata().getProject().index(indexName).primaryTerm(0);
        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNodeA, 0);

        final int commits = randomIntBetween(2, 5);
        for (int i = 0; i < commits; i++) {
            indexDocs(indexName, randomIntBetween(1, 100));
            flush(indexName);
        }

        var commitCleanerA = internalCluster().getInstance(StatelessCommitService.class, indexNodeA).getCommitCleaner();

        // pin the shard to B, but disable allocation so it doesn't cleanly relocate there now
        updateIndexSettings(
            Settings.builder()
                .put(IndexMetadata.INDEX_ROUTING_REQUIRE_GROUP_PREFIX + "._name", indexNodeB)
                .put(EnableAllocationDecider.INDEX_ROUTING_ALLOCATION_ENABLE_SETTING.getKey(), EnableAllocationDecider.Allocation.NONE),
            indexName
        );

        final Set<String> blobsNeededByNewPrimary;
        var disruption = new BlockClusterStateProcessing(indexNodeA, random());
        internalCluster().setDisruptionScheme(disruption);
        disruption.startDisrupting();
        try {
            // fail A's primary without A noticing; it stays unassigned since allocation is disabled. A can't ack, hence no ack timeout
            client(masterNode).execute(
                TransportClusterRerouteAction.TYPE,
                new ClusterRerouteRequest(TEST_REQUEST_TIMEOUT, TimeValue.ZERO).add(
                    new CancelAllocationCommand(indexName, 0, indexNodeA, true)
                )
            ).get();
            // re-enabling allocation assigns the primary to B, which recovers from A's latest commit
            client(masterNode).admin()
                .indices()
                .updateSettings(
                    new UpdateSettingsRequest(
                        Settings.builder().putNull(EnableAllocationDecider.INDEX_ROUTING_ALLOCATION_ENABLE_SETTING.getKey()).build(),
                        indexName
                    ).ackTimeout(TimeValue.ZERO)
                )
                .get();
            var indexNodeBId = getNodeId(indexNodeB);
            awaitClusterState(masterNode, state -> {
                var primary = state.routingTable().shardRoutingTable(shardId).primaryShard();
                return primary.started() && primary.currentNodeId().equals(indexNodeBId);
            });
            blobsNeededByNewPrimary = internalCluster().getInstance(StatelessCommitService.class, indexNodeB)
                .getBlobLocations(shardId)
                .values()
                .stream()
                .filter(blobLocation -> blobLocation.primaryTerm() == primaryTermOnA)
                .map(BlobLocation::blobName)
                .collect(Collectors.toSet());
            assertThat(blobsNeededByNewPrimary, not(empty()));

            // detects node A's commit cleaner waiting to catch up with the master's cluster state before deleting anything
            var consistentReadSentToMaster = new AtomicBoolean();
            MockTransportService.getInstance(indexNodeA).addSendBehavior((connection, requestId, action, request, options) -> {
                if (action.equals(TransportConsistentClusterStateReadAction.NAME + "[m]")) {
                    consistentReadSentToMaster.set(true);
                }
                connection.sendRequest(requestId, action, request, options);
            });

            // node A still believes it is the primary: a force merge there makes all its previous commits unreferenced
            client(indexNodeA).admin().indices().prepareForceMerge(indexName).setMaxNumSegments(1).get();
            client(indexNodeA).admin().indices().prepareRefresh(indexName).get();

            // node A's cleaner must wait for a fresher state rather than delete using its stale one
            assertBusy(() -> assertTrue(consistentReadSentToMaster.get()));
        } finally {
            internalCluster().clearDisruptionScheme();
        }

        // once node A catches up, it learns that it is no longer the primary
        assertBusy(() -> assertFalse(commitCleanerA.hasPendingDeletes()));
        assertThat(listBccBlobNames(shardCommitsContainer), hasItems(blobsNeededByNewPrimary.toArray(String[]::new)));
    }

    // Since the commit deletion relies on a NewCommitNotification being processed on all unpromotables, while an unpromotable is
    // recovering (and does not respond to a NewCommitNotification), commits should not be deleted.
    public void testCommitsNotDeletedWhileAnUnpromotableIsRecovering() throws Exception {
        var indexNode = startMasterAndIndexNode();
        startSearchNode();
        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);
        var searchNode2 = startSearchNode();
        ensureStableCluster(3);
        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNode, 0);
        var initialBccBlobs = listBccBlobsWithAbsolutePath(shardCommitsContainer);

        var indexShard = findIndexShard(indexName);
        var initialGeneration = asInstanceOf(IndexEngine.class, indexShard.getEngineOrNull()).getCurrentGeneration();

        // Create some commits
        int commits = randomIntBetween(2, 5);
        for (int i = 0; i < commits; i++) {
            indexDocs(indexName, randomIntBetween(1, 100));
            refresh(indexName);
        }
        // flush so they make it to the blob-store
        flush(indexName);

        final long recoveryGeneration = initialGeneration + commits;
        logger.debug("--> search shard 2 will recover from generation {}", recoveryGeneration);

        AtomicBoolean enableChecks = new AtomicBoolean(true);
        CountDownLatch commitRegistrationStarted = new CountDownLatch(1);
        MockRepository searchNode2Repository = ObjectStoreTestUtils.getObjectStoreMockRepository(getObjectStoreService(searchNode2));
        CountDownLatch getVbccChunkLatch = new CountDownLatch(1);

        Runnable blockGetVbccChunk = () -> MockTransportService.getInstance(indexNode)
            .addRequestHandlingBehavior(
                TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]",
                (handler, request, channel, task) -> {
                    safeAwait(getVbccChunkLatch);
                    handler.messageReceived(request, channel, task);
                }
            );

        MockTransportService.getInstance(indexNode)
            .addRequestHandlingBehavior(TransportRegisterCommitForRecoveryAction.NAME, (handler, request, channel, task) -> {
                handler.messageReceived(
                    request,
                    new TestTransportChannel(ActionListener.runBefore(new ChannelActionListener<>(channel), () -> {
                        if (enableChecks.get()) {
                            commitRegistrationStarted.countDown();
                            searchNode2Repository.setBlockOnAnyFiles(); // block recovery from object store
                            blockGetVbccChunk.run(); // block recovery from indexing node
                        }
                    })),
                    task
                );
            });

        final var bccBlobsBeforeNewCommitNotificationResponse = new AtomicReference<Set<String>>();
        final var searchShardRecovered = new CountDownLatch(1);

        // Delay all new commit notifications on searchNode2 except the one to recover from
        final var delayedNotifications = new LinkedBlockingQueue<CheckedRunnable<Exception>>();
        final var newCommitNotificationReceived = new CountDownLatch(1);
        final var delayNotifications = new AtomicBoolean(true);

        logger.debug("--> start delaying new commit notifications on node [{}] for generations > {}", searchNode2, recoveryGeneration);
        MockTransportService.getInstance(searchNode2)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                var notification = asInstanceOf(NewCommitNotificationRequest.class, request);
                // we want to notification from recovery to be processed, as it is required to start the search shard
                if (delayNotifications.get() && (recoveryGeneration < notification.getGeneration())) {
                    logger.debug("--> delaying new commit notification for generation [{}]", notification.getGeneration());
                    delayedNotifications.add(
                        () -> handler.messageReceived(
                            request,
                            new TestTransportChannel(ActionListener.runBefore(new ChannelActionListener<>(channel), () -> {
                                if (enableChecks.get()) {
                                    // After the shard has recovered, but before sending any new commit notification response (that could
                                    // trigger
                                    // blob deletions), store the current blobs, so we later check that the blobs before the merge are
                                    // intact.
                                    // 30 seconds timeout to align with ensureGreen after we release the vbccChunkLatch
                                    try {
                                        assertTrue(searchShardRecovered.await(30, TimeUnit.SECONDS));
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        fail(e, "safeAwait: interrupted waiting for CountDownLatch to reach zero");
                                    }
                                    bccBlobsBeforeNewCommitNotificationResponse.set(listBccBlobsWithAbsolutePath(shardCommitsContainer));
                                }
                            })),
                            task
                        )
                    );
                    newCommitNotificationReceived.countDown();
                    return;
                }
                logger.debug("--> handling new commit notification for generation [{}]", notification.getGeneration());
                handler.messageReceived(request, channel, task);
            });

        // Start the second search shard and waits for recovery to start
        updateIndexSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 2), indexName);
        safeAwait(commitRegistrationStarted);
        var bccBlobsBeforeMerge = Sets.difference(listBccBlobsWithAbsolutePath(shardCommitsContainer), initialBccBlobs);
        // We're testing that these don't get deleted, so there should be some
        assertThat(bccBlobsBeforeMerge, not(empty()));

        // While search shard is recovering, create a new merged commit
        logger.debug("--> force merging");
        // Do not assert that we got one segment since the underlying method calls TransportIndicesSegmentsAction that would be blocked
        // on the searchNode2 due to the blocked recovery
        forceMerge(false);

        logger.debug("--> wait for the new commit notification to be processed on the search node");
        safeAwait(newCommitNotificationReceived);

        // Allow recovery to finish, and trigger check that files should not be deleted
        searchNode2Repository.unblock();
        getVbccChunkLatch.countDown();
        ensureGreen(indexName);
        searchShardRecovered.countDown();

        logger.debug("--> stop delaying new commit notifications and process delayed notifications on node [{}]", searchNode2);
        delayNotifications.set(false);
        CheckedRunnable<Exception> delayedNotification;
        while ((delayedNotification = delayedNotifications.poll()) != null) {
            delayedNotification.run();
        }

        assertBusy(() -> {
            assertThat(bccBlobsBeforeNewCommitNotificationResponse.get(), notNullValue());
            assertThat(
                "BCC blobs before merge = "
                    + bccBlobsBeforeMerge
                    + ", BCC blobs before new commit notification response ="
                    + bccBlobsBeforeNewCommitNotificationResponse.get(),
                bccBlobsBeforeNewCommitNotificationResponse.get().containsAll(bccBlobsBeforeMerge),
                is(true)
            );
        });

        // Disable the handlers, do a refresh, and wait until the old commits are deleted.
        enableChecks.set(false);
        // In #3749 we introduced a change where unpromotable shard commit registrations would pessimistically acquire a reference
        // of all blobs instead of the recovery commit (to help transferring open PITs between search nodes). That,
        // in addition to the changes introduced in #2734 where new commit notifications for non uploaded commits are not taken into account
        // for blob removals, makes necessary to upload a new blob in order to release one of the blobs that was not used by the recovery
        // commit but was held anyway.
        indexDocs(indexName, randomIntBetween(10, 20));
        flush(indexName);
        assertBusy(() -> {
            var bccBlobsAfterRecoveryAndRefresh = listBccBlobsWithAbsolutePath(shardCommitsContainer);
            assertThat(Sets.intersection(bccBlobsAfterRecoveryAndRefresh, bccBlobsBeforeMerge), is(empty()));
        });
    }

    public void testStatelessCommitServiceClusterStateListenerHandlesNewShardAssignmentsCorrectly() {
        startMasterOnlyNode();
        var indexNode = startIndexNode();
        var searchNode = startSearchNode();
        ensureStableCluster(3);

        final long initialClusterStateVersion = clusterService().state().version();

        var indexName = randomIdentifier();

        try (var recoveryClusterStateDelayListeners = new RecoveryClusterStateDelayListeners(initialClusterStateVersion)) {
            MockTransportService indexTransportService = MockTransportService.getInstance(indexNode);
            indexTransportService.addRequestHandlingBehavior(Coordinator.COMMIT_STATE_ACTION_NAME, (handler, request, channel, task) -> {
                assertThat(request, instanceOf(ApplyCommitRequest.class));
                recoveryClusterStateDelayListeners.getClusterStateDelayListener(((ApplyCommitRequest) request).getVersion())
                    .addListener(ActionListener.wrap(ignored -> handler.messageReceived(request, channel, task), channel::sendResponse));
            });
            recoveryClusterStateDelayListeners.addCleanup(indexTransportService::clearInboundRules);

            final var searchNodeClusterService = internalCluster().getInstance(ClusterService.class, searchNode);
            final var indexCreated = new AtomicBoolean();
            final ClusterStateListener clusterStateListener = event -> {
                final var indexNodeProceedListener = recoveryClusterStateDelayListeners.getClusterStateDelayListener(
                    event.state().version()
                );
                final var indexRoutingTable = event.state().routingTable().index(indexName);
                assertNotNull(indexRoutingTable);
                final var indexShardRoutingTable = indexRoutingTable.shard(0);

                if (indexShardRoutingTable.primaryShard().assignedToNode() == false && indexCreated.compareAndSet(false, true)) {
                    // this is the cluster state update which creates the index, so fail the application in order to increase the chances of
                    // missing the index in the cluster state when the shard is recovered from the empty store
                    indexNodeProceedListener.onFailure(new RuntimeException("Unable to process cluster state update"));
                } else {
                    // this is some other cluster state update, so we must let it proceed now
                    indexNodeProceedListener.onResponse(null);
                }
            };
            searchNodeClusterService.addListener(clusterStateListener);
            recoveryClusterStateDelayListeners.addCleanup(() -> searchNodeClusterService.removeListener(clusterStateListener));

            prepareCreate(indexName).setSettings(indexSettings(1, 1)).get();
            ensureGreen(indexName);
        }
    }

    public void testLatestCommitDependenciesUsesTheRightGenerations() throws Exception {
        var maxNonUploadedCommits = randomIntBetween(4, 5);
        var nodeSettings = Settings.builder()
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), maxNonUploadedCommits)
            // Set the inactivity monitor to a high value, and the inactivity threshold to a low value. This allows us to run it explicitly,
            // but the inactivity monitor won't run on its own.
            .put(StatelessCommitService.SHARD_INACTIVITY_MONITOR_INTERVAL_TIME_SETTING.getKey(), TimeValue.timeValueMinutes(30))
            .put(StatelessCommitService.SHARD_INACTIVITY_DURATION_TIME_SETTING.getKey(), TimeValue.timeValueMillis(1))
            // Disable the VBCC notification window so that VBCCs are released immediately after upload, allowing the awaiterOnBccRelease
            // mechanism (below) to guarantee commit references are freed before the refresh that triggers commit deletion.
            .put(StatelessCommitService.STATELESS_UPLOAD_RELEASE_FILES_AFTER_NOTIFICATION_TIMEOUT.getKey(), TimeValue.ZERO)
            .build();
        startMasterOnlyNode(nodeSettings);
        var indexNode = startIndexNode(nodeSettings);
        var searchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);

        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());

        var stateless = internalCluster().getInstance(PluginsService.class, indexNode)
            .filterPlugins(TestStatelessPlugin.class)
            .findFirst()
            .get();

        Queue<Tuple<NewCommitNotificationRequest, CheckedRunnable<Exception>>> pendingNewCommitOnUploadNotifications =
            new LinkedBlockingQueue<>();
        CountDownLatch commitNotifications = new CountDownLatch(2);
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                var newCommitNotificationRequest = (NewCommitNotificationRequest) request;
                if (newCommitNotificationRequest.isUploaded()) {
                    pendingNewCommitOnUploadNotifications.add(
                        Tuple.tuple(newCommitNotificationRequest, () -> handler.messageReceived(request, channel, task))
                    );
                    commitNotifications.countDown();
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });

        // Accumulate STATELESS_UPLOAD_MAX_AMOUNT_COMMITS to force a BCC upload
        for (int i = 0; i < maxNonUploadedCommits; i++) {
            indexDocs(indexName, randomIntBetween(10, 50));
            refresh(indexName);
        }

        // Now accumulate more commits locally, but not enough to trigger a BCC upload
        for (int i = 0; i < maxNonUploadedCommits - 1; i++) {
            indexDocs(indexName, randomIntBetween(10, 50));
            refresh(indexName);
        }

        boolean searchNodeUsesBothBCCs = randomBoolean();
        if (searchNodeUsesBothBCCs) {

            // Create a scroll that depends on the previous and current BCC
            assertResponse(
                prepareSearch(indexName).setQuery(matchAllQuery()).setSize(1).setScroll(TimeValue.timeValueMinutes(2)),
                response -> {}
            );
        }

        var awaiterOnBccRelease = stateless.awaiterOnUploadAndBccRelease();

        // The latest commit in the BCC will be an independent commit
        client().admin().indices().prepareForceMerge(indexName).setMaxNumSegments(1).get();

        // With Hollow shards, commits are first marked as deleted before being actually deleted. The actual deletion will be triggered by
        // the creation of a new commit.
        // In the context of this test, force merge will trigger a flush that will perform the BCC upload before marking the commits as
        // deleted (when releasing their ref). The commits being actually deleted when refresh trigger the creation of the new commit.
        // Unfortunately, force merge can return before the commit is released, and therefore marked as deleted,
        // opening the opportunity for a race that can prevent the refresh to actually delete the commits.
        // To avoid that race we need to ensure that all the commit references held by the VBCC are actually released.
        // Another race that could prevent the commit deletion is if a VBCC chunk request keep holding a reference to the commit after
        // the force merge. To avoid that problem the awaiter will also block chunk request until the BCC is uploaded.
        // The proper fix for all those problems should be implemented by ES-13924.
        awaiterOnBccRelease.run();

        // Force a refresh so the index local reader only has a dependency on the latest BCC
        refresh(indexName);

        safeAwait(commitNotifications);

        Set<PrimaryTermAndGeneration> uploadedBCCGenerations = new HashSet<>();
        // Process the new commit notifications
        Tuple<NewCommitNotificationRequest, CheckedRunnable<Exception>> pendingNewCommingOnUploadNotification;
        while ((pendingNewCommingOnUploadNotification = pendingNewCommitOnUploadNotifications.poll()) != null) {
            pendingNewCommingOnUploadNotification.v2().run();
            NewCommitNotificationRequest newCommitNotificationRequest = pendingNewCommingOnUploadNotification.v1();
            uploadedBCCGenerations.add(newCommitNotificationRequest.getLatestUploadedBatchedCompoundCommitTermAndGen());
        }

        long maxUploadedBCCGeneration = uploadedBCCGenerations.stream().mapToLong(PrimaryTermAndGeneration::generation).max().orElse(-1);

        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNode, 0);
        final Set<String> expectedBlobsAfterProcessingNewCommitNotifications;
        if (searchNodeUsesBothBCCs) {
            // If the search node opened a scroll, we should not remove any of the BCCs
            expectedBlobsAfterProcessingNewCommitNotifications = uploadedBCCGenerations.stream()
                .map(uploadedBCC -> BccBlob.blobNameFromGeneration(uploadedBCC.generation()))
                .collect(Collectors.toSet());
        } else {
            expectedBlobsAfterProcessingNewCommitNotifications = Set.of(BccBlob.blobNameFromGeneration(maxUploadedBCCGeneration));
        }

        assertBusy(
            () -> assertThat(listBccBlobNames(shardCommitsContainer), is(equalTo(expectedBlobsAfterProcessingNewCommitNotifications)))
        );

        internalCluster().stopNode(searchNode);
        StatelessCommitServiceTestUtils.updateCommitUseTrackingForInactiveShards(
            internalCluster().getInstance(StatelessCommitService.class, indexNode),
            () -> Long.MAX_VALUE
        );

        // If all the search nodes leave the cluster we should keep the latest BCC around
        assertBusy(
            () -> assertThat(
                listBccBlobNames(shardCommitsContainer),
                is(equalTo(Set.of(BccBlob.blobNameFromGeneration(maxUploadedBCCGeneration))))
            )
        );

        // Until we fix ES-8335 we should do an explicit flush to release all VBCCs
        flush(indexName);
    }

    @TestIssueLogging(
        issueUrl = "https://github.com/elastic/elasticsearch/issues/162175",
        value = "org.elasticsearch.xpack.stateless.commits.StatelessCommitService:DEBUG,"
            + "org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction:DEBUG,"
            + "org.elasticsearch.xpack.stateless.action.TransportFetchShardCommitsInUseAction:DEBUG"
    )
    public void testUnpromotableRegisterCommitForRecoveryTracksAllBlobsPessimisticallyAndWaitsUntilShardStarts() throws Exception {
        var indexNode = startMasterAndIndexNode(
            Settings.builder()
                .put(SHARD_INACTIVITY_MONITOR_INTERVAL_TIME_SETTING.getKey(), TimeValue.timeValueSeconds(2))
                .put(SHARD_INACTIVITY_DURATION_TIME_SETTING.getKey(), TimeValue.timeValueSeconds(2))
                .build()
        );
        Settings searchNodeSettings = Settings.builder()
            .put(SearchService.KEEPALIVE_INTERVAL_SETTING.getKey(), TimeValue.timeValueSeconds(1))
            .build();
        var firstSearchNode = startSearchNode(searchNodeSettings);
        var indexName = randomIdentifier();
        createIndex(
            indexName,
            indexSettings(1, 1).put("index.routing.allocation.include._name", String.join(",", indexNode, firstSearchNode)).build()
        );
        ensureGreen(indexName);

        var shardId = new ShardId(resolveIndex(indexName), 0);
        var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        var shardCommitsContainer = getShardCommitsContainerForCurrentPrimaryTerm(indexName, indexNode, 0);

        var openPITs = new ArrayList<Tuple<AtomicReference<BytesReference>, Integer>>();
        var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        int numberOfIndexedDocs = 0;
        for (int i = 0; i < 10; i++) {
            numberOfIndexedDocs += indexDocsAndFlush(indexName);

            // We have to wait until the search shard has received the new commit notification
            // for the upload to ensure that we get open the PIT against the uploaded commit.
            var latestUploadedBCC = commitService.getLatestUploadedBcc(shardId);
            assertThat(latestUploadedBCC, is(notNullValue()));
            var latestUploadedBCCPTG = latestUploadedBCC.primaryTermAndGeneration();
            var uploadedBCCRefreshedListener = new SubscribableListener<Long>();
            searchEngine.addPrimaryTermAndGenerationListener(
                latestUploadedBCCPTG.primaryTerm(),
                latestUploadedBCCPTG.generation(),
                uploadedBCCRefreshedListener
            );
            safeAwait(uploadedBCCRefreshedListener);

            // Open a PIT against each commit so we have to retain all of them
            var openPITResponse = client(firstSearchNode).execute(
                TransportOpenPointInTimeAction.TYPE,
                new OpenPointInTimeRequest(indexName).keepAlive(TimeValue.timeValueHours(1)).allowPartialSearchResults(false)
            ).actionGet();
            openPITs.add(new Tuple<>(new AtomicReference<>(openPITResponse.getPointInTimeId()), numberOfIndexedDocs));
            assertThat(openPITResponse.getFailedShards(), is(equalTo(0)));
            if (i % 2 == 0) {
                forceMerge(true);
            }
        }

        for (var openPit : openPITs) {
            logger.debug(
                "Opened PIT with id: [{}]",
                new PointInTimeBuilder(openPit.v1().get()).getSearchContextId(this.writableRegistry()).toString().replace("},", "\n")
            );
        }

        // Run a force merge so only the open PITs are retaining the previous commits
        var bccBlobsRetainedByPITs = listBccBlobNames(shardCommitsContainer);
        forceMerge(true);

        // run searches and check number of docs
        for (var openPit : openPITs) {
            assertNoFailuresAndResponse(
                prepareSearch().setSearchType(SearchType.QUERY_THEN_FETCH)
                    .setPointInTime(new PointInTimeBuilder(openPit.v1().get()).setKeepAlive(TimeValue.timeValueMinutes(1))),
                resp -> {
                    assertHitCount(resp, openPit.v2());
                }
            );
        }

        var newSearchNode = startSearchNode(searchNodeSettings);

        var newCommitNotificationReceivedLatch = new CountDownLatch(1);
        MockTransportService.getInstance(newSearchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                newCommitNotificationReceivedLatch.countDown();
                handler.messageReceived(request, channel, task);
            });
        var retainedBccBlobsBeforeUnpromotableShardMoved = listBccBlobNames(shardCommitsContainer);

        var delayShardStartedMessages = new AtomicBoolean(true);
        var delayedShardStartedMessages = new ConcurrentLinkedQueue<CheckedRunnable<Exception>>();
        var shardStartedSentFromNewSearchNode = new CountDownLatch(1);
        MockTransportService.getInstance(indexNode)
            .addRequestHandlingBehavior(SHARD_STARTED_ACTION_NAME, (handler, request, channel, task) -> {
                shardStartedSentFromNewSearchNode.countDown();
                if (delayShardStartedMessages.get()) {
                    delayedShardStartedMessages.add(() -> handler.messageReceived(request, channel, task));
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });

        updateIndexSettings(
            Settings.builder().put("index.routing.allocation.include._name", String.join(",", indexName, newSearchNode)),
            indexName
        );
        // We'll block the shard started message to ensure that the shard is still initializing while new commits arrive to the
        // new search node

        safeAwait(shardStartedSentFromNewSearchNode);

        // Wait until the new search node has received at least one new commit notification
        safeAwait(newCommitNotificationReceivedLatch);

        // The new search node should have responded back to the new commit notification
        // (and at this point it'll be just using the latest commit), but since it's still initializing
        // the response would be ignored
        assertThat(listBccBlobNames(shardCommitsContainer), is(equalTo(retainedBccBlobsBeforeUnpromotableShardMoved)));

        // The default waitForActiveShards would wait until the relocating search shard has finished, we don't need to wait for that.
        indexDocs(indexName, randomIntBetween(10, 20), bulkRequest -> bulkRequest.setWaitForActiveShards(ActiveShardCount.NONE));
        var flushResponse = indicesAdmin().prepareFlush(indexName).get();
        assertNoFailures(flushResponse);
        // Up until now we're retaining all commits by the open PITs + the force merged commit and the newly flushed commit

        var bccBlobsAfterFlushWhileSearchShardIsRecovering = listBccBlobNames(shardCommitsContainer);

        assertThat(bccBlobsAfterFlushWhileSearchShardIsRecovering.containsAll(retainedBccBlobsBeforeUnpromotableShardMoved), is(true));
        assertThat(bccBlobsAfterFlushWhileSearchShardIsRecovering, hasSize(retainedBccBlobsBeforeUnpromotableShardMoved.size() + 1));

        // At this point we should be retaining all commits since the unpromotable shard is still recovering,
        // and we'll be holding all commits in that case until the initialization finishes
        var forceMergeResponse = indicesAdmin().prepareForceMerge(indexName).setMaxNumSegments(1).get();
        assertNoFailures(forceMergeResponse);

        var bccBlobsAfterSecondForceMerge = listBccBlobNames(shardCommitsContainer);

        assertThat(bccBlobsAfterSecondForceMerge.containsAll(bccBlobsAfterFlushWhileSearchShardIsRecovering), is(true));

        var latestUploadedBcc = commitService.getLatestUploadedBcc(shardId);
        assertThat(latestUploadedBcc, is(notNullValue()));
        var latestUploadedBlob = BccBlob.blobNameFromGeneration(latestUploadedBcc.primaryTermAndGeneration().generation());

        PITRetentionTestScenarios testScenario = randomFrom(PITRetentionTestScenarios.values());
        logger.info("Using PITRetentionTestScenario: " + testScenario);
        switch (testScenario) {
            case SUCCESSFUL_RELOCATION -> {
                // Do nothing
            }
            case FAIL_SOURCE -> failSearchShard(indexName, firstSearchNode);
            case FAIL_TARGET -> {
                // We want to abort the relocation, hence we revert the allocation filter to only include the first search node
                updateIndexSettings(
                    Settings.builder().put("index.routing.allocation.include._name", String.join(",", indexName, firstSearchNode)),
                    indexName
                );
                failSearchShard(indexName, newSearchNode);
            }
            case STOP_SOURCE_NODE -> internalCluster().stopNode(firstSearchNode);
            case STOP_TARGET_NODE -> internalCluster().stopNode(newSearchNode);
            default -> throw new IllegalStateException("Unexpected value: " + testScenario);
        }

        delayShardStartedMessages.set(false);
        // If the shard was marked as failed this will be ignored
        CheckedRunnable<Exception> startedShardMessage;
        while ((startedShardMessage = delayedShardStartedMessages.poll()) != null) {
            startedShardMessage.run();
        }
        ensureGreen(indexName);

        // Prevent a race between the above `ensureGreen` and the PIT re-queries below (which capture the up-to-date PIT ids). While the
        // source node is still alive, `ensureGreen` does not guarantee it has stopped serving its PIT contexts for this shard: on a
        // successful relocation it marks them as relocating asynchronously, and on a source failure it frees them asynchronously when it
        // applies the shard-removed cluster state (`failSearchShard` only waits for the master to record the failure). If a PIT re-query
        // runs before that, it is still served by `firstSearchNode`, so the PIT id we keep stays pinned to it and the later closePITs
        // never reaches the copy on `newSearchNode`, leaking the BCCs it pins. For FAIL_SOURCE the freed contexts leave the active set, so
        // `allMatch(isRelocating)` holds once the set is empty. STOP_SOURCE_NODE needs no such wait: once the node has left, the PIT is
        // retryable and the coordinator transparently re-routes (and re-encodes) it to `newSearchNode`.
        if (testScenario == PITRetentionTestScenarios.SUCCESSFUL_RELOCATION || testScenario == PITRetentionTestScenarios.FAIL_SOURCE) {
            var sourceSearchService = internalCluster().getInstance(SearchService.class, firstSearchNode);
            assertBusy(
                () -> assertTrue(sourceSearchService.getActivePITContexts(shardId).stream().allMatch(PitReaderContext::isRelocating))
            );
        }

        // in case of a successful relocation and when source node fails or is stopped, we should be able to continue PIT searches
        // and verify number of docs retrievable. This will also potentially update the PIT ids to their new location, which is
        // important
        // to capture for cleanup later
        for (var openPit : openPITs) {
            assertNoFailuresAndResponse(
                prepareSearch().setSearchType(SearchType.QUERY_THEN_FETCH)
                    .setPointInTime(new PointInTimeBuilder(openPit.v1().get()).setKeepAlive(TimeValue.timeValueMinutes(1))),
                resp -> {
                    assertHitCount(resp, openPit.v2());
                    openPit.v1().set(resp.pointInTimeId());
                }
            );
        }

        final var lastSeenBccBlobs = new AtomicReference<Set<String>>();
        try {
            assertBusy(() -> {
                lastSeenBccBlobs.set(listBccBlobNames(shardCommitsContainer));
                assertTrue(lastSeenBccBlobs.get().containsAll(bccBlobsRetainedByPITs));
            });
        } catch (AssertionError e) {
            logger.info(
                "Expected surviving BCC blobs = {}, BCC blobs after search node relocation = {}",
                bccBlobsRetainedByPITs,
                lastSeenBccBlobs.get()
            );
            throw e;
        }

        // wait for the reaper process to clean up expired PITs on the source node
        if (testScenario == PITRetentionTestScenarios.SUCCESSFUL_RELOCATION || testScenario == PITRetentionTestScenarios.FAIL_SOURCE) {
            SearchService searchService = internalCluster().getInstance(SearchService.class, firstSearchNode);
            assertBusy(() -> assertEquals(0, searchService.getActivePITContexts()));
        }

        logger.info("Closing PITs");
        closePITs(openPITs);

        // Final convergence: once the PITs are closed, every commit except the latest uploaded one should be deleted. The newest BCCs
        // created while the target search shard was still recovering (e.g. the flush and force-merge above) are not pinned by any PIT, but
        // the target pessimistically registered them for its recovery under its node id. Those registrations are only released once the
        // target, now started, replies to a "new commit notification". Rather than waiting for the periodic shard inactivity monitor to
        // emit that notification, we drive the monitor's poll directly on the indexing node on every assertBusy iteration.
        logBlobRetention("before the final convergence check", commitService, shardId, shardCommitsContainer);
        try {
            assertBusy(() -> {
                commitService.updateCommitUseTrackingForInactiveShards(() -> Long.MAX_VALUE);
                assertThat(listBccBlobNames(shardCommitsContainer), is(equalTo(Set.of(latestUploadedBlob))));
            }, 30, TimeUnit.SECONDS);
        } catch (AssertionError e) {
            logBlobRetention("after the final convergence check failed", commitService, shardId, shardCommitsContainer);
            throw e;
        }
    }

    /**
     * Logs what keeps every BCC blob of the shard alive: the index node's view of each blob (ref count, local commits and readers,
     * search nodes, dependent blobs) and, for every node still hosting a copy, the shard's routing entry and the BCCs its search
     * engine reports as in use, broken down by reader.
     */
    private void logBlobRetention(String when, StatelessCommitService commitService, ShardId shardId, BlobContainer shardCommitsContainer) {
        try {
            final var report = new StringBuilder();
            report.append("BCC blobs in the object store: ").append(new TreeSet<>(listBccBlobNames(shardCommitsContainer)));
            report.append("\nindex node view: ").append(commitService.describeBlobRetention(shardId));
            for (String node : internalCluster().getNodeNames()) {
                var indexService = internalCluster().getInstance(IndicesService.class, node).indexService(shardId.getIndex());
                if (indexService != null && indexService.hasShard(shardId.id())) {
                    var shard = indexService.getShard(shardId.id());
                    var engine = shard.getEngineOrNull();
                    report.append("\nnode [")
                        .append(node)
                        .append("] routing [")
                        .append(shard.routingEntry())
                        .append("] state [")
                        .append(shard.state())
                        .append("] ")
                        .append(
                            engine instanceof SearchEngine searchEngine
                                ? "search engine in use: " + searchEngine.describeAcquiredPrimaryTermAndGenerations()
                                : "engine: " + (engine == null ? null : engine.getClass().getSimpleName())
                        );
                }
            }
            logger.info("BCC retention report {}:\n{}", when, report);
        } catch (Exception e) {
            logger.warn("failed to build the BCC retention report " + when, e);
        }
    }

    private static void failSearchShard(String indexName, String searchNode) {
        var indicesService = internalCluster().getInstance(IndicesService.class, searchNode);
        var indexShard = indicesService.indexService(resolveIndex(indexName)).getShard(0);
        ShardStateAction shardStateAction = internalCluster().getInstance(ShardStateAction.class, searchNode);
        ShardRouting shardRouting = indexShard.routingEntry();
        assertThat("Unexpected shard role", shardRouting.role(), equalTo(ShardRouting.Role.SEARCH_ONLY));
        PlainActionFuture<Void> listener = new PlainActionFuture<>();
        shardStateAction.remoteShardFailed(
            indexShard.shardId(),
            shardRouting.allocationId().getId(),
            indexShard.getOperationPrimaryTerm(),
            true,
            "broken",
            new Exception("boom remote"),
            listener
        );
        listener.actionGet();
    }

    private static void closePITs(List<Tuple<AtomicReference<BytesReference>, Integer>> openPITs) throws Exception {
        for (var pitInfo : openPITs) {
            var closePITRequest = new ClosePointInTimeRequest(pitInfo.v1().get());
            var closePITResponse = client().execute(TransportClosePointInTimeAction.TYPE, closePITRequest).get();
            assertThat("PIT ID is correct and PIT was freed", closePITResponse.isSucceeded(), equalTo(true));
        }
    }

    enum PITRetentionTestScenarios {
        SUCCESSFUL_RELOCATION,
        FAIL_SOURCE,
        FAIL_TARGET,
        STOP_TARGET_NODE,
        STOP_SOURCE_NODE,
        // TODO: inject failures into the unpromotable relocation hand-off
    }

    private int indexDocsAndFlush(String indexName) {
        int numDocsBeforeOpenScroll = randomIntBetween(10, 20);
        indexDocs(indexName, numDocsBeforeOpenScroll);
        flush(indexName);
        return numDocsBeforeOpenScroll;
    }

    private static void assertTranslogBlobsExist(
        Set<TranslogReplicator.BlobTranslogFile> shouldExist,
        ObjectStoreService objectStoreService
    ) throws IOException {
        for (TranslogReplicator.BlobTranslogFile translogFile : shouldExist) {
            assertTrue(objectStoreService.getTranslogBlobContainer().blobExists(operationPurpose, translogFile.blobName()));
        }
    }

    private static void assertTranslogBlobsDoNotExist(
        Set<TranslogReplicator.BlobTranslogFile> doNotExist,
        ObjectStoreService objectStoreService
    ) throws IOException {
        for (TranslogReplicator.BlobTranslogFile translogFile : doNotExist) {
            assertFalse(objectStoreService.getTranslogBlobContainer().blobExists(operationPurpose, translogFile.blobName()));
        }
    }
}
