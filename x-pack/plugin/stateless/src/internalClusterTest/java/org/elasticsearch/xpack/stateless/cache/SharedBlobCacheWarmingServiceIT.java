/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.UnsafePlainActionFuture;
import org.elasticsearch.blobcache.BlobCacheMetrics;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.cluster.action.shard.FailedShardEntry;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.allocation.decider.EnableAllocationDecider;
import org.elasticsearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.MergePolicyConfig;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.PluggableDirectoryMetricsHolder;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.CancelRecoveriesAction;
import org.elasticsearch.indices.recovery.RecoveryCancelledException;
import org.elasticsearch.indices.recovery.ShardRecoveryCancellation;
import org.elasticsearch.indices.recovery.StatelessUnpromotableRelocationAction;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.snapshots.mockstore.MockRepository;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.InternalSettingsPlugin;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.TestTransportChannel;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportSettings;
import org.elasticsearch.xpack.shutdown.PutShutdownNodeAction;
import org.elasticsearch.xpack.shutdown.ShutdownPlugin;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationRequest;
import org.elasticsearch.xpack.stateless.action.TransportGetVirtualBatchedCompoundCommitChunkAction;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeout.TimeoutContext;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.Type;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.HollowShardsService;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.engine.HollowIndexEngine;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;
import org.elasticsearch.xpack.stateless.engine.SearchEngine;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryMetrics;
import org.elasticsearch.xpack.stateless.lucene.FileCacheKey;
import org.elasticsearch.xpack.stateless.lucene.IndexBlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.recovery.TransportRegisterCommitForRecoveryAction;
import org.elasticsearch.xpack.stateless.recovery.metering.StatelessPrimaryRelocationMetricsCollector.PrewarmWaitOutcome;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.groupingBy;
import static org.elasticsearch.blobcache.shared.SharedBytes.PAGE_SIZE;
import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_INTERVAL_SETTING;
import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING;
import static org.elasticsearch.cluster.coordination.LeaderChecker.LEADER_CHECK_INTERVAL_SETTING;
import static org.elasticsearch.cluster.coordination.LeaderChecker.LEADER_CHECK_RETRY_COUNT_SETTING;
import static org.elasticsearch.discovery.PeerFinder.DISCOVERY_FIND_PEERS_INTERVAL_SETTING;
import static org.elasticsearch.index.engine.ThreadPoolMergeScheduler.USE_THREAD_POOL_MERGE_SCHEDULER_SETTING;
import static org.elasticsearch.test.MockLog.assertThatLogger;
import static org.elasticsearch.test.MockLog.awaitLogger;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT;
import static org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReaderService.TRANSPORT_BLOB_READER_CHUNK_SIZE_SETTING;
import static org.elasticsearch.xpack.stateless.commits.HollowShardsService.SETTING_HOLLOW_INGESTION_TTL;
import static org.elasticsearch.xpack.stateless.commits.HollowShardsService.STATELESS_HOLLOW_INDEX_SHARDS_ENABLED;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.STATELESS_COMMIT_USE_INTERNAL_FILES_REPLICATED_CONTENT;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreTestUtils.getObjectStoreMockRepository;
import static org.elasticsearch.xpack.stateless.recovery.StatelessPrimaryRelocationSourceService.PREWARM_WAIT_TIMEOUT_SETTING;
import static org.elasticsearch.xpack.stateless.recovery.StatelessPrimaryRelocationSourceService.TRANSFER_HOLLOW_COMMIT_METADATA_SETTING;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationAction.ID_LOOKUP_RECENCY_THRESHOLD_SETTING;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationHandoffAction.PRIMARY_CONTEXT_HANDOFF_ACTION_NAME;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationPrewarmAction.PREWARM_RELOCATION_ACTION_NAME;
import static org.elasticsearch.xpack.stateless.recovery.metering.StatelessPrimaryRelocationMetricsCollector.PREWARM_WAIT_OUTCOME_ATTRIBUTE_KEY;
import static org.elasticsearch.xpack.stateless.recovery.metering.StatelessPrimaryRelocationMetricsCollector.RELOCATION_SOURCE_PREWARM_WAIT_TIME_METRIC_IN_SECONDS;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class SharedBlobCacheWarmingServiceIT extends AbstractStatelessPluginIntegTestCase {

    private static final ByteSizeValue REGION_SIZE = ByteSizeValue.ofBytes(4L * PAGE_SIZE);
    private static final ByteSizeValue CACHE_SIZE = ByteSizeValue.ofMb(8);

    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
            .put(USE_THREAD_POOL_MERGE_SCHEDULER_SETTING.getKey(), true);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(TestStatelessPlugin.class);
        plugins.add(TestTelemetryPlugin.class);
        plugins.add(MockRepository.Plugin.class);
        plugins.add(InternalSettingsPlugin.class);
        plugins.add(ShutdownPlugin.class);
        plugins.add(TestTelemetryPlugin.class);
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    public void testCacheIsWarmedOnCommitUpload() throws IOException {
        startMasterOnlyNode();

        var cacheSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(256))
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(256))
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        var indexNodeA = startIndexNode(cacheSettings);

        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
            )
        );
        ensureGreen(indexName);

        IndexShard indexShard = findIndexShard(indexName);
        IndexEngine shardEngine = getShardEngine(indexShard, IndexEngine.class);
        final long generationToBlock = shardEngine.getCurrentGeneration() + 1;
        final var mockRepository = getObjectStoreMockRepository(getObjectStoreService(indexNodeA));
        final var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNodeA);
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        commitService.addConsumerForNewUploadedBcc(indexShard.shardId(), bccInfo -> {
            if (bccInfo.uploadedBcc().primaryTermAndGeneration().generation() == generationToBlock) {
                logger.info("--> block object store repository");
                // set exception filename pattern FIRST, before toggling IO exceptions for the repo
                mockRepository.setRandomIOExceptionPattern(".*" + BccBlob.blobNameFromGeneration(generationToBlock) + ".*");
                mockRepository.setRandomControlIOExceptionRate(1.0);
                mockRepository.setRandomDataFileIOExceptionRate(1.0);
                mockRepository.setMaximumNumberOfFailures(Long.MAX_VALUE);
                future.onResponse(null);
            }
        });

        indexDocs(indexName, 10);
        flush(indexName);
        future.actionGet();

        // Forces a read from the cache in case the refresh read occurred before the files were marked as uploaded
        assertThat(indexShard.store().readLastCommittedSegmentsInfo().getGeneration(), equalTo(generationToBlock));
    }

    @TestLogging(value = "org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService:DEBUG", reason = "verify debug output")
    public void testCacheIsWarmedBeforeIndexingShardRelocation_AfterHandoff() {
        startMasterOnlyNode();

        var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(
                StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(),
                ByteSizeValue.ofBytes((long) (REGION_SIZE.getBytes() * 0.06d)).getStringRep()
            )
            .put(StatelessCommitService.STATELESS_COMMIT_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), randomBoolean())
            // Disable hollow shards as we don't prewarm cache during relocation for to-be-hollowed shards
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            .build();
        var indexNodeA = startIndexNode(nodeSettings);
        var indexNodeB = startIndexNode(nodeSettings);
        ensureStableCluster(3);

        // Pin the shard to indexNodeA to make sure no rebalances happen
        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
                    .put("index.routing.allocation.exclude._name", indexNodeB)
            )
        );

        indexDocs(indexName, randomIntBetween(100, 10000));
        refresh(indexName);

        // Force the indexing-recovery warming on indexNodeB to block until warming completes, so the recovery thread
        // cannot race a concurrent fill against the warming task and trip the test's post-warming object-store ban.
        getSharedBlobCacheWarmingService(indexNodeB).setAwaitWarmingForIndexingRecovery(true);

        // wait for INDEXING_EARLY and INDEXING to be completed before blocking access to the latest BCC.
        final var waitForWarmingsCompleted = new CountDownLatch(1);
        final long generationToBlock = findIndexShard(indexName).commitStats().getGeneration();
        try (var refs = new RefCountingListener(ActionListener.runAfter(ActionListener.running(() -> {
            logger.info("--> fail object store repository after warming");
            var mockRepository = getObjectStoreMockRepository(getObjectStoreService(indexNodeB));
            var transportService = MockTransportService.getInstance(indexNodeB);
            // set exception filename pattern FIRST, before toggling IO exceptions for the repo
            mockRepository.setRandomIOExceptionPattern(".*" + BccBlob.blobNameFromGeneration(generationToBlock) + ".*");
            mockRepository.setRandomControlIOExceptionRate(1.0);
            mockRepository.setRandomDataFileIOExceptionRate(1.0);
            mockRepository.setMaximumNumberOfFailures(Long.MAX_VALUE);
            transportService.addSendBehavior((connection, requestId, action, request, options) -> {
                if (action.equals(TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]")) {
                    assert false : "should not have sent a request for VBCC data to the indexing node but sent request " + request;
                }
                connection.sendRequest(requestId, action, request, options);
            });
        }), waitForWarmingsCompleted::countDown))) {
            runOnWarmingComplete(indexNodeB, Type.INDEXING_EARLY, refs.acquire().map(ignored -> null));
            runOnWarmingComplete(indexNodeB, Type.INDEXING, refs.acquire().map(ignored -> null));
        }

        final MockLog.LoggingExpectation[] loggingExpectations = new MockLog.LoggingExpectation[] {
            expectCacheWarmingCompleteEvent(Type.INDEXING_EARLY),
            expectCacheWarmingCompleteEvent(Type.INDEXING) };
        assertThatLogger(() -> {
            // Lift the exclusion so the shard can move to indexNodeB once the shutdown handoff triggers relocation.
            updateIndexSettings(Settings.builder().putNull("index.routing.allocation.exclude._name"), indexName);
            var shutdownNodeId = client().admin()
                .cluster()
                .prepareState(TEST_REQUEST_TIMEOUT)
                .get()
                .getState()
                .nodes()
                .resolveNode(indexNodeA)
                .getId();
            assertAcked(
                client().execute(
                    PutShutdownNodeAction.INSTANCE,
                    new PutShutdownNodeAction.Request(
                        TEST_REQUEST_TIMEOUT,
                        TEST_REQUEST_TIMEOUT,
                        shutdownNodeId,
                        SingleNodeShutdownMetadata.Type.SIGTERM,
                        "Shutdown for cache warming test",
                        null,
                        null,
                        TimeValue.timeValueMinutes(randomIntBetween(1, 5))
                    )
                )
            );
            ensureGreen(indexName);
            assertThat(findIndexShard(resolveIndex(indexName), 0).routingEntry().currentNodeId(), equalTo(getNodeId(indexNodeB)));
            safeAwait(waitForWarmingsCompleted);
        }, SharedBlobCacheWarmingService.class, loggingExpectations);
    }

    @TestLogging(value = "org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService:DEBUG", reason = "verify debug output")
    public void testCacheIsWarmedBeforeIndexingShardRelocation_Initial() {
        startMasterOnlyNode();

        final var cacheSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(
                StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(),
                ByteSizeValue.ofBytes((long) (REGION_SIZE.getBytes() * 0.06d)).getStringRep()
            )
            .put(StatelessCommitService.STATELESS_COMMIT_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), randomBoolean())
            // Disable hollow shards as we don't prewarm cache during relocation for to-be-hollowed shards
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            .build();
        final var nodeSettings = Settings.builder().put(cacheSettings).build();
        var indexNodeA = startIndexNode(nodeSettings);

        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
            )
        );

        indexDocs(indexName, randomIntBetween(100, 10000));
        flushAndRefresh(indexName);

        var indexNodeB = startIndexNode(nodeSettings);
        ensureStableCluster(3);

        // Block on handling of primary-context-handoff until pre-warming is complete.
        // Ensure we normally pre-warm before relocation starts recovery.
        final var targetHasCompletedInitialPreWarming = new CountDownLatch(1);
        final var transportService = MockTransportService.getInstance(indexNodeA);
        transportService.addSendBehavior(
            (Transport.Connection connection, long requestId, String action, TransportRequest request, TransportRequestOptions options) -> {
                connection.sendRequest(requestId, action, request, options);
                if (PREWARM_RELOCATION_ACTION_NAME.equals(action)) {
                    safeAwait(targetHasCompletedInitialPreWarming);
                }
            }
        );

        PlainActionFuture<CompletedWarmingDetails> earlyWarmingIsComplete = new PlainActionFuture<>();
        runOnWarmingComplete(indexNodeB, Type.INDEXING_EARLY, earlyWarmingIsComplete);
        final MockLog.LoggingExpectation[] loggingExpectations = new MockLog.LoggingExpectation[] {
            expectCacheWarmingCompleteEvent(Type.INDEXING_EARLY),
            expectCacheWarmingCompleteEvent(Type.INDEXING) };
        assertThatLogger(() -> {
            var shutdownNodeId = client().admin()
                .cluster()
                .prepareState(TEST_REQUEST_TIMEOUT)
                .get()
                .getState()
                .nodes()
                .resolveNode(indexNodeA)
                .getId();
            assertAcked(
                client().execute(
                    PutShutdownNodeAction.INSTANCE,
                    new PutShutdownNodeAction.Request(
                        TEST_REQUEST_TIMEOUT,
                        TEST_REQUEST_TIMEOUT,
                        shutdownNodeId,
                        SingleNodeShutdownMetadata.Type.SIGTERM,
                        "Shutdown for cache warming test",
                        null,
                        null,
                        TimeValue.timeValueMinutes(randomIntBetween(1, 5))
                    )
                )
            );

            CompletedWarmingDetails earlyWarmingDetails = safeGet(earlyWarmingIsComplete);
            logger.info("Early-warmed to generation {}, unblocking primary handoff action", earlyWarmingDetails.commit().generation());
            // block access to objects from the generation we warmed before post-handoff pre-warming starts
            blockAccessToGenerationBeforePostHandoffPreWarmingStarts(indexNodeB, earlyWarmingDetails.commit().generation());
            // unblock start-relocation action
            targetHasCompletedInitialPreWarming.countDown();

            // Now the relocation should complete successfully
            ensureGreen(indexName);
            assertThat(findIndexShard(resolveIndex(indexName), 0).routingEntry().currentNodeId(), equalTo(getNodeId(indexNodeB)));
        }, SharedBlobCacheWarmingService.class, loggingExpectations);
    }

    @TestLogging(value = "org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService:DEBUG", reason = "verify debug output")
    public void testCacheIsWarmedDuringMerge() {
        var cacheSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .build();
        String indexNode = startMasterAndIndexNode(cacheSettings);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());

        int segments = randomIntBetween(2, (int) MergePolicyConfig.DEFAULT_SEGMENTS_PER_TIER - 1);
        for (int i = 0; i < segments; ++i) {
            indexDocs(indexName, randomIntBetween(100, 1000));
            flush(indexName);
        }

        long generation = client().admin().indices().prepareStats(indexName).setFlush(true).get().getShards()[0].getCommitStats()
            .getGeneration();

        internalCluster().getInstances(StatelessPlugin.SharedBlobCacheServiceSupplier.class)
            .forEach(sharedBlobCacheServiceSupplier -> sharedBlobCacheServiceSupplier.get().forceEvict(entry -> true));

        PlainActionFuture<Void> warmingFuture = new PlainActionFuture<>();

        final var warmingService = getSharedBlobCacheWarmingService(indexNode);
        final var mockRepository = getObjectStoreMockRepository(getObjectStoreService(indexNode));
        warmingService.addMergeWarmingCompletedListener(new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {
                warmingFuture.onResponse(null);
                logger.info("--> fail object store repository after warming");
                // set exception filename pattern FIRST, before toggling IO exceptions for the repo
                long generationToBlock = randomLongBetween(2, generation);
                mockRepository.setRandomIOExceptionPattern(".*" + BccBlob.blobNameFromGeneration(generationToBlock) + ".*");
                mockRepository.setRandomControlIOExceptionRate(1.0);
                mockRepository.setRandomDataFileIOExceptionRate(1.0);
                mockRepository.setMaximumNumberOfFailures(Long.MAX_VALUE);
            }

            @Override
            public void onFailure(Exception e) {
                warmingFuture.onFailure(e);
            }
        });

        awaitLogger(
            () -> client().admin().indices().prepareForceMerge(indexName).setMaxNumSegments(1).get(),
            SharedBlobCacheWarmingService.class,
            expectCacheWarmingCompleteEvent(Type.INDEXING_MERGE)
        );

        safeGet(warmingFuture);
    }

    @TestLogging(value = "org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService:DEBUG", reason = "verify debug output")
    public void testCacheIsWarmedBeforeIndexingShardRecovery() {
        startMasterOnlyNode();

        var cacheSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .build();
        var indexNode = startIndexNode(cacheSettings);

        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
            )
        );

        for (int i = 0; i < randomIntBetween(2, 10); i++) {
            indexDocs(indexName, randomIntBetween(100, 1000));
            flushAndRefresh(indexName);
        }

        ensureStableCluster(2);

        failObjectStoreAndFetchFromIndexingNodeAfterPrewarming(indexName, indexNode, Type.INDEXING);

        assertThatLogger(() -> {
            try {
                internalCluster().restartNode(indexNode);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            ensureGreen(indexName);
            assertThat(findIndexShard(resolveIndex(indexName), 0).routingEntry().currentNodeId(), equalTo(getNodeId(indexNode)));
        },
            SharedBlobCacheWarmingService.class,
            // no "indexing early" warming here because it's a recovery not a relocation
            expectCacheWarmingCompleteEvent(Type.INDEXING)
        );
    }

    public void testCacheIsWarmedBeforeSearchShardRecovery() {
        startMasterOnlyNode();

        var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), randomIntBetween(1, 10))
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        startIndexNode(nodeSettings);

        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);
        ensureStableCluster(4);

        // Pin the search shard to searchNodeA so nothing relocates it to searchNodeB
        // before we install the warming-completed listener on B in phase B. The exclusion is flipped from B to A
        // at the start of phase B to drive the relocation under test.
        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
                    .put("index.routing.allocation.exclude._name", searchNodeB)
            )
        );

        long totalDocs = 0L;
        if (randomBoolean()) {
            int initialCommits = randomIntBetween(1, 3);
            for (int i = 0; i < initialCommits; i++) {
                int numDocs = randomIntBetween(1, 1_000);
                indexDocs(indexName, numDocs);
                flush(indexName);
                totalDocs += numDocs;
            }
        }

        final int iters = randomIntBetween(1, 5);
        for (int i = 0; i < iters; i++) {
            int numDocs = randomIntBetween(1, 1_000);
            indexDocs(indexName, numDocs);
            refresh(indexName);
            totalDocs += numDocs;
        }

        ensureGreen(indexName);

        // Force the search-recovery warming on searchNodeA to await completion. Without this,
        // warmCacheForSearchShardRecovery is fire-and-forget on the new-shard-copy path (searchRecoveryTimeout
        // returns skip()), letting concurrent reads claim cache gaps that warming then skips and the post-warming
        // ban then trips. See ObservableSharedBlobCacheWarmingService Javadoc for the wrapper semantics.
        getSharedBlobCacheWarmingService(searchNodeA).setAwaitWarmingForSearchRecovery(true);
        // Verify that we performed pre-warming and don't need to hit the object store on searches
        failObjectStoreAndFetchFromIndexingNodeAfterPrewarming(indexName, searchNodeA, Type.SEARCH);

        setReplicaCount(1, indexName);
        ensureGreen(indexName);
        assertHitCount(prepareSearch(indexName).setSize(0), totalDocs);

        stopFailingObjectStore(searchNodeA);
        disableTransportBlocking(searchNodeA);
        ensureSearchHits(indexName, totalDocs);

        // Same await-warming rationale as above: ensure the warming-complete listener (which installs the object-store ban) fires
        // before the engine opens, so no reader can race the warming task for cache gaps.
        getSharedBlobCacheWarmingService(searchNodeB).setAwaitWarmingForSearchRecovery(true);
        // The cache also gets pre-warmed when a shard gets relocated to a new node
        failObjectStoreAndFetchFromIndexingNodeAfterPrewarming(indexName, searchNodeB, Type.SEARCH);
        // Flip the exclusion from searchNodeB to searchNodeA so the search shard relocates to searchNodeB.
        // Simpler than SIGTERM-driven shutdown and equivalent for the recovery path under test.
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA), indexName);
        ensureGreen(indexName);
        assertThat(findSearchShard(resolveIndex(indexName), 0).routingEntry().currentNodeId(), equalTo(getNodeId(searchNodeB)));
        assertHitCount(prepareSearch(indexName).setSize(0), totalDocs);

        stopFailingObjectStore(searchNodeB);
        disableTransportBlocking(searchNodeB);
        ensureSearchHits(indexName, totalDocs);
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService:DEBUG",
        reason = "the timeout extension is logged at DEBUG"
    )
    public void testSearchRecoveryWarmingTimeoutReevaluationWhenSourceStartsShuttingDown() throws Exception {
        final var relocationTimeoutSlice = TimeValue.timeValueMillis(200);
        final var gracePeriodCap = TimeValue.timeValueSeconds(4);
        // Bounds the accumulated timeout while the relocation source is not shutting down. Deliberately larger than the grace period cap
        // so that the shutdown deadline, not this budget, decides when the warming finally times out.
        final var totalTimeoutCap = TimeValue.timeValueSeconds(10);
        final int numberOfShards = randomIntBetween(1, 5);

        final var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            // the timeout race only exists on the internal replicated-files path, where recovery computes end targets to warm
            .put(STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            // Warm the whole of each compound commit, so recovery is really waiting on bytes coming off the object store rather than on
            // an empty warming run
            .put(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING.getKey(), 1.0d)
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), true)
            .put(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_SETTING.getKey(), relocationTimeoutSlice)
            // Purely to pace the test: a quarter share keeps each slice short enough that several re-evaluations fit inside the short
            // grace window below.
            .put(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_SOURCE_SHUTDOWN_SHARE_FACTOR_SETTING.getKey(), 0.25d)
            // well below the slice size, so a re-evaluated slice is always large enough to be worth rescheduling
            .put(
                SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING.getKey(),
                TimeValue.timeValueMillis(50)
            )
            .put(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_GRACE_PERIOD_CAP_SETTING.getKey(), gracePeriodCap)
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING.getKey(), totalTimeoutCap)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        startMasterAndIndexNode(nodeSettings);

        // A single search node to begin with, so every search copy has nowhere to go but sourceSearchNode.
        final var sourceSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(2);

        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numberOfShards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                    .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
            )
        );
        // Recovery reads the BCC headers through the cache, filling the first region of each blob, before warming.
        // Index enough docs per shard that each blob spans several regions, otherwise a small shard is fully cached by
        // that read and the warming that later times out reports zero bytes warmed.
        indexDocs(indexName, numberOfShards * randomIntBetween(500, 1_000));
        flushAndRefresh(indexName);
        ensureGreen(indexName);
        for (int i = 0; i < numberOfShards; i++) {
            assertThat(findSearchShard(resolveIndex(indexName), i).routingEntry().currentNodeId(), equalTo(getNodeId(sourceSearchNode)));
        }

        final var targetSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);

        final var warmingServiceOnTargetNode = getSharedBlobCacheWarmingService(targetSearchNode);
        warmingServiceOnTargetNode.holdSearchWarmingCompletion();
        try (var mockLog = MockLog.capture(SharedBlobCacheWarmingService.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "timeout extended while the relocation source is still healthy",
                    SharedBlobCacheWarmingService.class.getCanonicalName(),
                    Level.INFO,
                    "*cache warming timeout extended by ["
                        + relocationTimeoutSlice.getStringRep()
                        + "] (relocation source not shutting down, no cluster shutdown -> "
                        + "relocation source not shutting down, no cluster shutdown)*"
                )
            );
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "timeout extended after the relocation source started shutting down",
                    SharedBlobCacheWarmingService.class.getCanonicalName(),
                    Level.INFO,
                    "*cache warming timeout extended by*-> relocation source shutting down*"
                )
            );
            mockLog.addExpectation(
                new MockLog.PatternSeenEventExpectation(
                    "timed out under the shutdown plan, having warmed real bytes",
                    SharedBlobCacheWarmingService.class.getCanonicalName(),
                    Level.WARN,
                    ".*cache warming timed out after.*\\(relocation source shutting down.*"
                        + "bytes to warm \\[[1-9][^]]*\\], bytes warmed \\[[1-9][^]]*\\].*"
                )
            );

            updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceSearchNode), indexName);

            // Let the first slice expire and be re-evaluated at least once before anything changes in the cluster state. Counting
            // evaluations per shard matters here: several shards relocate at once, so a plain total above one would also be reached by
            // two shards each evaluated only once, and the shutdown below would then land before any slice had expired.
            assertBusy(() -> assertThat(evaluationsPerShard(warmingServiceOnTargetNode).values(), hasItem(greaterThan(1L))));
            for (var evaluation : warmingServiceOnTargetNode.searchRecoveryTimeoutEvaluations()) {
                assertThat(
                    evaluation.plan().timeoutContext(),
                    equalTo(TimeoutContext.RELOCATION_SOURCE_NOT_SHUTTING_DOWN_NO_CLUSTER_SHUTDOWN)
                );
                assertThat(evaluation.plan().timeout(), equalTo(relocationTimeoutSlice));
                // Each plan is computed for a shard that genuinely has data to pull from the object store.
                assertThat(evaluation.totalBytesToWarm(), greaterThan(0L));
            }

            // Only now does the source start shutting down, so a re-evaluation can only see it by re-reading the cluster state.
            markNodeForSigtermShutdown(sourceSearchNode);

            ensureGreen(indexName);
            mockLog.awaitAllExpectationsMatched();
        } finally {
            warmingServiceOnTargetNode.releaseSearchWarmingCompletion();
        }

        final String targetNodeId = getNodeId(targetSearchNode);
        for (int shardIndex = 0; shardIndex < numberOfShards; shardIndex++) {
            final String nodeId = findSearchShard(resolveIndex(indexName), shardIndex).routingEntry().currentNodeId();
            assertThat("shard " + shardIndex + " should have relocated to the target node", nodeId, equalTo(targetNodeId));
        }

        final var plansAfterShutdown = warmingServiceOnTargetNode.searchRecoveryTimeoutEvaluations()
            .stream()
            .filter(evaluation -> evaluation.plan().timeoutContext().description().startsWith("relocation source shutting down"))
            .toList();
        assertThat(
            "a re-evaluation must have picked up the shutdown registered after recovery had already started waiting",
            plansAfterShutdown,
            hasSize(greaterThan(0))
        );

        // Several shards do get re-evaluated repeatedly inside the window rather than being handed one slice and timing out.
        assertThat(evaluationsPerShard(warmingServiceOnTargetNode).values(), hasItem(greaterThan(2L)));
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService:DEBUG",
        reason = "the timeout extension is logged at DEBUG"
    )
    public void testSearchRecoveryWarmingTimeoutIsNotReevaluatedWhenDisabled() {
        final var relocationTimeoutSlice = TimeValue.timeValueMillis(200);
        final int numberOfShards = randomIntBetween(1, 3);

        final var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .put(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING.getKey(), 1.0d)
            .put(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_SETTING.getKey(), relocationTimeoutSlice)
            .put(SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING.getKey(), false)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        startMasterAndIndexNode(nodeSettings);

        // A single search node to begin with, so every search copy has nowhere to go but sourceSearchNode.
        final var sourceSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(2);

        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numberOfShards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                    .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
            )
        );
        indexDocs(indexName, randomIntBetween(100, 1_000));
        flushAndRefresh(indexName);
        ensureGreen(indexName);

        final var targetSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);

        final var warmingServiceOnTargetNode = getSharedBlobCacheWarmingService(targetSearchNode);
        warmingServiceOnTargetNode.holdSearchWarmingCompletion();
        try (var mockLog = MockLog.capture(SharedBlobCacheWarmingService.class)) {
            mockLog.addExpectation(
                new MockLog.PatternSeenEventExpectation(
                    "timed out after the initial slice",
                    SharedBlobCacheWarmingService.class.getCanonicalName(),
                    Level.WARN,
                    ".*cache warming timed out after \\[[^]]+\\] \\(relocation source not shutting down, no cluster shutdown\\).*"
                )
            );
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "timeout never extended",
                    SharedBlobCacheWarmingService.class.getCanonicalName(),
                    Level.INFO,
                    "*cache warming timeout extended*"
                )
            );

            updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceSearchNode), indexName);

            ensureGreen(indexName);
            mockLog.awaitAllExpectationsMatched();
        } finally {
            warmingServiceOnTargetNode.releaseSearchWarmingCompletion();
        }

        final String targetNodeId = getNodeId(targetSearchNode);
        for (int shardIndex = 0; shardIndex < numberOfShards; shardIndex++) {
            final String nodeId = findSearchShard(resolveIndex(indexName), shardIndex).routingEntry().currentNodeId();
            assertThat("shard " + shardIndex + " should have relocated to the target node", nodeId, equalTo(targetNodeId));
        }

        // Only the initial plan is computed for each recovering shard, expiry of its slice ends the wait without another calculation.
        final var evaluationsPerShard = evaluationsPerShard(warmingServiceOnTargetNode).values();
        assertThat(evaluationsPerShard, hasSize(greaterThan(0)));
        assertThat(evaluationsPerShard, everyItem(equalTo(1L)));
    }

    /// Search shards draining off a shutting-down node get their warming info from the source, and the share sizes each timeout.
    /// The shards are pinned to the source until after the shutdown is registered, so joining the target does not move them first.
    /// Incoming and outgoing recovery throttling is lifted so both shards relocate at once. Both recoveries wait at a barrier until
    /// both source responses have arrived before planning, keeping both copies on the source so each share is that shard's bytes over
    /// the sum of both. That fraction of the remaining grace beats the equal share (a quarter of a half) and the data volume (a few KB
    /// against a 4MB warming cache).
    public void testSearchRecoveryWarmingTimeoutUsesSourceShardWarmingInfo() throws Exception {
        final int numberOfShards = 2;
        final var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .put(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING.getKey(), 1.0d)
            .put(SearchRecoveryTimeoutCalculationService.SEARCH_OFFLINE_WARMING_SOURCE_WARMING_INFO_ENABLED_SETTING.getKey(), true)
            .put(SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_SOURCE_SHUTDOWN_SHARE_FACTOR_SETTING.getKey(), 0.25d)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .put(unthrottledIncomingRecoveryNodeSettings())
            .put(unthrottledOutgoingRecoveryNodeSettings())
            .build();
        final var indexNode = startMasterAndIndexNode(nodeSettings);
        final var sourceSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(2);

        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numberOfShards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                    .put("index.routing.allocation.include._name", indexNode + "," + sourceSearchNode)
                    .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
            )
        );
        indexDocs(indexName, numberOfShards * randomIntBetween(500, 1_000));
        flushAndRefresh(indexName);
        ensureGreen(indexName);

        final var targetSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);
        for (int shardIndex = 0; shardIndex < numberOfShards; shardIndex++) {
            assertThat(
                findSearchShard(resolveIndex(indexName), shardIndex).routingEntry().currentNodeId(),
                equalTo(getNodeId(sourceSearchNode))
            );
        }

        final var warmingServiceOnTargetNode = getSharedBlobCacheWarmingService(targetSearchNode);
        warmingServiceOnTargetNode.sourceWarmingInfoBarrier = new CountDownLatch(numberOfShards);
        markNodeForSigtermShutdown(sourceSearchNode);
        // The shutdown is registered, but the include filter still pins the shards. Lifting it is what starts the relocations.
        updateIndexSettings(Settings.builder().putNull("index.routing.allocation.include._name"), indexName);
        internalCluster().awaitNodeVacated(indexName, sourceSearchNode);
        ensureGreen(indexName);

        final var evaluations = warmingServiceOnTargetNode.searchRecoveryTimeoutEvaluations();
        assertThat(evaluations, hasSize(numberOfShards));
        long totalShardBytesToWarm = 0L;
        final List<Long> sourceBytesToWarmPerShard = new ArrayList<>(evaluations.size());
        for (var evaluation : evaluations) {
            final var warmingInfo = evaluation.sourceShardWarmingInfo();
            assertNotNull("no source shard warming info for " + evaluation.shardId(), warmingInfo);
            assertThat(warmingInfo.shardBytesToWarm(), greaterThan(0L));
            assertThat(warmingInfo.sourceBytesToWarm(), greaterThan(warmingInfo.shardBytesToWarm()));
            assertThat(evaluation.plan().timeoutContext(), equalTo(TimeoutContext.RELOCATION_SOURCE_SHUTTING_DOWN_WARM_AMOUNT));
            totalShardBytesToWarm += warmingInfo.shardBytesToWarm();
            sourceBytesToWarmPerShard.add(warmingInfo.sourceBytesToWarm());
        }
        assertThat(sourceBytesToWarmPerShard, everyItem(equalTo(totalShardBytesToWarm)));
    }

    /// How many times [SearchRecoveryTimeoutCalculationService#searchRecoveryTimeout] has been called for each shard recovering on a node.
    private static Map<ShardId, Long> evaluationsPerShard(ObservableSharedBlobCacheWarmingService warmingService) {
        return warmingService.searchRecoveryTimeoutEvaluations().stream().collect(groupingBy(TimeoutEvaluation::shardId, counting()));
    }

    private static void markNodeForSigtermShutdown(String nodeName) {
        assertAcked(
            client().execute(
                PutShutdownNodeAction.INSTANCE,
                new PutShutdownNodeAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    getNodeId(nodeName),
                    SingleNodeShutdownMetadata.Type.SIGTERM,
                    "shutdown for cache warming test",
                    null,
                    null,
                    TimeValue.timeValueMinutes(5)
                )
            )
        );
    }

    public void testCacheIsWarmedOnUnhollowing() throws Exception {
        startMasterOnlyNode();
        // We need to have a regionSize as small as possible to avoid blob store request to fully load the BCCs in a single region
        String regionSize = ByteSizeValue.ofBytes(PAGE_SIZE).getStringRep();
        var indexNodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize)
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), regionSize)
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), true)
            .put(STATELESS_COMMIT_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .put(SETTING_HOLLOW_INGESTION_TTL.getKey(), TimeValue.timeValueMillis(1))
            .build();
        String indexNodeA = startIndexNode(indexNodeSettings);

        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        ensureGreen(indexName);
        var index = resolveIndex(indexName);

        int numberOfSegments = randomIntBetween(1, 6);
        for (int i = 0; i < numberOfSegments; i++) {
            int docs = randomIntBetween(200, 300);
            indexDocs(indexName, docs);
            refresh(indexName);
        }
        flush(indexName);

        var hollowShardsServiceA = internalCluster().getInstance(HollowShardsService.class, indexNodeA);
        final var indexShardA = findIndexShard(index, 0);

        // Wait for the shard to become hollowable
        assertBusy(() -> assertThat(hollowShardsServiceA.isHollowableIndexShard(indexShardA), equalTo(true)));

        String indexNodeB = startIndexNode(indexNodeSettings);

        // Trigger recovery to hollow the shard.
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", indexNodeA), indexName);
        internalCluster().awaitNodeVacated(indexName, indexNodeA);
        ensureGreen(indexName);

        // Check that the shard is hollow
        final var indexShardB = findIndexShard(index, 0);
        var hollowShardsServiceB = internalCluster().getInstance(HollowShardsService.class, indexNodeB);
        hollowShardsServiceB.ensureHollowShard(indexShardB.shardId(), true);

        // Recovery of a hollow shard evicts the cache so we know that the cache is empty at this point.

        var plugin = getTelemetryPlugin(indexNodeB);
        plugin.resetMeter();

        // We need to ensure that the blob file ranges metadata, that will be used during the reset engine, contains the replicated
        // ranges as expected.
        var metadataContainsReplicatedRanges = new AtomicBoolean(false);
        getSharedBlobCacheWarmingService(indexNodeB).addBeforeWarmingStartsListener(warmingType -> {
            IndexBlobStoreCacheDirectory blobStoreCacheDirectory = IndexDirectory.unwrapDirectory(indexShardB.store().directory())
                .getBlobStoreCacheDirectory();

            metadataContainsReplicatedRanges.set(blobStoreCacheDirectory.metadataContainsReplicatedRanges());
        });

        // Block until warming completes so that the recovery thread's engine.refresh("unhollowing") cannot race
        // a concurrent cache fill against the warming tasks, which would leave the prewarmed bytes metric at zero.
        getSharedBlobCacheWarmingService(indexNodeB).setAwaitWarmingForIndexingRecovery(true);

        // Trigger unhollowing
        final int moreDocs = randomIntBetween(6, 10);
        logger.info("--> ingesting {} more docs to unhollow the shard", moreDocs);
        indexDocs(indexName, moreDocs);

        hollowShardsServiceB.ensureHollowShard(indexShardB.shardId(), false);

        assertThat(metadataContainsReplicatedRanges.get(), equalTo(true));
        assertBusy(() -> assertThat(getPrewarmedBytes(plugin, Type.UNHOLLOWING), greaterThan(0L)));
    }

    private static long getPrewarmedBytes(TestTelemetryPlugin plugin, Type prewarmingType) {
        List<Measurement> measurements = plugin.getLongCounterMeasurement(
            SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_PAGE_ALIGNED_BYTES_TOTAL_METRIC
        );
        Map<String, List<Long>> measurementsPerType = Measurement.groupMeasurementsByAttribute(
            measurements,
            attrs -> (String) attrs.get("prewarming_type"),
            Measurement::getLong
        );
        List<Long> measurementsAsLongs = measurementsPerType.get(prewarmingType.toString());
        assertThat(measurementsAsLongs.size(), equalTo(1));
        return measurementsAsLongs.getFirst();
    }

    /// Flushes the VBCC mid-warming so a range has to be re-driven from the object store, then blocks the object store before the engine
    /// opens: any range that warming reported done without it being resident fails the recovery. Regression test for search warming
    /// waiting on ranges claimed by another caller (the metadata read), see `awaitPendingFill` on `CacheFileRegion#populate`.
    public void testCacheIsWarmedBeforeSearchShardRecoveryWhenVBCCGetsUploaded() {
        // When true, the VBCC is released immediately after upload (pre-recentlyUploadedVbccs behaviour): the first chunk
        // request from the search node receives a ResourceAlreadyUploadedException and warming falls back to the object store.
        // When false, the default timeout keeps the VBCC alive so chunk requests succeed and warming can use the indexing node.
        final boolean immediateVbccRelease = randomBoolean();
        var nodeSettingsBuilder = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 10)
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(), "1g")
            // Match the VBCC transport chunk size with the pre-warm range so that each warming range is fetched with a single
            // transport request, reducing the interleaving window where a mid-range flush can surface RAUE on a sibling gap.
            .put(TRANSPORT_BLOB_READER_CHUNK_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(disableIndexingDiskAndMemoryControllersNodeSettings());
        if (immediateVbccRelease) {
            nodeSettingsBuilder.put(
                StatelessCommitService.STATELESS_UPLOAD_RELEASE_FILES_AFTER_NOTIFICATION_TIMEOUT.getKey(),
                TimeValue.ZERO
            );
        }
        var nodeSettings = nodeSettingsBuilder.build();
        final var indexNode = startMasterAndIndexNode(nodeSettings);

        var searchNode = startSearchNode(nodeSettings);
        ensureStableCluster(2);

        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
            )
        );
        ensureGreen(indexName);

        long totalDocs = 0L;
        if (randomBoolean()) {
            int initialCommits = randomIntBetween(1, 3);
            for (int i = 0; i < initialCommits; i++) {
                int numDocs = randomIntBetween(1, 1_000);
                indexDocs(indexName, numDocs);
                flush(indexName);
                totalDocs += numDocs;
            }
        }

        final int iters = randomIntBetween(1, 5);
        for (int i = 0; i < iters; i++) {
            int numDocs = randomIntBetween(1, 1_000);
            indexDocs(indexName, numDocs);
            refresh(indexName);
            totalDocs += numDocs;
        }

        var shardId = findIndexShard(indexName).shardId();
        var statelessCommitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        assertNotNull(statelessCommitService.getCurrentVirtualBcc(shardId));

        // Do not update latest uploaded info on new commit notifications so that the search node is unaware that the VBCC got uploaded
        // The MutableObjectStoreUploadTracker should be updated by the SwitchingCacheBlobReader when receiving the first
        // uploaded exception and that is how it will then retry from the object store.
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                NewCommitNotificationRequest notificationRequest = (NewCommitNotificationRequest) request;
                var routingTable = mock(IndexShardRoutingTable.class);
                when(routingTable.shardId()).thenReturn(shardId);
                NewCommitNotificationRequest alteredRequest = new NewCommitNotificationRequest(
                    routingTable,
                    notificationRequest.getCompoundCommit(),
                    notificationRequest.getBatchedCompoundCommitGeneration(),
                    null,
                    notificationRequest.getClusterStateVersion(),
                    notificationRequest.getNodeId()
                );
                handler.messageReceived(alteredRequest, channel, task);
            });

        // Upload VBCC on first message to get a chunk from the indexing node. With immediateVbccRelease the VBCC is already gone
        // by then and the handler returns ResourceAlreadyUploadedException, making the warming service fall back to the object store.
        // With the default timeout the VBCC is still alive so the chunk request succeeds and warming can proceed via the indexing node.
        final var flushed = new AtomicBoolean(false);
        final var flushCountdown = new CountDownLatch(1);
        MockTransportService.getInstance(searchNode).addSendBehavior((connection, requestId, action, request, options) -> {
            if (action.equals(TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]")) {
                assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.GENERIC, StatelessThreadPools.PREWARM_THREAD_POOL);
                if (flushed.compareAndExchange(false, true) == false) {
                    // Spawn a new thread to avoid using flush with the prewarm thread pool which could trigger a false assertion
                    final Thread thread = new Thread(() -> {
                        flush(indexName);
                        flushCountdown.countDown();
                    });
                    thread.start();
                    try {
                        thread.join();
                    } catch (InterruptedException e) {
                        fail(e, "interrupted while waiting for flush to complete");
                    }
                }
                // This point may block some transport threads.
                safeAwait(flushCountdown);
            }
            connection.sendRequest(requestId, action, request, options);
        });

        final var recoveryVerified = new AtomicBoolean(false);
        MockTransportService.getInstance(indexNode)
            .addRequestHandlingBehavior(
                TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]",
                (handler, request, channel, task) -> handler.messageReceived(request, new TransportChannel() {
                    @Override
                    public void sendResponse(Exception exception) {
                        channel.sendResponse(exception);
                    }

                    @Override
                    public String getProfileName() {
                        return channel.getProfileName();
                    }

                    @Override
                    public void sendResponse(TransportResponse response) {
                        // With immediateVbccRelease the VBCC is gone before the first chunk request arrives, so the handler
                        // must never reach a success response. With the default timeout the VBCC is still alive, so it can.
                        // Once recovery is verified, later commits (e.g. the cleanup flush) may legitimately be served.
                        assert recoveryVerified.get() || immediateVbccRelease == false : "unexpectedly trying to send response " + response;
                        channel.sendResponse(response);
                    }
                }, task)
            );

        // Force recovery to await warming before opening the engine. Without this, warmCacheForSearchShardRecovery is
        // fire-and-forget in the VBCC path (searchRecoveryTimeout returns skip() — single shard copy, not a relocation),
        // so the engine can open while warming is still in progress. When warming then blocks the object store, any
        // in-flight reads from the engine fail. Awaiting warming ensures the object store is blocked before the engine opens.
        getSharedBlobCacheWarmingService(searchNode).setAwaitWarmingForSearchRecovery(true);
        failObjectStoreAndFetchFromIndexingNodeAfterPrewarming(indexName, searchNode, Type.SEARCH);

        setReplicaCount(1, indexName);
        ensureGreen(indexName);
        assertTrue(flushed.get());
        assertHitCount(prepareSearch(indexName).setSize(0), totalDocs);

        recoveryVerified.set(true);
        stopFailingObjectStore(searchNode);
        disableTransportBlocking(searchNode);
        ensureSearchHits(indexName, totalDocs);
    }

    public void testIdLookupPreWarmRequestsMetric() throws Exception {
        var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            // We don't pre-warm for shards that are to-be-hollowed.
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            // Metric is always emitted regardless of the feature being enabled or not
            .put(SharedBlobCacheWarmingService.PREWARM_INDEX_SHARD_FOR_ID_LOOKUPS_SETTING.getKey(), randomBoolean())
            .build();
        var node1 = startMasterAndIndexNode(nodeSettings);
        var node2 = startMasterAndIndexNode(nodeSettings);
        var indexName = "index1";
        createIndex(
            indexName,
            indexSettings(1, 0).put("index.routing.allocation.require._name", node1)
                .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
                .build()
        );
        ensureGreen(indexName);
        indexDocs(indexName, randomIntBetween(100, 1000), ESTestCase::randomUUID);
        flush(indexName);

        IndexShard indexShardOnNode1 = findIndexShard(indexName);
        IndexEngine shardEngineOnNode1 = getShardEngine(indexShardOnNode1, IndexEngine.class);
        assertTrue(shardEngineOnNode1.hasRecentIdLookup(ID_LOOKUP_RECENCY_THRESHOLD_SETTING.getDefault(nodeSettings)));

        updateIndexSettings(Settings.builder().put("index.routing.allocation.require._name", node2), indexName);
        ensureGreen(indexName);

        final TestTelemetryPlugin plugin = getTelemetryPlugin(node2);
        plugin.collect();
        assertBusy(() -> {
            var preWarmReqs = plugin.getLongCounterMeasurement(
                SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_ID_LOOKUP_PREWARM_REQS_TOTAL_METRIC
            );
            assertThat(preWarmReqs.size(), equalTo(2));
            var types = preWarmReqs.stream().map(m -> m.attributes().get("es_blob_cache_prewarming_type")).toList();
            assertThat(types, containsInAnyOrder(Type.INDEXING_EARLY.name(), Type.INDEXING.name()));
        });
    }

    /**
     * This test is to ensure that inline exception handling in {@link org.elasticsearch.transport.TransportService} does
     * not trip the assertCompleteAllowed assertion in {@link PlainActionFuture#onFailure}. One such example is search
     * shard warming on recovery. The warming can fail for different reason. In one case, it can fail at
     * {@link org.elasticsearch.transport.TransportService#getConnection} due to target node disconnection.
     * When this happens, the failure is handled inline and the thread is `generic` if the fetching request is for a
     * CFE file. It is possible that another generic thread is block waiting for the data, e.g. when the other thread
     * also reads a CFE file that happens to locate in the same cache region. Since both waiter and completer are
     * with the generic threads, the assertion will be tripped. It is likely that a similar issue can happen during
     * opening an engine/recovery which also runs on the generic thread pool. The fix (#2966) is to use the dedicated
     * fillVBCC thread pool to the failure path (onFailure) in addition to the success path (onResponse) in
     * {@link org.elasticsearch.xpack.stateless.cache.reader.IndexingShardCacheBlobReader}. This test is to demonstrate
     * that the fix is effective.
     */
    public void testSearchShardShouldRecoverWhenWarmingFailsOnGetConnection() throws Exception {
        // Speed node removal and join during restart
        final Settings nodeSettings = Settings.builder()
            .put(FOLLOWER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
            .put(FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
            .put(DISCOVERY_FIND_PEERS_INTERVAL_SETTING.getKey(), "100ms")
            .put(LEADER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
            .put(LEADER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
            .put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), "1s")
            .put(TransportSettings.CONNECT_TIMEOUT.getKey(), "5s")
            // Disable to avoid additional requests from search to index node before pre-warming
            .put(STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), false)
            .build();
        final var masterName = startMasterOnlyNode(nodeSettings);

        var cacheSettings = Settings.builder()
            .put(nodeSettings)
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), "20mb")
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), "16mb")
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), "16mb")
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 100)
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(), "1g")
            .put(TRANSPORT_BLOB_READER_CHUNK_SIZE_SETTING.getKey(), "128kb")
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        final var indexNode = startIndexNode(cacheSettings);
        var searchNode = startSearchNode(cacheSettings);
        ensureStableCluster(3);

        final String indexName = randomIdentifier();
        createIndex(
            indexName,
            indexSettings(1, 0).put(EngineConfig.USE_COMPOUND_FILE, true) // We need the compound file format
                .put(InternalSettingsPlugin.MERGE_ENABLED.getKey(), false) // ensure segments are exactly as what we created
                .build()
        );
        ensureGreen(indexName);

        // Create 2 segments in compound format
        indexDoc(indexName, "0", "field", "0");
        refresh(indexName);
        indexDoc(indexName, "1", "field", "1");
        refresh(indexName);

        var shardId = findIndexShard(indexName).shardId();
        var statelessCommitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        // Latest commit is not uploaded so that search shards recovers from the indexing node
        assertNotNull(statelessCommitService.getCurrentVirtualBcc(shardId));

        // The test works as the following steps
        // 1. Create an index commit with 2 segments in compound format so that there are 2 CFE files. They are also small
        // -- enough to fit the same cache region.
        // 2. Configure replica count to 1 to bootstrap 1 search shard from the indexing node
        // 3. The warming process reads contents of the 2 CFE files to warm its embedded files. This leads to 2 calls of
        // -- `CacheFileRegion#populateAndRead`.
        // 4. Only one of the above calls result into a GetVBCCChunk request. The other one will wait for the gap to be filled.
        // 5. TransportService needs to call `getConnection` to send the GETVBCCChunk request. We stall the getConnection call
        // -- and restart the indexing node which leads to connection to be closed and then removed.
        // -- This also fails and removes the search shard from the search node (it means no retry for GetVBCCChunk action).
        // 6. Once the search shard is removed, we unblock the getConnection call. It proceeds and finds no connection and
        // -- fails the request with NodeNotConnectedException. This exception should be correctly propagated without tripping
        // -- any assertions. It fails warming. That's OK and expected. Search shard recovery does not depend on it.
        // Note:
        // (1) For step 3 to work, we must not warm the CFE files themselves so that it opens via readInternalSlow in Warmer#addCfe.
        // This is achieved by simply completing the warming listeners with false, i.e. simulating no free region available. It is
        // possible in real cases since warming is rather conservative in getting a cache region. It might also be possible that a region
        // becomes available right after the warming checks. However, simulating this more realistically is rather difficult so that
        // we keep it simple for the test.
        // (2) Depending on the racing between the 2 populateAndRead calls, we may see 2 GetVBCCChunk requests, i.e. when the
        // call with smaller offset is processed first. When this happens, the test will succeed even without the fix. That's OK since
        // ensuring the order is difficult and the test does fail (without the fix in #2966) if we run it a few times.

        // Simulating no free region for warming
        final var searchNodeCacheService = (MaybeNoFreeRegionForWarmingStatelessSharedBlobCacheService) internalCluster().getInstance(
            StatelessPlugin.SharedBlobCacheServiceSupplier.class,
            searchNode
        ).get();
        searchNodeCacheService.noFreeRegionForWarming.set(true);

        // Warming is meant to fail and that's OK. Search shard recovery does not depend on it.
        final var warmingService = getSharedBlobCacheWarmingService(searchNode);
        final PlainActionFuture<CompletedWarmingDetails> warmingCompletedFuture = new PlainActionFuture<>();
        warmingService.addWarmingCompletedListener(warmingCompletedFuture);

        final var stoppedLatch = new CountDownLatch(1);
        final var restartLatch = new CountDownLatch(1);
        // We want to stall the getConnection for GetVBCCChunk request which is right after a successful registerCommitForRecovery
        final AtomicBoolean shouldDelayGetConnection = new AtomicBoolean(false);
        final var restartIndexNodeThread = new Thread(() -> {
            try {
                internalCluster().restartNode(indexNode, new InternalTestCluster.RestartCallback() {
                    @Override
                    public Settings onNodeStopped(String nodeName) throws Exception {
                        shouldDelayGetConnection.set(false);
                        stoppedLatch.countDown();
                        // The node is stopped. Wait for the search shard warming to fail before restarting it. We don't want it
                        // to restart too soon which might interfere the failure path of the search shard recovery.
                        final var e = expectThrows(Exception.class, () -> warmingCompletedFuture.actionGet(30, TimeUnit.SECONDS));
                        logger.info("--> warming failed as expected", e);
                        assertThat(ExceptionsHelper.unwrap(e, NodeNotConnectedException.class, IOException.class), notNullValue());
                        safeAwait(restartLatch);
                        logger.info("--> continue to restart the indexing node");
                        return super.onNodeStopped(nodeName);
                    }
                });
            } catch (Exception e) {
                fail(e);
            }
        });

        // Only arm the stall once the commit registration succeeds. A registration can fail with a retryable error,
        // in which case the search node retries it, and we must not stall the retry's getConnection.
        // Note that ShardNotFoundException is a valid (and retriable) response to the RegisterCommitForRecovery call,
        // because the clusterStateVersion in the request comes from a clusterService.state() call,
        // which might observe the previous cluster state, because RegisterCommitForRecovery is triggered for shard recoveries
        // (on the generic thread pool), which are triggered from cluster state appliers,
        // which themselves see the applied state before it's exposed to clusterService.state().
        MockTransportService.getInstance(indexNode)
            .addRequestHandlingBehavior(TransportRegisterCommitForRecoveryAction.NAME, (handler, request, channel, task) -> {
                handler.messageReceived(
                    request,
                    new TestTransportChannel(new ChannelActionListener<>(channel).<TransportResponse>delegateFailure((l, response) -> {
                        if (stoppedLatch.getCount() > 0) {
                            shouldDelayGetConnection.set(true);
                        }
                        l.onResponse(response);
                    }).delegateResponse((l, exception) -> {
                        logger.error("--> encountered unexpected exception during recovery commit registration", exception);
                    })),
                    task
                );
            });

        final MockTransportService searchNodeTransportService = MockTransportService.getInstance(searchNode);
        final AtomicBoolean restartOnce = new AtomicBoolean(false);
        final IndicesService searchNodeIndicesService = internalCluster().getInstance(IndicesService.class, searchNode);
        searchNodeTransportService.addGetConnectionBehavior((connectionManager, discoveryNode) -> {
            if (indexNode.equals(discoveryNode.getName()) && shouldDelayGetConnection.get()) {
                if (restartOnce.compareAndSet(false, true)) {
                    logger.info("--> stalling getConnection and restart");
                    restartIndexNodeThread.start();
                }
                // SearchEngine initialization can happen concurrently with warming and also call getConnection
                // Since it can happen first and trigger the restart, wait here to ensure warming fails with NodeNotConnectedException
                try {
                    // Wait for the search shard to be removed (due to primary failure) to ensure no retry
                    assertBusy(() -> {
                        final IndexService indexService = searchNodeIndicesService.indexService(shardId.getIndex());
                        assertTrue(indexService == null || indexService.hasShard(shardId.id()) == false);
                    }, 30, TimeUnit.SECONDS);
                } catch (Exception e) {
                    fail(e);
                }
                logger.info("--> shard is gone, let getConnection continue");
            }
            return connectionManager.getConnection(discoveryNode);
        });

        // Initialize the replica shard.
        // Route this update-settings request through the master node's client rather than the random test client
        // (InternalTestCluster#client()). This is the call that triggers the search-shard recovery which, by design,
        // restarts the indexing node below. If the random client happened to coordinate this request on the indexing
        // node, the in-flight request would be failed with NodeClosedException when that node shuts down
        assertAcked(
            internalCluster().client(masterName)
                .admin()
                .indices()
                .prepareUpdateSettings(indexName)
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1))
        );

        // Wait for the indexing node to stop then ensure it comes back up and recovers the index.
        safeAwait(stoppedLatch);

        ensureStableCluster(2, masterName);
        logger.info("--> Cluster now has 2 nodes only (one master, one search)");
        restartLatch.countDown();

        restartIndexNodeThread.join(60000);
        assertFalse(restartIndexNodeThread.isAlive());

        ensureStableCluster(3);
        ensureGreen(indexName);
    }

    /**
     * Verifies that the store ref acquired inside {@code warmCacheForShardOpen} / {@code warmSearchCacheOffline} is released as soon as all
     * warming tasks are enqueued, so the shard store can close promptly without waiting for queued tasks to drain.
     *
     * <p>Before the fix, warming held the store ref until all tasks completed via
     * {@code ActionListener.runAfter(listener, store::decRef)}, preventing the shard from closing
     * while tasks were still in the throttled-task-runner queue. This caused issues during
     * search-recovery timeout in that relocating a shard to the node could time out.
     *
     * <p>After the fix the ref is released in a {@code finally} block immediately after enqueueing.
     * Tasks that run after the store closes see {@code isCancelled() = true} (= {@code store.isClosing()})
     * and skip all blob I/O, completing their listener chains without errors.
     *
     * <p>This test intercepts {@code scheduleWarmingTask} to capture tasks without running them,
     * waits for {@code warmSearchCacheAndTimeIt} to return (= ref released), then removes the replica to trigger
     * {@code store.close()}, asserts the store closes immediately, reestablishes the shard and
     * releases the captured tasks, and verifies no {@code "failed to warm blob"} log messages appear.
     */
    public void testStoreClosesPromptlyWithQueuedWarmingTasks() throws Exception {
        startMasterOnlyNode();

        final Settings nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();

        startIndexNode(nodeSettings);
        final String searchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).put(EngineConfig.USE_COMPOUND_FILE, randomBoolean()).build());
        indexDocs(indexName, randomIntBetween(1, 100));
        refresh(indexName);

        // Capture warming tasks without running them; count down the latch after warmSearchCacheAndTimeIt returns
        // (= after the store ref is released in the finally block).
        final var capturedTasks = new CopyOnWriteArrayList<ActionListener<Releasable>>();
        final var warmCacheReturnedLatch = new CountDownLatch(1);
        final var warmingService = getSharedBlobCacheWarmingService(searchNode);
        warmingService.setScheduleWarmingTaskInterceptor(capturedTasks::add);
        warmingService.setWarmCacheReturnedCallback(warmCacheReturnedLatch::countDown);

        // Bootstrap the search shard: triggers warmCacheForSearchShardRecovery → warmSearchCacheAndTimeIt.
        setReplicaCount(1, indexName);

        // Wait for warmSearchCacheAndTimeIt to return — at this point tasks are enqueued and the store ref is released.
        safeAwait(warmCacheReturnedLatch);
        assertThat("expect at least one warming task to have been enqueued", capturedTasks.size(), greaterThan(0));

        // Grab the store reference before triggering removal.
        final var store = findSearchShard(indexName).store();
        assertTrue(store.hasReferences());

        // Remove the replica: the shard is closed and store.close() is called.
        // With the fix the store can close immediately (no warming ref held).
        // Before the fix the store would have been blocked until all tasks drained — which would
        // never happen here because the interceptor prevents tasks from running.
        try (var mockLog = MockLog.capture(SharedBlobCacheWarmingService.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no failed-to-warm-blob warnings",
                    SharedBlobCacheWarmingService.class.getName(),
                    Level.WARN,
                    "*failed to warm blob*"
                )
            );

            setReplicaCount(0, indexName);
            assertBusy(() -> assertFalse("store must close promptly without waiting for queued warming tasks", store.hasReferences()));

            // A new search copy can be established while the old warming tasks are still pending.
            // Before the fix, the store ref blocked shard closure, so a new recovery on the same
            // node could not start until the tasks were drained.
            warmingService.setScheduleWarmingTaskInterceptor(null);
            setReplicaCount(1, indexName);
            ensureGreen(indexName);

            // Release the old captured tasks: their store is closed, so isCancelled()=true → skip all blob I/O.
            for (var task : capturedTasks) {
                task.onResponse(() -> {});
            }

            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testDirectCancellationWhileAwaitingOfflineWarmingFailsSearchRecovery() throws Exception {
        final var masterNode = startMasterOnlyNode();

        final Settings nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            // Offline warming only happens on the internal replicated-files path, and the suite randomises it, so force it on. The
            // warming ratio defaults to zero, which would leave nothing for the byte-range warmer to warm.
            .put(STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .put(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING.getKey(), 1.0d)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        startIndexNode(nodeSettings);
        final String searchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        indexDocs(indexName, randomIntBetween(1, 100));
        refresh(indexName);

        // Hold the offline warming tasks back so that the recovery stays blocked waiting for warming, and make sure it does wait.
        final var capturedTasks = new CopyOnWriteArrayList<ActionListener<Releasable>>();
        final var warmCacheReturnedLatch = new CountDownLatch(1);
        final var warmingService = getSharedBlobCacheWarmingService(searchNode);
        warmingService.setAwaitWarmingForSearchRecovery(true);
        warmingService.setScheduleWarmingTaskInterceptor(capturedTasks::add);
        warmingService.setWarmCacheReturnedCallback(warmCacheReturnedLatch::countDown);

        setReplicaCount(1, indexName);
        safeAwait(warmCacheReturnedLatch);
        assertTrue(
            "expect at least one offline byte-range warming task to have been enqueued, got " + capturedTasks,
            capturedTasks.stream().anyMatch(task -> task instanceof SharedBlobCacheWarmingService.AbstractWarmer.WarmBlobByteRangeTask)
        );

        final var shardId = new ShardId(resolveIndex(indexName), 0);
        final var searchShard = findSearchShard(indexName);
        assertThat(searchShard.state(), equalTo(IndexShardState.RECOVERING));

        final var shardFailureReceived = new CountDownLatch(1);
        MockTransportService.getInstance(masterNode)
            .addRequestHandlingBehavior(ShardStateAction.SHARD_FAILED_ACTION_NAME, (handler, request, channel, task) -> {
                if (request instanceof FailedShardEntry failedShard
                    && failedShard.getShardId().equals(shardId)
                    && ExceptionsHelper.unwrap(failedShard.getFailure(), RecoveryCancelledException.class) != null) {
                    shardFailureReceived.countDown();
                }
                handler.messageReceived(request, channel, task);
            });

        final var clusterService = internalCluster().getInstance(ClusterService.class, searchNode);
        client(searchNode).execute(
            CancelRecoveriesAction.TYPE,
            new CancelRecoveriesAction.Request(
                clusterService.state().term(),
                clusterService.state().version(),
                List.of(new ShardRecoveryCancellation(shardId, searchShard.routingEntry().allocationId().getId(), true))
            )
        ).get();

        // The requested cancellation ends the recovery's wait on warming at once, so the recovery has to notice the cancellation and
        // fail even though none of the held back warming tasks has run: it is not left waiting for warming to complete or time out.
        try {
            safeAwait(shardFailureReceived);
            assertThat(searchShard.state(), equalTo(IndexShardState.CLOSED));
        } finally {
            // only now, so that nothing is left held back
            warmingService.setScheduleWarmingTaskInterceptor(null);
            warmingService.setAwaitWarmingForSearchRecovery(false);
            for (var task : capturedTasks) {
                task.onResponse(() -> {});
            }
        }
    }

    /// A request to cancel a search shard's recovery stops the offline warming that the recovery waits on from fetching more regions from
    /// the object store. The recovery is held back once its wait has ended, so its shard and store stay open: the cancellation is then the
    /// only thing that can stop the warming, as a closing store would stop it too. A fetch that is already running is not interrupted, but
    /// none of the regions queued behind it is fetched.
    public void testDirectCancellationStopsOfflineWarmingFetchesWhileShardIsStillRecovering() throws Exception {
        final var masterNode = startMasterOnlyNode();

        final Settings nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            // Offline warming only happens on the internal replicated-files path, and the suite randomises it, so force it on. The
            // warming ratio defaults to zero, which would leave nothing for the byte-range warmer to warm.
            .put(STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .put(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING.getKey(), 1.0d)
            // Regions are fetched in blob order and one at a time, so that a fetch held back keeps the regions behind it from starting.
            .put(SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING.getKey(), true)
            .put(SharedBlobCacheWarmingService.WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING.getKey(), 0.0)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        startIndexNode(nodeSettings);
        final String searchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        // Big enough documents for the commit blob to span several cache regions.
        indexDocs(indexName, 100, bulk -> bulk, null, () -> Map.of("field", randomAlphaOfLength(1_000)));
        // Flush, so that the commit is uploaded and the search shard fetches it from the object store, not from the indexing node.
        flush(indexName);

        // Hold the offline warming tasks back so that the recovery stays blocked waiting for warming, and make sure it does wait.
        final var capturedTasks = new CopyOnWriteArrayList<ActionListener<Releasable>>();
        final var warmCacheReturnedLatch = new CountDownLatch(1);
        final var resumeRecoveryGate = new CountDownLatch(1);
        final var warmingService = getSharedBlobCacheWarmingService(searchNode);
        warmingService.setAwaitWarmingForSearchRecovery(true);
        warmingService.setScheduleWarmingTaskInterceptor(capturedTasks::add);
        warmingService.setWarmCacheReturnedCallback(warmCacheReturnedLatch::countDown);
        // Once the wait has ended, keep the recovery from resuming, and so from failing and closing the shard, until the test says so.
        warmingService.setBeforeSearchRecoveryResumesCallback(() -> safeAwait(resumeRecoveryGate, TimeValue.timeValueSeconds(60)));

        setReplicaCount(1, indexName);
        safeAwait(warmCacheReturnedLatch);
        final var byteRangeTasks = capturedTasks.stream()
            .filter(SharedBlobCacheWarmingService.AbstractWarmer.WarmBlobByteRangeTask.class::isInstance)
            .map(SharedBlobCacheWarmingService.AbstractWarmer.WarmBlobByteRangeTask.class::cast)
            .toList();
        assertThat(
            "expect offline byte-range warming tasks to have been enqueued, got " + capturedTasks,
            byteRangeTasks.isEmpty(),
            is(false)
        );
        assertThat(
            "expect a range that spans several cache regions, so that there are regions left to skip",
            byteRangeTasks.stream().mapToLong(task -> task.byteRangeToWarm.length()).max().orElseThrow(),
            greaterThan(2 * REGION_SIZE.getBytes())
        );

        final var shardId = new ShardId(resolveIndex(indexName), 0);
        final var searchShard = findSearchShard(indexName);
        assertThat(searchShard.state(), equalTo(IndexShardState.RECOVERING));

        // The failed copy stays unassigned: a new recovery would read the same blobs and blur what this test counts.
        updateIndexSettings(
            Settings.builder().put(EnableAllocationDecider.INDEX_ROUTING_ALLOCATION_ENABLE_SETTING.getKey(), "none"),
            indexName
        );

        // Hold the first fetch from the object store. The mock repository cannot record the fetches, so they are counted by the writes
        // that they make to the cache: one per region, as the range size equals the region size.
        final var mockRepository = getObjectStoreMockRepository(getObjectStoreService(searchNode));
        final var cacheService = internalCluster().getInstance(StatelessPlugin.SharedBlobCacheServiceSupplier.class, searchNode).get();
        mockRepository.setBlockOnAnyFiles();

        final var shardFailureReceived = new CountDownLatch(1);
        MockTransportService.getInstance(masterNode)
            .addRequestHandlingBehavior(ShardStateAction.SHARD_FAILED_ACTION_NAME, (handler, request, channel, task) -> {
                if (request instanceof FailedShardEntry failedShard
                    && failedShard.getShardId().equals(shardId)
                    && ExceptionsHelper.unwrap(failedShard.getFailure(), RecoveryCancelledException.class) != null) {
                    shardFailureReceived.countDown();
                }
                handler.messageReceived(request, channel, task);
            });

        try {
            // Let the offline byte-range warming start, and wait until it is in the middle of its first fetch.
            for (var task : byteRangeTasks) {
                task.onResponse(() -> {});
            }
            capturedTasks.removeAll(byteRangeTasks);
            assertBusy(() -> assertTrue("expect the first fetch to be held back", mockRepository.blocked()));
            final long writesBeforeCancellation = cacheService.getStats().writeCount();

            final var clusterService = internalCluster().getInstance(ClusterService.class, searchNode);
            client(searchNode).execute(
                CancelRecoveriesAction.TYPE,
                new CancelRecoveriesAction.Request(
                    clusterService.state().term(),
                    clusterService.state().version(),
                    List.of(new ShardRecoveryCancellation(shardId, searchShard.routingEntry().allocationId().getId(), true))
                )
            ).get();

            // The recovery is held back: its shard is still recovering, and its store is open.
            assertThat(searchShard.state(), equalTo(IndexShardState.RECOVERING));
            assertFalse("the store must still be open, or it would stop the warming by itself", searchShard.store().isClosing());

            // Let the fetch that was running finish, and wait until the prewarm threads have nothing left to run or to skip.
            mockRepository.unblock();
            final var threadPool = internalCluster().getInstance(ThreadPool.class, searchNode);
            assertBusy(() -> {
                for (var stats : threadPool.stats()) {
                    if (stats.name().equals(StatelessThreadPools.PREWARM_THREAD_POOL)) {
                        assertThat(stats.active(), equalTo(0));
                        assertThat(stats.queue(), equalTo(0));
                    }
                }
            });
            assertThat(
                "only the fetch that was running is expected to complete, not the regions queued behind it",
                cacheService.getStats().writeCount() - writesBeforeCancellation,
                equalTo(1L)
            );

            // Now let the recovery go on: it has to fail on the cancellation.
            resumeRecoveryGate.countDown();
            safeAwait(shardFailureReceived);
            assertThat(searchShard.state(), equalTo(IndexShardState.CLOSED));
        } finally {
            // so that nothing is left held back
            resumeRecoveryGate.countDown();
            mockRepository.unblock();
            warmingService.setBeforeSearchRecoveryResumesCallback(null);
            warmingService.setScheduleWarmingTaskInterceptor(null);
            warmingService.setAwaitWarmingForSearchRecovery(false);
            for (var task : capturedTasks) {
                task.onResponse(() -> {});
            }
        }
    }

    public void testEarlyEngineOpenDuringRelocationProcessesCommitNotificationsAndRefreshWhileOfflineWarmingBlocked() throws Exception {
        assertEarlyEngineOpenProcessesCommitNotificationsAndRefreshWhileOfflineWarmingBlocked(true);
    }

    public void testEarlyEngineOpenDuringInitialRecoveryProcessesCommitNotificationsAndRefreshWhileOfflineWarmingBlocked()
        throws Exception {
        assertEarlyEngineOpenProcessesCommitNotificationsAndRefreshWhileOfflineWarmingBlocked(false);
    }

    private void assertEarlyEngineOpenProcessesCommitNotificationsAndRefreshWhileOfflineWarmingBlocked(boolean relocation)
        throws Exception {
        final var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .put(SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_OPEN_ENGINE_DURING_WARMING_ENABLED_SETTING.getKey(), true)
            .put(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING.getKey(), 1.0d)
            // Speed up search context keepalive checks so the relocated PIT context on sourceSearchNode reaps before teardown.
            .put(SearchService.KEEPALIVE_INTERVAL_SETTING.getKey(), TimeValue.timeValueSeconds(1))
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        startMasterAndIndexNode(nodeSettings);
        final var sourceSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(2);

        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                    .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
            )
        );
        final int initialDocs = randomIntBetween(50, 100);
        indexDocs(indexName, initialDocs);
        flushAndRefresh(indexName);
        ensureGreen(indexName);
        BytesReference pitId = null;
        if (relocation) {
            // Open a PIT against the initial commit to verify PIT handoff still sees the original commit after early commits are applied.
            assertHitCount(client(sourceSearchNode).prepareSearch(indexName).setSize(0), initialDocs);
            pitId = safeGet(
                client(sourceSearchNode).execute(
                    TransportOpenPointInTimeAction.TYPE,
                    new OpenPointInTimeRequest(indexName).keepAlive(TimeValue.timeValueMinutes(5))
                )
            ).getPointInTimeId();
        }

        final var targetSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);

        final var warmingServiceOnTargetNode = getSharedBlobCacheWarmingService(targetSearchNode);
        final var offlineWarmingCompleted = new PlainActionFuture<CompletedWarmingDetails>();
        warmingServiceOnTargetNode.holdSearchWarmingCompletion();
        warmingServiceOnTargetNode.addWarmingCompletedListener(ActionListener.wrap(details -> {
            if (details.type() == Type.SEARCH) {
                offlineWarmingCompleted.onResponse(details);
            }
        }, offlineWarmingCompleted::onFailure));
        try {
            if (relocation) {
                updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceSearchNode), indexName);
            } else {
                setReplicaCount(2, indexName);
            }

            final var index = resolveIndex(indexName);
            final var targetShardRef = new AtomicReference<IndexShard>();
            assertBusy(() -> {
                final var shard = findSearchShard(index, 0, targetSearchNode);
                assertThat(shard.state(), equalTo(IndexShardState.RECOVERING));
                getShardEngine(shard, SearchEngine.class);
                targetShardRef.set(shard);
            });

            safeGet(offlineWarmingCompleted);

            final IndexShard targetShard = targetShardRef.get();
            final SearchEngine targetEngine = getShardEngine(targetShard, SearchEngine.class);
            final SearchDirectory targetDirectory = SearchDirectory.unwrapDirectory(targetShard.store().directory());
            final long generationBeforeCommits = targetDirectory.getCurrentCommit().generation();
            final long checkpointBeforeCommits = targetEngine.getLastSyncedGlobalCheckpoint();

            // searchReadyGate must stay closed to live queries while offline warming is still held.
            final var searchReady = new PlainActionFuture<Void>();
            targetShard.waitForSearchReady(searchReady);
            assertFalse("searchReadyGate must stay closed during offline warming", searchReady.isDone());

            // Index new docs and refresh/flush while target shard is STILL RECOVERING during offline warming.
            // Use the admin client directly because ESIntegTestCase#refresh waits for relocations to finish first.
            final int docsDuringWarming = randomIntBetween(20, 50);
            indexDocs(indexName, docsDuringWarming);
            safeGet(client().admin().indices().prepareRefresh(indexName).execute());
            safeGet(client().admin().indices().prepareFlush(indexName).execute());

            // Commit notifications and _refresh must have advanced the recovering SearchEngine without waiting on offline warming.
            assertBusy(() -> {
                assertThat(targetDirectory.getCurrentCommit().generation(), greaterThan(generationBeforeCommits));
                assertThat(targetEngine.getLastSyncedGlobalCheckpoint(), greaterThan(checkpointBeforeCommits));
            });
            assertThat(targetShard.state(), equalTo(IndexShardState.RECOVERING));
            assertFalse("searchReadyGate must still be closed before offline warming finishes", searchReady.isDone());

            // Release offline warming and verify cutover completes cleanly: normal search sees all docs and, for relocation,
            // the relocated PIT still sees only the original commit from before relocation.
            warmingServiceOnTargetNode.releaseSearchWarmingCompletion();
            ensureGreen(indexName);
            safeGet(searchReady);
            assertHitCount(
                client(targetSearchNode).prepareSearch(indexName).setPreference("_local").setSize(0),
                initialDocs + docsDuringWarming
            );
            if (pitId != null) {
                assertResponse(
                    client(targetSearchNode).prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)).setSize(0),
                    pitResp -> {
                        assertHitCount(pitResp, initialDocs);
                        safeGet(
                            client(targetSearchNode).execute(
                                TransportClosePointInTimeAction.TYPE,
                                new ClosePointInTimeRequest(pitResp.pointInTimeId())
                            )
                        );
                    }
                );
            }
        } finally {
            warmingServiceOnTargetNode.releaseSearchWarmingCompletion();
        }
    }

    // TODO: remove once the setting is enabled by default
    public void testOpenEngineDuringWarmingDisabledWaitsForOfflineWarming() {
        final var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .put(SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_OPEN_ENGINE_DURING_WARMING_ENABLED_SETTING.getKey(), false)
            .put(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING.getKey(), 1.0d)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        startMasterAndIndexNode(nodeSettings);
        final var sourceSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(2);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        indexDocs(indexName, randomIntBetween(20, 50));
        flushAndRefresh(indexName);
        ensureGreen(indexName);

        final var targetSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);

        final var warmingServiceOnTargetNode = getSharedBlobCacheWarmingService(targetSearchNode);
        final var warmingEntered = new PlainActionFuture<CompletedWarmingDetails>();
        warmingServiceOnTargetNode.holdSearchWarmingCompletion();
        warmingServiceOnTargetNode.addWarmingCompletedListener(ActionListener.wrap(details -> {
            if (details.type() == Type.SEARCH) {
                warmingEntered.onResponse(details);
            }
        }, warmingEntered::onFailure));
        try {
            updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceSearchNode), indexName);
            safeGet(warmingEntered);

            final var targetShard = findSearchShard(resolveIndex(indexName), 0, targetSearchNode);
            assertThat(targetShard.state(), equalTo(IndexShardState.RECOVERING));
            assertFalse(
                "with open_engine_during_warming disabled, SearchEngine must not open before offline warming finishes",
                targetShard.withEngineOrNull(Objects::nonNull)
            );
            assertThat(
                "with open_engine_during_warming disabled, pendingOfflineWarmings must stay empty",
                warmingServiceOnTargetNode.pendingOfflineWarmings,
                anEmptyMap()
            );

            // With open_engine_during_warming disabled, waitForEngineOrClosedShard must also stay pending until postRecovery
            // (i.e. not fire early before PIT handoff).
            final var engineOpened = new AtomicBoolean(false);
            targetShard.waitForEngineOrClosedShard(ActionListener.running(() -> engineOpened.set(true)));
            final var handoffObserved = new CountDownLatch(1);
            final var engineOpenedAtHandoff = new AtomicBoolean(true);
            MockTransportService.getInstance(sourceSearchNode)
                .addRequestHandlingBehavior(
                    StatelessUnpromotableRelocationAction.TYPE.name() + "/start_handoff",
                    (handler, request, channel, task) -> {
                        engineOpenedAtHandoff.set(engineOpened.get());
                        handoffObserved.countDown();
                        handler.messageReceived(request, channel, task);
                    }
                );

            warmingServiceOnTargetNode.releaseSearchWarmingCompletion();
            ensureGreen(indexName);
            safeAwait(handoffObserved);
            assertFalse(
                "with open_engine_during_warming disabled, waitForEngineOrClosedShard must not fire before PIT handoff",
                engineOpenedAtHandoff.get()
            );
            assertTrue("waitForEngineOrClosedShard must fire once recovery completes", engineOpened.get());
        } finally {
            warmingServiceOnTargetNode.releaseSearchWarmingCompletion();
        }
    }

    public void testEarlyEngineOpenDirectCancellationDuringOfflineWarmingFailsRecoveryCleanly() throws Exception {
        final var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .put(SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_OPEN_ENGINE_DURING_WARMING_ENABLED_SETTING.getKey(), true)
            .put(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING.getKey(), 1.0d)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        final var masterNode = startMasterAndIndexNode(nodeSettings);
        startSearchNode(nodeSettings);
        ensureStableCluster(2);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        indexDocs(indexName, randomIntBetween(20, 50));
        flushAndRefresh(indexName);
        ensureGreen(indexName);

        final var targetSearchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);

        final var warmingService = getSharedBlobCacheWarmingService(targetSearchNode);
        warmingService.holdSearchWarmingCompletion();
        try {
            setReplicaCount(2, indexName);

            final var index = resolveIndex(indexName);
            final var shardId = new ShardId(index, 0);
            final var targetShardRef = new AtomicReference<IndexShard>();
            assertBusy(() -> {
                final var shard = findSearchShard(index, 0, targetSearchNode);
                assertThat(shard.state(), equalTo(IndexShardState.RECOVERING));
                getShardEngine(shard, SearchEngine.class);
                targetShardRef.set(shard);
            });
            final IndexShard targetShard = targetShardRef.get();

            final var shardFailureReceived = new CountDownLatch(1);
            MockTransportService.getInstance(masterNode)
                .addRequestHandlingBehavior(ShardStateAction.SHARD_FAILED_ACTION_NAME, (handler, request, channel, task) -> {
                    if (request instanceof FailedShardEntry failedShard
                        && failedShard.getShardId().equals(shardId)
                        && ExceptionsHelper.unwrap(failedShard.getFailure(), RecoveryCancelledException.class) != null) {
                        shardFailureReceived.countDown();
                    }
                    handler.messageReceived(request, channel, task);
                });

            final var clusterService = internalCluster().getInstance(ClusterService.class, targetSearchNode);
            safeGet(
                client(targetSearchNode).execute(
                    CancelRecoveriesAction.TYPE,
                    new CancelRecoveriesAction.Request(
                        clusterService.state().term(),
                        clusterService.state().version(),
                        List.of(new ShardRecoveryCancellation(shardId, targetShard.routingEntry().allocationId().getId(), true))
                    )
                )
            );

            warmingService.releaseSearchWarmingCompletion();

            safeAwait(shardFailureReceived);
            assertBusy(() -> {
                assertThat(targetShard.state(), equalTo(IndexShardState.CLOSED));
                assertFalse(warmingService.pendingOfflineWarmings.containsKey(targetShard));
            });
        } finally {
            warmingService.releaseSearchWarmingCompletion();
        }
    }

    /// A search shard that is closed while its recovery waits on offline warming releases its shard lock at once, without waiting for the
    /// warming to drain.
    public void testShardLockIsReleasedWithoutWaitingForWarmingToDrainOnceShardIsClosed() throws Exception {
        startMasterOnlyNode();

        final Settings nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            // Offline warming only happens on the internal replicated-files path, and the suite randomises it, so force it on. The
            // warming ratio defaults to zero, which would leave nothing for the byte-range warmer to warm.
            .put(STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .put(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING.getKey(), 1.0d)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        startIndexNode(nodeSettings);
        final String searchNode = startSearchNode(nodeSettings);
        ensureStableCluster(3);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        indexDocs(indexName, randomIntBetween(1, 100));
        refresh(indexName);

        // Hold the offline warming tasks back so that the recovery stays blocked waiting for warming, and make sure it does wait.
        final var capturedTasks = new CopyOnWriteArrayList<ActionListener<Releasable>>();
        final var warmCacheReturnedLatch = new CountDownLatch(1);
        final var warmingService = getSharedBlobCacheWarmingService(searchNode);
        warmingService.setAwaitWarmingForSearchRecovery(true);
        warmingService.setScheduleWarmingTaskInterceptor(capturedTasks::add);
        warmingService.setWarmCacheReturnedCallback(warmCacheReturnedLatch::countDown);

        setReplicaCount(1, indexName);
        safeAwait(warmCacheReturnedLatch);
        assertTrue(
            "expect at least one offline byte-range warming task to have been enqueued, got " + capturedTasks,
            capturedTasks.stream().anyMatch(task -> task instanceof SharedBlobCacheWarmingService.AbstractWarmer.WarmBlobByteRangeTask)
        );

        final var searchShard = findSearchShard(indexName);
        final var store = searchShard.store();
        assertThat(searchShard.state(), equalTo(IndexShardState.RECOVERING));
        assertTrue("the shard is expected to hold its lock while it recovers", isShardLocked(searchNode, indexName));

        // Remove the copy while its recovery waits on the warming. The warming tasks are still held back, yet the recovery lets go of the
        // store, and with it of the shard lock: taking the lock waits until it is released, and fails if that takes too long.
        setReplicaCount(0, indexName);
        internalCluster().getInstance(NodeEnvironment.class, searchNode)
            .shardLock(searchShard.shardId(), "test: the shard lock is released", TimeUnit.SECONDS.toMillis(30))
            .close();
        assertThat(searchShard.state(), equalTo(IndexShardState.CLOSED));
        assertTrue(store.isClosing());
        assertFalse("the recovery must not keep a reference to the store", store.hasReferences());

        // The tasks that were held back can still be let go afterwards: the store is closed, so they skip their work.
        warmingService.setScheduleWarmingTaskInterceptor(null);
        for (var task : capturedTasks) {
            task.onResponse(() -> {});
        }
    }

    /// Whether the node holds the lock of shard 0 of the index. The shard ids that the node environment returns carry no valid index UUID,
    /// so the shard is matched on the index name.
    private static boolean isShardLocked(String node, String indexName) {
        return internalCluster().getInstance(NodeEnvironment.class, node)
            .lockedShards()
            .stream()
            .anyMatch(shardId -> shardId.getIndexName().equals(indexName) && shardId.id() == 0);
    }

    public void testRelocateIndexingShardWithMultipleBlobsPrewarmsRegionZero() throws Exception {
        relocateShardWithMultipleBlobs(false);
    }

    public void testRelocateHollowShardWithMultipleBlobsSkipsRegionZero() throws Exception {
        relocateShardWithMultipleBlobs(true);
    }

    private void relocateShardWithMultipleBlobs(boolean hollowShardEnabled) throws Exception {
        final Settings nodeSettings = Settings.builder()
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE)
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE)
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE)
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), hollowShardEnabled)
            .put(SETTING_HOLLOW_INGESTION_TTL.getKey(), hollowShardEnabled ? TimeValue.ZERO : TimeValue.timeValueHours(1))
            .put(TRANSFER_HOLLOW_COMMIT_METADATA_SETTING.getKey(), true)
            .build();

        final var indexNodeA = startMasterAndIndexNode(nodeSettings);
        ensureStableCluster(1);

        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());

        final var numBCCs = randomIntBetween(2, 3);
        for (int i = 0; i < numBCCs; i++) {
            int numCommits = randomIntBetween(2, 4);
            for (int j = 0; j < numCommits; j++) {
                indexDocs(indexName, randomIntBetween(1, 5));
                refresh(indexName);
            }
            flush(indexName);
        }
        if (hollowShardEnabled) {
            // the source hollows the shard during relocation only if it's hollowable
            final var hollowShardsService = internalCluster().getInstance(HollowShardsService.class, indexNodeA);
            assertBusy(() -> assertTrue(hollowShardsService.isHollowableIndexShard(findIndexShard(resolveIndex(indexName), 0))));
        }

        final var indexNodeB = startIndexNode(nodeSettings);
        ensureStableCluster(2);

        final var telemetryPlugin = getTelemetryPlugin(indexNodeB);
        telemetryPlugin.resetMeter();

        updateIndexSettings(Settings.builder().put("index.routing.allocation.require._name", indexNodeB), indexName);
        ensureGreen(indexName);
        final var shard = findIndexShard(resolveIndex(indexName), 0);
        assertThat(shard.getEngineOrNull() instanceof HollowIndexEngine, equalTo(hollowShardEnabled));

        final CheckedRunnable<Exception> assertBccHeaderPrewarms = () -> {
            telemetryPlugin.collect();
            assertThat(
                telemetryPlugin.getLongCounterMeasurement(SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_PAGE_ALIGNED_BYTES_TOTAL_METRIC)
                    .stream()
                    .filter(m -> Type.INDEXING_BCC_HEADER_PREWARM.name().equals(m.attributes().get("prewarming_type")))
                    .count(),
                // Transferred hollow metadata allows opening the engine without warming any blob regions.
                equalTo(hollowShardEnabled ? 0L : 1L)
            );
        };
        if (hollowShardEnabled) {
            // the shard is started, so any warming or read by its recovery has happened by now
            assertBccHeaderPrewarms.run();
            assertEquals(0L, BlobStoreCacheDirectory.unwrapDirectory(shard.store().directory()).totalBytesReadFromObjectStore());
            // we did not send a prewarm message because shard was hollowable
            assertPrewarmWaitOutcome(indexNodeA, PrewarmWaitOutcome.NOT_SENT);
        } else {
            assertBusy(assertBccHeaderPrewarms);
        }
    }

    // verify that during a primary relocation the target replies to the prewarm request only after completing its prewarming
    // and that the source waits for that reply before sending the handoff (the prewarm wait timeout is set high enough so not to expire)
    public void testRelocationSourceWaitsForEarlyPrewarmBeforeHandoff() {
        startMasterOnlyNode();
        final var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            // disable hollow shards as we don't prewarm cache during relocation for to-be-hollowed shards
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            // set to be high enough so the source "never" stops waiting for the prewarm
            .put(PREWARM_WAIT_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMinutes(1))
            .build();

        final var sourceNode = startIndexNode(nodeSettings);
        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        ensureGreen(indexName);
        indexDocs(indexName, randomIntBetween(100, 1000));
        flush(indexName);

        final var targetNode = startIndexNode(nodeSettings);
        ensureStableCluster(3);

        // hold the early prewarming on the target before it starts
        final var earlyPrewarmingBlocked = new CountDownLatch(1);
        final var releaseEarlyPrewarming = new CountDownLatch(1);
        getSharedBlobCacheWarmingService(targetNode).addBeforeWarmingStartsListener(type -> {
            if (type == Type.INDEXING_EARLY) {
                earlyPrewarmingBlocked.countDown();
                safeAwait(releaseEarlyPrewarming);
            }
        });

        // completed when the early prewarming has finished
        final var earlyPrewarmingDone = new PlainActionFuture<CompletedWarmingDetails>();
        runOnWarmingComplete(targetNode, Type.INDEXING_EARLY, earlyPrewarmingDone);

        final var prewarmReplied = new AtomicBoolean();
        final var earlyPrewarmingDoneAtPrewarmReply = new AtomicBoolean();
        final var prewarmRepliedAtHandoff = new AtomicBoolean();
        final var targetTransportService = MockTransportService.getInstance(targetNode);
        targetTransportService.addRequestHandlingBehavior(
            PREWARM_RELOCATION_ACTION_NAME,
            (handler, request, channel, task) -> handler.messageReceived(
                request,
                new TestTransportChannel(new ChannelActionListener<>(channel).<TransportResponse>delegateFailure((l, response) -> {
                    // corresponds when the target is about to reply to the `prewarm` request
                    earlyPrewarmingDoneAtPrewarmReply.set(earlyPrewarmingDone.isDone());
                    prewarmReplied.set(true);
                    l.onResponse(response);
                })),
                task
            )
        );
        targetTransportService.addRequestHandlingBehavior(PRIMARY_CONTEXT_HANDOFF_ACTION_NAME, (handler, request, channel, task) -> {
            // corresponds to when the target is about to receive the `primary_context_handoff` request
            prewarmRepliedAtHandoff.set(prewarmReplied.get());
            handler.messageReceived(request, channel, task);
        });

        // trigger a relocation (note we only have 2 index nodes, so index has to move to `targetNode`)
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceNode), indexName);

        // the source is now waiting for the prewarm reply, which the target cannot send until the early prewarming is released
        safeAwait(earlyPrewarmingBlocked);

        // make the source node wait at least `minWaitInMillis` before we release the prewarming, so we can then verify prewarm metric
        final var sourceThreadPool = internalCluster().getInstance(ThreadPool.class, sourceNode);
        final long start = sourceThreadPool.rawRelativeTimeInMillis();
        final long minWaitInMillis = randomLongBetween(10, 100);
        assertTrue(waitUntil(() -> sourceThreadPool.rawRelativeTimeInMillis() - start >= minWaitInMillis));

        releaseEarlyPrewarming.countDown();
        ensureGreen(indexName);

        assertTrue("target replies to the prewarm only once its early prewarming has completed", earlyPrewarmingDoneAtPrewarmReply.get());
        assertTrue(
            "source sends the handoff after the prewarm reply (due to the long `PREWARM_WAIT_TIMEOUT_SETTING`)",
            prewarmRepliedAtHandoff.get()
        );
        final double recordedWaitInSeconds = assertPrewarmWaitOutcome(sourceNode, PrewarmWaitOutcome.COMPLETED);
        assertThat(
            "recorded wait covers the time the prewarm was held",
            recordedWaitInSeconds,
            greaterThanOrEqualTo(minWaitInMillis / 1000.0)
        );
    }

    // verify that the source stops waiting for the prewarm reply once the prewarm wait timeout expires and proceeds with the handoff
    public void testRelocationSourceProceedsWithHandoffAfterPrewarmWaitTimeout() {
        startMasterOnlyNode();
        final var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            // disable hollow shards as we don't prewarm cache during relocation for to-be-hollowed shards
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            // set to a small value so we do not wait too much in the test
            .put(PREWARM_WAIT_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMillis(10))
            .build();

        final var sourceNode = startIndexNode(nodeSettings);
        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        ensureGreen(indexName);
        indexDocs(indexName, randomIntBetween(100, 1000));
        flush(indexName);

        final var targetNode = startIndexNode(nodeSettings);
        ensureStableCluster(3);

        // hold the early prewarming on the target, so that it cannot reply to the prewarm on time
        final var releaseEarlyPrewarming = new CountDownLatch(1);
        getSharedBlobCacheWarmingService(targetNode).addBeforeWarmingStartsListener(type -> {
            if (type == Type.INDEXING_EARLY) {
                safeAwait(releaseEarlyPrewarming);
            }
        });

        final var prewarmReplied = new CountDownLatch(1);
        final var prewarmRepliedAtHandoff = new AtomicBoolean();
        final var handoffReceived = new CountDownLatch(1);
        final var targetTransportService = MockTransportService.getInstance(targetNode);
        targetTransportService.addRequestHandlingBehavior(
            PREWARM_RELOCATION_ACTION_NAME,
            (handler, request, channel, task) -> handler.messageReceived(
                request,
                // corresponds to when the target is about to reply to the `prewarm` request (with a response or a failure)
                new TestTransportChannel(ActionListener.runBefore(new ChannelActionListener<>(channel), prewarmReplied::countDown)),
                task
            )
        );
        targetTransportService.addRequestHandlingBehavior(PRIMARY_CONTEXT_HANDOFF_ACTION_NAME, (handler, request, channel, task) -> {
            // corresponds to when the target is about to receive the `primary_context_handoff` request
            prewarmRepliedAtHandoff.set(prewarmReplied.getCount() == 0);
            handoffReceived.countDown();
            handler.messageReceived(request, channel, task);
        });

        // trigger a relocation (note we only have 2 index nodes, so index has to move to `targetNode`)
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceNode), indexName);

        // the early prewarming is still held, so the handoff can only arrive once the source has stopped waiting for the prewarm reply
        safeAwait(handoffReceived);
        assertFalse("source sends the handoff without the prewarm reply after the timeout", prewarmRepliedAtHandoff.get());
        assertPrewarmWaitOutcome(sourceNode, PrewarmWaitOutcome.TIMED_OUT);

        releaseEarlyPrewarming.countDown();
        ensureGreen(indexName);
        // the late prewarm reply is ignored by the source, but wait for it so no request is in flight when the test ends
        safeAwait(prewarmReplied);
    }

    // verify that the source stops waiting as soon as the prewarm fails (before the timeout) and proceeds with the handoff
    public void testRelocationSourceProceedsWithHandoffWhenPrewarmFails() {
        startMasterOnlyNode();
        final var nodeSettings = Settings.builder()
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), CACHE_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), REGION_SIZE.getStringRep())
            // disable hollow shards as we don't prewarm cache during relocation for to-be-hollowed shards
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            // set to be high enough so the handoff can only arrive because the source stopped waiting upon the prewarm failure
            .put(PREWARM_WAIT_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMinutes(1))
            .build();

        final var sourceNode = startIndexNode(nodeSettings);
        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        ensureGreen(indexName);
        indexDocs(indexName, randomIntBetween(100, 1000));
        flush(indexName);

        final var targetNode = startIndexNode(nodeSettings);
        ensureStableCluster(3);

        final var prewarmFailed = new AtomicBoolean();
        final var prewarmFailedAtHandoff = new AtomicBoolean();
        final var handoffReceived = new CountDownLatch(1);
        final var targetTransportService = MockTransportService.getInstance(targetNode);
        targetTransportService.addRequestHandlingBehavior(PREWARM_RELOCATION_ACTION_NAME, (handler, request, channel, task) -> {
            // the target responds to the `prewarm` request with a failure
            prewarmFailed.set(true);
            channel.sendResponse(new ElasticsearchException("simulated prewarm failure"));
        });

        targetTransportService.addRequestHandlingBehavior(PRIMARY_CONTEXT_HANDOFF_ACTION_NAME, (handler, request, channel, task) -> {
            // corresponds to when the target is about to receive the `primary_context_handoff` request
            prewarmFailedAtHandoff.set(prewarmFailed.get());
            handoffReceived.countDown();
            handler.messageReceived(request, channel, task);
        });

        // trigger a relocation (note we only have 2 index nodes, so index has to move to `targetNode`)
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceNode), indexName);

        safeAwait(handoffReceived);
        assertTrue("source sends the handoff after the prewarm failure, without waiting for the timeout", prewarmFailedAtHandoff.get());
        assertPrewarmWaitOutcome(sourceNode, PrewarmWaitOutcome.FAILED);

        ensureGreen(indexName);
    }

    private static double assertPrewarmWaitOutcome(String node, PrewarmWaitOutcome expectedOutcome) {
        final var telemetry = getTelemetryPlugin(node);
        telemetry.collect();
        final var measurements = telemetry.getDoubleHistogramMeasurement(RELOCATION_SOURCE_PREWARM_WAIT_TIME_METRIC_IN_SECONDS);
        assertThat(measurements, hasSize(1));
        assertThat(measurements.get(0).attributes(), equalTo(Map.of(PREWARM_WAIT_OUTCOME_ATTRIBUTE_KEY, expectedOutcome.attributeValue())));
        return measurements.get(0).getDouble();
    }

    /**
     * Expects the cache warming completion line from {@link SharedBlobCacheWarmingService} (shard/merge warmers log
     * {@code "{} {} warming completed in {} ms ..."}). Production code logs at DEBUG when the run is under 5s and at
     * INFO otherwise, so we accept either level to avoid flaky CI on slow machines.
     */
    private static MockLog.LoggingExpectation expectCacheWarmingCompleteEvent(Type type) {
        final String messagePattern = Strings.format("* %s warming completed in *", type);
        final String loggerName = SharedBlobCacheWarmingService.class.getCanonicalName();
        final String expectationName = Strings.format("notifies that %s warming completed", type);
        return new MockLog.LoggingExpectation() {
            private final CountDownLatch seenLatch = new CountDownLatch(1);

            @Override
            public void match(LogEvent event) {
                if (event.getLoggerName().equals(loggerName) == false) {
                    return;
                }
                if (event.getLevel() != Level.DEBUG && event.getLevel() != Level.INFO) {
                    return;
                }
                if (Regex.simpleMatch(messagePattern, event.getMessage().getFormattedMessage())) {
                    seenLatch.countDown();
                }
            }

            @Override
            public void assertMatched() {
                assertThat("expected to see " + expectationName + " but did not", seenLatch.getCount(), equalTo(0L));
            }

            @Override
            public void awaitMatched(long millis) throws InterruptedException {
                assertThat(
                    "expected to see " + expectationName + " but did not",
                    seenLatch.await(millis, TimeUnit.MILLISECONDS),
                    equalTo(true)
                );
            }
        };
    }

    private void blockAccessToGenerationBeforePostHandoffPreWarmingStarts(String node, long generationToBlock) {
        getSharedBlobCacheWarmingService(node).addBeforeWarmingStartsListener(warmingType -> {
            logger.info("Disabling object store access to generation {}", generationToBlock);
            if (Type.INDEXING == warmingType) {
                String pattern = ".*" + BccBlob.blobNameFromGeneration(generationToBlock) + ".*";
                final var mockRepositoryB = getObjectStoreMockRepository(getObjectStoreService(node));
                // set exception filename pattern FIRST, before toggling IO exceptions for the repo
                mockRepositoryB.setRandomIOExceptionPattern(pattern);
                mockRepositoryB.setRandomControlIOExceptionRate(1.0);
                mockRepositoryB.setRandomDataFileIOExceptionRate(1.0);
                mockRepositoryB.setMaximumNumberOfFailures(Long.MAX_VALUE);
            }
        });
    }

    private void failObjectStoreAndFetchFromIndexingNodeAfterPrewarming(String indexName, String node, Type type) {
        final long generationToBlock = findIndexShard(indexName).commitStats().getGeneration();
        final var mockRepository = getObjectStoreMockRepository(getObjectStoreService(node));
        final var transportService = MockTransportService.getInstance(node);
        runOnWarmingComplete(node, type, ActionListener.running(() -> {
            logger.info("--> fail object store repository after warming");
            // set exception filename pattern FIRST, before toggling IO exceptions for the repo
            mockRepository.setRandomIOExceptionPattern(".*" + BccBlob.blobNameFromGeneration(generationToBlock) + ".*");
            mockRepository.setRandomControlIOExceptionRate(1.0);
            mockRepository.setRandomDataFileIOExceptionRate(1.0);
            mockRepository.setMaximumNumberOfFailures(Long.MAX_VALUE);
            transportService.addSendBehavior((connection, requestId, action, request, options) -> {
                if (action.equals(TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]")) {
                    assert false : "should not have sent a request for VBCC data to the indexing node but sent request " + request;
                }
                connection.sendRequest(requestId, action, request, options);
            });
        }));
    }

    private static void runOnWarmingComplete(String node, Type type, ActionListener<CompletedWarmingDetails> listener) {
        final var warmingService = getSharedBlobCacheWarmingService(node);
        warmingService.addWarmingCompletedListener(listener.delegateFailure((l, results) -> {
            if (type.equals(results.type())) {
                l.onResponse(results);
            }
        }));
    }

    private static ObservableSharedBlobCacheWarmingService getSharedBlobCacheWarmingService(String node) {
        return (ObservableSharedBlobCacheWarmingService) getTestStatelessPlugin(node).getSharedBlobCacheWarmingService();
    }

    private static TestStatelessPlugin getTestStatelessPlugin(String node) {
        return internalCluster().getInstance(PluginsService.class, node)
            .filterPlugins(TestStatelessPlugin.class)
            .findFirst()
            .orElseThrow(() -> new AssertionError(TestStatelessPlugin.class.getName() + " plugin not found"));
    }

    public static class TestStatelessPlugin extends TestUtils.StatelessPluginWithTrialLicense {

        private final Settings nodeSettings;

        public TestStatelessPlugin(Settings settings) {
            super(settings);
            this.nodeSettings = settings;
        }

        @Override
        public List<Setting<?>> getSettings() {
            final var settings = new ArrayList<>(super.getSettings());
            // Not registered by StatelessPlugin itself, and it defaults to 0, i.e. nothing is warmed. Tests that need search recovery
            // warming to actually fetch anything have to register it and then set it, see DefaultWarmingRatioProviderFactory.
            settings.add(DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING);
            return List.copyOf(settings);
        }

        @Override
        protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
            StatelessSharedBlobCacheService cacheService,
            ThreadPool threadPool,
            TelemetryProvider telemetryProvider,
            ClusterSettings clusterSettings,
            SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
        ) {
            // The base service is replaced by one that records every timeout calculation, since that is not observable otherwise.
            return new ObservableSharedBlobCacheWarmingService(
                cacheService,
                threadPool,
                telemetryProvider,
                clusterSettings,
                new RecordingSearchRecoveryTimeoutCalculationService(
                    cacheService,
                    threadPool,
                    clusterSettings,
                    nodeSettings,
                    JvmInfo.jvmInfo().getMem().getHeapMax()
                )
            );
        }

        @Override
        protected StatelessSharedBlobCacheService createSharedBlobCacheService(
            NodeEnvironment nodeEnvironment,
            Settings settings,
            ThreadPool threadPool,
            BlobCacheMetrics blobCacheMetrics,
            ClusterService clusterService,
            IndicesService indicesService,
            PluggableDirectoryMetricsHolder<BlobStoreCacheDirectoryMetrics> metricHolder
        ) {
            MaybeNoFreeRegionForWarmingStatelessSharedBlobCacheService maybeNoFreeRegionForWarmingBlobCacheService =
                new MaybeNoFreeRegionForWarmingStatelessSharedBlobCacheService(
                    nodeEnvironment,
                    settings,
                    threadPool,
                    blobCacheMetrics,
                    clusterService,
                    indicesService,
                    metricHolder
                );
            return maybeNoFreeRegionForWarmingBlobCacheService;
        }
    }

    private static class MaybeNoFreeRegionForWarmingStatelessSharedBlobCacheService extends StatelessSharedBlobCacheService {
        private final AtomicBoolean noFreeRegionForWarming = new AtomicBoolean(false);

        MaybeNoFreeRegionForWarmingStatelessSharedBlobCacheService(
            NodeEnvironment environment,
            Settings settings,
            ThreadPool threadPool,
            BlobCacheMetrics blobCacheMetrics,
            ClusterService clusterService,
            IndicesService indicesService,
            PluggableDirectoryMetricsHolder<BlobStoreCacheDirectoryMetrics> metricHolder
        ) {
            super(environment, settings, threadPool, blobCacheMetrics, clusterService, indicesService, metricHolder);
        }

        @Override
        public void maybeFetchRange(
            FileCacheKey cacheKey,
            int region,
            ByteRange range,
            long blobLength,
            RangeMissingHandler writer,
            Executor fetchExecutor,
            long timestampMillis,
            boolean awaitPendingFill,
            ActionListener<Boolean> listener
        ) {
            if (noFreeRegionForWarming.get()) {
                // Simulate no free region
                listener.onResponse(false);
            } else {
                super.maybeFetchRange(
                    cacheKey,
                    region,
                    range,
                    blobLength,
                    writer,
                    fetchExecutor,
                    timestampMillis,
                    awaitPendingFill,
                    listener
                );
            }
        }
    }

    // overload this to allow unsafe usage
    public static <T> T safeAwait(SubscribableListener<T> listener) {
        final var future = new UnsafePlainActionFuture<T>(ThreadPool.Names.GENERIC);
        listener.addListener(future);
        return safeGet(future);
    }

    private static void disableTransportBlocking(String node) {
        MockTransportService.getInstance(node)
            .addSendBehavior(
                (connection, requestId, action, request, options) -> connection.sendRequest(requestId, action, request, options)
            );
    }

    private static void stopFailingObjectStore(String node) {
        var mockRepository = getObjectStoreMockRepository(getObjectStoreService(node));
        mockRepository.setRandomControlIOExceptionRate(0.0);
        mockRepository.setRandomDataFileIOExceptionRate(0.0);
    }

    private static void ensureSearchHits(String indexName, long totalDocs) {
        var res = prepareSearch(indexName).setSize((int) totalDocs).get();
        try {
            assertEquals(totalDocs, res.getHits().getHits().length);
        } finally {
            res.decRef();
        }
    }
}
