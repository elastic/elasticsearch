/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.apache.logging.log4j.Level;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.CountDownActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.ClusterStateUpdateTask;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.coordination.ApplyCommitRequest;
import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.elasticsearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.MergePolicyConfig;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.shard.IllegalIndexShardStateException;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.index.store.PluggableDirectoryMetricsHolder;
import org.elasticsearch.index.store.SelfAccountingIndexInput;
import org.elasticsearch.index.store.StoreMetrics;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.cluster.IndicesClusterStateService;
import org.elasticsearch.indices.recovery.RecoveryClusterStateDelayListeners;
import org.elasticsearch.indices.recovery.StatelessPrimaryRelocationAction;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.snapshots.mockstore.MockRepository;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.InternalSettingsPlugin;
import org.elasticsearch.test.MockIndexEventListener;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.test.transport.StubbableTransport;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.TestTransportChannel;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.TestStatelessPlugin;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.action.GetVirtualBatchedCompoundCommitChunkRequest;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationRequest;
import org.elasticsearch.xpack.stateless.action.TransportGetVirtualBatchedCompoundCommitChunkAction;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeoutCalculationService;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.cache.WarmingRatioProvider;
import org.elasticsearch.xpack.stateless.cache.WarmingTargets;
import org.elasticsearch.xpack.stateless.cache.WarmingType;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.BlobUploadSource;
import org.elasticsearch.xpack.stateless.commits.HollowShardsService;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.TestStatelessCommitService;
import org.elasticsearch.xpack.stateless.engine.HollowIndexEngine;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.IndexBlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreTestUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.elasticsearch.blobcache.BlobCacheUtils.toIntBytes;
import static org.elasticsearch.index.query.QueryBuilders.matchAllQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.stateless.commits.HollowShardsService.SETTING_HOLLOW_INGESTION_TTL;
import static org.elasticsearch.xpack.stateless.commits.HollowShardsService.STATELESS_HOLLOW_INDEX_SHARDS_ENABLED;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreTestUtils.getObjectStoreMockRepository;
import static org.elasticsearch.xpack.stateless.recovery.SlowRelocationLogger.MAX_SLOW_OPERATION_THREAD_DUMPS;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationAction.ID_LOOKUP_RECENCY_THRESHOLD_SETTING;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationAction.SLOW_RELOCATION_THRESHOLD_SETTING;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationAction.START_RELOCATION_ACTION_NAME;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationHandoffAction.PRIMARY_CONTEXT_HANDOFF_ACTION_NAME;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationPrewarmAction.PREWARM_RELOCATION_ACTION_NAME;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.oneOf;
import static org.hamcrest.Matchers.sameInstance;

public class IndexingShardRelocationIT extends AbstractStatelessPluginIntegTestCase {

    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(StatelessTestPlugin.class);
        plugins.add(MockRepository.Plugin.class);
        plugins.add(MockIndexEventListener.TestPlugin.class);
        plugins.add(InternalSettingsPlugin.class);
        return List.copyOf(plugins);
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK);
    }

    public void testRelocatingIndexShards() throws Exception {
        startMasterOnlyNode();
        final var numShards = randomIntBetween(1, 3);
        final var indexNodes = startIndexNodes(Math.max(2, numShards));

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(numShards, 0).build());
        ensureGreen(indexName);

        final ClusterStateListener verifyGreenListener = event -> {
            // ensure that the master remains unchanged, and the index remains green, throughout the test
            assertTrue(event.localNodeMaster());
            final var indexRoutingTable = event.state().routingTable().index(indexName);
            assertEquals(numShards, indexRoutingTable.size());
            for (int i = 0; i < numShards; i++) {
                final var indexShardRoutingTable = indexRoutingTable.shard(i);
                assertEquals(1, indexShardRoutingTable.size());
                assertThat(
                    indexRoutingTable.prettyPrint(),
                    indexShardRoutingTable.primaryShard().state(),
                    oneOf(ShardRoutingState.STARTED, ShardRoutingState.RELOCATING)
                );
            }
        };

        final var masterNodeClusterService = internalCluster().getCurrentMasterNodeInstance(ClusterService.class);
        masterNodeClusterService.addListener(verifyGreenListener);

        try {
            final AtomicInteger docIdGenerator = new AtomicInteger();
            final IntConsumer docIndexer = numDocs -> {
                var bulkRequest = client().prepareBulk();
                for (int i = 0; i < numDocs; i++) {
                    bulkRequest.add(
                        new IndexRequest(indexName).id("doc-" + docIdGenerator.incrementAndGet())
                            .source("field", randomUnicodeOfCodepointLengthBetween(1, 25))
                    );
                }
                assertNoFailures(bulkRequest.get(TimeValue.timeValueSeconds(10)));
            };

            docIndexer.accept(between(1, 100));
            if (randomBoolean()) {
                flush(indexName);
            }

            final var initialPrimaryTerms = getPrimaryTerms(client(), indexName);

            final int iters = randomIntBetween(5, 10);
            for (int i = 0; i < iters; i++) {

                final var nodeToRemove = indexNodes.get(i % indexNodes.size());

                final AtomicBoolean running = new AtomicBoolean(true);

                final Thread[] threads = new Thread[scaledRandomIntBetween(1, 3)];
                for (int j = 0; j < threads.length; j++) {
                    threads[j] = new Thread(() -> {
                        while (running.get()) {
                            docIndexer.accept(between(1, 20));
                        }
                    });
                    threads[j].start();
                }

                try {
                    logger.info("--> excluding [{}]", nodeToRemove);
                    updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", nodeToRemove), indexName);
                    internalCluster().awaitNodeVacated(indexName, nodeToRemove);
                } finally {
                    running.set(false);
                    for (Thread thread : threads) {
                        thread.join();
                    }
                }

                assertArrayEquals(initialPrimaryTerms, getPrimaryTerms(client(), indexName));

                for (String indexNode : indexNodes) {
                    assertNodeHasNoCurrentRecoveries(indexNode);
                }

                if (randomBoolean()) {
                    docIndexer.accept(between(1, 10));
                }

                // verify all docs are present without needing input from a search node
                var bulkRequest = client().prepareBulk();
                for (int docId = 1; docId < docIdGenerator.get(); docId++) {
                    bulkRequest.add(new IndexRequest(indexName).id("doc-" + docId).create(true).source(Map.of()));
                }
                var bulkResponse = bulkRequest.get(TimeValue.timeValueSeconds(10));
                for (BulkItemResponse bulkResponseItem : bulkResponse.getItems()) {
                    assertEquals(RestStatus.CONFLICT, bulkResponseItem.status());
                }
            }
        } finally {
            masterNodeClusterService.removeListener(verifyGreenListener);
        }
    }

    public void testPrewarmAndHandoffTaskAreChildrenOfStartRelocationTask() throws Exception {
        startMasterOnlyNode();
        final var nodeSettings = Settings.builder().put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false).build();
        final var sourceNode = startIndexNode(nodeSettings);
        final var indexName = randomIdentifier();
        createIndex(indexName, 1, 0);
        ensureGreen(indexName);
        indexDocs(indexName, randomIntBetween(20, 50));
        flush(indexName);
        final var shardId = new ShardId(resolveIndex(indexName), 0);
        final var commitService = internalCluster().getInstance(StatelessCommitService.class, sourceNode);
        final var indexShard = internalCluster().getInstance(IndicesService.class, sourceNode)
            .indexServiceSafe(shardId.getIndex())
            .getShard(shardId.id());
        final long flushedGen = indexShard.getEngineOrNull().getLastCommittedSegmentInfos().getGeneration();
        commitService.ensureMaxGenerationToUploadForFlush(shardId, flushedGen);

        final var uploadedGenerationListener = new PlainActionFuture<Void>();
        commitService.addListenerForUploadedGeneration(shardId, flushedGen, uploadedGenerationListener);
        safeGet(uploadedGenerationListener);
        assertThat(commitService.getLatestUploadedBcc(shardId), notNullValue());

        final var targetNode = startIndexNode(nodeSettings);
        final var parentTaskId = new AtomicReference<Long>();
        final var prewarm = new CountDownLatch(1);
        final var handoff = new CountDownLatch(1);
        final var targetTransportService = MockTransportService.getInstance(targetNode);
        final var sourceTransportService = MockTransportService.getInstance(sourceNode);
        sourceTransportService.addRequestHandlingBehavior(START_RELOCATION_ACTION_NAME, (handler, request, channel, task) -> {
            parentTaskId.set(task.getId());
            handler.messageReceived(request, channel, task);
        });
        targetTransportService.addRequestHandlingBehavior(PREWARM_RELOCATION_ACTION_NAME, (handler, request, channel, task) -> {
            assertThat(task.getParentTaskId().getId(), equalTo(parentTaskId.get()));
            prewarm.countDown();
            handler.messageReceived(request, channel, task);
        });
        targetTransportService.addRequestHandlingBehavior(PRIMARY_CONTEXT_HANDOFF_ACTION_NAME, (handler, request, channel, task) -> {
            assertThat(task.getParentTaskId().getId(), equalTo(parentTaskId.get()));
            handoff.countDown();
            handler.messageReceived(request, channel, task);
        });

        try {
            updateIndexSettings(Settings.builder().put(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", sourceNode), indexName);
            safeAwait(prewarm);
            safeAwait(handoff);
        } finally {
            targetTransportService.clearAllRules();
        }

        ensureGreen(indexName);
        assertEquals(Set.of(targetNode), internalCluster().nodesInclude(indexName));
    }

    public void testStalePrewarmRequestIsRejected() throws Exception {
        startMasterOnlyNode();
        final var nodeSettings = Settings.builder()
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            // the source does not wait for the delayed prewarm and moves on to the handoff
            .put(StatelessPrimaryRelocationSourceService.PREWARM_WAIT_TIMEOUT_SETTING.getKey(), TimeValue.ZERO)
            .build();
        final var sourceNode = startIndexNode(nodeSettings);
        final var targetNode = startIndexNode(nodeSettings);

        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).put(IndexMetadata.INDEX_ROUTING_REQUIRE_GROUP_PREFIX + "._name", sourceNode).build());
        ensureGreen(indexName);
        indexDocs(indexName, randomIntBetween(10, 30));
        flush(indexName);
        final var index = resolveIndex(indexName);

        // Hold the first relocation's prewarm request on the target until that relocation has failed and been retried.
        final var staleAllocationId = new AtomicReference<String>();
        final var prewarmReceived = new CountDownLatch(1);
        final var releaseStalePrewarm = new SubscribableListener<Void>();
        final var stalePrewarmFailure = new PlainActionFuture<Exception>();
        final var targetTransportService = MockTransportService.getInstance(targetNode);
        targetTransportService.addRequestHandlingBehavior(PREWARM_RELOCATION_ACTION_NAME, (handler, request, channel, task) -> {
            final var targetAllocationId = ((TransportStatelessPrimaryRelocationPrewarmAction.Request) request).targetAllocationId();
            if (staleAllocationId.compareAndSet(null, targetAllocationId) == false) {
                handler.messageReceived(request, channel, task);
                return;
            }
            prewarmReceived.countDown();
            releaseStalePrewarm.addListener(ActionListener.running(() -> {
                final var observingChannel = new TestTransportChannel(ActionListener.wrap(r -> {
                    stalePrewarmFailure.onFailure(new IllegalStateException("expected stale prewarm to fail, got response: " + r));
                    channel.sendResponse(r);
                }, e -> {
                    stalePrewarmFailure.onResponse(e);
                    channel.sendResponse(e);
                }));
                try {
                    handler.messageReceived(request, observingChannel, task);
                } catch (Exception e) {
                    observingChannel.sendResponse(e);
                }
            }));
        });

        // Drop the connection when the source sends the first relocation's primary context handoff, to cause a relocation failure.
        final var handoffFailed = new AtomicBoolean();
        final var sourceTransportService = MockTransportService.getInstance(sourceNode);
        sourceTransportService.addSendBehavior(targetTransportService, (connection, requestId, action, request, options) -> {
            if (PRIMARY_CONTEXT_HANDOFF_ACTION_NAME.equals(action) && handoffFailed.compareAndSet(false, true)) {
                // Only fail the relocation once the target has received its prewarm request, so that the retried
                // relocation's prewarm request cannot be handled first and be mistaken for the stale one.
                safeAwait(prewarmReceived);
                throw new ConnectTransportException(connection.getNode(), "DISCONNECT: failed " + action + " request");
            }
            connection.sendRequest(requestId, action, request, options);
        });

        // Hold the primary context handoff of the retried relocation, so that the replacement shard copy is still
        // peer-recovering when the stale prewarm request is handled.
        final var replacementHandoffHeld = new CountDownLatch(1);
        final var releaseReplacementHandoff = new SubscribableListener<Void>();
        internalCluster().getInstance(MockIndexEventListener.TestEventListener.class, targetNode).setNewDelegate(new IndexEventListener() {
            @Override
            public void beforeIndexShardRecovery(IndexShard indexShard, IndexSettings indexSettings, ActionListener<Void> listener) {
                if (indexShard.shardId().getIndex().equals(index)
                    && staleAllocationId.get() != null
                    && indexShard.routingEntry().allocationId().getId().equals(staleAllocationId.get()) == false) {
                    replacementHandoffHeld.countDown();
                    releaseReplacementHandoff.addListener(listener);
                } else {
                    listener.onResponse(null);
                }
            }
        });

        try {
            updateIndexSettings(Settings.builder().put(IndexMetadata.INDEX_ROUTING_REQUIRE_GROUP_PREFIX + "._name", targetNode), indexName);
            safeAwait(prewarmReceived);
            safeAwait(replacementHandoffHeld);

            assertTrue(handoffFailed.get());
            final var replacementShard = findIndexShard(index, 0, targetNode);
            assertThat(replacementShard.routingEntry().allocationId().getId(), not(equalTo(staleAllocationId.get())));
            assertThat(replacementShard.state(), equalTo(IndexShardState.RECOVERING));

            releaseStalePrewarm.onResponse(null);
            final Exception failure = safeGet(stalePrewarmFailure);
            assertThat(failure, instanceOf(ShardNotFoundException.class));
            // the stale request was handled while the replacement shard copy was still in place
            assertThat(findIndexShard(index, 0, targetNode), sameInstance(replacementShard));
        } finally {
            sourceTransportService.clearAllRules();
            targetTransportService.clearAllRules();
            releaseReplacementHandoff.onResponse(null);
            releaseStalePrewarm.onResponse(null);
        }
        ensureGreen(indexName);
    }

    public void testFailedRelocatingIndexShardHasNoCurrentRecoveries() {
        startMasterOnlyNode();
        final var indexNodeA = startIndexNode();

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        indexDocs(indexName, between(1, 100));
        refresh(indexName);

        final var indexNodeB = startIndexNode();
        ensureStableCluster(3); // with master node

        ObjectStoreService objectStoreService = getObjectStoreService(indexNodeB);
        MockRepository repository = ObjectStoreTestUtils.getObjectStoreMockRepository(objectStoreService);
        repository.setRandomControlIOExceptionRate(1.0);
        repository.setRandomDataFileIOExceptionRate(1.0);

        logger.info("--> excluding [{}]", indexNodeA);
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", indexNodeA), indexName);
        // The shard fails to be relocated to indexNodeB and finally stays green on indexNodeA
        ensureGreen(indexName);
        assertNodeHasNoCurrentRecoveries(indexNodeA);
        assertNodeHasNoCurrentRecoveries(indexNodeB);
    }

    public void testRelocateNonexistentIndexShard() throws Exception {
        startMasterOnlyNode();
        final var numShards = 1;
        final var indexNodes = startIndexNodes(2);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(numShards, 0).put("index.routing.allocation.require._name", indexNodes.get(0)).build());
        ensureGreen(indexName);

        indexDocs(indexName, between(1, 100));
        refresh(indexName);

        final var transportService = MockTransportService.getInstance(indexNodes.get(0));
        final var delayedRequestFuture = new PlainActionFuture<Runnable>();
        final var delayedRequestFutureOnce = ActionListener.assertOnce(delayedRequestFuture);
        transportService.addRequestHandlingBehavior(
            START_RELOCATION_ACTION_NAME,
            (handler, request, channel, task) -> delayedRequestFutureOnce.onResponse(
                () -> ActionListener.run(new ChannelActionListener<>(channel), l -> handler.messageReceived(request, channel, task))
            )
        );

        updateIndexSettings(Settings.builder().put("index.routing.allocation.require._name", indexNodes.get(1)), indexName);

        assertNotNull(delayedRequestFuture.get(10, TimeUnit.SECONDS));
        transportService.clearInboundRules();

        final var masterClusterService = internalCluster().getCurrentMasterNodeInstance(ClusterService.class);
        final var masterServiceBarrier = new CyclicBarrier(2);
        masterClusterService.submitUnbatchedStateUpdateTask("blocking", new ClusterStateUpdateTask() {
            @Override
            public ClusterState execute(ClusterState currentState) {
                safeAwait(masterServiceBarrier);
                safeAwait(masterServiceBarrier);
                return currentState;
            }

            @Override
            public void onFailure(Exception e) {
                throw new AssertionError(e);
            }
        });
        safeAwait(masterServiceBarrier); // wait for master service to be blocked, so the shard cannot be reallocated after failure

        final var index = masterClusterService.state().metadata().getProject().index(indexName).getIndex();
        final var indicesService = internalCluster().getInstance(IndicesService.class, indexNodes.get(0));
        final var indexShard = indicesService.indexService(index).getShard(0);
        indexShard.failShard("test", new ElasticsearchException("test"));
        assertBusy(() -> assertNull(indicesService.getShardOrNull(indexShard.shardId())));

        delayedRequestFuture.get().run(); // release relocation request which will fail because the shard is no longer there
        safeAwait(masterServiceBarrier); // release master service to restart allocation process

        ensureGreen(indexName);
    }

    public void testRetryIndexShardRelocation() throws Exception {
        startMasterOnlyNode();
        final var numShards = 1;
        final var indexNodes = startIndexNodes(2);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(numShards, 0).put("index.routing.allocation.require._name", indexNodes.get(0)).build());
        ensureGreen(indexName);

        indexDocs(indexName, between(1, 100));
        refresh(indexName);

        final var transportService = MockTransportService.getInstance(indexNodes.get(0));
        final var allAttemptsFuture = new PlainActionFuture<Void>();
        final var attemptListener = new CountDownActionListener(
            MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.get(Settings.EMPTY),
            allAttemptsFuture
        );
        transportService.addRequestHandlingBehavior(
            START_RELOCATION_ACTION_NAME,
            (handler, request, channel, task) -> ActionListener.completeWith(attemptListener, () -> {
                channel.sendResponse(new ElasticsearchException("simulated"));
                return null;
            })
        );

        updateIndexSettings(Settings.builder().put("index.routing.allocation.require._name", indexNodes.get(1)), indexName);
        allAttemptsFuture.get(10, TimeUnit.SECONDS);

        ensureGreen(indexName);
        assertEquals(Set.of(indexNodes.get(0)), internalCluster().nodesInclude(indexName));

        internalCluster().stopNode(indexNodes.get(0));
        ensureGreen(indexName);
        assertEquals(Set.of(indexNodes.get(1)), internalCluster().nodesInclude(indexName));
    }

    public void testFailureAfterPrimaryContextHandoff() throws Exception {
        startMasterOnlyNode();
        final var numShards = 1;
        final var indexNodes = startIndexNodes(2);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(numShards, 0).put("index.routing.allocation.require._name", indexNodes.get(0)).build());
        ensureGreen(indexName);

        indexDocs(indexName, between(1, 100));
        refresh(indexName);

        final var transportService = MockTransportService.getInstance(indexNodes.get(0));
        final var allAttemptsFuture = new PlainActionFuture<Void>();
        final var attemptListener = new CountDownActionListener(1, allAttemptsFuture); // to assert that there's only one attempt
        transportService.addRequestHandlingBehavior(
            START_RELOCATION_ACTION_NAME,
            (handler, request, channel, task) -> ActionListener.run(
                new ChannelActionListener<>(channel).<TransportResponse>delegateFailure((l, r) -> {
                    attemptListener.onResponse(null);
                    l.onFailure(new ElasticsearchException("simulated"));
                }),
                l -> handler.messageReceived(request, new TestTransportChannel(l), task)
            )
        );

        updateIndexSettings(Settings.builder().put("index.routing.allocation.require._name", indexNodes.get(1)), indexName);
        allAttemptsFuture.get(10, TimeUnit.SECONDS);

        // the failure happens after the primary context handoff, so it causes both copies to fail, and then the primary initializes from
        // scratch on the correct node
        ensureGreen(indexName);
        assertEquals(Set.of(indexNodes.get(1)), internalCluster().nodesInclude(indexName));
    }

    /// A primary relocation can fail after [StatelessCommitService#installUploadBoundListener] has installed the upload bound
    /// listener but before `markRelocating` pins the bound. Here `markRelocating` throws on the first attempt, which fails the
    /// relocation but not the source shard, so the handoff consumer fails the upload bound listener before `IndexShard#relocated`
    /// releases the operation permits. The listener must then be cleared from the same shard commit state, so that the retried
    /// relocation of the same shard instance can install its own listener and succeed.
    public void testRelocationFailureBeforeMarkRelocating() throws Exception {
        final Settings nodeSettings = disableIndexingDiskAndMemoryControllersNodeSettings();
        startMasterOnlyNode(nodeSettings);
        final String indexNode = startIndexNode(nodeSettings);
        startSearchNode(nodeSettings);
        ensureStableCluster(3);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);

        final int docCount = randomIntBetween(10, 100);
        indexDocs(indexName, docCount);
        flush(indexName);

        final IndexShard indexShard = findIndexShard(indexName);
        final var commitService = (TestStatelessCommitService) ((IndexEngine) indexShard.getEngineOrNull()).getStatelessCommitService();

        // Fail markRelocating on the first attempt only, before it completes the upload bound listener. The allocator then retries
        // the relocation, and its installUploadBoundListener checks the state left behind by the first attempt.
        final var simulatedFailure = new ElasticsearchException("simulated markRelocating failure");
        final var firstUploadBoundListener = new SubscribableListener<Long>();
        final var retriedOnSameShard = new SubscribableListener<Boolean>();
        final var installUploadBoundAttempts = new AtomicInteger();
        final var firstMarkRelocatingAttempt = new AtomicBoolean(true);
        commitService.setStrategy(new TestStatelessCommitService.Strategy() {
            @Override
            public void installUploadBoundListener(
                Runnable originalRunnable,
                IndexShard shard,
                SubscribableListener<Long> uploadBoundListener
            ) {
                if (installUploadBoundAttempts.incrementAndGet() == 1) {
                    uploadBoundListener.addListener(firstUploadBoundListener);
                } else {
                    retriedOnSameShard.onResponse(indexShard.state() != IndexShardState.CLOSED);
                    assertFalse(
                        "the failed upload bound listener must be cleared before the retry",
                        commitService.relocationUploadBoundIsInstalled(shard.shardId())
                    );
                }
                originalRunnable.run();
            }

            @Override
            public ActionListener<Void> markRelocating(
                Supplier<ActionListener<Void>> originalSupplier,
                ShardId shardId,
                long minRelocatedGeneration,
                ActionListener<Void> listener
            ) {
                if (firstMarkRelocatingAttempt.compareAndSet(true, false)) {
                    throw simulatedFailure;
                }
                return originalSupplier.get();
            }
        });

        final String newIndexNode = startIndexNode(nodeSettings);
        ensureStableCluster(4);

        try {
            ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(indexName, 0, indexNode, newIndexNode));
            assertThat(safeAwaitFailure(firstUploadBoundListener), sameInstance(simulatedFailure));

            assertTrue("the relocation is retried from the same shard instance", safeAwait(retriedOnSameShard));

            ensureGreen(indexName);
            assertThat(findIndexShard(indexName).routingEntry().currentNodeId(), equalTo(getNodeId(newIndexNode)));
        } finally {
            commitService.setStrategy(new TestStatelessCommitService.Strategy());
        }

        // A search shard recovering from the new primary still sees every document.
        setReplicaCount(1, indexName);
        ensureGreen(indexName);
        assertHitCount(prepareSearch(indexName).setSize(0).setTrackTotalHits(true), docCount);
    }

    public void testCommitGenerationOnRelocatingShardNeverGoesBackward() throws Exception {
        startMasterOnlyNode();
        var indexNodeA = startIndexNode();
        var indexNodeB = startIndexNode();

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).put("index.routing.allocation.require._name", indexNodeA).build());
        ensureGreen(indexName);

        indexDocs(indexName, between(1, 100));
        flush(indexName);

        IndexShard indexShard;

        indexShard = findIndexShard(indexName);
        var generationBeforeRelocation = indexShard.getEngineOrNull().getLastCommittedSegmentInfos().getGeneration();
        var metadataFilesBeforeRelocation = BlobStoreCacheDirectory.unwrapDirectory(indexShard.store().directory()).listAll();

        var relocationStarted = new CountDownLatch(1);
        var proceedWithRelocation = new CountDownLatch(1);

        var transportServiceSourceNode = MockTransportService.getInstance(indexNodeA);
        transportServiceSourceNode.addRequestHandlingBehavior(START_RELOCATION_ACTION_NAME, (handler, request, channel, task) -> {
            relocationStarted.countDown();
            safeAwait(proceedWithRelocation);
            handler.messageReceived(request, channel, task);
        });

        var mockRepositoryTargetNode = getObjectStoreMockRepository(getObjectStoreService(indexNodeB));
        // delay early cache prewarming to have it running (concurrently) with relocation
        // pre-warming reads the latest BCC blob and that we're blocking that read
        mockRepositoryTargetNode.setBlockOnAnyFiles();

        updateIndexSettings(Settings.builder().put("index.routing.allocation.require._name", indexNodeB), indexName);

        // early cache prewarming on target node scheduled or started
        safeAwait(relocationStarted);

        // add more commit on source shard before it gets block for primary context relocation
        var newCommits = randomIntBetween(1, 10);
        for (int i = 0; i < newCommits; i++) {
            indexDocs(indexName, between(1, 100));
            assertNoFailures(indicesAdmin().prepareRefresh(indexName).get());
            if (randomBoolean()) {
                assertNoFailures(indicesAdmin().prepareFlush(indexName).get());
            }
            if (rarely()) {
                assertNoFailures(indicesAdmin().prepareForceMerge().setMaxNumSegments(1).get());
            }
        }

        mockRepositoryTargetNode.unblock();
        proceedWithRelocation.countDown();

        ensureGreen(indexName);
        assertEquals(Set.of(indexNodeB), internalCluster().nodesInclude(indexName));

        indexShard = findIndexShard(indexName);
        var generationAfterRelocation = indexShard.getEngineOrNull().getLastCommittedSegmentInfos().getGeneration();
        var metadataFilesAfterRelocation = BlobStoreCacheDirectory.unwrapDirectory(indexShard.store().directory()).listAll();

        // assert that shard was not bootstrapped with old generation
        assertThat(generationAfterRelocation, greaterThan(generationBeforeRelocation));
        // assert that internal cache metadata files were not replaced by obsolete metadata files
        assertThat(metadataFilesAfterRelocation, not(equalTo(metadataFilesBeforeRelocation)));
    }

    public void testWaitForClusterStateToBeAppliedOnSourceNodeInPrimaryRelocation() throws Exception {
        startMasterOnlyNode();
        final var sourceNode = startIndexNode();
        String indexName = "test-index";
        createIndex(indexName, indexSettings(1, 0).build());
        ensureGreen(indexName);
        final List<IndexRequestBuilder> indexRequests = IntStream.range(0, between(10, 500))
            .mapToObj(n -> client().prepareIndex(indexName).setSource("foo", "bar"))
            .toList();
        indexRandom(randomBoolean(), true, true, indexRequests);
        assertThat(indicesAdmin().prepareFlush(indexName).get().getFailedShards(), equalTo(0));

        final var targetNode = startIndexNode();

        final long initialClusterStateVersion = clusterService().state().version();

        try (var recoveryClusterStateDelayListeners = new RecoveryClusterStateDelayListeners(initialClusterStateVersion)) {
            final var sourceNodeTransportService = MockTransportService.getInstance(sourceNode);
            sourceNodeTransportService.addRequestHandlingBehavior(
                Coordinator.COMMIT_STATE_ACTION_NAME,
                (handler, request, channel, task) -> {
                    assertThat(request, instanceOf(ApplyCommitRequest.class));
                    recoveryClusterStateDelayListeners.getClusterStateDelayListener(((ApplyCommitRequest) request).getVersion())
                        .addListener(ActionListener.wrap(ignored -> {
                            handler.messageReceived(request, channel, task);
                        }, e -> fail(e, "unexpected")));
                }
            );
            sourceNodeTransportService.addRequestHandlingBehavior(START_RELOCATION_ACTION_NAME, (handler, request, channel, task) -> {
                assertThat(request, instanceOf(StatelessPrimaryRelocationAction.Request.class));
                assertThat(
                    ((StatelessPrimaryRelocationAction.Request) request).clusterStateVersion(),
                    greaterThan(initialClusterStateVersion)
                );
                handler.messageReceived(
                    request,
                    new TestTransportChannel(
                        new ChannelActionListener<>(channel).delegateResponse((l, e) -> fail(e, "recovery should succeed on first attempt"))
                    ),
                    task
                );
                recoveryClusterStateDelayListeners.onStartRecovery();
            });
            recoveryClusterStateDelayListeners.addCleanup(sourceNodeTransportService::clearInboundRules);

            final var targetClusterService = internalCluster().getInstance(ClusterService.class, targetNode);
            final var startedRelocation = new AtomicBoolean();
            final ClusterStateListener clusterStateListener = event -> {
                final var sourceProceedListener = recoveryClusterStateDelayListeners.getClusterStateDelayListener(event.state().version());
                final var indexRoutingTable = event.state().routingTable().index(indexName);
                assertNotNull(indexRoutingTable);
                final var indexShardRoutingTable = indexRoutingTable.shard(0);
                if (indexShardRoutingTable.primaryShard().relocating() && startedRelocation.compareAndSet(false, true)) {
                    // this is the cluster state update which starts the recovery, so delay the primary node application until recovery
                    // has started
                    recoveryClusterStateDelayListeners.delayUntilRecoveryStart(sourceProceedListener);
                } else {
                    // this is some other cluster state update, so we must let it proceed now
                    sourceProceedListener.onResponse(null);
                }
            };
            targetClusterService.addListener(clusterStateListener);
            recoveryClusterStateDelayListeners.addCleanup(() -> targetClusterService.removeListener(clusterStateListener));

            updateIndexSettings(Settings.builder().put(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", sourceNode), indexName);
            ensureGreen(indexName);
        }
    }

    public void testRelocateIndexingShardWithActionFailures() throws Exception {
        startMasterOnlyNode();
        final String indexNodeA = startIndexNode();
        ensureStableCluster(2);
        final String indexName = "test";
        createIndex(indexName, indexSettings(1, 0).build());
        int numDocs = scaledRandomIntBetween(1, 10);
        indexDocs(indexName, numDocs);

        final String indexNodeB = startIndexNode();
        ensureStableCluster(3);

        String actionToBreak = randomBoolean() ? START_RELOCATION_ACTION_NAME : PRIMARY_CONTEXT_HANDOFF_ACTION_NAME;
        final CountDownLatch requestFailed = startBreakingActions(indexNodeA, indexNodeB, actionToBreak);

        logger.info("--> move primary shard from: {} to: {}", indexNodeA, indexNodeB);
        ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(indexName, 0, indexNodeA, indexNodeB));

        assertTrue(requestFailed.await(30, TimeUnit.SECONDS));
        stopBreakingActions(indexNodeA, indexNodeB);

        ensureGreen();
        // The nodes stats response can temporarily omit the target node because the mock disconnect
        // between index nodes is still reconnecting.
        assertBusy(() -> assertNodeHasNoCurrentRecoveries(indexNodeB));
        // Have to assertBusy here because sometimes the failed IndexShard lingers on indexNodeB
        assertBusy(() -> assertThat(findIndexShard(resolveIndex(indexName), 0).docStats().getCount(), equalTo((long) numDocs)));
    }

    private CountDownLatch startBreakingActions(String nodeA, String nodeB, String recoveryActionToBlock) {
        logger.info("--> will break requests between node [{}] & node [{}] for actions [{}]", nodeA, nodeB, recoveryActionToBlock);

        final MockTransportService nodeAMockTransportService = MockTransportService.getInstance(nodeA);
        final MockTransportService nodeBMockTransportService = MockTransportService.getInstance(nodeB);
        final CountDownLatch requestFailed = new CountDownLatch(1);

        if (randomBoolean()) {
            final StubbableTransport.SendRequestBehavior sendRequestBehavior = (connection, requestId, action, request, options) -> {
                if (recoveryActionToBlock.equals(action)) {
                    requestFailed.countDown();
                    logger.info("--> preventing {} request by throwing ConnectTransportException", action);
                    throw new ConnectTransportException(connection.getNode(), "DISCONNECT: prevented " + action + " request");
                }
                connection.sendRequest(requestId, action, request, options);
            };
            // Fail on the sending side
            nodeAMockTransportService.addSendBehavior(nodeBMockTransportService, sendRequestBehavior);
            nodeBMockTransportService.addSendBehavior(nodeAMockTransportService, sendRequestBehavior);
        } else {
            // Fail on the receiving side.
            nodeAMockTransportService.addRequestHandlingBehavior(recoveryActionToBlock, (handler, request, channel, task) -> {
                logger.info("--> preventing {} response by closing response channel", recoveryActionToBlock);
                requestFailed.countDown();
                nodeBMockTransportService.disconnectFromNode(nodeAMockTransportService.getLocalNode());
                handler.messageReceived(request, channel, task);
            });
            nodeBMockTransportService.addRequestHandlingBehavior(recoveryActionToBlock, (handler, request, channel, task) -> {
                logger.info("--> preventing {} response by closing response channel", recoveryActionToBlock);
                requestFailed.countDown();
                nodeAMockTransportService.disconnectFromNode(nodeBMockTransportService.getLocalNode());
                handler.messageReceived(request, channel, task);
            });
        }

        return requestFailed;
    }

    private void stopBreakingActions(String... nodes) {
        for (String node : nodes) {
            MockTransportService.getInstance(node).clearAllRules();
        }
        logger.info("--> stopped breaking requests on nodes [{}]", Strings.collectionToCommaDelimitedString(Arrays.stream(nodes).toList()));
    }

    public void testOngoingIndexShardRelocationAndMasterFailOver() throws Exception {
        startMasterOnlyNode();  // first master eligible node
        String indexName = "test";
        startMasterOnlyNode(); // second master eligible node
        final String indexNodeA = startIndexNode();
        ensureStableCluster(3);
        createIndex(indexName, indexSettings(1, 0).build());
        int numDocs = scaledRandomIntBetween(1, 10);
        indexDocs(indexName, numDocs);
        final String indexNodeB = startIndexNode();
        ensureStableCluster(4);
        final boolean blockSourceNode = randomBoolean(); // else block target node

        final String nodeToBlock = blockSourceNode ? indexNodeA : indexNodeB;
        final MockTransportService transport = MockTransportService.getInstance(nodeToBlock);
        final SubscribableListener<Void> blockedListeners = new SubscribableListener<>();
        CountDownLatch relocationStartReadyBlocked = new CountDownLatch(1);
        transport.addSendBehavior((connection, requestId, action, request, options) -> {
            final String actionToBlock = blockSourceNode ? PRIMARY_CONTEXT_HANDOFF_ACTION_NAME : START_RELOCATION_ACTION_NAME;
            if (actionToBlock.equals(action)) {
                logger.info("--> Blocking the action [{}]", action);
                blockedListeners.addListener(new ActionListener<>() {
                    @Override
                    public void onResponse(Void unused) {
                        try {
                            logger.info("--> unblocking request [{}][{}][{}]", requestId, action, request);
                            connection.sendRequest(requestId, action, request, options);
                        } catch (NodeNotConnectedException e) {
                            logger.info("Ignoring network connectivity exception", e);
                        } catch (Exception e) {
                            throw new AssertionError("unexpected", e);
                        }
                    }

                    @Override
                    public void onFailure(Exception e) {
                        throw new AssertionError("unexpected", e);
                    }
                });
                relocationStartReadyBlocked.countDown();
            } else {
                connection.sendRequest(requestId, action, request, options);
            }
        });
        try {
            logger.info("--> move primary shard from: {} to: {}", indexNodeA, indexNodeB);
            ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(indexName, 0, indexNodeA, indexNodeB));

            safeAwait(relocationStartReadyBlocked);
            restartMasterNodeGracefully();
        } finally {
            logger.info("--> Unblocking actions");
            blockedListeners.onResponse(null);
        }

        // Assert number of documents
        startSearchNode();
        setReplicaCount(1, indexName);
        assertFalse(clusterAdmin().prepareHealth(TEST_REQUEST_TIMEOUT, indexName).setWaitForActiveShards(2).get().isTimedOut());
        ensureGreen(indexName);
        assertHitCount(prepareSearch(indexName), numDocs);
    }

    @TestLogging(reason = "testing WARN logging", value = "org.elasticsearch.indices.cluster.IndicesClusterStateService:WARN")
    public void testPrimaryRelocationCancelledLogging() {
        startMasterOnlyNode();
        final var indexNodeA = startIndexNode();
        startSearchNode();
        final var indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(indexName, indexSettings(1, 0).put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), 0).build());
        ensureGreen(indexName);
        indexDocs(indexName, randomIntBetween(10, 50));

        final var indexNodeB = startIndexNode();
        final var indexNodeATransportService = MockTransportService.getInstance(indexNodeA);

        final var countDownLatch = new CountDownLatch(1);

        indexNodeATransportService.addRequestHandlingBehavior(
            START_RELOCATION_ACTION_NAME,
            (handler, request, channel, task) -> internalCluster().getInstance(ShardStateAction.class, indexNodeB)
                .localShardFailed(
                    internalCluster().getInstance(IndicesService.class, indexNodeB)
                        .indexService(asInstanceOf(StatelessPrimaryRelocationAction.Request.class, request).shardId().getIndex())
                        .getShard(0)
                        .routingEntry(),
                    "simulated message",
                    new ElasticsearchException("simulated exception"),
                    new ChannelActionListener<>(channel).delegateFailureAndWrap(
                        (l, ignored) -> internalCluster().getInstance(ThreadPool.class, indexNodeB)
                            .generic()
                            .execute(ActionRunnable.wrap(l, l2 -> handler.messageReceived(request, new TestTransportChannel(l2) {
                                @Override
                                public void sendResponse(Exception exception) {
                                    assertThat(exception, instanceOf(IllegalIndexShardStateException.class));
                                    super.sendResponse(exception);
                                    countDownLatch.countDown();
                                }
                            }, task)))
                    )
                )
        );

        try (var mockLog = MockLog.capture(IndicesClusterStateService.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("warnings", IndicesClusterStateService.class.getCanonicalName(), Level.WARN, "*")
            );

            assertAcked(
                admin().indices()
                    .prepareUpdateSettings(indexName)
                    .setSettings(Settings.builder().put(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", indexNodeA))
            );

            safeAwait(countDownLatch);
            ensureGreen(indexName);
            mockLog.assertAllExpectationsMatched();
        } finally {
            indexNodeATransportService.clearAllRules();
        }
    }

    @TestLogging(
        reason = "verifying INFO logging of repeated hot threads dumps",
        value = "org.elasticsearch.xpack.stateless.recovery.SlowRelocationLogger:INFO"
    )
    public void testSlowRelocationLogsRepeatedHotThreadsDumps() {
        final var nodeSettings = Settings.builder().put(SLOW_RELOCATION_THRESHOLD_SETTING.getKey(), TimeValue.timeValueMillis(100)).build();
        final var indexNodeA = startMasterAndIndexNode(nodeSettings);
        final var indexName = randomIdentifier();
        createIndex(indexName, 1, 0);
        ensureGreen(indexName);
        indexDocs(indexName, randomIntBetween(1, 20));

        startIndexNode(nodeSettings);

        final var indexShard = internalCluster().getInstance(IndicesService.class, indexNodeA)
            .indexServiceSafe(resolveIndex(indexName))
            .getShard(0);
        final var permitFuture = new PlainActionFuture<Releasable>();
        indexShard.acquirePrimaryOperationPermit(permitFuture, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        try (Releasable permit = safeGet(permitFuture); var mockLog = MockLog.capture(SlowRelocationLogger.class)) {
            for (int sample = 1; sample <= MAX_SLOW_OPERATION_THREAD_DUMPS; sample++) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "hot threads dump " + sample,
                        SlowRelocationLogger.class.getCanonicalName(),
                        Level.INFO,
                        "* recovery [*]: flush and acquire permits #" + sample + " with [*] operations holding permits*"
                    )
                );
            }
            updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", indexNodeA), indexName);
            mockLog.awaitAllExpectationsMatched();
        }
        // release the permit so the relocation can make progress
        ensureGreen(indexName);
    }

    // test for ES-8431
    public void testRelocationIsNotBlockedByRefreshes() throws Exception {
        var maxNonUploadedCommits = randomIntBetween(4, 5);
        var nodeSettings = Settings.builder()
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), maxNonUploadedCommits)
            .build();
        startMasterOnlyNode(nodeSettings);
        startIndexNode(nodeSettings);
        startSearchNode(nodeSettings);
        ensureStableCluster(3);
        final String[] nodeNames = internalCluster().getNodeNames();

        var indexName = randomIdentifier();
        createIndex(indexName, 1, 1);
        ensureGreen(indexName);

        var running = new AtomicBoolean(true);

        CountDownLatch indexingStarted = new CountDownLatch(1);
        CountDownLatch searchingStarted = new CountDownLatch(1);

        var indexingThread = new Thread(() -> {
            while (running.get()) {
                try {
                    // the refresh is important to provoke the original deadlock issue.
                    indexDocsAndRefresh(client(randomFrom(nodeNames)), indexName, randomIntBetween(10, 50));
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                indexingStarted.countDown();
            }
        }, "indexing-thread");

        var searchingThread = new Thread(() -> {
            while (running.get()) {
                assertResponse(client(randomFrom(nodeNames)).prepareSearch(indexName).setQuery(matchAllQuery()), response -> {});
                searchingStarted.countDown();
            }
        }, "search-thread");

        indexingThread.start();
        searchingThread.start();

        try {
            // not sure this is necessary, but original test had a sleep and this ensures we wait 10s or until we have activity.
            indexingStarted.await(10, TimeUnit.SECONDS);
            safeAwait(searchingStarted);

            var newIndexNode = startIndexNode(nodeSettings);

            logger.info("--> relocating index shard into {}", newIndexNode);
            updateIndexSettings(Settings.builder().put("index.routing.allocation.require._name", newIndexNode), indexName);

            // also waits for no relocating shards.
            ensureGreen(indexName);
        } finally {
            running.set(false);

            indexingThread.join(30000);
            searchingThread.join(10000);
        }
        assertThat(indexingThread.isAlive(), is(false));
        assertThat(searchingThread.isAlive(), is(false));
    }

    public void testPreferredNodeIdsAreUsedDuringRelocation() throws Exception {
        startMasterOnlyNode();

        int maxNonUploadedCommits = randomIntBetween(1, 4);
        var nodeSettings = Settings.builder()
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), maxNonUploadedCommits)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            // This test expects a flush on the target node to happen after relocation,
            // if hollow shards are enabled, that flush won't happen.
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            .build();

        final var indexNodeSource = startIndexNode(nodeSettings);
        final var searchNode = startSearchNode(nodeSettings);

        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexName,
            indexSettings(1, 1)
                // make sure nothing triggers flushes
                .put(IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING.getKey(), ByteSizeValue.ofGb(1L))
                .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                .put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), 0)
                .put(MergePolicyConfig.INDEX_MERGE_ENABLED, false)
                .build()
        );
        ensureGreen(indexName);

        int nbUploadedBatchedCommits = between(1, 3);
        for (int i = 0; i < nbUploadedBatchedCommits; i++) {
            for (int j = 0; j < maxNonUploadedCommits; j++) {
                indexDocs(indexName, scaledRandomIntBetween(100, 1_000));
                flush(indexName);
            }
        }

        // block the start of the relocation
        final var pauseRelocation = new CountDownLatch(1);
        final var resumeRelocation = new CountDownLatch(1);
        MockTransportService.getInstance(indexNodeSource)
            .addRequestHandlingBehavior(START_RELOCATION_ACTION_NAME, (handler, request, channel, task) -> {
                pauseRelocation.countDown();
                logger.info("--> relocation is paused");
                safeAwait(resumeRelocation);
                logger.info("--> relocation is resumed");
                handler.messageReceived(request, channel, task);
            });

        var index = resolveIndex(indexName);
        var indexShardSource = findIndexShard(index, 0, indexNodeSource);
        final var primaryTerm = indexShardSource.getOperationPrimaryTerm();

        // start another indexing node
        var indexNodeTarget = startIndexNode(nodeSettings);

        // last generation on source
        final var generation = indexShardSource.getEngineOrNull().getLastCommittedSegmentInfos().getGeneration();
        // expected generation on source when refreshing the index (before relocation completes)
        final var beforeGeneration = generation + 1L;
        // expected generation for flush on target (after relocation completes)
        final var afterGeneration = beforeGeneration + 1L;

        logger.info("--> move index shard from: {} to: {}", indexNodeSource, indexNodeTarget);
        ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(indexName, 0, indexNodeSource, indexNodeTarget));

        logger.info("--> wait for relocation to start on source");
        safeAwait(pauseRelocation);

        logger.info("--> add more docs so that the refresh produces a new commit");
        indexDocs(indexName, scaledRandomIntBetween(100, 1_000));

        final AtomicBoolean delayActions = new AtomicBoolean(true);
        final Queue<CheckedRunnable<Exception>> delayedActions = ConcurrentCollections.newQueue();
        // check that the source indexing shard sent a new commit notification with the correct generation and node id
        final var sourceNotificationReceived = new CountDownLatch(1);
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                var notification = asInstanceOf(NewCommitNotificationRequest.class, request);
                assertThat(notification.getTerm(), equalTo(primaryTerm));

                if (notification.getGeneration() == beforeGeneration) {
                    assertThat(notification.getNodeId(), equalTo(getNodeId(indexNodeSource)));
                    logger.info(
                        "--> source commit notification received: generation=[{}], uploaded=[{}]",
                        notification.getGeneration(),
                        notification.isUploaded()
                    );
                    // Delayed the uploaded notification to ensure fetching from the indexing node
                    if (notification.isUploaded()) {
                        if (delayActions.get()) {
                            delayedActions.add(() -> handler.messageReceived(request, channel, task));
                        } else {
                            handler.messageReceived(request, channel, task);
                        }
                    } else {
                        sourceNotificationReceived.countDown();
                        handler.messageReceived(request, channel, task);
                    }
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });

        // check that the source indexing shard receives at least one GetVirtualBatchedCompoundCommitChunkRequest
        final var sourceGetChunkRequestReceived = new CountDownLatch(1);
        MockTransportService.getInstance(indexNodeSource)
            .addRequestHandlingBehavior(
                TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]",
                (handler, request, channel, task) -> {
                    var chunkRequest = asInstanceOf(GetVirtualBatchedCompoundCommitChunkRequest.class, request);
                    assertThat(chunkRequest.getPrimaryTerm(), equalTo(primaryTerm));

                    if (chunkRequest.getVirtualBatchedCompoundCommitGeneration() == beforeGeneration) {
                        assertThat(chunkRequest.getPreferredNodeId(), equalTo(getNodeId(indexNodeSource)));
                        logger.info(
                            "--> source get-chunk request received: generation=[{}]",
                            chunkRequest.getVirtualBatchedCompoundCommitGeneration()
                        );
                        sourceGetChunkRequestReceived.countDown();
                    }
                    handler.messageReceived(request, channel, task);
                }
            );

        logger.info("--> refresh index");
        var refreshFuture = admin().indices().prepareRefresh(indexName).execute();

        logger.info("--> wait for source notification");
        safeAwait(sourceNotificationReceived);

        logger.info("--> wait for chunk request");
        safeAwait(sourceGetChunkRequestReceived);

        // check that the target indexing shard sent a new commit notification with the correct generation and node id.
        // Since the target node would flush, it'll send two notifications for the afterGeneration commit, hence we should
        // wait until both notifications are received. This ensures that we'll end up executing all the delayedActions as otherwise
        // there could be a race condition between setting delayedActions to false and when the uploaded notification is added to the
        // queue.
        final var targetNotificationReceived = new CountDownLatch(2);
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                var notification = asInstanceOf(NewCommitNotificationRequest.class, request);
                assertThat(notification.getTerm(), equalTo(primaryTerm));

                if (notification.getGeneration() == afterGeneration) {
                    assertThat(
                        "Commit notification " + notification + " has the wrong preferred node id",
                        notification.getNodeId(),
                        equalTo(getNodeId(indexNodeTarget))
                    );
                    // Delayed the uploaded notification to ensure fetching from the indexing node
                    if (notification.isUploaded() && delayActions.get()) {
                        delayedActions.add(() -> handler.messageReceived(request, channel, task));
                    } else {
                        handler.messageReceived(request, channel, task);
                    }
                    targetNotificationReceived.countDown();
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });

        // check that the target indexing shard receives at least one GetVirtualBatchedCompoundCommitChunkRequest
        final var targetGetChunkRequestReceived = new CountDownLatch(1);
        MockTransportService.getInstance(indexNodeTarget)
            .addRequestHandlingBehavior(
                TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]",
                (handler, request, channel, task) -> {
                    var chunkRequest = asInstanceOf(GetVirtualBatchedCompoundCommitChunkRequest.class, request);
                    assertThat(chunkRequest.getPrimaryTerm(), equalTo(primaryTerm));

                    if (chunkRequest.getVirtualBatchedCompoundCommitGeneration() == afterGeneration) {
                        assertThat(
                            "Chunk request " + chunkRequest + " has the wrong preferred node id",
                            chunkRequest.getPreferredNodeId(),
                            equalTo(getNodeId(indexNodeTarget))
                        );
                        targetGetChunkRequestReceived.countDown();
                    }
                    handler.messageReceived(request, channel, task);
                }
            );

        logger.info("--> resume relocation");
        resumeRelocation.countDown();

        safeAwait(targetNotificationReceived);
        safeAwait(targetGetChunkRequestReceived);
        assertThat(refreshFuture.actionGet().getFailedShards(), equalTo(0));

        delayActions.set(false);
        for (CheckedRunnable<Exception> delayedAction : delayedActions) {
            delayedAction.run();
        }
        // also waits for no relocating shards.
        ensureGreen(indexName);
    }

    public void testPrewarmIdLookupsOnRelocation() {
        TimeValue recentIdLookupThreshold = TimeValue.timeValueMinutes(5);
        final var nodeSettings = Settings.builder()
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            .put(ID_LOOKUP_RECENCY_THRESHOLD_SETTING.getKey(), recentIdLookupThreshold)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        final var sourceNode = startMasterAndIndexNode(nodeSettings);
        final var targetNode = startMasterAndIndexNode(nodeSettings);

        // With recent ID lookups: prewarmIdLookups should be true on the target engine after relocation.
        final var indexWithLookups = "index-with-lookups";
        createIndex(indexWithLookups, indexSettings(1, 0).put("index.routing.allocation.require._name", sourceNode).build());
        ensureGreen(indexWithLookups);
        // Index a single document sometimes so min==max
        var bulkResponse = indexDocs(indexWithLookups, randomIntBetween(1, 25), ESTestCase::randomUUID);
        var indexedIds = new TreeSet<String>();
        for (BulkItemResponse bulkItemResponse : bulkResponse) {
            indexedIds.add(bulkItemResponse.getId());
        }
        flush(indexWithLookups);
        assertTrue(getShardEngine(findIndexShard(indexWithLookups), IndexEngine.class).hasRecentIdLookup(recentIdLookupThreshold));
        long prefetchCountBeforeRelocation = StatelessTestPlugin.timFilePrefetchCount.longValue();
        updateIndexSettings(Settings.builder().put("index.routing.allocation.require._name", targetNode), indexWithLookups);
        ensureGreen(indexWithLookups);
        assertThat(StatelessTestPlugin.timFilePrefetchCount.longValue(), greaterThan(prefetchCountBeforeRelocation));
        var cacheService = internalCluster().getInstance(StatelessPlugin.SharedBlobCacheServiceSupplier.class, targetNode).get();
        long missCountBeforeIdLookups = cacheService.getStats().missCount();
        // Ensure that the min and max _id's do not hit cache misses
        try {
            client().prepareIndex(indexWithLookups).setId(indexedIds.first()).setCreate(true).setSource(Map.of("key", "value")).get();
        } catch (Exception e) {
            // expected: document already exists
        }
        try {
            client().prepareIndex(indexWithLookups).setId(indexedIds.last()).setCreate(true).setSource(Map.of("key", "value")).get();
        } catch (Exception e) {
            // expected: document already exists
        }
        assertThat(cacheService.getStats().missCount(), equalTo(missCountBeforeIdLookups));

        // Without recent ID lookups: prewarmIdLookups should be false on the target engine after relocation.
        final var indexWithoutLookups = "index-without-lookups";
        createIndex(indexWithoutLookups, indexSettings(1, 0).put("index.routing.allocation.require._name", sourceNode).build());
        ensureGreen(indexWithoutLookups);
        flush(indexWithoutLookups);
        assertFalse(
            getShardEngine(findIndexShard(resolveIndex(indexWithoutLookups), 0, sourceNode), IndexEngine.class).hasRecentIdLookup(
                recentIdLookupThreshold
            )
        );

        long prefetchCountBeforeSecondRelocation = StatelessTestPlugin.timFilePrefetchCount.longValue();
        updateIndexSettings(Settings.builder().put("index.routing.allocation.require._name", targetNode), indexWithoutLookups);
        ensureGreen(indexWithoutLookups);
        assertThat(StatelessTestPlugin.timFilePrefetchCount.longValue(), equalTo(prefetchCountBeforeSecondRelocation));
    }

    public static class StatelessTestPlugin extends TestStatelessPlugin {

        static final LongAdder timFilePrefetchCount = new LongAdder();

        /// Set `deferRegion0Prewarm` so that `warmCacheForBCCHeadersRead` does not warm but stores the warm into
        /// `deferredRegion0Prewarm` for the test to run the prewarming later. This way we can simulate region-0 prewarming that is
        /// still queued when the shard completes recovery.
        final AtomicBoolean deferRegion0Prewarm = new AtomicBoolean();
        final AtomicReference<Consumer<ActionListener<Void>>> deferredRegion0Prewarm = new AtomicReference<>();

        static final Setting<Boolean> ENABLED_WARMING = Setting.boolSetting(
            "test.stateless.warm_on_upload_enabled",
            true,
            Setting.Property.NodeScope
        );

        static final Setting<Boolean> SYNC_BCC_HEADER_PREWARM = Setting.boolSetting(
            "test.stateless.sync_bcc_header_prewarm",
            false,
            Setting.Property.NodeScope
        );

        public StatelessTestPlugin(Settings settings) {
            super(settings);
        }

        @Override
        public List<Setting<?>> getSettings() {
            return CollectionUtils.concatLists(super.getSettings(), List.of(ENABLED_WARMING, SYNC_BCC_HEADER_PREWARM));
        }

        @Override
        protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
            StatelessSharedBlobCacheService cacheService,
            ThreadPool threadPool,
            TelemetryProvider telemetryProvider,
            ClusterSettings clusterSettings,
            SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
        ) {
            if (clusterSettings.get(ENABLED_WARMING)) {
                return super.createSharedBlobCacheWarmingService(
                    cacheService,
                    threadPool,
                    telemetryProvider,
                    clusterSettings,
                    searchRecoveryTimeoutCalculationService
                );
            }
            return new SharedBlobCacheWarmingService(
                cacheService,
                threadPool,
                telemetryProvider,
                clusterSettings,
                searchRecoveryTimeoutCalculationService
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
                    // Makes sure recovery warming is completed before continuing with the shard recovery, so that when the test checks
                    // the number of written regions in cache after the shard is started we are sure no other regions are likely to be
                    // warmed afterward.
                    var subscribableListener = new SubscribableListener<Void>();
                    super.warmCacheForShardOpen(type, indexShard, commit, directory, false, recoveryCancelled, subscribableListener);
                    safeAwait(subscribableListener);
                    subscribableListener.addListener(listener);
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
                    var subscribableListener = new SubscribableListener<Void>();
                    super.warmSearchCacheOffline(
                        indexShard,
                        commit,
                        directory,
                        warmingRatioProvider,
                        warmingTargets,
                        recoveryCancelled,
                        subscribableListener
                    );
                    safeAwait(subscribableListener);
                    subscribableListener.addListener(listener);
                }

                @Override
                public void warmCacheForBCCHeadersRead(
                    IndexShard indexShard,
                    BlobStoreCacheDirectory directory,
                    Set<BccBlob> lastCommitBlobs,
                    ActionListener<Void> listener
                ) {
                    if (deferRegion0Prewarm.get()) {
                        deferredRegion0Prewarm.set(l -> super.warmCacheForBCCHeadersRead(indexShard, directory, lastCommitBlobs, l));
                        listener.onResponse(null);
                        return;
                    }
                    if (clusterSettings.get(SYNC_BCC_HEADER_PREWARM) == false) {
                        super.warmCacheForBCCHeadersRead(indexShard, directory, lastCommitBlobs, listener);
                        return;
                    }
                    var subscribableListener = new SubscribableListener<Void>();
                    super.warmCacheForBCCHeadersRead(indexShard, directory, lastCommitBlobs, subscribableListener);
                    safeAwait(subscribableListener);
                    subscribableListener.addListener(listener);
                }

                @Override
                public void warmCacheBeforeUpload(BlobUploadSource source, ActionListener<Void> listener) {
                    ActionListener.completeWith(listener, () -> null);
                }
            };
        }

        @Override
        protected IndexBlobStoreCacheDirectory createIndexBlobStoreCacheDirectory(
            StatelessSharedBlobCacheService cacheService,
            ShardId shardId
        ) {
            return new IndexBlobStoreCacheDirectory(cacheService, shardId) {
                @Override
                protected IndexInput doOpenInput(String name, IOContext context, BlobFileRanges blobFileRanges) {
                    return new PrefetchCountingIndexInput(super.doOpenInput(name, context, blobFileRanges), name.contains(".tim"));
                }
            };
        }

        private static final class PrefetchCountingIndexInput extends FilterIndexInput implements SelfAccountingIndexInput {
            private final boolean countPrefetch;

            PrefetchCountingIndexInput(IndexInput delegate, boolean countPrefetch) {
                super(delegate.toString(), delegate);
                this.countPrefetch = countPrefetch;
            }

            @Override
            public void accountBytesReadTo(PluggableDirectoryMetricsHolder<StoreMetrics> holder) {
                asInstanceOf(SelfAccountingIndexInput.class, in).accountBytesReadTo(holder);
            }

            @Override
            public void prefetch(long offset, long length) throws IOException {
                if (countPrefetch) {
                    timFilePrefetchCount.increment();
                }
                in.prefetch(offset, length);
            }

            @Override
            public IndexInput clone() {
                return new PrefetchCountingIndexInput(in.clone(), countPrefetch);
            }

            @Override
            public IndexInput slice(String description, long offset, long length) throws IOException {
                return new PrefetchCountingIndexInput(in.slice(description, offset, length), countPrefetch || description.contains(".tim"));
            }
        }
    }

    public void testRelocatingIndexShardFetchesFirstRegionOnly() throws Exception {
        startMasterOnlyNode();

        final int initialCommits = randomIntBetween(0, 3);
        final long approximateInitialCommitSize = 2 * SharedBytes.PAGE_SIZE;
        final long regionSizeInBytes = Math.max(1, initialCommits) * approximateInitialCommitSize * 2;

        var cacheSize = ByteSizeValue.ofMb(1L);
        var regionSize = ByteSizeValue.ofBytes(regionSizeInBytes);
        final var hollowNodeSettings = randomHollowIndexNodeSettings();
        var indexNodesSettingsBuilder = Settings.builder()
            .put(hollowNodeSettings)
            .put(StatelessPrimaryRelocationSourceService.TRANSFER_HOLLOW_COMMIT_METADATA_SETTING.getKey(), true)
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize)
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), regionSize)
            .put(SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP.getKey(), regionSize)
            .put(StatelessCommitService.STATELESS_COMMIT_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(), ByteSizeValue.ofGb(1))
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 100)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings());
        final var indexNodesSettings = indexNodesSettingsBuilder.build();

        final var indexNode = startIndexNode(indexNodesSettings);
        final String indexName = randomIdentifier();
        assertAcked(
            prepareCreate(indexName).setSettings(
                indexSettings(1, 0).put(IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING.getKey(), ByteSizeValue.ofGb(1L))
                    .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                    .put(IndexSettings.INDEX_CHECK_ON_STARTUP.getKey(), "false")
                    .put(EngineConfig.USE_COMPOUND_FILE, randomBoolean())
                    .put(MergePolicyConfig.INDEX_MERGE_ENABLED, false)
                    .build()
            ).setMapping("""
                    {
                        "properties":{
                            "junk":{"type":"binary","doc_values":false,"store":true}
                        }
                    }
                """)
        );

        var indexShard = findIndexShard(resolveIndex(indexName), 0);
        var indexDirectory = IndexDirectory.unwrapDirectory(indexShard.store().directory());
        var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);

        LongSupplier virtualBccTotalSizeInBytes = () -> {
            var virtualBcc = commitService.getCurrentVirtualBcc(indexShard.shardId());
            return virtualBcc != null ? virtualBcc.getTotalSizeInBytes() : 0L;
        };

        logger.debug("--> create {} initial commit(s) to fill less than half of the region", initialCommits);
        for (int commit = 0; commit < initialCommits; commit++) {
            long previous = BlobCacheUtils.toPageAlignedSize(virtualBccTotalSizeInBytes.getAsLong());

            // Generates a commit that fits into one or two SharedBytes.PAGE_SIZE, depending on the randomized values of
            // EngineConfig.USE_COMPOUND_FILE and IndexSettings.BLOOM_FILTER_ID_FIELD_ENABLED_SETTING.
            indexBinaryDoc(indexName, 1);
            refresh(indexName);

            assertThat(
                virtualBccTotalSizeInBytes.getAsLong() - previous,
                allOf(greaterThan(0L), lessThanOrEqualTo(approximateInitialCommitSize))
            );
        }

        final long sizeOfInitialCommits = BlobCacheUtils.toPageAlignedSize(virtualBccTotalSizeInBytes.getAsLong());
        assertThat("Expect initial commits to fill half of the region", sizeOfInitialCommits, lessThanOrEqualTo(regionSizeInBytes / 2));

        final int largeDocSize = toIntBytes(regionSizeInBytes - sizeOfInitialCommits + randomLongBetween(1L, regionSize.getBytes() * 3));
        assertThat("Expect last commit to fill the remaining space of the region", (long) largeDocSize, greaterThan(regionSizeInBytes / 2));
        indexBinaryDoc(indexName, largeDocSize);
        flush(indexName);

        var batchedCompoundCommit = commitService.getLatestUploadedBcc(indexShard.shardId());
        assertThat(batchedCompoundCommit, notNullValue());

        long blobLength = getBlobLength(indexDirectory, batchedCompoundCommit.primaryTermAndGeneration());
        assertThat("Expect blob to be larger than a single region", blobLength, greaterThan(regionSizeInBytes));

        int blobRegionsTotal = computedFetchedRegions(0L, blobLength, regionSize.getBytes(), new HashSet<>()).size();
        assertThat(blobRegionsTotal, greaterThan(1));

        final var indexNode2 = startIndexNode(
            Settings.builder()
                .put(indexNodesSettings)
                // Disable warm-on-upload since otherwise it populates the cache when uploading the flush after relocation handoff.
                .put(StatelessTestPlugin.ENABLED_WARMING.getKey(), false)
                // Ensure BCC header pre-warming completes before readIndexingShardState reads region 0, so the test
                // observes exactly one cache write instead of two when they race to fill different sub-ranges.
                .put(StatelessTestPlugin.SYNC_BCC_HEADER_PREWARM.getKey(), true)
                .build()
        );
        ensureStableCluster(3);

        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", indexNode), indexName);
        internalCluster().awaitNodeVacated(indexName, indexNode);
        ensureGreen(indexName);

        var cacheService = internalCluster().getInstance(StatelessPlugin.SharedBlobCacheServiceSupplier.class, indexNode2).get();
        // A hollow relocation carries the hollow commit in its handoff, only a non-hollow recovery reads the first region.
        final boolean hollowEnabled = STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.get(hollowNodeSettings);
        assertThat(findIndexShard(resolveIndex(indexName), 0).getEngineOrNull() instanceof HollowIndexEngine, equalTo(hollowEnabled));
        assertThat(cacheService.getStats().writeCount(), equalTo(hollowEnabled ? 0L : 1L));
        // Region 0 prewarming races with the BCC header read to fill region 0, and only the read records a miss.
        assertThat(cacheService.getStats().missCount(), lessThanOrEqualTo(1L));
        assertThat(cacheService.getStats().numberOfRegions(), greaterThan(1));
    }

    // test that during relocation of a hollow shard, we do not end up bringing region-0 of a blob back to cache after it has been evicted
    public void testQueuedRegion0WarmingDoesNotRefillCacheOfRelocatedHollowShard() throws Exception {
        // a source that does not transfer the hollow commit metadata makes the target warm region-0 of the hollow commit blob
        relocateHollowShardWithDeferredRegion0Prewarm(false);
    }

    public void testHollowRelocationWithTransferredMetadataDoesNotScheduleRegion0Warming() throws Exception {
        relocateHollowShardWithDeferredRegion0Prewarm(true);
    }

    private void relocateHollowShardWithDeferredRegion0Prewarm(boolean transferHollowCommitMetadata) throws Exception {
        startMasterOnlyNode();
        final var indexNodesSettings = Settings.builder()
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), true)
            .put(SETTING_HOLLOW_INGESTION_TTL.getKey(), TimeValue.ZERO) // shard becomes immediately hollowable if there's no indexing
            .put(StatelessPrimaryRelocationSourceService.TRANSFER_HOLLOW_COMMIT_METADATA_SETTING.getKey(), true)
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(4L))
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(256L))
            .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(256L))
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .build();
        final var indexNodeA = startIndexNode(indexNodesSettings);

        final String indexName = randomIdentifier();
        // disable merging so the shard is hollowable
        createIndex(indexName, indexSettings(1, 0).put(MergePolicyConfig.INDEX_MERGE_ENABLED, false).build());
        indexDocs(indexName, randomIntBetween(1, 50));
        flush(indexName);

        // source would hollow the shard during relocation only if it's hollowable
        var indexShard = findIndexShard(indexName);
        final var hollowShardsService = internalCluster().getInstance(HollowShardsService.class, indexNodeA);
        assertBusy(() -> assertTrue(hollowShardsService.isHollowableIndexShard(findIndexShard(indexName))));

        final var indexNodeB = startIndexNode(
            Settings.builder()
                .put(indexNodesSettings)
                // disable so the test captures the region-0 prewarming
                .put(StatelessTestPlugin.ENABLED_WARMING.getKey(), false)
                .build()
        );
        ensureStableCluster(3);

        if (transferHollowCommitMetadata == false && randomBoolean()) {
            updateClusterSettings(
                Settings.builder().put(StatelessPrimaryRelocationSourceService.TRANSFER_HOLLOW_COMMIT_METADATA_SETTING.getKey(), false)
            );
        } else if (transferHollowCommitMetadata == false) {
            // sends the handoff as a source on a transport version that predates the transfer of hollow commit metadata would
            final var versionWithoutMetadata = TransportVersionUtils.getPreviousVersion(
                TransportStatelessPrimaryRelocationHandoffAction.HOLLOW_SHARD_RECOVERY_STATE
            );
            MockTransportService.getInstance(indexNodeA).addSendBehavior((connection, requestId, action, request, options) -> {
                if (TransportStatelessPrimaryRelocationHandoffAction.PRIMARY_CONTEXT_HANDOFF_ACTION_NAME.equals(action)) {
                    request = copyWriteable(
                        (TransportStatelessPrimaryRelocationHandoffAction.Request) request,
                        writableRegistry(),
                        TransportStatelessPrimaryRelocationHandoffAction.Request::new,
                        versionWithoutMetadata
                    );
                }
                connection.sendRequest(requestId, action, request, options);
            });
        }

        // defer region-0 prewarming on the target node so it does not occur during relocation
        final var targetPlugin = findPlugin(indexNodeB, StatelessTestPlugin.class);
        targetPlugin.deferRegion0Prewarm.set(true);
        try {
            updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", indexNodeA), indexName);
            internalCluster().awaitNodeVacated(indexName, indexNodeA);
            ensureGreen(indexName);
        } finally {
            targetPlugin.deferRegion0Prewarm.set(false);
        }

        // assert the shard was relocated as hollow
        indexShard = findIndexShard(indexName);
        assertThat(indexShard.routingEntry().currentNodeId(), equalTo(getNodeId(indexNodeB)));
        getShardEngine(indexShard, HollowIndexEngine.class);
        assertThat(indexShard.state(), equalTo(IndexShardState.STARTED));
        final var shardId = indexShard.shardId();
        final var cacheService = internalCluster().getInstance(StatelessPlugin.SharedBlobCacheServiceSupplier.class, indexNodeB).get();
        assertThat(
            "recovery of the hollow shard evicts its cache regions",
            cacheService.countCachedRegions(shardId, (key, region) -> true),
            equalTo(0L)
        );

        final var deferredPrewarm = targetPlugin.deferredRegion0Prewarm.getAndSet(null);
        if (transferHollowCommitMetadata) {
            assertThat("the target opens the hollow engine from the transferred metadata", deferredPrewarm, nullValue());
            return;
        }

        // now run the region-0 prewarming: if we didn't have the `RECOVERING` check in `Region0Warmer.isCancelled`
        // this would fetch region 0 again even though it was evicted
        assertThat("expected the recovery to schedule region-0 prewarming", deferredPrewarm, notNullValue());
        final var prewarmFuture = new PlainActionFuture<Void>();
        deferredPrewarm.accept(prewarmFuture);
        safeGet(prewarmFuture);
        assertThat(
            "region-0 prewarming must not refill the cache of an already started hollow shard",
            cacheService.countCachedRegions(shardId, (key, region) -> true),
            equalTo(0L)
        );
    }

    private static void indexBinaryDoc(String indexName, int size) {
        var bulkRequest = client().prepareBulk();
        bulkRequest.add(prepareIndex(indexName).setSource("junk", Base64.getEncoder().encodeToString(randomByteArrayOfLength(size))));
        assertNoFailures(bulkRequest.get(TimeValue.timeValueSeconds(10L)));
    }

    /**
     * Returns the length of the blob stored in the object store.
     */
    private static long getBlobLength(IndexDirectory indexDirectory, PrimaryTermAndGeneration primaryTermAndGeneration) throws IOException {
        var blobName = BccBlob.blobNameFromGeneration(primaryTermAndGeneration.generation());
        var blobs = IndexBlobStoreCacheDirectory.unwrapDirectory(indexDirectory)
            .getBlobContainer(primaryTermAndGeneration.primaryTerm())
            .listBlobsByPrefix(OperationPurpose.INDICES, blobName);
        assertThat(blobs, notNullValue());
        assertThat(blobs.size(), equalTo(1));
        return blobs.get(blobName).length();
    }

    /**
     * Computes the number of regions that needs to be fetched to read {@code length} bytes from position {@code offset}.
     */
    private static Set<Integer> computedFetchedRegions(long offset, long length, long regionSizeInBytes, Set<Integer> regions) {
        int regionStart = (int) (offset / regionSizeInBytes);
        long endOffset = offset + length;
        int regionEnd;
        if (endOffset % regionSizeInBytes == 0) {
            regionEnd = (int) ((endOffset - 1L) / regionSizeInBytes);
        } else {
            regionEnd = (int) (endOffset / regionSizeInBytes);
        }
        IntStream.rangeClosed(regionStart, regionEnd).forEach(regions::add);
        return regions;
    }
}
