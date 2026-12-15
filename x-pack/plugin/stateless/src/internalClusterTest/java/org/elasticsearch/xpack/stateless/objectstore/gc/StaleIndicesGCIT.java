/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.objectstore.gc;

import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterStateApplier;
import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService;
import org.elasticsearch.cluster.health.ClusterHealthStatus;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.DeleteResult;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.disruption.BlockClusterStateProcessing;
import org.elasticsearch.test.disruption.NetworkDisruption;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryPlugin;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryStrategy;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.commits.BatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitCleaner;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.reshard.ReshardIndexRequest;
import org.elasticsearch.xpack.stateless.reshard.TransportReshardAction;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_INTERVAL_SETTING;
import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.stateless.reshard.SplitSourceService.RESHARD_SPLIT_DELETE_UNOWNED_GRACE_PERIOD;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0, numClientNodes = 0, autoManageMasterNodes = false)
public class StaleIndicesGCIT extends AbstractStatelessPluginIntegTestCase {

    private static final TimeValue GC_INTERVAL = TimeValue.timeValueSeconds(1);

    /// How long to wait when asserting that the GC did *not* delete something. Such an assertion can only be made after giving the GC
    /// loop a chance to run, so it is expressed as a small multiple of [#GC_INTERVAL] rather than an arbitrary duration.
    private static final long SEVERAL_GC_INTERVALS = 3 * GC_INTERVAL.millis();

    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), StatelessMockRepositoryPlugin.class);
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
            .put(ObjectStoreGCTask.GC_INTERVAL_SETTING.getKey(), GC_INTERVAL);
    }

    /// Most tests here pin their indices to a single index node with `index.routing.allocation.require._name` and then stop that
    /// node, so when the test ends some primaries can never be assigned again.
    ///
    /// [AbstractStatelessPluginIntegTestCase#beforeIndexDeletion] flushes *every* index to release commits held by the current
    /// VBCC, and a flush against an unassigned primary does not give up until the timeout (one minute by default) has elapsed.
    /// That stall dominated the runtime of this suite. An unassigned shard has no engine and therefore holds no commit, so
    /// restricting the flush to indices whose primaries are assigned releases exactly the same commits without the wait.
    @Override
    protected void beforeIndexDeletion() throws Exception {
        if (internalCluster().size() > 0) {
            final var indicesToFlush = indicesWithActivePrimaries();
            if (indicesToFlush.length > 0) {
                flush(indicesToFlush);
            }
        }
        // Deliberately skips the superclass, whose flush covers indices whose primaries cannot be assigned.
        internalCluster().beforeIndexDeletion();
    }

    private static String[] indicesWithActivePrimaries() {
        final var state = client().admin().cluster().prepareState(TEST_REQUEST_TIMEOUT).get().getState();
        final var routingTable = state.routingTable(ProjectId.DEFAULT);
        return state.metadata().getProject().indices().keySet().stream().filter(indexName -> {
            final var indexRoutingTable = routingTable.index(indexName);
            return indexRoutingTable != null && indexRoutingTable.allPrimaryShardsActive();
        }).toArray(String[]::new);
    }

    public void testRestoreBeforeReshardCleansRemovedShards() throws Exception {
        restoreBeforeReshardCleansRemovedShards(false);
    }

    public void testRestoreClosedIndexBeforeReshardCleansRemovedShards() throws Exception {
        restoreBeforeReshardCleansRemovedShards(true);
    }

    private void restoreBeforeReshardCleansRemovedShards(boolean closeBeforeRestore) throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        startMasterNode();
        final String indexNode = startIndexNode(
            Settings.builder()
                .put(RESHARD_SPLIT_DELETE_UNOWNED_GRACE_PERIOD.getKey(), TimeValue.ZERO)
                .put(StatelessClusterConsistencyService.DELAYED_CLUSTER_CONSISTENCY_INTERVAL_SETTING.getKey(), "100ms")
                .build()
        );
        startSearchNode();
        final String indexName = "restored";
        createIndex(indexName, indexSettings(1, 1).build());
        indexDocsAndRefresh(indexName, 20);
        createRepository("test-repo", "fs");
        createSnapshot("test-repo", "before-reshard", List.of(indexName), List.of());
        final var identity = resolveIndex(indexName);
        client(indexNode).execute(TransportReshardAction.TYPE, new ReshardIndexRequest(indexName)).actionGet(SAFE_AWAIT_TIMEOUT);
        awaitClusterState(state -> state.metadata().getProject().index(indexName).getReshardingMetadata() == null);
        ensureGreen(indexName);
        final int expandedShards = getNumShards(indexName).numPrimaries;
        assertThat(expandedShards, greaterThan(1));
        prepareIndex(indexName).setId("after-reshard").setSource("field", "new").get();
        flush(indexName);
        createSnapshot("test-repo", "after-reshard", List.of(indexName), List.of());
        final var objectStore = getObjectStoreService(indexNode);
        final var removedContainer = objectStore.getProjectBlobContainer(new ShardId(identity, expandedShards - 1));
        assertBusy(() -> assertTrue(hasShardFiles(removedContainer)));

        for (String snapshot : List.of("before-reshard", "after-reshard", "before-reshard")) {
            if (closeBeforeRestore) {
                assertAcked(indicesAdmin().prepareClose(indexName));
            }
            final var restore = clusterAdmin().prepareRestoreSnapshot(TEST_REQUEST_TIMEOUT, "test-repo", snapshot)
                .setIndices(indexName)
                .setWaitForCompletion(true);
            restore.request().restoreOverExisting(closeBeforeRestore == false);
            assertEquals(0, restore.get().getRestoreInfo().failedShards());
            ensureGreen(indexName);
            assertEquals(identity, resolveIndex(indexName));
            assertHitCount(prepareSearch(indexName), snapshot.equals("before-reshard") ? 20 : 21);
            if (snapshot.equals("before-reshard")) {
                assertEquals(1, getNumShards(indexName).numPrimaries);
                assertBusy(() -> assertFalse(hasShardFiles(removedContainer)), 30, TimeUnit.SECONDS);
            } else {
                assertEquals(expandedShards, getNumShards(indexName).numPrimaries);
            }
        }
        // Reusing the removed IDs through another reshard must be safe too, not just through a larger snapshot restore.
        final var beforeSplit = clusterAdmin().prepareState(TEST_REQUEST_TIMEOUT).get().getState().metadata().getProject().index(indexName);
        client(indexNode).execute(TransportReshardAction.TYPE, new ReshardIndexRequest(indexName)).actionGet(SAFE_AWAIT_TIMEOUT);
        awaitClusterState(state -> state.metadata().getProject().index(indexName).getReshardingMetadata() == null);
        ensureGreen(indexName);
        assertEquals(expandedShards, getNumShards(indexName).numPrimaries);
        final var afterSplit = clusterAdmin().prepareState(TEST_REQUEST_TIMEOUT).get().getState().metadata().getProject().index(indexName);
        for (int shard = 1; shard < expandedShards; shard++) {
            assertThat(afterSplit.primaryTerm(shard), greaterThanOrEqualTo(beforeSplit.primaryTerm(0)));
        }
        assertHitCount(prepareSearch(indexName), 20);
        // Snapshot data must remain usable after the removed live shard files have been collected.
        final var restore = clusterAdmin().prepareRestoreSnapshot(TEST_REQUEST_TIMEOUT, "test-repo", "after-reshard")
            .setIndices(indexName)
            .setWaitForCompletion(true);
        restore.request().restoreOverExisting(true);
        assertEquals(0, restore.get().getRestoreInfo().failedShards());
        ensureGreen(indexName);
        assertHitCount(prepareSearch(indexName), 21);
    }

    private static boolean hasShardFiles(BlobContainer container) throws IOException {
        if (container.listBlobs(OperationPurpose.INDICES).isEmpty() == false) {
            return true;
        }
        for (BlobContainer child : container.children(OperationPurpose.INDICES).values()) {
            if (hasShardFiles(child)) {
                return true;
            }
        }
        return false;
    }

    public void testStaleIndicesAreCleanedEventually() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        var masterNode = startMasterNode();

        var indexNode = startIndexNode();
        startIndexNode();
        ensureStableCluster(3);

        var indexNames = randomArray(1, 3, String[]::new, ESTestCase::randomIdentifier);
        createAndPopulateIndex(indexNode, indexNames);

        var indexUUIDs = resolveIndexUUID(indexNames);
        internalCluster().stopNode(indexNode);

        ensureRed(masterNode);
        assertIndexExistsInObjectStore(indexUUIDs);

        final int numDeleted = between(1, indexNames.length);
        client().admin().indices().prepareDelete(subArray(indexNames, 0, numDeleted)).get();

        assertBusy(() -> {
            assertIndexDoesNotExistsInObjectStore(subArray(indexUUIDs, 0, numDeleted));
            if (numDeleted < indexNames.length) {
                assertIndexExistsInObjectStore(subArray(indexUUIDs, numDeleted));
            }
        });
    }

    public void testStaleIndicesAreCleanedAfterAMasterFailover() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        var masterNode = startMasterNode();
        var masterNode2 = startMasterNode();

        var indexNode = startIndexNode();
        startIndexNode();
        ensureStableCluster(4);

        var stoppedMasterNode = internalCluster().getMasterName();

        var indexNames = randomArray(1, 3, String[]::new, ESTestCase::randomIdentifier);
        createAndPopulateIndex(indexNode, indexNames);

        internalCluster().stopCurrentMasterNode();

        internalCluster().stopNode(indexNode);

        var indexUUIDs = resolveIndexUUID(indexNames);

        ensureRed(stoppedMasterNode.equals(masterNode) ? masterNode2 : masterNode);
        assertIndexExistsInObjectStore(indexUUIDs);

        final int numDeleted = between(1, indexNames.length);
        client().admin().indices().prepareDelete(subArray(indexNames, 0, numDeleted)).get();

        assertBusy(() -> {
            assertIndexDoesNotExistsInObjectStore(subArray(indexUUIDs, 0, numDeleted));
            if (numDeleted < indexNames.length) {
                assertIndexExistsInObjectStore(subArray(indexUUIDs, numDeleted));
            }
        });
    }

    public void testStaleIndicesAreCleanedAfterThePersistentTaskNodeFails() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        startMasterNode();

        // Since StaleIndicesGCTask.TASK_NAME is only allocated in Index nodes,
        // it will be allocated in this node.
        var indexNode = startIndexNode();
        ensureStableCluster(2);

        var indexNames = randomArray(1, 3, String[]::new, ESTestCase::randomIdentifier);
        createAndPopulateIndex(indexNode, indexNames);
        var indexUUIDs = resolveIndexUUID(indexNames);

        internalCluster().stopNode(indexNode);
        assertIndexExistsInObjectStore(indexUUIDs);

        final int numDeleted = between(1, indexNames.length);
        client().admin().indices().prepareDelete(subArray(indexNames, 0, numDeleted)).get();
        // no index node can take care of cleaning the stale files
        assertIndexExistsInObjectStore(indexUUIDs);

        startIndexNode();
        assertBusy(() -> {
            assertIndexDoesNotExistsInObjectStore(subArray(indexUUIDs, 0, numDeleted));
            if (numDeleted < indexNames.length) {
                assertIndexExistsInObjectStore(subArray(indexUUIDs, numDeleted));
            }
        });
    }

    public void testStaleIndicesAreCleanedOnlyWhenGCIsEnabled() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        startMasterNode(Settings.builder().put(ObjectStoreGCTask.STALE_INDICES_GC_ENABLED_SETTING.getKey(), false).build());

        var indexNode = startIndexNode(Settings.builder().put(ObjectStoreGCTask.STALE_INDICES_GC_ENABLED_SETTING.getKey(), false).build());
        startIndexNode(Settings.builder().put(ObjectStoreGCTask.STALE_INDICES_GC_ENABLED_SETTING.getKey(), false).build());
        ensureStableCluster(3);

        var indexNames = randomArray(1, 3, String[]::new, ESTestCase::randomIdentifier);
        createAndPopulateIndex(indexNode, indexNames);

        var indexUUIDs = resolveIndexUUID(indexNames);
        internalCluster().stopNode(indexNode);

        assertIndexExistsInObjectStore(indexUUIDs);

        final int numDeleted = between(1, indexNames.length);
        client().admin().indices().prepareDelete(subArray(indexNames, 0, numDeleted)).get();

        safeSleep(SEVERAL_GC_INTERVALS);
        assertIndexExistsInObjectStore(indexUUIDs);
    }

    enum DisruptionScenario {
        ISOLATED_NODE_RUNNING_GC,
        BLOCKED_CLUSTER_STATE_APPLIER
    }

    public void testBlockedClusterStateApplierInNodeRunningGCDoesNotDeleteNewIndexData() throws Exception {
        doTestNoNewIndexDataIsDeletedUnderDisruptions(DisruptionScenario.BLOCKED_CLUSTER_STATE_APPLIER);
    }

    public void testIsolatedNodeRunningGCDoesNotDeleteNewIndexData() throws Exception {
        doTestNoNewIndexDataIsDeletedUnderDisruptions(DisruptionScenario.ISOLATED_NODE_RUNNING_GC);
    }

    public void doTestNoNewIndexDataIsDeletedUnderDisruptions(DisruptionScenario disruptionScenario) throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        // The node running the GC task is disrupted below, so it never acknowledges a cluster state it is sent and the master waits out
        // this timeout on every single publication. The state is already committed by then (the master is the only master-eligible node,
        // so it is its own quorum), and the publication just takes this long to complete, so keep the timeout short.
        var masterNode = startMasterNode(
            Settings.builder().put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), TimeValue.timeValueSeconds(1)).build()
        );

        var indexNode = startIndexNode();
        var indexNode2 = startIndexNode();
        ensureStableCluster(3);

        var executingTaskNode = getNodeWhereGCTaskIsAssigned();
        var nodeWhereIndexIsAllocated = executingTaskNode.equals(indexNode2) ? indexNode : indexNode2;
        var executingTaskNodeRepositoryStrategy = new BlockingDeletesRepositoryStategy();
        setNodeRepositoryStrategy(executingTaskNode, executingTaskNodeRepositoryStrategy);

        var disruption = switch (disruptionScenario) {
            case ISOLATED_NODE_RUNNING_GC -> new NetworkDisruption(
                new NetworkDisruption.TwoPartitions(Set.of(executingTaskNode), Set.of(masterNode, nodeWhereIndexIsAllocated)),
                NetworkDisruption.UNRESPONSIVE
            );
            case BLOCKED_CLUSTER_STATE_APPLIER -> new BlockClusterStateProcessing(executingTaskNode, random());
        };
        internalCluster().setDisruptionScheme(disruption);
        disruption.startDisrupting();

        // Block the isolated node object store list to ensure that it will get the newly created index
        executingTaskNodeRepositoryStrategy.blockGetChildren();
        executingTaskNodeRepositoryStrategy.waitUntilGetChildrenIsBlocked();

        // Once the cluster is partitioned, all requests must go through the non-isolated nodes, so they can make progress
        var newIndices = randomArray(1, 2, String[]::new, ESTestCase::randomIdentifier);
        for (var newIndex : newIndices) {
            client(masterNode).admin()
                .indices()
                .prepareCreate(newIndex)
                .setSettings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                        .put("index.routing.allocation.require._name", nodeWhereIndexIsAllocated)
                        .build()
                )
                // The disrupted node never acks, so this request always burns its full timeout before returning an unacknowledged
                // response. Keep it short: the index is committed on the master regardless, and the green-health check below is what
                // actually establishes that the shard is ready.
                .setTimeout(TimeValue.timeValueSeconds(1))
                .execute()
                .get();
        }

        var healthResponse = client(masterNode).admin()
            .cluster()
            .prepareHealth(TEST_REQUEST_TIMEOUT, newIndices)
            .setWaitForGreenStatus()
            .get();
        assertFalse(healthResponse.isTimedOut());

        var indexUUIDs = resolveIndexUUID(masterNode, newIndices);
        assertIndexExistsInObjectStore(masterNode, indexUUIDs);

        var bulkRequest = client(nodeWhereIndexIsAllocated).prepareBulk();
        for (int i = 0; i < 10; i++) {
            bulkRequest.add(new IndexRequest(randomFrom(newIndices)).source("field", randomUnicodeOfCodepointLengthBetween(1, 25)));
        }
        assertNoFailures(bulkRequest.get());

        var flushResponse = client(nodeWhereIndexIsAllocated).admin().indices().prepareFlush(newIndices).get();
        assertNoFailures(flushResponse);

        executingTaskNodeRepositoryStrategy.unblockGetChildren();
        // Ensure that the isolated node has enough time to go through the listed files
        // and waits for the latest cluster state instead of deleting the newly created files
        safeSleep(SEVERAL_GC_INTERVALS);

        assertIndexExistsInObjectStore(masterNode, indexUUIDs);
        disruption.stopDisrupting();
    }

    /// The state that creates an index can also assign its primary, so the node running the GC can start writing into the new index's
    /// directory before it finishes applying that state. The master applies a state only after every node applied it, so at that point
    /// the master's applied state lacks the new index too. The GC must wait for the creating state instead of deleting the directory.
    /// See https://github.com/elastic/elasticsearch/issues/168587.
    public void testGCDoesNotDeleteIndexCreatedInStateBeingApplied() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        final var gcDisabled = Settings.builder().put(ObjectStoreGCTask.STALE_INDICES_GC_ENABLED_SETTING.getKey(), false).build();
        final var masterNode = startMasterNode(gcDisabled);
        final var indexNode = startIndexNode(gcDisabled);
        ensureStableCluster(2);

        final var indexName = randomIdentifier();
        final var newIndex = new AtomicReference<Index>();
        final var applying = new CountDownLatch(1);
        final var release = new CountDownLatch(1);
        final var indexNodeClusterService = internalCluster().getInstance(ClusterService.class, indexNode);
        final ClusterStateApplier blockingApplier = event -> {
            final var index = event.state().metadata().getProject().index(indexName);
            if (index != null && event.previousState().metadata().getProject().hasIndex(indexName) == false) {
                newIndex.set(index.getIndex());
                applying.countDown();
                safeAwait(release, TimeValue.timeValueSeconds(60));
            }
        };
        indexNodeClusterService.addLowPriorityApplier(blockingApplier);

        final var createFuture = client(masterNode).admin().indices().prepareCreate(indexName).setSettings(indexSettings(1, 0)).execute();
        safeAwait(applying);
        try {
            final var masterClusterService = internalCluster().getInstance(ClusterService.class, masterNode);
            assertFalse(indexNodeClusterService.state().metadata().getProject().hasIndex(indexName));
            assertFalse(masterClusterService.state().metadata().getProject().hasIndex(indexName));

            // Stands in for the new primary writing its first blob while the node is still applying the creating state.
            final var objectStore = getObjectStoreService(indexNode);
            final var blobContainer = objectStore.getProjectBlobContainer(new ShardId(newIndex.get(), 0), 1);
            final var blobName = randomAlphaOfLength(10);
            blobContainer.writeBlob(OperationPurpose.INDICES, blobName, new BytesArray(randomByteArrayOfLength(between(1, 100))), true);

            final var gcService = new StaleIndicesGCService(
                () -> objectStore,
                indexNodeClusterService,
                internalCluster().getInstance(ThreadPool.class, indexNode),
                client(indexNode)
            );
            final var gcFuture = new PlainActionFuture<Void>();
            gcService.cleanStaleIndices(gcFuture);
            // Without the fix the GC completes almost immediately, so give it a chance to do so before checking that it waited.
            assertFalse("GC completed while the creating state was being applied", waitUntil(gcFuture::isDone, 2, TimeUnit.SECONDS));
            assertTrue(blobContainer.blobExists(OperationPurpose.INDICES, blobName));

            release.countDown();
            safeGet(gcFuture);
            safeGet(createFuture);
            assertTrue(blobContainer.blobExists(OperationPurpose.INDICES, blobName));
        } finally {
            release.countDown();
            indexNodeClusterService.removeApplier(blockingApplier);
        }
    }

    public void testIndexDeletionAndGCConcurrentDeletes() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        startMasterNode();
        var indexNode = startIndexNode();
        var indexNode2 = startIndexNode();
        ensureStableCluster(3);

        var executingTaskNode = getNodeWhereGCTaskIsAssigned();
        var nodeWhereIndexIsAllocated = executingTaskNode.equals(indexNode2) ? indexNode : indexNode2;

        var newIndices = randomArray(1, 3, String[]::new, ESTestCase::randomIdentifier);
        createAndPopulateIndex(nodeWhereIndexIsAllocated, newIndices);

        ensureGreen(newIndices);

        var indexUUIDs = resolveIndexUUID(newIndices);
        assertIndexExistsInObjectStore(indexUUIDs);

        var executingTaskNodeRepositoryStrategy = new BlockingDeletesRepositoryStategy();
        setNodeRepositoryStrategy(executingTaskNode, executingTaskNodeRepositoryStrategy);
        var nodeWhereIndexIsAllocatedRepositoryStrategy = new BlockingDeletesRepositoryStategy();
        setNodeRepositoryStrategy(nodeWhereIndexIsAllocated, nodeWhereIndexIsAllocatedRepositoryStrategy);

        executingTaskNodeRepositoryStrategy.blockDeletes();
        nodeWhereIndexIsAllocatedRepositoryStrategy.blockDeletes();

        final int numDeleted = between(1, newIndices.length);
        client().admin().indices().prepareDelete(subArray(newIndices, 0, numDeleted)).get();

        // This is a bit implementation specific, but it's the only way to ensure that
        // both nodes are waiting on the deletion.
        executingTaskNodeRepositoryStrategy.waitUntilDeleteDirectoryIsBlocked();
        nodeWhereIndexIsAllocatedRepositoryStrategy.waitUntilSegmentDeleteIsBlocked();

        // Unblock the deletes in random order
        if (randomBoolean()) {
            executingTaskNodeRepositoryStrategy.unblockDeletes();
            nodeWhereIndexIsAllocatedRepositoryStrategy.unblockDeletes();
        } else {
            nodeWhereIndexIsAllocatedRepositoryStrategy.unblockDeletes();
            executingTaskNodeRepositoryStrategy.unblockDeletes();
        }

        assertBusy(() -> {
            assertIndexDoesNotExistsInObjectStore(subArray(indexUUIDs, 0, numDeleted));
            if (numDeleted < newIndices.length) {
                assertIndexExistsInObjectStore(subArray(indexUUIDs, numDeleted));
            }
        });
    }

    /**
     * Verify that on failure to write using chunked writes, we do not accidentally delete files
     * (bug that we had, notice that assertions must be disabled to provoke it directly)
     */
    public void testWriteFailure() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        var masterNode = startMasterOnlyNode(
            Settings.builder()
                .put(FOLLOWER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
                .put(FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
                .build()
        );
        var extraSettings = Settings.builder()
            .put(StatelessClusterConsistencyService.DELAYED_CLUSTER_CONSISTENCY_INTERVAL_SETTING.getKey(), "100ms")
            .build();
        var indexNode = startIndexNode(extraSettings);
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        IntStream.range(0, between(5, 10)).forEach(i -> {
            indexDocs(indexName, between(1, 5));
            flush(indexName);
        });

        forceMerge();

        IntStream.range(0, between(3, 7)).forEach(i -> {
            indexDocs(indexName, between(1, 5));
            flush(indexName);
        });

        String id = randomIdentifier();
        index(indexName, id, Map.of("field", "test"));
        flush(indexName);
        // should have 5-9 segments now, merge policy merges at 10 at same tier.

        // strategy that invokes the writer but then fails, which is what will if S3 fails. We never stop failing on it until node
        // dies.
        CountDownLatch failed = new CountDownLatch(1);
        setNodeRepositoryStrategy(indexNode, new StatelessMockRepositoryStrategy() {
            @Override
            public void blobContainerWriteBlobAtomic(
                CheckedRunnable<IOException> original,
                OperationPurpose purpose,
                String blobName,
                InputStream inputStream,
                long blobSize,
                boolean failIfAlreadyExists
            ) throws IOException {
                if (BatchedCompoundCommit.startsWithBlobPrefix(blobName)) {
                    logger.info("--> simulate failure on [{}]", blobName);
                    failed.countDown();
                    throw new IOException("simulate failure after write");
                } else {
                    original.run();
                }
            }
        });

        indicesAdmin().prepareForceMerge().setMaxNumSegments(between(1, 3)).execute();

        failed.await();
        // Ensure external searcher is refreshed too. Flush only refreshes internal searcher. This means that the commits are not
        // decRef'ed and thus not released without this.
        findIndexShard(indexName).refresh("test");

        // wait for any potential scheduled deletions, including reading the lease.
        assertBusy(() -> { assertFalse(internalCluster().getInstance(StatelessCommitCleaner.class, indexNode).hasPendingDeletes()); });
        var disruption = new NetworkDisruption(
            new NetworkDisruption.TwoPartitions(Set.of(indexNode), Set.of(masterNode)),
            NetworkDisruption.DISCONNECT
        );
        internalCluster().setDisruptionScheme(disruption);
        disruption.startDisrupting();

        assertBusy(() -> {
            assertThat(
                client(masterNode).admin().cluster().prepareHealth(TEST_REQUEST_TIMEOUT, indexName).get().getStatus(),
                equalTo(ClusterHealthStatus.RED)
            );
        });

        var indexNode2 = startIndexNode(extraSettings);

        assertBusy(() -> {
            assertThat(
                client(masterNode).admin().cluster().prepareHealth(TEST_REQUEST_TIMEOUT, indexName).get().getStatus(),
                equalTo(ClusterHealthStatus.GREEN)
            );
        });

        setNodeRepositoryStrategy(indexNode, new StatelessMockRepositoryStrategy());
        disruption.stopDisrupting();

        internalCluster().restartNode(indexNode2);

        ensureGreen();

        client().admin()
            .indices()
            .prepareUpdateSettings(indexName)
            .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1))
            .get();

        startSearchNode();

        ensureGreen();

        // verify that we have not lost any data.
        // before the fix, we would mostly fail in this line, because the new index node would see an empty object store and thus recover
        // "ok", but having lost all data.
        assertThat(client().prepareGet(indexName, id).get().isExists(), is(true));
    }

    private static String getNodeWhereGCTaskIsAssigned() {
        var state = client().admin().cluster().prepareState(TEST_REQUEST_TIMEOUT).get().getState();
        PersistentTasksCustomMetadata persistentTasks = state.metadata().getProject().custom(PersistentTasksCustomMetadata.TYPE);
        var nodeId = persistentTasks.getTask(ObjectStoreGCTask.TASK_NAME).getAssignment().getExecutorNode();
        var executingTaskNode = state.nodes().resolveNode(nodeId).getName();
        return executingTaskNode;
    }

    private void createAndPopulateIndex(String indexNode, String... indexNames) {
        for (var indexName : indexNames) {
            createIndex(
                indexName,
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put("index.routing.allocation.require._name", indexNode)
                    .build()
            );
            // These tests only assert on the presence or absence of the per-index blob containers, so a handful of docs spread over a
            // couple of commits is enough to give the GC something to list and delete. Larger indices only slow the suite down, since
            // every flush uploads to the object store and every extra segment adds merge work to wait for after the test.
            var numberOfSegments = randomIntBetween(2, 3);
            for (int i = 0; i < numberOfSegments; i++) {
                indexDocs(indexName, 10);
                flush(indexName);
            }
        }
    }

    private void assertIndexExistsInObjectStore(String... indexUUIDs) throws Exception {
        assertThat(getIndicesInBlobStore(), containsInAnyOrder(indexUUIDs));
    }

    private void assertIndexExistsInObjectStore(String viaNode, String... indexUUIDs) throws Exception {
        assertThat(getIndicesInBlobStore(viaNode), containsInAnyOrder(indexUUIDs));
    }

    private void assertIndexDoesNotExistsInObjectStore(String... indexUUIDs) throws Exception {
        assertThat(getIndicesInBlobStore(), not(hasItems(indexUUIDs)));
    }

    private static Set<String> getIndicesInBlobStore() throws IOException {
        return getIndicesInBlobStore(null);
    }

    private static Set<String> getIndicesInBlobStore(String viaNode) throws IOException {
        var objectStoreService = viaNode == null ? getCurrentMasterObjectStoreService() : getObjectStoreService(viaNode);
        return objectStoreService.getIndicesBlobContainer(ProjectId.DEFAULT).children(OperationPurpose.INDICES).keySet();
    }

    private String[] resolveIndexUUID(String... indexNames) {
        return resolveIndexUUID(null, indexNames);
    }

    private String[] resolveIndexUUID(String viaNode, String... indexNames) {
        var state = client(viaNode).admin().cluster().prepareState(TEST_REQUEST_TIMEOUT).get().getState();
        final List<String> indexUUIDs = new ArrayList<>();
        for (var indexName : indexNames) {
            var indexMetadata = state.metadata().getProject().index(indexName);
            if (indexMetadata == null) {
                logger.warn("Index [{}] is not found in cluster state: {}", indexName, Strings.toTruncatedString(state, true, true));
            }
            indexUUIDs.add(indexMetadata.getIndexUUID());
        }
        return indexUUIDs.toArray(String[]::new);
    }

    private String startMasterNode() {
        return startMasterNode(Settings.EMPTY);
    }

    private String startMasterNode(Settings settings) {
        // Quick fail-over
        return internalCluster().startMasterOnlyNode(
            nodeSettings().put(StoreHeartbeatService.MAX_MISSED_HEARTBEATS.getKey(), 1)
                .put(StoreHeartbeatService.HEARTBEAT_FREQUENCY.getKey(), TimeValue.timeValueSeconds(1))
                .put(settings)
                .build()
        );
    }

    private void ensureRed(String masterNode) throws Exception {
        assertBusy(() -> {
            var healthResponse = client(masterNode).admin().cluster().prepareHealth(TEST_REQUEST_TIMEOUT).get();
            assertFalse(healthResponse.isTimedOut());
            assertThat(healthResponse.getStatus(), is(ClusterHealthStatus.RED));
        });
    }

    // Create a sub-array from start (inclusive) to end (exclusive)
    private String[] subArray(String[] array, int start, int end) {
        return Arrays.copyOfRange(array, start, end);
    }

    // Create a sub-array from start (inclusive)
    private String[] subArray(String[] array, int start) {
        return Arrays.copyOfRange(array, start, array.length);
    }

    public static class BlockingDeletesRepositoryStategy extends StatelessMockRepositoryStrategy {
        final AtomicBoolean blockDeletes = new AtomicBoolean();
        volatile CountDownLatch blockDeleteLatch = new CountDownLatch(0);
        volatile CountDownLatch deleteDirectoryBlocked = new CountDownLatch(0);
        volatile CountDownLatch batchDeleteBlocked = new CountDownLatch(0);

        final AtomicBoolean blockGetChildren = new AtomicBoolean();
        // This latch is set when operations should be blocked, and then unset when they should resume.
        volatile CountDownLatch blockGetChildrenLatch = new CountDownLatch(0);
        // This latch is decremented when a caller gets blocked. Allows another caller to wait
        // for an operation to get blocked.
        volatile CountDownLatch getChildrenBlocked = new CountDownLatch(0);

        void blockDeletes() {
            if (blockDeletes.compareAndSet(false, true)) {
                blockDeleteLatch = new CountDownLatch(1);
                deleteDirectoryBlocked = new CountDownLatch(1);
                batchDeleteBlocked = new CountDownLatch(1);
            }
        }

        void blockGetChildren() {
            if (blockGetChildren.compareAndSet(false, true)) {
                blockGetChildrenLatch = new CountDownLatch(1);
                getChildrenBlocked = new CountDownLatch(1);
            }
        }

        void waitUntilDeleteDirectoryIsBlocked() {
            safeAwait(deleteDirectoryBlocked);
        }

        void waitUntilSegmentDeleteIsBlocked() {
            safeAwait(batchDeleteBlocked);
        }

        void waitUntilGetChildrenIsBlocked() {
            safeAwait(getChildrenBlocked);
        }

        void unblockDeletes() {
            var blockLatch = blockDeleteLatch;
            if (blockDeletes.compareAndSet(true, false)) {
                blockLatch.countDown();
            }
        }

        void unblockGetChildren() {
            var blockLatch = blockGetChildrenLatch;
            if (blockGetChildren.compareAndSet(true, false)) {
                blockLatch.countDown();
            }
        }

        void maybeBlockGetChildren() {
            if (blockGetChildren.get()) {
                getChildrenBlocked.countDown();
            }
            safeAwait(blockGetChildrenLatch);
        }

        void maybeBlockDeletes(CountDownLatch latch) {
            if (blockDeletes.get()) {
                latch.countDown();
            }
            safeAwait(blockDeleteLatch);
        }

        void safeAwait(CountDownLatch latch) {
            try {
                assertTrue(latch.await(60, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail(e);
            }
        }

        @Override
        public void blobStoreDeleteBlobsIgnoringIfNotExists(
            CheckedRunnable<IOException> originalRunnable,
            OperationPurpose purpose,
            Iterator<String> blobNames
        ) throws IOException {
            maybeBlockDeletes(batchDeleteBlocked);
            originalRunnable.run();
        }

        @Override
        public Map<String, BlobContainer> blobContainerChildren(
            CheckedSupplier<Map<String, BlobContainer>, IOException> originalSupplier,
            OperationPurpose purpose
        ) throws IOException {
            maybeBlockGetChildren();
            return originalSupplier.get();
        }

        @Override
        public DeleteResult blobContainerDelete(CheckedSupplier<DeleteResult, IOException> originalSupplier, OperationPurpose purpose)
            throws IOException {
            maybeBlockDeletes(deleteDirectoryBlocked);
            return originalSupplier.get();
        }
    }
}
