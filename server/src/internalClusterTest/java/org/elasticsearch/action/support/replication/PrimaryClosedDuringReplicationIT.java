/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.support.replication;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.close.CloseIndexResponse;
import org.elasticsearch.action.admin.indices.close.TransportVerifyShardBeforeCloseAction;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.action.shard.FailedShardEntry;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.ESIntegTestCase.ClusterScope;
import org.elasticsearch.test.ESIntegTestCase.Scope;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Checks that a primary which closes while a write to its replica is in flight leaves the replica in the in-sync set, so the replica
 * can be promoted and the write retried on it.
 */
@ClusterScope(scope = Scope.TEST, numDataNodes = 0)
public class PrimaryClosedDuringReplicationIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MockTransportService.TestPlugin.class);
    }

    /**
     * Assert the replica stays in-sync, is promoted and serves the retried write when the primary shard fails during a write to it.
     * The primary's own failure reaches the master after any report about the replica, so a replica wrongly reported as failed is
     * marked stale first and no in-sync copy is left to promote.
     */
    public void testReplicaStaysInSyncWhenPrimaryClosesDuringReplication() throws Exception {
        final String index = randomIdentifier();
        final String masterNode = internalCluster().startMasterOnlyNode();
        internalCluster().startDataOnlyNodes(2);
        createIndex(index, indexSettings(1, 1).build());
        final ShardId shardId = new ShardId(resolveIndex(index), 0);
        final int warmUpDocs = between(1, 5);
        for (int i = 0; i < warmUpDocs; i++) {
            prepareIndex(index).setSource("field", randomAlphaOfLength(8)).get();
        }
        ensureGreen(index);

        final ClusterService masterClusterService = internalCluster().getInstance(ClusterService.class, masterNode);
        final ClusterState initialState = masterClusterService.state();
        final ShardRouting primaryRouting = initialState.routingTable().shardRoutingTable(shardId).primaryShard();
        final ShardRouting replicaRouting = initialState.routingTable().shardRoutingTable(shardId).replicaShards().get(0);
        final String replicaAllocationId = replicaRouting.allocationId().getId();
        final String primaryNode = initialState.nodes().get(primaryRouting.currentNodeId()).getName();
        final String replicaNode = initialState.nodes().get(replicaRouting.currentNodeId()).getName();

        final int heldDocs = between(1, 5);
        // Seq nos start at 0, so the last document of the held write is the one after all the warm-up documents.
        final long heldSeqNo = warmUpDocs + heldDocs - 1;

        final CountDownLatch replicaRequestHeld = new CountDownLatch(1);
        final SubscribableListener<Void> replicaRequestGate = holdReplicaRequests(
            replicaNode,
            TransportShardBulkAction.ACTION_NAME,
            replicaRequestHeld
        );
        final SubscribableListener<Void> primaryFailureGate = holdPrimaryFailure(masterNode, primaryRouting.allocationId().getId());
        final AtomicBoolean primaryWasUnassigned = new AtomicBoolean();
        final ClusterStateListener primaryUnassignedListener = (ClusterChangedEvent event) -> {
            if (event.state().routingTable().shardRoutingTable(shardId).primaryShard().unassigned()) {
                primaryWasUnassigned.set(true);
            }
        };
        masterClusterService.addListener(primaryUnassignedListener);

        try {
            final PlainActionFuture<BulkResponse> bulkFuture = sendBulkOfSize(index, heldDocs);
            safeAwait(replicaRequestHeld);

            final IndexShard primaryShard = awaitPrimaryHasPersisted(primaryNode, shardId, heldSeqNo);
            primaryShard.failShard("test", new IOException("simulated"));
            awaitPrimaryPhaseFinished(primaryNode, TransportShardBulkAction.ACTION_NAME);
            primaryFailureGate.onResponse(null);

            final BulkResponse bulkResponse = safeGet(bulkFuture);
            assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
            assertReplicaPromotedAndInSync(masterClusterService.state(), index, shardId, replicaAllocationId);
            assertFalse("the primary was unassigned, so the replica must have been marked stale", primaryWasUnassigned.get());
        } finally {
            masterClusterService.removeListener(primaryUnassignedListener);
            primaryFailureGate.onResponse(null);
            replicaRequestGate.onResponse(null);
        }
    }

    /**
     * Assert phase 1 of verify-before-close is retried on the promoted copy and the close is acknowledged with the index closed and its
     * shard group green, when the primary fails while the replica's request is held and the replica becomes primary.
     */
    public void testCloseIndexAcknowledgedWhenPrimaryFailsDuringVerifyBeforeClose() throws Exception {
        final String index = randomIdentifier();
        final String masterNode = internalCluster().startMasterOnlyNode();
        internalCluster().startDataOnlyNodes(2);
        createIndex(index, indexSettings(1, 1).build());
        final ShardId shardId = new ShardId(resolveIndex(index), 0);
        for (int i = between(0, 5); i > 0; i--) {
            prepareIndex(index).setSource("field", randomAlphaOfLength(8)).get();
        }
        ensureGreen(index);

        final ClusterService masterClusterService = internalCluster().getInstance(ClusterService.class, masterNode);
        final ClusterState initialState = masterClusterService.state();
        final ShardRouting primaryRouting = initialState.routingTable().shardRoutingTable(shardId).primaryShard();
        final ShardRouting replicaRouting = initialState.routingTable().shardRoutingTable(shardId).replicaShards().get(0);
        final String primaryNode = initialState.nodes().get(primaryRouting.currentNodeId()).getName();
        final String replicaNode = initialState.nodes().get(replicaRouting.currentNodeId()).getName();

        final CountDownLatch replicaRequestHeld = new CountDownLatch(1);
        final SubscribableListener<Void> replicaRequestGate = holdReplicaRequests(
            replicaNode,
            TransportVerifyShardBeforeCloseAction.NAME,
            replicaRequestHeld
        );
        final SubscribableListener<Void> primaryFailureGate = holdPrimaryFailure(masterNode, primaryRouting.allocationId().getId());
        final AtomicInteger phase1OnFormerReplica = countPhase1VerifyRequests(replicaNode);

        try {
            final PlainActionFuture<CloseIndexResponse> closeFuture = new PlainActionFuture<>();
            indicesAdmin().prepareClose(index).execute(closeFuture);
            safeAwait(replicaRequestHeld);

            final IndexShard primaryShard = internalCluster().getInstance(IndicesService.class, primaryNode).getShardOrNull(shardId);
            assertNotNull(primaryShard);
            primaryShard.failShard("test", new IOException("simulated"));
            awaitPrimaryPhaseFinished(primaryNode, TransportVerifyShardBeforeCloseAction.NAME);
            primaryFailureGate.onResponse(null);
            replicaRequestGate.onResponse(null);

            final CloseIndexResponse closeResponse = safeGet(closeFuture);
            assertTrue("the close should be acknowledged", closeResponse.isAcknowledged());
            assertTrue("the shards should have acknowledged the close", closeResponse.isShardsAcknowledged());
            assertThat(masterClusterService.state().metadata().getProject().index(index).getState(), equalTo(IndexMetadata.State.CLOSE));
            assertThat("phase 1 should have been retried on the promoted copy", phase1OnFormerReplica.get(), greaterThanOrEqualTo(1));
            ensureGreen(index);
        } finally {
            primaryFailureGate.onResponse(null);
            replicaRequestGate.onResponse(null);
        }
    }

    /**
     * Assert the write fails with an index not found exception and no copy is reported as failed to the master, when the index is
     * deleted while the replica's request is held and the closing primary cancels it.
     */
    public void testWriteFailsAsIndexNotFoundWhenIndexIsDeletedDuringReplication() throws Exception {
        final String index = randomIdentifier();
        final String masterNode = internalCluster().startMasterOnlyNode();
        internalCluster().startDataOnlyNodes(2);
        createIndex(index, indexSettings(1, 1).build());
        final ShardId shardId = new ShardId(resolveIndex(index), 0);
        ensureGreen(index);

        final ClusterState initialState = internalCluster().getInstance(ClusterService.class, masterNode).state();
        final ShardRouting primaryRouting = initialState.routingTable().shardRoutingTable(shardId).primaryShard();
        final ShardRouting replicaRouting = initialState.routingTable().shardRoutingTable(shardId).replicaShards().get(0);
        final String primaryNode = initialState.nodes().get(primaryRouting.currentNodeId()).getName();
        final String replicaNode = initialState.nodes().get(replicaRouting.currentNodeId()).getName();

        final CountDownLatch replicaRequestHeld = new CountDownLatch(1);
        final SubscribableListener<Void> replicaRequestGate = holdReplicaRequests(
            replicaNode,
            TransportShardBulkAction.ACTION_NAME,
            replicaRequestHeld
        );
        final AtomicInteger replicaFailedReports = countShardFailedReports(masterNode, replicaRouting.allocationId().getId());

        try {
            final int docs = between(1, 5);
            final PlainActionFuture<BulkResponse> bulkFuture = sendBulkOfSize(index, docs);
            safeAwait(replicaRequestHeld);

            final PlainActionFuture<AcknowledgedResponse> deleteFuture = new PlainActionFuture<>();
            indicesAdmin().prepareDelete(index).execute(deleteFuture);
            awaitPrimaryPhaseFinished(primaryNode, TransportShardBulkAction.ACTION_NAME);
            replicaRequestGate.onResponse(null);

            final BulkResponse bulkResponse = safeGet(bulkFuture);
            assertTrue(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
            for (BulkItemResponse item : bulkResponse) {
                assertTrue("no write should be acknowledged", item.isFailed());
                assertThat(ExceptionsHelper.unwrapCause(item.getFailure().getCause()), instanceOf(IndexNotFoundException.class));
            }
            assertAcked(safeGet(deleteFuture));
            assertThat("no copy should have been reported as failed", replicaFailedReports.get(), equalTo(0));
        } finally {
            replicaRequestGate.onResponse(null);
        }
    }

    /** Counts the shard-failed reports the master receives for the allocation id, passing each one on unchanged. */
    private static AtomicInteger countShardFailedReports(String masterNode, String allocationId) {
        final AtomicInteger count = new AtomicInteger();
        MockTransportService.getInstance(masterNode)
            .addRequestHandlingBehavior(ShardStateAction.SHARD_FAILED_ACTION_NAME, (handler, request, channel, task) -> {
                if (request instanceof FailedShardEntry entry && entry.getAllocationId().equals(allocationId)) {
                    count.incrementAndGet();
                }
                handler.messageReceived(request, channel, task);
            });
        return count;
    }

    /** Counts the phase 1 verify-before-close requests the node receives as a primary, passing each one on unchanged. */
    private static AtomicInteger countPhase1VerifyRequests(String node) {
        final AtomicInteger count = new AtomicInteger();
        MockTransportService.getInstance(node)
            .addRequestHandlingBehavior(TransportVerifyShardBeforeCloseAction.NAME + "[p]", (handler, request, channel, task) -> {
                if (((TransportReplicationAction.ConcreteShardRequest<?>) request)
                    .getRequest() instanceof TransportVerifyShardBeforeCloseAction.ShardRequest shardRequest
                    && shardRequest.isPhase1()) {
                    count.incrementAndGet();
                }
                handler.messageReceived(request, channel, task);
            });
        return count;
    }

    /** Holds the replica's incoming request for the action until the returned gate completes, and counts down once it has arrived. */
    private static SubscribableListener<Void> holdReplicaRequests(String replicaNode, String action, CountDownLatch requestHeld) {
        final SubscribableListener<Void> gate = new SubscribableListener<>();
        MockTransportService.getInstance(replicaNode).addRequestHandlingBehavior(action + "[r]", (handler, request, channel, task) -> {
            gate.addListener(ActionListener.wrap(ignored -> handler.messageReceived(request, channel, task), e -> fail(e, "unexpected")));
            requestHeld.countDown();
        });
        return gate;
    }

    /**
     * Holds the primary's own shard-failed request on the master until the returned gate completes, so the master sees any report
     * about the replica first.
     */
    private static SubscribableListener<Void> holdPrimaryFailure(String masterNode, String primaryAllocationId) {
        final SubscribableListener<Void> gate = new SubscribableListener<>();
        MockTransportService.getInstance(masterNode)
            .addRequestHandlingBehavior(ShardStateAction.SHARD_FAILED_ACTION_NAME, (handler, request, channel, task) -> {
                if (request instanceof FailedShardEntry entry && entry.getAllocationId().equals(primaryAllocationId)) {
                    gate.addListener(
                        ActionListener.wrap(ignored -> handler.messageReceived(request, channel, task), e -> fail(e, "unexpected"))
                    );
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });
        return gate;
    }

    private static PlainActionFuture<BulkResponse> sendBulkOfSize(String index, int docs) {
        final PlainActionFuture<BulkResponse> bulkFuture = new PlainActionFuture<>();
        final BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < docs; i++) {
            bulkRequest.add(new IndexRequest(index).source("field", randomAlphaOfLength(8)));
        }
        client().bulk(bulkRequest, bulkFuture);
        return bulkFuture;
    }

    /** Waits until the primary has persisted the write, so its own translog sync can't be the first thing to fail. */
    private IndexShard awaitPrimaryHasPersisted(String primaryNode, ShardId shardId, long seqNo) throws Exception {
        final IndexShard primaryShard = internalCluster().getInstance(IndicesService.class, primaryNode).getShardOrNull(shardId);
        assertNotNull(primaryShard);
        assertBusy(() -> assertThat(primaryShard.getLocalCheckpoint(), greaterThanOrEqualTo(seqNo)));
        return primaryShard;
    }

    private void awaitPrimaryPhaseFinished(String primaryNode, String action) throws Exception {
        final TransportService primaryTransportService = internalCluster().getInstance(TransportService.class, primaryNode);
        assertBusy(
            () -> assertFalse(
                "primary phase of the write is still running",
                primaryTransportService.getTaskManager().getTasks().values().stream().anyMatch(t -> t.getAction().equals(action + "[p]"))
            )
        );
    }

    private static void assertReplicaPromotedAndInSync(ClusterState finalState, String index, ShardId shardId, String replicaAllocationId) {
        assertThat(
            "the former replica should have been promoted",
            finalState.routingTable().shardRoutingTable(shardId).primaryShard().allocationId().getId(),
            equalTo(replicaAllocationId)
        );
        assertThat(
            "the replica should still be in-sync",
            finalState.metadata().getProject().index(index).inSyncAllocationIds(0),
            hasItem(replicaAllocationId)
        );
    }
}
