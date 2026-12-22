/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.support.replication;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.close.CloseIndexResponse;
import org.elasticsearch.action.admin.indices.close.TransportVerifyShardBeforeCloseAction;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.action.shard.FailedShardEntry;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.ESIntegTestCase.ClusterScope;
import org.elasticsearch.test.ESIntegTestCase.Scope;
import org.elasticsearch.test.transport.MockTransportService;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.TaskAssertions.assertAllTasksHaveFinished;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;

/**
 * Checks that a primary which closes while a write to its replica is in flight leaves the replica in the in-sync set.
 */
@ClusterScope(scope = Scope.TEST, numDataNodes = 0)
public class PrimaryClosedDuringReplicationIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MockTransportService.TestPlugin.class);
    }

    /**
     * Assert the replica stays in-sync, is promoted and serves the retried write when the primary shard fails during a write to it.
     */
    public void testReplicaStaysInSyncWhenPrimaryClosesDuringReplication() throws Exception {
        final ReplicatedShard shard = startReplicatedShard();
        final int warmUpDocs = between(1, 5);
        indexDocs(shard.index(), warmUpDocs);
        final ClusterService masterClusterService = internalCluster().getInstance(ClusterService.class, shard.masterNode());

        final int heldDocs = between(1, 5);
        // Seq nos start at 0, so the last document of the held write is the one after all the warm-up documents.
        final long heldSeqNo = warmUpDocs + heldDocs - 1;

        final CountDownLatch replicaRequestHeld = new CountDownLatch(1);
        final SubscribableListener<Void> replicaRequestGate = holdReplicaRequests(
            shard.replicaNode(),
            TransportShardBulkAction.ACTION_NAME,
            replicaRequestHeld
        );
        // The primary's own shard-failed report is held so the master hears about the replica first.
        final SubscribableListener<Void> primaryFailureGate = holdPrimaryFailure(shard.masterNode(), shard.primaryAllocationId());

        try {
            final BulkRequestBuilder bulkRequest = client().prepareBulk();
            for (int i = 0; i < heldDocs; i++) {
                bulkRequest.add(prepareIndex(shard.index()).setSource("field", randomAlphaOfLength(8)));
            }
            final PlainActionFuture<BulkResponse> bulkFuture = new PlainActionFuture<>();
            bulkRequest.execute(bulkFuture);
            safeAwait(replicaRequestHeld);

            // The primary fails only once it has persisted the write, while the replica's copy is still held.
            awaitPrimaryHasPersisted(shard.primaryNode(), shard.shardId(), heldSeqNo);
            failPrimaryWhileHeld(shard.primaryNode(), shard.shardId(), TransportShardBulkAction.ACTION_NAME);
            primaryFailureGate.onResponse(null);

            final BulkResponse bulkResponse = safeGet(bulkFuture);
            assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
            assertReplicaPromotedAndInSync(masterClusterService, shard);
        } finally {
            primaryFailureGate.onResponse(null);
            replicaRequestGate.onResponse(null);
        }
    }

    /**
     * Assert the close is acknowledged, with the index closed and its shard group green, when the primary fails while the replica's
     * verify-before-close request is held. Phase 1 (which syncs the persisted local checkpoint to the primary, before phase 2 verifies and
     * flushes) is then retried on the replica, which is promoted in its place.
     */
    public void testCloseIndexAcknowledgedWhenPrimaryFailsDuringVerifyBeforeClose() throws Exception {
        final ReplicatedShard shard = startReplicatedShard();
        indexDocs(shard.index(), between(0, 5));
        final ClusterService masterClusterService = internalCluster().getInstance(ClusterService.class, shard.masterNode());

        final CountDownLatch replicaRequestHeld = new CountDownLatch(1);
        final SubscribableListener<Void> replicaRequestGate = holdReplicaRequests(
            shard.replicaNode(),
            TransportVerifyShardBeforeCloseAction.NAME,
            replicaRequestHeld
        );
        final SubscribableListener<Void> primaryFailureGate = holdPrimaryFailure(shard.masterNode(), shard.primaryAllocationId());
        final AtomicInteger phase1OnFormerReplica = countPhase1RequestsOn(shard.replicaNode());

        try {
            final PlainActionFuture<CloseIndexResponse> closeFuture = new PlainActionFuture<>();
            indicesAdmin().prepareClose(shard.index()).execute(closeFuture);
            safeAwait(replicaRequestHeld);

            failPrimaryWhileHeld(shard.primaryNode(), shard.shardId(), TransportVerifyShardBeforeCloseAction.NAME);
            primaryFailureGate.onResponse(null);
            replicaRequestGate.onResponse(null);

            final CloseIndexResponse closeResponse = safeGet(closeFuture);
            assertTrue("the close should be acknowledged", closeResponse.isAcknowledged());
            assertTrue("the shards should have acknowledged the close", closeResponse.isShardsAcknowledged());
            assertThat(
                masterClusterService.state().metadata().getProject().index(shard.index()).getState(),
                equalTo(IndexMetadata.State.CLOSE)
            );
            // Phase 1 runs again on the promoted copy, which proves the cancelled request was retried rather than dropped.
            assertThat("phase 1 should have been retried on the promoted copy", phase1OnFormerReplica.get(), greaterThanOrEqualTo(1));
            ensureGreen(shard.index());
        } finally {
            primaryFailureGate.onResponse(null);
            replicaRequestGate.onResponse(null);
        }
    }

    private record ReplicatedShard(
        String index,
        String masterNode,
        ShardId shardId,
        ShardRouting primaryRouting,
        ShardRouting replicaRouting,
        String primaryNode,
        String replicaNode
    ) {
        String primaryAllocationId() {
            return primaryRouting.allocationId().getId();
        }

        String replicaAllocationId() {
            return replicaRouting.allocationId().getId();
        }
    }

    /** Starts a master and two data nodes, and creates a green index of one primary and one replica. */
    private ReplicatedShard startReplicatedShard() {
        final String index = randomIdentifier();
        final String masterNode = internalCluster().startMasterOnlyNode();
        internalCluster().startDataOnlyNodes(2);
        createIndex(index, indexSettings(1, 1).build());
        ensureGreen(index);
        final ShardId shardId = new ShardId(resolveIndex(index), 0);
        final ClusterState state = internalCluster().getInstance(ClusterService.class, masterNode).state();
        final ShardRouting primaryRouting = state.routingTable().shardRoutingTable(shardId).primaryShard();
        final ShardRouting replicaRouting = state.routingTable().shardRoutingTable(shardId).replicaShards().get(0);
        return new ReplicatedShard(
            index,
            masterNode,
            shardId,
            primaryRouting,
            replicaRouting,
            state.nodes().get(primaryRouting.currentNodeId()).getName(),
            state.nodes().get(replicaRouting.currentNodeId()).getName()
        );
    }

    /** Indexes the documents one by one with no dummy documents, flushes or merges, so seq nos run from 0 to docs - 1. */
    private static void indexDocs(String index, int docs) {
        for (int i = 0; i < docs; i++) {
            prepareIndex(index).setSource("field", randomAlphaOfLength(8)).get();
        }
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

    /** Counts the phase 1 verify-before-close requests that reach the node's primary. */
    private static AtomicInteger countPhase1RequestsOn(String replicaNode) {
        final AtomicInteger phase1Requests = new AtomicInteger();
        MockTransportService.getInstance(replicaNode)
            .addRequestHandlingBehavior(TransportVerifyShardBeforeCloseAction.NAME + "[p]", (handler, request, channel, task) -> {
                if (((TransportReplicationAction.ConcreteShardRequest<?>) request)
                    .getRequest() instanceof TransportVerifyShardBeforeCloseAction.ShardRequest shardRequest
                    && shardRequest.isPhase1()) {
                    phase1Requests.incrementAndGet();
                }
                handler.messageReceived(request, channel, task);
            });
        return phase1Requests;
    }

    /** Waits until the primary has persisted the write, so its own translog sync can't be the first thing to fail. */
    private void awaitPrimaryHasPersisted(String primaryNode, ShardId shardId, long seqNo) throws Exception {
        final IndexShard primaryShard = internalCluster().getInstance(IndicesService.class, primaryNode).getShardOrNull(shardId);
        assertNotNull(primaryShard);
        assertBusy(() -> assertThat(primaryShard.getLocalCheckpoint(), greaterThanOrEqualTo(seqNo)));
    }

    /** Fails the primary shard and waits for the primary phase of the action to finish, which cancels its held replica request. */
    private void failPrimaryWhileHeld(String primaryNode, ShardId shardId, String action) throws Exception {
        final IndexShard primaryShard = internalCluster().getInstance(IndicesService.class, primaryNode).getShardOrNull(shardId);
        assertNotNull(primaryShard);
        primaryShard.failShard("test", new IOException("simulated"));
        assertAllTasksHaveFinished(action + "[p]");
    }

    private void assertReplicaPromotedAndInSync(ClusterService masterClusterService, ReplicatedShard shard) {
        final ClusterState finalState = masterClusterService.state();
        assertThat(
            "the former replica should have been promoted",
            finalState.routingTable().shardRoutingTable(shard.shardId()).primaryShard().allocationId().getId(),
            equalTo(shard.replicaAllocationId())
        );
        assertThat(
            "the replica should still be in-sync",
            finalState.metadata().getProject().index(shard.index()).inSyncAllocationIds(0),
            hasItem(shard.replicaAllocationId())
        );
    }
}
