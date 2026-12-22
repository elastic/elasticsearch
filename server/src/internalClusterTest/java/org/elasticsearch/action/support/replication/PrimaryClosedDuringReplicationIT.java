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
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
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
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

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
        final String index = shard.index();
        final String masterNode = shard.masterNode();
        final ShardId shardId = shard.shardId();
        final String replicaAllocationId = shard.replicaRouting().allocationId().getId();
        final String primaryNode = shard.primaryNode();
        final int warmUpDocs = between(1, 5);
        indexDocs(index, warmUpDocs);
        final ClusterService masterClusterService = internalCluster().getInstance(ClusterService.class, masterNode);

        final int heldDocs = between(1, 5);
        // Seq nos start at 0, so the last document of the held write is the one after all the warm-up documents.
        final long heldSeqNo = warmUpDocs + heldDocs - 1;

        final CountDownLatch replicaRequestHeld = new CountDownLatch(1);
        final SubscribableListener<Void> replicaRequestGate = holdReplicaRequests(
            shard.replicaNode(),
            TransportShardBulkAction.ACTION_NAME,
            replicaRequestHeld
        );
        final SubscribableListener<Void> primaryFailureGate = holdPrimaryFailure(masterNode, shard.primaryRouting().allocationId().getId());
        final AtomicBoolean primaryWasUnassigned = new AtomicBoolean();
        final ClusterStateListener primaryUnassignedListener = (ClusterChangedEvent event) -> {
            if (event.state().routingTable().shardRoutingTable(shardId).primaryShard().unassigned()) {
                primaryWasUnassigned.set(true);
            }
        };
        masterClusterService.addListener(primaryUnassignedListener);

        try {
            final BulkRequestBuilder bulkRequest = client().prepareBulk();
            for (int i = 0; i < heldDocs; i++) {
                bulkRequest.add(prepareIndex(index).setSource("field", randomAlphaOfLength(8)));
            }
            final PlainActionFuture<BulkResponse> bulkFuture = new PlainActionFuture<>();
            bulkRequest.execute(bulkFuture);
            safeAwait(replicaRequestHeld);

            final IndexShard primaryShard = awaitPrimaryHasPersisted(primaryNode, shardId, heldSeqNo);
            primaryShard.failShard("test", new IOException("simulated"));
            awaitPrimaryPhaseFinished(primaryNode, TransportShardBulkAction.ACTION_NAME);
            primaryFailureGate.onResponse(null);

            final BulkResponse bulkResponse = safeGet(bulkFuture);
            assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
            final ClusterState finalState = masterClusterService.state();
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
            assertFalse("the primary was unassigned, so the replica must have been marked stale", primaryWasUnassigned.get());
        } finally {
            masterClusterService.removeListener(primaryUnassignedListener);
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
        final String index = shard.index();
        final String masterNode = shard.masterNode();
        final ShardId shardId = shard.shardId();
        final String primaryNode = shard.primaryNode();
        final String replicaNode = shard.replicaNode();
        indexDocs(index, between(0, 5));
        final ClusterService masterClusterService = internalCluster().getInstance(ClusterService.class, masterNode);

        final CountDownLatch replicaRequestHeld = new CountDownLatch(1);
        final SubscribableListener<Void> replicaRequestGate = holdReplicaRequests(
            replicaNode,
            TransportVerifyShardBeforeCloseAction.NAME,
            replicaRequestHeld
        );
        final SubscribableListener<Void> primaryFailureGate = holdPrimaryFailure(masterNode, shard.primaryRouting().allocationId().getId());
        final AtomicInteger phase1OnFormerReplica = new AtomicInteger();
        MockTransportService.getInstance(replicaNode)
            .addRequestHandlingBehavior(TransportVerifyShardBeforeCloseAction.NAME + "[p]", (handler, request, channel, task) -> {
                if (((TransportReplicationAction.ConcreteShardRequest<?>) request)
                    .getRequest() instanceof TransportVerifyShardBeforeCloseAction.ShardRequest shardRequest
                    && shardRequest.isPhase1()) {
                    phase1OnFormerReplica.incrementAndGet();
                }
                handler.messageReceived(request, channel, task);
            });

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

    private record ReplicatedShard(
        String index,
        String masterNode,
        ShardId shardId,
        ShardRouting primaryRouting,
        ShardRouting replicaRouting,
        String primaryNode,
        String replicaNode
    ) {}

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
}
