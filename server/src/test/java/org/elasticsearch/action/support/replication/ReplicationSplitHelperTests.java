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
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.AllocationId;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ReplicationSplitHelperTests extends ESTestCase {

    public void testNeedsSplitCoordinationWithUnsetSummary() throws Exception {
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        var settings = indexSettings(IndexVersionUtils.randomCompatibleVersion(), 1, 0).build();
        IndexMetadata indexMetadata = IndexMetadata.builder(indexName).settings(settings).build();
        indexMetadata = IndexMetadata.builder(indexMetadata).reshardAddShards(2).build();

        TestReplicationRequest request = new TestReplicationRequest(new ShardId(indexName, "test-uuid", 0));
        assertFalse(ReplicationSplitHelper.needsSplitCoordination(logger, request, indexMetadata));
    }

    public void testNeedsSplitCoordinationWithMatchingSummary() throws Exception {
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        var settings = indexSettings(IndexVersionUtils.randomCompatibleVersion(), 1, 0).build();
        IndexMetadata indexMetadata = IndexMetadata.builder(indexName).settings(settings).build();
        indexMetadata = IndexMetadata.builder(indexMetadata)
            .reshardAddShards(2)
            .reshardingMetadata(IndexReshardingMetadata.newSplitByMultiple(1, 2))
            .build();

        SplitShardCountSummary currentSummary = SplitShardCountSummary.forIndexing(indexMetadata, 0);
        assertThat(currentSummary, equalTo(SplitShardCountSummary.fromInt(1)));
        TestReplicationRequest request = new TestReplicationRequest(new ShardId(indexName, "test-uuid", 0), currentSummary);

        // Should return false because the split summary matches
        assertFalse(ReplicationSplitHelper.needsSplitCoordination(logger, request, indexMetadata));
    }

    public void testNeedsSplitCoordinationWithMismatchedSummary() throws Exception {
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        var settings = indexSettings(IndexVersionUtils.randomCompatibleVersion(), 1, 0).build();
        IndexMetadata indexMetadata = IndexMetadata.builder(indexName).settings(settings).build();
        indexMetadata = IndexMetadata.builder(indexMetadata)
            .reshardAddShards(2)
            .reshardingMetadata(IndexReshardingMetadata.newSplitByMultiple(1, 2))
            .build();

        SplitShardCountSummary staleSummary = SplitShardCountSummary.forIndexing(indexMetadata, 0);

        indexMetadata = IndexMetadata.builder(indexMetadata)
            .reshardingMetadata(
                indexMetadata.getReshardingMetadata()
                    .transitionSplitTargetToNewState(
                        new ShardId(indexMetadata.getIndex(), 1),
                        IndexReshardingState.Split.TargetShardState.HANDOFF
                    )
            )
            .build();

        TestReplicationRequest request = new TestReplicationRequest(new ShardId(indexName, "test-uuid", 0), staleSummary);

        // Should return true because the split summary does not match
        assertTrue(ReplicationSplitHelper.needsSplitCoordination(logger, request, indexMetadata));
    }

    @SuppressWarnings("unchecked")
    public void testNewSplitRequestAllDocumentsToCurrentPrimary() throws Exception {
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        final int numSourceShards = 2;

        var clusterService = mockClusterService();
        var settings = indexSettings(IndexVersionUtils.randomCompatibleVersion(), 1, 0).build();
        IndexMetadata indexMetadata = IndexMetadata.builder(indexName).settings(settings).build();
        indexMetadata = IndexMetadata.builder(indexMetadata).reshardAddShards(numSourceShards).build();

        TestReplicationRequest originalRequest = new TestReplicationRequest(new ShardId(indexName, "test-uuid", 0));

        AtomicBoolean primaryExecuted = new AtomicBoolean(false);
        AtomicReference<TestReplicationRequest> primaryRequest = new AtomicReference<>();
        AtomicReference<Exception> primaryException = new AtomicReference<>();

        TestTransportReplicationAction action = new TestTransportReplicationAction(clusterService) {
            @Override
            protected Map<ShardId, TestReplicationRequest> splitRequestOnPrimary(TestReplicationRequest request, ProjectMetadata project) {
                // All documents go to the source shard (current primary)
                return Map.of(request.shardId(), request);
            }
        };

        // Create the split helper
        ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse> splitHelper = new ReplicationSplitHelper<>(
            logger,
            clusterService,
            TimeValue.timeValueHours(1),
            TimeValue.timeValueHours(1),
            null // primaryRequestSender not needed since we're not delegating
        );

        TransportReplicationAction<TestReplicationRequest, TestReplicationRequest, TestResponse>.PrimaryShardReference shardReference =
            mock(TransportReplicationAction.PrimaryShardReference.class);

        ReplicationSplitHelper.PrimaryRequestExecutor<TestReplicationRequest, TestReplicationRequest, TestResponse> executePrimaryRequest =
            (shardRef, request, listener) -> {
                primaryExecuted.set(true);
                primaryRequest.set(request);
                try {
                    listener.onResponse(new TestResponse());
                } catch (Exception e) {
                    primaryException.set(e);
                    listener.onFailure(e);
                }
            };

        PlainActionFuture<TestResponse> completionListener = new PlainActionFuture<>();

        ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse>.SplitCoordinator coordinator = splitHelper
            .newSplitRequest(
                action,
                null, // task
                null, // project
                shardReference,
                originalRequest,
                executePrimaryRequest,
                completionListener
            );

        coordinator.coordinate();

        // Verify that the primary request was executed
        assertTrue("executePrimaryRequest should have been called", primaryExecuted.get());
        assertSame("Source executed unexpected request", primaryRequest.get(), originalRequest);
        assertNull("No exception should have occurred", primaryException.get());

        // Verify the response completed successfully
        assertTrue("Completion listener should be done", completionListener.isDone());
        TestResponse response = completionListener.get();
        assertNotNull("Response should not be null", response);

        // Verify the primary shard reference was not closed since we passed it back to the action
        verify(shardReference, times(0)).close();
    }

    @SuppressWarnings("unchecked")
    public void testNewSplitRequestAllDocumentsToTarget() throws Exception {
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        final ShardId sourceShardId = new ShardId(indexName, "test-uuid", 0);
        final ShardId targetShardId = new ShardId(indexName, "test-uuid", 1);

        var clusterService = mockClusterService();
        var settings = indexSettings(IndexVersionUtils.randomCompatibleVersion(), 1, 0).build();
        IndexMetadata indexMetadata = IndexMetadata.builder(indexName).settings(settings).build();
        indexMetadata = IndexMetadata.builder(indexMetadata).reshardAddShards(2).build();

        TestReplicationRequest originalRequest = new TestReplicationRequest(sourceShardId);

        // Track if executePrimaryRequest was called (it shouldn't be)
        AtomicBoolean primaryExecuted = new AtomicBoolean(false);

        // Track the sender call
        AtomicBoolean senderCalled = new AtomicBoolean(false);
        AtomicReference<TestReplicationRequest> senderRequest = new AtomicReference<>();
        AtomicReference<ActionListener<TestResponse>> senderListener = new AtomicReference<>();

        // Create a test action that returns only the target shard
        TestTransportReplicationAction action = new TestTransportReplicationAction(clusterService) {
            @Override
            protected Map<ShardId, TestReplicationRequest> splitRequestOnPrimary(TestReplicationRequest request, ProjectMetadata project) {
                // All documents go to the target shard
                return Map.of(targetShardId, request);
            }
        };

        // To track phase changes
        ReplicationTask task = mock(ReplicationTask.class);

        ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse> splitHelper = new ReplicationSplitHelper<>(
            logger,
            clusterService,
            TimeValue.timeValueHours(1),
            TimeValue.timeValueHours(1),
            (node, concreteRequest, listener) -> {
                senderCalled.set(true);
                senderRequest.set(concreteRequest.getRequest());
                senderListener.set(listener);
            }
        );

        TransportReplicationAction<TestReplicationRequest, TestReplicationRequest, TestResponse>.PrimaryShardReference shardReference =
            mock(TransportReplicationAction.PrimaryShardReference.class);

        ReplicationSplitHelper.PrimaryRequestExecutor<TestReplicationRequest, TestReplicationRequest, TestResponse> executePrimaryRequest =
            (shardRef, request, listener) -> {
                primaryExecuted.set(true);
                listener.onResponse(new TestResponse());
            };

        PlainActionFuture<TestResponse> completionListener = new PlainActionFuture<>();

        ClusterState clusterState = mock(ClusterState.class);
        when(clusterService.state()).thenReturn(clusterState);
        ProjectId projectId = mock(ProjectId.class);
        ProjectMetadata project = mock(ProjectMetadata.class);
        when(project.id()).thenReturn(projectId);
        when(project.index(targetShardId.getIndex())).thenReturn(indexMetadata);
        Metadata metadata = mock(Metadata.class);
        when(clusterState.metadata()).thenReturn(metadata);
        when(metadata.getProject(projectId)).thenReturn(project);
        RoutingTable routingTable = mock(RoutingTable.class);
        when(clusterState.routingTable(projectId)).thenReturn(routingTable);
        IndexShardRoutingTable shardRoutingTable = mock(IndexShardRoutingTable.class);
        when(routingTable.shardRoutingTable(targetShardId)).thenReturn(shardRoutingTable);

        AllocationId allocationId = AllocationId.newInitializing();
        RecoverySource recoverySource = RecoverySource.EmptyStoreRecoverySource.INSTANCE;
        ShardRouting targetShardRouting = ShardRouting.newUnassigned(
            targetShardId,
            true,
            recoverySource,
            new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, null),
            ShardRouting.Role.DEFAULT,
            RecoveryPriority.UNASSIGNED_NEW_PRIMARY
        ).initialize("node-1", allocationId.getId(), 0).moveToStarted(0);
        when(shardRoutingTable.primaryShard()).thenReturn(targetShardRouting);

        DiscoveryNodes discoveryNodes = mock(DiscoveryNodes.class);
        when(clusterState.nodes()).thenReturn(discoveryNodes);
        DiscoveryNode targetNode = mock(DiscoveryNode.class);
        when(discoveryNodes.get("node-1")).thenReturn(targetNode);

        ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse>.SplitCoordinator coordinator = splitHelper
            .newSplitRequest(action, task, project, shardReference, originalRequest, executePrimaryRequest, completionListener);

        coordinator.coordinate();

        // Verify that the primary request was NOT executed (we delegated to target)
        assertFalse("executePrimaryRequest should not have been called", primaryExecuted.get());

        // Verify the primary shard reference was closed
        verify(shardReference, times(1)).close();

        // Verify task phase was set to delegation
        verify(task, times(1)).setPhase("primary_reshard_target_delegation");

        // Verify the sender was called
        assertTrue("Sender should have been called", senderCalled.get());
        assertSame("Target executed unexpected request", senderRequest.get(), originalRequest);
        assertNotNull("Sender listener should be captured", senderListener.get());

        // Complete the sender listener with success
        senderListener.get().onResponse(new TestResponse());

        // Verify task phase was set to finished
        verify(task, times(1)).setPhase("finished");

        // Verify the completion listener completed successfully
        assertTrue("Completion listener should be done", completionListener.isDone());
        TestResponse response = completionListener.get();
        assertNotNull("Response should not be null", response);
    }

    @SuppressWarnings("unchecked")
    public void testNewSplitRequestSplitBetweenPrimaryAndTarget() throws Exception {
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        final ShardId sourceShardId = new ShardId(indexName, "test-uuid", 0);
        final ShardId targetShardId = new ShardId(indexName, "test-uuid", 1);

        var clusterService = mockClusterService();
        var settings = indexSettings(IndexVersionUtils.randomCompatibleVersion(), 1, 0).build();
        IndexMetadata indexMetadata = IndexMetadata.builder(indexName).settings(settings).build();
        indexMetadata = IndexMetadata.builder(indexMetadata).reshardAddShards(2).build();

        TestReplicationRequest originalRequest = new TestReplicationRequest(sourceShardId);

        AtomicBoolean primaryExecuted = new AtomicBoolean(false);
        AtomicReference<TestReplicationRequest> primaryRequest = new AtomicReference<>();
        AtomicReference<ActionListener<TestResponse>> primaryListener = new AtomicReference<>();

        AtomicBoolean senderCalled = new AtomicBoolean(false);
        AtomicReference<TestReplicationRequest> senderRequest = new AtomicReference<>();
        AtomicReference<ActionListener<TestResponse>> senderListener = new AtomicReference<>();

        final TestReplicationRequest sourceShardRequest = new TestReplicationRequest(sourceShardId);
        final TestReplicationRequest targetShardRequest = new TestReplicationRequest(targetShardId);
        TestTransportReplicationAction action = new TestTransportReplicationAction(clusterService) {
            @Override
            protected Map<ShardId, TestReplicationRequest> splitRequestOnPrimary(TestReplicationRequest request, ProjectMetadata project) {
                return Map.of(sourceShardId, sourceShardRequest, targetShardId, targetShardRequest);
            }

            @Override
            protected Tuple<TestResponse, Exception> combineSplitResponses(
                TestReplicationRequest originalRequest,
                Map<ShardId, TestReplicationRequest> splitRequests,
                Map<ShardId, Tuple<TestResponse, Exception>> responses
            ) {
                assertEquals("Should have responses from both shards", 2, responses.size());
                return new Tuple<>(new TestResponse(), null);
            }
        };

        ReplicationTask task = mock(ReplicationTask.class);

        ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse> splitHelper = new ReplicationSplitHelper<>(
            logger,
            clusterService,
            TimeValue.timeValueHours(1),
            TimeValue.timeValueHours(1),
            (node, concreteRequest, listener) -> {
                senderCalled.set(true);
                senderRequest.set(concreteRequest.getRequest());
                senderListener.set(listener);
            }
        );

        TransportReplicationAction<TestReplicationRequest, TestReplicationRequest, TestResponse>.PrimaryShardReference shardReference =
            mock(TransportReplicationAction.PrimaryShardReference.class);

        ReplicationSplitHelper.PrimaryRequestExecutor<TestReplicationRequest, TestReplicationRequest, TestResponse> executePrimaryRequest =
            (shardRef, request, listener) -> {
                primaryExecuted.set(true);
                primaryRequest.set(request);
                primaryListener.set(listener);
            };

        PlainActionFuture<TestResponse> completionListener = new PlainActionFuture<>();

        ClusterState clusterState = mock(ClusterState.class);
        when(clusterService.state()).thenReturn(clusterState);
        ProjectId projectId = mock(ProjectId.class);
        ProjectMetadata project = mock(ProjectMetadata.class);
        when(project.id()).thenReturn(projectId);
        when(project.index(targetShardId.getIndex())).thenReturn(indexMetadata);
        Metadata metadata = mock(Metadata.class);
        when(clusterState.metadata()).thenReturn(metadata);
        when(metadata.getProject(projectId)).thenReturn(project);
        RoutingTable routingTable = mock(RoutingTable.class);
        when(clusterState.routingTable(projectId)).thenReturn(routingTable);
        IndexShardRoutingTable shardRoutingTable = mock(IndexShardRoutingTable.class);
        when(routingTable.shardRoutingTable(targetShardId)).thenReturn(shardRoutingTable);

        AllocationId allocationId = AllocationId.newInitializing();
        RecoverySource recoverySource = RecoverySource.EmptyStoreRecoverySource.INSTANCE;
        ShardRouting targetShardRouting = ShardRouting.newUnassigned(
            targetShardId,
            true,
            recoverySource,
            new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, null),
            ShardRouting.Role.DEFAULT,
            RecoveryPriority.UNASSIGNED_NEW_PRIMARY
        ).initialize("node-1", allocationId.getId(), 0).moveToStarted(0);
        when(shardRoutingTable.primaryShard()).thenReturn(targetShardRouting);

        DiscoveryNodes discoveryNodes = mock(DiscoveryNodes.class);
        when(clusterState.nodes()).thenReturn(discoveryNodes);
        DiscoveryNode targetNode = mock(DiscoveryNode.class);
        when(discoveryNodes.get("node-1")).thenReturn(targetNode);

        ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse>.SplitCoordinator coordinator = splitHelper
            .newSplitRequest(action, task, project, shardReference, originalRequest, executePrimaryRequest, completionListener);

        coordinator.coordinate();

        // Verify that BOTH the primary request and sender were called
        assertTrue("executePrimaryRequest should have been called", primaryExecuted.get());
        assertSame("Source executed unexpected request", primaryRequest.get(), sourceShardRequest);
        assertTrue("Sender should have been called", senderCalled.get());
        assertNotNull("Primary listener should be captured", primaryListener.get());
        assertSame("Target executed unexpected request", senderRequest.get(), targetShardRequest);
        assertNotNull("Sender listener should be captured", senderListener.get());

        // Verify the primary shard reference was NOT closed
        verify(shardReference, times(0)).close();

        // Verify task phase was set to the multi-request phase
        verify(task, times(1)).setPhase("primary_with_reshard_target_delegation");

        // Verify the completion listener is NOT done yet
        assertFalse("Completion listener should not be done yet", completionListener.isDone());

        if (randomBoolean()) {
            // Primary first
            primaryListener.get().onResponse(new TestResponse());
            assertFalse("Completion listener should still not be done", completionListener.isDone());
            senderListener.get().onResponse(new TestResponse());
            assertTrue("Completion listener should be done after both complete", completionListener.isDone());
        } else {
            // Target first
            senderListener.get().onResponse(new TestResponse());
            assertFalse("Completion listener should still not be done", completionListener.isDone());
            primaryListener.get().onResponse(new TestResponse());
            assertTrue("Completion listener should be done after both complete", completionListener.isDone());
        }

        // Verify task phase was set to finished
        verify(task, times(1)).setPhase("finished");

        // Verify the response completed successfully
        TestResponse response = completionListener.get();
        assertNotNull("Response should not be null", response);
    }

    /**
     * Test that split requests can complete in any order
     */
    @SuppressWarnings("unchecked")
    public void testNewSplitRequestCompletionOrder() throws Exception {
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        final ShardId sourceShardId = new ShardId(indexName, "test-uuid", 0);
        final ShardId targetShardId = new ShardId(indexName, "test-uuid", 1);

        var clusterService = mockClusterService();
        var settings = indexSettings(IndexVersionUtils.randomCompatibleVersion(), 1, 0).build();
        IndexMetadata indexMetadata = IndexMetadata.builder(indexName).settings(settings).build();
        indexMetadata = IndexMetadata.builder(indexMetadata).reshardAddShards(2).build();

        TestReplicationRequest originalRequest = new TestReplicationRequest(sourceShardId);

        AtomicReference<ActionListener<TestResponse>> primaryListener = new AtomicReference<>();
        AtomicReference<ActionListener<TestResponse>> senderListener = new AtomicReference<>();

        TestTransportReplicationAction action = new TestTransportReplicationAction(clusterService) {
            @Override
            protected Map<ShardId, TestReplicationRequest> splitRequestOnPrimary(TestReplicationRequest request, ProjectMetadata project) {
                return Map.of(
                    sourceShardId,
                    new TestReplicationRequest(sourceShardId),
                    targetShardId,
                    new TestReplicationRequest(targetShardId)
                );
            }

            @Override
            protected Tuple<TestResponse, Exception> combineSplitResponses(
                TestReplicationRequest originalRequest,
                Map<ShardId, TestReplicationRequest> splitRequests,
                Map<ShardId, Tuple<TestResponse, Exception>> responses
            ) {
                assertEquals("Should have responses from both shards", 2, responses.size());
                return new Tuple<>(new TestResponse(), null);
            }
        };

        ReplicationTask task = mock(ReplicationTask.class);

        ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse> splitHelper = new ReplicationSplitHelper<>(
            logger,
            clusterService,
            TimeValue.timeValueHours(1),
            TimeValue.timeValueHours(1),
            (node, concreteRequest, listener) -> senderListener.set(listener)
        );

        TransportReplicationAction<TestReplicationRequest, TestReplicationRequest, TestResponse>.PrimaryShardReference shardReference =
            mock(TransportReplicationAction.PrimaryShardReference.class);

        ReplicationSplitHelper.PrimaryRequestExecutor<TestReplicationRequest, TestReplicationRequest, TestResponse> executePrimaryRequest =
            (shardRef, request, listener) -> primaryListener.set(listener);

        PlainActionFuture<TestResponse> completionListener = new PlainActionFuture<>();

        // Setup cluster state mocking (same as previous test)
        ClusterState clusterState = mock(ClusterState.class);
        when(clusterService.state()).thenReturn(clusterState);
        ProjectId projectId = mock(ProjectId.class);
        ProjectMetadata project = mock(ProjectMetadata.class);
        when(project.id()).thenReturn(projectId);
        when(project.index(targetShardId.getIndex())).thenReturn(indexMetadata);
        Metadata metadata = mock(Metadata.class);
        when(clusterState.metadata()).thenReturn(metadata);
        when(metadata.getProject(projectId)).thenReturn(project);
        RoutingTable routingTable = mock(RoutingTable.class);
        when(clusterState.routingTable(projectId)).thenReturn(routingTable);
        IndexShardRoutingTable shardRoutingTable = mock(IndexShardRoutingTable.class);
        when(routingTable.shardRoutingTable(targetShardId)).thenReturn(shardRoutingTable);

        AllocationId allocationId = AllocationId.newInitializing();
        RecoverySource recoverySource = RecoverySource.EmptyStoreRecoverySource.INSTANCE;
        ShardRouting targetShardRouting = ShardRouting.newUnassigned(
            targetShardId,
            true,
            recoverySource,
            new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, null),
            ShardRouting.Role.DEFAULT,
            RecoveryPriority.UNASSIGNED_NEW_PRIMARY
        ).initialize("node-1", allocationId.getId(), 0).moveToStarted(0);
        when(shardRoutingTable.primaryShard()).thenReturn(targetShardRouting);

        DiscoveryNodes discoveryNodes = mock(DiscoveryNodes.class);
        when(clusterState.nodes()).thenReturn(discoveryNodes);
        DiscoveryNode targetNode = mock(DiscoveryNode.class);
        when(discoveryNodes.get("node-1")).thenReturn(targetNode);

        ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse>.SplitCoordinator coordinator = splitHelper
            .newSplitRequest(action, task, project, shardReference, originalRequest, executePrimaryRequest, completionListener);

        coordinator.coordinate();

        // Complete in reverse order: target first, then primary
        senderListener.get().onResponse(new TestResponse());
        assertFalse("Completion listener should not be done after only target completes", completionListener.isDone());

        primaryListener.get().onResponse(new TestResponse());
        assertTrue("Completion listener should be done after both complete", completionListener.isDone());

        TestResponse response = completionListener.get();
        assertNotNull("Response should not be null", response);
    }

    public void testDelegateToTargetRetriesWhenTargetPrimaryUnassigned() throws Exception {
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        final ShardId sourceShardId = new ShardId(indexName, "test-uuid", 0);
        final ShardId targetShardId = new ShardId(indexName, "test-uuid", 1);

        var settings = indexSettings(IndexVersionUtils.randomCompatibleVersion(), 1, 0).build();
        IndexMetadata indexMetadata = IndexMetadata.builder(indexName).settings(settings).build();
        indexMetadata = IndexMetadata.builder(indexMetadata).reshardAddShards(2).build();

        // Build an unassigned shard routing (simulates target primary losing its node)
        ShardRouting unassignedShardRouting = ShardRouting.newUnassigned(
            targetShardId,
            true,
            RecoverySource.EmptyStoreRecoverySource.INSTANCE,
            new UnassignedInfo(UnassignedInfo.Reason.NODE_LEFT, null),
            ShardRouting.Role.DEFAULT,
            RecoveryPriority.UNASSIGNED_NEW_PRIMARY
        );

        // Build an assigned/started shard routing (simulates shard re-allocated after disruption resolves)
        ShardRouting startedShardRouting = ShardRouting.newUnassigned(
            targetShardId,
            true,
            RecoverySource.EmptyStoreRecoverySource.INSTANCE,
            new UnassignedInfo(UnassignedInfo.Reason.NODE_LEFT, null),
            ShardRouting.Role.DEFAULT,
            RecoveryPriority.UNASSIGNED_NEW_PRIMARY
        ).initialize("node-1", AllocationId.newInitializing().getId(), 0).moveToStarted(0);

        // First tryAction call observes the unassigned shard; subsequent calls see it assigned
        AtomicBoolean firstCall = new AtomicBoolean(true);

        AtomicReference<ActionListener<TestResponse>> senderListener = new AtomicReference<>();
        var clusterService = mockClusterService();
        ClusterState clusterState = mock(ClusterState.class);
        when(clusterService.state()).thenReturn(clusterState);
        ThreadPool threadPool = clusterService.threadPool();
        doAnswer(invocation -> {
            // Fires after the first tryAction (unassigned → UnavailableShardsException) but before the retry.
            // The sender must not yet have been called at this point.
            assertNull("Sender must not be called before the shard is assigned", senderListener.get());
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(threadPool).schedule(any(), any(), any());
        ProjectId projectId = mock(ProjectId.class);
        ProjectMetadata project = mock(ProjectMetadata.class);
        when(project.id()).thenReturn(projectId);
        when(project.index(targetShardId.getIndex())).thenReturn(indexMetadata);
        Metadata metadata = mock(Metadata.class);
        when(clusterState.metadata()).thenReturn(metadata);
        when(metadata.getProject(projectId)).thenReturn(project);
        RoutingTable routingTable = mock(RoutingTable.class);
        when(clusterState.routingTable(projectId)).thenReturn(routingTable);
        IndexShardRoutingTable shardRoutingTable = mock(IndexShardRoutingTable.class);
        when(routingTable.shardRoutingTable(targetShardId)).thenReturn(shardRoutingTable);
        when(shardRoutingTable.primaryShard()).thenAnswer(inv -> firstCall.getAndSet(false) ? unassignedShardRouting : startedShardRouting);

        DiscoveryNodes discoveryNodes = mock(DiscoveryNodes.class);
        when(clusterState.nodes()).thenReturn(discoveryNodes);
        DiscoveryNode targetNode = mock(DiscoveryNode.class);
        when(discoveryNodes.get("node-1")).thenReturn(targetNode);

        PlainActionFuture<TestResponse> completionListener = new PlainActionFuture<>();
        @SuppressWarnings("unchecked")
        ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse>.SplitCoordinator coordinator =
            new ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse>(
                logger,
                clusterService,
                TimeValue.timeValueHours(1),
                TimeValue.timeValueHours(1),
                (node, concreteRequest, listener) -> {
                    senderListener.set(listener);
                }
            ).newSplitRequest(new TestTransportReplicationAction(clusterService) {
                @Override
                protected Map<ShardId, TestReplicationRequest> splitRequestOnPrimary(
                    TestReplicationRequest request,
                    ProjectMetadata project
                ) {
                    // All documents routed to the target shard so coordinate() calls delegateToTarget
                    return Map.of(targetShardId, request);
                }
            },
                null,
                project,
                mock(TransportReplicationAction.PrimaryShardReference.class),
                new TestReplicationRequest(sourceShardId),
                (shardRef, request, listener) -> {
                    throw new AssertionError("executePrimaryRequest must not be called when all documents route to target");
                },
                completionListener
            );

        coordinator.coordinate();

        assertNotNull("Sender listener should be captured", senderListener.get());
        assertFalse("Completion listener should not be done before sender responds", completionListener.isDone());

        senderListener.get().onResponse(new TestResponse());

        assertTrue("Completion listener should be done", completionListener.isDone());
        assertNotNull("Response should not be null", completionListener.get());
    }

    /**
     * The primary term sent to the target must be re-read from the cluster state on every attempt. A term captured once when the
     * action started goes stale as soon as the target primary fails over, and the target then rejects every attempt with a retriable
     * {@link ShardNotFoundException}, so the retry loop would spin until the replication timeout instead of converging.
     */
    public void testDelegateToTargetReReadsPrimaryTermOnRetry() throws Exception {
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        final ShardId sourceShardId = new ShardId(indexName, "test-uuid", 0);
        final ShardId targetShardId = new ShardId(indexName, "test-uuid", 1);

        var settings = indexSettings(IndexVersionUtils.randomCompatibleVersion(), 1, 0).build();
        IndexMetadata base = IndexMetadata.builder(IndexMetadata.builder(indexName).settings(settings).build()).reshardAddShards(2).build();

        // The same index before and after the target primary fails over and its term is bumped.
        final long termBeforeFailover = randomLongBetween(1, 100);
        final long termAfterFailover = termBeforeFailover + 1;
        IndexMetadata indexMetadataBefore = IndexMetadata.builder(base).primaryTerm(targetShardId.id(), termBeforeFailover).build();
        IndexMetadata indexMetadataAfter = IndexMetadata.builder(base).primaryTerm(targetShardId.id(), termAfterFailover).build();

        ShardRouting startedShardRouting = ShardRouting.newUnassigned(
            targetShardId,
            true,
            RecoverySource.EmptyStoreRecoverySource.INSTANCE,
            new UnassignedInfo(UnassignedInfo.Reason.NODE_LEFT, null),
            ShardRouting.Role.DEFAULT,
            RecoveryPriority.UNASSIGNED_NEW_PRIMARY
        ).initialize("node-1", AllocationId.newInitializing().getId(), 0).moveToStarted(0);

        List<TransportReplicationAction.ConcreteShardRequest<TestReplicationRequest>> sentRequests = new ArrayList<>();
        AtomicReference<ActionListener<TestResponse>> senderListener = new AtomicReference<>();

        var clusterService = mockClusterService();
        ClusterState clusterState = mock(ClusterState.class);
        when(clusterService.state()).thenReturn(clusterState);
        ThreadPool threadPool = clusterService.threadPool();
        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(threadPool).schedule(any(), any(), any());

        ProjectId projectId = mock(ProjectId.class);

        // The snapshot captured when the action started. It is frozen, so it never sees the failover.
        ProjectMetadata project = mock(ProjectMetadata.class);
        when(project.id()).thenReturn(projectId);
        when(project.index(targetShardId.getIndex())).thenReturn(indexMetadataBefore);

        // The project as the cluster state holds it now: the first tryAction observes the pre-failover term,
        // the retry must observe the bumped one.
        AtomicBoolean firstCall = new AtomicBoolean(true);
        ProjectMetadata currentProject = mock(ProjectMetadata.class);
        when(currentProject.index(targetShardId.getIndex())).thenAnswer(
            inv -> firstCall.getAndSet(false) ? indexMetadataBefore : indexMetadataAfter
        );
        Metadata metadata = mock(Metadata.class);
        when(clusterState.metadata()).thenReturn(metadata);
        when(metadata.getProject(projectId)).thenReturn(currentProject);

        RoutingTable routingTable = mock(RoutingTable.class);
        when(clusterState.routingTable(projectId)).thenReturn(routingTable);
        IndexShardRoutingTable shardRoutingTable = mock(IndexShardRoutingTable.class);
        when(routingTable.shardRoutingTable(targetShardId)).thenReturn(shardRoutingTable);
        when(shardRoutingTable.primaryShard()).thenReturn(startedShardRouting);

        DiscoveryNodes discoveryNodes = mock(DiscoveryNodes.class);
        when(clusterState.nodes()).thenReturn(discoveryNodes);
        when(discoveryNodes.get("node-1")).thenReturn(mock(DiscoveryNode.class));

        PlainActionFuture<TestResponse> completionListener = new PlainActionFuture<>();
        @SuppressWarnings("unchecked")
        ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse>.SplitCoordinator coordinator =
            new ReplicationSplitHelper<TestReplicationRequest, TestReplicationRequest, TestResponse>(
                logger,
                clusterService,
                TimeValue.timeValueHours(1),
                TimeValue.timeValueHours(1),
                (node, concreteRequest, listener) -> {
                    sentRequests.add(concreteRequest);
                    senderListener.set(listener);
                }
            ).newSplitRequest(new TestTransportReplicationAction(clusterService) {
                @Override
                protected Map<ShardId, TestReplicationRequest> splitRequestOnPrimary(
                    TestReplicationRequest request,
                    ProjectMetadata project
                ) {
                    // All documents routed to the target shard so coordinate() calls delegateToTarget
                    return Map.of(targetShardId, request);
                }
            },
                null,
                project,
                mock(TransportReplicationAction.PrimaryShardReference.class),
                new TestReplicationRequest(sourceShardId),
                (shardRef, request, listener) -> {
                    throw new AssertionError("executePrimaryRequest must not be called when all documents route to target");
                },
                completionListener
            );

        coordinator.coordinate();

        assertThat("Target should have been sent exactly one request", sentRequests.size(), equalTo(1));
        assertThat(sentRequests.get(0).getPrimaryTerm(), equalTo(termBeforeFailover));

        // The target primary failed over, so it rejects the stale term with a retriable failure.
        senderListener.get().onFailure(new ShardNotFoundException(targetShardId));

        assertThat("The failure should have been retried", sentRequests.size(), equalTo(2));
        assertThat("The retry must carry the current primary term", sentRequests.get(1).getPrimaryTerm(), equalTo(termAfterFailover));

        senderListener.get().onResponse(new TestResponse());
        assertTrue("Completion listener should be done", completionListener.isDone());
        assertNotNull("Response should not be null", completionListener.get());
    }

    private static ClusterService mockClusterService() {
        ClusterService clusterService = mock(ClusterService.class);
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);

        // Mock ThreadPool for RetryableAction
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.relativeTimeInMillis()).thenReturn(0L);
        when(clusterService.threadPool()).thenReturn(threadPool);

        return clusterService;
    }

    private static class TestReplicationRequest extends ReplicationRequest<TestReplicationRequest>
        implements
            ReshardSplitAwareReplicationRequest {

        private final SplitShardCountSummary splitShardCountSummary;

        TestReplicationRequest(ShardId shardId) {
            this(shardId, SplitShardCountSummary.UNSET);
        }

        TestReplicationRequest(ShardId shardId, SplitShardCountSummary splitSummary) {
            super(shardId);
            this.splitShardCountSummary = splitSummary;
        }

        TestReplicationRequest(org.elasticsearch.common.io.stream.StreamInput in) throws IOException {
            super(in);
            this.splitShardCountSummary = readReshardSplitAwareSummary(in, legacySplitShardCountSummary);
        }

        @Override
        public SplitShardCountSummary splitShardCountSummary() {
            return splitShardCountSummary;
        }

        @Override
        public void writeTo(org.elasticsearch.common.io.stream.StreamOutput out) throws IOException {
            super.writeTo(out);
            writeReshardSplitAwareSummary(out, splitShardCountSummary);
        }

        @Override
        public String toString() {
            return "TestReplicationRequest";
        }

    }

    private static class TestResponse extends ReplicationResponse {

        TestResponse() {
            setShardInfo(ReplicationResponse.ShardInfo.EMPTY);
        }

    }

    private abstract static class TestTransportReplicationAction extends TransportReplicationAction<
        TestReplicationRequest,
        TestReplicationRequest,
        TestResponse> {

        TestTransportReplicationAction(ClusterService clusterService) {
            super(
                Settings.EMPTY,
                "test-action",
                mock(TransportService.class),
                clusterService,
                mock(IndicesService.class),
                mock(ThreadPool.class),
                mock(ShardStateAction.class),
                ActionFilters.EMPTY,
                TestReplicationRequest::new,
                TestReplicationRequest::new,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                TransportReplicationAction.SyncGlobalCheckpointAfterOperation.DoNotSync,
                PrimaryActionExecution.RejectOnOverload,
                TransportReplicationAction.ReplicaActionExecution.SubjectToCircuitBreaker
            );
        }

        protected abstract Map<ShardId, TestReplicationRequest> splitRequestOnPrimary(
            TestReplicationRequest request,
            ProjectMetadata project
        );

        @Override
        protected Tuple<TestResponse, Exception> combineSplitResponses(
            TestReplicationRequest originalRequest,
            Map<ShardId, TestReplicationRequest> splitRequests,
            Map<ShardId, Tuple<TestResponse, Exception>> responses
        ) {
            assert responses.size() == 1;
            return responses.values().iterator().next();
        }

        @Override
        protected TestResponse newResponseInstance(org.elasticsearch.common.io.stream.StreamInput in) throws IOException {
            return new TestResponse();
        }

        @Override
        protected void shardOperationOnPrimary(
            TestReplicationRequest shardRequest,
            IndexShard primary,
            ActionListener<PrimaryResult<TestReplicationRequest, TestResponse>> listener
        ) {
            listener.onResponse(new PrimaryResult<>(shardRequest, new TestResponse()));
        }

        @Override
        protected void shardOperationOnReplica(TestReplicationRequest request, IndexShard replica, ActionListener<ReplicaResult> listener) {
            listener.onResponse(new ReplicaResult());
        }
    }
}
