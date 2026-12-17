/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cluster.coordination;

import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.discovery.MasterNotDiscoveredException;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.disruption.BlockClusterStateProcessing;
import org.elasticsearch.test.disruption.NetworkDisruption;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.transport.TransportSettings;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;

import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_INTERVAL_SETTING;
import static org.elasticsearch.cluster.coordination.FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING;
import static org.elasticsearch.cluster.coordination.LeaderChecker.LEADER_CHECK_INTERVAL_SETTING;
import static org.elasticsearch.cluster.coordination.LeaderChecker.LEADER_CHECK_RETRY_COUNT_SETTING;
import static org.elasticsearch.cluster.coordination.LeaderChecker.LEADER_CHECK_TIMEOUT_SETTING;
import static org.elasticsearch.discovery.PeerFinder.DISCOVERY_FIND_PEERS_INTERVAL_SETTING;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class TransportConsistentClusterStateReadIT extends AbstractStatelessPluginIntegTestCase {

    public void testConsistentClusterStateRead() throws Exception {
        var masterNode = startMasterOnlyNode();
        var indexNode = startIndexNode();
        ensureStableCluster(2);

        var currentState = client().admin().cluster().prepareState(TEST_REQUEST_TIMEOUT).get().getState();

        var client = randomBoolean() ? client(masterNode) : client(indexNode);

        var response = client.execute(
            TransportConsistentClusterStateReadAction.TYPE,
            new TransportConsistentClusterStateReadAction.Request()
        ).get();

        var consistentState = response.getState();

        assertThat(consistentState.term(), equalTo(currentState.term()));
        assertThat(consistentState.getVersion(), equalTo(currentState.getVersion()));
    }

    public void testReturnsErrorWhenNoMasterIsFound() throws Exception {
        var masterNode = startMasterOnlyNode(
            Settings.builder()
                // Add enough follower-check opportunities to let the elected master think that the node is still part of the cluster
                .put(FOLLOWER_CHECK_INTERVAL_SETTING.getKey(), "10s")
                .put(FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), "2")
                .build()
        );

        var indexNode = startIndexNode(
            Settings.builder()
                .put(LEADER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
                .put(LEADER_CHECK_TIMEOUT_SETTING.getKey(), "500ms")
                .put(LEADER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
                .build()
        );
        ensureStableCluster(2);

        var disruption = new NetworkDisruption(
            new NetworkDisruption.TwoPartitions(Set.of(indexNode), Set.of(masterNode)),
            NetworkDisruption.UNRESPONSIVE
        );
        internalCluster().setDisruptionScheme(disruption);
        disruption.startDisrupting();

        // Wait until the index node decides that the master is not reachable anymore
        assertBusy(() -> {
            var currentState = internalCluster().getInstance(ClusterService.class, indexNode).state();
            assertThat(currentState.nodes().getMasterNodeId(), is(nullValue()));
        });

        var consistentReadFuture = client(indexNode).execute(
            TransportConsistentClusterStateReadAction.TYPE,
            new TransportConsistentClusterStateReadAction.Request()
        );

        var exception = expectThrows(Exception.class, consistentReadFuture::get);
        assertThat(exception.getCause(), is(notNullValue()));
        assertThat(exception.getCause(), is(instanceOf(MasterNotDiscoveredException.class)));
    }

    public void testWaitsUntilTheNodeRejoinsTheClusterToReturnAValidClusterState() throws Exception {
        var masterNode = startMasterOnlyNode(
            Settings.builder()
                .put(FOLLOWER_CHECK_INTERVAL_SETTING.getKey(), "100ms")
                .put(LEADER_CHECK_TIMEOUT_SETTING.getKey(), "1s")
                .put(FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), "1")
                .put(DISCOVERY_FIND_PEERS_INTERVAL_SETTING.getKey(), "100ms")
                .put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), "1s")
                .put(TransportSettings.CONNECT_TIMEOUT.getKey(), "5s")
                .build()
        );

        var indexNode = startIndexNode();
        ensureStableCluster(2);

        var indexNodeId = client().admin()
            .cluster()
            .prepareState(TEST_REQUEST_TIMEOUT)
            .get()
            .getState()
            .nodes()
            .resolveNode(indexNode)
            .getId();

        var disruption = new NetworkDisruption(
            new NetworkDisruption.TwoPartitions(Set.of(indexNode), Set.of(masterNode)),
            NetworkDisruption.UNRESPONSIVE
        );
        internalCluster().setDisruptionScheme(disruption);
        disruption.startDisrupting();

        var indexName = randomIdentifier();
        // Trigger a cluster state update
        client(masterNode).admin().indices().prepareCreate(indexName).setWaitForActiveShards(0).get();

        if (randomBoolean()) {
            // Wait until the index-node is removed by the master node; notice that the leader check timeout uses the default, meaning that
            // the index node will consider that it can reach the master node
            assertBusy(() -> {
                var currentState = internalCluster().getInstance(ClusterService.class, masterNode).state();
                assertThat(currentState.nodes().get(indexNodeId), is(nullValue()));
            });
        }

        var consistentReadFuture = client(indexNode).execute(
            TransportConsistentClusterStateReadAction.TYPE,
            new TransportConsistentClusterStateReadAction.Request()
        );

        var indexNodeState = internalCluster().getInstance(ClusterService.class, indexNode).state();
        assertThat(indexNodeState.metadata().getProject().hasIndex(indexName), is(false));
        assertThat(consistentReadFuture.isDone(), is(equalTo(false)));

        disruption.stopDisrupting();
        internalCluster().clearDisruptionScheme();

        var consistentReadResponse = consistentReadFuture.get();
        var consistentReadResponseState = consistentReadResponse.getState();
        assertThat(consistentReadResponseState.metadata().getProject().hasIndex(indexName), is(true));
    }

    public void testConsistentClusterStateReadIsNotReturnedUntilLastStateIsAppliedLocally() {
        var masterNode = startMasterOnlyNode(Settings.builder().put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), "1s").build());

        var indexNode = startIndexNode();
        ensureStableCluster(2);

        var disruption = new BlockClusterStateProcessing(indexNode, random());

        internalCluster().setDisruptionScheme(disruption);
        disruption.startDisrupting();

        // Trigger a cluster state update
        var indexName = randomIdentifier();
        client(masterNode).admin()
            .indices()
            .prepareCreate(indexName)
            .setWaitForActiveShards(ActiveShardCount.NONE)
            .setTimeout(TimeValue.ZERO)
            .get();

        var consistentReadFuture = client(indexNode).execute(
            TransportConsistentClusterStateReadAction.TYPE,
            new TransportConsistentClusterStateReadAction.Request()
        );

        var indexNodeState = internalCluster().getInstance(ClusterService.class, indexNode).state();
        assertThat(indexNodeState.metadata().getProject().hasIndex(indexName), is(false));

        assertThat(consistentReadFuture.isDone(), is(equalTo(false)));

        disruption.stopDisrupting();
        internalCluster().clearDisruptionScheme();

        var consistentReadResponse = safeGet(consistentReadFuture);
        var consistentReadResponseState = consistentReadResponse.getState();
        assertThat(consistentReadResponseState.metadata().getProject().hasIndex(indexName), is(true));
    }

    /// The master has committed a state but not applied it yet, because another node's applier is blocked.
    /// A read must wait for the master to apply it, even though it is already committed and applied on another node.
    public void testReadWaitsForStateCommittedButNotAppliedOnMaster() {
        // a long publish timeout so the window cannot close while the test runs
        var masterNode = startMasterOnlyNode(
            Settings.builder().put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMinutes(5)).build()
        );
        var indexNodeA = startIndexNode();
        var indexNodeB = startIndexNode();
        ensureStableCluster(3);

        var disruption = new BlockClusterStateProcessing(indexNodeB, random());
        internalCluster().setDisruptionScheme(disruption);
        disruption.startDisrupting();
        try {
            var indexName = randomIdentifier();
            // cannot complete while B is blocked, so no get() here
            var createFuture = client(masterNode).admin()
                .indices()
                .prepareCreate(indexName)
                .setSettings(indexSettings(1, 0))
                .setWaitForActiveShards(ActiveShardCount.NONE)
                .execute();

            // A applied the state, B and the master have not
            awaitClusterState(indexNodeA, state -> state.metadata().getProject().hasIndex(indexName));

            var masterTransport = (MockTransportService) internalCluster().getInstance(TransportService.class, masterNode);
            var masterAnswered = new CountDownLatch(1);
            masterTransport.addRequestHandlingBehavior(
                TransportConsistentClusterStateReadAction.MASTER_NODE_ACTION,
                (handler, request, channel, task) -> {
                    handler.messageReceived(request, channel, task);
                    masterAnswered.countDown();
                }
            );

            var readFuture = client(indexNodeB).execute(
                TransportConsistentClusterStateReadAction.TYPE,
                new TransportConsistentClusterStateReadAction.Request()
            );
            safeAwait(masterAnswered);

            // the master committed the state but has not applied it
            var masterClusterService = internalCluster().clusterService(masterNode);
            var masterApplied = masterClusterService.state();
            assertFalse(masterApplied.metadata().getProject().hasIndex(indexName));
            var masterCommitted = internalCluster().getInstance(Coordinator.class, masterNode).getLastCommittedAsMaster();
            assertThat(masterCommitted.term(), equalTo(masterApplied.term()));
            assertThat(masterCommitted.version(), greaterThan(masterApplied.version()));

            // the read must still be waiting, and the master must still not have applied the state
            assertFalse(waitUntil(readFuture::isDone, 2, TimeUnit.SECONDS));
            assertFalse(masterClusterService.state().metadata().getProject().hasIndex(indexName));

            disruption.stopDisrupting();
            assertTrue(safeGet(readFuture).getState().metadata().getProject().hasIndex(indexName));
            safeGet(createFuture);
        } finally {
            disruption.stopDisrupting();
            internalCluster().clearDisruptionScheme();
        }
    }

    public void testCancellation() throws Exception {
        var masterNode = startMasterOnlyNode();

        var indexNode = startIndexNode();
        ensureStableCluster(2);

        var transport = (MockTransportService) internalCluster().getCurrentMasterNodeInstance(TransportService.class);
        AtomicReference<CheckedRunnable<Exception>> pendingReadMasterTermVersionRequest = new AtomicReference<>();
        transport.addRequestHandlingBehavior(
            TransportConsistentClusterStateReadAction.MASTER_NODE_ACTION,
            (handler, request, channel, task) -> pendingReadMasterTermVersionRequest.set(
                () -> handler.messageReceived(request, channel, task)
            )
        );

        var consistentReadFuture = client(indexNode).execute(
            TransportConsistentClusterStateReadAction.TYPE,
            new TransportConsistentClusterStateReadAction.Request()
        );

        assertThat(consistentReadFuture.isDone(), is(equalTo(false)));
        assertBusy(() -> assertThat(pendingReadMasterTermVersionRequest.get(), is(notNullValue())));

        var listTasksResponse = client(indexNode).admin()
            .cluster()
            .prepareListTasks()
            .setActions(TransportConsistentClusterStateReadAction.NAME)
            .get();
        assertThat(listTasksResponse.getTasks(), hasSize(1));
        var taskInfo = listTasksResponse.getTasks().get(0);

        var cancelTasksResponse = client(masterNode).admin().cluster().prepareCancelTasks().setTargetTaskId(taskInfo.taskId()).get();
        assertThat(cancelTasksResponse.getTasks(), hasSize(1));
        assertThat(cancelTasksResponse.getTasks().get(0).taskId(), equalTo(taskInfo.taskId()));

        pendingReadMasterTermVersionRequest.get().run();

        var exception = expectThrows(Exception.class, consistentReadFuture::get);
        assertThat(exception.getCause(), is(notNullValue()));
        assertThat(exception.getCause(), is(instanceOf(TaskCancelledException.class)));
    }
}
