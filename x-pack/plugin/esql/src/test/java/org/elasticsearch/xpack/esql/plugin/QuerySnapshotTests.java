/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeResponse;
import org.elasticsearch.action.search.RenewPointInTimeRequest;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.search.SearchContextIdForNode;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.search.TransportRenewPointInTimeAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.TargetShards;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * Where a query's snapshot reads each shard of its point in time.
 */
public class QuerySnapshotTests extends ESTestCase {

    /**
     * One index with one shard, on a primary and two replicas.
     */
    private final ProjectState project = ClusterStateCreationUtils.state(
        "idx",
        true,
        ShardRoutingState.STARTED,
        ShardRoutingState.STARTED,
        ShardRoutingState.STARTED
    ).projectState();
    private final IndexShardRoutingTable routing = project.routingTable().index("idx").shard(0);
    private final ShardId shard = routing.shardId();

    /**
     * A writable shard's reader is bound to the copy that holds it, so the shard is read there only.
     */
    public void testWritableShardIsReadWhereItsReaderIs() {
        DiscoveryNode holder = copy(1);
        QuerySnapshot snapshot = snapshot(Map.of(shard, reader(holder, null)));
        assertFalse(snapshot.reproducible(shard));
        TargetShards targets = snapshot.targetShards(project);
        assertThat(targets.getShard(shard).remainingNodes(), equalTo(List.of(holder)));
        assertThat("each read adds its own", targets.getShard(shard).aliasFilter(), nullValue());
    }

    /**
     * Any copy can reopen a reader with a searcher id, so the shard is read where the reader is first, then on the others.
     */
    public void testReproducibleShardIsReadOnAnyCopyItsReaderFirst() {
        DiscoveryNode holder = copy(2);
        QuerySnapshot snapshot = snapshot(Map.of(shard, reader(holder, "commit")));
        assertTrue(snapshot.reproducible(shard));
        List<DiscoveryNode> nodes = snapshot.targetShards(project).getShard(shard).remainingNodes();
        assertThat(nodes.getFirst(), equalTo(holder));
        assertThat(nodes, containsInAnyOrder(copy(0), copy(1), copy(2)));
    }

    /**
     * A reproducible shard falls back to initializing copies too, as a search on a point in time does.
     */
    public void testFallsBackToInitializingCopies() {
        ProjectState initializing = ClusterStateCreationUtils.state(
            "idx",
            true,
            ShardRoutingState.STARTED,
            ShardRoutingState.STARTED,
            ShardRoutingState.INITIALIZING
        ).projectState();
        IndexShardRoutingTable copies = initializing.routingTable().index("idx").shard(0);
        DiscoveryNode holder = initializing.cluster().nodes().get(copies.primaryShard().currentNodeId());
        QuerySnapshot snapshot = snapshot(Map.of(copies.shardId(), reader(holder, "commit")));
        List<DiscoveryNode> nodes = snapshot.targetShards(initializing).getShard(copies.shardId()).remainingNodes();
        DiscoveryNode started = null;
        DiscoveryNode recovering = null;
        for (int c = 0; c < copies.size(); c++) {
            var copy = copies.shard(c);
            DiscoveryNode node = initializing.cluster().nodes().get(copy.currentNodeId());
            if (copy.primary() == false && copy.started()) {
                started = node;
            } else if (copy.initializing()) {
                recovering = node;
            }
        }
        assertThat("the holder, then the started copies, then the initializing ones", nodes, equalTo(List.of(holder, started, recovering)));
    }

    /**
     * The counts are those of the point in time, which only covers the shards it targeted.
     */
    public void testCountsAreThoseOfThePointInTime() {
        TargetShards targets = new QuerySnapshot(new BytesArray("pit"), Map.of(shard, reader(copy(0), null)), 4, 3, () -> () -> {})
            .targetShards(project);
        assertThat(targets.totalShards(), equalTo(4));
        assertThat(targets.skippedShards(), equalTo(3));
    }

    /**
     * A shard of an index deleted since the point in time opened has no copy to read, even if its holder is still there.
     */
    public void testShardOfADeletedIndexHasNoCopy() {
        ShardId deleted = new ShardId(new Index("deleted", "uuid"), 0);
        TargetShards targets = snapshot(Map.of(deleted, reader(copy(0), null))).targetShards(project);
        assertThat(targets.getShard(deleted).remainingNodes(), equalTo(List.of()));
    }

    /**
     * The sender takes the nodes out of a shard's list as it tries them, so each caller gets its own lists.
     */
    public void testEachCallerGetsItsOwnTargets() {
        QuerySnapshot snapshot = snapshot(Map.of(shard, reader(copy(0), "commit")));
        snapshot.targetShards(project).getShard(shard).remainingNodes().clear();
        assertThat(snapshot.targetShards(project).getShard(shard).remainingNodes().size(), equalTo(3));
    }

    public void testClosesOnce() {
        QuerySnapshot snapshot = snapshot(Map.of());
        assertTrue(snapshot.markClosed());
        assertFalse(snapshot.markClosed());
    }

    /**
     * An open snapshot is renewed every quarter of its keep-alive with the same keep-alive, until it's closed, its task is
     * cancelled, or its task ends.
     */
    public void testRenewedUntilClosed() {
        DeterministicTaskQueue tasks = new DeterministicTaskQueue();
        BytesReference pit = SearchContextId.encode(List.of(), Map.of(), TransportVersion.current(), List.of());
        List<RenewPointInTimeRequest> renewals = new ArrayList<>();
        AtomicInteger closes = new AtomicInteger();
        Client client = new NoOpClient(tasks.getThreadPool()) {
            @Override
            @SuppressWarnings("unchecked")
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == TransportOpenPointInTimeAction.TYPE) {
                    listener.onResponse((Response) new OpenPointInTimeResponse(pit, 0, 0, 0, 0, SearchResponse.Clusters.EMPTY));
                } else if (action == TransportRenewPointInTimeAction.TYPE) {
                    renewals.add((RenewPointInTimeRequest) request);
                    // a renewal that fails doesn't stop the next ones
                    listener.onFailure(new IllegalStateException("simulated"));
                } else {
                    assertThat(action, equalTo(TransportClosePointInTimeAction.TYPE));
                    closes.incrementAndGet();
                }
            }
        };
        TaskManager taskManager = new TaskManager(Settings.EMPTY, tasks.getThreadPool(), Set.of());
        CancellableTask task = (CancellableTask) taskManager.register("test", "test", new QueryRequest());
        OpenPointInTimeRequest request = new OpenPointInTimeRequest("idx").keepAlive(TimeValue.timeValueSeconds(60));
        PlainActionFuture<QuerySnapshot> opened = new PlainActionFuture<>();
        QuerySnapshots.open(client, new NamedWriteableRegistry(List.of()), taskManager, "node", task, request, opened);
        QuerySnapshot snapshot = opened.actionGet();

        long start = tasks.getCurrentTimeMillis();
        tasks.runTasksUpToTimeInOrder(start + 14_999);
        assertThat(renewals.size(), equalTo(0));
        tasks.runTasksUpToTimeInOrder(start + 45_000);
        assertThat(renewals.size(), equalTo(3));
        for (RenewPointInTimeRequest renewal : renewals) {
            assertThat(renewal.id(), equalTo(pit));
            assertThat(renewal.keepAlive(), equalTo(request.keepAlive()));
            assertThat(renewal.getParentTask(), equalTo(new TaskId("node", task.getId())));
        }

        int end = between(0, 2);
        if (end == 0) {
            QuerySnapshots.close(client, snapshot);
        } else if (end == 1) {
            TaskCancelHelper.cancel(task, "test");
        } else {
            // a query that ends without closing its snapshot
            taskManager.unregister(task);
        }
        tasks.runAllTasksInTimeOrder();
        assertThat(closes.get(), equalTo(1));
        assertThat("no renewal once closed", renewals.size(), equalTo(3));
    }

    /**
     * The next renewal waits for the previous one to time out, so renewals don't pile up when they don't answer.
     */
    public void testRenewalWaitsForThePreviousOne() {
        DeterministicTaskQueue tasks = new DeterministicTaskQueue();
        BytesReference pit = SearchContextId.encode(List.of(), Map.of(), TransportVersion.current(), List.of());
        AtomicInteger renewals = new AtomicInteger();
        Client client = new NoOpClient(tasks.getThreadPool()) {
            @Override
            @SuppressWarnings("unchecked")
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == TransportOpenPointInTimeAction.TYPE) {
                    listener.onResponse((Response) new OpenPointInTimeResponse(pit, 0, 0, 0, 0, SearchResponse.Clusters.EMPTY));
                } else if (action == TransportRenewPointInTimeAction.TYPE) {
                    // never answers
                    renewals.incrementAndGet();
                }
            }
        };
        TaskManager taskManager = new TaskManager(Settings.EMPTY, tasks.getThreadPool(), Set.of());
        CancellableTask task = (CancellableTask) taskManager.register("test", "test", new QueryRequest());
        OpenPointInTimeRequest request = new OpenPointInTimeRequest("idx").keepAlive(TimeValue.timeValueSeconds(60));
        PlainActionFuture<QuerySnapshot> opened = new PlainActionFuture<>();
        QuerySnapshots.open(client, new NamedWriteableRegistry(List.of()), taskManager, "node", task, request, opened);
        QuerySnapshot snapshot = opened.actionGet();

        // sent at 15s, times out at 22.5s, so the next one is sent at 37.5s
        long start = tasks.getCurrentTimeMillis();
        tasks.runTasksUpToTimeInOrder(start + 37_499);
        assertThat(renewals.get(), equalTo(1));
        tasks.runTasksUpToTimeInOrder(start + 37_500);
        assertThat(renewals.get(), equalTo(2));
        QuerySnapshots.close(client, snapshot);
        tasks.runAllTasksInTimeOrder();
        assertThat(renewals.get(), equalTo(2));
    }

    private DiscoveryNode copy(int i) {
        List<DiscoveryNode> nodes = new ArrayList<>();
        for (int c = 0; c < routing.size(); c++) {
            nodes.add(project.cluster().nodes().get(routing.shard(c).currentNodeId()));
        }
        return nodes.get(i);
    }

    private static SearchContextIdForNode reader(DiscoveryNode node, String searcherId) {
        return new SearchContextIdForNode(null, node.getId(), new ShardSearchContextId("session", randomNonNegativeLong(), searcherId));
    }

    private static final class QueryRequest extends AbstractTransportRequest {
        @Override
        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
            return new CancellableTask(id, type, action, "a test query", parentTaskId, headers);
        }
    }

    private static QuerySnapshot snapshot(Map<ShardId, SearchContextIdForNode> shards) {
        return new QuerySnapshot(new BytesArray("pit"), shards, shards.size(), 0, () -> () -> {});
    }
}
