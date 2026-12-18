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
import org.elasticsearch.action.search.RenewPointInTimeResponse;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.search.SearchContextIdForNode;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.search.TransportRenewPointInTimeAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.optimizer.TestPlannerOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * How a query's snapshot splits its readers by cluster, and how it is renewed and closed.
 */
public class QuerySnapshotTests extends ESTestCase {

    /**
     * Each cluster's coordinator gets the readers of its own shards.
     */
    public void testReadersOfEachCluster() {
        ShardId local = new ShardId(new Index("local", "uuid-1"), 0);
        ShardId remote = new ShardId(new Index("remote", "uuid-2"), 0);
        SearchContextIdForNode localReader = new SearchContextIdForNode(null, "node-1", new ShardSearchContextId("session", 1));
        SearchContextIdForNode remoteReader = new SearchContextIdForNode("cluster-a", "node-2", new ShardSearchContextId("session", 2));
        QuerySnapshot snapshot = snapshot(Map.of(local, localReader, remote, remoteReader));
        assertThat(snapshot.readers("").readers(), equalTo(Map.of(local, localReader)));
        assertThat(snapshot.readers("cluster-a").readers(), equalTo(Map.of(remote, remoteReader)));
        assertThat(snapshot.readers("cluster-b").readers(), equalTo(Map.of()));
    }

    /**
     * A cluster the point in time skipped has no readers, and the query skips it.
     */
    public void testSkippedClusterHasNoReaders() {
        ShardId local = new ShardId(new Index("local", "uuid-1"), 0);
        SearchContextIdForNode reader = new SearchContextIdForNode(null, "node-1", new ShardSearchContextId("session", 1));
        Exception down = new IllegalStateException("down");
        QuerySnapshot snapshot = new QuerySnapshot(new BytesArray("pit"), Map.of(local, reader), Map.of("cluster-a", down), () -> () -> {});
        assertThat(snapshot.skippedClusters(), equalTo(Map.of("cluster-a", down)));
        assertThat(snapshot.readers("cluster-a"), nullValue());
        assertThat(snapshot.readers("").readers(), equalTo(Map.of(local, reader)));
    }

    /**
     * Only plans that read their indices in more than one execution take a snapshot. The IN subqueries, which the test analyzer
     * doesn't resolve, are covered by {@code QuerySnapshotExecutionsIT}.
     */
    public void testNeededByPlansThatReadTheirIndicesMoreThanOnce() {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        TransportVersion current = TransportVersion.current();
        assertTrue(QuerySnapshots.needed(optimized("FROM employees | INLINE STATS m = MAX(salary) | LIMIT 10"), current));
        assertFalse(QuerySnapshots.needed(optimized("FROM employees | STATS m = MAX(salary) | LIMIT 10"), current));
    }

    /**
     * A query with a node that can't read a snapshot takes none.
     */
    public void testNotNeededWhenANodeCantReadASnapshot() {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        LogicalPlan plan = optimized("FROM employees | INLINE STATS m = MAX(salary) | LIMIT 10");
        assertTrue(QuerySnapshots.needed(plan, TransportVersion.current()));
        assertFalse(QuerySnapshots.needed(plan, TransportVersionUtils.getPreviousVersion(DataNodeRequest.ESQL_QUERY_SNAPSHOT)));
    }

    /**
     * Plans {@code query} on {@code employees}, a local index of the same name.
     */
    private static LogicalPlan optimized(String query) {
        EsIndex employees = new EsIndex(
            "employees",
            EsqlTestUtils.loadMapping("mapping-basic.json"),
            Map.of("employees", new IndexProperties(IndexMode.STANDARD, 1)),
            Map.of("", List.of("employees")),
            Map.of("", List.of("employees"))
        );
        TestAnalyzer analyzer = EsqlTestUtils.analyzer().addIndex(employees);
        return new TestPlannerOptimizer(EsqlTestUtils.TEST_CFG, analyzer.buildAnalyzer()).logicalPlan(query);
    }

    public void testKeepAliveWithinTheClusterLimit() {
        assertThat(QuerySnapshots.keepAlive(clusterSettings(Settings.EMPTY)), equalTo(QuerySnapshots.KEEP_ALIVE));
        TimeValue max = TimeValue.timeValueSeconds(between(1, 59));
        Settings settings = Settings.builder()
            .put(SearchService.DEFAULT_KEEPALIVE_SETTING.getKey(), max)
            .put(SearchService.MAX_KEEPALIVE_SETTING.getKey(), max)
            .build();
        assertThat(QuerySnapshots.keepAlive(clusterSettings(settings)), equalTo(max));
    }

    private static ClusterSettings clusterSettings(Settings settings) {
        return new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
    }

    public void testClosesOnce() {
        QuerySnapshot snapshot = snapshot(Map.of());
        assertTrue(snapshot.markClosed());
        assertFalse(snapshot.markClosed());
    }

    /**
     * An open snapshot is renewed every quarter of its keep-alive with the same keep-alive, until it's closed or its task ends.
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

        if (randomBoolean()) {
            QuerySnapshots.close(client, snapshot);
        } else {
            // a query that ends without closing its snapshot
            taskManager.unregister(task);
        }
        tasks.runAllTasksInTimeOrder();
        assertThat(closes.get(), equalTo(1));
        assertThat("no renewal once closed", renewals.size(), equalTo(3));
    }

    /**
     * A cancelled query keeps its snapshot, because its executions may still read the readers, and closes it once it ends.
     * The renewals stop, so the readers of a cancelled query that never ends expire.
     */
    public void testCancelledQueryKeepsItsSnapshot() {
        DeterministicTaskQueue tasks = new DeterministicTaskQueue();
        PointInTimeClient client = new PointInTimeClient(tasks, () -> {});
        TaskManager taskManager = new TaskManager(Settings.EMPTY, tasks.getThreadPool(), Set.of());
        CancellableTask task = (CancellableTask) taskManager.register("test", "test", new QueryRequest());
        OpenPointInTimeRequest request = new OpenPointInTimeRequest("idx").keepAlive(TimeValue.timeValueSeconds(60));
        PlainActionFuture<QuerySnapshot> opened = new PlainActionFuture<>();
        QuerySnapshots.open(client, new NamedWriteableRegistry(List.of()), taskManager, "node", task, request, opened);
        QuerySnapshot snapshot = opened.actionGet();

        long start = tasks.getCurrentTimeMillis();
        tasks.runTasksUpToTimeInOrder(start + 15_000);
        assertThat(client.renewals.get(), equalTo(1));
        TaskCancelHelper.cancel(task, "test");
        tasks.runAllTasksInTimeOrder();
        assertFalse("the query closes its snapshot", snapshot.isClosed());
        assertThat(client.closes.get(), equalTo(0));
        assertThat("no renewal once cancelled", client.renewals.get(), equalTo(1));

        QuerySnapshots.close(client, snapshot);
        assertThat(client.closes.get(), equalTo(1));
    }

    /**
     * A snapshot that opens once its query was cancelled is closed at once: the query never gets it.
     */
    public void testOpenedAfterTheCancelIsClosed() {
        DeterministicTaskQueue tasks = new DeterministicTaskQueue();
        TaskManager taskManager = new TaskManager(Settings.EMPTY, tasks.getThreadPool(), Set.of());
        CancellableTask task = (CancellableTask) taskManager.register("test", "test", new QueryRequest());
        PointInTimeClient client = new PointInTimeClient(tasks, () -> TaskCancelHelper.cancel(task, "test"));
        OpenPointInTimeRequest request = new OpenPointInTimeRequest("idx").keepAlive(TimeValue.timeValueSeconds(60));
        PlainActionFuture<QuerySnapshot> opened = new PlainActionFuture<>();
        QuerySnapshots.open(client, new NamedWriteableRegistry(List.of()), taskManager, "node", task, request, opened);

        expectThrows(TaskCancelledException.class, opened::actionGet);
        assertThat(client.closes.get(), equalTo(1));
        tasks.runAllTasksInTimeOrder();
        assertThat("never renewed", client.renewals.get(), equalTo(0));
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

    private static final class QueryRequest extends AbstractTransportRequest {
        @Override
        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
            return new CancellableTask(id, type, action, "a test query", parentTaskId, headers);
        }
    }

    /**
     * Opens a point in time on no shards, and counts the renewals and closes it gets. Every renewal succeeds.
     */
    private static final class PointInTimeClient extends NoOpClient {
        private static final BytesReference PIT = SearchContextId.encode(List.of(), Map.of(), TransportVersion.current(), List.of());

        private final Runnable beforeOpenAnswers;
        private final AtomicInteger renewals = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();

        PointInTimeClient(DeterministicTaskQueue tasks, Runnable beforeOpenAnswers) {
            super(tasks.getThreadPool());
            this.beforeOpenAnswers = beforeOpenAnswers;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (action == TransportOpenPointInTimeAction.TYPE) {
                beforeOpenAnswers.run();
                listener.onResponse((Response) new OpenPointInTimeResponse(PIT, 0, 0, 0, 0, SearchResponse.Clusters.EMPTY));
            } else if (action == TransportRenewPointInTimeAction.TYPE) {
                renewals.incrementAndGet();
                listener.onResponse((Response) new RenewPointInTimeResponse(0, 0));
            } else {
                assertThat(action, equalTo(TransportClosePointInTimeAction.TYPE));
                closes.incrementAndGet();
            }
        }
    }

    private static QuerySnapshot snapshot(Map<ShardId, SearchContextIdForNode> shards) {
        return new QuerySnapshot(new BytesArray("pit"), shards, Map.of(), () -> () -> {});
    }
}
