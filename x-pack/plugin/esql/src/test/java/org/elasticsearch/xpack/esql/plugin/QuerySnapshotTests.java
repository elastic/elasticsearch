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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.IndexFieldMapper;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.RangeQueryBuilder;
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
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.dsltranslate.ViewRequestFilterRewriter;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanJoin;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags.FetchPhaseMode;
import org.elasticsearch.xpack.esql.querydsl.query.SingleValueQuery;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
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
     * Only plans that read their indices in more than one execution take a snapshot. An INLINE STATS and an IN subquery
     * run their sub plan in an execution of its own before the main one.
     */
    public void testNeededByPlansThatReadTheirIndicesMoreThanOnce() {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        TransportVersion current = TransportVersion.current();
        assertTrue(QuerySnapshots.needed(optimized("FROM employees | INLINE STATS m = MAX(salary) | LIMIT 10"), current));
        assertTrue(
            QuerySnapshots.needed(
                optimized("FROM employees | WHERE emp_no IN (FROM employees | WHERE salary > 1000 | KEEP emp_no) | LIMIT 10"),
                current
            )
        );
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
     * A LOOKUP JOIN reads its index through lookup requests during the query's one execution. A query whose only join is
     * a LOOKUP JOIN takes no snapshot.
     */
    public void testNotNeededByALookupJoin() {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        LogicalPlan plan = optimized(employees().addLanguagesLookup(), LOOKUP_JOIN, EsqlFlags.DEFAULTS);
        assertThat(plan.collect(Join.class), hasSize(1));
        assertFalse(QuerySnapshots.needed(plan, TransportVersion.current()));
    }

    /**
     * An INLINE STATS over rows that the query makes up reads no index, so there is nothing to take a snapshot of.
     */
    public void testNotNeededByAPlanThatReadsNoIndex() {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        LogicalPlan plan = optimized("ROW a = [1, 2, 3] | MV_EXPAND a | INLINE STATS m = MAX(a) | LIMIT 10");
        assertTrue("runs its sub plan first", plan.anyMatch(p -> p instanceof SubPlanJoin join && join.needsSubPlan()));
        assertFalse(QuerySnapshots.needed(plan, TransportVersion.current()));
    }

    /**
     * The fetch after the merge of a FORK reads again the documents that the branches found, each branch an execution of
     * its own, so it reads them from the snapshot the branches read. The same FORK without the fetch takes none.
     */
    public void testNeededByTheFetchOfAFork() {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        String query = "FROM employees"
            + " | FORK (WHERE salary > 1000 | SORT hire_date DESC | LIMIT 50) (WHERE languages > 2 | SORT hire_date DESC | LIMIT 50)"
            + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, emp_no, hire_date";
        LogicalPlan fetched = optimized(employees(), query, EsqlFlags.withFetchPhase(FetchPhaseMode.ALWAYS));
        assertThat(fetched.collect(Fetch.class), hasSize(1));
        assertTrue(QuerySnapshots.needed(fetched, TransportVersion.current()));

        LogicalPlan eager = optimized(employees(), query, EsqlFlags.withFetchPhase(FetchPhaseMode.DISABLED));
        assertThat(eager.collect(Fork.class), hasSize(1));
        assertThat(eager.collect(Fetch.class), empty());
        assertFalse(QuerySnapshots.needed(eager, TransportVersion.current()));
    }

    /**
     * The snapshot holds the shards of the relations that data node requests read. Not those of a LOOKUP JOIN, which
     * lookup requests read, and none for a relation without concrete indices.
     */
    public void testSnapshotRelationsAreTheOnesDataNodesRead() {
        LogicalPlan lookup = optimized(employees().addLanguagesLookup(), LOOKUP_JOIN, EsqlFlags.DEFAULTS);
        assertThat(lookup.collect(EsRelation.class).stream().map(EsRelation::indexMode).toList(), hasItem(IndexMode.LOOKUP));
        assertThat(indexPatterns(PlannerUtils.snapshotRelations(lookup)), equalTo(List.of("employees")));

        // field caps found the index, but the resolution doesn't say which cluster has it
        EsIndex unplaced = new EsIndex(
            "employees",
            EsqlTestUtils.loadMapping("mapping-basic.json"),
            Map.of("employees", new IndexProperties(IndexMode.STANDARD, 1)),
            Map.of(),
            Map.of()
        );
        LogicalPlan withoutConcreteIndices = optimized(
            EsqlTestUtils.analyzer().addIndex(unplaced),
            "FROM employees | LIMIT 10",
            EsqlFlags.DEFAULTS
        );
        assertThat(withoutConcreteIndices.collect(EsRelation.class), hasSize(1));
        assertThat(PlannerUtils.snapshotRelations(withoutConcreteIndices), empty());
    }

    /**
     * The snapshot opens on the concrete indices of each relation, qualified by their cluster: a remote one as
     * {@code cluster:index}, a local one by its name alone.
     */
    public void testQualifiedIndicesNameTheirCluster() {
        String pattern = "employees,cluster-a:employees*";
        EsIndex index = index(
            pattern,
            "mapping-basic.json",
            Map.of("", List.of("employees"), "cluster-a", List.of("employees-1", "employees-2"))
        );
        LogicalPlan plan = optimized(EsqlTestUtils.analyzer().addIndex(index), "FROM " + pattern + " | LIMIT 10", EsqlFlags.DEFAULTS);
        EsRelation relation = EsqlTestUtils.singleValue(PlannerUtils.snapshotRelations(plan));
        assertThat(PlannerUtils.qualifiedIndices(relation), equalTo(Set.of("employees", "cluster-a:employees-1", "cluster-a:employees-2")));
    }

    /**
     * Two relations on one index with filters on other time ranges, as the branches of a FORK have. The snapshot holds
     * the shards that either filter can match, each filter limited to the indices of its relation.
     */
    public void testSnapshotFilterMatchesTheShardsOfEveryRelation() {
        LogicalPlan plan = optimized(
            sampleData(),
            "FROM sample_data"
                + " | FORK (WHERE @timestamp < \"2023-10-23T13:00:00Z\") (WHERE @timestamp >= \"2023-10-23T13:00:00Z\")"
                + " | LIMIT 10",
            EsqlFlags.DEFAULTS
        );
        List<QueryBuilder> relations = relationFilters(snapshotFilter(plan, TransportVersion.current(), null));
        assertThat(relations, hasSize(2));
        List<RangeQueryBuilder> timeRanges = new ArrayList<>();
        for (QueryBuilder relation : relations) {
            List<QueryBuilder> filters = as(relation, BoolQueryBuilder.class).filter();
            assertThat(filters, hasSize(2));
            assertThat(filters.getFirst(), equalTo(QueryBuilders.termsQuery(IndexFieldMapper.NAME, List.of("sample_data"))));
            timeRanges.add(timeRange(filters.getLast()));
        }
        assertThat(timeRanges.getFirst(), not(equalTo(timeRanges.getLast())));
    }

    /**
     * A relation without a filter on a time field reads every shard of its indices, so the snapshot holds them all, also
     * next to a relation on the same index that filters.
     */
    public void testSnapshotFilterMatchesAllTheShardsOfARelationWithoutFilter() {
        LogicalPlan plan = optimized(
            sampleData(),
            "FROM sample_data, (FROM sample_data | WHERE @timestamp >= \"2023-10-23T13:00:00Z\") | LIMIT 10",
            EsqlFlags.DEFAULTS
        );
        QueryBuilder indices = QueryBuilders.termsQuery(IndexFieldMapper.NAME, List.of("sample_data"));
        List<QueryBuilder> relations = relationFilters(snapshotFilter(plan, TransportVersion.current(), null));
        assertThat(relations, hasSize(2));
        assertThat(relations, hasItem(indices));
        BoolQueryBuilder filtered = as(
            relations.stream().filter(r -> r.equals(indices) == false).findFirst().orElseThrow(),
            BoolQueryBuilder.class
        );
        assertThat(filtered.filter(), hasSize(2));
        assertThat(filtered.filter().getFirst(), equalTo(indices));
        assertThat(timeRange(filtered.filter().getLast()).from(), notNullValue());
    }

    /**
     * The request filter applies to the indices of the query, so the snapshot holds only the shards it can match. Once
     * every node rewrites the request filter onto the output of a view, it no longer applies to the indices the view
     * reads, so a snapshot of a plan with a view leaves it out. A node too old for that rewrite reads the filter on the
     * view's indices, and the snapshot keeps it.
     */
    public void testSnapshotFilterTakesTheRequestFilterUnlessAViewRewritesIt() {
        QueryBuilder requestFilter = QueryBuilders.termQuery("first_name", "Georgi");
        TransportVersion current = TransportVersion.current();

        LogicalPlan withoutView = optimized("FROM employees | INLINE STATS m = MAX(salary) | LIMIT 10");
        assertThat(
            snapshotFilter(withoutView, current, requestFilter),
            equalTo(QueryBuilders.boolQuery().filter(requestFilter).filter(snapshotFilter(withoutView, current, null)))
        );

        LogicalPlan withView = optimized(
            employees().addView("high_earners", "FROM employees | WHERE salary > 1000"),
            "FROM employees, high_earners | LIMIT 10",
            EsqlFlags.DEFAULTS
        );
        assertTrue(
            "precondition: a view branch",
            withView.anyMatch(
                p -> p instanceof BranchPlan branch && IntStream.range(0, branch.children().size()).anyMatch(branch::isViewBranch)
            )
        );
        assertThat(snapshotFilter(withView, current, requestFilter), equalTo(snapshotFilter(withView, current, null)));

        TransportVersion tooOld = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_request_filter_on_dataset"));
        assertFalse("precondition: no rewrite onto the view's output", ViewRequestFilterRewriter.supportsRewrite(tooOld));
        assertThat(
            snapshotFilter(withView, tooOld, requestFilter),
            equalTo(QueryBuilders.boolQuery().filter(requestFilter).filter(snapshotFilter(withView, tooOld, null)))
        );
    }

    /** A query that reads {@code employees} and joins {@code languages_lookup}. */
    private static final String LOOKUP_JOIN = "FROM employees"
        + " | EVAL language_code = languages | LOOKUP JOIN languages_lookup ON language_code | LIMIT 10";

    private static QueryBuilder snapshotFilter(LogicalPlan plan, TransportVersion minimumVersion, @Nullable QueryBuilder requestFilter) {
        return PlannerUtils.snapshotFilter(EsqlFlags.DEFAULTS, EsqlTestUtils.TEST_CFG, minimumVersion, plan, requestFilter);
    }

    /**
     * The filter of each relation in a snapshot filter without a request filter: one of them must match a shard.
     */
    private static List<QueryBuilder> relationFilters(QueryBuilder snapshotFilter) {
        BoolQueryBuilder relations = as(snapshotFilter, BoolQueryBuilder.class);
        assertThat(relations.minimumShouldMatch(), equalTo("1"));
        assertThat(relations.filter(), empty());
        return relations.should();
    }

    /**
     * The range of a filter on {@code @timestamp}, which a field with more than one value never matches.
     */
    private static RangeQueryBuilder timeRange(QueryBuilder filter) {
        SingleValueQuery.AbstractBuilder singleValue = as(filter, SingleValueQuery.AbstractBuilder.class);
        assertThat(singleValue.field(), equalTo("@timestamp"));
        RangeQueryBuilder range = as(singleValue.next(), RangeQueryBuilder.class);
        assertThat(range.fieldName(), equalTo("@timestamp"));
        return range;
    }

    private static List<String> indexPatterns(List<EsRelation> relations) {
        return relations.stream().map(EsRelation::indexPattern).toList();
    }

    /**
     * Plans {@code query} on {@code employees}, a local index of the same name.
     */
    private static LogicalPlan optimized(String query) {
        return optimized(employees(), query, EsqlFlags.DEFAULTS);
    }

    /**
     * Plans {@code query} with the indices and views of {@code analyzer}, as the coordinator does before it takes a snapshot.
     * Every node of the cluster is on the current version, since only then can the query take one.
     */
    private static LogicalPlan optimized(TestAnalyzer analyzer, String query, EsqlFlags flags) {
        Analyzer built = analyzer.minimumTransportVersion(TransportVersion.current()).buildAnalyzer();
        LogicalPlan analyzed = built.analyze(analyzer.resolveViewsAndInSubqueries(EsqlTestUtils.TEST_PARSER.parseQuery(query)));
        return new LogicalPlanOptimizer(
            new LogicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), built.context().minimumVersion(), flags)
        ).optimize(analyzed);
    }

    /** {@code employees}, a local index of the same name. */
    private static TestAnalyzer employees() {
        return EsqlTestUtils.analyzer().addIndex(index("employees", "mapping-basic.json", Map.of("", List.of("employees"))));
    }

    /** {@code sample_data}, a local index of the same name with an {@code @timestamp}. */
    private static TestAnalyzer sampleData() {
        return EsqlTestUtils.analyzer().addIndex(index("sample_data", "mapping-sample_data.json", Map.of("", List.of("sample_data"))));
    }

    /**
     * The resolution of {@code pattern} to {@code concreteIndices}, keyed by cluster alias, the local cluster's being empty.
     */
    private static EsIndex index(String pattern, String mapping, Map<String, List<String>> concreteIndices) {
        Map<String, IndexProperties> properties = new HashMap<>();
        concreteIndices.forEach(
            (cluster, names) -> names.forEach(
                name -> properties.put(
                    RemoteClusterAware.buildRemoteIndexName(cluster.isEmpty() ? null : cluster, name),
                    new IndexProperties(IndexMode.STANDARD, 1)
                )
            )
        );
        return new EsIndex(pattern, EsqlTestUtils.loadMapping(mapping), properties, concreteIndices, concreteIndices);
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
