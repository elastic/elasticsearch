/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.TransportCancelTasksAction;
import org.elasticsearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.not;

/**
 * A query that reads its indices in more than one execution reads them through one snapshot: a write that becomes visible between
 * two of its executions is seen by neither.
 */
public class QuerySnapshotExecutionsIT extends AbstractEsqlIntegTestCase {
    private static final String INDEX = "test";
    private static final int DOCS = 20;
    /** An index with a column for the fetch of a {@code FORK} to load. */
    private static final String FORKED = "forked";
    /** Two branches that each cut their rows, then a cut after the merge, which gets the fetch phase. */
    private static final String FORK_BRANCHES = " | FORK (WHERE v % 2 == 0 | SORT v DESC | LIMIT 3)"
        + " (WHERE v % 3 == 0 | SORT v DESC | LIMIT 3)"
        + " | SORT v DESC, _fork | LIMIT 4 | KEEP v, p, _fork";
    /** Counts the rows in a first execution and again in a second one. */
    private static final String COUNT_TWICE = "FROM " + INDEX + " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)";
    /** The rows of {@link #FORK_BRANCHES} over the documents {@link #createForkIndex} writes. */
    private static final List<List<Object>> FORK_ROWS = List.of(
        List.of(18L, "p-18", "fork1"),
        List.of(18L, "p-18", "fork2"),
        List.of(16L, "p-16", "fork1"),
        List.of(15L, "p-15", "fork2")
    );

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    /**
     * The reaper checks every 100ms, so a reader that isn't renewed goes away within a test.
     */
    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(SearchService.KEEPALIVE_INTERVAL_SETTING.getKey(), "100ms")
            .build();
    }

    /**
     * One shard without replica, so each execution of a query sends one data node request.
     */
    @Before
    public void createIndex() {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        assertAcked(prepareCreate(INDEX).setSettings(indexSettings(1, 0)).setMapping("v", "type=long"));
        List<IndexRequestBuilder> docs = new ArrayList<>();
        for (int i = 0; i < DOCS; i++) {
            docs.add(prepareIndex(INDEX).setSource("v", i));
        }
        indexRandom(true, docs);
        ensureGreen(INDEX);
    }

    /**
     * {@code INLINE STATS} counts the rows in a first execution and joins the count to the rows of a second one.
     */
    public void testInlineStatsReadsOneVersion() {
        AtomicInteger executions = writeBeforeSecondExecution();
        try {
            assertThat(
                values("FROM " + INDEX + " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"),
                equalTo(List.of(20L, 20L))
            );
        } finally {
            clearRules();
        }
        assertThat(executions.get(), equalTo(2));
        assertNoSnapshotLeft();
    }

    /**
     * A cluster that caps keep-alives below the snapshot's default still takes one.
     */
    public void testKeepAliveWithinTheClusterLimit() {
        updateClusterSettings(
            Settings.builder()
                .put(SearchService.DEFAULT_KEEPALIVE_SETTING.getKey(), "15s")
                .put(SearchService.MAX_KEEPALIVE_SETTING.getKey(), "30s")
        );
        AtomicInteger executions = writeBeforeSecondExecution();
        try {
            assertThat(
                values("FROM " + INDEX + " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"),
                equalTo(List.of(20L, 20L))
            );
        } finally {
            clearRules();
            updateClusterSettings(
                Settings.builder()
                    .putNull(SearchService.DEFAULT_KEEPALIVE_SETTING.getKey())
                    .putNull(SearchService.MAX_KEEPALIVE_SETTING.getKey())
            );
        }
        assertThat(executions.get(), equalTo(2));
        assertNoSnapshotLeft();
    }

    /**
     * The second execution starts after the snapshot's readers would have expired three times over. It still reads them,
     * because the query renews them while it runs.
     */
    public void testRenewsItsSnapshotWhileItRuns() {
        TimeValue keepAlive = TimeValue.timeValueSeconds(2);
        updateClusterSettings(
            Settings.builder()
                // the default can't be above the max
                .put(SearchService.DEFAULT_KEEPALIVE_SETTING.getKey(), "1s")
                .put(SearchService.MAX_KEEPALIVE_SETTING.getKey(), keepAlive)
        );
        AtomicInteger renewals = countRenewals();
        AtomicInteger executions = holdSecondExecution(TimeValue.timeValueMillis(3 * keepAlive.millis()));
        try {
            // a reader that expired fails the query rather than leaving its shard out
            EsqlQueryRequest request = syncEsqlQueryRequest(COUNT_TWICE).allowPartialResults(false);
            try (var response = run(request)) {
                assertFalse(response.isPartial());
                assertThat(EsqlTestUtils.getValuesList(response).getFirst(), equalTo(List.of((long) DOCS, (long) DOCS)));
            }
        } finally {
            clearRules();
            updateClusterSettings(
                Settings.builder()
                    .putNull(SearchService.DEFAULT_KEEPALIVE_SETTING.getKey())
                    .putNull(SearchService.MAX_KEEPALIVE_SETTING.getKey())
            );
        }
        assertThat(executions.get(), equalTo(2));
        assertThat("renewed while the second execution waited", renewals.get(), greaterThanOrEqualTo(2));
        assertNoSnapshotLeft();
    }

    /**
     * A subquery runs before the query that reads its result. Neither sees the row written in between.
     */
    public void testSubqueryReadsOneVersion() {
        assumeTrue("IN subqueries", EsqlCapabilities.Cap.WHERE_IN_SUBQUERY_WITHOUT_VIEW.isEnabled());
        AtomicInteger executions = writeBeforeSecondExecution();
        try {
            String query = "FROM " + INDEX + " | WHERE v NOT IN (FROM " + INDEX + " | WHERE v < 5 | KEEP v) | STATS c = COUNT(*)";
            assertThat(values(query), equalTo(List.of((long) DOCS - 5)));
        } finally {
            clearRules();
        }
        assertThat(executions.get(), equalTo(2));
        assertNoSnapshotLeft();
    }

    /**
     * Each execution applies the filter of the alias it reads, which the snapshot doesn't keep.
     */
    public void testAliasFilterOfEachRead() {
        assertAcked(
            indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .addAliasAction(
                    IndicesAliasesRequest.AliasActions.add().index(INDEX).alias("small").filter(QueryBuilders.rangeQuery("v").lt(5))
                )
        );
        assertThat(values("FROM small | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"), equalTo(List.of(5L, 5L)));
        assertNoSnapshotLeft();
    }

    /**
     * A request filter on a field a view computes applies to the view's output, not to the shards the snapshot holds.
     */
    public void testRequestFilterOnTheOutputOfAView() {
        assertAcked(
            client().execute(
                PutViewAction.INSTANCE,
                new PutViewAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    new View("tens", "FROM " + INDEX + " | EVAL w = v * 10")
                )
            )
        );
        try {
            EsqlQueryRequest request = syncEsqlQueryRequest("FROM tens | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)");
            request.filter(QueryBuilders.rangeQuery("w").gte(100));
            try (var response = run(request)) {
                assertThat(EsqlTestUtils.getValuesList(response).getFirst(), equalTo(List.of(10L, 10L)));
            }
        } finally {
            assertAcked(
                client().execute(
                    DeleteViewAction.INSTANCE,
                    new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new String[] { "tens" })
                )
            );
        }
        assertNoSnapshotLeft();
    }

    /**
     * A query that reads its indices once takes no snapshot.
     */
    public void testSingleExecutionTakesNoSnapshot() {
        AtomicInteger opens = countPointInTimeOpens();
        try {
            assertThat(values("FROM " + INDEX + " | STATS c = COUNT(*)"), equalTo(List.of((long) DOCS)));
        } finally {
            clearRules();
        }
        assertThat(opens.get(), equalTo(0));
    }

    /**
     * The snapshot asks a node for all its readers at once. In batches, a query on a remote cluster would wait a round trip for
     * each.
     */
    public void testOpensTheReadersOfANodeAtOnce() throws Exception {
        int shards = SearchRequest.DEFAULT_MAX_CONCURRENT_SHARD_REQUESTS + between(1, 5);
        String node = internalCluster().startDataOnlyNode();
        assertAcked(
            prepareCreate("one-node").setSettings(indexSettings(shards, 0).put("index.routing.allocation.require._name", node))
                .setMapping("v", "type=long")
        );
        // every shard holds a document, so none is left out of the snapshot
        List<IndexRequestBuilder> docs = new ArrayList<>();
        for (int shard = 0; shard < shards; shard++) {
            docs.add(prepareIndex("one-node").setRouting(routingKeyForShard("one-node", shard)).setSource("v", shard));
        }
        indexRandom(true, false, docs);
        ensureGreen("one-node");
        HeldRequests opens = holdRequests(TransportOpenPointInTimeAction.OPEN_SHARD_READER_CONTEXT_NAME);
        try {
            ActionFuture<EsqlQueryResponse> query = client().execute(
                EsqlQueryAction.INSTANCE,
                syncEsqlQueryRequest("FROM one-node | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)")
            );
            try {
                assertBusy(() -> assertThat("readers that open at once", opens.count(), equalTo(shards)));
            } finally {
                opens.release();
            }
            try (var response = query.actionGet(30, TimeUnit.SECONDS)) {
                assertThat(EsqlTestUtils.getValuesList(response), equalTo(List.of(List.of((long) shards, (long) shards))));
            }
        } finally {
            clearRules();
        }
        assertNoSnapshotLeft();
    }

    /**
     * A query that fails in a later execution still frees its snapshot.
     */
    public void testFailedQueryFreesItsSnapshot() {
        AtomicInteger executions = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                    if (executions.incrementAndGet() > 1) {
                        throw new IllegalStateException("failed on purpose");
                    }
                    handler.messageReceived(request, channel, task);
                });
        }
        try {
            Exception e = expectThrows(Exception.class, () -> values("FROM " + INDEX + " | INLINE STATS c = COUNT(*) | STATS c = MAX(c)"));
            assertThat(e.getMessage(), containsString("failed on purpose"));
        } finally {
            clearRules();
        }
        assertNoSnapshotLeft();
    }

    /**
     * A query cancelled while its second execution waits to read, and the bans of the cancel reach the data nodes late. The
     * data node still finds the snapshot's reader: the query keeps its snapshot until it ends, because its executions may
     * still read it. So the query fails because it was cancelled, and not because a reader is gone.
     */
    public void testCancelledQueryKeepsItsSnapshotUntilItEnds() throws Exception {
        CountDownLatch secondExecution = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicInteger requests = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                    if (requests.incrementAndGet() == 2) {
                        secondExecution.countDown();
                        safeAwait(resume);
                    }
                    handler.messageReceived(request, channel, task);
                });
        }
        HeldRequests bans = holdBans();
        List<ActionFuture<ListTasksResponse>> cancels = new ArrayList<>();
        try {
            // a reader that is gone fails the query rather than leaving its shard out
            EsqlQueryRequest request = syncEsqlQueryRequest("FROM " + INDEX + " | INLINE STATS c = COUNT(*) | STATS c = MAX(c)")
                .allowPartialResults(false);
            ActionFuture<EsqlQueryResponse> query = client().execute(EsqlQueryAction.INSTANCE, request);
            boolean freedWhileRunning;
            try {
                safeAwait(secondExecution);
                cancels.addAll(cancelWithoutWaitingForTheBans());
                // a snapshot closed by the cancel frees its readers well within this
                freedWhileRunning = waitUntil(() -> activeContexts() == 0, 1, TimeUnit.SECONDS);
            } finally {
                resume.countDown();
            }
            Exception e = expectThrows(Exception.class, () -> query.actionGet(30, TimeUnit.SECONDS).close());
            assertNotNull(e.toString(), ExceptionsHelper.unwrap(e, TaskCancelledException.class));
            assertFalse("the snapshot's readers were freed while the query ran", freedWhileRunning);
        } finally {
            bans.release();
            for (ActionFuture<ListTasksResponse> cancel : cancels) {
                cancel.actionGet(30, TimeUnit.SECONDS);
            }
            clearRules();
        }
        assertNoSnapshotLeft();
    }

    /**
     * A shard that fails when the snapshot is taken is a failed shard of the query: partial results leave it out, and the query
     * fails otherwise.
     */
    public void testShardThatFailsWhenTheSnapshotIsTaken() {
        assertAcked(prepareCreate("other").setSettings(indexSettings(1, 0)).setMapping("v", "type=long"));
        prepareIndex("other").setSource("v", 0).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        ensureGreen("other");
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(
                    TransportOpenPointInTimeAction.OPEN_SHARD_READER_CONTEXT_NAME,
                    (handler, request, channel, task) -> {
                        if (List.of(((IndicesRequest) request).indices()).contains("other")) {
                            throw new IllegalStateException("failed on purpose");
                        }
                        handler.messageReceived(request, channel, task);
                    }
                );
        }
        String query = "FROM " + INDEX + ",other | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)";
        try {
            EsqlQueryRequest partial = syncEsqlQueryRequest(query).allowPartialResults(true);
            try (var response = run(partial)) {
                assertTrue(response.isPartial());
                assertThat(EsqlTestUtils.getValuesList(response).getFirst(), equalTo(List.of((long) DOCS, (long) DOCS)));
            }
            EsqlQueryRequest strict = syncEsqlQueryRequest(query).allowPartialResults(false);
            Exception e = expectThrows(Exception.class, () -> run(strict).close());
            // the point in time fails to open, with the shard's failure as its cause
            assertThat(ExceptionsHelper.stackTrace(e), containsString("failed on purpose"));
        } finally {
            clearRules();
        }
        assertNoSnapshotLeft();
    }

    /**
     * An index the query excludes isn't held: a shard of it that would fail when the snapshot is taken doesn't fail the query.
     */
    public void testExcludedIndexIsNotHeld() {
        assertAcked(prepareCreate("test-excluded").setSettings(indexSettings(1, 0)).setMapping("v", "type=long"));
        prepareIndex("test-excluded").setSource("v", 0).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        failOpeningReadersOf("test-excluded");
        try {
            EsqlQueryRequest request = syncEsqlQueryRequest(
                "FROM test*,-test-excluded | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"
            ).allowPartialResults(false);
            try (var response = run(request)) {
                assertThat(EsqlTestUtils.getValuesList(response).getFirst(), equalTo(List.of((long) DOCS, (long) DOCS)));
            }
        } finally {
            clearRules();
        }
        assertNoSnapshotLeft();
    }

    /**
     * An index the query excludes isn't resolved, so a read block on it doesn't fail the query.
     */
    public void testExcludedIndexWithAReadBlock() {
        assertAcked(prepareCreate("test-blocked").setSettings(indexSettings(1, 0)).setMapping("v", "type=long"));
        prepareIndex("test-blocked").setSource("v", 0).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        updateIndexSettings(Settings.builder().put(IndexMetadata.SETTING_BLOCKS_READ, true), "test-blocked");
        try {
            assertThat(
                values("FROM test*,-test-blocked | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"),
                equalTo(List.of((long) DOCS, (long) DOCS))
            );
        } finally {
            updateIndexSettings(Settings.builder().putNull(IndexMetadata.SETTING_BLOCKS_READ), "test-blocked");
        }
        assertNoSnapshotLeft();
    }

    /**
     * An index one relation excludes is still held for another relation that reads it.
     */
    public void testIndexExcludedByOneRelationOnly() {
        assertAcked(prepareCreate("test-excluded").setSettings(indexSettings(1, 0)).setMapping("v", "type=long"));
        prepareIndex("test-excluded").setSource("v", 0).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        assertThat(
            values("FROM test*,-test-excluded | WHERE v NOT IN (FROM test-excluded | KEEP v) | STATS c = COUNT(*)"),
            equalTo(List.of((long) DOCS - 1))
        );
        assertNoSnapshotLeft();
    }

    /**
     * An expression after an exclusion adds back what it excluded, as it does without a snapshot.
     */
    public void testIndexAddedBackAfterItsExclusion() {
        assertAcked(prepareCreate("test-excluded").setSettings(indexSettings(1, 0)).setMapping("v", "type=long"));
        prepareIndex("test-excluded").setSource("v", 0).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        assertThat(
            values("FROM test*,-test-excluded,test* | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"),
            equalTo(List.of((long) DOCS + 1, (long) DOCS + 1))
        );
        assertNoSnapshotLeft();
    }

    /**
     * An index one of two relations excludes isn't resolved, so a read block on it doesn't fail the query.
     */
    public void testExcludedIndexWithAReadBlockInOneOfTwoRelations() {
        assertAcked(prepareCreate("test-blocked").setSettings(indexSettings(1, 0)).setMapping("v", "type=long"));
        prepareIndex("test-blocked").setSource("v", 0).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        assertAcked(prepareCreate("other").setSettings(indexSettings(1, 0)).setMapping("v", "type=long"));
        prepareIndex("other").setSource("v", 0).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        updateIndexSettings(Settings.builder().put(IndexMetadata.SETTING_BLOCKS_READ, true), "test-blocked");
        try {
            assertThat(
                values("FROM test*,-test-blocked | WHERE v NOT IN (FROM other | KEEP v) | STATS c = COUNT(*)"),
                equalTo(List.of((long) DOCS - 1))
            );
        } finally {
            updateIndexSettings(Settings.builder().putNull(IndexMetadata.SETTING_BLOCKS_READ), "test-blocked");
        }
        assertNoSnapshotLeft();
    }

    /**
     * The snapshot of a slice-enabled index opens on the slices the query reads.
     */
    public void testSlices() {
        assertAcked(
            prepareCreate("tenants").setSettings(indexSettings(2, 0).put(IndexSettings.SLICE_ENABLED.getKey(), true))
                .setMapping("v", "type=long")
        );
        for (String slice : List.of("acme", "globex")) {
            for (int i = 0; i < 3; i++) {
                client().index(new IndexRequest("tenants").source("v", i).routing(slice).setRoutingFromSlice(true)).actionGet();
            }
        }
        indicesAdmin().prepareRefresh("tenants").get();
        String acme = "FROM tenants METADATA _slice | WHERE _slice == \"acme\"";
        assertThat(values(acme + " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"), equalTo(List.of(3L, 3L)));
        // one relation reads a slice and the other an index without slices
        assertThat(values("FROM " + INDEX + " | WHERE v IN (" + acme + " | KEEP v) | STATS c = COUNT(*)"), equalTo(List.of(3L)));
        assertNoSnapshotLeft();
    }

    /**
     * A missing index in {@code FROM} is resolved as it is without a snapshot.
     */
    public void testMissingIndex() {
        assertSameAsOneExecution(INDEX + ",missing");
    }

    /**
     * A closed index in {@code FROM} is resolved as it is without a snapshot.
     */
    public void testClosedIndex() {
        assertAcked(prepareCreate("test-closed").setSettings(indexSettings(1, 0)).setMapping("v", "type=long"));
        ensureGreen("test-closed");
        assertAcked(indicesAdmin().prepareClose("test-closed"));
        assertSameAsOneExecution(INDEX + ",test-closed");
    }

    /**
     * A shard that moves to another node between two executions isn't read at its latest version on its new copy. Its reader
     * has no searcher id, as no reader of a writable shard has, so only the old copy could read it. That copy is gone, so the
     * shard fails, and partial results leave it out of the second execution.
     */
    public void testShardThatMovesBetweenExecutions() {
        AtomicInteger requests = moveTheShardBeforeTheSecondExecution();
        try {
            EsqlQueryRequest request = syncEsqlQueryRequest(COUNT_TWICE).allowPartialResults(true);
            try (var response = run(request)) {
                assertTrue(response.isPartial());
                EsqlExecutionInfo.Cluster local = response.getExecutionInfo().getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
                assertThat(local.getFailedShards(), equalTo(1));
                // the second execution reads no row, neither the old ones nor the one written after the move
                assertThat(EsqlTestUtils.getValuesList(response).getFirst(), equalTo(Arrays.asList(0L, null)));
            }
        } finally {
            clearRules();
        }
        assertThat("no request to the new copy", requests.get(), equalTo(2));
        assertNoSnapshotLeft();
    }

    /**
     * The shard of {@link #testShardThatMovesBetweenExecutions} fails a query that doesn't allow partial results.
     */
    public void testShardThatMovesBetweenExecutionsFailsAQueryWithoutPartialResults() {
        AtomicInteger requests = moveTheShardBeforeTheSecondExecution();
        try {
            EsqlQueryRequest request = syncEsqlQueryRequest(COUNT_TWICE).allowPartialResults(false);
            Exception e = expectThrows(Exception.class, () -> run(request).close());
            // the node that held the shard no longer has its index
            assertNotNull(ExceptionsHelper.stackTrace(e), ExceptionsHelper.unwrap(e, NoShardAvailableActionException.class));
        } finally {
            clearRules();
        }
        assertThat("no request to the new copy", requests.get(), equalTo(2));
        assertNoSnapshotLeft();
    }

    /**
     * A {@code FORK} runs each branch as an execution of its own. The branches read one version, also when a write that updates,
     * deletes and adds rows becomes visible between two of them.
     */
    public void testForkReadsOneVersion() {
        assertForkReadsOneVersion(false);
    }

    /**
     * A {@code FORK} that fetches loads the columns of its rows after the merge, from the version the branches read.
     */
    public void testForkThatFetchesReadsOneVersion() {
        assertForkReadsOneVersion(true);
    }

    private void assertForkReadsOneVersion(boolean fetchPhase) {
        assumeTrue("the fetch_phase pragma needs a snapshot build", canUseQueryPragmas());
        createForkIndex();
        AtomicInteger executions = beforeSecondExecution(() -> {
            prepareIndex(FORKED).setId("18").setSource("v", 18, "p", "changed").get();
            client().prepareDelete(FORKED, "15").get();
            prepareIndex(FORKED).setId("99").setSource("v", 99, "p", "p-99").get();
            indicesAdmin().prepareRefresh(FORKED).get();
        });
        try {
            assertThat(forkRows("FROM " + FORKED + FORK_BRANCHES, fetchPhase, 1), equalTo(FORK_ROWS));
        } finally {
            clearRules();
        }
        assertThat("an execution per branch", executions.get(), equalTo(2));
        assertNoSnapshotLeft();
    }

    /**
     * A {@code FORK} takes one snapshot, whether or not it fetches. The fetch after a plain {@code TopN} takes none.
     */
    public void testAForkTakesASnapshot() {
        assumeTrue("the fetch_phase pragma needs a snapshot build", canUseQueryPragmas());
        createForkIndex();
        AtomicInteger opens = countPointInTimeOpens();
        try {
            List<List<Object>> topN = forkRows("FROM " + FORKED + " | SORT v DESC | LIMIT 2 | KEEP v, p", true, 2);
            assertThat(topN, equalTo(List.of(List.of(19L, "p-19"), List.of(18L, "p-18"))));
            assertThat(opens.get(), equalTo(0));
            assertThat(forkRows("FROM " + FORKED + FORK_BRANCHES, false, 2), equalTo(FORK_ROWS));
            assertThat("a reader of the snapshot for the only shard", opens.get(), equalTo(1));
            assertThat(forkRows("FROM " + FORKED + FORK_BRANCHES, true, 2), equalTo(FORK_ROWS));
            assertThat("another one for the second query", opens.get(), equalTo(2));
        } finally {
            clearRules();
        }
        assertNoSnapshotLeft();
    }

    /**
     * Each branch of a {@code FORK} filters its own range of {@code @timestamp}, which matches the shards of one index only.
     * The snapshot holds the shards of both, so each branch finds its rows.
     */
    public void testForkBranchesThatFilterOtherTimeRanges() {
        assumeTrue("the fetch_phase pragma needs a snapshot build", canUseQueryPragmas());
        for (String year : List.of("2020", "2024")) {
            String index = "events-" + year;
            assertAcked(prepareCreate(index).setSettings(indexSettings(1, 0)).setMapping("@timestamp", "type=date", "p", "type=keyword"));
            List<IndexRequestBuilder> docs = new ArrayList<>();
            for (int day = 1; day <= 5; day++) {
                docs.add(prepareIndex(index).setSource("@timestamp", year + "-01-0" + day, "p", year + "-" + day));
            }
            indexRandom(true, docs);
        }
        ensureGreen("events-*");
        String query = "FROM events-*"
            + " | FORK (WHERE @timestamp < \"2021-01-01\" | SORT @timestamp DESC | LIMIT 2)"
            + " (WHERE @timestamp >= \"2023-01-01\" | SORT @timestamp DESC | LIMIT 2)"
            + " | SORT @timestamp DESC | LIMIT 4 | KEEP p, _fork";
        List<List<Object>> expected = List.of(
            List.of("2024-5", "fork2"),
            List.of("2024-4", "fork2"),
            List.of("2020-5", "fork1"),
            List.of("2020-4", "fork1")
        );
        AtomicInteger opens = countPointInTimeOpens();
        try {
            assertThat(forkRows(query, false, 2), equalTo(expected));
            assertThat(forkRows(query, true, 2), equalTo(expected));
        } finally {
            clearRules();
        }
        assertThat("each query opens a reader of its snapshot for the shard of each index", opens.get(), equalTo(4));
        assertNoSnapshotLeft();
    }

    /**
     * One shard without replica, with documents whose id is their {@code v}.
     */
    private void createForkIndex() {
        assertAcked(prepareCreate(FORKED).setSettings(indexSettings(1, 0)).setMapping("v", "type=long", "p", "type=keyword"));
        List<IndexRequestBuilder> docs = new ArrayList<>();
        for (int i = 0; i < DOCS; i++) {
            docs.add(prepareIndex(FORKED).setId(Integer.toString(i)).setSource("v", i, "p", "p-" + i));
        }
        indexRandom(true, docs);
        ensureGreen(FORKED);
    }

    /**
     * Runs {@code query} with or without the fetch phase, running at most {@code branchParallelDegree} branches at a time.
     */
    private List<List<Object>> forkRows(String query, boolean fetchPhase, int branchParallelDegree) {
        Settings pragmas = Settings.builder()
            .put(QueryPragmas.FETCH_PHASE.getKey(), fetchPhase)
            .put(QueryPragmas.BRANCH_PARALLEL_DEGREE.getKey(), branchParallelDegree)
            .build();
        try (var response = run(syncEsqlQueryRequest(query).pragmas(new QueryPragmas(pragmas)))) {
            return EsqlTestUtils.getValuesList(response);
        }
    }

    /**
     * Moves the shard of {@link #INDEX} to another node, waits until its old copy is gone, and writes a row, all before the second
     * execution's data node request reaches the node that held the shard.
     */
    private AtomicInteger moveTheShardBeforeTheSecondExecution() {
        internalCluster().ensureAtLeastNumDataNodes(2);
        String holder = nodeHolding(INDEX);
        AtomicInteger requests = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                    if (requests.incrementAndGet() == 2) {
                        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", holder), INDEX);
                        ensureGreen(INDEX);
                        assertBusy(() -> assertThat(nodeHolding(INDEX), not(equalTo(holder))));
                        // the old copy, and the reader it held, are gone
                        IndicesService indices = internalCluster().getInstance(IndicesService.class, holder);
                        assertBusy(() -> assertFalse(indices.hasIndex(resolveIndex(INDEX))));
                        prepareIndex(INDEX).setSource("v", DOCS).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
                    }
                    handler.messageReceived(request, channel, task);
                });
        }
        return requests;
    }

    /**
     * Holds the second execution's data node request for {@code delay}, then hands it on, without blocking a thread meanwhile.
     */
    private AtomicInteger holdSecondExecution(TimeValue delay) {
        AtomicInteger requests = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService transportService = MockTransportService.getInstance(node);
            ThreadPool threadPool = transportService.getThreadPool();
            transportService.addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                if (requests.incrementAndGet() != 2) {
                    handler.messageReceived(request, channel, task);
                    return;
                }
                // on the executor that handles the request without the hold
                threadPool.schedule(new AbstractRunnable() {
                    @Override
                    protected void doRun() throws Exception {
                        handler.messageReceived(request, channel, task);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        channel.sendResponse(e);
                    }
                }, delay, threadPool.executor(ThreadPool.Names.SEARCH));
            });
        }
        return requests;
    }

    /**
     * Counts the requests that renew readers on a node, one per node and renewal.
     */
    private AtomicInteger countRenewals() {
        AtomicInteger renewals = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(SearchTransportService.RENEW_CONTEXTS_ACTION_NAME, (handler, request, channel, task) -> {
                    renewals.incrementAndGet();
                    handler.messageReceived(request, channel, task);
                });
        }
        return renewals;
    }

    private String nodeHolding(String index) {
        var state = clusterService().state();
        return state.nodes().get(state.routingTable().index(index).shard(0).primaryShard().currentNodeId()).getName();
    }

    /**
     * Runs a query that reads {@code from} twice and one that reads it once, and checks they succeed or fail alike.
     */
    private void assertSameAsOneExecution(String from) {
        String once = "FROM " + from + " | STATS c = COUNT(*)";
        String twice = "FROM " + from + " | INLINE STATS c = COUNT(*) | STATS c = MAX(c)";
        Exception onceFailure = null;
        List<Object> onceValues = null;
        try {
            onceValues = values(once);
        } catch (Exception e) {
            onceFailure = e;
        }
        if (onceFailure == null) {
            assertThat(values(twice), equalTo(onceValues));
        } else {
            Exception twiceFailure = expectThrows(Exception.class, () -> values(twice));
            assertThat(twiceFailure.getClass(), equalTo(onceFailure.getClass()));
        }
        assertNoSnapshotLeft();
    }

    private void failOpeningReadersOf(String index) {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(
                    TransportOpenPointInTimeAction.OPEN_SHARD_READER_CONTEXT_NAME,
                    (handler, request, channel, task) -> {
                        if (List.of(((IndicesRequest) request).indices()).contains(index)) {
                            throw new IllegalStateException("failed on purpose");
                        }
                        handler.messageReceived(request, channel, task);
                    }
                );
        }
    }

    private List<Object> values(String query) {
        try (var response = run(query)) {
            return EsqlTestUtils.getValuesList(response).getFirst();
        }
    }

    /**
     * Writes a row and refreshes before the second execution reads, so only a read of the latest version sees it.
     */
    private AtomicInteger writeBeforeSecondExecution() {
        return beforeSecondExecution(() -> {
            prepareIndex(INDEX).setSource("v", DOCS).get();
            indicesAdmin().prepareRefresh(INDEX).get();
        });
    }

    /**
     * Runs {@code write} before the second execution reads, and checks that every execution reads the snapshot.
     */
    private AtomicInteger beforeSecondExecution(Runnable write) {
        AtomicInteger requests = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                    if (requests.incrementAndGet() == 2) {
                        write.run();
                    }
                    assertTrue(
                        "reads the snapshot",
                        ((DataNodeRequest) request).shards().stream().allMatch(shard -> shard.readerId() != null)
                    );
                    handler.messageReceived(request, channel, task);
                });
        }
        return requests;
    }

    private AtomicInteger countPointInTimeOpens() {
        AtomicInteger opens = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(
                    TransportOpenPointInTimeAction.OPEN_SHARD_READER_CONTEXT_NAME,
                    (handler, request, channel, task) -> {
                        opens.incrementAndGet();
                        handler.messageReceived(request, channel, task);
                    }
                );
        }
        return opens;
    }

    private void clearRules() {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
    }

    /**
     * Cancels the ES|QL queries that run. The cancels answer once the data nodes took their bans, so they aren't waited for.
     */
    private List<ActionFuture<ListTasksResponse>> cancelWithoutWaitingForTheBans() {
        List<ActionFuture<ListTasksResponse>> cancels = new ArrayList<>();
        for (TaskInfo task : clusterAdmin().prepareListTasks().setActions(EsqlQueryAction.NAME).get().getTasks()) {
            CancelTasksRequest request = new CancelTasksRequest().setTargetTaskId(task.taskId()).setReason("test cancel");
            request.setWaitForCompletion(false);
            cancels.add(clusterAdmin().execute(TransportCancelTasksAction.TYPE, request));
        }
        return cancels;
    }

    /**
     * Holds the bans of every cancel on every node, so the data nodes don't know about a cancel until {@link HeldRequests#release}.
     */
    private HeldRequests holdBans() {
        return holdRequests(TaskCancellationService.BAN_PARENT_ACTION_NAME);
    }

    private HeldRequests holdRequests(String action) {
        HeldRequests held = new HeldRequests();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(
                    action,
                    (handler, request, channel, task) -> held.handle(() -> handler.messageReceived(request, channel, task))
                );
        }
        return held;
    }

    /**
     * The requests of an action, held until released. Later ones pass once released.
     */
    private static final class HeldRequests {
        private final List<CheckedRunnable<Exception>> held = new ArrayList<>();
        private boolean released;

        void handle(CheckedRunnable<Exception> request) throws Exception {
            synchronized (this) {
                if (released == false) {
                    held.add(request);
                    return;
                }
            }
            request.run();
        }

        synchronized int count() {
            return held.size();
        }

        void release() throws Exception {
            List<CheckedRunnable<Exception>> requests;
            synchronized (this) {
                released = true;
                requests = new ArrayList<>(held);
                held.clear();
            }
            for (CheckedRunnable<Exception> request : requests) {
                request.run();
            }
        }
    }

    private int activeContexts() {
        int contexts = 0;
        for (SearchService searchService : internalCluster().getInstances(SearchService.class)) {
            contexts += searchService.getActiveContexts();
        }
        return contexts;
    }

    private void assertNoSnapshotLeft() {
        try {
            assertBusy(() -> assertThat("the snapshot was freed", activeContexts(), equalTo(0)), 10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
