/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * A query that reads its indices in more than one execution reads them through one snapshot: a write that becomes visible between
 * two of its executions is seen by neither.
 */
public class QuerySnapshotExecutionsIT extends AbstractEsqlIntegTestCase {
    private static final String INDEX = "test";
    private static final int DOCS = 20;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    /**
     * One shard without replica, so each execution of a query sends one data node request.
     */
    @Before
    public void createIndex() {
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

    private List<Object> values(String query) {
        try (var response = run(query)) {
            return EsqlTestUtils.getValuesList(response).getFirst();
        }
    }

    /**
     * Writes a row and refreshes before the second execution reads, so only a read of the latest version sees it.
     */
    private AtomicInteger writeBeforeSecondExecution() {
        AtomicInteger requests = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                    if (requests.incrementAndGet() == 2) {
                        prepareIndex(INDEX).setSource("v", DOCS).get();
                        indicesAdmin().prepareRefresh(INDEX).get();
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

    private void assertNoSnapshotLeft() {
        try {
            assertBusy(() -> {
                int contexts = 0;
                for (SearchService searchService : internalCluster().getInstances(SearchService.class)) {
                    contexts += searchService.getActiveContexts();
                }
                assertThat("the snapshot was freed", contexts, equalTo(0));
            }, 10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
