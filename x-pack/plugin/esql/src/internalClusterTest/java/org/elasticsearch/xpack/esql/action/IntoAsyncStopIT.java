/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.async.AsyncStopRequest;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.asyncEsqlQueryRequest;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;

/**
 * Stopping an async query while it writes. The destination keeps the rows that were written by then and gets no more, and the
 * response is the statistics of those rows, flagged as partial. Reads are paused by the {@code pause_me} runtime field of the base
 * class, one permit for each document, so the test decides how many rows reach the destination before it stops the query.
 */
public class IntoAsyncStopIT extends AbstractPausableIntegTestCase {

    private static final String DESTINATION = "dest-into";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(EsqlAsyncActionIT.LocalStateEsqlAsync.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            // The setting is rejected while the feature flag is off, which would fail the cluster before the tests can be skipped.
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        return settings.build();
    }

    @Before
    public void requireInto() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    /**
     * The rows of an aggregation are written by the coordinator, once the rows are read. A stop cuts the reads short, and the
     * aggregation of what was read by then is what a stopped query returns, but it is not what the query was asked to store.
     */
    public void testStopDoesNotWriteAnAggregationOfTheRowsReadSoFar() throws Exception {
        createDestination("c");
        scriptPermits.drainPermits();
        scriptPermits.release(pageSize());
        String asyncId = start("FROM test | STATS c = COUNT(pause_me) | INTO " + DESTINATION);
        try {
            assertBusy(() -> assertThat("the first rows are read", scriptPermits.availablePermits(), equalTo(0)));
            try (EsqlQueryResponse stopped = stop(asyncId)) {
                assertThat(stopped.isRunning(), is(false));
                assertThat("a stopped write is a partial result", stopped.isPartial(), is(true));
                assertThat(stats(stopped), equalTo(Arrays.asList(0L, 0L, 0L, 0L, 0L, null)));
            }
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        assertBusy(() -> assertThat(tasks(EsqlQueryAction.NAME), empty()));
        refresh(DESTINATION);
        assertThat("nothing is written", count(), equalTo(0L));
    }

    /**
     * Rows that are not aggregated are written by the nodes that read them. A stop reaches those nodes without closing the exchange
     * that their statistics come back through: they send nothing more, and report what they wrote.
     */
    public void testStopWritesNothingFurtherAndReportsWhatWasWritten() throws Exception {
        createDestination("foo", "pause_me");
        scriptPermits.drainPermits();
        // The rows of one page get through, so that they reach the destination before the stop.
        scriptPermits.release(pageSize());
        String asyncId = start("FROM test | KEEP foo, pause_me | INTO " + DESTINATION);
        try {
            assertBusy(() -> {
                refresh(DESTINATION);
                assertThat("the first page is written while the read is paused", count(), equalTo((long) pageSize()));
            });
            try (EsqlQueryResponse stopped = stop(asyncId)) {
                assertThat(stopped.isRunning(), is(false));
                assertThat("a stopped write is a partial result", stopped.isPartial(), is(true));
                assertThat(stats(stopped), equalTo(Arrays.asList((long) pageSize(), (long) pageSize(), 0L, 0L, 0L, null)));
            }
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        assertBusy(() -> assertThat(tasks(EsqlQueryAction.NAME), empty()));
        assertThat(tasks("indices:data/write/bulk*"), empty());
        refresh(DESTINATION);
        assertThat("nothing landed after the stop", count(), equalTo((long) pageSize()));
    }

    /** A stop that is asked for again while the first one waits must not close the exchange that the statistics come through. */
    public void testStoppingAgainReportsTheSame() throws Exception {
        createDestination("foo", "pause_me");
        scriptPermits.drainPermits();
        scriptPermits.release(pageSize());
        String asyncId = start("FROM test | KEEP foo, pause_me | INTO " + DESTINATION);
        try {
            assertBusy(() -> {
                refresh(DESTINATION);
                assertThat("the first page is written while the read is paused", count(), equalTo((long) pageSize()));
            });
            var first = client().execute(EsqlAsyncStopAction.INSTANCE, new AsyncStopRequest(asyncId));
            assertBusy(() -> assertTrue("the stop has taken effect", stoppedQueryIsPartial()));
            int stopTasks = tasks(EsqlAsyncStopAction.NAME).size();
            var second = client().execute(EsqlAsyncStopAction.INSTANCE, new AsyncStopRequest(asyncId));
            // The second stop finds no writer left to stop. If it took that for a query without one, it would close the exchange
            // that the statistics come through. Let it get there before the reads go on.
            assertBusy(() -> assertThat(tasks(EsqlAsyncStopAction.NAME).size(), greaterThan(stopTasks)));
            scriptPermits.release(numberOfDocs());
            for (var stop : List.of(first, second)) {
                try (EsqlQueryResponse stopped = stop.actionGet(60, TimeUnit.SECONDS)) {
                    assertThat(stopped.isPartial(), is(true));
                    assertThat(stats(stopped), equalTo(Arrays.asList((long) pageSize(), (long) pageSize(), 0L, 0L, 0L, null)));
                }
            }
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        refresh(DESTINATION);
        assertThat(count(), equalTo((long) pageSize()));
    }

    /**
     * Not every node is asked for its rows at once. The ones that are not asked yet when the query is stopped must not be asked
     * afterwards: their writers were not there to be stopped, and would write all their rows.
     */
    public void testStopDoesNotStartTheWritesOfOtherNodes() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        String source = "test-two-nodes";
        XContentBuilder mapping = JsonXContent.contentBuilder().startObject();
        mapping.startObject("runtime").startObject("pause_me").field("type", "long");
        mapping.startObject("script").field("source", "").field("lang", "pause").endObject().endObject().endObject();
        assertAcked(
            indicesAdmin().prepareCreate(source)
                .setSettings(indexSettings(2, 0).put("index.routing.allocation.total_shards_per_node", 1))
                .setMapping(mapping.endObject())
        );
        // Enough rows for either shard to hold more than a page of them
        int docs = 20 * pageSize();
        var bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < docs; i++) {
            bulk.add(prepareIndex(source).setId(Integer.toString(i)).setSource("foo", i));
        }
        assertFalse(bulk.get().hasFailures());
        createDestination("foo", "pause_me");

        scriptPermits.drainPermits();
        scriptPermits.release(pageSize());
        QueryPragmas pragmas = new QueryPragmas(
            Settings.builder()
                .put("data_partitioning", "shard")
                .put("page_size", pageSize())
                .put("max_concurrent_nodes_per_cluster", 1)
                .build()
        );
        var request = asyncEsqlQueryRequest("FROM " + source + " | KEEP foo, pause_me | INTO " + DESTINATION).pragmas(pragmas)
            .waitForCompletionTimeout(TimeValue.timeValueNanos(1))
            .keepOnCompletion(false);
        String asyncId;
        try (EsqlQueryResponse initial = client().execute(EsqlQueryAction.INSTANCE, request).actionGet(60, TimeUnit.SECONDS)) {
            assertThat(initial.isRunning(), is(true));
            asyncId = initial.asyncExecutionId().get();
        }
        try {
            assertBusy(() -> {
                refresh(DESTINATION);
                assertThat("the first page of the first node is written", count(), equalTo((long) pageSize()));
            });
            var stop = client().execute(EsqlAsyncStopAction.INSTANCE, new AsyncStopRequest(asyncId));
            assertBusy(() -> assertTrue("the stop has taken effect", stoppedQueryIsPartial()));
            scriptPermits.release(docs);
            try (EsqlQueryResponse stopped = stop.actionGet(60, TimeUnit.SECONDS)) {
                assertThat(stopped.isPartial(), is(true));
                assertThat(stats(stopped), equalTo(Arrays.asList((long) pageSize(), (long) pageSize(), 0L, 0L, 0L, null)));
            }
        } finally {
            scriptPermits.release(docs);
        }
        assertBusy(() -> assertThat(tasks(EsqlQueryAction.NAME), empty()));
        refresh(DESTINATION);
        assertThat("the second node wrote nothing", count(), equalTo((long) pageSize()));
    }

    private void createDestination(String... longFields) {
        List<String> mapping = new ArrayList<>();
        for (String field : longFields) {
            mapping.add(field);
            mapping.add("type=long");
        }
        assertAcked(indicesAdmin().prepareCreate(DESTINATION).setSettings(indexSettings(1, 0)).setMapping(mapping.toArray(String[]::new)));
    }

    /** Starts {@code query} as an async query that is still running when this returns, and returns its id. */
    private String start(String query) {
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put("data_partitioning", "shard").put("page_size", pageSize()).build());
        var request = asyncEsqlQueryRequest(query).pragmas(pragmas)
            .waitForCompletionTimeout(TimeValue.timeValueNanos(1))
            .keepOnCompletion(false);
        try (EsqlQueryResponse initial = client().execute(EsqlQueryAction.INSTANCE, request).actionGet(60, TimeUnit.SECONDS)) {
            assertThat(initial.isRunning(), is(true));
            return initial.asyncExecutionId().get();
        }
    }

    /**
     * Stops the query and returns its response. The reads are paused, and are let go once the stop has taken effect, which is when
     * the query is marked as partial, for the query to wind down.
     */
    private EsqlQueryResponse stop(String asyncId) throws Exception {
        var stop = client().execute(EsqlAsyncStopAction.INSTANCE, new AsyncStopRequest(asyncId));
        assertBusy(() -> assertTrue("the stop has taken effect", stoppedQueryIsPartial()));
        scriptPermits.release(numberOfDocs());
        return stop.actionGet(60, TimeUnit.SECONDS);
    }

    private boolean stoppedQueryIsPartial() {
        for (TransportService transportService : internalCluster().getInstances(TransportService.class)) {
            for (CancellableTask task : transportService.getTaskManager().getCancellableTasks().values()) {
                if (task instanceof EsqlQueryTask query && query.executionInfo() != null && query.executionInfo().isPartial()) {
                    return true;
                }
            }
        }
        return false;
    }

    private static List<Object> stats(EsqlQueryResponse response) {
        List<String> columns = new ArrayList<>();
        for (ColumnInfoImpl column : response.columns()) {
            columns.add(column.name());
        }
        assertThat(columns, equalTo(List.of("total", "created", "updated", "version_conflicts", "failures", "failure_details")));
        return getValuesList(response).get(0);
    }

    private long count() {
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM " + DESTINATION + " | STATS c = COUNT(*)"))) {
            return (long) getValuesList(response).get(0).get(0);
        }
    }

    private List<TaskInfo> tasks(String action) {
        return client().admin().cluster().prepareListTasks().setActions(action).setDetailed(true).get().getTasks();
    }
}
