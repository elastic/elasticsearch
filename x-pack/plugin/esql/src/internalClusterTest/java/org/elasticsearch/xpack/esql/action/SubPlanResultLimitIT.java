/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.matchesPattern;

/**
 * The result of a sub-plan ({@code IN} subquery, {@code INLINE STATS}, PromQL vector match, {@code JOIN} on a subquery) becomes a
 * local relation of the main plan, capped by {@code esql.intermediate_local_relation_max_size}. An oversized result must fail as soon
 * as the pages collected on the coordinator pass the cap, not after the sub-plan has read its whole input.
 */
public class SubPlanResultLimitIT extends AbstractPausableIntegTestCase {
    /**
     * Only the collected size varies: it is the size of the first page, which depends on the random page size and data.
     */
    private static final String TOO_LARGE_AT_1B = "sub-plan execution results too large \\[at least [\\d.]+[kmg]?b\\] > 1b, "
        + "the limit set by \\[esql\\.intermediate_local_relation_max_size\\]";

    @Before
    public void resetPausePermits() {
        scriptPermits.drainPermits();
        scriptWaits.drainPermits();
    }

    @After
    public void resetLimit() {
        updateClusterSettings(Settings.builder().putNull(PlannerSettings.INTERMEDIATE_LOCAL_RELATION_MAX_SIZE.getKey()));
    }

    /**
     * The subquery reads the pausable {@code pause_me} field, so every document needs a permit. The test releases only enough
     * permits for the first page, with a cap smaller than one page. The query must then fail and cancel while the rest of the
     * index is still unread. Without the early check it would block until every document had been read.
     */
    public void testOversizedInSubqueryFailsBeforeReadingAllInput() throws Exception {
        setLimitBelowOnePage();
        String query = """
            FROM test
            | WHERE foo IN (FROM test | WHERE pause_me IS NOT NULL | KEEP foo)
            """;
        var pragmas = new QueryPragmas(Settings.builder().put("data_partitioning", "shard").put("page_size", pageSize()).build());
        ActionFuture<EsqlQueryResponse> future = client().execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query).pragmas(pragmas));
        try {
            scriptPermits.release(pageSize());
            assertBusy(() -> {
                if (future.isDone()) {
                    // the driver checks for cancellation between pages (Driver.runSingleLoopIteration).
                    // If the cancel arrives after page 1 is sent and before the script runs for page 2, the driver stops without
                    // ever blocking. The query then completes almost immediately, and the future is completed.
                    return;
                }
                List<TaskInfo> tasks = client().admin().cluster().prepareListTasks().setActions(EsqlQueryAction.NAME).get().getTasks();
                assertTrue("expected the query task to be cancelled on failure: " + tasks, tasks.stream().anyMatch(TaskInfo::cancelled));
            }, 30, TimeUnit.SECONDS);
            assertThat(scriptWaits.availablePermits(), lessThan(numberOfDocs()));
        } finally {
            scriptPermits.release(numberOfDocs() * 10);
        }
        Throwable cause = ExceptionsHelper.unwrapCause(expectThrows(Exception.class, () -> future.actionGet(60, TimeUnit.SECONDS)));
        assertThat(cause, instanceOf(IllegalArgumentException.class));
        assertThat(cause.getMessage(), matchesPattern(TOO_LARGE_AT_1B));
    }

    /**
     * {@code INLINE STATS} ends in an aggregation, which reads its whole input before it emits a page, so the early check
     * only saves collecting the rest of the result. The message tells it apart from the check on the complete result.
     */
    public void testOversizedInlineStatsFailsWhileCollecting() {
        setLimitBelowOnePage();
        assertFailsWhileCollecting("FROM test | INLINE STATS c = COUNT(*) BY foo");
    }

    /**
     * {@code FORK} inside the subquery puts a {@code MergeExec} in the sub-plan, so it runs through {@code SubPlansExecutor}
     * instead of the single producer path.
     */
    public void testOversizedInSubqueryWithForkFailsWhileCollecting() {
        setLimitBelowOnePage();
        assertFailsWhileCollecting("""
            FROM test
            | WHERE foo IN (FROM test | FORK (EVAL x = 1) (EVAL x = 2) | KEEP foo)
            """);
    }

    /**
     * Like {@link #testOversizedInSubqueryWithForkFailsWhileCollecting}, with the {@code MergeExec} coming from a
     * {@code UNION ALL} of subqueries.
     */
    public void testOversizedInSubqueryWithUnionAllFailsWhileCollecting() {
        setLimitBelowOnePage();
        assertFailsWhileCollecting("""
            FROM test
            | WHERE foo IN (
                FROM (FROM test | WHERE foo % 2 == 0 | KEEP foo), (FROM test | WHERE foo % 2 == 1 | KEEP foo)
                | KEEP foo
              )
            """);
    }

    /**
     * A PromQL vector match with {@code on} is planned as a {@code HashJoin}, whose build side runs as a sub-plan.
     */
    public void testOversizedPromqlJoinBuildSideFailsWhileCollecting() {
        assumeTrue("requires PromQL vector matching", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        assertAcked(
            indicesAdmin().prepareCreate("metrics")
                .setSettings(Settings.builder().put("index.mode", "time_series").putList("index.routing_path", List.of("host")))
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "cpu",
                    "type=long,time_series_metric=gauge"
                )
        );
        String timestamp = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(System.currentTimeMillis());
        assertNoFailures(
            client().prepareBulk()
                .add(prepareIndex("metrics").setSource("@timestamp", timestamp, "host", "a", "cpu", 10))
                .add(prepareIndex("metrics").setSource("@timestamp", timestamp, "host", "b", "cpu", 20))
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .get()
        );
        setLimitBelowOnePage();
        assertFailsWhileCollecting("PROMQL index=metrics step=1m ratio=(sum by (host) (cpu) / on (host) sum by (host) (cpu))");
    }

    /**
     * The subquery of a {@code JOIN} runs as a sub-plan too, and its result becomes the build side of a hash join.
     */
    public void testOversizedJoinSubqueryFailsWhileCollecting() {
        assumeTrue("requires JOIN on a subquery", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        setLimitBelowOnePage();
        assertFailsWhileCollecting("FROM test | KEEP foo | LEFT OUTER JOIN (FROM test | EVAL bar = foo | KEEP foo, bar) ON foo");
    }

    public void testJoinSubqueryWithTextColumnsFitsWithinLimit() throws IOException {
        assumeTrue("requires JOIN on a subquery", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        XContentBuilder lookupMapping = JsonXContent.contentBuilder().startObject().startObject("properties");
        lookupMapping.startObject("k").field("type", "keyword").endObject();
        for (int f = 0; f < 6; f++) {
            lookupMapping.startObject("t" + f)
                .field("type", "text")
                .startObject("fields")
                .startObject("keyword")
                .field("type", "keyword")
                .endObject()
                .endObject()
                .endObject();
        }
        lookupMapping.endObject().endObject();
        assertAcked(indicesAdmin().prepareCreate("text_lookup").setSettings(indexSettings(1, 0)).setMapping(lookupMapping));
        assertAcked(indicesAdmin().prepareCreate("text_left").setSettings(indexSettings(1, 0)).setMapping("k", "type=keyword"));

        int docs = 5_000;
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < docs; i++) {
            String val = String.format(Locale.ROOT, "val %05d rep 0", i);
            bulk.add(
                prepareIndex("text_lookup").setId(Integer.toString(i))
                    .setSource("k", "key_" + i, "t0", val, "t1", val, "t2", val, "t3", val, "t4", val, "t5", val)
            );
            if (bulk.numberOfActions() >= 1_000) {
                assertNoFailures(bulk.get());
                bulk = client().prepareBulk();
            }
        }
        if (bulk.numberOfActions() > 0) {
            assertNoFailures(bulk.get());
        }
        client().prepareIndex("text_left").setId("0").setSource("k", "key_0").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        indicesAdmin().prepareRefresh("text_lookup").get();

        // Execute on the node holding the lookup shard so LocalExchange passes unserialized pages directly to BoundedPageCollector.
        ClusterState state = client().admin().cluster().prepareState(DEFAULT_REQUEST_TIMEOUT).get().getState();
        String shardNodeId = state.routingTable().index("text_lookup").shard(0).primaryShard().currentNodeId();
        Client localClient = internalCluster().client(state.nodes().get(shardNodeId).getName());

        updateClusterSettings(Settings.builder().put(PlannerSettings.INTERMEDIATE_LOCAL_RELATION_MAX_SIZE.getKey(), "3mb"));

        record SubqueryCase(String subquery, int expectedColumns) {}
        List<SubqueryCase> cases = List.of(
            new SubqueryCase("FROM text_lookup | KEEP k, t0, t1, t2, t3", 5),
            new SubqueryCase("FROM text_lookup | KEEP k, t0, t1, t2, t0.keyword, t1.keyword, t2.keyword", 7),
            new SubqueryCase(
                "FROM text_lookup | KEEP k, t0, t1, t2, t3, t4, t5, t0.keyword, t1.keyword, t2.keyword, t3.keyword, t4.keyword, t5.keyword",
                13
            )
        );
        for (SubqueryCase testCase : cases) {
            String query = "FROM text_left | LEFT OUTER JOIN (" + testCase.subquery() + ") ON k";
            try (
                EsqlQueryResponse response = localClient.execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query))
                    .actionGet(60, TimeUnit.SECONDS)
            ) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(testCase.subquery(), rows, hasSize(1));
                List<Object> row = rows.getFirst();
                assertThat(testCase.subquery(), row, hasSize(testCase.expectedColumns()));
                assertThat(testCase.subquery(), row.getFirst(), equalTo("key_0"));
                assertThat(testCase.subquery(), row.subList(1, row.size()), everyItem(equalTo("val 00000 rep 0")));
            }
        }
    }

    public void testLimitDoesNotApplyToMainPlan() {
        setLimitBelowOnePage();
        try (EsqlQueryResponse response = run("FROM test | KEEP foo | LIMIT 10000")) {
            assertThat(getValuesList(response), hasSize(numberOfDocs()));
        }
    }

    /**
     * A main plan with {@code FORK} runs through {@code SubPlansExecutor} too, which must not apply the cap to it.
     */
    public void testLimitDoesNotApplyToMainPlanWithFork() {
        setLimitBelowOnePage();
        try (EsqlQueryResponse response = run("FROM test | FORK (EVAL x = 1) (EVAL x = 2) | KEEP foo, x | LIMIT 10000")) {
            assertThat(getValuesList(response), hasSize(2 * numberOfDocs()));
        }
    }

    private void setLimitBelowOnePage() {
        updateClusterSettings(Settings.builder().put(PlannerSettings.INTERMEDIATE_LOCAL_RELATION_MAX_SIZE.getKey(), "1b"));
    }

    private void assertFailsWhileCollecting(String query) {
        Throwable cause = ExceptionsHelper.unwrapCause(expectThrows(Exception.class, () -> run(query).close()));
        assertThat(cause, instanceOf(IllegalArgumentException.class));
        assertThat(cause.getMessage(), matchesPattern(TOO_LARGE_AT_1B));
    }
}
