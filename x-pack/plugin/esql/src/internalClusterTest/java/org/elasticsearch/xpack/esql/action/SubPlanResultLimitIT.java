/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.junit.After;
import org.junit.Before;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.matchesPattern;
import static org.hamcrest.Matchers.startsWith;

/**
 * The result of a sub-plan ({@code IN} subquery, {@code INLINE STATS}, PromQL vector match, {@code JOIN} on a subquery) becomes a
 * local relation of the main plan, capped by {@code esql.intermediate_local_relation_max_size}. An oversized result must fail as soon
 * as the pages collected on the coordinator pass the cap, not after the sub-plan has read its whole input.
 */
public class SubPlanResultLimitIT extends AbstractPausableIntegTestCase {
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
        assertLimitExceeded(cause, "2:9", "foo IN (FROM test | WHERE pause_me");
    }

    /**
     * {@code INLINE STATS} ends in an aggregation, which reads its whole input before it emits a page, so the early check
     * only saves collecting the rest of the result. The message tells it apart from the check on the complete result.
     */
    public void testOversizedInlineStatsFailsWhileCollecting() {
        setLimitBelowOnePage();
        assertFailsWhileCollecting("FROM test | INLINE STATS c = COUNT(*) BY foo", "1:13", "INLINE STATS c = COUNT(*) BY foo");
    }

    /**
     * When the sub-plan comes from a view, the message names the view, and the location and text come from the view's query
     * rather than from the query that reads the view.
     */
    public void testOversizedInlineStatsInViewFailsWhileCollecting() {
        assertAcked(
            client().execute(
                PutViewAction.INSTANCE,
                new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new View("inline_stats_view", """
                    FROM test
                    | INLINE STATS c = COUNT(*) BY foo"""))
            )
        );
        try {
            setLimitBelowOnePage();
            assertFailsWhileCollecting("FROM inline_stats_view", "2:3 (in view [inline_stats_view])", "INLINE STATS c = COUNT(*) BY foo");
        } finally {
            assertAcked(
                client().execute(
                    DeleteViewAction.INSTANCE,
                    new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new String[] { "inline_stats_view" })
                )
            );
        }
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
            """, "2:9", "foo IN (FROM test | FORK");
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
            """, "2:9", "foo IN (");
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
        assertFailsWhileCollecting(
            "PROMQL index=metrics step=1m ratio=(sum by (host) (cpu) / on (host) (sum by (host) (cpu) + on (host) sum by (host) (cpu)))",
            "1:70",
            "sum by (host) (cpu) + on (host) sum by (host) (cpu)"
        );
    }

    /**
     * The subquery of a {@code JOIN} runs as a sub-plan too, and its result becomes the build side of a hash join.
     */
    public void testOversizedJoinSubqueryFailsWhileCollecting() {
        assumeTrue("requires JOIN on a subquery", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        setLimitBelowOnePage();
        assertFailsWhileCollecting(
            "FROM test | KEEP foo | LEFT OUTER JOIN (FROM test | EVAL bar = foo | KEEP foo, bar) ON foo",
            "1:24",
            "LEFT OUTER JOIN"
        );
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

    private void assertFailsWhileCollecting(String query, String location, String operation) {
        Throwable cause = ExceptionsHelper.unwrapCause(expectThrows(Exception.class, () -> run(query).close()));
        assertLimitExceeded(cause, location, operation);
    }

    private static void assertLimitExceeded(Throwable cause, String location, String operation) {
        assertThat(cause, instanceOf(IllegalArgumentException.class));
        assertThat(cause.getMessage(), startsWith("line " + location + ": The intermediate results for [" + operation));
        assertThat(
            cause.getMessage(),
            matchesPattern(
                "(?s).*\\] do not fit in memory\\. They require at least \\[[\\d.]+[kmg]?b\\], "
                    + "but \\[esql\\.intermediate_local_relation_max_size\\] limits them to \\[1b\\]\\."
            )
        );
    }
}
