/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.lucene.util.Constants;
import org.elasticsearch.Build;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.action.AbstractExternalDataSourceIT;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.action.StreamQueryTestUtils;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.http.HttpDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.asyncEsqlQueryRequest;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;

/**
 * The cap on the CPU time of one query over an external source, {@code esql.external.max_query_cpu_time}: a query that exceeds it
 * fails with an error that names the setting, is reported once as cancelled, with the reason {@code quota_terminated}, and is not
 * billed.
 * <p>
 * The three layers that enforce it: after planning, on the data node that reads, and on the coordinator that reads on its own. They
 * are told apart by what the metering listener gets: a query stopped after planning ran no compute, so it reports no execution CPU;
 * one stopped on a data node reports the CPU that node spent, which reaches the coordinator in the header of the failure.
 * <p>
 * The coordinator has no data role, so it is given no splits and everything is read on the data nodes.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0, numClientNodes = 0)
public class ExternalQueryCpuCapIT extends AbstractExternalDataSourceIT {

    private static final int FILES = 4;
    /**
     * Rows per file, hashed several times over: it keeps a data node busy for several seconds, far more than the time it takes to
     * notice the cap, which the tests check every 100 milliseconds.
     */
    private static final int ROWS_PER_FILE = 500_000;
    /** Rows each FORK branch of the merge test returns: hashing them in the merge costs about a second of CPU. */
    private static final int MERGE_ROWS = 300_000;
    /** Runs for several seconds: with a status interval of one second, the first check must still find the query running. */
    private static final String LONG_HEAVY_QUERY = " | EVAL h = " + nestedHash(48) + " | STATS c = COUNT_DISTINCT(h)";
    private static final String HEAVY_QUERY = " | EVAL h = " + nestedHash(12) + " | STATS c = COUNT_DISTINCT(h)";
    /** Well above what planning spends and well below what reading the files costs. */
    private static final String CAP = "1s";

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(EsqlEnterpriseWithDatasourceExtensions.class);
        plugins.add(EsqlQueryMetricsCollectorIT.EsqlEnterpriseWithCollector.class);
        return plugins;
    }

    @Before
    public void requireLocalSourcesAndResetCollectors() {
        assumeTrue("requires local filesystem feature flag", HttpDataSourcePlugin.ESQL_EXTERNAL_DATASOURCES_LOCAL_FEATURE_FLAG.isEnabled());
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        resetCollectors();
    }

    @After
    public void resetCollectorsAndCap() {
        resetCollectors();
        setCap(null);
    }

    private static void resetCollectors() {
        EsqlQueryMetricsCollectorIT.lastMetrics = null;
        EsqlQueryMetricsCollectorIT.lastOutcome = null;
        EsqlQueryMetricsCollectorIT.collectorCalls.set(0);
        EsqlQueryMetricsCollectorIT.successOnlyCollectorCalls.set(0);
    }

    private void setCap(String cap) {
        // the cluster may be stopped by the time the test is cleaned up
        if (internalCluster().size() > 0) {
            updateClusterSettings(Settings.builder().put(ExternalSourceSettings.MAX_QUERY_CPU_TIME.getKey(), cap));
        }
    }

    /** Planning alone exceeds a cap of one nanosecond: no compute starts, so there is no execution CPU to report. */
    public void testPlanningAboveTheCapFailsBeforeAnyCompute() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(1);
        setCap("1nanos");

        Exception e = expectThrows(Exception.class, () -> runOn(coordinator, "FROM " + dataset + HEAVY_QUERY).close());

        assertCapError(e);
        assertReportedAsCappedOnce();
        Map<String, Long> metrics = EsqlQueryMetricsCollectorIT.lastMetrics;
        assertThat(metrics.get(QueryMetricsListener.PLANNING_CPU_NANOS), greaterThan(0L));
        assertThat("no compute ran", metrics.get(QueryMetricsListener.CPU_NANOS), equalTo(0L));
        assertThat("no compute ran", metrics.get(QueryMetricsListener.READ_CPU_NANOS), equalTo(0L));
    }

    /** A query that is cut by the cap with {@code profile: true} fails with the error that names the cap and is reported as capped. */
    public void testCappedQueryWithProfileFailsAndIsReportedAsCapped() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(1);
        setCap("1nanos");

        Exception e = expectThrows(Exception.class, () -> {
            EsqlQueryRequest request = request("FROM " + dataset + HEAVY_QUERY, "round_robin").profile(true);
            client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet(TIMEOUT).close();
        });

        assertCapError(e);
        assertReportedAsCappedOnce();
    }

    /** A data node that alone spends more than the cap fails its part of the query, which cancels the whole query. */
    public void testDataNodeAboveTheCapFailsTheQuery() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(FILES);
        setCap(CAP);

        Exception e = expectThrows(Exception.class, () -> runOn(coordinator, "FROM " + dataset + HEAVY_QUERY).close());

        assertCapError(e);
        assertReportedAsCappedOnce();
        Map<String, Long> metrics = EsqlQueryMetricsCollectorIT.lastMetrics;
        assertThat(
            "what the data node spent before it was stopped reached the coordinator",
            metrics.get(QueryMetricsListener.CPU_NANOS) + metrics.get(QueryMetricsListener.READ_CPU_NANOS),
            greaterThan(0L)
        );
    }

    /** The cap fails the query also when partial results are allowed: it must not turn into a partial result. */
    public void testDataNodeAboveTheCapFailsTheQueryEvenIfPartialResultsAreAllowed() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(FILES);
        setCap(CAP);

        Exception e = expectThrows(Exception.class, () -> {
            EsqlQueryRequest request = request("FROM " + dataset + HEAVY_QUERY, "round_robin");
            request.allowPartialResults(true);
            client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet(TIMEOUT).close();
        });

        assertCapError(e);
        assertReportedAsCappedOnce();
    }

    /**
     * The step that merges the branches of a FORK reads only exchanges, yet its CPU counts against the cap. The branches read few
     * rows, so only the work after the FORK can reach the cap.
     */
    public void testMergeAboveTheCapFailsTheQuery() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(FILES);
        setCap("500ms");

        Exception e = expectThrows(Exception.class, () -> {
            EsqlQueryRequest request = request(
                "FROM " + dataset + " | FORK (LIMIT " + MERGE_ROWS + ") (LIMIT " + MERGE_ROWS + ") " + HEAVY_QUERY,
                "round_robin"
            );
            client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet(TIMEOUT).close();
        });

        assertCapError(e);
        assertReportedAsCappedOnce();
    }

    /** The coordinator reads the files itself: the cap is enforced on its own drivers, with what planning spent. */
    public void testCoordinatorAboveTheCapFailsTheQuery() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(FILES);
        setCap(CAP);

        Exception e = expectThrows(Exception.class, () -> {
            EsqlQueryRequest request = request("FROM " + dataset + HEAVY_QUERY, "coordinator_only");
            client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet(TIMEOUT).close();
        });

        assertCapError(e);
        assertReportedAsCappedOnce();
        Map<String, Long> metrics = EsqlQueryMetricsCollectorIT.lastMetrics;
        assertThat(
            "what the coordinator spent before it was stopped is reported",
            metrics.get(QueryMetricsListener.CPU_NANOS) + metrics.get(QueryMetricsListener.READ_CPU_NANOS),
            greaterThan(0L)
        );
    }

    /** An async query that is cut by the cap ends with the same error and the same outcome. */
    public void testAsyncQueryAboveTheCapFails() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(FILES);
        setCap(CAP);

        Exception e = expectThrows(Exception.class, () -> {
            EsqlQueryRequest request = asyncEsqlQueryRequest("FROM " + dataset + HEAVY_QUERY);
            request.waitForCompletionTimeout(TIMEOUT);
            request.keepOnCompletion(true);
            request.pragmas(pragmas("round_robin"));
            request.acceptedPragmaRisks(true);
            client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet(TIMEOUT).close();
        });

        assertCapError(e);
        assertReportedAsCappedOnce();
    }

    /** A stream query that is cut by the cap ends with the same error and the same outcome. */
    public void testStreamQueryAboveTheCapFails() throws Exception {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(FILES);
        setCap(CAP);

        Exception e = StreamQueryTestUtils.executeStreamExpectingFailure(
            client(coordinator),
            request("FROM " + dataset + HEAVY_QUERY, "round_robin")
        );

        assertCapError(e);
        assertReportedAsCappedOnce();
    }

    /** With no cap, or a cap far above what the query spends, nothing changes: the query succeeds and is billed as usual. */
    public void testNoCapAndAGenerousCapDoNotChangeTheQuery() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(2);

        for (String cap : new String[] { null, "-1", "1h" }) {
            setCap(cap);
            resetCollectors();
            try (EsqlQueryResponse response = runOn(coordinator, "FROM " + dataset + " | STATS c = COUNT(*)")) {
                assertThat(response.column(0).next(), equalTo((long) 2 * ROWS_PER_FILE));
            }
            assertThat("cap [" + cap + "]", EsqlQueryMetricsCollectorIT.collectorCalls.get(), equalTo(1));
            assertThat(EsqlQueryMetricsCollectorIT.lastOutcome, equalTo(QueryMetricsListener.Outcome.SUCCESS));
            assertThat(EsqlQueryMetricsCollectorIT.lastMetrics, not(hasKey(QueryMetricsListener.QUOTA_TERMINATED)));
        }
    }

    /** The cap is for queries that read an external source: a query on an index is never cut, however low the cap is. */
    public void testAQueryOnAnIndexIsNeverCut() throws Exception {
        String coordinator = startClusterWithDataNodes();
        client().admin().indices().prepareCreate("plain_index").setMapping("v", "type=long").get();
        for (int i = 0; i < 100; i++) {
            client().prepareIndex("plain_index").setSource("v", i).get();
        }
        client().admin().indices().prepareRefresh("plain_index").get();
        setCap("1nanos");

        // an index query is not metered, so there is no outcome to look at: it succeeds, with the right answer
        try (
            EsqlQueryResponse response = runOn(
                coordinator,
                "FROM plain_index | EVAL h = " + nestedHash(4).replace("id", "v") + " | STATS c = COUNT(*)"
            )
        ) {
            assertThat(response.column(0).next(), equalTo(100L));
        }
    }

    /** A query that reads an index and an external source is held to the cap like any external-source query. */
    public void testAQueryOnAnIndexAndAnExternalSourceAboveTheCapFails() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(FILES);
        client().admin().indices().prepareCreate("mixed_index").setMapping("id", "type=integer").get();
        for (int i = 0; i < 100; i++) {
            client().prepareIndex("mixed_index").setSource("id", -i).get();
        }
        client().admin().indices().prepareRefresh("mixed_index").get();
        setCap(CAP);

        Exception e = expectThrows(Exception.class, () -> runOn(coordinator, "FROM " + dataset + ", mixed_index" + HEAVY_QUERY).close());

        assertCapError(e);
        assertReportedAsCappedOnce();
    }

    /** A pragma that accepts the risks cannot postpone the checks of the cap: the status interval is cut to its default (one second). */
    public void testALongStatusIntervalPragmaDoesNotPostponeTheCap() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(FILES);
        setCap(CAP);

        Exception e = expectThrows(Exception.class, () -> {
            EsqlQueryRequest request = request("FROM " + dataset + LONG_HEAVY_QUERY, "round_robin");
            request.pragmas(
                new QueryPragmas(
                    Settings.builder()
                        .put(request.pragmas().settings())
                        .put(QueryPragmas.STATUS_INTERVAL.getKey(), TimeValue.timeValueHours(1))
                        .build()
                )
            );
            client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet(TIMEOUT).close();
        });

        assertCapError(e);
        assertReportedAsCappedOnce();
    }

    private static String nestedHash(int depth) {
        String expression = "TO_STRING(id)";
        for (int i = 0; i < depth; i++) {
            expression = "SHA256(" + expression + ")";
        }
        return expression;
    }

    /** A query that runs through many checks, with a cap far above what it spends, is never cut: the CPU is not counted twice. */
    public void testHeavyQueryFarBelowTheCapIsNotCut() throws Exception {
        String coordinator = startClusterWithDataNodes();
        String dataset = registerBigDataset(FILES);
        setCap("1h");

        runOn(coordinator, "FROM " + dataset + HEAVY_QUERY).close();

        assertThat(EsqlQueryMetricsCollectorIT.collectorCalls.get(), equalTo(1));
        assertThat(EsqlQueryMetricsCollectorIT.lastOutcome, equalTo(QueryMetricsListener.Outcome.SUCCESS));
        assertThat(EsqlQueryMetricsCollectorIT.lastMetrics, not(hasKey(QueryMetricsListener.QUOTA_TERMINATED)));
    }

    private static void assertCapError(Exception e) {
        assertThat(e.getMessage(), containsString(ExternalSourceSettings.MAX_QUERY_CPU_TIME.getKey()));
        assertThat(e.getMessage(), containsString("exceeded the maximum CPU time"));
    }

    /** The metering listener is called once, with the outcome of a query that was cancelled and the reason it was. */
    private static void assertReportedAsCappedOnce() {
        assertThat("the metering listener is called once", EsqlQueryMetricsCollectorIT.collectorCalls.get(), equalTo(1));
        assertThat(EsqlQueryMetricsCollectorIT.lastOutcome, equalTo(QueryMetricsListener.Outcome.CANCELLED));
        assertThat(EsqlQueryMetricsCollectorIT.lastMetrics.get(QueryMetricsListener.QUOTA_TERMINATED), equalTo(1L));
    }

    private String startClusterWithDataNodes() {
        internalCluster().startMasterOnlyNode();
        internalCluster().startDataOnlyNodes(2);
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        ensureStableCluster(4);
        return coordinator;
    }

    private String registerBigDataset(int files) throws IOException {
        Path root = createTempDir().resolve("cpu_cap");
        Files.createDirectories(root);
        for (int f = 0; f < files; f++) {
            StringBuilder body = new StringBuilder("id:integer\n");
            for (int i = 0; i < ROWS_PER_FILE; i++) {
                body.append(f * ROWS_PER_FILE + i).append('\n');
            }
            Files.writeString(root.resolve("part_" + f + ".csv"), body.toString());
        }
        return registerDataset("cpu_cap_ds", StoragePath.fileUri(root) + "/*.csv", Map.of("format", "csv"));
    }

    private static EsqlQueryRequest request(String query, String distribution) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas(distribution));
        request.acceptedPragmaRisks(true);
        return request;
    }

    /** A short status interval makes the drivers publish their CPU, which the cap reads, often enough for a test that is short. */
    private static QueryPragmas pragmas(String distribution) {
        return new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), distribution)
                .put(QueryPragmas.STATUS_INTERVAL.getKey(), TimeValue.timeValueMillis(100))
                .build()
        );
    }

    private EsqlQueryResponse runOn(String node, String query) {
        return client(node).execute(EsqlQueryAction.INSTANCE, request(query, "round_robin")).actionGet(TIMEOUT);
    }
}
