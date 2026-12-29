/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.datastreams.ModifyDataStreamsAction;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStreamAction;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.compute.operator.TsInfoOperator;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.index.mapper.DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.not;

public class MetricsAndTSInfoIT extends AbstractEsqlIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), DataStreamsPlugin.class);
    }

    /**
     * The documents of these tests have fixed timestamps in the past, which is outside of the most recent day that the info
     * commands read by default, so the cap is lifted. {@code TimeSeriesIT} tests the cap.
     */
    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(EsqlFlags.ESQL_METRICS_INFO_MAX_TIME_RANGE.getKey(), TimeValue.MINUS_ONE)
            .build();
    }

    record Doc(
        Collection<String> project,
        String host,
        String cluster,
        long timestamp,
        int requestCount,
        double cpu,
        ByteSizeValue memory
    ) {}

    final List<Doc> docs = new ArrayList<>();

    @Before
    public void populateIndices() {
        Settings.Builder settings = Settings.builder().put("mode", "time_series").putList("routing_path", List.of("host", "cluster"));
        if (randomBoolean()) {
            settings.put("index.codec", "default").put("index.number_of_replicas", 0).put(IndexSettings.SYNTHETIC_ID.getKey(), true);
        }
        {
            client().admin()
                .indices()
                .prepareCreate("index-1")
                .setSettings(settings)
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "project",
                    "type=keyword",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "cluster",
                    "type=keyword,time_series_dimension=true",
                    "cpu",
                    "type=double,time_series_metric=gauge",
                    "memory",
                    "type=long,time_series_metric=gauge",
                    "request_count",
                    "type=integer,time_series_metric=counter",
                    "extra-field-1",
                    "type=keyword",
                    "extra-dimension-1",
                    "type=keyword,time_series_dimension=true"
                )
                .get();
        }
        {
            client().admin()
                .indices()
                .prepareCreate("index-2")
                .setSettings(settings)
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "project",
                    "type=keyword",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "cluster",
                    "type=keyword,time_series_dimension=true",
                    "cpu",
                    "type=double,time_series_metric=gauge",
                    "memory",
                    "type=long,time_series_metric=gauge",
                    "request_count",
                    "type=integer,time_series_metric=counter",
                    "extra-field-2",
                    "type=keyword",
                    "extra-dimension-2",
                    "type=keyword,time_series_dimension=true"
                )
                .get();
        }

        Map<String, String> hostToClusters = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            hostToClusters.put("p" + i, randomFrom("qa", "prod"));
        }
        long timestamp = DEFAULT_DATE_TIME_FORMATTER.parseMillis("2024-04-15T00:00:00Z");
        int numDocs = between(20, 100);
        docs.clear();
        Map<String, Integer> requestCounts = new HashMap<>();
        List<String> allProjects = List.of("project-1", "project-2", "project-3");
        for (int i = 0; i < numDocs; i++) {
            List<String> hosts = randomSubsetOf(between(1, hostToClusters.size()), hostToClusters.keySet());
            timestamp += between(1, 10) * 1000L;
            for (String host : hosts) {
                var requestCount = requestCounts.compute(host, (k, curr) -> {
                    if (curr == null || randomInt(100) <= 20) {
                        return randomIntBetween(0, 10);
                    } else {
                        return curr + randomIntBetween(1, 10);
                    }
                });
                int cpu = randomIntBetween(0, 100);
                ByteSizeValue memory = ByteSizeValue.ofBytes(randomIntBetween(1024, 1024 * 1024));
                List<String> projects = randomSubsetOf(between(1, 3), allProjects);
                docs.add(new Doc(projects, host, hostToClusters.get(host), timestamp, requestCount, cpu, memory));
            }
        }
        for (String index : List.of("index-1", "index-2")) {
            Randomness.shuffle(docs);
            for (Doc doc : docs) {
                client().prepareIndex(index)
                    .setSource(
                        "@timestamp",
                        doc.timestamp,
                        "project",
                        doc.project,
                        "host",
                        doc.host,
                        "cluster",
                        doc.cluster,
                        "cpu",
                        doc.cpu,
                        "memory",
                        doc.memory.getBytes(),
                        "request_count",
                        doc.requestCount
                    )
                    .get();
            }
            client().admin().indices().prepareRefresh(index).get();
        }
    }

    /** Both commands must observe backing indices being attached to and removed from a data stream. */
    public void testCustomBackingIndexNames() {
        String dataStream = "metrics-custom";
        assertAcked(
            client().execute(
                TransportPutComposableIndexTemplateAction.TYPE,
                new TransportPutComposableIndexTemplateAction.Request("metrics-template").indexTemplate(
                    ComposableIndexTemplate.builder()
                        .indexPatterns(List.of(dataStream))
                        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                        .build()
                )
            )
        );
        assertAcked(
            client().execute(
                CreateDataStreamAction.INSTANCE,
                new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, dataStream)
            )
        );
        assertAcked(
            client().execute(
                ModifyDataStreamsAction.INSTANCE,
                new ModifyDataStreamsAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    List.of(
                        DataStreamAction.addBackingIndex(dataStream, "index-1"),
                        DataStreamAction.addBackingIndex(dataStream, "index-2")
                    )
                )
            )
        );
        for (String command : List.of("METRICS_INFO", "TS_INFO")) {
            for (String source : List.of(dataStream, "index-1,index-2")) {
                try (
                    var response = run(
                        "TS " + source + " | " + command + " | KEEP data_stream | MV_EXPAND data_stream | STATS BY data_stream"
                    )
                ) {
                    assertThat(EsqlTestUtils.getValuesList(response), equalTo(List.of(List.of(dataStream))));
                }
            }
        }
        assertAcked(
            client().execute(
                ModifyDataStreamsAction.INSTANCE,
                new ModifyDataStreamsAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    List.of(DataStreamAction.removeBackingIndex(dataStream, "index-1"))
                )
            )
        );
        for (String command : List.of("METRICS_INFO", "TS_INFO")) {
            try (var response = run("TS index-1 | " + command + " | KEEP data_stream | MV_EXPAND data_stream | STATS BY data_stream")) {
                assertThat(EsqlTestUtils.getValuesList(response), equalTo(List.of(List.of("index-1"))));
            }
        }
    }

    /** {@code METRICS_INFO} lists every index that holds the series of the cpu metric. */
    public void testMetricsInfoReportsEachIndexOfTheSameSeries() {
        createIndicesWithTheSameSeries();
        assertRowsPerIndexOfTheSameSeries("METRICS_INFO", 1);
    }

    /** {@code TS_INFO} lists every index that holds each of the three series. */
    public void testTsInfoReportsEachIndexOfTheSameSeries() {
        createIndicesWithTheSameSeries();
        assertRowsPerIndexOfTheSameSeries("TS_INFO", 3);
    }

    /**
     * Creates two indices with the same three time series on one node. One driver then reads both shards, so a dedup of
     * time series across shards would drop the series of the index read second.
     */
    private void createIndicesWithTheSameSeries() {
        Settings settings = Settings.builder()
            .put("mode", "time_series")
            .putList("routing_path", List.of("host"))
            .put("index.number_of_shards", 1)
            .put("index.number_of_replicas", 0)
            .put("index.routing.allocation.require._name", internalCluster().getRandomDataNodeName())
            .build();
        List<String> indices = List.of("same-series-1", "same-series-2");
        long timestamp = DEFAULT_DATE_TIME_FORMATTER.parseMillis("2024-04-15T00:00:00Z");
        for (String index : indices) {
            client().admin()
                .indices()
                .prepareCreate(index)
                .setSettings(settings)
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "cpu",
                    "type=double,time_series_metric=gauge"
                )
                .get();
            for (String host : List.of("a", "b", "c")) {
                client().prepareIndex(index).setSource("@timestamp", timestamp, "host", host, "cpu", 1.0).get();
            }
            client().admin().indices().prepareRefresh(index).get();
        }
    }

    /**
     * With the smallest threshold every data node page with rows is emitted early. The coordinator must still merge
     * each series into one row that lists both indices.
     */
    public void testTsInfoMergesRowsEmittedEarly() {
        createIndicesWithTheSameSeries();
        ByteSizeValue threshold = ByteSizeValue.ofBytes(1);
        updateClusterSettings(Settings.builder().put(PlannerSettings.TS_INFO_PARTIAL_EMIT_THRESHOLD.getKey(), threshold));
        try {
            EsqlQueryRequest request = new EsqlQueryRequest();
            request.profile(true);
            request.query(
                "TS same-series-1,same-series-2 | TS_INFO | EVAL indices = MV_COUNT(data_stream) | STATS series = COUNT(*) BY indices"
            );
            try (var response = run(request)) {
                assertThat(EsqlTestUtils.getValuesList(response), equalTo(List.of(List.of(3L, 2))));
                List<String> initialOperators = response.profile()
                    .drivers()
                    .stream()
                    .flatMap(driver -> driver.operators().stream())
                    .filter(op -> op.status() instanceof TsInfoOperator.Status status && status.mode() == TsInfoOperator.Mode.INITIAL)
                    .map(OperatorStatus::operator)
                    .toList();
                assertThat(initialOperators, not(empty()));
                assertThat(initialOperators, everyItem(equalTo("TsInfoOperator[mode=INITIAL, partialEmitThreshold=" + threshold + "]")));
            }
        } finally {
            updateClusterSettings(Settings.builder().putNull(PlannerSettings.TS_INFO_PARTIAL_EMIT_THRESHOLD.getKey()));
        }
    }

    private void assertRowsPerIndexOfTheSameSeries(String command, long rowsPerIndex) {
        EsqlQueryRequest request = new EsqlQueryRequest();
        request.query(
            "TS same-series-1,same-series-2 | "
                + command
                + " | MV_EXPAND data_stream | STATS rows = COUNT(*) BY data_stream | SORT data_stream"
        );
        if (canUseQueryPragmas()) {
            request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).build()));
        }
        try (var response = run(request)) {
            assertThat(
                EsqlTestUtils.getValuesList(response),
                equalTo(List.of(List.of(rowsPerIndex, "same-series-1"), List.of(rowsPerIndex, "same-series-2")))
            );
        }
    }

    public void testMetricsInfo() {
        List<String> statements = List.of(
            "| WHERE @timestamp > \"1970-01-01\" ",
            "| EVAL t = to_long(@timestamp) | WHERE t > 0 ",
            "| EVAL t = to_long(@timestamp)",
            "| DROP @timestamp",
            "| EVAL t = @timestamp | DROP @timestamp",
            ""
        );
        for (var statement : statements) {
            for (String index : List.of("index-1", "index-2", "index-1,index-2")) {
                EsqlQueryRequest request = new EsqlQueryRequest();
                request.query("TS " + index + statement + " | METRICS_INFO");
                if (canUseQueryPragmas()) {
                    request.pragmas(
                        new QueryPragmas(Settings.builder().put(QueryPragmas.MAX_CONCURRENT_SHARDS_PER_NODE.getKey(), 1).build())
                    );
                }
                try (var resp = run(request)) {
                    List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
                    assertThat(rows, not(empty()));
                }
            }
        }
    }

    public void testTsInfo() {
        List<String> statements = List.of(
            "| WHERE @timestamp > \"1970-01-01\" ",
            "| EVAL t = to_long(@timestamp) | WHERE t > 0 ",
            "| EVAL t = to_long(@timestamp)",
            "| DROP @timestamp",
            "| EVAL t = @timestamp | DROP @timestamp",
            ""
        );
        for (var statement : statements) {
            for (String index : List.of("index-1", "index-2", "index-1,index-2")) {
                EsqlQueryRequest request = new EsqlQueryRequest();
                request.query("TS " + index + statement + " | TS_INFO");
                if (canUseQueryPragmas()) {
                    request.pragmas(
                        new QueryPragmas(Settings.builder().put(QueryPragmas.MAX_CONCURRENT_SHARDS_PER_NODE.getKey(), 1).build())
                    );
                }
                try (var resp = run(request)) {
                    List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
                    assertThat(rows, not(empty()));
                }
            }
        }
    }
}
