/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentType;
import org.junit.Before;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;

/**
 * With {@code SET exemplars=true} a metrics query returns the exemplars of the metrics it aggregates in place of its result.
 * {@code INTO} writes what the query returns, so it writes those exemplars.
 */
public class IntoExemplarsIT extends AbstractEsqlIntegTestCase {

    private static final String METRICS = "metrics-cpu";
    private static final String EXEMPLARS = "exemplars-cpu";
    private static final String DESTINATION = "dest-exemplars";

    private static final String ATTRIBUTES = """
        "attributes": {
          "type": "passthrough",
          "priority": 20,
          "time_series_dimension": true,
          "properties": { "cpu": { "type": "keyword" } }
        }""";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), DataStreamsPlugin.class);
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
    public void createMetricsAndExemplars() throws IOException {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        assumeTrue("requires SET exemplars", EsqlCapabilities.Cap.EXEMPLARS_SETTING_RELEASE.isEnabled());
        putTimeSeriesDataStreamTemplate(METRICS, Strings.format("""
            {
              "properties": {
                "@timestamp": { "type": "date" },
                %s,
                "metrics": {
                  "type": "passthrough",
                  "priority": 10,
                  "properties": { "cpu_time": { "type": "double", "time_series_metric": "gauge" } }
                }
              }
            }""", ATTRIBUTES));
        putTimeSeriesDataStreamTemplate(EXEMPLARS, Strings.format("""
            {
              "properties": {
                "@timestamp": { "type": "date" },
                %s,
                "metric_name": { "type": "keyword", "time_series_dimension": true },
                "value": { "type": "double" },
                "trace_id": { "type": "keyword" },
                "span_id": { "type": "keyword" }
              }
            }""", ATTRIBUTES));
        indexDocuments(METRICS, """
            {"@timestamp": "2024-05-10T00:00:00Z", "attributes": {"cpu": "cpu0"}, "metrics": {"cpu_time": 1.5}}""", """
            {"@timestamp": "2024-05-10T00:01:00Z", "attributes": {"cpu": "cpu1"}, "metrics": {"cpu_time": 7.5}}""");
        indexDocuments(EXEMPLARS, """
            {"@timestamp": "2024-05-10T00:00:10Z", "attributes": {"cpu": "cpu0"}, "metric_name": "cpu_time", "value": 1.7,
             "trace_id": "trace-0", "span_id": "span-0"}""", """
            {"@timestamp": "2024-05-10T00:01:10Z", "attributes": {"cpu": "cpu1"}, "metric_name": "cpu_time", "value": 8.1,
             "trace_id": "trace-1", "span_id": "span-1"}""");
    }

    public void testExemplarsAreWritten() {
        String query = "SET exemplars=true; TS " + METRICS + " | STATS AVG(cpu_time)";
        List<List<Object>> exemplars = List.of(
            Arrays.asList("2024-05-10T00:00:10.000Z", "cpu_time", 1.7, "trace-0", "span-0"),
            Arrays.asList("2024-05-10T00:01:10.000Z", "cpu_time", 8.1, "trace-1", "span-1")
        );
        String keep = " | KEEP @timestamp, metric_name, value, trace_id, span_id | SORT @timestamp";
        try (EsqlQueryResponse returned = run("FROM " + EXEMPLARS + keep)) {
            assertThat(getValuesList(returned), equalTo(exemplars));
        }
        createDestination();
        try (EsqlQueryResponse written = run(query + " | INTO " + DESTINATION)) {
            assertThat(
                written.columns().stream().map(ColumnInfoImpl::name).toList(),
                equalTo(List.of("total", "created", "updated", "version_conflicts", "failures", "failure_details"))
            );
            assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(2L, 2L, 0L, 0L, 0L, null))));
        }
        refresh(DESTINATION);
        try (EsqlQueryResponse readBack = run("FROM " + DESTINATION + keep)) {
            assertThat(getValuesList(readBack), equalTo(exemplars));
        }
        // The document of an exemplar is a column like the others, so what is not a column of its own, such as the attributes, is
        // written too
        String source = " | KEEP exemplar_source.trace_id, exemplar_source.attributes.cpu | SORT exemplar_source.trace_id";
        try (EsqlQueryResponse readBack = run("FROM " + DESTINATION + source)) {
            assertThat(getValuesList(readBack), equalTo(List.of(List.of("trace-0", "cpu0"), List.of("trace-1", "cpu1"))));
        }
    }

    /** A limit in the setting is on the exemplars that are written: the most recent ones. */
    public void testLimitedExemplarsAreWritten() {
        createDestination();
        try (
            EsqlQueryResponse written = run("SET exemplars={\"limit\": 1}; TS " + METRICS + " | STATS AVG(cpu_time) | INTO " + DESTINATION)
        ) {
            assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(1L, 1L, 0L, 0L, 0L, null))));
        }
        refresh(DESTINATION);
        try (EsqlQueryResponse readBack = run("FROM " + DESTINATION + " | KEEP @timestamp, trace_id")) {
            assertThat(getValuesList(readBack), equalTo(List.of(List.of("2024-05-10T00:01:10.000Z", "trace-1"))));
        }
    }

    /** The exemplars are those of the metrics query, with its filters, whatever comes after it is the INTO. */
    public void testExemplarsOfAFilteredMetricsQueryAreWritten() {
        createDestination();
        String query = "SET exemplars=true; TS " + METRICS + " | WHERE attributes.cpu == \"cpu0\" | STATS AVG(cpu_time)";
        try (EsqlQueryResponse written = run(query + " | INTO " + DESTINATION)) {
            assertThat(getValuesList(written), equalTo(List.of(Arrays.asList(1L, 1L, 0L, 0L, 0L, null))));
        }
        refresh(DESTINATION);
        try (EsqlQueryResponse readBack = run("FROM " + DESTINATION + " | KEEP trace_id")) {
            assertThat(getValuesList(readBack), equalTo(List.of(List.of("trace-0"))));
        }
    }

    /** The destination maps the columns of an exemplar and nothing else: its document is the object {@code exemplar_source}. */
    private void createDestination() {
        assertAcked(indicesAdmin().prepareCreate(DESTINATION).setMapping("""
            {
              "dynamic": "strict",
              "properties": {
                "@timestamp": { "type": "date" },
                "metric_name": { "type": "keyword" },
                "value": { "type": "double" },
                "trace_id": { "type": "keyword" },
                "span_id": { "type": "keyword" },
                "exemplar_source": {
                  "properties": {
                    "@timestamp": { "type": "date" },
                    "attributes": { "properties": { "cpu": { "type": "keyword" } } },
                    "metric_name": { "type": "keyword" },
                    "value": { "type": "double" },
                    "trace_id": { "type": "keyword" },
                    "span_id": { "type": "keyword" }
                  }
                }
              }
            }"""));
    }

    private void putTimeSeriesDataStreamTemplate(String dataStream, String mappings) throws IOException {
        Settings settings = Settings.builder()
            .put("index.mode", "time_series")
            .putList("index.routing_path", List.of("attributes.*"))
            .put("index.time_series.start_time", "2024-05-10T00:00:00Z")
            .put("index.time_series.end_time", "2024-05-20T00:00:00Z")
            .build();
        assertAcked(
            client().execute(
                TransportPutComposableIndexTemplateAction.TYPE,
                new TransportPutComposableIndexTemplateAction.Request(dataStream + "-template").indexTemplate(
                    ComposableIndexTemplate.builder()
                        .indexPatterns(List.of(dataStream))
                        .template(Template.builder().settings(settings).mappings(CompressedXContent.fromJSON(mappings)))
                        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                        .build()
                )
            )
        );
    }

    private void indexDocuments(String dataStream, String... documents) {
        // indexRandom adds routed bogus documents, which time series indices reject
        for (String document : documents) {
            client().prepareIndex(dataStream).setCreate(true).setSource(document, XContentType.JSON).get();
        }
        refresh(dataStream);
    }
}
