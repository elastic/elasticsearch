/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.admin.indices.template.delete.TransportDeleteComposableIndexTemplateAction;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.datastreams.DeleteDataStreamAction;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.fetch.FetchOperator;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code SET exemplars=true} over the metrics of a remote cluster. The query that runs reads other data streams than the one the user
 * wrote, and returns the {@code _source} of their documents although the user didn't ask for it.
 */
public class CrossClusterExemplarsIT extends AbstractCrossClusterTestCase {
    private static final String METRICS = "metrics-cpu";
    private static final String EXEMPLARS = "exemplars-cpu";
    private static final int SERIES = 10;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins(String clusterAlias) {
        return CollectionUtils.appendToCopy(super.nodePlugins(clusterAlias), DataStreamsPlugin.class);
    }

    @Before
    public void createMetricsAndExemplars() throws IOException {
        assumeTrue("requires SET exemplars", EsqlCapabilities.Cap.EXEMPLARS_SETTING_RELEASE.isEnabled());
        createDataStream(METRICS, """
            "cpu_time": { "type": "double", "time_series_metric": "gauge" }""");
        createDataStream(EXEMPLARS, """
            "metric_name": { "type": "keyword", "time_series_dimension": true },
            "value": { "type": "double" },
            "trace_id": { "type": "keyword" },
            "span_id": { "type": "keyword" }""");
        for (int s = 0; s < SERIES; s++) {
            index(METRICS, Strings.format("""
                {"@timestamp": "2024-05-10T00:00:%02dZ", "cpu": "cpu-%d", "cpu_time": 1.5}""", s, s));
            index(EXEMPLARS, Strings.format("""
                {"@timestamp": "2024-05-10T00:00:%02dZ", "cpu": "cpu-%d", "metric_name": "cpu_time", "value": 1.7,
                 "trace_id": "trace-%d", "span_id": "span-%d"}""", s, s, s, s));
        }
    }

    @After
    public void deleteMetricsAndExemplars() {
        for (String dataStream : List.of(METRICS, EXEMPLARS)) {
            remote().execute(DeleteDataStreamAction.INSTANCE, new DeleteDataStreamAction.Request(TEST_REQUEST_TIMEOUT, dataStream + "*"))
                .actionGet();
            remote().execute(
                TransportDeleteComposableIndexTemplateAction.TYPE,
                new TransportDeleteComposableIndexTemplateAction.Request(dataStream + "*")
            ).actionGet();
        }
    }

    /**
     * The exemplars are sorted and get the default limit, so the coordinator fetches their {@code _source} from the remote cluster. It
     * returns them most recent first.
     */
    public void testFetchesTheSourceOfRemoteExemplars() {
        assumeTrue("the fetch across clusters reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        String query = "SET exemplars=true; TS " + REMOTE_CLUSTER_1 + ":" + METRICS + " | STATS AVG(cpu_time)";
        try (EsqlQueryResponse response = runQuery(EsqlQueryRequest.syncEsqlQueryRequest(query).profile(true))) {
            List<String> columns = response.columns().stream().map(ColumnInfoImpl::name).toList();
            int traceId = columns.indexOf("trace_id");
            int source = columns.indexOf("exemplar_source");
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(SERIES));
            for (int r = 0; r < SERIES; r++) {
                String expected = "trace-" + (SERIES - 1 - r);
                assertThat(rows.get(r).get(traceId), equalTo(expected));
                assertTrue(rows.get(r).get(source).toString(), rows.get(r).get(source).toString().contains(expected));
            }
            long fetched = response.profile()
                .drivers()
                .stream()
                .flatMap(driver -> driver.operators().stream())
                .map(OperatorStatus::status)
                .filter(FetchOperator.Status.class::isInstance)
                .mapToLong(status -> ((FetchOperator.Status) status).documents())
                .sum();
            assertThat(fetched, equalTo((long) SERIES));
        }
    }

    private Client remote() {
        return client(REMOTE_CLUSTER_1);
    }

    /**
     * A time series data stream with two shards, because a query of one shard doesn't fetch.
     */
    private void createDataStream(String name, String fields) throws IOException {
        Settings settings = indexSettings(2, 0).put("index.mode", "time_series")
            .putList("index.routing_path", List.of("cpu"))
            .put("index.time_series.start_time", "2024-05-10T00:00:00Z")
            .put("index.time_series.end_time", "2024-05-20T00:00:00Z")
            .build();
        String mappings = Strings.format("""
            {
              "properties": {
                "@timestamp": { "type": "date" },
                "cpu": { "type": "keyword", "time_series_dimension": true },
                %s
              }
            }""", fields);
        assertAcked(
            remote().execute(
                TransportPutComposableIndexTemplateAction.TYPE,
                new TransportPutComposableIndexTemplateAction.Request(name + "-template").indexTemplate(
                    ComposableIndexTemplate.builder()
                        .indexPatterns(List.of(name))
                        .template(Template.builder().settings(settings).mappings(CompressedXContent.fromJSON(mappings)))
                        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                        .build()
                )
            )
        );
    }

    private void index(String dataStream, String document) {
        remote().prepareIndex(dataStream)
            .setCreate(true)
            .setSource(document, XContentType.JSON)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }
}
