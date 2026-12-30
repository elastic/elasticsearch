/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.prometheus;

import org.apache.http.HttpHeaders;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.entity.ContentType;
import org.apache.http.message.BasicNameValuePair;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.prometheus.proto.RemoteWrite;

import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.notNullValue;

/**
 * End-to-end test for the {@code _timeseries} ES|QL metadata column when documents are ingested
 * via the Prometheus remote-write pipeline.
 *
 * <p>The remote-write transport action builds {@code _source} with {@link
 * org.elasticsearch.xcontent.XContentFactory#cborBuilder(org.elasticsearch.common.io.stream.StreamOutput)
 * cborBuilder(...)} and the metrics-prometheus@template index template defaults to
 * {@code index.mapping.source.mode: stored} on non-Enterprise licenses (and for trial/enterprise it would
 * be synthetic). With stored source the original CBOR bytes are preserved, which used to leak through as
 * binary content in the {@code _timeseries} keyword column. This test asserts that the column is JSON
 * regardless of how {@code _source} is encoded on disk.
 */
public class PrometheusEsqlTimeSeriesRestIT extends AbstractPrometheusRestIT {

    public void testTimeSeriesIsJsonAfterRemoteWrite() throws Exception {
        long timestamp = System.currentTimeMillis();
        String metricName = "go_gc_cleanups_executed_cleanups_total";

        Map<String, String> labels = Map.of("instance", "localhost:9090", "job", "prometheus");
        sendRemoteWrite(metricName, labels, 0.0, timestamp);

        ObjectPath response = runEsqlQuery(
            "TS metrics-generic.prometheus-default | WHERE @timestamp > NOW() - 1d | STATS LAST_OVER_TIME(" + metricName + ")"
        );

        List<Map<String, String>> columns = response.evaluate("columns");
        assertThat(columns, notNullValue());
        List<String> columnNames = columns.stream().map(c -> c.get("name")).toList();
        assertThat(columnNames, containsInAnyOrder("LAST_OVER_TIME(" + metricName + ")", "_timeseries"));

        List<List<Object>> rows = response.evaluate("values");
        assertThat(rows, hasSize(1));

        int timeseriesIdx = columnNames.indexOf("_timeseries");
        Object timeseriesValue = rows.getFirst().get(timeseriesIdx);
        assertThat(timeseriesValue, notNullValue());

        Map<String, Object> parsed = parseJsonObject(timeseriesValue.toString());

        @SuppressWarnings("unchecked")
        Map<String, Object> parsedLabels = (Map<String, Object>) parsed.get("labels");
        assertThat(parsedLabels, notNullValue());
        assertThat(parsedLabels, hasEntry("__name__", metricName));
        assertThat(parsedLabels, hasEntry("instance", "localhost:9090"));
        assertThat(parsedLabels, hasEntry("job", "prometheus"));
    }

    /**
     * Regression test for PromQL {@code without(<label>)} over Prometheus remote-write data. Labels are stored under a
     * {@code labels} passthrough field, so each dimension surfaces both as a concrete field ({@code labels.pod}) and a
     * short alias ({@code pod}); the {@code _timeseries} block loader excludes a dropped dimension by its concrete
     * field name. A regression in the PromQL translator made label resolution pick whichever name sorted first in the
     * leaf output, so dimensions lexically before {@code "labels"} ({@code cluster}, {@code job}, {@code instance})
     * resolved to the bare alias and leaked back into the output, while later ones ({@code pod}, {@code region}) dropped
     * correctly. Only a real passthrough mapping exercises this; the ES|QL unit fixtures use top-level dimensions.
     */
    public void testWithoutDropsEveryLabelRegardlessOfName() throws Exception {
        long timestamp = System.currentTimeMillis();
        // job/instance are constant, cluster/pod/region vary; the labels span both sides of the "labels" prefix
        // lexically: cluster/instance/job < labels < pod/region.
        sendRemoteWrite("app_mem", series("a", "p1", "r1"), 1.0, timestamp);
        sendRemoteWrite("app_mem", series("a", "p2", "r2"), 2.0, timestamp);
        sendRemoteWrite("app_mem", series("b", "p1", "r2"), 3.0, timestamp);
        sendRemoteWrite("app_mem", series("b", "p2", "r1"), 4.0, timestamp);

        for (String dropped : List.of("pod", "region", "cluster", "job", "instance")) {
            ObjectPath response = rangeQuery("sum without(" + dropped + ") (app_mem)", timestamp);
            List<Map<String, Object>> result = response.evaluate("data.result");
            assertThat("expected at least one output series for without(" + dropped + ")", result.isEmpty(), equalTo(false));
            for (Map<String, Object> seriesResult : result) {
                @SuppressWarnings("unchecked")
                Map<String, Object> metric = (Map<String, Object>) seriesResult.get("metric");
                assertThat(
                    "without(" + dropped + ") must drop [" + dropped + "] but it leaked: " + metric,
                    metric.containsKey(dropped),
                    equalTo(false)
                );
            }
        }
    }

    /**
     * An unmatched binary operator between bare selectors of different metrics matches series on every label but the
     * metric name, as in Prometheus. Remote write maps {@code labels.__name__} dynamically, so only the real template
     * shows each operand reads its time series metadata without the name.
     */
    public void testBinaryOperatorBetweenDifferentMetricsMatchesOnOtherLabels() throws Exception {
        assumeTrue("requires PromQL matching on time series metadata", matchesOnTimeSeriesMetadata());
        long timestamp = System.currentTimeMillis();
        for (String instance : List.of("a:9100", "b:9100")) {
            Map<String, String> labels = Map.of("instance", instance, "job", "node");
            sendRemoteWrite("node_memory_MemAvailable_bytes", labels, 4.0, timestamp);
            sendRemoteWrite("node_memory_MemTotal_bytes", labels, 8.0, timestamp);
        }
        ObjectPath response = rangeQuery("node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes", timestamp);
        List<Map<String, Object>> result = response.evaluate("data.result");
        assertThat(
            result.stream().map(seriesResult -> seriesResult.get("metric")).toList(),
            containsInAnyOrder(Map.of("instance", "a:9100", "job", "node"), Map.of("instance", "b:9100", "job", "node"))
        );
        for (Map<String, Object> seriesResult : result) {
            @SuppressWarnings("unchecked")
            List<List<Object>> values = (List<List<Object>>) seriesResult.get("values");
            assertThat(values.isEmpty(), equalTo(false));
            for (List<Object> value : values) {
                assertThat(value.get(1), equalTo("0.5"));
            }
        }
    }

    /**
     * {@code absent} of a constant has no series: as the first operand of an {@code or} it adds none, and the response holds
     * the other operand's series with their labels, as Prometheus answers. Its translation lines up under the command's own
     * value and step, which a union it led took for its columns, so the step conversion of the response lost its column.
     */
    public void testOrLedByAbsentOfAConstant() throws Exception {
        assumeTrue("requires PromQL matching on time series metadata", matchesOnTimeSeriesMetadata());
        long timestamp = System.currentTimeMillis();
        for (String instance : List.of("a:9100", "b:9100")) {
            sendRemoteWrite("absent_or_first_load", Map.of("instance", instance, "job", "node"), 1.5, timestamp);
        }
        for (String query : List.of("absent(vector(1)) or absent_or_first_load", "absent_or_first_load or absent(vector(1))")) {
            ObjectPath response = rangeQuery(query, timestamp);
            List<Map<String, Object>> result = response.evaluate("data.result");
            assertThat(
                query,
                result.stream().map(seriesResult -> seriesResult.get("metric")).toList(),
                containsInAnyOrder(
                    Map.of("__name__", "absent_or_first_load", "instance", "a:9100", "job", "node"),
                    Map.of("__name__", "absent_or_first_load", "instance", "b:9100", "job", "node")
                )
            );
        }
    }

    /**
     * Without the time series metadata functions, as in a release build, an unmatched binary operator between bare selectors of
     * different metrics must fail rather than return no rows. Remote write maps {@code labels.__name__} dynamically, so only
     * the real template shows the verifier detects it as a dimension. The aggregated workaround is covered by
     * {@code PrometheusQueryRangeRestIT}.
     */
    public void testBinaryOperatorBetweenDifferentMetricsRequiresAggregation() throws Exception {
        assumeFalse("PromQL matches on time series metadata", matchesOnTimeSeriesMetadata());
        long timestamp = System.currentTimeMillis();
        for (String instance : List.of("a:9100", "b:9100")) {
            Map<String, String> labels = Map.of("instance", instance, "job", "node");
            sendRemoteWrite("node_memory_MemAvailable_bytes", labels, 4.0, timestamp);
            sendRemoteWrite("node_memory_MemTotal_bytes", labels, 8.0, timestamp);
        }
        String query = "PROMQL index="
            + DEFAULT_DATA_STREAM
            + " start=\""
            + Instant.ofEpochMilli(timestamp - 60_000L)
            + "\" end=\""
            + Instant.ofEpochMilli(timestamp + 60_000L)
            + "\" step=1m r=(node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)";

        ResponseException e = expectThrows(ResponseException.class, () -> runEsqlQuery(query));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(
            EntityUtils.toString(e.getResponse().getEntity()),
            containsString("binary operations between different metrics require aggregating both operands by the labels to match on")
        );
    }

    /**
     * Remote write maps metrics as a passthrough above labels, so a metric named like a label ({@code status}) takes the
     * label's bare name. A PromQL label reference still reads the label, in a grouping and in a matcher alike, and a node
     * naming the label outputs it under that name, for the Prometheus response and for the commands after PROMQL.
     */
    public void testLabelNamedLikeAMetric() throws Exception {
        long timestamp = System.currentTimeMillis();
        sendRemoteWrite("status", Map.of("job", "node"), 1.0, timestamp);
        sendRemoteWrite("http_requests", Map.of("job", "node", "status", "ok"), 3.0, timestamp);
        sendRemoteWrite("http_requests", Map.of("job", "node", "status", "err"), 5.0, timestamp);

        List<Map<String, Object>> grouped = rangeQuery("sum by (status) (http_requests)", timestamp).evaluate("data.result");
        assertThat(
            grouped.stream().map(seriesResult -> seriesResult.get("metric")).toList(),
            containsInAnyOrder(Map.of("status", "ok"), Map.of("status", "err"))
        );
        List<Map<String, Object>> matched = rangeQuery("http_requests{status=\"ok\"}", timestamp).evaluate("data.result");
        assertThat(
            matched.stream().map(seriesResult -> seriesResult.get("metric")).toList(),
            containsInAnyOrder(Map.of("__name__", "http_requests", "job", "node", "status", "ok"))
        );
        List<Map<String, Object>> relabeled = rangeQuery(
            "label_replace(count by (status, job) (http_requests), \"code\", \"$1\", \"status\", \"(.*)\")",
            timestamp
        ).evaluate("data.result");
        assertThat(
            relabeled.stream().map(seriesResult -> seriesResult.get("metric")).toList(),
            containsInAnyOrder(Map.of("job", "node", "status", "ok", "code", "ok"), Map.of("job", "node", "status", "err", "code", "err"))
        );

        ObjectPath kept = runEsqlQuery(
            "PROMQL index="
                + DEFAULT_DATA_STREAM
                + " start=\""
                + Instant.ofEpochMilli(timestamp - 60_000L)
                + "\" end=\""
                + Instant.ofEpochMilli(timestamp + 60_000L)
                + "\" step=1m r=(sum by (status) (http_requests)) | WHERE status == \"ok\" | KEEP status, r"
        );
        assertThat(kept.evaluate("columns.0.name"), equalTo("status"));
        List<List<Object>> rows = kept.evaluate("values");
        assertThat(rows.stream().distinct().toList(), equalTo(List.of(List.of("ok", 3.0))));
    }

    /**
     * The label a metric shadows, see {@link #testLabelNamedLikeAMetric}, through the nodes that name a label, and the
     * metric selected next to it. A grouping by a label named like a metric that no series carries, as {@code http_requests}
     * is here, groups by an absent label and not by the value of the metric. Every result is what Prometheus answers over
     * the same samples.
     */
    public void testLabelNamedLikeAMetricReadsAsInPrometheus() throws Exception {
        long timestamp = System.currentTimeMillis();
        sendRemoteWrite("status", Map.of("job", "node"), 1.0, timestamp);
        sendRemoteWrite("status", Map.of("job", "api"), 10.0, timestamp);
        sendRemoteWrite("http_requests", Map.of("job", "node", "status", "ok"), 3.0, timestamp);
        sendRemoteWrite("http_requests", Map.of("job", "node", "status", "err"), 5.0, timestamp);
        sendRemoteWrite("http_requests", Map.of("job", "api", "status", "ok"), 11.0, timestamp);
        Map<String, String> nodeOk = Map.of("__name__", "http_requests", "job", "node", "status", "ok");
        Map<String, String> nodeErr = Map.of("__name__", "http_requests", "job", "node", "status", "err");
        Map<String, String> apiOk = Map.of("__name__", "http_requests", "job", "api", "status", "ok");
        Map<Map<String, String>, Double> byStatus = Map.of(Map.of("status", "ok"), 14.0, Map.of("status", "err"), 5.0);

        assertSeries("sum without (job) (http_requests)", timestamp, byStatus);
        assertSeries("sum without (status) (http_requests)", timestamp, Map.of(Map.of("job", "node"), 8.0, Map.of("job", "api"), 11.0));
        assertSeries(
            "max by (status) (sum by (status, job) (http_requests))",
            timestamp,
            Map.of(Map.of("status", "ok"), 11.0, Map.of("status", "err"), 5.0)
        );
        assertSeries("http_requests{status!=\"ok\"}", timestamp, Map.of(nodeErr, 5.0));
        assertSeries("http_requests{status=~\"o.*\"}", timestamp, Map.of(nodeOk, 3.0, apiOk, 11.0));
        assertSeries("http_requests{status!~\"o.*\"}", timestamp, Map.of(nodeErr, 5.0));
        assertSeries("topk by (status) (1, http_requests)", timestamp, Map.of(apiOk, 11.0, nodeErr, 5.0));
        assertSeries(
            "sum by (status) (http_requests) + sum by (status) (http_requests)",
            timestamp,
            Map.of(Map.of("status", "ok"), 28.0, Map.of("status", "err"), 10.0)
        );
        assertSeries(
            "sum by (job, status) (http_requests) / on (job) group_left sum by (job) (status)",
            timestamp,
            Map.of(
                Map.of("job", "node", "status", "ok"),
                3.0,
                Map.of("job", "node", "status", "err"),
                5.0,
                Map.of("job", "api", "status", "ok"),
                1.1
            )
        );
        assertSeries(
            "count_values by (status) (\"v\", http_requests)",
            timestamp,
            Map.of(Map.of("status", "ok", "v", "3"), 1.0, Map.of("status", "ok", "v", "11"), 1.0, Map.of("status", "err", "v", "5"), 1.0)
        );

        // the metric named like the label carries no such label
        assertSeries(
            "status{status=\"\"}",
            timestamp,
            Map.of(Map.of("__name__", "status", "job", "node"), 1.0, Map.of("__name__", "status", "job", "api"), 10.0)
        );
        assertSeries("status{status!=\"\"}", timestamp, Map.of());
        assertSeries("sum by (status) (status)", timestamp, Map.of(Map.of(), 11.0));

        // no series carries a label named http_requests
        assertSeries("topk by (http_requests) (1, http_requests)", timestamp, Map.of(apiOk, 11.0));
        assertSeries("sum by (http_requests, status) (http_requests)", timestamp, byStatus);
    }

    /** Asserts the series of a range query around {@code timestamp}: the labels and the last value of each. */
    private void assertSeries(String query, long timestamp, Map<Map<String, String>, Double> expected) throws IOException {
        List<Map<String, Object>> result = rangeQuery(query, timestamp).evaluate("data.result");
        Map<Map<String, String>, Double> actual = new HashMap<>();
        for (Map<String, Object> seriesResult : result) {
            @SuppressWarnings("unchecked")
            Map<String, String> metric = (Map<String, String>) seriesResult.get("metric");
            @SuppressWarnings("unchecked")
            List<List<Object>> values = (List<List<Object>>) seriesResult.get("values");
            actual.put(metric, Double.parseDouble((String) values.getLast().get(1)));
        }
        assertThat(query, actual, equalTo(expected));
    }

    private static Map<String, String> series(String cluster, String pod, String region) {
        return Map.of("job", "test_job", "instance", "localhost:9090", "cluster", cluster, "pod", pod, "region", region);
    }

    /** Whether the cluster matches raw operands on their time series metadata, which a release build does not. */
    private static boolean matchesOnTimeSeriesMetadata() throws IOException {
        return clusterHasCapability("POST", "/_query", List.of(), List.of("promql_binary_independent_join")).orElse(false);
    }

    private ObjectPath rangeQuery(String query, long centerTimestamp) throws IOException {
        Request request = prometheusReadRequest(
            "/_prometheus/api/v1/query_range",
            new BasicNameValuePair("query", query),
            new BasicNameValuePair("start", Instant.ofEpochMilli(centerTimestamp - 60_000L).toString()),
            new BasicNameValuePair("end", Instant.ofEpochMilli(centerTimestamp + 60_000L).toString()),
            new BasicNameValuePair("step", "30s")
        );
        return ObjectPath.createFromResponse(client().performRequest(request));
    }

    private void sendRemoteWrite(String metricName, Map<String, String> labels, double value, long timestamp) throws IOException {
        RemoteWrite.TimeSeries.Builder ts = RemoteWrite.TimeSeries.newBuilder().addLabels(label("__name__", metricName));
        labels.forEach((k, v) -> ts.addLabels(label(k, v)));
        ts.addSamples(sample(value, timestamp));
        RemoteWrite.WriteRequest writeRequest = RemoteWrite.WriteRequest.newBuilder().addTimeseries(ts.build()).build();

        Request request = new Request("POST", "/_prometheus/api/v1/write");
        request.setEntity(new ByteArrayEntity(snappyEncode(writeRequest.toByteArray()), ContentType.create("application/x-protobuf")));
        request.setOptions(request.getOptions().toBuilder().addHeader(HttpHeaders.CONTENT_ENCODING, "snappy").build());
        addWriteAuth(request);
        Response response = client().performRequest(request);
        assertThat(response.getStatusLine().getStatusCode(), equalTo(204));
        client().performRequest(new Request("POST", "/" + DEFAULT_DATA_STREAM + "/_refresh"));
    }

    private ObjectPath runEsqlQuery(String query) throws IOException {
        Request request = new Request("POST", "/_query");
        request.setJsonEntity("{\"query\":\"" + query.replace("\"", "\\\"") + "\"}");
        return ObjectPath.createFromResponse(client().performRequest(request));
    }

    private static Map<String, Object> parseJsonObject(String json) throws IOException {
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            return parser.map();
        }
    }
}
