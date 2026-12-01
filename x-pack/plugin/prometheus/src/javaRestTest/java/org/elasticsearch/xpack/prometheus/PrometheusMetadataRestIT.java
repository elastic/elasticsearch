/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.prometheus;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xpack.prometheus.proto.RemoteWrite;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Integration tests for the Prometheus {@code GET /_prometheus/api/v1/metadata} endpoint.
 *
 * <p>Tests focus on high-level HTTP concerns: routing, request/response format, status codes.
 * Detailed plan-building and response-parsing logic is covered by unit tests.
 */
public class PrometheusMetadataRestIT extends AbstractPrometheusRestIT {

    private static final String METRICS_INFO_MAX_TIME_RANGE_SETTING = "esql.query.metrics_info_max_time_range";

    /**
     * Covers: HTTP envelope (status 200, JSON content type, status=="success"), prefix stripping,
     * and entry shape (type, help="", unit="") in a single round-trip.
     */
    public void testMetadataResponse() throws Exception {
        writeMetric("shape_test_metric", Map.of("job", "test"));

        Response response = client().performRequest(metadataRequest());

        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        assertThat(response.getEntity().getContentType().getValue(), containsString("application/json"));

        ObjectPath op = ObjectPath.createFromResponse(response);
        assertThat(op.evaluate("status"), equalTo("success"));

        // Stored as "metrics.shape_test_metric" — the prefix must be stripped in the response
        assertThat(op.evaluate("data.shape_test_metric"), notNullValue());
        assertThat(op.evaluate("data.metrics\\.shape_test_metric"), nullValue());

        // Entry shape
        assertThat(op.evaluate("data.shape_test_metric.0.type"), equalTo("gauge"));
        assertThat(op.evaluate("data.shape_test_metric.0.help"), equalTo(""));
        assertThat(op.evaluate("data.shape_test_metric.0.unit"), equalTo(""));
    }

    public void testLimitTruncatesAndEmitsWarning() throws Exception {
        writeMetric("limit_metric_alpha", Map.of("job", "test"));
        writeMetric("limit_metric_beta", Map.of("job", "test"));

        Request request = metadataRequest();
        request.addParameter("limit", "1");

        ObjectPath op = ObjectPath.createFromResponse(client().performRequest(request));
        assertThat(op.evaluate("status"), equalTo("success"));
        assertThat(op.evaluate("warnings.0"), containsString("truncated"));
        @SuppressWarnings("unchecked")
        Map<String, Object> data = (Map<String, Object>) op.evaluate("data");
        assertThat(data.size(), equalTo(1));
        Map.Entry<String, Object> returnedMetric = data.entrySet().iterator().next();
        assertThat(returnedMetric.getKey(), anyOf(equalTo("limit_metric_alpha"), equalTo("limit_metric_beta")));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> entries = (List<Map<String, Object>>) returnedMetric.getValue();
        assertThat(entries, hasSize(1));
        assertThat(entries.get(0).get("type"), equalTo("gauge"));
        assertThat(entries.get(0).get("help"), equalTo(""));
        assertThat(entries.get(0).get("unit"), equalTo(""));
    }

    public void testCustomIndexVariantRoutes() throws Exception {
        // Write to two different data streams
        writeMetricTo("testapp", "default", "scoped_in_testapp", Map.of("job", "test"));
        writeMetric("generic_only_metric", Map.of("job", "test"));

        // Scope the request to just the testapp data stream
        Request request = new Request("GET", "/_prometheus/metrics-testapp.prometheus-default/api/v1/metadata");
        addReadAuth(request);
        Response response = client().performRequest(request);

        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        ObjectPath op = ObjectPath.createFromResponse(response);
        assertThat(op.evaluate("status"), equalTo("success"));
        assertThat(op.evaluate("data.scoped_in_testapp"), notNullValue());
        @SuppressWarnings("unchecked")
        Map<String, Object> data = (Map<String, Object>) op.evaluate("data");
        assertThat(data, not(hasKey("generic_only_metric")));
    }

    public void testMetricParameterFiltersToSingleMetricName() throws Exception {
        writeMetric("filtered_metric", Map.of("job", "test"));
        writeMetric("other_metric", Map.of("job", "test"));

        Request request = metadataRequest();
        request.addParameter("metric", "filtered_metric");

        ObjectPath op = ObjectPath.createFromResponse(client().performRequest(request));
        assertThat(op.evaluate("status"), equalTo("success"));
        assertThat(op.evaluate("data.filtered_metric"), notNullValue());

        @SuppressWarnings("unchecked")
        Map<String, Object> data = (Map<String, Object>) op.evaluate("data");
        assertThat(data.size(), equalTo(1));
        assertThat(data, not(hasKey("other_metric")));
        assertThat(op.evaluate("data.filtered_metric.0.type"), equalTo("gauge"));
        assertThat(op.evaluate("data.filtered_metric.0.help"), equalTo(""));
        assertThat(op.evaluate("data.filtered_metric.0.unit"), equalTo(""));
    }

    /**
     * The same metric stored in two data streams with different mappings (gauge vs. counter) must
     * surface as two distinct entries under the same metric name in the global metadata response.
     *
     * <p>The counter override only applies to newly created backing indices, so the custom stream is
     * wiped after installing the template. Metadata discovery also lags cluster-state/field-caps
     * briefly after create+refresh, so the final assertion waits with {@code assertBusy}.
     */
    public void testMultipleEntriesForSameMetricAcrossStreams() throws Exception {
        final String customDataStream = "metrics-generic.prometheus-custom";
        // Drop any leftover custom stream from a prior method/iteration so we do not reuse a gauge index.
        wipeDataStream(customDataStream);

        // Write first — the default stream's backing index is created with gauge mapping.
        writeMetric("multi_type_metric", Map.of("job", "test"));

        // Custom template maps all metrics.* as counters; only new backing indices pick this up.
        Request putCustomTemplate = new Request("PUT", "/_component_template/metrics-prometheus@custom");
        putCustomTemplate.setJsonEntity("""
            {
              "template": {
                "mappings": {
                  "dynamic_templates": [
                    {
                      "counter": {
                        "path_match": "metrics.*",
                        "mapping": {
                          "type": "double",
                          "time_series_metric": "counter"
                        }
                      }
                    }
                  ]
                }
              }
            }
            """);
        client().performRequest(putCustomTemplate);

        // Recreate after the template update so the backing index actually maps as counter.
        wipeDataStream(customDataStream);
        writeMetricTo("generic", "custom", "multi_type_metric", Map.of("job", "test"));

        assertBusy(() -> {
            ObjectPath op = ObjectPath.createFromResponse(client().performRequest(metadataRequest()));
            assertThat(op.evaluate("status"), equalTo("success"));

            @SuppressWarnings("unchecked")
            List<Map<String, Object>> entries = (List<Map<String, Object>>) op.evaluate("data.multi_type_metric");
            assertThat(entries, notNullValue());
            assertThat(entries, hasSize(2));
            assertThat(entries.stream().map(e -> (String) e.get("type")).toList(), containsInAnyOrder("gauge", "counter"));
        });
    }

    private void wipeDataStream(String name) throws IOException {
        try {
            client().performRequest(new Request("DELETE", "/_data_stream/" + name));
        } catch (ResponseException e) {
            if (e.getResponse().getStatusLine().getStatusCode() != 404) {
                throw e;
            }
        }
    }

    public void testLimitPerMetricCapsEntriesForSingleMetricName() throws Exception {
        writeMetric("limited_multi_type_metric", Map.of("job", "test"));

        Request putCustomTemplate = new Request("PUT", "/_component_template/metrics-prometheus@custom");
        putCustomTemplate.setJsonEntity("""
            {
              "template": {
                "mappings": {
                  "dynamic_templates": [
                    {
                      "counter": {
                        "path_match": "metrics.*",
                        "mapping": {
                          "type": "double",
                          "time_series_metric": "counter"
                        }
                      }
                    }
                  ]
                }
              }
            }
            """);
        client().performRequest(putCustomTemplate);

        writeMetricTo("generic", "limited", "limited_multi_type_metric", Map.of("job", "test"));

        Request request = metadataRequest();
        request.addParameter("limit_per_metric", "1");

        ObjectPath op = ObjectPath.createFromResponse(client().performRequest(request));
        assertThat(op.evaluate("status"), equalTo("success"));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> entries = (List<Map<String, Object>>) op.evaluate("data.limited_multi_type_metric");
        assertThat(entries, hasSize(1));
        assertThat(entries.get(0).get("type"), anyOf(equalTo("gauge"), equalTo("counter")));
        assertThat(entries.get(0).get("help"), equalTo(""));
        assertThat(entries.get(0).get("unit"), equalTo(""));
    }

    /**
     * A {@code meta.unit} value set in the field mapping must be surfaced in the {@code unit} field
     * of the metadata response. The custom component template is applied to a fresh namespace so
     * its backing index is created with the explicit property mapping.
     */
    public void testUnitFromFieldMetadata() throws Exception {
        Request putCustomTemplate = new Request("PUT", "/_component_template/metrics-prometheus@custom");
        putCustomTemplate.setJsonEntity("""
            {
              "template": {
                "mappings": {
                  "properties": {
                    "metrics": {
                      "properties": {
                        "http_request_duration_seconds": {
                          "type": "double",
                          "time_series_metric": "gauge",
                          "meta": {
                            "unit": "seconds"
                          }
                        }
                      }
                    }
                  }
                }
              }
            }
            """);
        client().performRequest(putCustomTemplate);

        writeMetricTo("generic", "unitns", "http_request_duration_seconds", Map.of("job", "test"));

        ObjectPath op = ObjectPath.createFromResponse(client().performRequest(metadataRequest()));
        assertThat(op.evaluate("status"), equalTo("success"));
        assertThat(op.evaluate("data.http_request_duration_seconds.0.type"), equalTo("gauge"));
        assertThat(op.evaluate("data.http_request_duration_seconds.0.help"), equalTo(""));
        assertThat(op.evaluate("data.http_request_duration_seconds.0.unit"), equalTo("seconds"));
    }

    public void testMetricsExplorerDiscoveryWithDefaultIndexScopeAndMixedMetricsStreams() throws Exception {
        writeMetric(MIXED_METRICS_PROMETHEUS_METRIC, Map.of("job", "prometheus"));
        writeNonPrometheusMetricsDataStream();

        String apiKey = createPrometheusReadApiKey("prometheus-read-view-index-metadata-key", "metrics-*");

        ObjectPath defaultScope = ObjectPath.createFromResponse(
            client().performRequest(metadataRequest("/_prometheus/api/v1/metadata", apiKey))
        );
        ObjectPath prometheusScope = ObjectPath.createFromResponse(
            client().performRequest(metadataRequest("/_prometheus/metrics-*.prometheus-*/api/v1/metadata", apiKey))
        );

        assertThat(defaultScope.evaluate("status"), equalTo("success"));
        assertThat(prometheusScope.evaluate("status"), equalTo("success"));
        assertThat(defaultScope.evaluate("data." + MIXED_METRICS_PROMETHEUS_METRIC), notNullValue());
        assertThat(prometheusScope.evaluate("data." + MIXED_METRICS_PROMETHEUS_METRIC), notNullValue());
    }

    /**
     * The endpoint reads metrics with {@code METRICS_INFO} over a fixed lookback of 24 hours, so the default limit of a day on
     * the time range of that command leaves it alone. A lower limit shortens the lookback: metrics whose only samples are older
     * than the limit are no longer returned, and the response says that the time range was narrowed.
     */
    public void testLowerTimeRangeLimitShortensLookback() throws Exception {
        Instant now = Instant.now();
        Instant threeHoursAgo = now.minus(3, ChronoUnit.HOURS);
        // Start from a new backing index, whose time range is set below to include the older sample
        wipeDefaultStream();
        ingestTestData(
            RemoteWrite.WriteRequest.newBuilder()
                .addTimeseries(singleSampleSeries("lookback_older_metric", threeHoursAgo))
                .addTimeseries(singleSampleSeries("lookback_recent_metric", now))
                .build(),
            threeHoursAgo
        );

        // Default limit: both metrics are in the lookback, and the request fails on a warning
        ObjectPath op = ObjectPath.createFromResponse(client().performRequest(metadataRequest()));
        assertThat(op.evaluate("data.lookback_recent_metric"), notNullValue());
        assertThat(op.evaluate("data.lookback_older_metric"), notNullValue());

        updateClusterSettings(Settings.builder().put(METRICS_INFO_MAX_TIME_RANGE_SETTING, "2h").build());
        try {
            Request request = metadataRequest();
            request.setOptions(request.getOptions().toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
            Response response = client().performRequest(request);

            assertThat(response.getWarnings(), hasItem(containsString("METRICS_INFO and TS_INFO are limited to the most recent [2h]")));
            op = ObjectPath.createFromResponse(response);
            assertThat(op.evaluate("status"), equalTo("success"));
            assertThat(op.evaluate("data.lookback_recent_metric"), notNullValue());
            @SuppressWarnings("unchecked")
            Map<String, Object> data = (Map<String, Object>) op.evaluate("data");
            assertThat(data, not(hasKey("lookback_older_metric")));
        } finally {
            updateClusterSettings(Settings.builder().putNull(METRICS_INFO_MAX_TIME_RANGE_SETTING).build());
        }
    }

    private static RemoteWrite.TimeSeries singleSampleSeries(String metricName, Instant at) {
        return RemoteWrite.TimeSeries.newBuilder()
            .addLabels(label("__name__", metricName))
            .addLabels(label("job", "test"))
            .addSamples(sample(1.0, at.toEpochMilli()))
            .build();
    }

    private Request metadataRequest() {
        return metadataRequest("/_prometheus/api/v1/metadata", readApiKey);
    }

    private Request metadataRequest(String path, String apiKey) {
        return prometheusGetRequest(path, apiKey);
    }
}
