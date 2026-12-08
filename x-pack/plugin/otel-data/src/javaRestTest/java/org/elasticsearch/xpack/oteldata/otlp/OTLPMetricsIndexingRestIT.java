/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.oteldata.otlp;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.exporter.internal.otlp.metrics.MetricsRequestMarshaler;
import io.opentelemetry.exporter.otlp.http.metrics.OtlpHttpMetricExporter;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceResponse;
import io.opentelemetry.sdk.common.Clock;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.InstrumentationScopeInfo;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.DoubleExemplarData;
import io.opentelemetry.sdk.metrics.data.ExponentialHistogramBuckets;
import io.opentelemetry.sdk.metrics.data.HistogramData;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableDoubleExemplarData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableDoublePointData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableExponentialHistogramData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableExponentialHistogramPointData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableGaugeData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableLongPointData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableMetricData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableSumData;
import io.opentelemetry.sdk.resources.Resource;

import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.entity.ContentType;
import org.elasticsearch.Build;
import org.elasticsearch.client.Request;
import org.elasticsearch.common.hash.BufferedMurmur3Hasher;
import org.elasticsearch.test.rest.ObjectPath;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static io.opentelemetry.api.common.AttributeKey.stringKey;
import static io.opentelemetry.sdk.metrics.data.AggregationTemporality.CUMULATIVE;
import static io.opentelemetry.sdk.metrics.data.AggregationTemporality.DELTA;
import static org.elasticsearch.test.rest.ObjectPath.evaluate;
import static org.elasticsearch.xpack.oteldata.otlp.OTLPMetricsIndexingRestIT.Monotonicity.MONOTONIC;
import static org.elasticsearch.xpack.oteldata.otlp.OTLPMetricsIndexingRestIT.Monotonicity.NON_MONOTONIC;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.isA;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class OTLPMetricsIndexingRestIT extends AbstractOTLPIndexingRestIT {

    private OtlpHttpMetricExporter exporter;
    private SdkMeterProvider meterProvider;

    @Override
    protected String otlpEndpointPath() {
        return "/_otlp/v1/metrics";
    }

    @Before
    public void initMetricExporter() throws Exception {
        exporter = OtlpHttpMetricExporter.builder()
            .setEndpoint(getClusterHosts().getFirst().toURI() + "/_otlp/v1/metrics")
            .addHeader("Authorization", "ApiKey " + createApiKey("metrics-*", "exemplars-*"))
            .build();
        meterProvider = SdkMeterProvider.builder()
            .registerMetricReader(
                PeriodicMetricReader.builder(exporter)
                    .setExecutor(Executors.newScheduledThreadPool(0))
                    .setInterval(Duration.ofNanos(Long.MAX_VALUE))
                    .build()
            )
            .build();
    }

    /**
     * Sets the xpack.otel_data.histogram_field_type cluster setting to the provided value.
     */
    private static void setHistogramFieldTypeClusterSetting(String value) throws IOException {
        Request request = new Request("PUT", "/_cluster/settings");
        request.setJsonEntity("""
            {
              "persistent": {
                "xpack.otel_data.histogram_field_type": "$setting"
              }
            }
            """.replace("$setting", value));
        assertOK(client().performRequest(request));
    }

    @After
    public void closeMeterProvider() throws Exception {
        meterProvider.close();
    }

    public void testIngestMetricViaMeterProvider() throws Exception {
        Meter sampleMeter = meterProvider.get("io.opentelemetry.example.metrics");
        long totalMemory = 42;

        sampleMeter.gaugeBuilder("jvm.memory.total")
            .setDescription("Reports JVM memory usage.")
            .setUnit("By")
            .buildWithCallback(result -> result.record(totalMemory, Attributes.empty()));

        var result = meterProvider.shutdown();
        assertThat(result.isSuccess(), is(true));

        refreshMetricsIndices();

        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "@timestamp"), isA(String.class));
        assertThat(evaluate(source, "start_timestamp"), isA(String.class));
        assertThat(evaluate(source, "_metric_names_hash"), isA(String.class));
        assertThat(ObjectPath.<Number>evaluate(source, "metrics.jvm\\.memory\\.total").longValue(), equalTo(totalMemory));
        assertThat(evaluate(source, "unit"), equalTo("By"));
        assertThat(evaluate(source, "scope.name"), equalTo("io.opentelemetry.example.metrics"));
    }

    public void testIngestMetricDataViaMetricExporter() throws Exception {
        long now = Clock.getDefault().now();
        long totalMemory = 42;
        MetricData jvmMemoryMetricData = createLongGauge(TEST_RESOURCE, Attributes.empty(), "jvm.memory.total", totalMemory, "By", now);

        export(List.of(jvmMemoryMetricData));
        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(Instant.parse(evaluate(source, "@timestamp")), equalTo(Instant.ofEpochMilli(TimeUnit.NANOSECONDS.toMillis(now))));
        assertThat(Instant.parse(evaluate(source, "start_timestamp")), equalTo(Instant.ofEpochMilli(TimeUnit.NANOSECONDS.toMillis(now))));
        assertThat(evaluate(source, "_metric_names_hash"), isA(String.class));
        assertThat(ObjectPath.<Number>evaluate(source, "metrics.jvm\\.memory\\.total").longValue(), equalTo(totalMemory));
        assertThat(evaluate(source, "unit"), equalTo("By"));
        assertThat(evaluate(source, "temporality"), equalTo(null));
        assertThat(evaluate(source, "resource.attributes.service\\.name"), equalTo("elasticsearch"));
        assertThat(evaluate(source, "scope.name"), equalTo("io.opentelemetry.example.metrics"));
    }

    public void testGroupingSameGroup() throws Exception {
        long now = Clock.getDefault().now();
        MetricData metric1 = createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "metric1", 42, "By", now);
        // uses an equal but not the same resource to test grouping across resourceMetrics
        MetricData metric2 = createDoubleGauge(TEST_RESOURCE.toBuilder().build(), Attributes.empty(), "metric2", 42, "By", now);

        export(List.of(metric1, metric2));

        ObjectPath path = ObjectPath.createFromResponse(
            client().performRequest(new Request("GET", "metrics-generic.otel-default/_search"))
        );
        assertThat(path.toString(), path.evaluate("hits.total.value"), equalTo(1));
        assertThat(path.evaluate("hits.hits.0._source.metrics"), equalTo(Map.of("metric1", 42.0, "metric2", 42.0)));
        assertThat(path.evaluate("hits.hits.0._source.resource"), equalTo(Map.of("attributes", Map.of("service.name", "elasticsearch"))));
    }

    public void testGroupingDifferentGroup() throws Exception {
        long now = Clock.getDefault().now();
        export(
            List.of(
                createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "metric1", 42, "By", now),
                createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "metric1", 42, "By", now + TimeUnit.MILLISECONDS.toNanos(1)),
                createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "metric1", 42, "", now),
                createDoubleGauge(TEST_RESOURCE, Attributes.of(stringKey("foo"), "bar"), "metric1", 42, "By", now)
            )
        );
        ObjectPath path = search("metrics-generic.otel-default");
        assertThat(path.toString(), path.evaluate("hits.total.value"), equalTo(4));
    }

    public void testStaleTimestampRedirectsToFailureStore() throws Exception {
        long now = Clock.getDefault().now();
        // Default TSDB look_back_time is 2h, so a 3h-old timestamp is outside every writable range.
        long staleTimestamp = now - TimeUnit.HOURS.toNanos(3);
        Request request = new Request("POST", otlpEndpointPath());
        request.setEntity(
            new ByteArrayEntity(
                marshalMetrics(
                    List.of(
                        createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "fresh_gauge", 1.0, "By", now),
                        createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "stale_gauge", 1.0, "By", staleTimestamp)
                    )
                ),
                ContentType.create("application/x-protobuf")
            )
        );
        var response = client().performRequest(request);
        assertOK(response);

        ExportMetricsServiceResponse otlpResponse = ExportMetricsServiceResponse.parseFrom(responseAsBytes(response).array());
        assertThat(otlpResponse.hasPartialSuccess(), equalTo(true));
        assertThat(otlpResponse.getPartialSuccess().getRejectedDataPoints(), equalTo(1L));
        assertThat(otlpResponse.getPartialSuccess().getErrorMessage(), equalTo("Redirected 1 documents to the failure store.\n"));

        refreshMetricsIndices();
        assertOK(client().performRequest(new Request("GET", "metrics-generic.otel-default::failures/_refresh")));

        ObjectPath dataStreamSearch = search("metrics-generic.otel-default::data");
        assertThat(dataStreamSearch.evaluate("hits.total.value"), equalTo(1));

        ObjectPath failureSearch = search("metrics-generic.otel-default::failures");
        assertThat(failureSearch.evaluate("hits.total.value"), equalTo(1));
        assertThat(failureSearch.evaluate("hits.hits.0._source.error.type"), equalTo("timestamp_error"));
    }

    /**
     * Simulates a client retrying a request that was already indexed, e.g. after a timeout.
     * The retry results in version conflicts which should be reported as a warning without rejecting data points.
     */
    public void testRetryOfIndexedDataPointsIsNotRejected() throws Exception {
        long now = Clock.getDefault().now();
        byte[] body = marshalMetrics(
            List.of(
                createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "retried_gauge", 1.0, "By", now),
                createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "retried_gauge", 2.0, "By", now + TimeUnit.MILLISECONDS.toNanos(1))
            )
        );

        Request request = new Request("POST", otlpEndpointPath());
        request.setEntity(new ByteArrayEntity(body, ContentType.create("application/x-protobuf")));
        var response = client().performRequest(request);
        assertOK(response);
        assertThat(ExportMetricsServiceResponse.parseFrom(responseAsBytes(response).array()).hasPartialSuccess(), equalTo(false));

        Request retry = new Request("POST", otlpEndpointPath());
        retry.setEntity(new ByteArrayEntity(body, ContentType.create("application/x-protobuf")));
        var retryResponse = client().performRequest(retry);
        assertOK(retryResponse);
        ExportMetricsServiceResponse otlpResponse = ExportMetricsServiceResponse.parseFrom(responseAsBytes(retryResponse).array());
        assertThat(otlpResponse.hasPartialSuccess(), equalTo(true));
        assertThat(otlpResponse.getPartialSuccess().getRejectedDataPoints(), equalTo(0L));
        assertThat(
            otlpResponse.getPartialSuccess().getErrorMessage(),
            equalTo("Skipped 2 duplicate documents that were already indexed with the same id.\n")
        );

        refreshMetricsIndices();
        ObjectPath path = search("metrics-generic.otel-default");
        assertThat(path.toString(), path.evaluate("hits.total.value"), equalTo(2));
    }

    /**
     * A default or final pipeline on the target must run, whether or not the export would otherwise be batch indexed. The data
     * stream is created upfront because batch indexing only applies to exports into an existing data stream.
     */
    public void testIngestPipeline() throws Exception {
        String pipelineSetting = randomFrom("index.default_pipeline", "index.final_pipeline");
        Request pipeline = new Request("PUT", "_ingest/pipeline/otlp-test-pipeline");
        pipeline.setJsonEntity("""
            {
              "processors": [{ "set": { "field": "pipeline_marker", "value": "$SETTING" } }]
            }""".replace("$SETTING", pipelineSetting));
        assertOK(client().performRequest(pipeline));
        assertOK(client().performRequest(new Request("PUT", "_data_stream/metrics-generic.otel-default")));
        Request settings = new Request("PUT", "metrics-generic.otel-default/_settings");
        settings.setJsonEntity("{\"" + pipelineSetting + "\": \"otlp-test-pipeline\"}");
        assertOK(client().performRequest(settings));

        Request request = new Request("POST", otlpEndpointPath());
        request.setEntity(
            new ByteArrayEntity(
                marshalMetrics(
                    List.of(createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "gauge", 42.0, "By", Clock.getDefault().now()))
                ),
                ContentType.create("application/x-protobuf")
            )
        );
        var response = client().performRequest(request);
        assertOK(response);
        assertThat(ExportMetricsServiceResponse.parseFrom(responseAsBytes(response).array()).hasPartialSuccess(), equalTo(false));

        refreshMetricsIndices();
        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "pipeline_marker"), equalTo(pipelineSetting));
        assertThat(ObjectPath.<Number>evaluate(source, "metrics.gauge").doubleValue(), equalTo(42.0));
    }

    /**
     * A single export whose data points are routed to several data streams, by a data-point attribute and by a scope attribute,
     * writes every data point to its own data stream along with the resource and scope fields of its groups. The data streams are
     * created upfront because batch indexing only applies to exports into existing data streams.
     */
    public void testDataPointsRoutedToSeveralDataStreams() throws Exception {
        for (String dataStream : List.of("metrics-generic.otel-default", "metrics-foo.otel-default", "metrics-bar.otel-default")) {
            assertOK(client().performRequest(new Request("PUT", "_data_stream/" + dataStream)));
        }
        long now = Clock.getDefault().now();
        InstrumentationScopeInfo barScope = InstrumentationScopeInfo.builder("bar-scope")
            .setAttributes(Attributes.of(stringKey("data_stream.dataset"), "bar"))
            .build();
        export(
            List.of(
                createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "generic_gauge", 1.0, "By", now),
                createDoubleGauge(TEST_RESOURCE, Attributes.of(stringKey("data_stream.dataset"), "foo"), "foo_gauge", 2.0, "By", now),
                ImmutableMetricData.createDoubleGauge(
                    TEST_RESOURCE,
                    barScope,
                    "bar_gauge",
                    "",
                    "By",
                    ImmutableGaugeData.create(List.of(ImmutableDoublePointData.create(now, now, Attributes.empty(), 3.0)))
                )
            )
        );

        assertSingleMetricDocument("metrics-generic.otel-default", "generic.otel", TEST_SCOPE.getName(), "generic_gauge", 1.0);
        assertSingleMetricDocument("metrics-foo.otel-default", "foo.otel", TEST_SCOPE.getName(), "foo_gauge", 2.0);
        assertSingleMetricDocument("metrics-bar.otel-default", "bar.otel", "bar-scope", "bar_gauge", 3.0);
    }

    /**
     * OTLP requests require their target to be a data stream, so of an export routed both to a data stream and to an alias of
     * that data stream only the data point routed to the alias is rejected.
     */
    public void testDataPointsRoutedToDataStreamAndItsAlias() throws Exception {
        assertOK(client().performRequest(new Request("PUT", "_data_stream/metrics-generic.otel-default")));
        Request alias = new Request("POST", "_aliases");
        alias.setJsonEntity("""
            {
              "actions": [{ "add": { "index": "metrics-generic.otel-default", "alias": "metrics-generic-alias" } }]
            }""");
        assertOK(client().performRequest(alias));

        long now = Clock.getDefault().now();
        Request request = new Request("POST", otlpEndpointPath());
        request.setEntity(
            new ByteArrayEntity(
                marshalMetrics(
                    List.of(
                        createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "direct_gauge", 1.0, "By", now),
                        createDoubleGauge(
                            TEST_RESOURCE,
                            Attributes.of(stringKey("elasticsearch.index"), "metrics-generic-alias"),
                            "alias_gauge",
                            2.0,
                            "By",
                            now
                        )
                    )
                ),
                ContentType.create("application/x-protobuf")
            )
        );
        var response = client().performRequest(request);
        assertOK(response);
        ExportMetricsServiceResponse otlpResponse = ExportMetricsServiceResponse.parseFrom(responseAsBytes(response).array());
        assertThat(otlpResponse.toString(), otlpResponse.getPartialSuccess().getRejectedDataPoints(), equalTo(1L));
        assertThat(
            otlpResponse.getPartialSuccess().getErrorMessage(),
            containsString("[require_data_stream] request flag is [true] and [metrics-generic-alias] is not a data stream")
        );

        refreshMetricsIndices();
        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        assertThat(ObjectPath.<Number>evaluate(search.evaluate("hits.hits.0._source"), "metrics.direct_gauge").doubleValue(), equalTo(1.0));
    }

    private void assertSingleMetricDocument(String dataStream, String dataset, String scopeName, String metricName, double value)
        throws IOException {
        ObjectPath search = search(dataStream);
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "data_stream.dataset"), equalTo(dataset));
        assertThat(evaluate(source, "resource.attributes.service\\.name"), equalTo("elasticsearch"));
        assertThat(evaluate(source, "scope.name"), equalTo(scopeName));
        assertThat(ObjectPath.<Number>evaluate(source, "metrics." + metricName).doubleValue(), equalTo(value));
    }

    public void testGauge() throws Exception {
        long now = Clock.getDefault().now();
        export(
            List.of(
                createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "double_gauge", 42.0, "By", now),
                createLongGauge(TEST_RESOURCE, Attributes.empty(), "long_gauge", 42, "By", now)
            )
        );
        Map<String, Object> metrics = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(metrics, "double_gauge.type"), equalTo("double"));
        assertThat(evaluate(metrics, "double_gauge.meta.unit"), equalTo("By"));
        assertThat(evaluate(metrics, "double_gauge.time_series_metric"), equalTo("gauge"));
        assertThat(evaluate(metrics, "long_gauge.type"), equalTo("long"));
        assertThat(evaluate(metrics, "long_gauge.meta.unit"), equalTo("By"));
        assertThat(evaluate(metrics, "long_gauge.time_series_metric"), equalTo("gauge"));
    }

    public void testExemplars() throws Exception {
        long dataPointTimestamp = Clock.getDefault().now();
        long exemplarTimestamp = dataPointTimestamp - TimeUnit.MILLISECONDS.toNanos(1);
        SpanContext spanContext = SpanContext.create(
            "00112233445566778899aabbccddeeff",
            "0011223344556677",
            TraceFlags.getSampled(),
            TraceState.getDefault()
        );
        DoubleExemplarData exemplar = ImmutableDoubleExemplarData.create(
            Attributes.of(AttributeKey.longKey("thread.id"), 42L),
            exemplarTimestamp,
            spanContext,
            0.42
        );
        MetricData metric = ImmutableMetricData.createDoubleGauge(
            Resource.create(Attributes.of(stringKey("service.name"), "checkout-service")),
            InstrumentationScopeInfo.create("io.opentelemetry.http"),
            "request.duration",
            "",
            "s",
            ImmutableGaugeData.create(
                List.of(
                    ImmutableDoublePointData.create(
                        dataPointTimestamp,
                        dataPointTimestamp,
                        Attributes.of(stringKey("route"), "/checkout"),
                        1.0,
                        List.of(exemplar, ImmutableDoubleExemplarData.create(Attributes.empty(), exemplarTimestamp, spanContext, 0.43))
                    )
                )
            )
        );

        Request request = new Request("POST", otlpEndpointPath());
        request.setEntity(new ByteArrayEntity(marshalMetrics(List.of(metric)), ContentType.create("application/x-protobuf")));
        var response = client().performRequest(request);
        assertOK(response);
        ExportMetricsServiceResponse otlpResponse = ExportMetricsServiceResponse.parseFrom(responseAsBytes(response).array());
        assertThat(otlpResponse.hasPartialSuccess(), equalTo(true));
        assertThat(otlpResponse.getPartialSuccess().getRejectedDataPoints(), equalTo(0L));
        assertThat(
            otlpResponse.getPartialSuccess().getErrorMessage(),
            equalTo("1 exemplars were dropped due to duplicate timestamps and series identity")
        );
        assertOK(client().performRequest(new Request("GET", "metrics-*,exemplars-*/_refresh")));

        ObjectPath metricSearch = search("metrics-generic.otel-default");
        ObjectPath exemplarSearch = search("exemplars-generic.otel-default");
        assertThat(metricSearch.evaluate("hits.total.value"), equalTo(1));
        assertThat(exemplarSearch.evaluate("hits.total.value"), equalTo(1));
        Map<String, Object> exemplarSource = exemplarSearch.evaluate("hits.hits.0._source");
        assertThat(evaluate(exemplarSource, "data_stream.type"), equalTo("exemplars"));
        assertThat(evaluate(exemplarSource, "resource.attributes.service\\.name"), equalTo("checkout-service"));
        assertThat(evaluate(exemplarSource, "scope.name"), equalTo("io.opentelemetry.http"));
        assertThat(evaluate(exemplarSource, "attributes.route"), equalTo("/checkout"));
        assertThat(evaluate(exemplarSource, "filtered_attributes.thread\\.id"), equalTo(42));
        assertThat(evaluate(exemplarSource, "trace_id"), equalTo("00112233445566778899aabbccddeeff"));
        assertThat(evaluate(exemplarSource, "span_id"), equalTo("0011223344556677"));
        assertThat(evaluate(exemplarSource, "metric_name"), equalTo("request.duration"));
        assertThat(ObjectPath.<Number>evaluate(exemplarSource, "value").doubleValue(), closeTo(0.42, 0.000001));
        assertThat(evaluate(exemplarSource, "_metric_names_hash"), nullValue());

        Map<String, Object> exemplarMapping = evaluate(getMapping("exemplars-generic.otel-default"), "properties");
        assertThat(evaluate(exemplarMapping, "metric_name.type"), equalTo("keyword"));
        assertThat(evaluate(exemplarMapping, "metric_name.time_series_dimension"), equalTo(true));
        assertThat(evaluate(exemplarMapping, "value.type"), equalTo("double"));
    }

    /**
     * The Prometheus {@code query_exemplars} endpoint returns OTLP exemplars, with the dimensions of their series as series labels, and
     * their trace and span ids and filtered attributes as exemplar labels.
     */
    public void testPrometheusQueryExemplars() throws Exception {
        // the query_exemplars endpoint is behind a feature flag that is enabled in snapshot builds only
        assumeTrue("requires a snapshot build", Build.current().isSnapshot());
        long dataPointTimestamp = Clock.getDefault().now();
        long exemplarTimestamp = dataPointTimestamp - TimeUnit.MILLISECONDS.toNanos(1);
        SpanContext spanContext = SpanContext.create(
            "00112233445566778899aabbccddeeff",
            "0011223344556677",
            TraceFlags.getSampled(),
            TraceState.getDefault()
        );
        MetricData metric = ImmutableMetricData.createDoubleGauge(
            Resource.create(Attributes.of(stringKey("service.name"), "checkout-service")),
            InstrumentationScopeInfo.create("io.opentelemetry.http"),
            "request.duration",
            "",
            "s",
            ImmutableGaugeData.create(
                List.of(
                    ImmutableDoublePointData.create(
                        dataPointTimestamp,
                        dataPointTimestamp,
                        Attributes.of(stringKey("route"), "/checkout"),
                        1.0,
                        List.of(
                            ImmutableDoubleExemplarData.create(
                                Attributes.of(AttributeKey.longKey("thread.id"), 42L),
                                exemplarTimestamp,
                                spanContext,
                                0.42
                            )
                        )
                    ),
                    ImmutableDoublePointData.create(
                        dataPointTimestamp,
                        dataPointTimestamp,
                        Attributes.of(stringKey("route"), "/cart"),
                        2.0,
                        List.of(ImmutableDoubleExemplarData.create(Attributes.empty(), exemplarTimestamp, spanContext, 0.84))
                    )
                )
            )
        );
        export(List.of(metric));
        assertOK(client().performRequest(new Request("GET", "metrics-*,exemplars-*/_refresh")));

        Request request = new Request("GET", "/_prometheus/api/v1/query_exemplars");
        request.addParameter("query", "request.duration{route=\"/checkout\"}");
        request.addParameter("start", Instant.ofEpochMilli(TimeUnit.NANOSECONDS.toMillis(exemplarTimestamp) - 60_000).toString());
        request.addParameter("end", Instant.ofEpochMilli(TimeUnit.NANOSECONDS.toMillis(exemplarTimestamp) + 60_000).toString());
        ObjectPath response = ObjectPath.createFromResponse(client().performRequest(request));

        assertThat(response.evaluate("status"), equalTo("success"));
        assertThat(response.evaluate("data"), hasSize(1));
        Map<String, Object> seriesLabels = response.evaluate("data.0.seriesLabels");
        assertThat(seriesLabels, hasEntry("__name__", "request.duration"));
        assertThat(seriesLabels, hasEntry("attributes.route", "/checkout"));
        assertThat(seriesLabels, hasEntry("resource.attributes.service.name", "checkout-service"));
        assertThat(seriesLabels, hasEntry("unit", "s"));
        assertThat(response.evaluate("data.0.exemplars"), hasSize(1));
        assertThat(
            response.evaluate("data.0.exemplars.0.labels"),
            equalTo(Map.of("trace_id", "00112233445566778899aabbccddeeff", "span_id", "0011223344556677", "thread.id", "42"))
        );
        assertThat(response.evaluate("data.0.exemplars.0.value"), equalTo("0.42"));
        assertThat(
            ObjectPath.<Number>evaluate(response.evaluate("data.0.exemplars.0"), "timestamp").doubleValue(),
            closeTo(TimeUnit.NANOSECONDS.toMillis(exemplarTimestamp) / 1000.0, 0.0005)
        );
    }

    public void testCounterTemporality() throws Exception {
        long now = Clock.getDefault().now();
        long interval = TimeUnit.SECONDS.toNanos(10);
        // Export 3 data points at different timestamps for each counter.
        // Cumulative: 10, 30, 60 (monotonically increasing running total)
        // Delta: 10, 20, 30 (per-interval increments)
        export(
            List.of(
                createCounter(TEST_RESOURCE, Attributes.empty(), "cumulative_counter", 10, "By", now - 2 * interval, CUMULATIVE, MONOTONIC),
                createCounter(TEST_RESOURCE, Attributes.empty(), "delta_counter", 10, "By", now - 2 * interval, DELTA, MONOTONIC)
            )
        );
        export(
            List.of(
                createCounter(TEST_RESOURCE, Attributes.empty(), "cumulative_counter", 30, "By", now - interval, CUMULATIVE, MONOTONIC),
                createCounter(TEST_RESOURCE, Attributes.empty(), "delta_counter", 20, "By", now - interval, DELTA, MONOTONIC)
            )
        );
        export(
            List.of(
                createCounter(TEST_RESOURCE, Attributes.empty(), "cumulative_counter", 160, "By", now, CUMULATIVE, MONOTONIC),
                createCounter(TEST_RESOURCE, Attributes.empty(), "delta_counter", 30, "By", now, DELTA, MONOTONIC)
            )
        );

        Map<String, Object> metrics = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(metrics, "cumulative_counter.type"), equalTo("long"));
        assertThat(evaluate(metrics, "cumulative_counter.time_series_metric"), equalTo("counter"));
        assertThat(evaluate(metrics, "delta_counter.type"), equalTo("long"));
        assertThat(evaluate(metrics, "delta_counter.time_series_metric"), equalTo("counter"));

        // Verify temporality is stored as a TSID dimension. TS_INFO warns if the request has no time range, as it then only reads
        // the most recent day.
        Request tsInfoRequest = new Request("POST", "/_query");
        tsInfoRequest.setJsonEntity("""
            {
                "query": "TS metrics-generic.otel-default | TS_INFO | KEEP metric_name, dimensions | SORT metric_name | LIMIT 100",
                "filter": { "range": { "@timestamp": { "gte": "now-1h", "lte": "now" } } }
            }
            """);
        ObjectPath tsInfoResponse = ObjectPath.createFromResponse(client().performRequest(tsInfoRequest));
        List<List<Object>> tsInfoValues = tsInfoResponse.evaluate("values");
        assertThat(tsInfoValues.size(), equalTo(2));
        assertThat((String) tsInfoValues.get(0).get(0), equalTo("metrics.cumulative_counter"));
        assertThat((String) tsInfoValues.get(0).get(1), containsString("\"temporality\":\"cumulative\""));
        assertThat((String) tsInfoValues.get(1).get(0), equalTo("metrics.delta_counter"));
        assertThat((String) tsInfoValues.get(1).get(1), containsString("\"temporality\":\"delta\""));

        // Verify that the index.time_series.temporality_field setting is actually set up correctly
        // by running a temporality dependent ES|QL query
        Request increaseRequest = new Request("POST", "/_query");
        increaseRequest.setJsonEntity("""
            {
                "query": "TS metrics-generic.otel-default \
                    | STATS cumulative = SUM(increase(metrics.cumulative_counter)), delta = SUM(increase(metrics.delta_counter))"
            }
            """);
        ObjectPath increaseResponse = ObjectPath.createFromResponse(client().performRequest(increaseRequest));
        List<List<Object>> increaseValues = increaseResponse.evaluate("values");
        assertThat(increaseValues.size(), equalTo(1));
        assertThat(((Number) increaseValues.get(0).get(0)).longValue(), equalTo(150L));
        assertThat(((Number) increaseValues.get(0).get(1)).longValue(), equalTo(50L));
    }

    public void testCounterMonotonicity() throws Exception {
        long now = Clock.getDefault().now();
        export(
            List.of(
                createCounter(TEST_RESOURCE, Attributes.empty(), "up_down_counter", 42, "By", now, CUMULATIVE, NON_MONOTONIC),
                createCounter(TEST_RESOURCE, Attributes.empty(), "up_down_counter_delta", 42, "By", now, DELTA, NON_MONOTONIC)

            )
        );

        Map<String, Object> metrics = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(metrics, "up_down_counter.type"), equalTo("long"));
        assertThat(evaluate(metrics, "up_down_counter.time_series_metric"), equalTo("gauge"));
        assertThat(evaluate(metrics, "up_down_counter_delta.type"), equalTo("long"));
        assertThat(evaluate(metrics, "up_down_counter_delta.time_series_metric"), equalTo("gauge"));

        // TS_INFO warns if the request has no time range, as it then only reads the most recent day
        Request esqlRequest = new Request("POST", "/_query");
        esqlRequest.setJsonEntity("""
            {
                "query": "TS metrics-generic.otel-default | TS_INFO | KEEP metric_name, dimensions | SORT metric_name | LIMIT 100",
                "filter": { "range": { "@timestamp": { "gte": "now-1h", "lte": "now" } } }
            }
            """);
        ObjectPath esqlResponse = ObjectPath.createFromResponse(client().performRequest(esqlRequest));
        List<List<Object>> values = esqlResponse.evaluate("values");
        assertThat(values.size(), equalTo(2));
        assertThat((String) values.get(0).get(0), equalTo("metrics.up_down_counter"));
        assertThat((String) values.get(0).get(1), containsString("\"temporality\":\"cumulative\""));
        assertThat((String) values.get(1).get(0), equalTo("metrics.up_down_counter_delta"));
        assertThat((String) values.get(1).get(1), containsString("\"temporality\":\"delta\""));
    }

    public void testTemporalityGrouping() throws Exception {
        long now = Clock.getDefault().now();
        export(
            List.of(
                createCounter(TEST_RESOURCE, Attributes.empty(), "same_metric", 10, "By", now, CUMULATIVE, MONOTONIC),
                createCounter(TEST_RESOURCE, Attributes.empty(), "same_metric", 5, "By", now, DELTA, MONOTONIC)
            )
        );

        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.evaluate("hits.total.value"), equalTo(2));
    }

    public void testCumulativeHistogramAsExponentialHistogram() throws Exception {
        long now = Clock.getDefault().now();
        export(List.of(createHistogram(now, "cumulative_histogram", CUMULATIVE, Attributes.empty())));

        Map<String, Object> mappings = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(mappings, "cumulative_histogram.type"), equalTo("exponential_histogram"));
        assertThat(evaluate(mappings, "cumulative_histogram.time_series_metric"), equalTo("histogram"));

        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "temporality"), equalTo("cumulative"));
        assertThat(evaluate(source, "metrics.cumulative_histogram.scale"), equalTo(38));
    }

    public void testCumulativeExponentialHistogramAsExponentialHistogram() throws Exception {
        long now = Clock.getDefault().now();
        export(List.of(createExponentialHistogram(now, "cumulative_exp_histogram", CUMULATIVE, Attributes.empty())));

        Map<String, Object> mappings = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(mappings, "cumulative_exp_histogram.type"), equalTo("exponential_histogram"));
        assertThat(evaluate(mappings, "cumulative_exp_histogram.time_series_metric"), equalTo("histogram"));

        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "temporality"), equalTo("cumulative"));
        assertThat(evaluate(source, "metrics.cumulative_exp_histogram.scale"), equalTo(0));
    }

    public void testCumulativeHistogramDroppedAsTDigest() throws Exception {
        setHistogramFieldTypeClusterSetting("histogram");

        long now = Clock.getDefault().now();
        // gauge is included to force a partial success (otherwise all items are rejected and the exporter treats it as failure)
        export(
            List.of(
                createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "gauge", 1.0, "By", now),
                createHistogram(now, "cumulative_histogram", CUMULATIVE, Attributes.empty())
            )
        );

        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        Map<String, Object> metrics = evaluate(source, "metrics");
        assertThat(metrics.containsKey("gauge"), equalTo(true));
        assertThat(metrics.containsKey("cumulative_histogram"), equalTo(false));
    }

    public void testCumulativeExponentialHistogramDroppedAsTDigest() throws Exception {
        setHistogramFieldTypeClusterSetting("histogram");

        long now = Clock.getDefault().now();
        // gauge is included to force a partial success (otherwise all items are rejected and the exporter treats it as failure)
        export(
            List.of(
                createDoubleGauge(TEST_RESOURCE, Attributes.empty(), "gauge", 1.0, "By", now),
                createExponentialHistogram(now, "cumulative_exp_histogram", CUMULATIVE, Attributes.empty())
            )
        );

        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        Map<String, Object> metrics = evaluate(source, "metrics");
        assertThat(metrics.containsKey("gauge"), equalTo(true));
        assertThat(metrics.containsKey("cumulative_exp_histogram"), equalTo(false));
    }

    public void testDeltaExponentialHistogramsAsTDigest() throws Exception {
        setHistogramFieldTypeClusterSetting("histogram");

        long now = Clock.getDefault().now();
        export(List.of(createExponentialHistogram(now, "exponential_histogram", DELTA, Attributes.empty())));

        Map<String, Object> mappings = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(mappings, "exponential_histogram.type"), equalTo("histogram"));
        assertThat(evaluate(mappings, "exponential_histogram.time_series_metric"), equalTo("histogram"));

        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "temporality"), equalTo("delta"));
        assertThat(evaluate(source, "metrics.exponential_histogram.counts"), equalTo(List.of(2, 1, 10, 1, 2)));
        assertThat(evaluate(source, "metrics.exponential_histogram.values"), equalTo(List.of(-3.0, -1.5, 0.0, 1.5, 3.0)));
    }

    public void testDeltaExponentialHistogramsAsExponentialHistogram() throws Exception {
        long now = Clock.getDefault().now();
        export(List.of(createExponentialHistogram(now, "exponential_histogram", DELTA, Attributes.empty())));

        Map<String, Object> mappings = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(mappings, "exponential_histogram.type"), equalTo("exponential_histogram"));
        assertThat(evaluate(mappings, "exponential_histogram.time_series_metric"), equalTo("histogram"));

        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "temporality"), equalTo("delta"));
        assertThat(evaluate(source, "metrics.exponential_histogram.scale"), equalTo(0));
        assertThat(evaluate(source, "metrics.exponential_histogram.zero.count"), equalTo(10));
        assertThat(evaluate(source, "metrics.exponential_histogram.positive.indices"), equalTo(List.of(0, 1)));
        assertThat(evaluate(source, "metrics.exponential_histogram.positive.counts"), equalTo(List.of(1, 2)));
        assertThat(evaluate(source, "metrics.exponential_histogram.negative.indices"), equalTo(List.of(0, 1)));
        assertThat(evaluate(source, "metrics.exponential_histogram.negative.counts"), equalTo(List.of(1, 2)));
        assertThat(evaluate(source, "metrics.exponential_histogram.sum"), equalTo(10.0));
        assertThat(evaluate(source, "metrics.exponential_histogram.min"), equalTo(-2.5));
        assertThat(evaluate(source, "metrics.exponential_histogram.max"), equalTo(2.5));
    }

    public void testExponentialHistogramsAsAggregateMetricDouble() throws Exception {
        long now = Clock.getDefault().now();
        export(
            List.of(
                createExponentialHistogram(
                    now,
                    "exponential_histogram_summary",
                    DELTA,
                    Attributes.of(
                        AttributeKey.stringArrayKey("elasticsearch.mapping.hints"),
                        List.of("aggregate_metric_double", "_doc_count")
                    )
                )
            )
        );

        Map<String, Object> mappings = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(mappings, "exponential_histogram_summary.type"), equalTo("aggregate_metric_double"));

        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "temporality"), equalTo("delta"));
        assertThat(evaluate(source, "_doc_count"), equalTo(16));
        assertThat(evaluate(source, "metrics.exponential_histogram_summary.value_count"), equalTo(16));
        assertThat(evaluate(source, "metrics.exponential_histogram_summary.sum"), equalTo(10.0));
    }

    public void testDeltaHistogramAsTDigest() throws Exception {
        setHistogramFieldTypeClusterSetting("histogram");

        long now = Clock.getDefault().now();
        export(List.of(createHistogram(now, "histogram", DELTA, Attributes.empty())));

        Map<String, Object> mappings = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(mappings, "histogram.type"), equalTo("histogram"));
        assertThat(evaluate(mappings, "histogram.time_series_metric"), equalTo("histogram"));

        // Get document and check values/counts array
        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "temporality"), equalTo("delta"));
        assertThat(evaluate(source, "metrics.histogram.counts"), equalTo(List.of(1, 2, 3, 4, 5, 6)));
        List<Double> values = evaluate(source, "metrics.histogram.values");
        assertThat(values, equalTo(List.of(1.0, 3.0, 5.0, 7.0, 9.0, 10.0)));
    }

    public void testDeltaHistogramsAsExponentialHistogram() throws Exception {
        long now = Clock.getDefault().now();
        export(List.of(createHistogram(now, "histogram", DELTA, Attributes.empty())));

        Map<String, Object> mappings = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(mappings, "histogram.type"), equalTo("exponential_histogram"));
        assertThat(evaluate(mappings, "histogram.time_series_metric"), equalTo("histogram"));

        // Get document and check values/counts array
        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "temporality"), equalTo("delta"));
        assertThat(evaluate(source, "metrics.histogram.scale"), equalTo(38)); // ExponentialHistogram.MAX_SCALE
        assertThat(evaluate(source, "metrics.histogram.zero"), equalTo(null));
        assertThat(
            evaluate(source, "metrics.histogram.positive.indices"),
            equalTo(List.of(-274877906945L, 435671174782L, 638246734797L, 771679845024L, 871342349565L, 913124641741L, 1234711177419L))
        );
        assertThat(evaluate(source, "metrics.histogram.positive.counts"), equalTo(List.of(1, 2, 3, 4, 5, 5, 1)));
        assertThat(evaluate(source, "metrics.histogram.negative"), equalTo(null));
        assertThat(evaluate(source, "metrics.histogram.sum"), equalTo(10.0));
        assertThat(evaluate(source, "metrics.histogram.min"), equalTo(0.5));
        assertThat(evaluate(source, "metrics.histogram.max"), equalTo(22.5));
    }

    public void testHistogramAsAggregateMetricDouble() throws Exception {
        long now = Clock.getDefault().now();
        export(
            List.of(
                createHistogram(
                    now,
                    "histogram_summary",
                    DELTA,
                    Attributes.of(
                        AttributeKey.stringArrayKey("elasticsearch.mapping.hints"),
                        List.of("aggregate_metric_double", "_doc_count")
                    )
                )
            )
        );

        Map<String, Object> metrics = evaluate(getMapping("metrics-generic.otel-default"), "properties.metrics.properties");
        assertThat(evaluate(metrics, "histogram_summary.type"), equalTo("aggregate_metric_double"));

        ObjectPath search = search("metrics-generic.otel-default");
        assertThat(search.toString(), search.evaluate("hits.total.value"), equalTo(1));
        var source = search.evaluate("hits.hits.0._source");
        assertThat(evaluate(source, "temporality"), equalTo("delta"));
        assertThat(evaluate(source, "_doc_count"), equalTo(21));
        assertThat(evaluate(source, "metrics.histogram_summary.value_count"), equalTo(21));
        assertThat(evaluate(source, "metrics.histogram_summary.sum"), equalTo(10.0));
    }

    public void testTsidForBulkIsSame() throws Exception {
        assertTsidForBulkIsSame("By");
    }

    public void testTsidForBulkIsSameWithoutUnit() throws Exception {
        // the unit is omitted from the document when empty, so it must not contribute to the _tsid either
        assertTsidForBulkIsSame("");
    }

    private void assertTsidForBulkIsSame(String unit) throws Exception {
        // This test is to ensure that the _tsid is the same when indexing via a bulk request or OTLP.
        long now = Clock.getDefault().now();

        export(
            List.of(
                createDoubleGauge(
                    TEST_RESOURCE,
                    Attributes.builder()
                        .put("string", "foo")
                        .put("string_array", "foo", "bar", "baz")
                        .put("boolean", true)
                        .put("long", 42L)
                        .put("double", 42.0)
                        .put("host.ip", "127.0.0.1")
                        .build(),
                    "metric",
                    42,
                    unit,
                    now
                )
            )
        );
        BufferedMurmur3Hasher hasher = new BufferedMurmur3Hasher(0);
        hasher.addString("metric");
        String metricNamesHash = Long.toHexString(hasher.digestHash().hashCode());
        // Index the same metric via a bulk request
        Request bulkRequest = new Request("POST", "metrics-generic.otel-default/_bulk?refresh");
        bulkRequest.setJsonEntity(
            "{\"create\":{}}\n"
                + """
                    {
                        "@timestamp": $time,
                        "start_timestamp": $time,
                        "data_stream": {
                            "type": "metrics",
                            "dataset": "generic.otel",
                            "namespace": "default"
                        },
                        "_metric_names_hash": "$metric_names_hash",
                        "metrics": {
                            "metric": 42.0
                        },
                        "attributes": {
                            "string": "foo",
                            "string_array": ["foo", "bar", "baz"],
                            "boolean": true,
                            "long": 42,
                            "double": 42.0,
                            "host.ip": "127.0.0.1"
                        },
                        "resource": {
                            "attributes": {
                                "service.name": "elasticsearch"
                            }
                        },
                        "scope": {
                            "name": "io.opentelemetry.example.metrics"
                        }$unit
                    }
                    """.replace("\n", "")
                    .replace("$time", Long.toString(TimeUnit.NANOSECONDS.toMillis(now) + 1))
                    .replace("$metric_names_hash", metricNamesHash)
                    .replace("$unit", unit.isEmpty() ? "" : ",\"unit\": \"" + unit + "\"")
                + "\n"
        );
        assertThat(ObjectPath.createFromResponse(client().performRequest(bulkRequest)).evaluate("errors"), equalTo(false));

        ObjectPath searchResponse = ObjectPath.createFromResponse(
            client().performRequest(new Request("GET", "metrics-generic.otel-default/_search?docvalue_fields=_tsid"))
        );
        assertThat(searchResponse.evaluate("hits.total.value"), equalTo(2));
        assertThat(searchResponse.evaluate("hits.hits.0.fields._tsid"), equalTo(searchResponse.evaluate("hits.hits.1.fields._tsid")));
    }

    public void testTsidForBulkIsSameDeltaCounter() throws Exception {
        long now = Clock.getDefault().now();

        export(List.of(createCounter(TEST_RESOURCE, Attributes.of(stringKey("string"), "foo"), "metric", 42, "By", now, DELTA, MONOTONIC)));
        BufferedMurmur3Hasher hasher = new BufferedMurmur3Hasher(0);
        hasher.addString("metric");
        String metricNamesHash = Long.toHexString(hasher.digestHash().hashCode());
        Request bulkRequest = new Request("POST", "metrics-generic.otel-default/_bulk?refresh");
        bulkRequest.setJsonEntity(
            "{\"create\":{}}\n"
                + """
                    {
                        "@timestamp": $time,
                        "start_timestamp": $time,
                        "data_stream": {
                            "type": "metrics",
                            "dataset": "generic.otel",
                            "namespace": "default"
                        },
                        "_metric_names_hash": "$metric_names_hash",
                        "temporality": "delta",
                        "metrics": {
                            "metric": 42
                        },
                        "attributes": {
                            "string": "foo"
                        },
                        "resource": {
                            "attributes": {
                                "service.name": "elasticsearch"
                            }
                        },
                        "scope": {
                            "name": "io.opentelemetry.example.metrics"
                        },
                        "unit": "By"
                    }
                    """.replace("\n", "")
                    .replace("$time", Long.toString(TimeUnit.NANOSECONDS.toMillis(now) + 1))
                    .replace("$metric_names_hash", metricNamesHash)
                + "\n"
        );
        assertThat(ObjectPath.createFromResponse(client().performRequest(bulkRequest)).evaluate("errors"), equalTo(false));

        ObjectPath searchResponse = ObjectPath.createFromResponse(
            client().performRequest(new Request("GET", "metrics-generic.otel-default/_search?docvalue_fields=_tsid"))
        );
        assertThat(searchResponse.evaluate("hits.total.value"), equalTo(2));
        assertThat(searchResponse.evaluate("hits.hits.0.fields._tsid"), equalTo(searchResponse.evaluate("hits.hits.1.fields._tsid")));
    }

    private static Map<String, Object> getMapping(String target) throws IOException {
        Map<String, Object> mappings = ObjectPath.createFromResponse(client().performRequest(new Request("GET", target + "/_mapping")))
            .evaluate("");
        assertThat(mappings, aMapWithSize(1));
        Map<String, Object> mapping = evaluate(mappings.values().iterator().next(), "mappings");
        assertThat(mapping, not(anEmptyMap()));
        return mapping;
    }

    private void export(List<MetricData> metrics) throws Exception {
        CompletableResultCode result = exporter.export(metrics).join(10, TimeUnit.SECONDS);
        Throwable failure = result.getFailureThrowable();
        if (failure instanceof Exception e) {
            throw e;
        } else if (failure != null) {
            throw new RuntimeException("Failed to export metrics", failure);
        }
        assertThat(result.isSuccess(), is(true));
        refreshMetricsIndices();
    }

    private static void refreshMetricsIndices() throws IOException {
        assertOK(client().performRequest(new Request("GET", "metrics-*/_refresh")));
    }

    private static byte[] marshalMetrics(List<MetricData> metrics) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        MetricsRequestMarshaler.create(metrics).writeBinaryTo(out);
        return out.toByteArray();
    }

    private static MetricData createDoubleGauge(
        Resource resource,
        Attributes attributes,
        String name,
        double value,
        String unit,
        long timeEpochNanos
    ) {
        return ImmutableMetricData.createDoubleGauge(
            resource,
            TEST_SCOPE,
            name,
            "Your description could be here.",
            unit,
            ImmutableGaugeData.create(List.of(ImmutableDoublePointData.create(timeEpochNanos, timeEpochNanos, attributes, value)))
        );
    }

    private static MetricData createLongGauge(
        Resource resource,
        Attributes attributes,
        String name,
        long value,
        String unit,
        long timeEpochNanos
    ) {
        return ImmutableMetricData.createLongGauge(
            resource,
            TEST_SCOPE,
            name,
            "Your description could be here.",
            unit,
            ImmutableGaugeData.create(List.of(ImmutableLongPointData.create(timeEpochNanos, timeEpochNanos, attributes, value)))
        );
    }

    private static MetricData createCounter(
        Resource resource,
        Attributes attributes,
        String name,
        long value,
        String unit,
        long timeEpochNanos,
        AggregationTemporality temporality,
        Monotonicity monotonicity
    ) {
        return ImmutableMetricData.createLongSum(
            resource,
            TEST_SCOPE,
            name,
            "Your description could be here.",
            unit,
            ImmutableSumData.create(
                monotonicity.isMonotonic(),
                temporality,
                List.of(ImmutableLongPointData.create(timeEpochNanos, timeEpochNanos, attributes, value))
            )
        );
    }

    // this is just to enhance readability of the createCounter calls (avoid boolean parameter)
    enum Monotonicity {
        MONOTONIC(true),
        NON_MONOTONIC(false);

        private final boolean monotonic;

        Monotonicity(boolean monotonic) {
            this.monotonic = monotonic;
        }

        public boolean isMonotonic() {
            return monotonic;
        }
    }

    private static MetricData createHistogram(long timeEpochNanos, String name, AggregationTemporality temporality, Attributes attributes) {
        return ImmutableMetricData.createDoubleHistogram(
            TEST_RESOURCE,
            TEST_SCOPE,
            name,
            "Histogram Test",
            "ms",
            HistogramData.create(
                temporality,
                List.of(
                    HistogramPointData.create(
                        timeEpochNanos,
                        timeEpochNanos,
                        attributes,
                        10,
                        true,
                        0.5,
                        true,
                        22.5,
                        List.of(2.0, 4.0, 6.0, 8.0, 10.0),
                        List.of(1L, 2L, 3L, 4L, 5L, 6L)
                    )
                )
            )
        );
    }

    private static MetricData createExponentialHistogram(
        long timeEpochNanos,
        String name,
        AggregationTemporality temporality,
        Attributes attributes
    ) {
        return ImmutableMetricData.createExponentialHistogram(
            TEST_RESOURCE,
            TEST_SCOPE,
            name,
            "Exponential Histogram Test",
            "ms",
            ImmutableExponentialHistogramData.create(
                temporality,
                List.of(
                    ImmutableExponentialHistogramPointData.create(
                        0,
                        10,
                        10,
                        true,
                        -2.5,
                        true,
                        2.5,
                        ExponentialHistogramBuckets.create(0, 0, List.of(1L, 2L)),
                        ExponentialHistogramBuckets.create(0, 0, List.of(1L, 2L)),
                        timeEpochNanos,
                        timeEpochNanos,
                        attributes,
                        List.of()
                    )
                )
            )
        );
    }
}
