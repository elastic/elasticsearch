/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.oteldata.otlp;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.exporter.otlp.http.metrics.OtlpHttpMetricExporter;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceResponse;
import io.opentelemetry.proto.common.v1.AnyValue;
import io.opentelemetry.proto.common.v1.ArrayValue;
import io.opentelemetry.proto.common.v1.InstrumentationScope;
import io.opentelemetry.proto.common.v1.KeyValue;
import io.opentelemetry.proto.metrics.v1.AggregationTemporality;
import io.opentelemetry.proto.metrics.v1.ExponentialHistogram;
import io.opentelemetry.proto.metrics.v1.ExponentialHistogramDataPoint;
import io.opentelemetry.proto.metrics.v1.Gauge;
import io.opentelemetry.proto.metrics.v1.Histogram;
import io.opentelemetry.proto.metrics.v1.HistogramDataPoint;
import io.opentelemetry.proto.metrics.v1.Metric;
import io.opentelemetry.proto.metrics.v1.NumberDataPoint;
import io.opentelemetry.proto.metrics.v1.ResourceMetrics;
import io.opentelemetry.proto.metrics.v1.ScopeMetrics;
import io.opentelemetry.proto.metrics.v1.Sum;
import io.opentelemetry.proto.metrics.v1.Summary;
import io.opentelemetry.proto.metrics.v1.SummaryDataPoint;
import io.opentelemetry.proto.resource.v1.Resource;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.InstrumentationScopeInfo;
import io.opentelemetry.sdk.metrics.data.DoublePointData;
import io.opentelemetry.sdk.metrics.data.ExponentialHistogramPointData;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.data.SummaryPointData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableDoublePointData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableExponentialHistogramBuckets;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableExponentialHistogramData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableExponentialHistogramPointData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableGaugeData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableHistogramData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableHistogramPointData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableLongPointData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableMetricData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableSumData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableSummaryData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableSummaryPointData;

import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.entity.ContentType;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.FeatureFlag;
import org.elasticsearch.test.cluster.LogType;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static io.opentelemetry.sdk.metrics.data.AggregationTemporality.CUMULATIVE;
import static io.opentelemetry.sdk.metrics.data.AggregationTemporality.DELTA;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Integration test that sends identical OTLP metric payloads to two data streams: one using the traditional
 * doc-mode (XContent) indexing path and one using the ESCF (columnar batch) path. The cluster-level
 * {@code indices.batch_indexing} setting is enabled at startup, and the exports to the doc-mode stream are sent with
 * {@code xpack.metrics.batch_indexing.enabled} turned off, which makes the OTLP endpoint fall back to the XContent path.
 * Verifies that both streams produce byte-for-byte equivalent documents when sorted by {@code @timestamp} and
 * {@code _tsid}.
 *
 * <p>Specifically this test guards the contract that
 * {@link org.elasticsearch.cluster.routing.ColumnarTsidCalculator} (used on the ESCF path) and the
 * per-document tsid funnels in {@code otlp/tsid/} (used on the doc path) assign the same {@code _tsid}
 * to every time series, because in TSDB the document {@code _id} is derived from {@code _tsid + @timestamp}.
 *
 * <p>Per-shard doc-count equality across the two three-shard streams further validates that both paths
 * route documents to the same shards.
 *
 * <p>Attributes are entirely random: which keys exist at each level, which shape from {@link AttributeShape}
 * each key uses, which subset of keys each series carries (possibly none) and their values. The payload is
 * sent in two ways, one per test:
 * <ul>
 *   <li>{@link #testProtobufPayloads()} builds OTLP protobuf directly, which can express every shape.</li>
 *   <li>{@link #testSdkPayloads()} goes end to end through the OpenTelemetry SDK's exporter, as real clients do.
 *       Its {@code Attributes} API can only express {@link #SDK_SHAPES}, but it provides a real end-to-end test.</li>
 * </ul>
 *
 * <p>Metrics use every OTLP point type (see {@link MetricType}), with random mapping hints and a random
 * {@code xpack.otel_data.histogram_field_type}, so every histogram encoding is covered. In these two tests a metric name
 * keeps its type for the whole run; {@link #testConflictingMetricTypes()} covers a name whose type changes.
 *
 * <p>Because a single unsupported value makes the whole export fall back to doc mode — which would make this
 * comparison pass vacuously — all tests also assert that the ESCF path was genuinely taken. Likewise, they assert
 * that the doc-mode exports didn't take it, which would happen if {@code xpack.metrics.batch_indexing.enabled} were
 * ignored; see {@link #countEscfBatches()}.
 */
public class OTLPMetricsEscfComparisonRestIT extends ESRestTestCase {

    private static final Logger logger = LogManager.getLogger(OTLPMetricsEscfComparisonRestIT.class);

    // Dataset base names passed as the data_stream.dataset resource attribute.
    // TargetIndex.sanitizeDataset appends ".otel" automatically, so "docmode" → "docmode.otel"
    // and the resulting data-stream names are metrics-docmode.otel-default / metrics-escf.otel-default.
    private static final String DOCMODE_DATASET = "docmode";
    private static final String ESCF_DATASET = "escf";
    private static final String DOCMODE_STREAM = "metrics-docmode.otel-default";
    private static final String ESCF_STREAM = "metrics-escf.otel-default";
    /** The hook of the managed {@code metrics-otel@template} that the test adjusts the backing indices of both streams with. */
    private static final String CUSTOM_COMPONENT_TEMPLATE = "metrics-otel@custom";

    private static final String SCOPE_NAME = "io.opentelemetry.escf.comparison.test";
    private static final String SCOPE_VERSION = "1.0.0";

    /** Logged by {@link org.elasticsearch.xpack.oteldata.otlp.OTLPMetricsTransportAction} once per ESCF export. */
    private static final String ESCF_BATCH_LOG = "built ESCF batches of";
    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .feature(FeatureFlag.BATCH_INDEXING)
        .feature(FeatureFlag.INDEX_DIMENSIONS_TSID_OPTIMIZATION_FEATURE_FLAG)
        .setting("xpack.license.self_generated.type", "trial")
        .setting("xpack.security.enabled", "false")
        .setting("xpack.ml.enabled", "false")
        .setting("xpack.watcher.enabled", "false")
        .setting("indices.batch_indexing", "true")
        // The coordinator logs which path each OTLP export took; countEscfBatches reads it back.
        .setting("logger.org.elasticsearch.xpack.oteldata.otlp.OTLPMetricsTransportAction", "TRACE")
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    // Shared across all iterations: created on the first @Before, shut down in @AfterClass.
    // Templates are also installed once and deleted in @AfterClass.
    private static OtlpHttpMetricExporter sdkExporter;
    private static volatile boolean classSetupDone = false;

    private static final String HISTOGRAM_FIELD_TYPE_SETTING = "xpack.otel_data.histogram_field_type";
    private static final String METRICS_BATCH_INDEXING_SETTING = "xpack.metrics.batch_indexing.enabled";
    private static final String BATCH_INDEXING_KILL_SWITCH_SETTING = "indices.batch_indexing";
    /** The value of {@link #HISTOGRAM_FIELD_TYPE_SETTING} for the current iteration, randomised in {@link #setup()}. */
    private static String histogramFieldType;

    /**
     * Skip ESRestTestCase's between-iteration cluster wipe (wipeCluster, resetFeatureStates, etc.).
     * We manage our own cleanup — data streams are deleted in {@link #teardown()}, templates and the
     * exporter are torn down in {@link #teardownClass()}.
     */
    @Override
    protected boolean preserveClusterUponCompletion() {
        return true;
    }

    @AfterClass
    public static void teardownClass() throws Exception {
        classSetupDone = false;
        if (sdkExporter != null) {
            sdkExporter.shutdown();
            sdkExporter = null;
        }
        try {
            client().performRequest(new Request("DELETE", "_component_template/" + CUSTOM_COMPONENT_TEMPLATE));
        } catch (Exception ignored) {}
        try {
            updateClusterSettings(Settings.builder().putNull(HISTOGRAM_FIELD_TYPE_SETTING).putNull(METRICS_BATCH_INDEXING_SETTING).build());
        } catch (Exception ignored) {}
        deleteDataStreams();
    }

    @Before
    public void setup() throws Exception {
        // Drop leftover data streams from a previous iteration (no-op on first run).
        // This prevents segments from accumulating across iterations
        deleteDataStreams();

        if (classSetupDone == false) {
            // Wait for OTel managed templates to be installed by the plugin.
            assertBusy(() -> assertOK(client().performRequest(new Request("GET", "_index_template/metrics-otel@template"))));

            // Build the exporter once. Security is disabled so no auth header is needed.
            String firstHost = cluster.getHttpAddresses().split(",")[0].trim();
            sdkExporter = OtlpHttpMetricExporter.builder().setEndpoint("http://" + firstHost + "/_otlp/v1/metrics").build();

            classSetupDone = true;
        }

        // Both streams are populated under the same setting, which decides how histograms without mapping hints are stored.
        histogramFieldType = randomFrom("histogram", "exponential_histogram");
        updateClusterSettings(Settings.builder().put(HISTOGRAM_FIELD_TYPE_SETTING, histogramFieldType).build());
    }

    @After
    public void teardown() {
        deleteDataStreams();
    }

    private static void deleteDataStreams() {
        for (String ds : List.of(DOCMODE_STREAM, ESCF_STREAM)) {
            try {
                client().performRequest(new Request("DELETE", "_data_stream/" + ds));
                logger.info("Deleted data stream [{}]", ds);
            } catch (Exception e) {
                logger.debug("Could not delete data stream [{}] (may not exist yet): {}", ds, e.getMessage());
            }
        }
    }

    /** Sends payloads built as OTLP protobuf directly, which can carry every {@link AttributeShape}. */
    public void testProtobufPayloads() throws Exception {
        assertEscfMatchesDocMode(
            randomWorkload(EnumSet.allOf(AttributeShape.class)),
            OTLPMetricsEscfComparisonRestIT::exportProto,
            Bypass.NONE
        );
    }

    /** Sends payloads end to end through the OpenTelemetry SDK's exporter, limited to {@link #SDK_SHAPES}. */
    public void testSdkPayloads() throws Exception {
        assertEscfMatchesDocMode(randomWorkload(SDK_SHAPES), OTLPMetricsEscfComparisonRestIT::exportSdk, Bypass.NONE);
    }

    /**
     * Time series indices with stored {@code _source} don't support batch indexing, because the batch path doesn't keep the
     * key order of {@code _source}. It doesn't matter in our case because there is no user source, as the data comes from OTLP protos.
     * However, we use this to ensure that {@link IndexSettings#isBatchIndexingSupported()} is actually respected.
     */
    public void testStoredSourceBypassesBatchIndexing() throws Exception {
        assertEscfMatchesDocMode(
            randomWorkload(EnumSet.allOf(AttributeShape.class)),
            OTLPMetricsEscfComparisonRestIT::exportProto,
            Bypass.STORED_SOURCE
        );
    }

    /**
     * {@code indices.batch_indexing} is the kill switch for every ingestion path, so with it turned off, exports must take the
     * doc-mode path even though batch indexing is enabled for metrics.
     */
    public void testKillSwitchBypassesBatchIndexing() throws Exception {
        assertEscfMatchesDocMode(
            randomWorkload(EnumSet.allOf(AttributeShape.class)),
            OTLPMetricsEscfComparisonRestIT::exportProto,
            Bypass.KILL_SWITCH
        );
    }

    /**
     * Sends two data points of one series under the same metric name, each with a random metric type, at consecutive
     * timestamps, either in one export or in two. Depending on the two types, the second document maps cleanly, is coerced,
     * has its value ignored as malformed ({@code index.mapping.ignore_malformed} is set by {@code metrics-otel@mappings}) or
     * is flattened into new leaf fields under the {@code metrics} passthrough object. Whichever happens, both paths must
     * return the same OTLP responses and end up with the same documents and mappings.
     *
     * <p>The documents are written to single-shard streams. Data points without a temporality (gauges, summaries) and
     * with one form separate series, which on several shards would be indexed concurrently: whichever shard's dynamic
     * mapping update reaches the master first would decide the field type, and with {@code ignore_malformed} the other
     * document would still be indexed. On a single shard the documents are indexed in order, so the first document always
     * determines the mapping the second one is checked against.
     */
    public void testConflictingMetricTypes() throws Exception {
        String metricName = "metric.conflict";
        List<MetricSpec> specs = List.of(randomMetricSpec(metricName, true), randomMetricSpec(metricName, true));
        boolean singleExport = randomBoolean();
        List<AttributeShape> shapes = List.copyOf(EnumSet.allOf(AttributeShape.class));
        List<KeyValue> resourceAttributes = randomAttributes(randomAttributeSchema("test.resource", shapes));
        List<KeyValue> scopeAttributes = randomAttributes(randomAttributeSchema("test.scope", shapes));
        List<KeyValue> dataPointAttributes = randomAttributes(randomAttributeSchema("test.datapoint", shapes));
        long firstTimestamp = TimeUnit.MILLISECONDS.toNanos(System.currentTimeMillis()) - TimeUnit.MINUTES.toNanos(2);
        logger.info("conflicting metric types {}, single export [{}]", specs, singleExport);

        createDataStreams(1, false);
        Map<String, List<ExportResult>> results = new HashMap<>();
        int escfBatchesBefore = countEscfBatches();
        for (String dataset : List.of(DOCMODE_DATASET, ESCF_DATASET)) {
            boolean escf = dataset.equals(ESCF_DATASET);
            setMetricsBatchIndexing(escf);
            if (escf) {
                assertThat("no doc-mode export may be written as an ESCF batch", countEscfBatches(), equalTo(escfBatchesBefore));
            }
            List<ResourceMetrics> resourceMetrics = new ArrayList<>(specs.size());
            for (int i = 0; i < specs.size(); i++) {
                long[] timestamps = { firstTimestamp + TimeUnit.SECONDS.toNanos(5L * i) };
                Metric metric = buildMetric(specs.get(i), List.of(dataPointAttributes), timestamps, i);
                resourceMetrics.add(buildResourceMetrics(dataset, resourceAttributes, scopeAttributes, metric));
            }
            List<ExportResult> datasetResults = new ArrayList<>();
            if (singleExport) {
                datasetResults.add(sendProto(ExportMetricsServiceRequest.newBuilder().addAllResourceMetrics(resourceMetrics).build()));
            } else {
                for (ResourceMetrics rm : resourceMetrics) {
                    datasetResults.add(sendProto(ExportMetricsServiceRequest.newBuilder().addResourceMetrics(rm).build()));
                }
            }
            results.put(dataset, datasetResults);
        }
        List<ExportResult> escfResults = results.get(ESCF_DATASET);
        assertThat(
            "every ESCF export must have been written as an ESCF batch",
            countEscfBatches() - escfBatchesBefore,
            equalTo(escfResults.size())
        );
        List<ExportResult> docmodeResults = results.get(DOCMODE_DATASET).stream().map(ExportResult::withEscfNames).toList();
        logger.info("export results: doc mode {}, ESCF {}", docmodeResults, escfResults);
        assertThat("OTLP responses must match", escfResults, equalTo(docmodeResults));

        refreshAll();
        assertStreamsMatch(DOCMODE_STREAM, ESCF_STREAM);
    }

    /**
     * Sends one export whose data points partly fall outside the time range of every backing index: a day before the
     * {@code look_back_time} or a day after the {@code look_ahead_time} of the single backing index of a freshly created stream.
     * Past backing index creation is disabled by default, so no index is created for them either.
     *
     * <p>On the doc path each out-of-range data point is a bulk item of its own that fails with a timestamp error and is
     * redirected to the failure store, while the rest of the export is indexed. The ESCF path must do the same, rather than
     * failing the whole export because some rows of its pre-built batch could not be routed.
     */
    public void testTimestampsOutsideOfEveryBackingIndex() throws Exception {
        MetricSpec spec = randomMetricSpec("metric.out_of_range", true);
        List<AttributeShape> shapes = List.copyOf(EnumSet.allOf(AttributeShape.class));
        List<KeyValue> resourceAttributes = randomAttributes(randomAttributeSchema("test.resource", shapes));
        List<KeyValue> scopeAttributes = randomAttributes(randomAttributeSchema("test.scope", shapes));
        List<KeyValue> dataPointAttributes = randomAttributes(randomAttributeSchema("test.datapoint", shapes));

        long nowNanos = TimeUnit.MILLISECONDS.toNanos(System.currentTimeMillis());
        long inRangeEnd = nowNanos - TimeUnit.MINUTES.toNanos(2);
        long tooOld = nowNanos - TimeUnit.DAYS.toNanos(1);
        long tooNew = nowNanos + TimeUnit.DAYS.toNanos(1);
        List<Long> timestampList = new ArrayList<>();
        int numInRange = randomIntBetween(1, 10);
        for (int t = 0; t < numInRange; t++) {
            timestampList.add(inRangeEnd - TimeUnit.SECONDS.toNanos(5L * t));
        }
        int numOutOfRange = randomIntBetween(1, 3);
        for (int t = 0; t < numOutOfRange; t++) {
            long base = randomBoolean() ? tooOld : tooNew;
            timestampList.add(base + TimeUnit.SECONDS.toNanos(5L * t));
        }
        Collections.shuffle(timestampList, random());
        long[] timestamps = timestampList.stream().mapToLong(Long::longValue).toArray();
        logger.info("metric {}, [{}] in-range and [{}] out-of-range timestamps", spec, numInRange, numOutOfRange);

        createDataStreams(randomIntBetween(1, 3), false);
        Map<String, ExportResult> results = new HashMap<>();
        int escfBatchesBefore = countEscfBatches();
        for (String dataset : List.of(DOCMODE_DATASET, ESCF_DATASET)) {
            boolean escf = dataset.equals(ESCF_DATASET);
            setMetricsBatchIndexing(escf);
            if (escf) {
                assertThat("no doc-mode export may be written as an ESCF batch", countEscfBatches(), equalTo(escfBatchesBefore));
            }
            Metric metric = buildMetric(spec, List.of(dataPointAttributes), timestamps, 0);
            ResourceMetrics resourceMetrics = buildResourceMetrics(dataset, resourceAttributes, scopeAttributes, metric);
            results.put(dataset, sendProto(ExportMetricsServiceRequest.newBuilder().addResourceMetrics(resourceMetrics).build()));
        }
        assertThat("the ESCF export must have been written as an ESCF batch", countEscfBatches() - escfBatchesBefore, equalTo(1));
        ExportResult docmodeResult = results.get(DOCMODE_DATASET).withEscfNames();
        ExportResult escfResult = results.get(ESCF_DATASET);
        logger.info("export results: doc mode {}, ESCF {}", docmodeResult, escfResult);
        assertThat("the doc-mode export must succeed partially: " + docmodeResult, docmodeResult.status(), equalTo(200));
        assertThat(
            "the doc-mode export must reject the out-of-range data points: " + docmodeResult,
            docmodeResult.rejectedDataPoints(),
            equalTo((long) numOutOfRange)
        );
        assertThat("OTLP responses must match", escfResult, equalTo(docmodeResult));

        refreshAll();
        assertStreamsMatch(DOCMODE_STREAM, ESCF_STREAM);
        assertThat(
            "the doc-mode failure store must hold the out-of-range data points",
            failureStoreDocCount(DOCMODE_STREAM),
            equalTo(numOutOfRange)
        );
        assertThat("failure store doc counts must match", failureStoreDocCount(ESCF_STREAM), equalTo(failureStoreDocCount(DOCMODE_STREAM)));
    }

    private static int failureStoreDocCount(String dataStream) throws IOException {
        assertOK(client().performRequest(new Request("POST", dataStream + "::failures/_refresh")));
        ObjectPath response = ObjectPath.createFromResponse(client().performRequest(new Request("GET", dataStream + "::failures/_count")));
        return response.evaluate("count");
    }

    /**
     * Sends identical OTLP payloads (differentiated only by {@code data_stream.dataset} resource attribute)
     * through {@code sender} to a doc-mode stream and an ESCF-enabled stream, then verifies:
     * <ol>
     *   <li>No data point is rejected, and both streams contain the same number of documents. The count is
     *       not predicted, because metrics that happen to share an attribute set merge into one document.</li>
     *   <li>Sorted by {@code @timestamp} + {@code _tsid}, every document in the doc-mode stream has the
     *       same {@code _id}, {@code _tsid}, and {@code _source} as the corresponding document in the ESCF
     *       stream.</li>
     *   <li>Per-primary-shard doc counts are equal across the two three-shard streams.</li>
     *   <li>Both streams derive the same mappings from their documents.</li>
     *   <li>Every export to the ESCF stream was actually written through the ESCF path, and no export to the doc-mode
     *       stream was. With a {@link Bypass} other than {@link Bypass#NONE}, no export to either stream may be written
     *       through it.</li>
     * </ol>
     */
    private void assertEscfMatchesDocMode(Workload workload, Sender sender, Bypass bypass) throws Exception {
        int numTimestamps = randomIntBetween(1, 20);
        // Each OTLP message (MetricData) covers 1–5 consecutive timestamps, which exercises splitting a
        // multi-timestamp message into one TSDB document per (timestamp, attribute set).
        int numTimestampsPerMsg = randomIntBetween(1, 5);
        // The payload is split into 1–3 OTLP exports, each covering a disjoint subset of the metrics.
        int numSplits = randomIntBetween(1, 3);

        // Timestamps 5 seconds apart, ending 2 minutes before now: well within the default look_back_time.
        long endNanos = TimeUnit.MILLISECONDS.toNanos(System.currentTimeMillis()) - TimeUnit.MINUTES.toNanos(2);
        long[] timestamps = new long[numTimestamps];
        for (int t = 0; t < numTimestamps; t++) {
            timestamps[t] = endNanos - TimeUnit.SECONDS.toNanos(5L * (numTimestamps - 1 - t));
        }

        // The ESCF path only applies to an existing data stream, so both are created before the first export.
        createDataStreams(3, bypass == Bypass.STORED_SOURCE);
        // The doc-mode exports take the XContent path because batch indexing is turned off for metrics,
        // even though indices.batch_indexing is enabled cluster-wide.
        int escfBatchesBefore = countEscfBatches();
        setMetricsBatchIndexing(false);
        try {
            populate(sender, DOCMODE_DATASET, workload, timestamps, numTimestampsPerMsg, numSplits);
        } finally {
            setMetricsBatchIndexing(true);
        }
        assertThat("no doc-mode export may be written as an ESCF batch", countEscfBatches(), equalTo(escfBatchesBefore));
        int escfExports;
        if (bypass == Bypass.KILL_SWITCH) {
            setBatchIndexingKillSwitch(false);
            try {
                escfExports = populate(sender, ESCF_DATASET, workload, timestamps, numTimestampsPerMsg, numSplits);
            } finally {
                setBatchIndexingKillSwitch(true);
            }
        } else {
            escfExports = populate(sender, ESCF_DATASET, workload, timestamps, numTimestampsPerMsg, numSplits);
        }
        if (bypass != Bypass.NONE) {
            assertThat("no export may be written as an ESCF batch with " + bypass, countEscfBatches(), equalTo(escfBatchesBefore));
        } else {
            assertThat(
                "every ESCF export must have been written as an ESCF batch",
                countEscfBatches() - escfBatchesBefore,
                equalTo(escfExports)
            );
        }
        refreshAll();
        // At most 20 timestamps × 3 resources × 6 metrics × 3 attribute sets = 1080 documents, so a single
        // search per stream returns everything.
        assertStreamsMatch(DOCMODE_STREAM, ESCF_STREAM);
    }

    /**
     * Asserts that both streams hold the same documents, with the same {@code _id}, {@code _tsid} and {@code _source},
     * spread the same way across shards, and that they derived the same mappings.
     */
    private static void assertStreamsMatch(String docmodeStream, String escfStream) throws IOException {
        List<Map<String, Object>> docmodeDocs = fetchSorted(docmodeStream);
        List<Map<String, Object>> escfDocs = fetchSorted(escfStream);
        assertThat("the doc-mode stream must not be empty", docmodeDocs.size(), greaterThan(0));
        assertThat("doc count must match", escfDocs.size(), equalTo(docmodeDocs.size()));
        for (int i = 0; i < docmodeDocs.size(); i++) {
            Map<String, Object> docmodeDoc = docmodeDocs.get(i);
            Map<String, Object> escfDoc = escfDocs.get(i);
            String ctx = "rank=" + i;
            assertThat(ctx + ": _id must match", escfDoc.get("_id"), equalTo(docmodeDoc.get("_id")));
            assertThat(ctx + ": _tsid must match", escfDoc.get("_tsid"), equalTo(docmodeDoc.get("_tsid")));
            @SuppressWarnings("unchecked")
            Map<String, Object> docmodeSource = stripDataStreamDataset((Map<String, Object>) docmodeDoc.get("_source"));
            @SuppressWarnings("unchecked")
            Map<String, Object> escfSource = stripDataStreamDataset((Map<String, Object>) escfDoc.get("_source"));
            assertThat(ctx + ": _source (minus data_stream.dataset) must match", escfSource, equalTo(docmodeSource));
        }

        // If _tsid is computed identically then routing (based on _tsid) assigns the same documents to the same
        // shards in both data streams.
        assertThat("per-shard doc counts must match", primaryShardDocCounts(escfStream), equalTo(primaryShardDocCounts(docmodeStream)));

        // The two paths reach the mapper through different code (columnar vs document parsing), so an attribute
        // shape could round-trip to the same _source while producing a different field type.
        assertThat("mappings must match", indexMappings(escfStream), equalTo(indexMappings(docmodeStream)));
    }

    /**
     * Counts the OTLP exports written as ESCF batches so far. Without checking this, an attribute shape the
     * batch builder rejects would silently fall back to doc mode, and every comparison would pit doc-mode
     * output against doc-mode output and pass for the wrong reason.
     *
     * <p>Reads the node log rather than any stat, because batch indexing exposes no counter: the one signal
     * that distinguishes the two paths is what {@code OTLPMetricsTransportAction} logs about its own
     * decision. The log spans all iterations, so callers compare counts taken before and after.
     */
    private static int countEscfBatches() throws IOException {
        try (InputStream log = cluster.getNodeLog(0, LogType.SERVER)) {
            return (int) Streams.readAllLines(log).stream().filter(line -> line.contains(ESCF_BATCH_LOG)).count();
        }
    }

    /**
     * The attribute value shapes the ESCF path supports. Bytes values, key-value (object) values and arrays
     * nested inside arrays are deliberately
     * absent: each makes the row ineligible, which would send the whole export down the doc-mode path and
     * defeat the check in {@link #countEscfBatches()}.
     *
     * <p>A key keeps its shape for the whole run. Dynamic mapping takes the type of whichever document
     * reaches the shard first, so a key whose value were sometimes a string and sometimes a number could
     * resolve to different types in the two streams purely by timing.
     */
    private enum AttributeShape {
        STRING,
        LONG,
        DOUBLE,
        BOOLEAN,
        STRING_ARRAY,
        LONG_ARRAY,
        DOUBLE_ARRAY,
        BOOLEAN_ARRAY,
        /** An array whose elements are a mix of ints and doubles, always leading with a double. */
        MIXED_NUMERIC_ARRAY,
        /** An array of strings with unset elements interspersed, always leading with a string. */
        ARRAY_WITH_NULLS,
        /** Always empty, so neither path should derive a mapping for the key at all. */
        EMPTY_ARRAY,
        /** The value oneof left unset: dropped by the ESCF path, written as a null by the doc path. */
        UNSET
    }

    /** The shapes the OpenTelemetry SDK's {@code Attributes} API can express: scalars and homogeneous arrays. */
    private static final Set<AttributeShape> SDK_SHAPES = EnumSet.of(
        AttributeShape.STRING,
        AttributeShape.LONG,
        AttributeShape.DOUBLE,
        AttributeShape.BOOLEAN,
        AttributeShape.STRING_ARRAY,
        AttributeShape.LONG_ARRAY,
        AttributeShape.DOUBLE_ARRAY,
        AttributeShape.BOOLEAN_ARRAY
    );

    /** An attribute key together with the single value shape it uses for the whole run. */
    private record AttributeSpec(String key, AttributeShape shape) {}

    /** The OTLP point types a metric can use. */
    private enum MetricType {
        LONG_GAUGE,
        DOUBLE_GAUGE,
        LONG_SUM,
        DOUBLE_SUM,
        HISTOGRAM,
        EXPONENTIAL_HISTOGRAM,
        SUMMARY
    }

    private static final String MAPPING_HINTS_ATTRIBUTE = "elasticsearch.mapping.hints";
    private static final String AGGREGATE_METRIC_DOUBLE_HINT = "aggregate_metric_double";
    private static final String HISTOGRAM_RAW_HINT = "histogram:raw";
    private static final String DOC_COUNT_HINT = "_doc_count";
    private static final List<String> MAPPING_HINTS = List.of(AGGREGATE_METRIC_DOUBLE_HINT, HISTOGRAM_RAW_HINT, DOC_COUNT_HINT);

    /**
     * A metric name together with the point type it uses for the whole run.
     *
     * @param mappingHints the {@code elasticsearch.mapping.hints} every data point of the metric carries, possibly none
     * @param cumulative   whether sums and histograms use cumulative rather than delta temporality
     */
    private record MetricSpec(String name, MetricType type, List<String> mappingHints, boolean cumulative) {}

    /**
     * A metric of a random type and with random mapping hints, which the current {@link #histogramFieldType} accepts.
     *
     * @param allowDocCountHint whether the metric may carry the {@code _doc_count} hint
     */
    private static MetricSpec randomMetricSpec(String name, boolean allowDocCountHint) {
        MetricType type = randomFrom(MetricType.values());
        List<String> mappingHints = randomSubsetOf(
            allowDocCountHint ? MAPPING_HINTS : MAPPING_HINTS.stream().filter(hint -> hint.equals(DOC_COUNT_HINT) == false).toList()
        );
        boolean cumulative = switch (type) {
            case LONG_SUM, DOUBLE_SUM -> randomBoolean();
            // Cumulative histograms are rejected unless they are stored as exponential_histogram.
            case HISTOGRAM, EXPONENTIAL_HISTOGRAM -> histogramFieldType.equals("exponential_histogram")
                && mappingHints.contains(AGGREGATE_METRIC_DOUBLE_HINT) == false
                && mappingHints.contains(HISTOGRAM_RAW_HINT) == false
                && randomBoolean();
            case LONG_GAUGE, DOUBLE_GAUGE, SUMMARY -> false;
        };
        return new MetricSpec(name, type, mappingHints, cumulative);
    }

    /**
     * The randomised payload, generated once and sent verbatim to both data streams. Attribute values are
     * fixed per time series rather than per data point, so that a series keeps one {@code _tsid} across all
     * timestamps.
     *
     * <p>Resources are distinct from each other, and so are the attribute sets of each metric, so that no two
     * data points of a metric share a series and a timestamp: grouping would reject the second one as a
     * duplicate. Different metrics may share an attribute set, in which case grouping merges them into one
     * document, so the document count is not predictable.
     *
     * @param resourceAttributes  indexed by resource
     * @param dataPointAttributes indexed by metric, then by attribute set
     */
    private record Workload(
        List<MetricSpec> metrics,
        List<List<KeyValue>> resourceAttributes,
        List<KeyValue> scopeAttributes,
        List<List<List<KeyValue>>> dataPointAttributes
    ) {}

    /** A random workload whose attribute keys only use {@code shapes}. */
    private static Workload randomWorkload(Set<AttributeShape> shapes) {
        List<MetricSpec> metrics = new ArrayList<>();
        // When several metrics of one document carry the _doc_count hint, the last one decides the document's _doc_count. The
        // SDK's exporter orders metrics by their resource, which includes the dataset, so the two streams may see them in a
        // different order. Hence at most one metric carries the hint.
        boolean docCountHinted = false;
        for (int m = 0, numMetrics = randomIntBetween(1, 6); m < numMetrics; m++) {
            MetricSpec spec = randomMetricSpec("metric." + m, docCountHinted == false);
            docCountHinted |= spec.mappingHints().contains(DOC_COUNT_HINT);
            metrics.add(spec);
        }

        List<AttributeShape> shapeList = List.copyOf(shapes);
        List<AttributeSpec> resourceSchema = randomAttributeSchema("test.resource", shapeList);
        List<AttributeSpec> scopeSchema = randomAttributeSchema("test.scope", shapeList);
        List<AttributeSpec> dataPointSchema = randomAttributeSchema("test.datapoint", shapeList);

        List<List<KeyValue>> resourceAttributes = distinctRandomAttributes(resourceSchema, randomIntBetween(1, 3));
        List<List<List<KeyValue>>> dataPointAttributes = new ArrayList<>(metrics.size());
        for (int m = 0; m < metrics.size(); m++) {
            dataPointAttributes.add(distinctRandomAttributes(dataPointSchema, randomIntBetween(1, 3)));
        }
        return new Workload(metrics, resourceAttributes, randomAttributes(scopeSchema), dataPointAttributes);
    }

    /**
     * Up to {@code count} random attribute sets over {@code schema} that are distinct series. Fewer come back
     * when the schema cannot produce that many, e.g. a schema without keys produces exactly one, empty, set.
     */
    private static List<List<KeyValue>> distinctRandomAttributes(List<AttributeSpec> schema, int count) {
        Map<Map<String, AnyValue>, List<KeyValue>> distinct = new LinkedHashMap<>();
        for (int attempt = 0; attempt < count * 10 && distinct.size() < count; attempt++) {
            List<KeyValue> attributes = randomAttributes(schema);
            distinct.putIfAbsent(seriesIdentity(attributes), attributes);
        }
        return new ArrayList<>(distinct.values());
    }

    /**
     * What makes two attribute sets the same series. Attribute order does not count, and neither does
     * anything that contributes nothing to the tsid: an unset value, an unset array element, or an array that
     * is empty once those are removed.
     */
    private static Map<String, AnyValue> seriesIdentity(List<KeyValue> attributes) {
        Map<String, AnyValue> identity = new HashMap<>();
        for (KeyValue kv : attributes) {
            AnyValue value = kv.getValue();
            if (value.hasArrayValue()) {
                List<AnyValue> elements = value.getArrayValue()
                    .getValuesList()
                    .stream()
                    .filter(e -> e.getValueCase() != AnyValue.ValueCase.VALUE_NOT_SET)
                    .toList();
                if (elements.isEmpty() == false) {
                    identity.put(kv.getKey(), arrayValue(elements));
                }
            } else if (value.getValueCase() != AnyValue.ValueCase.VALUE_NOT_SET) {
                identity.put(kv.getKey(), value);
            }
        }
        return identity;
    }

    /**
     * Between zero and eight keys, each with a random shape from {@code shapes}. A key keeps its shape for the
     * whole run, which is what keeps dynamic mapping deterministic; see {@link AttributeShape}.
     */
    private static List<AttributeSpec> randomAttributeSchema(String prefix, List<AttributeShape> shapes) {
        List<AttributeSpec> schema = new ArrayList<>();
        for (int i = 0, numKeys = randomIntBetween(0, 8); i < numKeys; i++) {
            schema.add(new AttributeSpec(prefix + ".attr" + i, randomFrom(shapes)));
        }
        return schema;
    }

    /** A random subset of {@code schema}, possibly empty, in random order and with random values. */
    private static List<KeyValue> randomAttributes(List<AttributeSpec> schema) {
        List<KeyValue> attributes = new ArrayList<>(schema.size());
        for (AttributeSpec spec : schema) {
            if (randomBoolean()) {
                attributes.add(KeyValue.newBuilder().setKey(spec.key()).setValue(randomValue(spec.shape())).build());
            }
        }
        Collections.shuffle(attributes, random());
        return attributes;
    }

    private static AnyValue randomValue(AttributeShape shape) {
        return switch (shape) {
            case STRING -> stringValue(randomAlphaOfLengthBetween(1, 16));
            case LONG -> AnyValue.newBuilder().setIntValue(randomLong()).build();
            case DOUBLE -> AnyValue.newBuilder().setDoubleValue(randomDouble()).build();
            case BOOLEAN -> AnyValue.newBuilder().setBoolValue(randomBoolean()).build();
            case STRING_ARRAY -> arrayValue(randomElements(() -> stringValue(randomAlphaOfLengthBetween(1, 8))));
            case LONG_ARRAY -> arrayValue(randomElements(() -> AnyValue.newBuilder().setIntValue(randomLong()).build()));
            case DOUBLE_ARRAY -> arrayValue(randomElements(() -> AnyValue.newBuilder().setDoubleValue(randomDouble()).build()));
            case BOOLEAN_ARRAY -> arrayValue(randomElements(() -> AnyValue.newBuilder().setBoolValue(randomBoolean()).build()));
            case MIXED_NUMERIC_ARRAY -> {
                // Leading with a double maps the field to a float, which then widens the ints without loss.
                // The other order would map it to a long and silently truncate every double.
                List<AnyValue> elements = new ArrayList<>();
                elements.add(AnyValue.newBuilder().setDoubleValue(randomDouble()).build());
                elements.addAll(
                    randomElements(
                        () -> randomBoolean()
                            ? AnyValue.newBuilder().setIntValue(randomLong()).build()
                            : AnyValue.newBuilder().setDoubleValue(randomDouble()).build()
                    )
                );
                yield arrayValue(elements);
            }
            case ARRAY_WITH_NULLS -> {
                List<AnyValue> elements = new ArrayList<>();
                elements.add(stringValue(randomAlphaOfLengthBetween(1, 8)));
                elements.addAll(randomElements(() -> randomBoolean() ? stringValue(randomAlphaOfLengthBetween(1, 8)) : unsetValue()));
                yield arrayValue(elements);
            }
            case EMPTY_ARRAY -> arrayValue(List.of());
            case UNSET -> unsetValue();
        };
    }

    /** One to three elements, so that single-element and multi-valued arrays both occur. */
    private static List<AnyValue> randomElements(Supplier<AnyValue> element) {
        List<AnyValue> elements = new ArrayList<>();
        for (int i = 0, count = randomIntBetween(1, 3); i < count; i++) {
            elements.add(element.get());
        }
        return elements;
    }

    private static AnyValue stringValue(String value) {
        return AnyValue.newBuilder().setStringValue(value).build();
    }

    private static AnyValue arrayValue(List<AnyValue> elements) {
        return AnyValue.newBuilder().setArrayValue(ArrayValue.newBuilder().addAllValues(elements).build()).build();
    }

    private static AnyValue unsetValue() {
        return AnyValue.getDefaultInstance();
    }

    private static KeyValue stringAttribute(String key, String value) {
        return KeyValue.newBuilder().setKey(key).setValue(stringValue(value)).build();
    }

    /** The data points of one metric of one resource at a few consecutive timestamps. */
    private record Message(int resourceIdx, int metricIdx, long[] timestamps) {}

    /** Encodes {@code messages} as a single OTLP export and sends it to the data stream selected by {@code dataset}. */
    @FunctionalInterface
    private interface Sender {
        void send(String dataset, Workload workload, List<Message> messages) throws IOException;
    }

    /**
     * Sends {@code workload} to the data stream selected by {@code dataset}. Timestamps are grouped into
     * messages of {@code numTimestampsPerMsg}, and the metrics are distributed round-robin across
     * {@code numSplits} exports, each covering a disjoint subset of the metrics.
     *
     * @return the number of exports sent
     */
    private static int populate(Sender sender, String dataset, Workload workload, long[] timestamps, int numTimestampsPerMsg, int numSplits)
        throws IOException {
        List<List<Message>> splits = new ArrayList<>(numSplits);
        for (int s = 0; s < numSplits; s++) {
            splits.add(new ArrayList<>());
        }
        for (int msgStart = 0; msgStart < timestamps.length; msgStart += numTimestampsPerMsg) {
            long[] msgTimestamps = Arrays.copyOfRange(timestamps, msgStart, Math.min(msgStart + numTimestampsPerMsg, timestamps.length));
            for (int r = 0; r < workload.resourceAttributes().size(); r++) {
                for (int m = 0; m < workload.metrics().size(); m++) {
                    splits.get(m % numSplits).add(new Message(r, m, msgTimestamps));
                }
            }
        }
        int exports = 0;
        for (List<Message> split : splits) {
            if (split.isEmpty() == false) {
                sender.send(dataset, workload, split);
                exports++;
            }
        }
        return exports;
    }

    /**
     * Creates both streams from the managed {@code metrics-otel@template}, adjusted through its {@code metrics-otel@custom} hook,
     * so that the test runs against the real templates. The component template is put again for every test, since the number of
     * shards differs between tests and only applies to backing indices created afterwards:
     * <ul>
     *   <li>No replicas, refresh and ILM are disabled, the latter to prevent a lazy rollover during the test window (which would
     *       switch the write index and cause past timestamps to be rejected as out-of-range for the new index).</li>
     *   <li>{@code index.batch_indexing} is off, so that the doc-mode exports are not converted into a batch by {@code _bulk} and
     *       take the sequential path. This doesn't affect the ESCF exports: the OTLP endpoint builds their batches itself.</li>
     *   <li>With {@code storedSource}, {@code _source} is stored rather than synthetic.</li>
     * </ul>
     */
    private static void createDataStreams(int numberOfShards, boolean storedSource) throws IOException {
        Request template = new Request("PUT", "_component_template/" + CUSTOM_COMPONENT_TEMPLATE);
        template.setJsonEntity(
            """
                {
                  "template": {
                    "settings": {
                      "index.number_of_shards": $NUMBER_OF_SHARDS,
                      "index.number_of_replicas": 0,
                      "index.refresh_interval": "-1",
                      "index.translog.durability": "async",
                      "index.lifecycle.name": null,
                      "index.requests.cache.enable": false,
                      "index.mapping.source.mode": "$SOURCE_MODE",
                      "index.batch_indexing": false
                    }
                  }
                }""".replace("$NUMBER_OF_SHARDS", Integer.toString(numberOfShards))
                .replace("$SOURCE_MODE", storedSource ? "stored" : "synthetic")
        );
        assertOK(client().performRequest(template));
        for (String name : List.of(DOCMODE_STREAM, ESCF_STREAM)) {
            assertOK(client().performRequest(new Request("PUT", "_data_stream/" + name)));
        }
    }

    /**
     * Wraps {@code metric} in a resource and scope carrying the given attributes. The {@code data_stream.dataset}
     * resource attribute is the only difference between the payloads the two streams receive.
     */
    private static ResourceMetrics buildResourceMetrics(
        String dataset,
        List<KeyValue> resourceAttributes,
        List<KeyValue> scopeAttributes,
        Metric metric
    ) {
        Resource resource = Resource.newBuilder()
            .addAllAttributes(resourceAttributes)
            .addAttributes(stringAttribute("data_stream.dataset", dataset))
            .build();
        InstrumentationScope scope = InstrumentationScope.newBuilder()
            .setName(SCOPE_NAME)
            .setVersion(SCOPE_VERSION)
            .addAllAttributes(scopeAttributes)
            .build();
        return ResourceMetrics.newBuilder()
            .setResource(resource)
            .addScopeMetrics(ScopeMetrics.newBuilder().setScope(scope).addMetrics(metric).build())
            .build();
    }

    /**
     * Builds one metric carrying one data point per (attribute set, timestamp) pair. The value of each point is derived
     * from {@code valueBase} and the attribute set index, see {@link #points}.
     */
    private static Metric buildMetric(MetricSpec spec, List<List<KeyValue>> attributeSets, long[] timestamps, long valueBase) {
        Metric.Builder metric = Metric.newBuilder().setName(spec.name()).setUnit("1");
        AggregationTemporality temporality = spec.cumulative()
            ? AggregationTemporality.AGGREGATION_TEMPORALITY_CUMULATIVE
            : AggregationTemporality.AGGREGATION_TEMPORALITY_DELTA;
        switch (spec.type()) {
            case LONG_GAUGE, DOUBLE_GAUGE -> metric.setGauge(
                Gauge.newBuilder().addAllDataPoints(numberPoints(spec, attributeSets, timestamps, valueBase))
            );
            case LONG_SUM, DOUBLE_SUM -> metric.setSum(
                Sum.newBuilder()
                    .addAllDataPoints(numberPoints(spec, attributeSets, timestamps, valueBase))
                    .setIsMonotonic(true)
                    .setAggregationTemporality(temporality)
            );
            case HISTOGRAM -> metric.setHistogram(
                Histogram.newBuilder()
                    .setAggregationTemporality(temporality)
                    .addAllDataPoints(points(spec, attributeSets, timestamps, valueBase, (timestamp, attributes, value) -> {
                        HistogramValue histogram = HistogramValue.of(value);
                        return HistogramDataPoint.newBuilder()
                            .setTimeUnixNano(timestamp)
                            .setStartTimeUnixNano(timestamp)
                            .addAllAttributes(attributes)
                            .setCount(histogram.count())
                            .setSum(histogram.sum())
                            .setMin(histogram.min())
                            .setMax(histogram.max())
                            .addAllExplicitBounds(histogram.bounds())
                            .addAllBucketCounts(histogram.counts())
                            .build();
                    }))
            );
            case EXPONENTIAL_HISTOGRAM -> metric.setExponentialHistogram(
                ExponentialHistogram.newBuilder()
                    .setAggregationTemporality(temporality)
                    .addAllDataPoints(points(spec, attributeSets, timestamps, valueBase, (timestamp, attributes, value) -> {
                        ExponentialHistogramValue histogram = ExponentialHistogramValue.of(value);
                        ExponentialHistogramDataPoint.Builder point = ExponentialHistogramDataPoint.newBuilder()
                            .setTimeUnixNano(timestamp)
                            .setStartTimeUnixNano(timestamp)
                            .addAllAttributes(attributes)
                            .setScale(histogram.scale())
                            .setCount(histogram.count())
                            .setSum(histogram.sum())
                            .setMin(histogram.min())
                            .setMax(histogram.max())
                            .setZeroCount(histogram.zeroCount())
                            .setPositive(
                                ExponentialHistogramDataPoint.Buckets.newBuilder()
                                    .setOffset(histogram.positiveOffset())
                                    .addAllBucketCounts(histogram.positiveCounts())
                            );
                        if (histogram.negativeCounts().isEmpty() == false) {
                            point.setNegative(
                                ExponentialHistogramDataPoint.Buckets.newBuilder()
                                    .setOffset(histogram.negativeOffset())
                                    .addAllBucketCounts(histogram.negativeCounts())
                            );
                        }
                        return point.build();
                    }))
            );
            case SUMMARY -> metric.setSummary(
                Summary.newBuilder()
                    .addAllDataPoints(
                        points(
                            spec,
                            attributeSets,
                            timestamps,
                            valueBase,
                            (timestamp, attributes, value) -> SummaryDataPoint.newBuilder()
                                .setTimeUnixNano(timestamp)
                                .setStartTimeUnixNano(timestamp)
                                .addAllAttributes(attributes)
                                .setCount(summaryCount(value))
                                .setSum(value + 0.25)
                                .build()
                        )
                    )
            );
        }
        return metric.build();
    }

    private static List<NumberDataPoint> numberPoints(
        MetricSpec spec,
        List<List<KeyValue>> attributeSets,
        long[] timestamps,
        long valueBase
    ) {
        boolean longValued = spec.type() == MetricType.LONG_GAUGE || spec.type() == MetricType.LONG_SUM;
        return points(spec, attributeSets, timestamps, valueBase, (timestamp, attributes, value) -> {
            NumberDataPoint.Builder point = NumberDataPoint.newBuilder()
                .setTimeUnixNano(timestamp)
                .setStartTimeUnixNano(timestamp)
                .addAllAttributes(attributes);
            return longValued ? point.setAsInt(value).build() : point.setAsDouble(value + 0.5).build();
        });
    }

    /** Builds one point of type {@code T} for a timestamp, the point's attributes and its value. */
    @FunctionalInterface
    private interface PointBuilder<T> {
        T build(long timestamp, List<KeyValue> attributes, long value);
    }

    /**
     * Builds one point per (timestamp, attribute set) pair. Each point carries its attribute set plus the metric's mapping
     * hints, and the value {@code valueBase + 100 × attribute set index}.
     */
    private static <T> List<T> points(
        MetricSpec spec,
        List<List<KeyValue>> attributeSets,
        long[] timestamps,
        long valueBase,
        PointBuilder<T> builder
    ) {
        List<T> points = new ArrayList<>(attributeSets.size() * timestamps.length);
        for (long timestamp : timestamps) {
            for (int a = 0; a < attributeSets.size(); a++) {
                points.add(builder.build(timestamp, withMappingHints(spec, attributeSets.get(a)), valueBase + a * 100L));
            }
        }
        return points;
    }

    private static List<KeyValue> withMappingHints(MetricSpec spec, List<KeyValue> attributes) {
        if (spec.mappingHints().isEmpty()) {
            return attributes;
        }
        List<KeyValue> withHints = new ArrayList<>(attributes);
        withHints.add(
            KeyValue.newBuilder()
                .setKey(MAPPING_HINTS_ATTRIBUTE)
                .setValue(arrayValue(spec.mappingHints().stream().map(OTLPMetricsEscfComparisonRestIT::stringValue).toList()))
                .build()
        );
        return withHints;
    }

    /**
     * The base value of the points of one metric of one resource. Point values are derived from the indices rather than
     * randomised, so a monotonic sum never goes negative.
     */
    private static long valueBase(int resourceIdx, int metricIdx) {
        return resourceIdx * 10_000L + metricIdx;
    }

    /** An explicit-bounds histogram derived from a point value, with every bucket but one populated. */
    private record HistogramValue(List<Double> bounds, List<Long> counts, long count, double sum, double min, double max) {
        static HistogramValue of(long value) {
            List<Long> counts = List.of(1 + value % 3, value % 5, 0L, 1 + value % 7);
            long count = counts.stream().mapToLong(Long::longValue).sum();
            return new HistogramValue(List.of(1.0, 10.0, 100.0), counts, count, count * 20.5, 0.5, 150.0 + value);
        }
    }

    /** An exponential histogram derived from a point value, with negative buckets and a zero count for some values only. */
    private record ExponentialHistogramValue(
        int scale,
        long zeroCount,
        int positiveOffset,
        List<Long> positiveCounts,
        int negativeOffset,
        List<Long> negativeCounts,
        double sum,
        double min,
        double max
    ) {
        static ExponentialHistogramValue of(long value) {
            List<Long> negativeCounts = value % 2 == 0 ? List.of() : List.of(1L, 0L, 2L);
            return new ExponentialHistogramValue(
                3,
                value % 2,
                (int) (value % 5),
                List.of(1 + value % 3, 0L, 2L),
                -(int) (value % 3),
                negativeCounts,
                100.5 + value,
                negativeCounts.isEmpty() ? 0.0 : -2.0,
                50.0 + value
            );
        }

        long count() {
            return zeroCount + Stream.concat(positiveCounts.stream(), negativeCounts.stream()).mapToLong(Long::longValue).sum();
        }
    }

    private static long summaryCount(long value) {
        return 1 + value % 10;
    }

    /** Builds the export as OTLP protobuf directly, wrapping every message in its own resource and scope. */
    private static void exportProto(String dataset, Workload workload, List<Message> messages) throws IOException {
        ExportMetricsServiceRequest.Builder metricsRequest = ExportMetricsServiceRequest.newBuilder();
        for (Message message : messages) {
            Metric metric = buildMetric(
                workload.metrics().get(message.metricIdx()),
                workload.dataPointAttributes().get(message.metricIdx()),
                message.timestamps(),
                valueBase(message.resourceIdx(), message.metricIdx())
            );
            metricsRequest.addResourceMetrics(
                buildResourceMetrics(dataset, workload.resourceAttributes().get(message.resourceIdx()), workload.scopeAttributes(), metric)
            );
        }
        ExportResult result = sendProto(metricsRequest.build());
        assertThat("OTLP export must succeed: " + result, result.status(), equalTo(200));
        assertThat("OTLP export must not reject any data point: " + result.errorMessage(), result.rejectedDataPoints(), equalTo(0L));
    }

    /**
     * The outcome of an OTLP export as the client sees it.
     *
     * @param errorMessage the partial success message of a successful export, or the response body of a failed one
     */
    private record ExportResult(int status, long rejectedDataPoints, String errorMessage) {
        /** Replaces the doc-mode dataset in index and data stream names with the ESCF one, so that results of both paths compare. */
        ExportResult withEscfNames() {
            return new ExportResult(status, rejectedDataPoints, toEscfNames(errorMessage));
        }
    }

    private static String toEscfNames(String text) {
        return text.replace(DOCMODE_STREAM, ESCF_STREAM).replace(DOCMODE_DATASET + ".otel", ESCF_DATASET + ".otel");
    }

    /** Sends {@code metricsRequest} and returns its outcome, whether the export succeeded or not. */
    private static ExportResult sendProto(ExportMetricsServiceRequest metricsRequest) throws IOException {
        Request request = new Request("POST", "/_otlp/v1/metrics");
        request.setEntity(new ByteArrayEntity(metricsRequest.toByteArray(), ContentType.create("application/x-protobuf")));
        // The dynamic template that maps aggregate_metric_double uses the deprecated default_metric parameter.
        request.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        Response response;
        try {
            response = client().performRequest(request);
        } catch (ResponseException e) {
            response = e.getResponse();
        }
        int status = response.getStatusLine().getStatusCode();
        if (status != 200) {
            return new ExportResult(status, -1, EntityUtils.toString(response.getEntity()));
        }
        ExportMetricsServiceResponse metricsResponse = ExportMetricsServiceResponse.parseFrom(response.getEntity().getContent());
        return new ExportResult(
            status,
            metricsResponse.getPartialSuccess().getRejectedDataPoints(),
            metricsResponse.getPartialSuccess().getErrorMessage()
        );
    }

    /**
     * Sends the export through the OpenTelemetry SDK's exporter, which groups all metrics of a resource and
     * scope into one message. The SDK only reports partial success in its own log, so rejected data points
     * surface as missing documents instead.
     */
    private static void exportSdk(String dataset, Workload workload, List<Message> messages) {
        InstrumentationScopeInfo scope = InstrumentationScopeInfo.builder(SCOPE_NAME)
            .setVersion(SCOPE_VERSION)
            .setAttributes(sdkAttributes(workload.scopeAttributes()))
            .build();
        List<MetricData> metrics = new ArrayList<>(messages.size());
        for (Message message : messages) {
            metrics.add(buildSdkMetric(dataset, workload, scope, message));
        }
        CompletableResultCode result = sdkExporter.export(metrics).join(30, TimeUnit.SECONDS);
        assertTrue("SDK export must succeed", result.isSuccess());
    }

    /** The SDK counterpart of {@link #buildResourceMetrics} and {@link #buildMetric}. */
    private static MetricData buildSdkMetric(String dataset, Workload workload, InstrumentationScopeInfo scope, Message message) {
        MetricSpec spec = workload.metrics().get(message.metricIdx());
        io.opentelemetry.sdk.resources.Resource resource = io.opentelemetry.sdk.resources.Resource.create(
            sdkAttributes(workload.resourceAttributes().get(message.resourceIdx())).toBuilder().put("data_stream.dataset", dataset).build()
        );
        List<List<KeyValue>> attributeSets = workload.dataPointAttributes().get(message.metricIdx());
        long[] timestamps = message.timestamps();
        long valueBase = valueBase(message.resourceIdx(), message.metricIdx());
        var temporality = spec.cumulative() ? CUMULATIVE : DELTA;
        String name = spec.name();
        return switch (spec.type()) {
            case LONG_GAUGE, LONG_SUM -> {
                List<LongPointData> points = points(
                    spec,
                    attributeSets,
                    timestamps,
                    valueBase,
                    (timestamp, attributes, value) -> ImmutableLongPointData.create(timestamp, timestamp, sdkAttributes(attributes), value)
                );
                yield spec.type() == MetricType.LONG_SUM
                    ? ImmutableMetricData.createLongSum(resource, scope, name, "", "1", ImmutableSumData.create(true, temporality, points))
                    : ImmutableMetricData.createLongGauge(resource, scope, name, "", "1", ImmutableGaugeData.create(points));
            }
            case DOUBLE_GAUGE, DOUBLE_SUM -> {
                List<DoublePointData> points = points(
                    spec,
                    attributeSets,
                    timestamps,
                    valueBase,
                    (timestamp, attributes, value) -> ImmutableDoublePointData.create(
                        timestamp,
                        timestamp,
                        sdkAttributes(attributes),
                        value + 0.5
                    )
                );
                yield spec.type() == MetricType.DOUBLE_SUM
                    ? ImmutableMetricData.createDoubleSum(
                        resource,
                        scope,
                        name,
                        "",
                        "1",
                        ImmutableSumData.create(true, temporality, points)
                    )
                    : ImmutableMetricData.createDoubleGauge(resource, scope, name, "", "1", ImmutableGaugeData.create(points));
            }
            case HISTOGRAM -> {
                List<HistogramPointData> points = points(spec, attributeSets, timestamps, valueBase, (timestamp, attributes, value) -> {
                    HistogramValue histogram = HistogramValue.of(value);
                    return ImmutableHistogramPointData.create(
                        timestamp,
                        timestamp,
                        sdkAttributes(attributes),
                        histogram.sum(),
                        true,
                        histogram.min(),
                        true,
                        histogram.max(),
                        histogram.bounds(),
                        histogram.counts()
                    );
                });
                yield ImmutableMetricData.createDoubleHistogram(
                    resource,
                    scope,
                    name,
                    "",
                    "1",
                    ImmutableHistogramData.create(temporality, points)
                );
            }
            case EXPONENTIAL_HISTOGRAM -> {
                List<ExponentialHistogramPointData> points = points(
                    spec,
                    attributeSets,
                    timestamps,
                    valueBase,
                    (timestamp, attributes, value) -> {
                        ExponentialHistogramValue histogram = ExponentialHistogramValue.of(value);
                        return ImmutableExponentialHistogramPointData.create(
                            histogram.scale(),
                            histogram.sum(),
                            histogram.zeroCount(),
                            true,
                            histogram.min(),
                            true,
                            histogram.max(),
                            ImmutableExponentialHistogramBuckets.create(
                                histogram.scale(),
                                histogram.positiveOffset(),
                                histogram.positiveCounts()
                            ),
                            ImmutableExponentialHistogramBuckets.create(
                                histogram.scale(),
                                histogram.negativeOffset(),
                                histogram.negativeCounts()
                            ),
                            timestamp,
                            timestamp,
                            sdkAttributes(attributes),
                            List.of()
                        );
                    }
                );
                yield ImmutableMetricData.createExponentialHistogram(
                    resource,
                    scope,
                    name,
                    "",
                    "1",
                    ImmutableExponentialHistogramData.create(temporality, points)
                );
            }
            case SUMMARY -> {
                List<SummaryPointData> points = points(
                    spec,
                    attributeSets,
                    timestamps,
                    valueBase,
                    (timestamp, attributes, value) -> ImmutableSummaryPointData.create(
                        timestamp,
                        timestamp,
                        sdkAttributes(attributes),
                        summaryCount(value),
                        value + 0.25,
                        List.of()
                    )
                );
                yield ImmutableMetricData.createDoubleSummary(resource, scope, name, "", "1", ImmutableSummaryData.create(points));
            }
        };
    }

    /** Converts protobuf attributes to SDK {@link Attributes}; only {@link #SDK_SHAPES} can be converted. */
    private static Attributes sdkAttributes(List<KeyValue> attributes) {
        AttributesBuilder builder = Attributes.builder();
        for (KeyValue kv : attributes) {
            AnyValue value = kv.getValue();
            switch (value.getValueCase()) {
                case STRING_VALUE -> builder.put(kv.getKey(), value.getStringValue());
                case INT_VALUE -> builder.put(kv.getKey(), value.getIntValue());
                case DOUBLE_VALUE -> builder.put(kv.getKey(), value.getDoubleValue());
                case BOOL_VALUE -> builder.put(kv.getKey(), value.getBoolValue());
                case ARRAY_VALUE -> putSdkArray(builder, kv.getKey(), value.getArrayValue().getValuesList());
                case BYTES_VALUE, KVLIST_VALUE, VALUE_NOT_SET -> throw new IllegalArgumentException("not expressible in the SDK: " + kv);
            }
        }
        return builder.build();
    }

    /** Puts a non-empty, homogeneous array, typed by its first element. */
    private static void putSdkArray(AttributesBuilder builder, String key, List<AnyValue> elements) {
        switch (elements.getFirst().getValueCase()) {
            case STRING_VALUE -> builder.put(AttributeKey.stringArrayKey(key), elements.stream().map(AnyValue::getStringValue).toList());
            case INT_VALUE -> builder.put(AttributeKey.longArrayKey(key), elements.stream().map(AnyValue::getIntValue).toList());
            case DOUBLE_VALUE -> builder.put(AttributeKey.doubleArrayKey(key), elements.stream().map(AnyValue::getDoubleValue).toList());
            case BOOL_VALUE -> builder.put(AttributeKey.booleanArrayKey(key), elements.stream().map(AnyValue::getBoolValue).toList());
            case ARRAY_VALUE, BYTES_VALUE, KVLIST_VALUE, VALUE_NOT_SET -> throw new IllegalArgumentException(
                "not expressible in the SDK: " + key + "=" + elements
            );
        }
    }

    /** Turns batch indexing for the OTLP endpoint on or off, so that exports take the ESCF or the doc-mode path. */
    private static void setMetricsBatchIndexing(boolean enabled) throws IOException {
        updateClusterSettings(Settings.builder().put(METRICS_BATCH_INDEXING_SETTING, enabled).build());
    }

    /** Turns the cluster-wide batch indexing kill switch on or off, which applies to every ingestion path. */
    private static void setBatchIndexingKillSwitch(boolean enabled) throws IOException {
        updateClusterSettings(Settings.builder().put(BATCH_INDEXING_KILL_SWITCH_SETTING, enabled).build());
    }

    /** Why the exports to the ESCF stream are expected to bypass the ESCF path, if at all. */
    private enum Bypass {
        /** Nothing bypasses the ESCF path: every export to the ESCF stream must be written as an ESCF batch. */
        NONE,
        /** Both streams use stored {@code _source}, which time series indices don't support batch indexing for. */
        STORED_SOURCE,
        /** The cluster-wide {@code indices.batch_indexing} kill switch is off while exporting to the ESCF stream. */
        KILL_SWITCH
    }

    private static void refreshAll() throws IOException {
        assertOK(client().performRequest(new Request("POST", "metrics-*.otel-*/_refresh")));
    }

    /**
     * Returns the mappings of the single backing index of {@code target}, with the {@code data_stream.dataset}
     * constant_keyword removed: its value is the stream's own dataset name, which the two streams
     * intentionally disagree on. Every other field is derived from the documents and must match.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> indexMappings(String target) throws IOException {
        Map<String, Object> response = ObjectPath.createFromResponse(client().performRequest(new Request("GET", target + "/_mapping")))
            .evaluate("");
        assertThat("exactly one backing index is expected for " + target, response.size(), equalTo(1));
        Map<String, Object> mappings = (Map<String, Object>) ((Map<String, Object>) response.values().iterator().next()).get("mappings");
        // The template declares data_stream.dataset as a dotted property, which the mapper expands into an
        // object, so the leaf to drop sits at properties.data_stream.properties.dataset.
        Map<String, Object> copy = new LinkedHashMap<>(mappings);
        Map<String, Object> properties = new LinkedHashMap<>((Map<String, Object>) copy.get("properties"));
        Map<String, Object> dataStream = new LinkedHashMap<>((Map<String, Object>) properties.get("data_stream"));
        Map<String, Object> dataStreamProperties = new LinkedHashMap<>((Map<String, Object>) dataStream.get("properties"));
        assertNotNull("data_stream.dataset must be mapped", dataStreamProperties.remove("dataset"));
        dataStream.put("properties", dataStreamProperties);
        properties.put("data_stream", dataStream);
        copy.put("properties", properties);
        return copy;
    }

    /**
     * Returns a copy of {@code source} with the {@code data_stream.dataset} leaf removed.
     * {@code data_stream.dataset} is a constant_keyword whose value is the data-stream's own dataset name,
     * which is intentionally different between the two streams under comparison. All other source fields
     * must be equal.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> stripDataStreamDataset(Map<String, Object> source) {
        Map<String, Object> result = new LinkedHashMap<>(source);
        Object dsRaw = result.get("data_stream");
        if (dsRaw instanceof Map) {
            Map<String, Object> ds = new LinkedHashMap<>((Map<String, Object>) dsRaw);
            ds.remove("dataset");
            result.put("data_stream", ds);
        }
        return result;
    }

    /**
     * Fetches all documents from {@code target}, sorted by {@code @timestamp} ASC then {@code _tsid} ASC.
     * Each element in the returned list is a map with keys {@code _id}, {@code _tsid}, and {@code _source}.
     */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> fetchSorted(String target) throws IOException {
        Request request = new Request("GET", target + "/_search");
        request.setJsonEntity("""
            {
              "size": 10000,
              "track_total_hits": true,
              "sort": [{"@timestamp": "asc"}, {"_tsid": "asc"}],
              "docvalue_fields": ["_tsid"],
              "_source": true
            }
            """);
        ObjectPath response = ObjectPath.createFromResponse(client().performRequest(request));
        List<Object> rawHits = response.evaluate("hits.hits");
        int totalHits = response.evaluate("hits.total.value");
        assertThat("all documents of " + target + " must fit in one page", rawHits.size(), equalTo(totalHits));
        List<Map<String, Object>> result = new ArrayList<>(rawHits.size());
        for (Object rawHit : rawHits) {
            Map<String, Object> hit = (Map<String, Object>) rawHit;
            String id = (String) hit.get("_id");
            List<Object> tsidList = (List<Object>) ((Map<String, Object>) hit.get("fields")).get("_tsid");
            Object tsid = tsidList != null && tsidList.isEmpty() == false ? tsidList.get(0) : null;
            Map<String, Object> source = (Map<String, Object>) hit.get("_source");
            result.add(Map.of("_id", id, "_tsid", tsid, "_source", source));
        }
        return result;
    }

    /**
     * Returns the {@code docs.count} value for every primary shard of {@code target}, sorted by shard index.
     * Uses {@code _stats?level=shards} to access per-shard statistics.
     */
    @SuppressWarnings("unchecked")
    private static List<Integer> primaryShardDocCounts(String target) throws IOException {
        ObjectPath stats = ObjectPath.createFromResponse(client().performRequest(new Request("GET", target + "/_stats?level=shards")));
        // Navigate to the write index under _all.primaries — but we need per-shard, so use indices.<name>.shards
        Map<String, Object> indicesMap = stats.evaluate("indices");
        // There is exactly one write index backing this freshly created data stream.
        String indexName = indicesMap.keySet().iterator().next();
        Map<String, Object> shardsMap = (Map<String, Object>) ((Map<String, Object>) indicesMap.get(indexName)).get("shards");
        List<Integer> counts = new ArrayList<>(shardsMap.size());
        // Iterate shards in numeric order (0, 1, 2, ...)
        int numShards = shardsMap.size();
        for (int s = 0; s < numShards; s++) {
            List<Object> shardEntries = (List<Object>) shardsMap.get(String.valueOf(s));
            // Each shard has a primary and optionally replicas; we want the primary.
            for (Object entry : shardEntries) {
                Map<String, Object> shardStat = (Map<String, Object>) entry;
                Boolean routing_primary = (Boolean) ((Map<String, Object>) shardStat.get("routing")).get("primary");
                if (Boolean.TRUE.equals(routing_primary)) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> docs = (Map<String, Object>) shardStat.get("docs");
                    counts.add(((Number) docs.get("count")).intValue());
                    break;
                }
            }
        }
        return counts;
    }

}
