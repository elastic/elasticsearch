/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.aggregatemetric.mapper;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.AbstractColumnarMapperCompatibilityTestCase;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.TimeSeriesRoutingHashFieldMapper;
import org.elasticsearch.index.mapper.TsidExtractingIdFieldMapper;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.aggregatemetric.AggregateMetricMapperPlugin;
import org.junit.Before;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

/**
 * Parity tests for {@link AggregateMetricDoubleFieldMapper#mapColumnGroupBatch} against the row path.
 * <p>
 * The {@link AbstractColumnarMapperCompatibilityTestCase} harness drives the group mapper through
 * {@link org.elasticsearch.index.mapper.ColumnGroupResolver}: it recognises the leaves the encoder produces for an aggregate metric
 * object, such as {@code m.min} and {@code m.value_count}, as owned by the {@code aggregate_metric_double} group mapper, and calls
 * {@code mapColumnGroupBatch} with all of them. The comparison covers the doc-values field the mapper writes for every metric.
 * <p>
 * Each test runs in one index mode that takes the batch path, picked at random.
 */
public class AggregateMetricDoubleFieldMapperColumnarCompatibilityTests extends AbstractColumnarMapperCompatibilityTestCase {

    private static final String FIELD = "m";
    private static final List<String> ALL_METRICS = List.of("min", "max", "sum", "value_count");

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new AggregateMetricMapperPlugin());
    }

    private static final BytesRef TSID = new BytesRef(new byte[] { 0x01, 0x02, 0x03, 0x04, 0x05 });
    private static final int ROUTING_HASH = 42;
    private static final String ROUTING = TimeSeriesRoutingHashFieldMapper.encode(ROUTING_HASH);
    // epoch millis: 2024-01-15T12:00:00.000Z
    private static final long TIMESTAMP = 1705320000000L;

    private IndexMode indexMode;

    @Before
    public void pickIndexMode() {
        indexMode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR, IndexMode.VECTORDB_COLUMNAR, IndexMode.TIME_SERIES);
    }

    /** Settings for an index in {@link #indexMode}, one of the modes whose indices take the batch path. */
    private Settings escfEligibleSettings() {
        final Settings.Builder settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), indexMode.getName())
            .put(RecoverySettings.INDICES_RECOVERY_SOURCE_ENABLED_SETTING.getKey(), false);
        if (indexMode.isTsdb()) {
            settings.put(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim")
                .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
                .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
                .put(IndexSettings.SYNTHETIC_ID.getKey(), false);
        }
        return settings.build();
    }

    private XContentBuilder metricMapping() throws IOException {
        return metricMapping(ALL_METRICS, b -> {});
    }

    private XContentBuilder metricMapping(List<String> metrics) throws IOException {
        return metricMapping(metrics, b -> {});
    }

    /**
     * Maps {@code m} as an aggregate metric with {@code metrics} and {@code options}. A time-series index also gets the
     * {@code @timestamp} and dimension fields it requires; the dimension is left out of the documents, which carry the coordinator's
     * tsid instead.
     */
    private XContentBuilder metricMapping(List<String> metrics, CheckedConsumer<XContentBuilder, IOException> options) throws IOException {
        return mapping(b -> {
            if (indexMode.isTsdb()) {
                b.startObject("@timestamp").field("type", "date").endObject();
                b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            }
            b.startObject(FIELD).field("type", "aggregate_metric_double").field("metrics", metrics);
            if (indexMode.isTsdb() && randomBoolean()) {
                b.field("time_series_metric", "gauge");
            }
            options.accept(b);
            b.endObject();
        });
    }

    /**
     * A document with the given JSON {@code source}, plus the {@code @timestamp} that time-series and logsdb indices
     * demand. A time-series document also gets the {@code _id} and routing the coordinator derives from the timestamp and
     * the tsid; the timestamp varies with {@code seqNo} to keep those {@code _id}s distinct.
     */
    private Doc metricDoc(long seqNo, String source) {
        final long timestamp = TIMESTAMP + seqNo;
        return switch (indexMode) {
            case COLUMNAR, VECTORDB_COLUMNAR -> doc("d" + seqNo, seqNo, source);
            case LOGSDB_COLUMNAR -> doc("d" + seqNo, seqNo, withTimestamp(source, timestamp));
            case TIME_SERIES -> doc(
                TsidExtractingIdFieldMapper.createId(ROUTING_HASH, TSID, timestamp),
                ROUTING,
                TSID,
                seqNo,
                withTimestamp(source, timestamp)
            );
            default -> throw new AssertionError("not an index mode the batch path runs in: " + indexMode);
        };
    }

    private static String withTimestamp(String source, long timestamp) {
        final String fields = source.substring(1);
        return "{\"@timestamp\":" + timestamp + (fields.equals("}") ? "" : ",") + fields;
    }

    public void testMultipleDocs() throws IOException {
        assertColumnarMatchesXContent(
            metricMapping(),
            escfEligibleSettings(),
            batch(
                "multiple docs",
                1L,
                metricDoc(1L, "{\"m\":{\"min\":-1.5,\"max\":7.25,\"sum\":12.5,\"value_count\":3}}"),
                metricDoc(2L, "{\"m\":{\"min\":0.0,\"max\":0.0,\"sum\":0.0,\"value_count\":0}}"),
                metricDoc(3L, "{\"m\":{\"min\":-100.125,\"max\":1.0E10,\"sum\":-3.75,\"value_count\":2147483647}}")
            )
        );
    }

    /** Only the mapped metrics are written; each subset of them takes the batch path. */
    public void testSubsetOfMetrics() throws IOException {
        final List<String> metrics = randomNonEmptySubsetOf(ALL_METRICS);
        final StringBuilder first = new StringBuilder("{\"m\":{");
        final StringBuilder second = new StringBuilder("{\"m\":{");
        for (int i = 0; i < metrics.size(); i++) {
            final String separator = i == 0 ? "" : ",";
            final boolean count = metrics.get(i).equals("value_count");
            first.append(separator).append('"').append(metrics.get(i)).append("\":").append(count ? "4" : "2.5");
            second.append(separator).append('"').append(metrics.get(i)).append("\":").append(count ? "9" : "8.75");
        }
        first.append("}}");
        second.append("}}");
        assertColumnarMatchesXContent(
            metricMapping(metrics),
            escfEligibleSettings(),
            batch("subset of metrics " + metrics, 1L, metricDoc(1L, first.toString()), metricDoc(2L, second.toString()))
        );
    }

    /** The deprecated {@code default_metric} only changes how the field is queried, so it neither changes nor refuses the batch path. */
    public void testDefaultMetric() throws IOException {
        final List<String> metrics = randomNonEmptySubsetOf(ALL_METRICS);
        final String defaultMetric = randomFrom(metrics);
        final Map<String, String> values = Map.of("min", "1.5", "max", "2.5", "sum", "4.0", "value_count", "2");
        final StringBuilder source = new StringBuilder("{\"m\":{");
        for (int i = 0; i < metrics.size(); i++) {
            source.append(i == 0 ? "" : ",").append('"').append(metrics.get(i)).append("\":").append(values.get(metrics.get(i)));
        }
        source.append("}}");
        assertColumnarMatchesXContent(
            metricMapping(metrics, b -> b.field("default_metric", defaultMetric)),
            escfEligibleSettings(),
            batch("default metric " + defaultMetric, 1L, metricDoc(1L, source.toString()), metricDoc(2L, "{}"))
        );
        assertWarnings("Parameter [default_metric] is deprecated and will be removed in a future version");
    }

    /** Metrics written in any order: the mapper keys off the relative path, not leaf order. */
    public void testKeysInEitherOrder() throws IOException {
        assertColumnarMatchesXContent(
            metricMapping(),
            escfEligibleSettings(),
            batch(
                "keys in either order",
                1L,
                metricDoc(1L, "{\"m\":{\"value_count\":2,\"sum\":3.0,\"max\":2.0,\"min\":1.0}}"),
                metricDoc(2L, "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2}}")
            )
        );
    }

    /**
     * Integers in the double metrics, and integral doubles in {@code value_count}, which the row path accepts although it does not
     * coerce that metric. Mixed in one column, they make the encoder build columns of mixed types.
     */
    public void testIntegersAndDoublesMixed() throws IOException {
        assertColumnarMatchesXContent(
            metricMapping(),
            escfEligibleSettings(),
            batch(
                "integers and doubles mixed",
                1L,
                metricDoc(1L, "{\"m\":{\"min\":1,\"max\":5,\"sum\":12,\"value_count\":4}}"),
                metricDoc(2L, "{\"m\":{\"min\":1.5,\"max\":5.5,\"sum\":12.25,\"value_count\":5.0}}"),
                metricDoc(3L, "{\"m\":{\"min\":-9007199254740993,\"max\":9007199254740993,\"sum\":0,\"value_count\":1}}")
            )
        );
    }

    /** A null value produces a leaf at the field's own path rather than the group's leaves, and indexes nothing on either path. */
    public void testNullAtOwnPath() throws IOException {
        assertColumnarMatchesXContent(
            metricMapping(),
            escfEligibleSettings(),
            batch("null at own path", 1L, metricDoc(1L, "{\"m\":null}"), metricDoc(2L, "{}"), metricDoc(3L, "{\"m\":null}"))
        );
    }

    /**
     * A batch mixing a null own-path leaf with the object form: the harness routes the null leaf to
     * {@code doMapColumnBatch} and the sub-leaves to {@code mapColumnGroupBatch}.
     */
    public void testMixedNullAndObjectForm() throws IOException {
        assertColumnarMatchesXContent(
            metricMapping(),
            escfEligibleSettings(),
            batch(
                "mixed null and object form",
                1L,
                metricDoc(1L, "{\"m\":null}"),
                metricDoc(2L, "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2}}"),
                metricDoc(3L, "{}")
            )
        );
    }

    public void testLargerMixedBatch() throws IOException {
        assertColumnarMatchesXContent(
            metricMapping(),
            escfEligibleSettings(),
            batch(
                "larger mixed batch",
                2L,  // non-trivial primary term
                metricDoc(1L, "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2}}"),
                metricDoc(2L, "{}"),
                metricDoc(3L, "{\"m\":null}"),
                metricDoc(4L, "{\"m\":{\"min\":-4,\"max\":-4,\"sum\":-4,\"value_count\":1}}"),
                metricDoc(5L, "{\"m\":{\"value_count\":7,\"sum\":70.5,\"min\":0.5,\"max\":20.0}}"),
                metricDoc(6L, "{}"),
                metricDoc(7L, "{\"m\":{\"min\":3.25,\"max\":3.25,\"sum\":3.25,\"value_count\":1}}")
            )
        );
    }

    // -------------------------------------------------------------------------
    // Bail-out tests — shapes the batch path must refuse so the row path handles them.
    // -------------------------------------------------------------------------

    public void testOwnPathObjectFormsFallBack() throws IOException {
        // An empty object, a scalar, and an array of metric objects all produce a single leaf at the field's own path that is not a
        // JSON null.
        for (String source : List.of(
            "{\"m\":{}}",
            "{\"m\":\"not a metric\"}",
            "{\"m\":42}",
            "{\"m\":[{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2},{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2}]}"
        )) {
            assertFallsBack(metricMapping(), source);
        }
    }

    /**
     * Arrays at the field's own path that the row path accepts: an empty array and an array of a null index nothing, and an array of
     * one metric object indexes that object. The batch path refuses all three, which costs only the fallback.
     */
    public void testOwnPathArraysRowPathAcceptsFallBack() throws IOException {
        for (String source : List.of("{\"m\":[]}", "{\"m\":[null]}", "{\"m\":[{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2}]}")) {
            final UnsupportedOperationException e = assertFallsBack(metricMapping(), source);
            assertThat(source, e.getMessage(), containsString("at own path uses an unsupported value form"));
        }
    }

    /** A metric key repeated in one object is refused while the batch is built, as the row path's parser refuses it. */
    public void testDuplicateMetricKeyFallsBack() {
        final String source = "{\"m\":{\"min\":1.0,\"min\":0.5,\"max\":2.0,\"sum\":3.0,\"value_count\":2}}";
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> assertColumnarMatchesXContent(metricMapping(), escfEligibleSettings(), batch("falls back", 1L, metricDocs(source)))
        );
        assertThat(e.getMessage(), containsString("Duplicate field [min]"));
    }

    /** An empty object beside a full one: the group leaves are fine, so the own-path leaf has to refuse the batch. */
    public void testEmptyObjectMixedWithObjectFormFallsBack() throws IOException {
        final UnsupportedOperationException e = assertFallsBack(
            metricMapping(),
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2}}",
            "{\"m\":{}}"
        );
        assertThat(e.getMessage(), containsString("at own path uses an unsupported value form"));
    }

    /** A document missing a metric while another has all, so the batch passes resolution and the per-row check refuses it. */
    public void testMissingMetricInMixedBatchFallsBack() throws IOException {
        final UnsupportedOperationException e = assertFallsBack(
            metricMapping(),
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2}}",
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0}}"
        );
        assertThat(e.getMessage(), containsString("must contain all metrics"));
    }

    /** Checks the row path makes in the mapper rather than in the number mappers, which the batch path must repeat. */
    public void testMapperValidationBailOuts() throws IOException {
        assertGroupBailOut("{\"m\":{\"min\":2.0,\"max\":1.0,\"sum\":3.0,\"value_count\":2}}", "max value cannot be smaller than min value");
        assertGroupBailOut("{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":-1}}", "cannot be a negative number");
        // The row path demands a number token before parsing, so the number mapper does not get to coerce a string or read a null.
        assertGroupBailOut("{\"m\":{\"min\":\"1.0\",\"max\":2.0,\"sum\":3.0,\"value_count\":2}}", "[min] value in document [0] is [");
        assertGroupBailOut("{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":null,\"value_count\":2}}", "[sum] value in document [0] is [");
        assertGroupBailOut("{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":[3.0],\"value_count\":2}}", "[sum] value in document [0] is [");
        assertGroupBailOut("{\"m\":{\"min\":{},\"max\":2.0,\"sum\":3.0,\"value_count\":2}}", "[min] value in document [0] is [KEY_VALUE]");
        assertGroupBailOut(
            "{\"m\":{\"min\":[],\"max\":2.0,\"sum\":3.0,\"value_count\":2}}",
            "[min] value in document [0] is [UNION_ARRAY]"
        );
        assertGroupBailOut("{\"m\":{\"min\":true,\"max\":2.0,\"sum\":3.0,\"value_count\":2}}", "[min] value in document [0] is [TRUE]");
        // The encoder keeps an integer too large for a long as a string, which the row path's double mapper would read as a number.
        assertGroupBailOut(
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":18446744073709551616,\"value_count\":2}}",
            "[sum] value in document [0] is [STRING]"
        );
    }

    /**
     * An empty object or array as the only mapped metric, in every document: the encoder still emits a leaf at the metric's path, so
     * the batch passes resolution and the mapper refuses it.
     */
    public void testEmptyValueAsOnlyMetricFallsBack() throws IOException {
        for (String source : List.of("{\"m\":{\"min\":{}}}", "{\"m\":{\"min\":[]}}")) {
            final UnsupportedOperationException e = assertFallsBack(metricMapping(List.of("min")), source, source);
            assertThat(source, e.getMessage(), containsString("[min] value in document [0] is ["));
        }
    }

    /** {@code -0.0} is not below {@code 0.0}, so a max of {@code -0.0} with a min of {@code 0.0} is valid on both paths. */
    public void testSignedZeroMinMax() throws IOException {
        assertColumnarMatchesXContent(
            metricMapping(),
            escfEligibleSettings(),
            batch(
                "signed zero min and max",
                1L,
                metricDoc(1L, "{\"m\":{\"min\":0.0,\"max\":-0.0,\"sum\":0,\"value_count\":0}}"),
                metricDoc(2L, "{\"m\":{\"min\":-0.0,\"max\":0.0,\"sum\":-0.0,\"value_count\":0}}")
            )
        );
    }

    /** Values the number mappers reject, as they do for the row path; they fall the batch back from within those mappers. */
    public void testNumberMapperValidationBailOuts() throws IOException {
        for (String source : List.of(
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2.5}}",
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2147483648}}",
            // Truncates to 0 for the mapper's own negative check, so only the integer mapper refuses it.
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":-0.5}}",
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":1e400,\"value_count\":2}}"
        )) {
            expectThrows(
                IllegalArgumentException.class,
                source,
                () -> assertColumnarMatchesXContent(metricMapping(), escfEligibleSettings(), batch("falls back", 1L, metricDocs(source)))
            );
        }
    }

    /**
     * {@code ignore_malformed: true} does not license the batch path to accept malformed input: only the row
     * path records the value in {@code _ignored_source} and the field in {@code _ignored}.
     */
    public void testMalformedStillFallsBackUnderIgnoreMalformed() throws IOException {
        // TODO: add proper support for ignore_malformed, see issue https://github.com/elastic/elasticsearch/issues/169212
        for (boolean ignoreMalformed : List.of(true, false)) {
            assertFallsBack(
                metricMapping(ALL_METRICS, b -> b.field("ignore_malformed", ignoreMalformed)),
                "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":-1}}"
            );
        }
    }

    /**
     * Path sets the row path rejects in every document: an unknown or unmapped metric, a dotted key, and a mapped metric missing
     * throughout. {@link AggregateMetricDoubleFieldMapper#doSupportsColumnarParse} refuses them once the batch's paths are known, so
     * the batch falls back before any of it is mapped.
     */
    public void testUnsupportedPathsFallBackAtResolution() throws IOException {
        assertResolutionRefuses(
            metricMapping(List.of("min", "max")),
            "of paths [[extra], [max], [min]]",
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"extra\":3}}"
        );
        assertResolutionRefuses(
            metricMapping(List.of("min", "max")),
            "of paths [[max], [min], [sum]]",
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0}}"
        );
        assertResolutionRefuses(metricMapping(List.of("min", "max")), "of paths [[min]]", "{\"m\":{\"min\":1.0}}");
        assertResolutionRefuses(metricMapping(List.of("min", "max")), "of paths [[max], [min.x]]", "{\"m\":{\"min.x\":1.0,\"max\":2.0}}");
    }

    /**
     * Shapes that could put two values of a metric into one document, which the row path rejects: the object form beside a dotted key
     * for one of its metrics, and the field inside an array of objects. Both fall back at resolution.
     */
    public void testMultipleValuesPerDocumentFallBackAtResolution() throws IOException {
        assertResolutionRefuses(
            metricMapping(),
            "leaf [m.min] is not in an object at the group mapper's path [m]",
            "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2},\"m.min\":0.5}"
        );
        final XContentBuilder objectMapping = mapping(b -> {
            if (indexMode.isTsdb()) {
                b.startObject("@timestamp").field("type", "date").endObject();
                b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            }
            b.startObject("o").startObject("properties");
            b.startObject(FIELD).field("type", "aggregate_metric_double").field("metrics", ALL_METRICS).endObject();
            b.endObject().endObject();
        });
        final String metric = "{\"m\":{\"min\":1.0,\"max\":2.0,\"sum\":3.0,\"value_count\":2}}";
        for (String source : List.of("{\"o\":[" + metric + "," + metric + "]}", "{\"o\":[" + metric + "]}")) {
            assertResolutionRefuses(objectMapping, "leaf [o] has no mapper", source);
        }
    }

    // -------------------------------------------------------------------------
    // Eligibility — index modes and mappings decide whether the batch path is taken at all.
    // -------------------------------------------------------------------------

    /** Outside strict-columnar and TSDB index modes the batch path is disabled altogether. */
    public void testNonColumnarModeFallsBack() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB);
        final MapperService ms = createMapperService(
            Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build(),
            mapping(b -> b.startObject(FIELD).field("type", "aggregate_metric_double").field("metrics", ALL_METRICS).endObject())
        );
        final AggregateMetricDoubleFieldMapper mapper = (AggregateMetricDoubleFieldMapper) ms.mappingLookup().getMapper(FIELD);
        assertFalse(
            "aggregate_metric_double must not take the columnar path in [" + mode + "] index mode",
            mapper.supportsColumnarParse(ms.getIndexSettings(), Set.of())
        );
    }

    /** Asserts {@code source} makes the group mapper bail out, and that it bailed for the expected reason. */
    private void assertGroupBailOut(String source, String expectedMessage) throws IOException {
        final UnsupportedOperationException e = assertFallsBack(metricMapping(), source);
        assertThat(source, e.getMessage(), containsString(expectedMessage));
    }

    /**
     * Asserts that the batch path refuses {@code sources}, one document each, so {@code ShardBatchMapper} falls back to the row
     * path. The batch runs through the full harness, so it must pass {@code ShardBatchMapper.resolveMappers} and reach the mapper.
     */
    private UnsupportedOperationException assertFallsBack(XContentBuilder mapping, String... sources) {
        return expectThrows(
            UnsupportedOperationException.class,
            String.join(", ", sources),
            () -> assertColumnarMatchesXContent(mapping, escfEligibleSettings(), batch("falls back", 1L, metricDocs(sources)))
        );
    }

    /**
     * Asserts that {@code ShardBatchMapper.resolveMappers} refuses {@code sources}, one document each, so the batch falls back to the
     * row path before any mapper sees it, and that the harness names {@code expectedCause} among the reasons.
     */
    private void assertResolutionRefuses(XContentBuilder mapping, String expectedCause, String... sources) {
        final AssertionError e = expectThrows(
            AssertionError.class,
            String.join(", ", sources),
            () -> assertColumnarMatchesXContent(mapping, escfEligibleSettings(), batch("falls back", 1L, metricDocs(sources)))
        );
        assertThat(e.getMessage(), containsString("resolveMappers refused"));
        assertThat(e.getMessage(), containsString(expectedCause));
    }

    private Doc[] metricDocs(String... sources) {
        final Doc[] docs = new Doc[sources.length];
        for (int i = 0; i < sources.length; i++) {
            docs[i] = metricDoc(i + 1, sources[i]);
        }
        return docs;
    }
}
