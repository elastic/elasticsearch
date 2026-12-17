/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.analytics.mapper;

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
import org.elasticsearch.xpack.analytics.AnalyticsPlugin;
import org.junit.Before;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

/**
 * Parity tests for {@link ExponentialHistogramFieldMapper#mapColumnGroupBatch} against the row path.
 * <p>
 * The {@link AbstractColumnarMapperCompatibilityTestCase} harness drives the group mapper through
 * {@link org.elasticsearch.index.mapper.ColumnGroupResolver}: it recognises the leaves the encoder produces for an exponential
 * histogram object, such as {@code h.scale} and {@code h.positive.indices}, as owned by the {@code exponential_histogram} group
 * mapper, and calls {@code mapColumnGroupBatch} with all of them. The comparison covers every doc-values field the mapper writes:
 * the encoded buckets, the zero threshold, the value count, and the sum, min and max.
 * <p>
 * The per-value checks of {@link ExponentialHistogramParser#parseColumns} are covered by {@link ExponentialHistogramParserTests};
 * the bail-out tests here cover the shapes refused at resolution and the checks only the mapper makes.
 * <p>
 * Each test runs in one index mode that takes the batch path, picked at random.
 */
public class ExponentialHistogramFieldMapperColumnarCompatibilityTests extends AbstractColumnarMapperCompatibilityTestCase {

    private static final String FIELD = "h";

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new AnalyticsPlugin());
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

    private XContentBuilder histogramMapping() throws IOException {
        return histogramMapping(b -> {});
    }

    /**
     * Maps {@code h} as an exponential histogram with {@code options}. A time-series index also gets the {@code @timestamp} and
     * dimension fields it requires; the dimension is left out of the documents, which carry the coordinator's tsid instead.
     */
    private XContentBuilder histogramMapping(CheckedConsumer<XContentBuilder, IOException> options) throws IOException {
        return mapping(b -> {
            if (indexMode.isTsdb()) {
                b.startObject("@timestamp").field("type", "date").endObject();
                b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            }
            b.startObject(FIELD).field("type", "exponential_histogram");
            if (indexMode.isTsdb() && randomBoolean()) {
                b.field("time_series_metric", "histogram");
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
    private Doc histogramDoc(long seqNo, String source) {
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
            histogramMapping(),
            escfEligibleSettings(),
            batch(
                "multiple docs",
                1L,
                histogramDoc(1L, "{\"h\":{\"scale\":2,\"positive\":{\"indices\":[1,5,9],\"counts\":[3,8,1]}}}"),
                histogramDoc(
                    2L,
                    "{\"h\":{\"scale\":-3,\"zero\":{\"threshold\":0.25,\"count\":4},"
                        + "\"negative\":{\"indices\":[-2,0],\"counts\":[1,2]},\"positive\":{\"indices\":[7],\"counts\":[5]}}}"
                ),
                histogramDoc(3L, "{\"h\":{\"scale\":0,\"negative\":{\"indices\":[10,11],\"counts\":[6,7]}}}")
            )
        );
    }

    /** Keys and sub-objects written in any order: the mapper keys off the relative path, not leaf order. */
    public void testKeysInEitherOrder() throws IOException {
        assertColumnarMatchesXContent(
            histogramMapping(),
            escfEligibleSettings(),
            batch(
                "keys in either order",
                1L,
                histogramDoc(1L, "{\"h\":{\"positive\":{\"counts\":[3,8],\"indices\":[1,2]},\"scale\":1,\"zero\":{\"count\":2}}}"),
                histogramDoc(2L, "{\"h\":{\"scale\":1,\"zero\":{\"count\":2},\"positive\":{\"indices\":[1,2],\"counts\":[3,8]}}}")
            )
        );
    }

    /** The row path sorts buckets by index, so an unsorted input must encode identically on the batch path. */
    public void testUnsortedIndices() throws IOException {
        assertColumnarMatchesXContent(
            histogramMapping(),
            escfEligibleSettings(),
            batch(
                "unsorted indices",
                1L,
                histogramDoc(1L, "{\"h\":{\"scale\":0,\"positive\":{\"indices\":[9,-4,3],\"counts\":[1,2,3]}}}"),
                histogramDoc(2L, "{\"h\":{\"scale\":0,\"negative\":{\"indices\":[5,1],\"counts\":[4,5]}}}")
            )
        );
    }

    /** Provided sum, min and max are stored as given, rather than estimated from the buckets. */
    public void testProvidedSumMinMax() throws IOException {
        assertColumnarMatchesXContent(
            histogramMapping(),
            escfEligibleSettings(),
            batch(
                "provided sum min max",
                1L,
                histogramDoc(
                    1L,
                    "{\"h\":{\"scale\":0,\"sum\":12.5,\"min\":-1.5,\"max\":7.25,"
                        + "\"negative\":{\"indices\":[0],\"counts\":[1]},\"positive\":{\"indices\":[1,2],\"counts\":[2,3]}}}"
                ),
                histogramDoc(2L, "{\"h\":{\"scale\":0,\"sum\":3,\"min\":1,\"max\":2,\"positive\":{\"indices\":[0],\"counts\":[2]}}}"),
                // Sum, min and max are independent: one document providing some of them while another provides none.
                histogramDoc(3L, "{\"h\":{\"scale\":0,\"sum\":4.0,\"positive\":{\"indices\":[1],\"counts\":[2]}}}"),
                histogramDoc(4L, "{\"h\":{\"scale\":0,\"positive\":{\"indices\":[1],\"counts\":[2]}}}")
            )
        );
    }

    /**
     * An empty histogram stores a value count of zero but no sum, and no min or max since there is nothing to estimate them from.
     * Its buckets still encode to a value, so it must not be skipped beside real histograms.
     */
    public void testEmptyHistogramsMixedWithValues() throws IOException {
        assertColumnarMatchesXContent(
            histogramMapping(),
            escfEligibleSettings(),
            batch(
                "empty histograms mixed with values",
                1L,
                histogramDoc(1L, "{\"h\":{\"scale\":0,\"positive\":{\"indices\":[1],\"counts\":[2]}}}"),
                histogramDoc(2L, "{\"h\":{\"scale\":3}}"),
                histogramDoc(3L, "{}"),
                histogramDoc(4L, "{\"h\":{\"scale\":0,\"sum\":0.0,\"zero\":{},\"positive\":{},\"negative\":{}}}"),
                histogramDoc(5L, "{\"h\":{\"scale\":0,\"positive\":{\"indices\":[],\"counts\":[]}}}")
            )
        );
    }

    /** A histogram with only a zero bucket has a count, and a min and max estimated from the zero threshold, but no other buckets. */
    public void testZeroBucketOnly() throws IOException {
        assertColumnarMatchesXContent(
            histogramMapping(),
            escfEligibleSettings(),
            batch(
                "zero bucket only",
                1L,
                histogramDoc(1L, "{\"h\":{\"scale\":0,\"zero\":{\"count\":5}}}"),
                histogramDoc(2L, "{\"h\":{\"scale\":0,\"zero\":{\"threshold\":1.5,\"count\":2}}}"),
                histogramDoc(3L, "{\"h\":{\"scale\":0,\"zero\":{\"threshold\":0.5}}}")
            )
        );
    }

    /** Scales at either end of the allowed range, which give the encoder its widest and narrowest buckets. */
    public void testExtremeScales() throws IOException {
        assertColumnarMatchesXContent(
            histogramMapping(),
            escfEligibleSettings(),
            batch(
                "extreme scales",
                1L,
                histogramDoc(1L, "{\"h\":{\"scale\":38,\"positive\":{\"indices\":[-100000,100000],\"counts\":[1,1]}}}"),
                histogramDoc(2L, "{\"h\":{\"scale\":-11,\"negative\":{\"indices\":[-1,0],\"counts\":[3,4]}}}")
            )
        );
    }

    /**
     * A null histogram produces a leaf at the field's own path rather than the group's leaves, and indexes
     * nothing on either path.
     */
    public void testNullAtOwnPath() throws IOException {
        assertColumnarMatchesXContent(
            histogramMapping(),
            escfEligibleSettings(),
            batch("null at own path", 1L, histogramDoc(1L, "{\"h\":null}"), histogramDoc(2L, "{}"), histogramDoc(3L, "{\"h\":null}"))
        );
    }

    /**
     * A batch mixing a null own-path leaf with the object form: the harness routes the null leaf to
     * {@code doMapColumnBatch} and the sub-leaves to {@code mapColumnGroupBatch}.
     */
    public void testMixedNullAndObjectForm() throws IOException {
        assertColumnarMatchesXContent(
            histogramMapping(),
            escfEligibleSettings(),
            batch(
                "mixed null and object form",
                1L,
                histogramDoc(1L, "{\"h\":null}"),
                histogramDoc(2L, "{\"h\":{\"scale\":0,\"positive\":{\"indices\":[1],\"counts\":[2]}}}"),
                histogramDoc(3L, "{}")
            )
        );
    }

    public void testLargerMixedBatch() throws IOException {
        assertColumnarMatchesXContent(
            histogramMapping(),
            escfEligibleSettings(),
            batch(
                "larger mixed batch",
                2L,  // non-trivial primary term
                histogramDoc(1L, "{\"h\":{\"scale\":1,\"positive\":{\"indices\":[1,2],\"counts\":[1,2]}}}"),
                histogramDoc(2L, "{}"),
                histogramDoc(3L, "{\"h\":null}"),
                histogramDoc(4L, "{\"h\":{\"scale\":0}}"),
                histogramDoc(5L, "{\"h\":{\"scale\":4,\"sum\":-3.0,\"negative\":{\"counts\":[7,7],\"indices\":[3,4]}}}"),
                histogramDoc(6L, "{}"),
                histogramDoc(
                    7L,
                    "{\"h\":{\"scale\":0,\"zero\":{\"threshold\":0.1,\"count\":1},\"positive\":{\"indices\":[9],\"counts\":[1]}}}"
                )
            )
        );
    }

    // -------------------------------------------------------------------------
    // Bail-out tests — shapes the batch path must refuse so the row path handles them.
    // -------------------------------------------------------------------------

    public void testOwnPathObjectFormsFallBack() throws IOException {
        // An empty object, a scalar, and an array of histogram objects all produce a single leaf at the
        // field's own path that is not a JSON null.
        for (String source : List.of("{\"h\":{}}", "{\"h\":\"not a histogram\"}", "{\"h\":42}", "{\"h\":[{\"scale\":0},{\"scale\":1}]}")) {
            assertFallsBack(histogramMapping(), source);
        }
    }

    /** An empty object beside a full histogram: the group leaves are fine, so the own-path leaf has to refuse the batch. */
    public void testEmptyObjectMixedWithObjectFormFallsBack() throws IOException {
        final UnsupportedOperationException e = assertFallsBack(histogramMapping(), "{\"h\":{\"scale\":0}}", "{\"h\":{}}");
        assertThat(e.getMessage(), containsString("at own path uses an unsupported value form"));
    }

    /** A document without {@code scale} while another has one, so the batch passes resolution and the per-row check refuses it. */
    public void testMissingScaleInMixedBatchFallsBack() throws IOException {
        final UnsupportedOperationException e = assertFallsBack(
            histogramMapping(),
            "{\"h\":{\"scale\":0,\"zero\":{\"count\":1}}}",
            "{\"h\":{\"zero\":{\"count\":1}}}"
        );
        assertThat(e.getMessage(), containsString("expected field called [scale]"));
    }

    /** Checks the row path makes in the mapper rather than in {@link ExponentialHistogramParser}, which the batch path must repeat. */
    public void testMapperValidationBailOuts() throws IOException {
        assertGroupBailOut("{\"h\":{\"scale\":0,\"sum\":1.0}}", "sum field must be zero if the histogram is empty, but got 1.0");
        assertGroupBailOut("{\"h\":{\"scale\":0,\"min\":1.0}}", "min field must be null if the histogram is empty, but got 1.0");
        assertGroupBailOut("{\"h\":{\"scale\":0,\"max\":1.0}}", "max field must be null if the histogram is empty, but got 1.0");
        assertGroupBailOut(
            "{\"h\":{\"scale\":0,\"positive\":{\"indices\":[1,2],\"counts\":[9223372036854775807,1]}}}",
            "has a total value count exceeding the allowed maximum value of " + Long.MAX_VALUE
        );
    }

    /**
     * {@code ignore_malformed: true} does not license the batch path to accept malformed input: only the row
     * path records the value in {@code _ignored_source} and the field in {@code _ignored}.
     */
    public void testMalformedStillFallsBackUnderIgnoreMalformed() throws IOException {
        for (boolean ignoreMalformed : List.of(true, false)) {
            assertFallsBack(
                histogramMapping(b -> b.field("ignore_malformed", ignoreMalformed)),
                "{\"h\":{\"scale\":0,\"positive\":{\"indices\":[1],\"counts\":[-1]}}}"
            );
        }
    }

    /**
     * Path sets the row path rejects, or that every document lacks {@code scale} in.
     * {@link ExponentialHistogramFieldMapper#doSupportsColumnarParse} refuses them once the batch's paths are known, so the batch
     * falls back before any of it is mapped.
     */
    public void testUnsupportedPathsFallBackAtResolution() throws IOException {
        assertResolutionRefuses(histogramMapping(), "of paths [[extra], [scale]]", "{\"h\":{\"scale\":0,\"extra\":3}}");
        assertResolutionRefuses(
            histogramMapping(),
            "of paths [[positive, counts], [positive, extra], [scale]]",
            "{\"h\":{\"scale\":0,\"positive\":{\"counts\":[1],\"extra\":[1]}}}"
        );
        assertResolutionRefuses(histogramMapping(), "of paths [[zero, count]]", "{\"h\":{\"zero\":{\"count\":1}}}");
    }

    /**
     * The row path reads keys as field names of the histogram's object and its sub-objects, never as dotted names, so the batch
     * path refuses a dotted spelling of a known path.
     */
    public void testDottedKeysFallBackAtResolution() throws IOException {
        assertResolutionRefuses(histogramMapping(), "of paths [[scale], [zero.count]]", "{\"h\":{\"scale\":0,\"zero.count\":1}}");
    }

    /**
     * The T-Digest form is refused whatever {@code coerce} says, its keys being outside the exponential histogram form. It is the
     * only input the row path consults {@code coerce} for — converting it when {@code true}, rejecting it when {@code false} — so the
     * batch path must stay out of both.
     */
    public void testTDigestFormFallsBack() throws IOException {
        for (boolean coerce : List.of(true, false)) {
            assertResolutionRefuses(
                histogramMapping(b -> b.field("coerce", coerce)),
                "does not support columnar parse of paths",
                "{\"h\":{\"values\":[1.0,2.0],\"counts\":[3,4]}}"
            );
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
            mapping(b -> b.startObject(FIELD).field("type", "exponential_histogram").endObject())
        );
        final ExponentialHistogramFieldMapper mapper = (ExponentialHistogramFieldMapper) ms.mappingLookup().getMapper(FIELD);
        assertFalse(
            "exponential_histogram must not take the columnar path in [" + mode + "] index mode",
            mapper.supportsColumnarParse(ms.getIndexSettings(), Set.of())
        );
    }

    /** Asserts {@code source} makes the group mapper bail out, and that it bailed for the expected reason. */
    private void assertGroupBailOut(String source, String expectedMessage) throws IOException {
        final UnsupportedOperationException e = assertFallsBack(histogramMapping(), source);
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
            () -> assertColumnarMatchesXContent(mapping, escfEligibleSettings(), batch("falls back", 1L, histogramDocs(sources)))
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
            () -> assertColumnarMatchesXContent(mapping, escfEligibleSettings(), batch("falls back", 1L, histogramDocs(sources)))
        );
        assertThat(e.getMessage(), containsString("resolveMappers refused"));
        assertThat(e.getMessage(), containsString(expectedCause));
    }

    private Doc[] histogramDocs(String... sources) {
        final Doc[] docs = new Doc[sources.length];
        for (int i = 0; i < sources.length; i++) {
            docs[i] = histogramDoc(i + 1, sources[i]);
        }
        return docs;
    }
}
