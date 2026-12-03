/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.List;
import java.util.Set;

/**
 * Parity tests for {@link BooleanFieldMapper#mapColumnBatch} against the row path.
 * Each test passes the same documents through both the columnar and x-content parse paths
 * and asserts that the resulting Lucene fields are identical.
 */
public class BooleanFieldMapperColumnarCompatibilityTests extends AbstractColumnarMapperCompatibilityTestCase {

    private static final String FIELD = "f";

    private static Settings columnarSettings() {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .build();
    }

    // ---- basic boolean values ------------------------------------------------------------------

    public void testTrueValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            columnarSettings(),
            batch("true value", 1L, doc("d1", 1L, "{\"f\":true}"))
        );
    }

    public void testFalseValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            columnarSettings(),
            batch("false value", 1L, doc("d1", 1L, "{\"f\":false}"))
        );
    }

    public void testAbsentDoc() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            columnarSettings(),
            batch("absent doc", 1L, doc("d1", 1L, "{}"))
        );
    }

    public void testMixedAbsentPresent() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            columnarSettings(),
            batch("mixed absent/present", 1L, doc("d1", 1L, "{\"f\":true}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":false}"))
        );
    }

    public void testMultipleDocs() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            columnarSettings(),
            batch(
                "multiple docs",
                1L,
                doc("d1", 1L, "{\"f\":true}"),
                doc("d2", 2L, "{\"f\":false}"),
                doc("d3", 3L, "{\"f\":true}"),
                doc("d4", 4L, "{}")
            )
        );
    }

    public void testAllFalse() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            columnarSettings(),
            batch("all false", 1L, doc("d1", 1L, "{\"f\":false}"), doc("d2", 2L, "{\"f\":false}"), doc("d3", 3L, "{\"f\":false}"))
        );
    }

    // ---- null_value ---------------------------------------------------------------------------

    /**
     * When {@code null_value} is set, absent fields are substituted with the configured boolean.
     * This exercises the validity-bit hole path in {@link BooleanFieldMapper#booleansToLongs}.
     */
    public void testNullValueSubstitutedForAbsentDoc() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("null_value", true).endObject()),
            columnarSettings(),
            batch("null_value for absent docs", 1L, doc("d1", 1L, "{\"f\":true}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":false}"))
        );
    }

    public void testNullValueFalseSubstitutedForAbsentDoc() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("null_value", false).endObject()),
            columnarSettings(),
            batch(
                "null_value=false for absent docs",
                1L,
                doc("d1", 1L, "{\"f\":true}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":false}")
            )
        );
    }

    // ---- indexed=true -------------------------------------------------------------------------

    /**
     * Explicit {@code index=true} emits both a {@code StringField} ("T"/"F") and a
     * {@code SortedNumericDocValuesField} (1/0). The columnar path must emit both a
     * {@link org.elasticsearch.escf.LuceneBinaryColumn} and a {@link org.elasticsearch.escf.LuceneLongColumn}.
     */
    public void testIndexedTrueValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("index", true).endObject()),
            columnarSettings(),
            batch("indexed true value", 1L, doc("d1", 1L, "{\"f\":true}"))
        );
    }

    public void testIndexedFalseValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("index", true).endObject()),
            columnarSettings(),
            batch("indexed false value", 1L, doc("d1", 1L, "{\"f\":false}"))
        );
    }

    public void testIndexedWithAbsentDoc() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("index", true).endObject()),
            columnarSettings(),
            batch("indexed with absent doc", 1L, doc("d1", 1L, "{\"f\":true}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":false}"))
        );
    }

    public void testIndexedMultipleDocs() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("index", true).endObject()),
            columnarSettings(),
            batch(
                "indexed multiple docs",
                1L,
                doc("d1", 1L, "{\"f\":true}"),
                doc("d2", 2L, "{\"f\":false}"),
                doc("d3", 3L, "{\"f\":true}"),
                doc("d4", 4L, "{}")
            )
        );
    }

    // ---- field only in documents of another shard ---------------------------------------------

    public void testFieldOnlyInDocsOfOtherShard() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            columnarSettings(),
            List.of("{\"f\":true}"),
            batch("field only on other shard", 1L, doc("d1", 1L, "{}"), doc("d2", 2L, "{}"))
        );
    }

    public void testIndexedFieldOnlyInDocsOfOtherShard() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("index", true).endObject()),
            columnarSettings(),
            List.of("{\"f\":true}", "{\"f\":false}"),
            batch("indexed field only on other shard", 1L, doc("d1", 1L, "{}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{}"))
        );
    }

    // ---- explicit index=false -----------------------------------------------------------------

    /**
     * Explicit {@code index=false} mirrors the default in columnar mode (where
     * {@code index.mapping.index_disabled_by_default=true}), but is stated explicitly so the test
     * remains meaningful if the default ever changes. Emits only a {@code SortedNumericDocValuesField}.
     */
    public void testExplicitlyNotIndexed() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("index", false).endObject()),
            columnarSettings(),
            batch("explicitly not-indexed", 1L, doc("d1", 1L, "{\"f\":true}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":false}"))
        );
    }

    // ---- multi-value / null / ignore_malformed (awaiting full implementation) -----------------

    /**
     * Columnar-mode settings leaving {@code doc_values.multi_value} at its default of {@code true},
     * so array values reach the mapper instead of being rejected at parse time.
     */
    private static Settings multiValueColumnarSettings() {
        return Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
    }

    // ---- stored field support ------------------------------------------------------------------

    private static final BytesRef ST_TSID = new BytesRef(new byte[] { 0x01, 0x02, 0x03, 0x04, 0x05 });
    private static final int ST_ROUTING_HASH = 42;
    private static final String ST_ROUTING = TimeSeriesRoutingHashFieldMapper.encode(ST_ROUTING_HASH);
    // epoch millis: 2024-01-15T12:00:00.000Z
    private static final long ST_TS_A = 1705320000000L;

    private static Settings tsdbSettings() {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim")
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .put(IndexSettings.SYNTHETIC_ID.getKey(), false)
            .build();
    }

    public void testStoredTrueValue() throws IOException {
        final String id = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "boolean").field("store", true).endObject();
        }),
            tsdbSettings(),
            batch("boolean stored true", 1L, doc(id, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":true}"))
        );
    }

    public void testStoredFalseValue() throws IOException {
        final String id = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "boolean").field("store", true).endObject();
        }),
            tsdbSettings(),
            batch("boolean stored false", 1L, doc(id, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":false}"))
        );
    }

    public void testStoredAbsentDoc() throws IOException {
        final String id = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "boolean").field("store", true).endObject();
        }), tsdbSettings(), batch("boolean stored absent", 1L, doc(id, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + "}")));
    }

    public void testStoredFieldOnlyInDocsOfOtherShard() throws IOException {
        final String id = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "boolean").field("store", true).endObject();
        }),
            tsdbSettings(),
            List.of("{\"@timestamp\":" + ST_TS_A + ",\"f\":true}"),
            batch("boolean stored only on other shard", 1L, doc(id, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + "}"))
        );
    }

    public void testStoredAndIndexed() throws IOException {
        final String idA = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        final String idB = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A + 1000L);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "boolean").field("index", true).field("store", true).endObject();
        }),
            tsdbSettings(),
            batch(
                "boolean indexed+stored",
                1L,
                doc(idA, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":true}"),
                doc(idB, ST_ROUTING, ST_TSID, 2L, "{\"@timestamp\":" + (ST_TS_A + 1000L) + ",\"f\":false}")
            )
        );
    }

    public void testStoredMixedValues() throws IOException {
        final String idA = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        final String idB = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A + 1000L);
        final String idC = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A + 2000L);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "boolean").field("store", true).endObject();
        }),
            tsdbSettings(),
            batch(
                "boolean stored mixed",
                1L,
                doc(idA, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":true}"),
                doc(idB, ST_ROUTING, ST_TSID, 2L, "{\"@timestamp\":" + (ST_TS_A + 1000L) + "}"),
                doc(idC, ST_ROUTING, ST_TSID, 3L, "{\"@timestamp\":" + (ST_TS_A + 2000L) + ",\"f\":false}")
            )
        );
    }

    private static Settings tsdbDimensionSettings() {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim", FIELD)
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .put(IndexSettings.SYNTHETIC_ID.getKey(), false)
            .build();
    }

    private static void dimensionMapping(XContentBuilder b) throws IOException {
        b.startObject("@timestamp").field("type", "date").endObject();
        b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
        b.startObject(FIELD).field("type", "boolean").field("time_series_dimension", true).endObject();
    }

    public void testTsdbDimensionTrueAndFalse() throws IOException {
        final String idA = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        final String idB = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A + 1000L);
        assertColumnarMatchesXContent(
            mapping(BooleanFieldMapperColumnarCompatibilityTests::dimensionMapping),
            tsdbDimensionSettings(),
            batch(
                "tsdb boolean dimension true/false",
                1L,
                doc(idA, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":true}"),
                doc(idB, ST_ROUTING, ST_TSID, 2L, "{\"@timestamp\":" + (ST_TS_A + 1000L) + ",\"f\":false}")
            )
        );
    }

    public void testTsdbDimensionAbsentDoc() throws IOException {
        final String idA = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        final String idB = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A + 1000L);
        assertColumnarMatchesXContent(
            mapping(BooleanFieldMapperColumnarCompatibilityTests::dimensionMapping),
            tsdbDimensionSettings(),
            batch(
                "tsdb boolean dimension absent doc",
                1L,
                doc(idA, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":true}"),
                doc(idB, ST_ROUTING, ST_TSID, 2L, "{\"@timestamp\":" + (ST_TS_A + 1000L) + "}")
            )
        );
    }

    public void testTsdbDimensionStringValues() throws IOException {
        // Booleans arriving as JSON strings take the STRING arm of booleansToLongs; the dimension gate
        // must not change how they are encoded.
        final String idA = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        final String idB = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A + 1000L);
        assertColumnarMatchesXContent(
            mapping(BooleanFieldMapperColumnarCompatibilityTests::dimensionMapping),
            tsdbDimensionSettings(),
            batch(
                "tsdb boolean dimension string values",
                1L,
                doc(idA, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":\"true\"}"),
                doc(idB, ST_ROUTING, ST_TSID, 2L, "{\"@timestamp\":" + (ST_TS_A + 1000L) + ",\"f\":\"false\"}")
            )
        );
    }

    public void testColumnarDimension() throws IOException {
        // Strict-columnar routing is never ExtractFromSource, so writeDimensionRouting is false and a
        // dimension boolean behaves exactly like a plain one (no skipper: useTimeSeriesDocValuesSkippers
        // returns false outside TSDB).
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("time_series_dimension", true).endObject()),
            columnarSettings(),
            batch("columnar boolean dimension", 1L, doc("d1", 1L, "{\"f\":true}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":false}"))
        );
    }

    public void testDimensionRoutingPathIsNotColumnar() throws IOException {
        // index.routing_path resolves to ForRoutingPath, whose extractDimensionsWhileMapping() is true, so
        // the row path writes the dimension to the routing fields and the columnar path must refuse.
        final Settings routingPathSettings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), FIELD)
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .build();
        final MapperService mapperService = createMapperService(routingPathSettings, mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(FIELD).field("type", "boolean").field("time_series_dimension", true).endObject();
        }));
        final FieldMapper mapper = (FieldMapper) mapperService.mappingLookup().getMapper(FIELD);
        assertFalse(
            "a dimension whose routing is extracted while mapping must not be columnar",
            mapper.supportsColumnarParse(mapperService.getIndexSettings(), Set.of())
        );
    }

    /**
     * {@link BooleanFieldMapper#supportsColumnarParse} accepts {@code doc_values.multi_value=true}.
     * Multi-valued boolean documents arrive as an ESCF {@code ARRAY} column; the kind switch in
     * {@link BooleanFieldMapper#mapColumnBatch} throws, causing the chunk to fall back to the row
     * path. This test pins the gap that fallback papers over.
     */
    @AwaitsFix(bugUrl = "columnar mapColumnBatch does not implement multi-valued boolean fields; ARRAY columns fall back to the row path")
    public void testMultiValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            multiValueColumnarSettings(),
            batch("multi-value booleans", 1L, doc("d1", 1L, "{\"f\":[true,false]}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":[true]}"))
        );
    }

    /**
     * A JSON-null ({@code "f":null}) with a {@code null_value} configured arrives as a UNION column,
     * which the kind switch in {@link BooleanFieldMapper#mapColumnBatch} rejects, falling back to the
     * row path.
     */
    @AwaitsFix(bugUrl = "columnar mapColumnBatch does not implement null boolean values; UNION columns fall back to the row path")
    public void testNullValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("null_value", true).endObject()),
            columnarSettings(),
            batch("null boolean value", 1L, doc("d1", 1L, "{\"f\":true}"), doc("d2", 2L, "{\"f\":null}"), doc("d3", 3L, "{}"))
        );
    }

    /**
     * {@link BooleanFieldMapper#supportsColumnarParse} accepts {@code ignore_malformed=true}. A
     * malformed value (non-boolean string) throws out of the string parser in
     * {@link BooleanFieldMapper#booleansToLongs}, causing the chunk to fall back to the row path
     * which applies {@code ignore_malformed} properly.
     */
    @AwaitsFix(bugUrl = "columnar mapColumnBatch does not implement ignore_malformed; malformed booleans fall back to the row path")
    public void testIgnoreMalformed() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("ignore_malformed", true).endObject()),
            columnarSettings(),
            batch(
                "ignore_malformed booleans",
                1L,
                doc("d1", 1L, "{\"f\":true}"),
                doc("d2", 2L, "{\"f\":\"not-a-boolean\"}"),
                doc("d3", 3L, "{}")
            )
        );
    }

    public void testMultiValueViolationBailsOutOfColumnarPath() throws IOException {
        // Two values for a multi_value=false field: mapColumnBatch must throw so that
        // ShardBatchMapper falls back to the row path, which raises the correct
        // on_failure=FAIL document-level error instead.
        final var mapperService = createMapperService(
            columnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject())
        );
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[true,false]}"));
    }

    public void testNullabilityViolationBailsOutOfColumnarPath() throws IOException {
        // A null value for a nullability=false field: mapColumnBatch must throw so that
        // ShardBatchMapper falls back to the row path, which raises the correct
        // on_failure=FAIL document-level error instead.
        final var mapperService = createMapperService(columnarSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "boolean");
            b.field("nullability", false);
            b.endObject();
        }));
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":true}", "{\"f\":null}"));
    }

    /**
     * A nullability=false field missing from a document goes in _ignored under on_failure=ignore, as on the row path, and the batch path
     * keeps the batch. A null would pack the column as a UNION, which this mapper refuses, so such a batch falls back instead.
     */
    public void testRequiredFieldMissingIsIgnored() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("nullability", false).endObject()),
            Settings.builder().put(columnarSettings()).put(FieldMapper.DOC_VALUES_ON_FAILURE_SETTING.getKey(), "ignore").build(),
            batch("missing", 1L, doc("d1", 1L, "{\"f\":" + randomBoolean() + "}"), doc("d2", 2L, "{}"))
        );
    }

    public void testBooleanParentWithKeywordSubField() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "boolean");
            b.startObject("fields").startObject("raw").field("type", "keyword").endObject().endObject();
            b.endObject();
        }),
            columnarSettings(),
            batch(
                "boolean parent, keyword sub-field",
                1L,
                doc("d1", 1L, "{\"f\":true}"),
                doc("d2", 2L, "{\"f\":false}"),
                doc("d3", 3L, "{}")
            )
        );
    }
}
