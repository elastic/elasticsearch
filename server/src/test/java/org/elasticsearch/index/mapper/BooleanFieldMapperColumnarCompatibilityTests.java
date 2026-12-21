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
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.index.IndexVersionUtils;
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

    private static String tsdbId(long offsetMillis) {
        return TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A + offsetMillis);
    }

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

    /** Boolean arrays arrive as a UNION column and must map with the same array offsets as the row path. */
    public void testMultiValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            multiValueColumnarSettings(),
            batch("multi-value booleans", 1L, doc("d1", 1L, "{\"f\":[true,false]}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":[true]}"))
        );
    }

    public void testMultiValueStringsMixedAndDuplicates() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            multiValueColumnarSettings(),
            batch(
                "multi-value strings, mixed, duplicates",
                1L,
                doc("d1", 1L, "{\"f\":[\"true\",\"false\"]}"),
                doc("d2", 2L, "{\"f\":[true,\"false\"]}"),
                doc("d3", 3L, "{\"f\":[true,true,false]}"),
                doc("d4", 4L, "{\"f\":[false,true,false]}"),
                doc("d5", 5L, "{\"f\":[]}"),
                doc("d6", 6L, "{\"f\":false}")
            )
        );
    }

    public void testMultiValueIndexed() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("index", true).endObject()),
            multiValueColumnarSettings(),
            batch(
                "multi-value indexed",
                1L,
                doc("d1", 1L, "{\"f\":[true,false,true]}"),
                doc("d2", 2L, "{\"f\":[\"false\",\"false\"]}"),
                doc("d3", 3L, "{}")
            )
        );
    }

    public void testMultiValueNullValueInArray() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("null_value", true).endObject()),
            multiValueColumnarSettings(),
            batch(
                "multi-value null_value in array",
                1L,
                doc("d1", 1L, "{\"f\":[false,null,false]}"),
                doc("d2", 2L, "{\"f\":[null,null]}"),
                doc("d3", 3L, "{\"f\":null}")
            )
        );
    }

    public void testMultiValueNestedArrays() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            multiValueColumnarSettings(),
            batch(
                "multi-value nested arrays",
                1L,
                doc("d1", 1L, "{\"f\":[[true,false],[true]]}"),
                doc("d2", 2L, "{\"f\":[[false]]}"),
                doc("d3", 3L, "{}")
            )
        );
    }

    /** Without offsets, several malformed values in one document are stored together in the sidecar column. */
    public void testIgnoreMalformedSeveralValuesInDocument() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "boolean").field("ignore_malformed", true).endObject();
        }),
            tsdbSettings(),
            batch(
                "ignore_malformed with several values per document",
                1L,
                doc(tsdbId(0), ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":[\"x\",true,\"y\"]}"),
                doc(tsdbId(1000L), ST_ROUTING, ST_TSID, 2L, "{\"@timestamp\":" + (ST_TS_A + 1000L) + ",\"f\":[1,\"z\"]}")
            )
        );
    }

    /** With synthetic_source_keep=arrays outside strict columnar the row path records offsets even for [true], so the batch falls back. */
    public void testArrayOutsideStrictColumnarBailsOut() throws IOException {
        final Settings settings = Settings.builder()
            .put(tsdbSettings())
            .put(Mapper.SYNTHETIC_SOURCE_KEEP_INDEX_SETTING_KEY, Mapper.SourceKeepMode.ARRAYS.toString())
            .build();
        final var mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "boolean").endObject();
        }));
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"@timestamp\":" + ST_TS_A + ",\"f\":[true]}", "{\"@timestamp\":" + ST_TS_A + "}")
        );
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"@timestamp\":" + ST_TS_A + ",\"f\":[true,false]}")
        );
    }

    /**
     * A stored boolean has no offsets, but under synthetic_source_keep=arrays the row path still keeps its array in _ignored_source,
     * which the batch path does not write, so the batch falls back.
     */
    public void testStoredArrayOutsideStrictColumnarBailsOut() throws IOException {
        final Settings settings = Settings.builder()
            .put(tsdbSettings())
            .put(Mapper.SYNTHETIC_SOURCE_KEEP_INDEX_SETTING_KEY, Mapper.SourceKeepMode.ARRAYS.toString())
            .build();
        final var mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "boolean").field("store", true).endObject();
        }));
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"@timestamp\":" + ST_TS_A + ",\"f\":[true,false]}")
        );
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"@timestamp\":" + ST_TS_A + ",\"f\":[\"true\"]}")
        );
    }

    /** From {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS} a null array element takes no offsets slot, so the batch maps it. */
    public void testNullInArrayWithoutNullValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            multiValueColumnarSettings(),
            batch(
                "null elements in boolean arrays",
                1L,
                doc("d1", 1L, "{\"f\":[true,null,false]}"),
                doc("d2", 2L, "{\"f\":[null]}"),
                doc("d3", 3L, "{\"f\":null}"),
                doc("d4", 4L, "{\"f\":[false,true]}")
            )
        );
    }

    /** Before that version a null array element takes an offsets slot the batch path cannot write, so the batch falls back. */
    public void testNullInArrayWithoutNullValueBailsOutOnLegacyIndex() throws IOException {
        final var mapperService = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS),
            multiValueColumnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject())
        );
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[true,null,false]}"));
    }

    /** A JSON null with a {@code null_value} arrives as a UNION column. */
    public void testNullValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("null_value", true).endObject()),
            columnarSettings(),
            batch("null boolean value", 1L, doc("d1", 1L, "{\"f\":true}"), doc("d2", 2L, "{\"f\":null}"), doc("d3", 3L, "{}"))
        );
    }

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

    public void testIgnoreMalformedNumbersAndBlank() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("ignore_malformed", true).endObject()),
            columnarSettings(),
            batch(
                "ignore_malformed numbers and blank",
                1L,
                doc("d1", 1L, "{\"f\":42}"),
                doc("d2", 2L, "{\"f\":1.5}"),
                doc("d3", 3L, "{\"f\":\"\"}"),
                doc("d4", 4L, "{\"f\":\"TRUE\"}"),
                doc("d5", 5L, "{\"f\":false}"),
                doc("d6", 6L, "{\"f\":1.50}")
            )
        );
    }

    public void testIgnoreMalformedOnFieldWithoutOffsets() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("ignore_malformed", true).endObject()),
            columnarSettings(),
            batch(
                "ignore_malformed, no offsets",
                1L,
                doc("d1", 1L, "{\"f\":\"b\"}"),
                doc("d2", 2L, "{\"f\":7}"),
                doc("d3", 3L, "{\"f\":\"a\"}"),
                doc("d4", 4L, "{\"f\":true}")
            )
        );
    }

    /** Without {@code ignore_malformed} the row path rejects the document, so the batch must fall back to it. */
    public void testMalformedWithoutIgnoreMalformedBailsOut() throws IOException {
        final var mapperService = createMapperService(
            columnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject())
        );
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":\"not-a-boolean\"}"));
    }

    /** A field that records array offsets also records malformed values with them on the row path, so the batch falls back. */
    public void testMalformedOnFieldWithOffsetsBailsOut() throws IOException {
        final var mapperService = createMapperService(
            multiValueColumnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("ignore_malformed", true).endObject())
        );
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[true,\"x\"]}"));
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

    // ---- null counting under multi_value=false -------------------------------------------------

    /** Without {@code null_value} a null array element is not a value, so the row path accepts it and so must the batch path. */
    public void testSingleValueFieldAllowsNullsInArray() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject()),
            columnarSettings(),
            batch(
                "nulls in single-value arrays",
                1L,
                doc("d1", 1L, "{\"f\":[true,null]}"),
                doc("d2", 2L, "{\"f\":[null,null]}"),
                doc("d3", 3L, "{\"f\":[null]}"),
                doc("d4", 4L, "{\"f\":[null,false,null]}")
            )
        );
    }

    /** With {@code null_value} a null element counts as a value, so two elements break multi_value=false and the batch must fall back. */
    public void testNullElementCountsAsValueWithNullValue() throws IOException {
        final var mapperService = createMapperService(
            columnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("null_value", true).endObject())
        );
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[true,null]}"));
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[null,null]}"));
    }

    // ---- ignore_malformed combined with other options ------------------------------------------

    public void testIgnoreMalformedIndexed() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("ignore_malformed", true).field("index", true).endObject()),
            columnarSettings(),
            batch(
                "ignore_malformed with index",
                1L,
                doc("d1", 1L, "{\"f\":true}"),
                doc("d2", 2L, "{\"f\":\"x\"}"),
                doc("d3", 3L, "{}"),
                doc("d4", 4L, "{\"f\":7}"),
                doc("d5", 5L, "{\"f\":\"false\"}")
            )
        );
    }

    public void testIgnoreMalformedWithNullValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(
                b -> b.startObject(FIELD).field("type", "boolean").field("ignore_malformed", true).field("null_value", true).endObject()
            ),
            columnarSettings(),
            batch(
                "ignore_malformed with null_value",
                1L,
                doc("d1", 1L, "{\"f\":null}"),
                doc("d2", 2L, "{\"f\":\"x\"}"),
                doc("d3", 3L, "{\"f\":false}"),
                doc("d4", 4L, "{}")
            )
        );
    }

    // ---- unsupported value types ---------------------------------------------------------------

    public void testObjectInArrayBailsOut() throws IOException {
        final var mapperService = createMapperService(
            multiValueColumnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "boolean").endObject())
        );
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[true,{\"a\":1}]}"));
    }

    /** The row path reads any blank string, including one of non-ASCII whitespace, as false, and rejects other non-ASCII text. */
    public void testIgnoreMalformedNonAsciiStrings() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("ignore_malformed", true).endObject()),
            columnarSettings(),
            batch(
                "ignore_malformed with non-ASCII strings",
                1L,
                doc("d1", 1L, "{\"f\":\"\\u2003\"}"),
                doc("d2", 2L, "{\"f\":\"\\u00e9\"}"),
                doc("d3", 3L, "{\"f\":\" \\u2003 \"}"),
                doc("d4", 4L, "{\"f\":true}")
            )
        );
    }

    // ---- randomized parity ---------------------------------------------------------------------

    public void testRandomSingleValues() throws IOException {
        final boolean ignoreMalformed = randomBoolean();
        final boolean indexed = randomBoolean();
        final Boolean nullValue = randomBoolean() ? null : randomBoolean();
        final List<String> valid = List.of(
            "{}",
            "{\"f\":true}",
            "{\"f\":false}",
            "{\"f\":\"true\"}",
            "{\"f\":\"false\"}",
            "{\"f\":\"\"}",
            "{\"f\":null}"
        );
        final List<String> malformed = List.of(
            "{\"f\":\"x\"}",
            "{\"f\":\"TRUE\"}",
            "{\"f\":0}",
            "{\"f\":42}",
            "{\"f\":1.5}",
            "{\"f\":\"1\"}"
        );
        final Doc[] docs = new Doc[randomIntBetween(5, 20)];
        for (int i = 0; i < docs.length; i++) {
            final String source = ignoreMalformed && randomInt(3) == 0 ? randomFrom(malformed) : randomFrom(valid);
            docs[i] = doc("d" + i, i + 1L, source);
        }
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "boolean").field("ignore_malformed", ignoreMalformed).field("index", indexed);
            if (nullValue != null) {
                b.field("null_value", nullValue);
            }
            b.endObject();
        }), columnarSettings(), batch("random single values", 1L, docs));
    }
}
