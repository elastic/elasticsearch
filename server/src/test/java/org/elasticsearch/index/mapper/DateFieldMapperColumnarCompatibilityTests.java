/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;

import static org.hamcrest.Matchers.containsString;

/**
 * Parity tests for {@link DateFieldMapper#mapColumnBatch} against the row path.
 * Only single-valued columnar date fields are tested; multi-valued and data stream
 * timestamp fields are out of scope and covered elsewhere.
 */
public class DateFieldMapperColumnarCompatibilityTests extends AbstractColumnarMapperCompatibilityTestCase {

    private static final String FIELD = "f";

    private static Settings columnarSettings() {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .build();
    }

    public void testStringValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch("string value", 1L, doc("d1", 1L, "{\"f\":\"2024-01-15T12:00:00.000Z\"}"))
        );
    }

    public void testStringValueDateOnly() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch("string date-only value", 1L, doc("d1", 1L, "{\"f\":\"2024-06-01\"}"))
        );
    }

    public void testAbsentDoc() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch("absent doc", 1L, doc("d1", 1L, "{}"))
        );
    }

    public void testMixedAbsentPresent() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch(
                "mixed absent/present strings",
                1L,
                doc("d1", 1L, "{\"f\":\"2024-01-01T00:00:00.000Z\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":\"2024-03-15T08:30:00.000Z\"}")
            )
        );
    }

    public void testMultipleStringDocs() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch(
                "multiple string docs",
                1L,
                doc("d1", 1L, "{\"f\":\"2020-01-01T00:00:00.000Z\"}"),
                doc("d2", 2L, "{\"f\":\"2021-06-15T12:00:00.000Z\"}"),
                doc("d3", 3L, "{\"f\":\"2022-12-31T23:59:59.999Z\"}"),
                doc("d4", 4L, "{}")
            )
        );
    }

    public void testNanosStringValues() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date_nanos").endObject()),
            columnarSettings(),
            batch(
                "ISO timestamp and quoted epoch millis",
                1L,
                doc("d1", 1L, "{\"f\":\"2024-01-15T12:00:00.123456789+02:00\"}"),
                doc("d2", 2L, "{\"f\":\"1700000000123\"}")
            )
        );
    }

    public void testLongEpochMillis() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch("long epoch millis", 1L, doc("d1", 1L, "{\"f\":1705320000000}"))
        );
    }

    public void testLongEpochMillisZero() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch("long epoch millis zero", 1L, doc("d1", 1L, "{\"f\":0}"))
        );
    }

    public void testMixedAbsentPresentLong() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch(
                "mixed absent/present longs",
                1L,
                doc("d1", 1L, "{\"f\":1700000000000}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":1710000000000}")
            )
        );
    }

    public void testMultipleLongDocs() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch(
                "multiple long docs",
                1L,
                doc("d1", 1L, "{\"f\":1000000000000}"),
                doc("d2", 2L, "{\"f\":1500000000000}"),
                doc("d3", 3L, "{\"f\":1700000000000}"),
                doc("d4", 4L, "{}")
            )
        );
    }

    public void testCustomFormatString() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("format", "yyyy-MM-dd").endObject()),
            columnarSettings(),
            batch(
                "custom format string values",
                1L,
                doc("d1", 1L, "{\"f\":\"2024-03-21\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":\"2024-12-31\"}")
            )
        );
    }

    public void testOverlappingStringFormatsUseFirstMatch() throws IOException {
        // The first format reads this as February 3, and the second as March 2.
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("format", "uuuu-dd-MM||yyyy-MM-dd").endObject()),
            columnarSettings(),
            batch("overlapping string formats", 1L, doc("d1", 1L, "{\"f\":\"2024-03-02\"}"))
        );
    }

    public void testEpochMillisFormatWithLong() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("format", "epoch_millis").endObject()),
            columnarSettings(),
            batch(
                "epoch_millis format with longs",
                1L,
                doc("d1", 1L, "{\"f\":1705320000000}"),
                doc("d2", 2L, "{\"f\":0}"),
                doc("d3", 3L, "{}")
            )
        );
    }

    public void testIndexedStringValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("index", true).endObject()),
            columnarSettings(),
            batch("indexed string value", 1L, doc("d1", 1L, "{\"f\":\"2024-01-15T12:00:00.000Z\"}"))
        );
    }

    public void testIndexedLongValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("index", true).endObject()),
            columnarSettings(),
            batch("indexed long value", 1L, doc("d1", 1L, "{\"f\":1705320000000}"))
        );
    }

    public void testIndexedWithAbsentDoc() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("index", true).endObject()),
            columnarSettings(),
            batch(
                "indexed with absent doc",
                1L,
                doc("d1", 1L, "{\"f\":\"2024-01-01T00:00:00.000Z\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":\"2024-03-15T08:30:00.000Z\"}")
            )
        );
    }

    public void testIndexedMultipleDocs() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("index", true).endObject()),
            columnarSettings(),
            batch(
                "indexed multiple docs",
                1L,
                doc("d1", 1L, "{\"f\":\"2020-01-01T00:00:00.000Z\"}"),
                doc("d2", 2L, "{\"f\":\"2021-06-15T12:00:00.000Z\"}"),
                doc("d3", 3L, "{\"f\":\"2022-12-31T23:59:59.999Z\"}"),
                doc("d4", 4L, "{}")
            )
        );
    }

    /**
     * Columnar-mode settings leaving {@code doc_values.multi_value} at its default of {@code true},
     * so array values reach the mapper instead of being rejected at parse time.
     */
    private static Settings multiValueColumnarSettings() {
        return Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
    }

    /**
     * {@link DateFieldMapper#supportsColumnarParse} accepts {@code doc_values.multi_value=true} —
     * the setting defaults to {@code true}, so rejecting it would take every date field in a
     * columnar index off the columnar path. Multi-valued documents themselves are not implemented:
     * they arrive as an ESCF {@code ARRAY} column and the kind switch in
     * {@link DateFieldMapper#mapColumnBatch} throws, which makes {@code ShardBatchMapper} fall the
     * chunk back to the row path. This test pins the gap that fallback papers over.
     */
    @AwaitsFix(bugUrl = "columnar mapColumnBatch does not implement multi-valued date fields; ARRAY columns fall back to the row path")
    public void testMultiValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            multiValueColumnarSettings(),
            // Every present value is an array so the column is a plain ARRAY; mixing in a scalar
            // would make it a UNION and trip the same switch for a different reason.
            batch(
                "multi-value dates",
                1L,
                doc("d1", 1L, "{\"f\":[\"2024-01-01T00:00:00.000Z\",\"2024-02-01T00:00:00.000Z\"]}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":[\"2024-03-01T00:00:00.000Z\"]}")
            )
        );
    }

    /** A null makes the column a UNION rather than a plain STRING; with {@code null_value} the null reads as that date. */
    public void testNullValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("null_value", "2024-01-01T00:00:00.000Z").endObject()),
            columnarSettings(),
            batch(
                "null date value",
                1L,
                doc("d1", 1L, "{\"f\":\"2024-05-01T00:00:00.000Z\"}"),
                doc("d2", 2L, "{\"f\":null}"),
                doc("d3", 3L, "{}")
            )
        );
    }

    /** Without {@code null_value} a null is the field being absent, whatever mix of strings and epoch numbers the chunk holds. */
    public void testNullWithoutNullValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch(
                "nulls with strings and epochs",
                1L,
                doc("d1", 1L, "{\"f\":\"2024-05-01T00:00:00.000Z\"}"),
                doc("d2", 2L, "{\"f\":null}"),
                doc("d3", 3L, "{\"f\":1714521600000}"),
                doc("d4", 4L, "{}")
            ),
            batch("only nulls", 1L, doc("d1", 1L, "{\"f\":null}"), doc("d2", 2L, "{}"))
        );
    }

    /** Each scalar kind datesFromUnion accepts beside a null; epoch_second longs go through the format parser. */
    public void testNullBesideEachScalarKind() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("format", "epoch_millis").endObject()),
            columnarSettings(),
            batch(
                "small and large epochs",
                1L,
                doc("d1", 1L, "{\"f\":5}"),
                doc("d2", 2L, "{\"f\":null}"),
                doc("d3", 3L, "{\"f\":1705320000000}")
            )
        );
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("format", "epoch_second").endObject()),
            columnarSettings(),
            batch("epoch_second with null", 1L, doc("d1", 1L, "{\"f\":1705320000}"), doc("d2", 2L, "{\"f\":null}"), doc("d3", 3L, "{}"))
        );
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("format", "yyyy-MM-dd").endObject()),
            columnarSettings(),
            batch("custom format with null", 1L, doc("d1", 1L, "{\"f\":\"2024-03-21\"}"), doc("d2", 2L, "{\"f\":null}"))
        );
    }

    /** A bare null is absent in every index version, so datesFromUnion needs no version check. */
    public void testNullOnLegacyIndex() throws IOException {
        assertColumnarMatchesXContent(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS),
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject()),
            columnarSettings(),
            batch(
                "nulls on a legacy index",
                1L,
                doc("d1", 1L, "{\"f\":\"2024-05-01T00:00:00.000Z\"}"),
                doc("d2", 2L, "{\"f\":null}"),
                doc("d3", 3L, "{\"f\":1714521600000}")
            )
        );
    }

    /** Time series is not a strict columnar mode, so nulls are not dropped there, yet a bare null must still match the row path. */
    public void testNullInTimeSeriesMode() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "date").field("null_value", randomBoolean() ? "2024-01-01T00:00:00.000Z" : null).endObject();
        }),
            tsdbSettings(),
            batch(
                "null in time series",
                1L,
                doc(
                    TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A),
                    ST_ROUTING,
                    ST_TSID,
                    1L,
                    "{\"@timestamp\":" + ST_TS_A + ",\"f\":\"2024-05-01T00:00:00.000Z\"}"
                ),
                doc(
                    TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_B),
                    ST_ROUTING,
                    ST_TSID,
                    2L,
                    "{\"@timestamp\":" + ST_TS_B + ",\"f\":null}"
                )
            )
        );
    }

    /** A fractional number has no date reading in the batch path, so a UNION that holds one falls back. */
    public void testFractionalNumberInUnionBailsOut() throws IOException {
        final var mapperService = createMapperService(
            columnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject())
        );
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":null}", "{\"f\":1.5}"));
    }

    /** Arrays in a UNION column, like fractional epochs, are still left to the row path. */
    public void testArrayInUnionBailsOut() throws IOException {
        final var mapperService = createMapperService(
            multiValueColumnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject())
        );
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":null}", "{\"f\":[\"2024-05-01T00:00:00.000Z\"]}")
        );
    }

    /**
     * {@link DateFieldMapper#supportsColumnarParse} accepts {@code ignore_malformed=true} — the
     * logsdb index modes default it to {@code true}. Per-value error handling
     * ({@code addIgnoredField} plus the ignored-source stored copy) is not implemented in
     * {@code mapColumnBatch}, so an unparseable value throws out of {@code fieldType().parse} in
     * {@code datesFromStrings} and the chunk falls back to the row path, which applies
     * {@code ignore_malformed} properly.
     */
    @AwaitsFix(bugUrl = "columnar mapColumnBatch does not implement ignore_malformed; malformed dates fall back to the row path")
    public void testIgnoreMalformed() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("ignore_malformed", true).endObject()),
            columnarSettings(),
            batch(
                "ignore_malformed dates",
                1L,
                doc("d1", 1L, "{\"f\":\"2024-01-15T12:00:00.000Z\"}"),
                doc("d2", 2L, "{\"f\":\"not-a-date\"}"),
                doc("d3", 3L, "{}")
            )
        );
    }

    // ---- store=true (TIME_SERIES / TSDB mode) ------------------------------------------------
    //
    // strict-columnar index modes (COLUMNAR, LOGSDB_COLUMNAR) reject store=true at mapping
    // validation time. TIME_SERIES is the only columnar-eligible mode that permits it.
    // These tests use the coordinator-tsid path (index.dimensions) so that metadata fields
    // are computed columnarally via pre-supplied tsid bytes. The keyword dimension field (dim)
    // is declared in the mapping but absent from sources to keep it out of the ESCF schema.

    private static final BytesRef ST_TSID = new BytesRef(new byte[] { 0x01, 0x02, 0x03, 0x04, 0x05 });
    private static final int ST_ROUTING_HASH = 42;
    private static final String ST_ROUTING = TimeSeriesRoutingHashFieldMapper.encode(ST_ROUTING_HASH);
    // epoch millis: 2024-01-15T12:00:00.000Z, 2024-06-01T00:00:00.000Z, 2024-03-15T08:30:00.000Z
    private static final long ST_TS_A = 1705320000000L;
    private static final long ST_TS_B = 1717200000000L;
    private static final long ST_TS_C = 1710491400000L;

    private static Settings tsdbSettings() {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim")
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .put(IndexSettings.SYNTHETIC_ID.getKey(), false)
            .build();
    }

    public void testStoredStringValue() throws IOException {
        final String idA = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "date").field("store", true).endObject();
        }),
            tsdbSettings(),
            batch(
                "stored string value",
                1L,
                doc(idA, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":\"2024-01-15T12:00:00.000Z\"}")
            )
        );
    }

    public void testStoredLongValue() throws IOException {
        final String idA = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "date").field("store", true).endObject();
        }),
            tsdbSettings(),
            batch("stored long value", 1L, doc(idA, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":" + ST_TS_A + "}"))
        );
    }

    public void testStoredWithAbsentDoc() throws IOException {
        final String idA = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        final String idB = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_B);
        final String idC = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_C);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "date").field("store", true).endObject();
        }),
            tsdbSettings(),
            batch(
                "stored with absent doc",
                1L,
                doc(idA, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":\"2024-01-15T12:00:00.000Z\"}"),
                doc(idB, ST_ROUTING, ST_TSID, 2L, "{\"@timestamp\":" + ST_TS_B + "}"),
                doc(idC, ST_ROUTING, ST_TSID, 3L, "{\"@timestamp\":" + ST_TS_C + ",\"f\":\"2024-03-15T08:30:00.000Z\"}")
            )
        );
    }

    public void testStoredIndexed() throws IOException {
        final String idA = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "date").field("store", true).field("index", true).endObject();
        }),
            tsdbSettings(),
            batch(
                "stored+indexed",
                1L,
                doc(idA, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":\"2024-01-15T12:00:00.000Z\"}")
            )
        );
    }

    public void testStoredNotIndexed() throws IOException {
        // index=false → columnFieldType is SORTED_NUMERIC_DV_FIELD_TYPE (plain doc values, no BKD).
        // Exercises the else-branch of the columnFieldType selection together with the stored column.
        final String idA = TsidExtractingIdFieldMapper.createId(ST_ROUTING_HASH, ST_TSID, ST_TS_A);
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "date").field("store", true).field("index", false).endObject();
        }),
            tsdbSettings(),
            batch(
                "stored not indexed",
                1L,
                doc(idA, ST_ROUTING, ST_TSID, 1L, "{\"@timestamp\":" + ST_TS_A + ",\"f\":\"2024-01-15T12:00:00.000Z\"}")
            )
        );
    }

    public void testMultiValueViolationBailsOutOfColumnarPath() throws IOException {
        // Two values for a multi_value=false field: mapColumnBatch must throw so that
        // ShardBatchMapper falls back to the row path, which raises the correct
        // on_failure=FAIL document-level error instead.
        final var mapperService = createMapperService(
            columnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "date").endObject())
        );
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[\"2024-01-01T00:00:00.000Z\",\"2024-06-01T00:00:00.000Z\"]}")
        );
    }

    public void testNullabilityViolationBailsOutOfColumnarPath() throws IOException {
        // A null value for a nullability=false field: mapColumnBatch must throw so that
        // ShardBatchMapper falls back to the row path, which raises the correct
        // on_failure=FAIL document-level error instead.
        final var mapperService = createMapperService(columnarSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "date");
            b.field("nullability", false);
            b.endObject();
        }));
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":\"2024-01-01T00:00:00.000Z\"}", "{\"f\":null}")
        );
    }

    /**
     * Date fields only record array offsets in strict columnar mode, where {@code _ignored_source} is not available as a
     * fallback for oversized offsets. So an array whose encoded offsets exceed {@link IndexWriter#MAX_TERM_LENGTH} is rejected
     * by the row path with an explicit error, also when some of its values are malformed and ignored via {@code ignore_malformed}.
     */
    public void testOversizedOffsetsWithMalformedValuesRejected() throws IOException {
        final var mapperService = createMapperService(
            multiValueColumnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "date").field("ignore_malformed", true).endObject())
        );
        // One more slot than the limit guarantees the encoded offsets exceed it, since every slot takes at least one byte.
        final StringBuilder source = new StringBuilder("{\"f\":[\"not-a-date\"");
        final int numSlots = IndexWriter.MAX_TERM_LENGTH + between(1, 500);
        for (int i = 0; i < numSlots; i++) {
            source.append(",\"2024-01-0").append(randomIntBetween(1, 4)).append("T00:00:00.000Z\"");
            if (randomInt(100) == 1) {
                source.append(",\"not-a-date\"");
            }
        }
        source.append(",\"not-a-date\"]}");

        final DocumentParsingException ex = expectThrows(
            DocumentParsingException.class,
            () -> mapperService.documentMapper().parse(new SourceToParse("1", new BytesArray(source.toString()), XContentType.JSON))
        );
        assertThat(ex.getCause().getMessage(), containsString("encoded offsets of field [f.offsets] are too large to store"));
        assertThat(ex.getCause().getMessage(), containsString("cannot be preserved in [_ignored_source]"));
    }

    /**
     * A nullability=false field missing from a document goes in _ignored under on_failure=ignore, as on the row path, and the batch path
     * keeps the batch. A null would pack the column as a UNION, which this mapper refuses, so such a batch falls back instead.
     */
    public void testRequiredFieldMissingIsIgnored() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "date").field("nullability", false).endObject()),
            Settings.builder().put(columnarSettings()).put(FieldMapper.DOC_VALUES_ON_FAILURE_SETTING.getKey(), "ignore").build(),
            batch("missing", 1L, doc("d1", 1L, "{\"f\":" + randomLongBetween(0, 4102444800000L) + "}"), doc("d2", 2L, "{}"))
        );
    }

    public void testDateParentWithKeywordSubField() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "date");
            b.startObject("fields").startObject("raw").field("type", "keyword").endObject().endObject();
            b.endObject();
        }),
            columnarSettings(),
            batch(
                "date parent, keyword sub-field",
                1L,
                doc("d1", 1L, "{\"f\":\"2024-01-01T00:00:00.000Z\"}"),
                doc("d2", 2L, "{\"f\":\"2024-06-30T23:59:59.999Z\"}"),
                doc("d3", 3L, "{}")
            )
        );
    }
}
