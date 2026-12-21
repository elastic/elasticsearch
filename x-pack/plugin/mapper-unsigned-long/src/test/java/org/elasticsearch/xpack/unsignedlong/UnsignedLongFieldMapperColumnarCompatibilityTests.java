/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.unsignedlong;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfBatchBuilder;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfRowBuffer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.AbstractColumnarMapperCompatibilityTestCase;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ShardBatchMapper;
import org.elasticsearch.index.mapper.TimeSeriesRoutingHashFieldMapper;
import org.elasticsearch.index.mapper.TsidExtractingIdFieldMapper;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.math.BigInteger;
import java.util.Collection;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

/**
 * Parity tests for {@link UnsignedLongFieldMapper#mapColumnBatch} against the row path, and the shapes that must stay on the row path.
 */
public class UnsignedLongFieldMapperColumnarCompatibilityTests extends AbstractColumnarMapperCompatibilityTestCase {

    private static final String FIELD = "f";
    private static final String MAX = "18446744073709551615";

    private static final BytesRef TSID = new BytesRef(new byte[] { 0x01, 0x02, 0x03, 0x04, 0x05 });
    private static final int ROUTING_HASH = 42;
    private static final String ROUTING = TimeSeriesRoutingHashFieldMapper.encode(ROUTING_HASH);
    private static final long TS_A = 1705320000000L;
    private static final long TS_B = 1717200000000L;

    @Override
    protected Collection<Plugin> getPlugins() {
        return List.of(new UnsignedLongMapperPlugin());
    }

    private static Settings columnarSettings() {
        return Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
    }

    private static Settings singleValueColumnarSettings() {
        return Settings.builder().put(columnarSettings()).put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false).build();
    }

    // The keyword dimension is in the mapping only, so it stays out of the ESCF schema and the tsid comes from the request.
    private static Settings tsdbSettings() {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim")
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .put(IndexSettings.SYNTHETIC_ID.getKey(), false)
            .build();
    }

    private static XContentBuilder unsignedLong() throws IOException {
        return unsignedLong(b -> {});
    }

    private static XContentBuilder unsignedLong(CheckedConsumer<XContentBuilder, IOException> extras) throws IOException {
        return mapping(b -> {
            b.startObject(FIELD).field("type", "unsigned_long");
            extras.accept(b);
            b.endObject();
        });
    }

    private static XContentBuilder tsdbUnsignedLong(CheckedConsumer<XContentBuilder, IOException> extras) throws IOException {
        return mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "unsigned_long");
            extras.accept(b);
            b.endObject();
        });
    }

    private static Batch tsdbBatch(String name, String valueA, String valueB) {
        return batch(
            name,
            1L,
            doc(
                TsidExtractingIdFieldMapper.createId(ROUTING_HASH, TSID, TS_A),
                ROUTING,
                TSID,
                1L,
                "{\"@timestamp\":" + TS_A + ",\"f\":" + valueA + "}"
            ),
            doc(
                TsidExtractingIdFieldMapper.createId(ROUTING_HASH, TSID, TS_B),
                ROUTING,
                TSID,
                2L,
                "{\"@timestamp\":" + TS_B + ",\"f\":" + valueB + "}"
            ),
            doc(
                TsidExtractingIdFieldMapper.createId(ROUTING_HASH, TSID, TS_B + 1),
                ROUTING,
                TSID,
                3L,
                "{\"@timestamp\":" + (TS_B + 1) + "}"
            )
        );
    }

    public void testLongColumn() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(),
            randomFrom(columnarSettings(), singleValueColumnarSettings()),
            batch("long", 1L, doc("d1", 1L, "{\"f\":42}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":0}")),
            batch("long dense", 1L, doc("d1", 1L, "{\"f\":9223372036854775807}"), doc("d2", 2L, "{\"f\":1}"))
        );
    }

    // Both encoders write an integer above Long.MAX_VALUE as a string.
    public void testValuesAboveLongMax() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(),
            randomFrom(columnarSettings(), singleValueColumnarSettings()),
            randomFrom(SourceEncoder.available()),
            batch(
                "upper half only",
                1L,
                doc("d1", 1L, "{\"f\":" + MAX + "}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":9223372036854775808}")
            ),
            batch(
                "mixed with small values",
                1L,
                doc("d1", 1L, "{\"f\":1}"),
                doc("d2", 2L, "{\"f\":" + MAX + "}"),
                doc("d3", 3L, "{}"),
                doc("d4", 4L, "{\"f\":9223372036854775807}"),
                doc("d5", 5L, "{\"f\":9223372036854775808}")
            )
        );
    }

    public void testDoubleColumn() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(),
            randomFrom(columnarSettings(), singleValueColumnarSettings()),
            batch("whole doubles", 1L, doc("d1", 1L, "{\"f\":1.0}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":1e3}")),
            batch("negative zero", 1L, doc("d1", 1L, "{\"f\":-0.0}"), doc("d2", 2L, "{\"f\":7.0}")),
            // The row path converts a double with longValue(), which saturates at Long.MAX_VALUE.
            batch(
                "saturating",
                1L,
                doc("d1", 1L, "{\"f\":1e19}"),
                doc("d2", 2L, "{\"f\":1.8446744073709552E19}"),
                doc("d3", 3L, "{\"f\":1e300}")
            )
        );
    }

    // One field with JSON integers and JSON doubles is a UNION column.
    public void testMixedLongAndDoubleColumn() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(),
            randomFrom(columnarSettings(), singleValueColumnarSettings()),
            batch(
                "long then double",
                1L,
                doc("d1", 1L, "{\"f\":0}"),
                doc("d2", 2L, "{\"f\":2.0}"),
                doc("d3", 3L, "{}"),
                doc("d4", 4L, "{\"f\":7}")
            ),
            batch("double then long", 1L, doc("d1", 1L, "{\"f\":1e3}"), doc("d2", 2L, "{\"f\":9223372036854775807}"))
        );
    }

    public void testMixedNumberAndStringColumn() throws IOException {
        assertColumnarMatchesXContent(
            randomBoolean() ? unsignedLong() : unsignedLong(b -> b.field("null_value", "17")),
            randomFrom(columnarSettings(), singleValueColumnarSettings()),
            batch("long then string", 1L, doc("d1", 1L, "{\"f\":5}"), doc("d2", 2L, "{\"f\":\"5\"}"), doc("d3", 3L, "{}")),
            batch(
                "string then numbers",
                1L,
                doc("d1", 1L, "{\"f\":\"" + MAX + "\"}"),
                doc("d2", 2L, "{\"f\":7}"),
                doc("d3", 3L, "{\"f\":3.0}"),
                doc("d4", 4L, "{\"f\":\"7\"}")
            ),
            batch(
                "spelled double then string",
                1L,
                doc("d1", 1L, "{\"f\":1e1}"),
                doc("d2", 2L, "{\"f\":\"5\"}"),
                doc("d3", 3L, "{\"f\":3.0}")
            ),
            batch("empty string", 1L, doc("d1", 1L, "{\"f\":15}"), doc("d2", 2L, "{\"f\":\"\"}"), doc("d3", 3L, "{\"f\":3}"))
        );
    }

    public void testStringColumn() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(),
            randomFrom(columnarSettings(), singleValueColumnarSettings()),
            batch(
                "string",
                1L,
                doc("d1", 1L, "{\"f\":\"15\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":\"" + MAX + "\"}"),
                doc("d4", 4L, "{\"f\":\"7.0\"}"),
                doc("d5", 5L, "{\"f\":\"\"}"),
                doc("d6", 6L, "{\"f\":\"1e3\"}")
            )
        );
    }

    public void testRandomValues() throws IOException {
        final Doc[] numbers = new Doc[between(1, 20)];
        final Doc[] strings = new Doc[numbers.length];
        for (int i = 0; i < numbers.length; i++) {
            if (rarely()) {
                numbers[i] = doc("d" + i, i, "{}");
                strings[i] = numbers[i];
            } else {
                final BigInteger value = randomBoolean() ? BigInteger.valueOf(randomNonNegativeLong()) : new BigInteger(64, random());
                numbers[i] = doc("d" + i, i, "{\"f\":" + value + "}");
                strings[i] = doc("d" + i, i, "{\"f\":\"" + value + "\"}");
            }
        }
        assertColumnarMatchesXContent(
            unsignedLong(),
            columnarSettings(),
            randomFrom(SourceEncoder.available()),
            batch("random numbers", 1L, numbers),
            batch("random strings", 1L, strings)
        );
    }

    // Columnar mode does not index by default, so only an explicit index: true writes points.
    public void testIndexed() throws IOException {
        final XContentBuilder mapping = unsignedLong(b -> b.field("index", true));
        assertTrue(mapper(createMapperService(columnarSettings(), mapping)).fieldType().indexType().hasPoints());
        assertColumnarMatchesXContent(
            mapping,
            randomFrom(columnarSettings(), singleValueColumnarSettings()),
            randomFrom(SourceEncoder.available()),
            batch("indexed longs", 1L, doc("d1", 1L, "{\"f\":15}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":0}")),
            batch("indexed upper half", 1L, doc("d1", 1L, "{\"f\":" + MAX + "}"), doc("d2", 2L, "{\"f\":9223372036854775808}")),
            batch("indexed mixed", 1L, doc("d1", 1L, "{\"f\":1}"), doc("d2", 2L, "{\"f\":" + MAX + "}"), doc("d3", 3L, "{\"f\":\"7\"}")),
            batch("indexed single elements", 1L, doc("d1", 1L, "{\"f\":[15]}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":[25]}"))
        );
    }

    public void testIndexedArrays() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(b -> b.field("index", true)),
            columnarSettings(),
            batch("indexed arrays", 1L, doc("d1", 1L, "{\"f\":[25,5,25]}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":[0,75]}"))
        );
    }

    public void testNotIndexed() throws IOException {
        final boolean skipper = randomBoolean();
        final Settings settings = Settings.builder()
            .put(columnarSettings())
            .put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), skipper)
            .build();
        final XContentBuilder mapping = unsignedLong(b -> b.field("index", false));
        assertEquals(skipper, mapper(createMapperService(settings, mapping)).fieldType().indexType().hasDocValuesSkipper());
        assertColumnarMatchesXContent(
            mapping,
            settings,
            batch("not indexed", 1L, doc("d1", 1L, "{\"f\":15}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":" + MAX + "}")),
            batch("not indexed arrays", 1L, doc("d1", 1L, "{\"f\":[25,5,25]}"), doc("d2", 2L, "{}"))
        );
    }

    public void testKeywordSubField() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(b -> b.startObject("fields").startObject("raw").field("type", "keyword").endObject().endObject()),
            singleValueColumnarSettings(),
            batch("keyword sub-field", 1L, doc("d1", 1L, "{\"f\":190}"), doc("d2", 2L, "{\"f\":314}"), doc("d3", 3L, "{}"))
        );
    }

    public void testNullValueReplacesEmptyString() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(b -> b.field("null_value", randomFrom("17", "18446744073709551614"))),
            columnarSettings(),
            batch("scalar", 1L, doc("d1", 1L, "{\"f\":\"15\"}"), doc("d2", 2L, "{\"f\":\"\"}"), doc("d3", 3L, "{}")),
            batch(
                "array",
                1L,
                doc("d1", 1L, "{\"f\":[\"\",\"5\",\"\"]}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":[\"975\",\"\",\"1\"]}"),
                doc("d4", 4L, "{\"f\":[\"\"]}")
            )
        );
    }

    // Each array holds elements of one width class, because the encoder packs mixed classes as a UNION.
    public void testArraysRecordOffsets() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(),
            columnarSettings(),
            randomFrom(SourceEncoder.available()),
            batch(
                "long arrays",
                1L,
                doc("d1", 1L, "{\"f\":[25,15,25]}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":[5,5,5,5]}"),
                doc("d4", 4L, "{\"f\":[0,75]}"),
                doc("d5", 5L, "{\"f\":[]}")
            ),
            batch("double arrays", 1L, doc("d1", 1L, "{\"f\":[2.0,1.0,2.0]}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":[7.0]}")),
            batch(
                "string arrays",
                1L,
                doc("d1", 1L, "{\"f\":[\"" + MAX + "\",\"3\",\"" + MAX + "\"]}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":[\"5\"]}")
            ),
            // Values that have different text and are equal after the parse share one ordinal.
            batch("equal after parse", 1L, doc("d1", 1L, "{\"f\":[\"1.0\",\"5\",\"1\"]}"), doc("d2", 2L, "{\"f\":[\"2\",\"1\"]}")),
            batch("upper half arrays", 1L, doc("d1", 1L, "{\"f\":[" + MAX + ",9223372036854775808," + MAX + "]}"), doc("d2", 2L, "{}")),
            batch("single elements", 1L, doc("d1", 1L, "{\"f\":[15]}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":[25]}"))
        );
    }

    public void testSingleElementArraysWithSingleValueField() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(),
            singleValueColumnarSettings(),
            batch("single elements", 1L, doc("d1", 1L, "{\"f\":[15]}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":[25]}"))
        );
    }

    public void testRequiredFieldWithoutValueIsIgnored() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(b -> b.field("nullability", false)),
            Settings.builder().put(columnarSettings()).put(FieldMapper.DOC_VALUES_ON_FAILURE_SETTING.getKey(), "ignore").build(),
            batch("missing", 1L, doc("d1", 1L, "{\"f\":15}"), doc("d2", 2L, "{}")),
            batch("empty string", 1L, doc("d1", 1L, "{\"f\":\"15\"}"), doc("d2", 2L, "{\"f\":\"\"}")),
            batch("empty array", 1L, doc("d1", 1L, "{\"f\":[15,25]}"), doc("d2", 2L, "{\"f\":[]}"))
        );
    }

    public void testTsdbGauge() throws IOException {
        assertColumnarMatchesXContent(
            tsdbUnsignedLong(b -> b.field("time_series_metric", randomFrom("gauge", "counter"))),
            tsdbSettings(),
            tsdbBatch("metric longs", "3", "12"),
            tsdbBatch("metric upper half", MAX, "9223372036854775808"),
            tsdbBatch("metric mixed", "3", MAX)
        );
    }

    public void testMalformedValueFallsBack() throws IOException {
        final MapperService mapperService = createMapperService(
            columnarSettings(),
            unsignedLong(b -> b.field("ignore_malformed", randomBoolean()))
        );
        final IllegalArgumentException negative = expectThrows(
            IllegalArgumentException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":15}", "{\"f\":" + randomFrom("-1", "-1.0", "\"-1\"") + "}")
        );
        assertThat(negative.getMessage(), containsString("out of range for unsigned long"));
        final IllegalArgumentException decimal = expectThrows(
            IllegalArgumentException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":" + randomFrom("1.5", "\"1.5\"") + "}")
        );
        assertThat(decimal.getMessage(), containsString("has a decimal part"));
        final IllegalArgumentException tooLarge = expectThrows(
            IllegalArgumentException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":15}", "{\"f\":" + randomFrom("18446744073709551616", "\"1e20\"") + "}")
        );
        assertThat(tooLarge.getMessage(), containsString("out of range for unsigned long"));
        final IllegalArgumentException notANumber = expectThrows(
            IllegalArgumentException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":" + randomFrom("\"15\"", "15") + "}", "{\"f\":\"abc\"}")
        );
        assertThat(notANumber.getMessage(), containsString("For input string: \"abc\""));
        assertEquals(
            BatchRefusal.MAP_COLUMN_BATCH,
            assertBatchPathRefuses(mapperService, randomFrom(SourceEncoder.available()), "{\"f\":15}", "{\"f\":-1}")
        );
    }

    // A null among scalar values makes the column a UNION.
    public void testExplicitNull() throws IOException {
        assertExplicitNullMatchesXContent(unsignedLong());
    }

    public void testExplicitNullUsesNullValue() throws IOException {
        assertExplicitNullMatchesXContent(unsignedLong(b -> b.field("null_value", randomFrom("17", "18446744073709551614"))));
    }

    private void assertExplicitNullMatchesXContent(XContentBuilder mapping) throws IOException {
        assertColumnarMatchesXContent(
            mapping,
            randomFrom(columnarSettings(), singleValueColumnarSettings()),
            randomFrom(SourceEncoder.available()),
            batch("null with long", 1L, doc("d1", 1L, "{\"f\":15}"), doc("d2", 2L, "{\"f\":null}"), doc("d3", 3L, "{}")),
            batch(
                "null with mixed types",
                1L,
                doc("d1", 1L, "{\"f\":null}"),
                doc("d2", 2L, "{\"f\":" + MAX + "}"),
                doc("d3", 3L, "{\"f\":7}"),
                doc("d4", 4L, "{\"f\":3.0}"),
                doc("d5", 5L, "{\"f\":null}")
            ),
            batch("only nulls", 1L, doc("d1", 1L, "{\"f\":null}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":null}"))
        );
    }

    /** From {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS} an empty string takes no offsets slot, as on the row path. */
    public void testEmptyStringArrayElementWithOffsets() throws IOException {
        assertColumnarMatchesXContent(
            unsignedLong(),
            columnarSettings(),
            batch(
                "empty strings in arrays",
                1L,
                doc("d1", 1L, "{\"f\":[\"\",\"15\"]}"),
                doc("d2", 2L, "{\"f\":[\"\"]}"),
                doc("d3", 3L, "{\"f\":[\"7\",\"\",\"8\"]}"),
                doc("d4", 4L, "{\"f\":[\"1\",\"2\"]}")
            )
        );
    }

    public void testEmptyStringArrayElementWithOffsetsFallsBackOnLegacyIndex() throws IOException {
        final MapperService mapperService = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS),
            columnarSettings(),
            unsignedLong()
        );
        final UnsupportedOperationException e = expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[\"\",\"15\"]}")
        );
        assertThat(e.getMessage(), containsString("an empty string in an array of field [f] records a null offsets slot"));
    }

    public void testArrayWithMixedElementsFallsBack() throws IOException {
        final MapperService mapperService = createMapperService(columnarSettings(), unsignedLong());
        final String array = randomFrom("[15,null]", "[1,\"25\"]", "[15,true]", "[[15,25],[35]]", "[1," + MAX + "]");
        final UnsupportedOperationException e = expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":" + array + "}", "{}")
        );
        assertThat(e.getMessage(), containsString("is not yet supported for field [f]"));
    }

    public void testUnionWithOtherValueTypesFallsBack() throws IOException {
        final MapperService mapperService = createMapperService(columnarSettings(), unsignedLong());
        final String other = randomFrom("[15,25]", "true");
        final UnsupportedOperationException e = expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":15}", "{\"f\":" + other + "}")
        );
        assertThat(e.getMessage(), containsString("is not yet supported for field [f]"));
    }

    public void testMultiValueViolationFallsBack() throws IOException {
        final MapperService mapperService = createMapperService(singleValueColumnarSettings(), unsignedLong());
        final UnsupportedOperationException e = expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[15,25]}")
        );
        assertThat(e.getMessage(), containsString("multi_value=false field [f] has more than one value per document"));
    }

    public void testNullabilityViolationFallsBack() throws IOException {
        final MapperService mapperService = createMapperService(columnarSettings(), unsignedLong(b -> b.field("nullability", false)));
        final UnsupportedOperationException e = expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":15}", "{}")
        );
        assertThat(e.getMessage(), containsString("nullability=false field [f] has a null or absent value"));
    }

    public void testStoredIsNotColumnar() throws IOException {
        final MapperService mapperService = createMapperService(tsdbSettings(), tsdbUnsignedLong(b -> b.field("store", true)));
        assertFalse(mapper(mapperService).supportsColumnarParse(mapperService.getIndexSettings(), Set.of()));
    }

    public void testWithoutDocValuesIsNotColumnar() throws IOException {
        final MapperService mapperService = createMapperService(tsdbSettings(), tsdbUnsignedLong(b -> b.field("doc_values", false)));
        assertFalse(mapper(mapperService).doSupportsColumnarParse(mapperService.getIndexSettings(), Set.of()));
    }

    // With routing_path the dimensions are extracted while the row path maps the document.
    public void testDimensionThatWritesRoutingIsNotColumnar() throws IOException {
        final Settings routingPath = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dim")
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .build();
        final MapperService writesRouting = createMapperService(routingPath, tsdbUnsignedLong(b -> b.field("time_series_dimension", true)));
        assertFalse(mapper(writesRouting).supportsColumnarParse(writesRouting.getIndexSettings(), Set.of()));

        final MapperService tsidFromRequest = createMapperService(
            tsdbSettings(),
            tsdbUnsignedLong(b -> b.field("time_series_dimension", true))
        );
        assertTrue(mapper(tsidFromRequest).supportsColumnarParse(tsidFromRequest.getIndexSettings(), Set.of()));
    }

    public void testBooleanColumnIsRefusedAtResolve() throws IOException {
        final MapperService mapperService = createMapperService(columnarSettings(), unsignedLong());
        assertEquals(
            BatchRefusal.RESOLVE_MAPPERS,
            assertBatchPathRefuses(mapperService, randomFrom(SourceEncoder.available()), "{\"f\":true}", "{\"f\":false}")
        );
        assertEquals(
            BatchRefusal.MAP_COLUMN_BATCH,
            assertBatchPathRefuses(mapperService, randomFrom(SourceEncoder.available()), "{\"f\":15}", "{\"f\":true}")
        );
    }

    public void testRawBinaryColumnIsRefusedAtResolve() throws IOException {
        final MapperService mapperService = createMapperService(columnarSettings(), unsignedLong());
        final BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (EscfBatchBuilder builder = new EscfBatchBuilder(recycler)) {
            final EscfRowBuffer row = builder.beginRow();
            row.binaryField(FIELD, new BytesRef(new byte[] { 1, 2, 3 }));
            row.finishRow();
            builder.commit(0);
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(EscfColumnKind.BINARY, batch.column(0).kind());
                assertNull(ShardBatchMapper.resolveMappers(batch, mapperService.mappingLookup(), mapperService.getIndexSettings()));
            }
        }
    }

    private static UnsignedLongFieldMapper mapper(MapperService mapperService) {
        return (UnsignedLongFieldMapper) mapperService.mappingLookup().getMapper(FIELD);
    }
}
