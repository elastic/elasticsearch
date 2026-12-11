/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.IndexableField;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.script.BooleanFieldScript;
import org.elasticsearch.script.DateFieldScript;
import org.elasticsearch.script.DoubleFieldScript;
import org.elasticsearch.script.LongFieldScript;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptContext;
import org.elasticsearch.script.StringFieldScript;
import org.elasticsearch.sourcebatch.MappedColumns;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * Tests the mapper hooks for batch index-time scripts. The batch driver is not part of this change, so the tests feed the mapper
 * the {@code src} column that a {@code copy} script would emit.
 */
public class IndexTimeScriptColumnarMapperTests extends MapperServiceTestCase {

    private static final String[] SUPPORTED_TYPES = { "long", "double", "keyword", "boolean" };

    private static Settings modeSettings(IndexMode mode) {
        return Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build();
    }

    private static IndexMode randomStrictColumnarMode() {
        return randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
    }

    private static XContentBuilder mapping(IndexMode mode, String type, CheckedConsumer<XContentBuilder, IOException> extra)
        throws IOException {
        return mapping(b -> {
            if (mode == IndexMode.LOGSDB_COLUMNAR) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            b.startObject("src").field("type", type).endObject();
            b.startObject("out").field("type", type);
            b.startObject("script").field("source", "noop").field("lang", "test").endObject();
            extra.accept(b);
            b.endObject();
        });
    }

    private boolean supportsColumnarScript(Settings settings, XContentBuilder mapping) throws IOException {
        MapperService mapperService = createMapperService(settings, mapping);
        FieldMapper out = (FieldMapper) mapperService.mappingLookup().getMapper("out");
        return out.supportsColumnarScript(mapperService.getIndexSettings());
    }

    public void testSupportedTypesInStrictColumnarModes() throws IOException {
        for (String type : SUPPORTED_TYPES) {
            IndexMode mode = randomStrictColumnarMode();
            assertTrue(type + " in " + mode, supportsColumnarScript(modeSettings(mode), mapping(mode, type, b -> {})));
        }
    }

    public void testNonStrictColumnarModes() throws IOException {
        for (String type : SUPPORTED_TYPES) {
            assertFalse(type, supportsColumnarScript(Settings.EMPTY, mapping(IndexMode.STANDARD, type, b -> {})));
            Settings logsdb = modeSettings(IndexMode.LOGSDB);
            assertFalse(type, supportsColumnarScript(logsdb, mapping(IndexMode.LOGSDB, type, b -> {})));
        }
    }

    public void testTimeSeriesMode() throws IOException {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .putList("index.routing_path", "dim")
            .put("index.time_series.start_time", "2025-01-01T00:00:00Z")
            .put("index.time_series.end_time", "2027-01-01T00:00:00Z")
            .build();
        XContentBuilder mapping = mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject("out").field("type", "long");
            b.startObject("script").field("source", "noop").field("lang", "test").endObject();
            b.endObject();
        });
        assertFalse(supportsColumnarScript(settings, mapping));
    }

    public void testDimensionIsNotSupported() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        assertFalse(supportsColumnarScript(modeSettings(mode), mapping(mode, "keyword", b -> b.field("time_series_dimension", true))));
    }

    public void testSingleValueAndNonNullableSettingsAreNotSupported() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        for (var setting : new Setting<?>[] { FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING, FieldMapper.DOC_VALUES_NULLABILITY_SETTING }) {
            Settings settings = Settings.builder().put(modeSettings(mode)).put(setting.getKey(), false).build();
            assertFalse(setting.getKey(), supportsColumnarScript(settings, mapping(mode, "long", b -> {})));
        }
    }

    public void testFieldWithoutScriptIsNotSupported() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        MapperService mapperService = createMapperService(modeSettings(mode), mapping(b -> {
            if (mode == IndexMode.LOGSDB_COLUMNAR) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            b.startObject("out").field("type", "long").endObject();
        }));
        FieldMapper out = (FieldMapper) mapperService.mappingLookup().getMapper("out");
        assertFalse(out.supportsColumnarScript(mapperService.getIndexSettings()));
    }

    public void testTypeThatHasNotOptedInIsNotSupported() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        assertFalse(supportsColumnarScript(modeSettings(mode), mapping(mode, "date", b -> {})));
    }

    public void testScriptedFieldDoesNotSupportColumnarParse() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        for (String type : SUPPORTED_TYPES) {
            MapperService mapperService = createMapperService(modeSettings(mode), mapping(mode, type, b -> {}));
            FieldMapper out = (FieldMapper) mapperService.mappingLookup().getMapper("out");
            assertFalse(type, out.supportsColumnarParse(mapperService.getIndexSettings(), Set.of()));
        }
    }

    /** Script columns must produce the same fields as the row path, including no {@code out.offsets} for numbers and booleans. */
    public void testScriptColumnMatchesRowPath() throws IOException {
        for (String type : SUPPORTED_TYPES) {
            assertScriptColumnMatchesRowPath(type, b -> {});
        }
    }

    /** Runs on the last version before {@code ignore_above} became a no-op in columnar indices, so oversized values are ignored. */
    public void testKeywordScriptColumnWithIgnoreAbove() throws IOException {
        IndexVersion version = IndexVersionUtils.getPreviousVersion(IndexVersions.IGNORE_ABOVE_NO_OP_IN_COLUMNAR);
        CheckedConsumer<XContentBuilder, IOException> params = b -> b.field("ignore_above", 3);
        MapperService mapperService = createMapperService(
            version,
            modeSettings(IndexMode.COLUMNAR),
            mapping(IndexMode.COLUMNAR, "keyword", params)
        );
        FieldMapper out = (FieldMapper) mapperService.mappingLookup().getMapper("out");
        assertTrue(out.supportsColumnarScript(mapperService.getIndexSettings()));
        List<List<String>> values = List.of(List.of("\"a\"", "\"toolong\""), List.of("\"xyzw\""), List.of("\"bb\""), List.of());
        Set<String> names = assertScriptColumnMatchesRowPath("keyword", mapperService, values);
        assertThat(names, hasItem(IgnoredFieldMapper.NAME));
        assertThat(names, hasItem(((KeywordFieldMapper) out).fieldType().syntheticSourceFallbackFieldName()));
    }

    /** A script's NaN with a non-canonical payload is indexed as the canonical NaN, as the row path does. */
    public void testDoubleScriptColumnCanonicalizesNaN() throws IOException {
        MapperService mapperService = createMapperService(modeSettings(IndexMode.COLUMNAR), mapping(IndexMode.COLUMNAR, "double", b -> {}));
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler);
        builder.beginArray(0);
        builder.appendFixedBits(EscfColumnKind.DOUBLE, 0xfff8000000000001L);
        builder.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(2.0));
        builder.endArray();
        try (EscfColumnData data = builder.finish(1)) {
            List<List<String>> actual = mapColumn(mapperService, 1, EscfColumn.from(data), "out", true, new HashSet<>());
            assertThat(actual.get(0), hasItem("out SORTED_NUMERIC " + NumericUtils.doubleToSortableLong(Double.NaN)));
            assertThat(actual.get(0), hasItem("out SORTED_NUMERIC " + NumericUtils.doubleToSortableLong(2.0)));
        }
    }

    /** A script's {@code ""} is indexed even with {@code empty_keyword_string_as_null}; no row-path comparison, as {@code src} drops it. */
    public void testKeywordScriptColumnKeepsEmptyString() throws IOException {
        Settings settings = Settings.builder()
            .put(modeSettings(IndexMode.COLUMNAR))
            .put(FieldMapper.EMPTY_KEYWORD_STRING_AS_NULL_SETTING.getKey(), true)
            .build();
        MapperService mapperService = createMapperService(settings, mapping(IndexMode.COLUMNAR, "keyword", b -> {}));
        List<List<String>> bare = mappedFields(mapperService, List.of("{\"src\":[\"\"]}"), "out", true, new HashSet<>());
        assertThat("a script's empty string is indexed", bare.get(0), not(empty()));
        List<List<String>> withOther = mappedFields(mapperService, List.of("{\"src\":[\"\",\"a\"]}"), "out", true, new HashSet<>());
        List<List<String>> onlyOther = mappedFields(mapperService, List.of("{\"src\":[\"a\"]}"), "out", true, new HashSet<>());
        assertThat("the empty string is kept next to another value", withOther, not(equalTo(onlyOther)));
    }

    /** Guards {@link #testScriptColumnMatchesRowPath}: a source column does record offsets, so their absence there is meaningful. */
    public void testSourceColumnRecordsOffsets() throws IOException {
        for (String type : new String[] { "long", "double", "boolean" }) {
            MapperService mapperService = createMapperService(modeSettings(IndexMode.COLUMNAR), mapping(IndexMode.COLUMNAR, type, b -> {}));
            List<String> docs = List.of("{\"src\":[" + randomValue(type) + "," + randomValue(type) + "]}");
            Set<String> names = fieldNames(mapperService, docs, "src", false);
            assertThat(type, names, hasItem("src.offsets"));
        }
    }

    public void testMapperThatHasNotOptedInRefusesScriptColumn() throws IOException {
        MapperService mapperService = createMapperService(modeSettings(IndexMode.COLUMNAR), mapping(IndexMode.COLUMNAR, "date", b -> {}));
        FieldMapper out = (FieldMapper) mapperService.mappingLookup().getMapper("out");
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (
            EscfEncoder encoder = new EscfEncoder(recycler);
            BatchMappingContext ctx = new BatchMappingContext(
                EngineTestCase.initFromRequests(
                    new IndexRequest[] { new IndexRequest("test-index").id("d0").source("{}", XContentType.JSON) }
                ),
                mapperService.mappingLookup(),
                mapperService.getIndexSettings(),
                recycler
            )
        ) {
            encoder.addDocument(new BytesArray("{\"src\":\"2026-01-01T00:00:00Z\"}"), XContentType.JSON, 0);
            try (EscfBatch batch = encoder.buildPartition(0)) {
                expectThrows(UnsupportedOperationException.class, () -> out.mapScriptColumnBatch(ctx, batch.column(0)));
            }
        }
    }

    private void assertScriptColumnMatchesRowPath(String type, CheckedConsumer<XContentBuilder, IOException> outParams) throws IOException {
        MapperService mapperService = createMapperService(modeSettings(IndexMode.COLUMNAR), mapping(IndexMode.COLUMNAR, type, outParams));
        // The first document has several values, the second one, and the rest are random, possibly none.
        List<List<String>> values = new ArrayList<>();
        values.add(List.of(randomValue(type), randomValue(type), randomValue(type)));
        values.add(List.of(randomValue(type)));
        for (int i = between(0, 8); i > 0; i--) {
            values.add(randomBoolean() ? List.of() : Stream.generate(() -> randomValue(type)).limit(between(1, 3)).toList());
        }
        assertScriptColumnMatchesRowPath(type, mapperService, values);
    }

    /** Returns the names of the fields that the batch path wrote. */
    private Set<String> assertScriptColumnMatchesRowPath(String type, MapperService mapperService, List<List<String>> values)
        throws IOException {
        // The row path reads documents as written, but a script column holds all documents with values as arrays once any has several.
        List<String> rowDocs = values.stream().map(v -> sourceOf(v, v.size() > 1)).toList();
        List<String> columnDocs = values.stream().map(v -> sourceOf(v, true)).toList();
        Set<String> names = new HashSet<>();
        List<List<String>> actual = mappedFields(mapperService, columnDocs, "out", true, names);
        for (int i = 0; i < rowDocs.size(); i++) {
            List<String> expected = fieldSummaries(
                mapperService.documentMapper().parse(source(rowDocs.get(i))).rootDoc().getFields(),
                "out"
            );
            assertEquals(type + " doc [" + i + "] " + rowDocs.get(i), expected, actual.get(i));
        }
        assertThat(type, names, not(hasItem("out.offsets")));
        return names;
    }

    private static String sourceOf(List<String> values, boolean asArray) {
        if (values.isEmpty()) {
            return "{}";
        }
        return "{\"src\":" + (asArray ? "[" + String.join(",", values) + "]" : values.get(0)) + "}";
    }

    private Set<String> fieldNames(MapperService mapperService, List<String> docs, String field, boolean script) throws IOException {
        Set<String> names = new HashSet<>();
        mappedFields(mapperService, docs, field, script, names);
        return names;
    }

    /**
     * Maps the {@code src} column as {@code out}'s script values or as {@code src}'s source values, and summarizes each document's
     * fields.
     */
    private List<List<String>> mappedFields(MapperService mapperService, List<String> docs, String field, boolean script, Set<String> names)
        throws IOException {
        IndexRequest[] requests = new IndexRequest[docs.size()];
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (EscfEncoder encoder = new EscfEncoder(recycler)) {
            for (int i = 0; i < docs.size(); i++) {
                requests[i] = new IndexRequest("test-index").id("d" + i).source(docs.get(i), XContentType.JSON);
                encoder.addDocument(new BytesArray(docs.get(i)), XContentType.JSON, 0);
            }
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertEquals("src", batch.schema().getLeafName(0));
                return mapColumn(mapperService, requests, batch.column(0), field, script, names);
            }
        }
    }

    private List<List<String>> mapColumn(
        MapperService mapperService,
        int docCount,
        EscfColumn column,
        String field,
        boolean script,
        Set<String> names
    ) throws IOException {
        IndexRequest[] requests = new IndexRequest[docCount];
        for (int i = 0; i < docCount; i++) {
            requests[i] = new IndexRequest("test-index").id("d" + i).source("{}", XContentType.JSON);
        }
        return mapColumn(mapperService, requests, column, field, script, names);
    }

    private List<List<String>> mapColumn(
        MapperService mapperService,
        IndexRequest[] requests,
        EscfColumn column,
        String field,
        boolean script,
        Set<String> names
    ) throws IOException {
        FieldMapper mapper = (FieldMapper) mapperService.mappingLookup().getMapper(field);
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (
            BatchMappingContext ctx = new BatchMappingContext(
                EngineTestCase.initFromRequests(requests),
                mapperService.mappingLookup(),
                mapperService.getIndexSettings(),
                recycler
            )
        ) {
            if (script) {
                mapper.mapScriptColumnBatch(ctx, column);
            } else {
                mapper.mapColumnBatch(ctx, column);
            }
            mapperService.documentMapper().mapping().getMetadataMapperByClass(IgnoredFieldMapper.class).postColumnarParse(ctx);
            List<List<String>> perDoc = new ArrayList<>();
            MappedColumns.RowCursor cursor = ctx.rowCursor(c -> true);
            for (int i = 0; i < requests.length; i++) {
                cursor.advance();
                cursor.fields().forEach(f -> names.add(f.name()));
                perDoc.add(fieldSummaries(cursor.fields(), field));
            }
            return perDoc;
        }
    }

    /** The fields of {@code field}, its sidecars and {@code _ignored} as sorted strings, so order is not compared. */
    private static List<String> fieldSummaries(List<IndexableField> fields, String field) {
        List<String> summaries = new ArrayList<>();
        for (IndexableField f : fields) {
            if (f.name().equals(field) || f.name().startsWith(field + ".") || f.name().equals(IgnoredFieldMapper.NAME)) {
                Object value = f.numericValue() != null ? f.numericValue() : f.binaryValue() != null ? f.binaryValue() : f.stringValue();
                summaries.add(f.name() + " " + f.fieldType().docValuesType() + " " + value);
            }
        }
        Collections.sort(summaries);
        return summaries;
    }

    private static String randomValue(String type) {
        return switch (type) {
            case "long" -> Long.toString(randomLongBetween(0, 3));
            case "double" -> randomFrom("1.5", "2.5", "3.5");
            case "keyword" -> '"' + randomFrom("a", "bb", "cccc", "dddddd") + '"';
            case "boolean" -> Boolean.toString(randomBoolean());
            default -> throw new AssertionError(type);
        };
    }

    @Override
    @SuppressWarnings("unchecked")
    protected <T> T compileScript(Script script, ScriptContext<T> context) {
        if (context.factoryClazz == LongFieldScript.Factory.class) {
            return (T) (LongFieldScript.Factory) (n, p, l, e) -> ctx -> new LongFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    for (Object v : getDoc().get("src")) {
                        emit((Long) v);
                    }
                }
            };
        }
        if (context.factoryClazz == DoubleFieldScript.Factory.class) {
            return (T) (DoubleFieldScript.Factory) (n, p, l, e) -> ctx -> new DoubleFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    for (Object v : getDoc().get("src")) {
                        emit((Double) v);
                    }
                }
            };
        }
        if (context.factoryClazz == StringFieldScript.Factory.class) {
            return (T) (StringFieldScript.Factory) (n, p, l, e) -> ctx -> new StringFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    for (Object v : getDoc().get("src")) {
                        emit((String) v);
                    }
                }
            };
        }
        if (context.factoryClazz == BooleanFieldScript.Factory.class) {
            return (T) (BooleanFieldScript.Factory) (n, p, l, e) -> ctx -> new BooleanFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    for (Object v : getDoc().get("src")) {
                        emit((Boolean) v);
                    }
                }
            };
        }
        if (context.factoryClazz == DateFieldScript.Factory.class) {
            return (T) (DateFieldScript.Factory) (n, p, l, f, e) -> ctx -> new DateFieldScript(n, p, l, f, e, ctx) {
                @Override
                public void execute() {}
            };
        }
        throw new IllegalArgumentException("Unknown factory type " + context.factoryClazz);
    }
}
