/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.logging.log4j.Level;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.script.BooleanFieldScript;
import org.elasticsearch.script.DoubleFieldScript;
import org.elasticsearch.script.LongFieldScript;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptContext;
import org.elasticsearch.script.StringFieldScript;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Parity of the columnar batch path with the row path for fields that an index-time script computes. The script {@code copy} emits
 * the values of the field that its {@code from} parameter names, so a scripted field can read a source field or another scripted
 * field, and {@code copy-fail-on-13} also throws when it reaches the value 13.
 */
public class IndexTimeScriptColumnarCompatibilityTests extends AbstractColumnarMapperCompatibilityTestCase {

    private enum Kind {
        LONG("long", "1", "2", "3"),
        DOUBLE("double", "1.5", "2.5", "3.5"),
        KEYWORD("keyword", "\"a\"", "\"b\"", "\"c\""),
        BOOLEAN("boolean", "true", "false", "true");

        final String type;
        final String[] values;

        Kind(String type, String... values) {
            this.type = type;
            this.values = values;
        }
    }

    private static Settings modeSettings(IndexMode mode) {
        return Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build();
    }

    private static IndexMode randomStrictColumnarMode() {
        return randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
    }

    private static void scripted(XContentBuilder b, String name, Kind kind, String script, String from, String onError) throws IOException {
        b.startObject(name).field("type", kind.type);
        b.startObject("script").field("source", script).field("lang", "test").startObject("params").field("from", from).endObject();
        b.endObject();
        if (onError != null) {
            b.field("on_script_error", onError);
        }
        b.endObject();
    }

    private static String timestamped(IndexMode mode, String doc) {
        return mode == IndexMode.LOGSDB_COLUMNAR
            ? "{\"@timestamp\":\"2026-01-01T00:00:00Z\"" + (doc.equals("{}") ? "}" : "," + doc.substring(1))
            : doc;
    }

    private XContentBuilder mapping(IndexMode mode, Kind kind, String script, String onError) throws IOException {
        return mapping(b -> {
            if (mode == IndexMode.LOGSDB_COLUMNAR) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            b.startObject("src").field("type", kind.type).endObject();
            scripted(b, "out", kind, script, "src", onError);
        });
    }

    public void testScalarsWithAbsentDocs() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        for (Kind kind : Kind.values()) {
            assertColumnarMatchesXContent(
                mapping(mode, kind, "copy", null),
                modeSettings(mode),
                batch(
                    "scalars " + kind,
                    1L,
                    doc("d1", 1L, timestamped(mode, "{\"src\":" + kind.values[0] + "}")),
                    doc("d2", 2L, timestamped(mode, "{}")),
                    doc("d3", 3L, timestamped(mode, "{\"src\":" + kind.values[1] + "}"))
                )
            );
        }
    }

    public void testArrays() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        for (Kind kind : Kind.values()) {
            String all = String.join(",", kind.values);
            assertColumnarMatchesXContent(
                mapping(mode, kind, "copy", null),
                modeSettings(mode),
                batch(
                    "arrays " + kind,
                    1L,
                    doc("d1", 1L, timestamped(mode, "{\"src\":[" + all + "]}")),
                    doc("d2", 2L, timestamped(mode, "{}")),
                    doc("d3", 3L, timestamped(mode, "{\"src\":[" + kind.values[1] + "," + kind.values[1] + "]}"))
                )
            );
        }
    }

    /** A script that reads another script's field gets its values, whichever the order of the fields in the mapping. */
    public void testDependencyBetweenScripts() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        XContentBuilder mapping = mapping(b -> {
            if (mode == IndexMode.LOGSDB_COLUMNAR) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            // "a" reads "b", which reads "c", which reads the source field, and the mapping lists them in the opposite order
            scripted(b, "a", Kind.LONG, "copy", "b", null);
            scripted(b, "b", Kind.LONG, "copy", "c", null);
            scripted(b, "c", Kind.LONG, "copy", "src", null);
            b.startObject("src").field("type", "long").endObject();
        });
        assertColumnarMatchesXContent(
            mapping,
            modeSettings(mode),
            batch(
                "chain",
                1L,
                doc("d1", 1L, timestamped(mode, "{\"src\":[5,6]}")),
                doc("d2", 2L, timestamped(mode, "{}")),
                doc("d3", 3L, timestamped(mode, "{\"src\":[7]}"))
            )
        );
    }

    /**
     * {@code on_script_error: continue} ignores the field of the document whose script failed. A script emits its values only once it
     * has run, so it keeps none.
     */
    public void testScriptErrorContinue() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        assertColumnarMatchesXContent(
            mapping(mode, Kind.LONG, "copy-fail-on-13", "continue"),
            modeSettings(mode),
            batch(
                "continue",
                1L,
                doc("d1", 1L, timestamped(mode, "{\"src\":[1,2]}")),
                doc("d2", 2L, timestamped(mode, "{\"src\":[4,13,5]}")),
                doc("d3", 3L, timestamped(mode, "{\"src\":[6]}"))
            )
        );
    }

    /** A failing script with {@code on_script_error: fail} makes the chunk fall back, so that the row path fails that document alone. */
    public void testScriptErrorFailFallsBack() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        MapperService mapperService = createMapperService(modeSettings(mode), mapping(mode, Kind.LONG, "copy-fail-on-13", null));
        assertFallsBack(
            BatchRefusal.MAP_COLUMN_BATCH,
            mapperService,
            timestamped(mode, "{\"src\":[1,2]}"),
            timestamped(mode, "{\"src\":[13]}")
        );
    }

    /** A script that reads itself, through another, is a loop that the row path reports, so the chunk falls back. */
    public void testScriptLoopFallsBack() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        MapperService mapperService = createMapperService(modeSettings(mode), mapping(b -> {
            if (mode == IndexMode.LOGSDB_COLUMNAR) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            scripted(b, "a", Kind.LONG, "copy", "b", null);
            scripted(b, "b", Kind.LONG, "copy", "a", null);
            b.startObject("src").field("type", "long").endObject();
        }));
        assertFallsBack(BatchRefusal.MAP_COLUMN_BATCH, mapperService, timestamped(mode, "{\"src\":[1,2]}"));
    }

    private static final AtomicInteger RUNS = new AtomicInteger();

    /** Every document gets a script of its own, so what a script keeps in {@code params} does not reach the next document. */
    public void testScriptStateDoesNotCarryOverBetweenDocuments() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        assertColumnarMatchesXContent(
            mapping(mode, Kind.LONG, "counter", null),
            modeSettings(mode),
            batch("counter", 1L, doc("d1", 1L, timestamped(mode, "{\"src\":1}")), doc("d2", 2L, timestamped(mode, "{\"src\":2}")))
        );
    }

    /** No document of the chunk has a value for the field that the script reads, so the script emits nothing. */
    public void testNoValuesInChunk() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        for (Kind kind : Kind.values()) {
            assertColumnarMatchesXContent(
                mapping(mode, kind, "copy", null),
                modeSettings(mode),
                batch("none " + kind, 1L, doc("d1", 1L, timestamped(mode, "{}")), doc("d2", 2L, timestamped(mode, "{}")))
            );
        }
    }

    /** The script emits two values for some documents and one for the others, which makes every document an array. */
    public void testScriptEmitsMoreValuesForSomeDocuments() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        for (Kind kind : Kind.values()) {
            assertColumnarMatchesXContent(
                mapping(mode, kind, "twice-if-second", null),
                modeSettings(mode),
                batch(
                    "twice " + kind,
                    1L,
                    doc("d1", 1L, timestamped(mode, "{\"src\":" + kind.values[0] + "}")),
                    doc("d2", 2L, timestamped(mode, "{\"src\":" + kind.values[1] + "}")),
                    doc("d3", 3L, timestamped(mode, "{}")),
                    doc("d4", 4L, timestamped(mode, "{\"src\":" + kind.values[0] + "}"))
                )
            );
        }
    }

    /** A script that changes {@code params._source} does not change what the next read of it, or the next script, sees. */
    public void testScriptChangingParamsSource() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        XContentBuilder mapping = mapping(b -> {
            if (mode == IndexMode.LOGSDB_COLUMNAR) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            b.startObject("src").field("type", "long").endObject();
            scripted(b, "a", Kind.LONG, "mutate-source", "src", null);
            scripted(b, "z", Kind.LONG, "source-copy", "src", null);
        });
        assertColumnarMatchesXContent(
            mapping,
            modeSettings(mode),
            batch(
                "mutate",
                1L,
                doc("d1", 1L, timestamped(mode, "{\"src\":1}")),
                doc("d2", 2L, timestamped(mode, "{\"src\":2}")),
                doc("d3", 3L, timestamped(mode, "{\"src\":3}"))
            )
        );
    }

    /** A script that reads a script that fails, with {@code on_script_error: continue}, sees no values of it for that document. */
    public void testDependencyThatFailsAndContinues() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        XContentBuilder mapping = mapping(b -> {
            if (mode == IndexMode.LOGSDB_COLUMNAR) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            scripted(b, "a", Kind.LONG, "copy", "b", null);
            scripted(b, "b", Kind.LONG, "copy-fail-on-13", "src", "continue");
            b.startObject("src").field("type", "long").endObject();
        });
        assertColumnarMatchesXContent(
            mapping,
            modeSettings(mode),
            batch(
                "dependency continue",
                1L,
                doc("d1", 1L, timestamped(mode, "{\"src\":[1,2]}")),
                doc("d2", 2L, timestamped(mode, "{\"src\":[13]}")),
                doc("d3", 3L, timestamped(mode, "{\"src\":[4]}"))
            )
        );
    }

    /** A script that reads {@code params._source} gets the source of its own document. */
    public void testScriptReadsParamsSource() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        assertColumnarMatchesXContent(
            mapping(mode, Kind.LONG, "source-copy", null),
            modeSettings(mode),
            batch(
                "source",
                1L,
                doc("d1", 1L, timestamped(mode, "{\"src\":5}")),
                doc("d2", 2L, timestamped(mode, "{}")),
                doc("d3", 3L, timestamped(mode, "{\"src\":6}"))
            )
        );
    }

    public void testDoubleEdgeValues() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        assertColumnarMatchesXContent(
            mapping(mode, Kind.DOUBLE, "copy", null),
            modeSettings(mode),
            batch(
                "doubles",
                1L,
                doc("d1", 1L, timestamped(mode, "{\"src\":-0.0}")),
                doc("d2", 2L, timestamped(mode, "{\"src\":1.7976931348623157E308}")),
                doc("d3", 3L, timestamped(mode, "{\"src\":0.1}")),
                doc("d4", 4L, timestamped(mode, "{\"src\":4.9E-324}"))
            )
        );
    }

    /** The mapper of the scripted field applies its own settings to the values of the script, as it does on the row path. */
    public void testKeywordIgnoreAbove() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        XContentBuilder mapping = mapping(b -> {
            if (mode == IndexMode.LOGSDB_COLUMNAR) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            b.startObject("src").field("type", "keyword").endObject();
            b.startObject("out").field("type", "keyword").field("ignore_above", 3);
            b.startObject("script").field("source", "copy").field("lang", "test").startObject("params").field("from", "src").endObject();
            b.endObject().endObject();
        });
        assertColumnarMatchesXContent(
            mapping,
            modeSettings(mode),
            batch(
                "ignore_above",
                1L,
                doc("d1", 1L, timestamped(mode, "{\"src\":[\"ab\",\"abcdef\"]}")),
                doc("d2", 2L, timestamped(mode, "{\"src\":[\"abcd\"]}")),
                doc("d3", 3L, timestamped(mode, "{\"src\":[\"x\"]}"))
            )
        );
    }

    /** A chunk as large as the batch path maps at once. */
    public void testLargeChunk() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        Doc[] docs = new Doc[5000];
        for (int i = 0; i < docs.length; i++) {
            docs[i] = doc("d" + i, i + 1L, timestamped(mode, i % 7 == 0 ? "{}" : "{\"src\":" + i + "}"));
        }
        assertColumnarMatchesXContent(mapping(mode, Kind.LONG, "copy", null), modeSettings(mode), batch("large", 1L, docs));
    }

    /**
     * A script that continues past a failure of the script it reads, which fails its document, must not rerun that script for every
     * document before the chunk falls back.
     */
    public void testFailingDependencyFallsBackWithoutRerunningIt() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        MapperService mapperService = createMapperService(modeSettings(mode), mapping(b -> {
            if (mode == IndexMode.LOGSDB_COLUMNAR) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            scripted(b, "a", Kind.LONG, "copy", "b", "continue");
            scripted(b, "b", Kind.LONG, "count-fail-late", "src", null);
            b.startObject("src").field("type", "long").endObject();
        }));
        String[] docs = new String[200];
        for (int i = 0; i < docs.length; i++) {
            docs[i] = timestamped(mode, "{\"src\":[" + (i == docs.length - 1 ? 13 : 1) + "]}");
        }
        RUNS.set(0);
        assertFallsBack(BatchRefusal.MAP_COLUMN_BATCH, mapperService, docs);
        assertThat(RUNS.get(), lessThanOrEqualTo(2 * docs.length));
    }

    /** The engine assigns {@code _version} after the chunk is mapped, so the row path has to give a script that reads it a value. */
    public void testScriptReadingVersionFallsBack() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        MapperService mapperService = createMapperService(modeSettings(mode), mapping(mode, Kind.LONG, "read-version", null));
        assertFallsBack(BatchRefusal.MAP_COLUMN_BATCH, mapperService, timestamped(mode, "{\"src\":1}"));
    }

    public void testScriptInNestedObjectFallsBack() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        MapperService mapperService = createMapperService(modeSettings(mode), mapping(b -> {
            if (mode == IndexMode.LOGSDB_COLUMNAR) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("src").field("type", "long").endObject();
            scripted(b, "out", Kind.LONG, "copy", "n.src", null);
            b.endObject().endObject();
        }));
        assertFallsBack(BatchRefusal.RESOLVE_MAPPERS, mapperService, timestamped(mode, "{\"n\":[{\"src\":1}]}"));
    }

    /** A scripted field that the row path treats differently stays on the row path. */
    public void testSupportsColumnarScript() throws IOException {
        IndexMode mode = randomStrictColumnarMode();
        MapperService supported = createMapperService(modeSettings(mode), mapping(mode, Kind.LONG, "copy", null));
        assertTrue(scriptedMapper(supported).supportsColumnarScript(supported.getIndexSettings()));

        MapperService standard = createMapperService(mapping(b -> {
            b.startObject("src").field("type", "long").endObject();
            scripted(b, "out", Kind.LONG, "copy", "src", null);
        }));
        assertFalse(scriptedMapper(standard).supportsColumnarScript(standard.getIndexSettings()));

        MapperService singleValue = createMapperService(
            Settings.builder().put(modeSettings(mode)).put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false).build(),
            mapping(mode, Kind.LONG, "copy", null)
        );
        assertFalse(scriptedMapper(singleValue).supportsColumnarScript(singleValue.getIndexSettings()));

        MapperService notNullable = createMapperService(
            Settings.builder().put(modeSettings(mode)).put(FieldMapper.DOC_VALUES_NULLABILITY_SETTING.getKey(), false).build(),
            mapping(mode, Kind.LONG, "copy", null)
        );
        assertFalse(scriptedMapper(notNullable).supportsColumnarScript(notNullable.getIndexSettings()));

        MapperService timeSeries = createMapperService(
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
                .putList("index.routing_path", "dim")
                .put("index.time_series.start_time", "2025-01-01T00:00:00Z")
                .put("index.time_series.end_time", "2027-01-01T00:00:00Z")
                .build(),
            mapping(b -> {
                b.startObject("@timestamp").field("type", "date").endObject();
                b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
                b.startObject("src").field("type", "long").endObject();
                scripted(b, "out", Kind.LONG, "copy", "src", null);
            })
        );
        assertFalse(scriptedMapper(timeSeries).supportsColumnarScript(timeSeries.getIndexSettings()));
    }

    /**
     * Asserts that the batch path hands these documents to the row path on purpose, which it logs at debug, and not because mapping
     * them failed unexpectedly, which it logs at warn.
     */
    private void assertFallsBack(BatchRefusal expected, MapperService mapperService, String... sources) throws IOException {
        try (var mockLog = MockLog.capture(ShardBatchMapper.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no unexpected failure", ShardBatchMapper.class.getName(), Level.WARN, "*")
            );
            assertEquals(expected, assertBatchPathRefuses(mapperService, randomFrom(SourceEncoder.available()), sources));
            mockLog.assertAllExpectationsMatched();
        }
    }

    private static FieldMapper scriptedMapper(MapperService mapperService) {
        return (FieldMapper) mapperService.mappingLookup().getMapper("out");
    }

    @Override
    @SuppressWarnings("unchecked")
    protected <T> T compileScript(Script script, ScriptContext<T> context) {
        String source = script.getIdOrCode();
        if (Set.of(
            "copy",
            "copy-fail-on-13",
            "counter",
            "read-version",
            "count-fail-late",
            "twice-if-second",
            "mutate-source",
            "source-copy"
        ).contains(source) == false) {
            throw new IllegalArgumentException("Unknown script " + source);
        }
        if ("counter".equals(source) && context.factoryClazz == LongFieldScript.Factory.class) {
            return (T) (LongFieldScript.Factory) (n, p, l, e) -> ctx -> new LongFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    Object n0 = getParams().get("n");
                    long next = n0 == null ? 1 : (Long) n0 + 1;
                    getParams().put("n", next);
                    emit(next);
                }
            };
        }
        if ("count-fail-late".equals(source) && context.factoryClazz == LongFieldScript.Factory.class) {
            return (T) (LongFieldScript.Factory) (n, p, l, e) -> ctx -> new LongFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    RUNS.incrementAndGet();
                    for (Object v : getDoc().get("src")) {
                        if ((Long) v == 13L) {
                            throw new IllegalStateException("13");
                        }
                        emit((Long) v);
                    }
                }
            };
        }
        if ("mutate-source".equals(source) && context.factoryClazz == LongFieldScript.Factory.class) {
            return (T) (LongFieldScript.Factory) (n, p, l, e) -> ctx -> new LongFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    ((Map<String, Object>) getParams().get("_source")).put("src", 100L);
                    Object v = ((Map<?, ?>) getParams().get("_source")).get("src");
                    emit(((Number) v).longValue());
                }
            };
        }
        if ("source-copy".equals(source) && context.factoryClazz == LongFieldScript.Factory.class) {
            return (T) (LongFieldScript.Factory) (n, p, l, e) -> ctx -> new LongFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    Object v = ((Map<?, ?>) getParams().get("_source")).get("src");
                    if (v != null) {
                        emit(((Number) v).longValue());
                    }
                }
            };
        }
        if ("read-version".equals(source) && context.factoryClazz == LongFieldScript.Factory.class) {
            return (T) (LongFieldScript.Factory) (n, p, l, e) -> ctx -> new LongFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    for (Object v : getDoc().get("_version")) {
                        emit((Long) v);
                    }
                }
            };
        }
        boolean failOn13 = "copy-fail-on-13".equals(source);
        boolean twice = "twice-if-second".equals(source);
        if (context.factoryClazz == LongFieldScript.Factory.class) {
            return (T) (LongFieldScript.Factory) (n, p, l, e) -> ctx -> new LongFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    for (Object v : getDoc().get((String) p.get("from"))) {
                        if (failOn13 && (Long) v == 13L) {
                            throw new IllegalStateException("13");
                        }
                        emit((Long) v);
                        if (twice && (Long) v == 2L) {
                            emit((Long) v);
                        }
                    }
                }
            };
        }
        if (context.factoryClazz == DoubleFieldScript.Factory.class) {
            return (T) (DoubleFieldScript.Factory) (n, p, l, e) -> ctx -> new DoubleFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    for (Object v : getDoc().get((String) p.get("from"))) {
                        emit((Double) v);
                        if (twice && v.equals(2.5)) {
                            emit((Double) v);
                        }
                    }
                }
            };
        }
        if (context.factoryClazz == StringFieldScript.Factory.class) {
            return (T) (StringFieldScript.Factory) (n, p, l, e) -> ctx -> new StringFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    for (Object v : getDoc().get((String) p.get("from"))) {
                        emit((String) v);
                        if (twice && v.equals("b")) {
                            emit((String) v);
                        }
                    }
                }
            };
        }
        if (context.factoryClazz == BooleanFieldScript.Factory.class) {
            return (T) (BooleanFieldScript.Factory) (n, p, l, e) -> ctx -> new BooleanFieldScript(n, p, l, e, ctx) {
                @Override
                public void execute() {
                    for (Object v : getDoc().get((String) p.get("from"))) {
                        emit((Boolean) v);
                        if (twice && v.equals(false)) {
                            emit((Boolean) v);
                        }
                    }
                }
            };
        }
        throw new IllegalArgumentException("Unknown factory type " + context.factoryClazz);
    }
}
