/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.index.IndexableField;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.plugins.MapperPlugin;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.logsdb.LogsDBPlugin;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.hamcrest.Matchers.instanceOf;

/**
 * Operation-based recovery replays each document's synthetic {@code _source}, which holds the rebuilt message string. These tests
 * check that the replayed operations, patched back to carriers, index into exactly the Lucene fields the primary holds.
 */
public class TypedPatternTextRecoverySourceTests extends EngineTestCase {

    private static final String TIMESTAMP = "2026-01-05T10:00:00Z";
    private static final long TIMESTAMP_MILLIS = Instant.parse(TIMESTAMP).toEpochMilli();

    /** The index mode around the field. */
    enum Layout {
        SYNTHETIC,
        LOGSDB,
        COLUMNAR
    }

    private final Layout layout;

    public TypedPatternTextRecoverySourceTests(Layout layout) {
        this.layout = layout;
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        return Arrays.stream(Layout.values()).map(layout -> new Object[] { layout }).toList();
    }

    @Override
    protected List<MapperPlugin> extraMappers() {
        return List.of(new LogsDBPlugin(Settings.EMPTY));
    }

    @Override
    protected Settings indexSettings() {
        Settings.Builder builder = Settings.builder().put(super.indexSettings());
        builder.put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true);
        switch (layout) {
            case SYNTHETIC -> builder.put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC.name());
            case LOGSDB -> builder.put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.getName());
            case COLUMNAR -> builder.put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.name())
                .put(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey(), SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY.name());
        }
        return builder.build();
    }

    @Override
    protected String defaultMapping() {
        String dataStream = layout == Layout.LOGSDB ? "\"_data_stream_timestamp\": { \"enabled\": true }," : "";
        String timestamp = layout == Layout.LOGSDB ? "\"@timestamp\": { \"type\": \"date\" }," : "";
        return String.format(Locale.ROOT, """
            {
              %s
              "properties": {
                %s
                "msg": { "type": "typed_pattern_text", "slots": { "I": 2, "A": 1 } }
              }
            }""", dataStream, timestamp);
    }

    public void testReplayedSourceReindexesIdentically() throws IOException {
        int size = randomIntBetween(10, 40);
        List<BytesReference> sources = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            sources.add(source(randomValue()));
            indexDoc(i, sources.get(i));
            if (frequently()) {
                engine.flush();
            }
        }
        engine.flush();

        List<Translog.Index> replayed = replayAll(size);
        for (int i = 0; i < size; i++) {
            Translog.Index op = replayed.get(i);
            assertEquals(
                "doc [" + i + "] " + sources.get(i).utf8ToString() + " replayed as " + op.source().utf8ToString(),
                describe(parse(i, sources.get(i))),
                describe(reparse(op))
            );
        }
    }

    public void testReplayedCarrier() throws IOException {
        indexDoc(0, source(TypedCarriers.mixed()));
        engine.flush();
        Map<String, Object> expected = new LinkedHashMap<>();
        expected.put("message", "value -42 and 1.5 from 10.0.0.1 at 12:00:00.000 user=bob id=deadbeef");
        expected.put("id", TypedCarriers.ID);
        expected.put(
            "spans",
            PreParsedTestUtils.encodeSpans(
                new int[][] { { 6, 3, 'I' }, { 14, 3, 'F' }, { 23, 8, '4' }, { 35, 12, 'L' }, { 53, 3, 'A' }, { 60, 8, 'H' } }
            )
        );
        expected.put(
            "values",
            TypedCarriers.builder(TypedCarriers.MIXED)
                .i("-42", -42)
                .f("1.5", 1.5)
                .ip("10.0.0.1", 10, 0, 0, 1)
                .l("12:00:00", 43_200_000L, 0)
                .text('A', "bob")
                .text('H', "deadbeef")
                .values()
        );
        assertEquals(expected, sourceMap(replayAll(1).get(0).source()).get("msg"));
    }

    public void testStringsReplayAsStrings() throws IOException {
        indexDoc(0, source("plain 7"));
        indexDoc(1, source(Map.of("message", "message only")));
        engine.flush();
        List<Translog.Index> replayed = replayAll(2);
        assertEquals("plain 7", sourceMap(replayed.get(0).source()).get("msg"));
        assertEquals("message only", sourceMap(replayed.get(1).source()).get("msg"));
    }

    /**
     * A random valid carrier. Literal words hold no digits and none of the characters argument texts start with, so the builder
     * finds each argument where it was put.
     */
    private Object randomValue() {
        switch (between(0, 9)) {
            case 0:
                return "plain " + randomAlphaOfLength(5) + " " + randomInt();
            case 1:
                return Map.of("message", randomAlphaOfLength(8));
            default:
                break;
        }
        List<Object[]> args = new ArrayList<>();
        StringBuilder message = new StringBuilder();
        boolean timestampArgument = layout == Layout.LOGSDB && randomBoolean();
        boolean timestampPlaced = false;
        int count = between(0, 8);
        for (int a = 0; a < count; a++) {
            message.append(randomFrom(" ", " [", "] ", " % ", " naïve ", " 日本 ", "=", " " + randomAlphaOfLength(3) + " "));
            final char type;
            final String text;
            long value = 0;
            switch (between(0, 12)) {
                case 0, 1 -> {
                    type = 'I';
                    value = randomLong();
                    text = randomBoolean() ? Long.toString(value) : "00" + Math.abs(value % 1000);
                }
                case 2 -> {
                    type = 'F';
                    double d = randomDouble() * 1000;
                    value = Double.doubleToRawLongBits(d);
                    text = randomBoolean() ? Double.toString(d) : "1e3";
                }
                case 3 -> {
                    type = '4';
                    value = randomInt();
                    text = randomBoolean()
                        ? ((value >>> 24) & 0xFF) + "." + ((value >>> 16) & 0xFF) + "." + ((value >>> 8) & 0xFF) + "." + (value & 0xFF)
                        : "010.0.0.1";
                }
                case 4, 5 -> {
                    type = 'T';
                    if (timestampArgument && timestampPlaced == false) {
                        value = TIMESTAMP_MILLIS * 1_000_000L + (randomBoolean() ? 0 : between(1, 999_999));
                        timestampPlaced = true;
                    } else {
                        // A pre-1970 time ahead of the time equal to @timestamp comes back unresolved, which moves the comparison.
                        value = timestampArgument ? randomLongBetween(0, Long.MAX_VALUE) : randomFrom(-1L, randomLong());
                        if (value == Long.MIN_VALUE) {
                            value = -1;
                        }
                    }
                    text = "@" + Long.toUnsignedString(value, 36);
                }
                case 6 -> {
                    type = 'L';
                    value = between(0, 86_399_999);
                    text = "~" + value;
                }
                case 7 -> {
                    type = randomFrom('T', 'L');
                    value = Long.MIN_VALUE;
                    text = "?" + randomAlphaOfLength(4);
                }
                default -> {
                    type = randomFrom('A', 'H', 'U', 'V');
                    text = "#" + randomAlphanumericOfLength(between(1, 6));
                }
            }
            message.append(text);
            args.add(new Object[] { type, text, value });
        }
        message.append(randomFrom("", " end", " %"));
        TypedCarriers.Builder builder = TypedCarriers.builder(message.toString()).id(PreParsedTestUtils.randomTemplateId());
        for (Object[] arg : args) {
            char type = (char) arg[0];
            String text = (String) arg[1];
            long value = (long) arg[2];
            switch (type) {
                case 'I' -> builder.i(text, value);
                case 'F' -> builder.f(text, Double.longBitsToDouble(value));
                case '4' -> builder.ip(
                    text,
                    (int) (value >>> 24) & 0xFF,
                    (int) (value >>> 16) & 0xFF,
                    (int) (value >>> 8) & 0xFF,
                    (int) value & 0xFF
                );
                case 'T' -> {
                    if (value == Long.MIN_VALUE) {
                        builder.unresolved(text, 'T');
                    } else {
                        builder.t(text, value, between(0, 20));
                    }
                }
                case 'L' -> {
                    if (value == Long.MIN_VALUE) {
                        builder.unresolved(text, 'L');
                    } else {
                        builder.l(text, value, between(0, 20));
                    }
                }
                default -> builder.text(type, text);
            }
        }
        return builder.carrier();
    }

    /** The JSON source for {@code value}, with the timestamp first so that the row path knows it when it maps the field. */
    private BytesReference source(Object value) throws IOException {
        Map<String, Object> source = new LinkedHashMap<>();
        if (layout == Layout.LOGSDB) {
            source.put("@timestamp", TIMESTAMP);
        }
        source.put("msg", value);
        return BytesReference.bytes(JsonXContent.contentBuilder().map(source));
    }

    private ParsedDocument parse(int id, BytesReference source) {
        return mapperService.documentMapper().parse(new SourceToParse(Integer.toString(id), source, XContentType.JSON));
    }

    private void indexDoc(int id, BytesReference source) throws IOException {
        Engine.IndexResult result = engine.index(indexForDoc(parse(id, source)));
        if (result.getFailure() != null) {
            throw new AssertionError("failed to index doc [" + id + "]", result.getFailure());
        }
    }

    private ParsedDocument reparse(Translog.Index op) {
        XContentType type = XContentHelper.xContentType(op.source());
        return mapperService.documentMapper().parse(new SourceToParse(Uid.decodeId(op.uid()), op.source(), type, op.routing()));
    }

    /** Reads operations {@code 0..size-1} through the engine's changes snapshot, which replays synthetic source. */
    private List<Translog.Index> replayAll(int size) throws IOException {
        List<Translog.Index> operations = new ArrayList<>();
        try (
            Translog.Snapshot snapshot = engine.newChangesSnapshot(
                "test",
                0,
                size - 1,
                true,
                randomBoolean(),
                randomBoolean(),
                randomLongBetween(1, ByteSizeValue.ofMb(32).getBytes())
            )
        ) {
            Translog.Operation op;
            while ((op = snapshot.next()) != null) {
                assertThat(op, instanceOf(Translog.Index.class));
                operations.add((Translog.Index) op);
            }
        }
        assertEquals(size, operations.size());
        return operations;
    }

    private static Map<String, Object> sourceMap(BytesReference source) {
        return XContentHelper.convertToMap(source, true, XContentHelper.xContentType(source)).v2();
    }

    /** Describes every Lucene field of every document, except {@code _recovery_source_size}. */
    private static List<List<String>> describe(ParsedDocument doc) {
        List<List<String>> docs = new ArrayList<>();
        for (LuceneDocument luceneDoc : doc.docs()) {
            List<String> fields = new ArrayList<>();
            for (IndexableField field : luceneDoc) {
                if (field.name().equals(SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME) == false) {
                    fields.add(PreParsedTestUtils.describe(field));
                }
            }
            fields.sort(String::compareTo);
            docs.add(fields);
        }
        return docs;
    }
}
