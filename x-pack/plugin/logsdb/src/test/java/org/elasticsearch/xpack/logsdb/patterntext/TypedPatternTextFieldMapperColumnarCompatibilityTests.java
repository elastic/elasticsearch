/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.AbstractColumnarMapperCompatibilityTestCase;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.logsdb.LogsDBPlugin;

import java.io.IOException;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

/**
 * Checks that the batch path of {@code typed_pattern_text} writes exactly the fields the row path writes, for carriers, plain
 * strings and their mixes within a document set.
 */
public class TypedPatternTextFieldMapperColumnarCompatibilityTests extends AbstractColumnarMapperCompatibilityTestCase {

    private static final String FIELD = "f";
    private static final long NANOS = Instant.parse("2026-12-10T05:55:00Z").getEpochSecond() * 1_000_000_000L + 123_456_789L;

    @Override
    protected Collection<Plugin> getPlugins() {
        return List.of(new LogsDBPlugin(Settings.EMPTY));
    }

    private static Settings settings() {
        IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        return Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build();
    }

    private static XContentBuilder typedMapping() throws IOException {
        return typedMapping(b -> {});
    }

    private static XContentBuilder typedMapping(CheckedConsumer<XContentBuilder, IOException> params) throws IOException {
        return mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(FIELD).field("type", "typed_pattern_text");
            params.accept(b);
            b.endObject();
        });
    }

    private static XContentBuilder dataStreamMapping(String timestampType) throws IOException {
        return topMapping(
            b -> b.startObject("_data_stream_timestamp")
                .field("enabled", true)
                .endObject()
                .startObject("properties")
                .startObject("@timestamp")
                .field("type", timestampType)
                .endObject()
                .startObject(FIELD)
                .field("type", "typed_pattern_text")
                .endObject()
                .endObject()
        );
    }

    /** A document with {@code @timestamp} before the field, so that the row path knows it when it maps the field. */
    private static Doc doc(int i, String timestamp, Object value) throws IOException {
        XContentBuilder b = JsonXContent.contentBuilder().startObject().field("@timestamp", timestamp);
        if (value != null) {
            b.field(FIELD, value);
        }
        return doc("d" + i, i, Strings.toString(b.endObject()));
    }

    private static Doc doc(int i, Object value) throws IOException {
        return doc(i, "2026-01-01T00:00:00Z", value);
    }

    private static Map<String, Object> overflowing() {
        String message = "retry 007 of 3 then 4 for alice and bob at -0.0 or 1e3 from 010.0.0.1 at yesterday";
        return TypedCarriers.builder(message)
            .i("007", 7)
            .i("3", 3)
            .i("4", 4)
            .text('A', "alice")
            .text('A', "bob")
            .f("-0.0", -0.0)
            .f("1e3", 1000.0)
            .ip("010.0.0.1", 10, 0, 0, 1)
            .unresolved("yesterday", 'T')
            .carrier();
    }

    private static Map<String, Object> timed(String message, String text) {
        return TypedCarriers.builder(message).t(text, NANOS, 3).t(text, NANOS, 3).carrier();
    }

    public void testCarriers() throws IOException {
        assertColumnarMatchesXContent(
            typedMapping(),
            settings(),
            batch(
                "carriers",
                1L,
                doc(1, TypedCarriers.mixed()),
                doc(2, overflowing()),
                doc(3, TypedCarriers.builder("100% of café took 7 ms").i("7", 7).carrier()),
                doc(4, TypedCarriers.builder("no arguments").carrier()),
                doc(5, timed("at 2026-12-10 05:55:00,123456789 and 2026-12-10 05:55:00,123456789", "2026-12-10 05:55:00,123456789"))
            )
        );
    }

    public void testStrings() throws IOException {
        assertColumnarMatchesXContent(
            typedMapping(),
            settings(),
            batch("strings", 1L, doc(1, "plain 1"), doc(2, (Object) null), doc(3, "Ошибка 42"))
        );
    }

    public void testMessageOnlyAndSparseCarriers() throws IOException {
        assertColumnarMatchesXContent(
            typedMapping(),
            settings(),
            batch(
                "sparse",
                1L,
                doc(1, Map.of("message", "message only")),
                doc(2, (Object) null),
                doc(3, TypedCarriers.mixed()),
                doc(4, Map.of("message", "another"))
            )
        );
    }

    public void testSmallSlotCaps() throws IOException {
        assertColumnarMatchesXContent(
            typedMapping(b -> b.startObject("slots").field("I", 0).field("F", 1).field("4", 0).field("L", 0).field("A", 0).endObject()),
            settings(),
            batch("small caps", 1L, doc(1, TypedCarriers.mixed()), doc(2, overflowing()))
        );
    }

    public void testIndexedMessageAndTemplateId() throws IOException {
        assertColumnarMatchesXContent(
            typedMapping(b -> b.field("index", true).field("template_id_index", true)),
            settings(),
            batch("indexed", 1L, doc(1, TypedCarriers.mixed()), doc(2, Map.of("message", "message only")))
        );
        assertColumnarMatchesXContent(
            typedMapping(b -> b.field("index", true)),
            settings(),
            batch("indexed strings", 1L, doc(1, "plain 1"), doc(2, "plain 2"))
        );
    }

    public void testLongTemplateIsStoredWhole() throws IOException {
        String message = "x".repeat(TypedPatternTextFieldMapper.MAX_TEMPLATE_BYTES) + " 7";
        assertColumnarMatchesXContent(
            typedMapping(),
            settings(),
            batch("long template", 1L, doc(1, TypedCarriers.builder(message).i("7", 7).carrier()), doc(2, TypedCarriers.mixed()))
        );
    }

    public void testTimestampArgumentMillis() throws IOException {
        String message = "2026-12-10 05:55:00,123456789 INFO at 2026-12-10 05:55:00,123456789";
        assertColumnarMatchesXContent(
            dataStreamMapping("date"),
            settings(),
            batch(
                "millis timestamp",
                1L,
                doc(1, "2026-12-10T05:55:00.123Z", timed(message, "2026-12-10 05:55:00,123456789")),
                doc(2, "2026-12-10T05:55:00.124Z", timed(message, "2026-12-10 05:55:00,123456789")),
                doc(3, "2026-12-10T05:55:00.123Z", TypedCarriers.mixed())
            )
        );
    }

    public void testTimestampArgumentNanos() throws IOException {
        String message = "2026-12-10 05:55:00.123456789 INFO at 2026-12-10 05:55:00.123456789";
        // logsdb modes map @timestamp as date before this mapping is merged, and date cannot change to date_nanos
        assertColumnarMatchesXContent(
            dataStreamMapping("date_nanos"),
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build(),
            batch(
                "nanos timestamp",
                1L,
                doc(1, "2026-12-10T05:55:00.123456789Z", timed(message, "2026-12-10 05:55:00.123456789")),
                doc(2, "2026-12-10T05:55:00.123456788Z", timed(message, "2026-12-10 05:55:00.123456789"))
            )
        );
    }

    public void testStringsAndCarriersFallBack() throws IOException {
        MapperService mapperService = createMapperService(settings(), typedMapping());
        String string = Strings.toString(JsonXContent.contentBuilder().startObject().field(FIELD, "plain").endObject());
        String carrier = Strings.toString(JsonXContent.contentBuilder().startObject().field(FIELD, TypedCarriers.mixed()).endObject());
        assertBatchPathRefuses(mapperService, SourceEncoder.SIMD, string, carrier);
    }

    public void testInvalidValuesFallBack() throws IOException {
        MapperService mapperService = createMapperService(settings(), typedMapping());
        Map<String, Object> invalid = new LinkedHashMap<>(TypedCarriers.mixed());
        invalid.put("values", "");
        String valid = Strings.toString(JsonXContent.contentBuilder().startObject().field(FIELD, TypedCarriers.mixed()).endObject());
        String broken = Strings.toString(JsonXContent.contentBuilder().startObject().field(FIELD, invalid).endObject());
        assertBatchPathRefuses(mapperService, SourceEncoder.SIMD, valid, broken);
        Exception e = expectThrows(DocumentParsingException.class, () -> mapperService.documentMapper().parse(source(broken)));
        assertThat(e.getCause().getMessage(), containsString("[values] ends inside the record of span [0]"));
    }
}
