/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.logsdb.LogsDBPlugin;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.logsdb.patterntext.TypedCarriers.ID;
import static org.elasticsearch.xpack.logsdb.patterntext.TypedCarriers.MIXED;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * Tests the mapping and the row path of {@code typed_pattern_text}: which sub-fields a mapping creates, and which fields a carrier
 * or a plain string produces.
 */
public class TypedPatternTextFieldMapperTests extends MapperServiceTestCase {

    @Override
    protected Collection<Plugin> getPlugins() {
        return List.of(new LogsDBPlugin(Settings.EMPTY));
    }

    private static XContentBuilder typedMapping() throws IOException {
        return typedMapping(b -> {});
    }

    private static XContentBuilder typedMapping(CheckedConsumer<XContentBuilder, IOException> params) throws IOException {
        return fieldMapping(b -> {
            b.field("type", "typed_pattern_text");
            params.accept(b);
        });
    }

    /** A data stream mapping, so that a document's {@code @timestamp} is known to the fields after it. */
    private static XContentBuilder dataStreamMapping(String timestampType) throws IOException {
        return topMapping(
            b -> b.startObject("_data_stream_timestamp")
                .field("enabled", true)
                .endObject()
                .startObject("properties")
                .startObject("@timestamp")
                .field("type", timestampType)
                .endObject()
                .startObject("field")
                .field("type", "typed_pattern_text")
                .endObject()
                .endObject()
        );
    }

    private ParsedDocument parse(DocumentMapper mapper, Object value) throws IOException {
        return mapper.parse(source(b -> b.field("field", value)));
    }

    public void testDefaultMapping() throws IOException {
        MapperService mapperService = createMapperService(typedMapping());
        assertEquals(Strings.toString(typedMapping()), mapperService.documentMapper().mappingSource().string());
        assertType(mapperService, "field.template_id", "keyword");
        assertType(mapperService, "field.template", "keyword");
        assertSlots(mapperService, "i", 14, "long");
        assertSlots(mapperService, "f", 2, "double");
        assertSlots(mapperService, "ip", 2, "ip");
        assertSlots(mapperService, "t", 2, "date_nanos");
        assertSlots(mapperService, "l", 1, "long");
        assertSlots(mapperService, "h", 2, "keyword");
        assertSlots(mapperService, "u", 4, "keyword");
        assertSlots(mapperService, "s", 5, "keyword");
        assertType(mapperService, "field.a.tr", "integer");
        assertFalse(mapperService.fieldType("field").isSearchable());
    }

    public void testSlotsParameter() throws IOException {
        XContentBuilder mapping = typedMapping(b -> b.startObject("slots").field("I", 1).field("A", 0).endObject());
        MapperService mapperService = createMapperService(mapping);
        assertSlots(mapperService, "i", 1, "long");
        assertSlots(mapperService, "s", 0, "keyword");
        assertSlots(mapperService, "f", 2, "double");
        String serialized = mapperService.documentMapper().mappingSource().string();
        assertThat(serialized, containsString("\"slots\":{\"I\":1,\"F\":2,\"4\":2,\"T\":2,\"L\":1,\"H\":2,\"U\":4,\"A\":0}"));
    }

    public void testInvalidSlots() {
        assertMappingRejected(b -> b.startObject("slots").field("Q", 1).endObject(), "has unknown argument type [Q]");
        assertMappingRejected(b -> b.startObject("slots").field("V", 1).endObject(), "has unknown argument type [V]");
        assertMappingRejected(b -> b.startObject("slots").field("I", 65).endObject(), "must be an integer from 0 to 64 but was [65]");
        assertMappingRejected(b -> b.startObject("slots").field("I", -1).endObject(), "must be an integer from 0 to 64 but was [-1]");
        assertMappingRejected(b -> b.startObject("slots").field("I", "3").endObject(), "must be an integer from 0 to 64 but was [3]");
        assertMappingRejected(b -> b.field("slots", 3), "must be an object of slot counts by argument type");
    }

    public void testMultiFieldsRejected() {
        assertMappingRejected(
            b -> b.startObject("fields").startObject("kw").field("type", "keyword").endObject().endObject(),
            "does not take multi-fields"
        );
    }

    public void testCarrierFields() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping()).documentMapper();
        ParsedDocument doc = parse(mapper, TypedCarriers.mixed());
        assertEquals(new BytesRef(ID), single(doc, "field.template_id").binaryValue());
        assertEquals(new BytesRef("value %I and %F from %4 at %L user=%A id=%H"), single(doc, "field.template").binaryValue());
        for (String slot : List.of("i1", "f1", "ip1", "l1", "s1", "h1")) {
            assertThat(slot, doc.rootDoc().getFields("field.a." + slot), not(empty()));
        }
        for (String absent : List.of("field", "field.x", "field.raw", "field.a.i2", "field.a.t1", "field.a.tr")) {
            assertThat(absent, doc.rootDoc().getFields(absent), empty());
        }
    }

    /** A slot holds what a field of its type holds for the same value sent as JSON. */
    public void testSlotsIndexLikePlainFields() throws IOException {
        long nanos = Instant.parse("2026-12-10T05:55:00.123456789Z").getEpochSecond() * 1_000_000_000L + 123_456_789L;
        String message = MIXED + " at 2026-12-10 05:55:00.123456789 req=0b1e2a3c-0000-4000-8000-000000000000";
        Map<String, Object> carrier = TypedCarriers.builder(message)
            .i("-42", -42)
            .f("1.5", 1.5)
            .ip("10.0.0.1", 10, 0, 0, 1)
            .l("12:00:00", 43_200_000L, 1)
            .text('A', "bob")
            .text('H', "deadbeef")
            .t("2026-12-10 05:55:00.123456789", nanos, 10)
            .text('U', "0b1e2a3c-0000-4000-8000-000000000000")
            .carrier();
        ParsedDocument typed = parse(createMapperService(typedMapping()).documentMapper(), carrier);

        XContentBuilder plainMapping = mapping(
            b -> b.startObject("field")
                .startObject("properties")
                .startObject("a")
                .startObject("properties")
                .startObject("i1")
                .field("type", "long")
                .endObject()
                .startObject("f1")
                .field("type", "double")
                .endObject()
                .startObject("ip1")
                .field("type", "ip")
                .endObject()
                .startObject("l1")
                .field("type", "long")
                .endObject()
                .startObject("s1")
                .field("type", "keyword")
                .endObject()
                .startObject("h1")
                .field("type", "keyword")
                .endObject()
                .startObject("t1")
                .field("type", "date_nanos")
                .endObject()
                .startObject("u1")
                .field("type", "keyword")
                .endObject()
                .endObject()
                .endObject()
                .endObject()
                .endObject()
        );
        ParsedDocument plain = createMapperService(plainMapping).documentMapper()
            .parse(
                source(
                    b -> b.startObject("field")
                        .startObject("a")
                        .field("i1", -42)
                        .field("f1", 1.5)
                        .field("ip1", "10.0.0.1")
                        .field("l1", 43_200_000L)
                        .field("s1", "bob")
                        .field("h1", "deadbeef")
                        .field("t1", "2026-12-10T05:55:00.123456789Z")
                        .field("u1", "0b1e2a3c-0000-4000-8000-000000000000")
                        .endObject()
                        .endObject()
                )
            );
        List<String> typedSlots = describeSlotFields(typed);
        assertEquals(
            8,
            typedSlots.stream().map(d -> d.substring(d.indexOf("field.a."), d.indexOf(' ', d.indexOf("field.a.")))).distinct().count()
        );
        assertEquals(describeSlotFields(plain), typedSlots);
    }

    public void testNonCanonicalNumbersGoToSlots() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping()).documentMapper();
        Map<String, Object> carrier = TypedCarriers.builder("retry 007 of +3 took 1.50 at 010.0.0.1")
            .i("007", 7)
            .i("+3", 3)
            .f("1.50", 1.5)
            .ip("010.0.0.1", 10, 0, 0, 1)
            .carrier();
        ParsedDocument doc = parse(mapper, carrier);
        assertEquals(new BytesRef("retry %I of %I took %F at %4"), single(doc, "field.template").binaryValue());
        assertThat(doc.rootDoc().getFields("field.x"), empty());
        for (String present : List.of("field.a.i1", "field.a.i2", "field.a.f1", "field.a.ip1")) {
            assertThat(present, doc.rootDoc().getFields(present), not(empty()));
        }
    }

    public void testUnresolvedAndNegativeTimesOverflow() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping()).documentMapper();
        Map<String, Object> carrier = TypedCarriers.builder("Dec 10 07:55:00 then 1969-12-31 23:59:59 then 7 o'clock")
            .unresolved("Dec 10 07:55:00", 'T')
            .t("1969-12-31 23:59:59", -1_000_000_000L, 10)
            .unresolved("7 o'clock", 'L')
            .carrier();
        ParsedDocument doc = parse(mapper, carrier);
        assertEquals(
            TypedCarriers.overflow(0, "Dec 10 07:55:00", 1, "1969-12-31 23:59:59", 2, "7 o'clock"),
            single(doc, "field.x").binaryValue()
        );
        assertThat(doc.rootDoc().getFields("field.a.t1"), empty());
        assertThat(doc.rootDoc().getFields("field.a.t2"), empty());
    }

    public void testExcessArgumentsOverflow() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping(b -> b.startObject("slots").field("I", 1).endObject())).documentMapper();
        ParsedDocument doc = parse(mapper, TypedCarriers.builder("a 1 b 2").i("1", 1).i("2", 2).carrier());
        assertThat(doc.rootDoc().getFields("field.a.i1"), not(empty()));
        assertEquals(TypedCarriers.overflow(1, "2"), single(doc, "field.x").binaryValue());
    }

    public void testStringIsStoredWhole() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping()).documentMapper();
        ParsedDocument doc = parse(mapper, MIXED);
        assertEquals(new BytesRef(MIXED), single(doc, "field.raw").binaryValue());
        assertThat(doc.rootDoc().getFields("field.template_id"), empty());
        assertThat(doc.rootDoc().getFields("field.template"), empty());
    }

    public void testCarrierWithoutIdIsStoredWhole() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping()).documentMapper();
        ParsedDocument doc = parse(mapper, Map.of("message", MIXED));
        assertEquals(new BytesRef(MIXED), single(doc, "field.raw").binaryValue());
        assertThat(doc.rootDoc().getFields("field.template_id"), empty());
    }

    public void testCarrierWithoutValuesHasUntypedArguments() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping()).documentMapper();
        Map<String, Object> carrier = TypedCarriers.builder("user=bob id=deadbeef").text('A', "bob").text('H', "deadbeef").carrier();
        carrier.remove("values");
        ParsedDocument doc = parse(mapper, carrier);
        assertEquals(new BytesRef("user=%A id=%H"), single(doc, "field.template").binaryValue());
        assertThat(doc.rootDoc().getFields("field.x"), empty());
    }

    public void testOverLongTemplateIsStoredWhole() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping()).documentMapper();
        String message = "x".repeat(TypedPatternTextFieldMapper.MAX_TEMPLATE_BYTES) + " 5";
        ParsedDocument doc = parse(mapper, TypedCarriers.builder(message).i("5", 5).carrier());
        assertEquals(new BytesRef(ID), single(doc, "field.template_id").binaryValue());
        assertEquals(new BytesRef(message), single(doc, "field.raw").binaryValue());
        assertThat(doc.rootDoc().getFields("field.template"), empty());
        assertThat(doc.rootDoc().getFields("field.a.i1"), empty());
    }

    public void testIndexedMessage() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping(b -> b.field("index", true))).documentMapper();
        ParsedDocument doc = parse(mapper, TypedCarriers.mixed());
        IndexableField field = single(doc, "field");
        assertEquals(MIXED, field.stringValue());
        assertEquals(IndexOptions.DOCS, field.fieldType().indexOptions());
    }

    public void testIndexedTemplateId() throws IOException {
        MapperService mapperService = createMapperService(typedMapping(b -> b.field("template_id_index", true)));
        assertTrue(mapperService.fieldType("field.template_id").isSearchable());
        ParsedDocument doc = parse(mapperService.documentMapper(), TypedCarriers.mixed());
        assertNotEquals(IndexOptions.NONE, single(doc, "field.template_id").fieldType().indexOptions());
        ParsedDocument notIndexed = parse(createMapperService(typedMapping()).documentMapper(), TypedCarriers.mixed());
        assertEquals(IndexOptions.NONE, single(notIndexed, "field.template_id").fieldType().indexOptions());
    }

    public void testTimestampArgumentMatchingMillisTimestamp() throws IOException {
        DocumentMapper mapper = createMapperService(dataStreamMapping("date")).documentMapper();
        Instant instant = Instant.parse("2026-12-10T05:55:00.123Z");
        long nanos = instant.getEpochSecond() * 1_000_000_000L + 123_456_000L;
        Map<String, Object> carrier = TypedCarriers.builder("2026-12-10 05:55:00,123456 INFO started at 2026-12-10 05:55:00,123456")
            .t("2026-12-10 05:55:00,123456", nanos, 10)
            .t("2026-12-10 05:55:00,123456", nanos, 10)
            .carrier();
        ParsedDocument doc = mapper.parse(source(b -> b.field("@timestamp", "2026-12-10T05:55:00.123Z").field("field", carrier)));
        assertThat(doc.rootDoc().getFields("field.a.t1"), empty());
        assertThat(doc.rootDoc().getFields("field.a.t2"), not(empty()));
        assertEquals(new BytesRef("%t INFO started at %T"), single(doc, "field.template").binaryValue());
        assertEquals(456_000, single(doc, "field.a.tr").numericValue().intValue());
    }

    public void testTimestampArgumentMatchingNanosTimestamp() throws IOException {
        DocumentMapper mapper = createMapperService(dataStreamMapping("date_nanos")).documentMapper();
        long nanos = Instant.parse("2026-12-10T05:55:00Z").getEpochSecond() * 1_000_000_000L + 123_456_789L;
        Map<String, Object> carrier = TypedCarriers.builder("2026-12-10 05:55:00.123456789 INFO")
            .t("2026-12-10 05:55:00.123456789", nanos, 10)
            .carrier();
        ParsedDocument same = mapper.parse(source(b -> b.field("@timestamp", "2026-12-10T05:55:00.123456789Z").field("field", carrier)));
        assertThat(same.rootDoc().getFields("field.a.t1"), empty());
        assertThat(same.rootDoc().getFields("field.a.tr"), empty());
        assertEquals(new BytesRef("%n INFO"), single(same, "field.template").binaryValue());
        ParsedDocument other = mapper.parse(source(b -> b.field("@timestamp", "2026-12-10T05:55:00.123456788Z").field("field", carrier)));
        assertThat(other.rootDoc().getFields("field.a.t1"), not(empty()));
    }

    public void testRejectsInvalidCarriers() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping()).documentMapper();
        Map<String, Object> valid = TypedCarriers.mixed();
        assertRejected(mapper, with(valid, "extra", "x"), "unknown key [extra]");
        assertRejected(mapper, without(valid, "message"), "requires [message]");
        assertRejected(mapper, without(valid, "spans"), "takes [id] and [spans] together");
        assertRejected(mapper, without(without(valid, "id"), "spans"), "takes [values] only with [id] and [spans]");
        assertRejected(mapper, with(valid, "id", "short"), "[id] must be 11 base64url characters");
        assertRejected(mapper, with(valid, "values", ""), "[values] ends inside the record of span [0]");
        assertRejected(mapper, with(valid, "values", "AA"), "[values] is not valid padded base64");
        assertRejected(mapper, with(valid, "spans", "AA=="), "[spans] ends inside span [0]");
        assertRejected(mapper, with(valid, "message", 5), "[message] must be a string");
    }

    public void testRejectsMultipleValues() throws IOException {
        DocumentMapper mapper = createMapperService(typedMapping()).documentMapper();
        assertRejected(mapper, List.of(TypedCarriers.mixed(), TypedCarriers.mixed()), "Multiple values are not allowed");
        assertRejected(mapper, List.of("a", "b"), "Multiple values are not allowed");
        assertRejected(mapper, List.of("a", TypedCarriers.mixed()), "Multiple values are not allowed");
    }

    private void assertMappingRejected(CheckedConsumer<XContentBuilder, IOException> params, String reason) {
        Exception e = expectThrows(MapperParsingException.class, () -> createMapperService(typedMapping(params)));
        assertThat(e.getMessage() + (e.getCause() == null ? "" : " " + e.getCause().getMessage()), containsString(reason));
    }

    private void assertRejected(DocumentMapper mapper, Object value, String reason) {
        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> parse(mapper, value));
        assertThat(e.getCause().getMessage(), containsString(reason));
    }

    private static Map<String, Object> with(Map<String, Object> carrier, String key, Object value) {
        Map<String, Object> copy = new LinkedHashMap<>(carrier);
        copy.put(key, value);
        return copy;
    }

    private static Map<String, Object> without(Map<String, Object> carrier, String key) {
        Map<String, Object> copy = new LinkedHashMap<>(carrier);
        copy.remove(key);
        return copy;
    }

    private static void assertType(MapperService mapperService, String field, String type) {
        MappedFieldType fieldType = mapperService.fieldType(field);
        assertNotNull(field, fieldType);
        assertEquals(field, type, fieldType.typeName());
    }

    private static void assertSlots(MapperService mapperService, String prefix, int count, String type) {
        for (int slot = 1; slot <= count; slot++) {
            assertType(mapperService, "field.a." + prefix + slot, type);
        }
        assertNull(mapperService.fieldType("field.a." + prefix + (count + 1)));
    }

    private static IndexableField single(ParsedDocument doc, String name) {
        List<IndexableField> fields = doc.rootDoc().getFields(name);
        assertThat(name, fields, hasSize(1));
        return fields.getFirst();
    }

    private static List<String> describeSlotFields(ParsedDocument doc) {
        List<String> described = new ArrayList<>();
        for (IndexableField field : doc.rootDoc().getFields()) {
            if (field.name().startsWith("field.a.")) {
                described.add(field.getClass().getSimpleName() + " " + field.fieldType() + " " + PreParsedTestUtils.describe(field));
            }
        }
        described.sort(String::compareTo);
        return described;
    }
}
