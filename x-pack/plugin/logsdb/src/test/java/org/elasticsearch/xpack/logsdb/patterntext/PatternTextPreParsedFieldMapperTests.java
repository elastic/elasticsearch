/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.logsdb.LogsDBPlugin;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.M1;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.M2;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.M3;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * Tests the pre-parsed object form of a {@code pattern_text} value, {@code {"message": ..., "id": ..., "spans": ...}}, on the row
 * path: it must store the same columns as the message sent as a string, cut at the given spans and with the given template id.
 */
public class PatternTextPreParsedFieldMapperTests extends MapperServiceTestCase {

    @Override
    protected Collection<Plugin> getPlugins() {
        return List.of(new LogsDBPlugin(Settings.EMPTY));
    }

    private static XContentBuilder patternTextMapping() throws IOException {
        return fieldMapping(b -> b.field("type", "pattern_text"));
    }

    private ParsedDocument parse(DocumentMapper mapper, Object value) throws IOException {
        return mapper.parse(source(b -> b.field("field", value)));
    }

    public void testObjectIndexesSameFieldsAsString() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        for (int i = 0; i < 10; i++) {
            String message = randomBoolean()
                ? PatternTextIntegrationTests.randomMessage()
                : PatternTextIntegrationTests.randomMessage(PatternTextValueProcessor.MAX_LOG_LEN_TO_STORE_AS_DOC_VALUE + 1);
            assertEquals(fields(parse(mapper, message)), fields(parse(mapper, PreParsedTestUtils.esEquivalent(message))));
        }
    }

    public void testObjectStoresEdgeTemplateId() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        String id = PreParsedTestUtils.randomTemplateId();
        ParsedDocument doc = parse(mapper, PreParsedTestUtils.object(M1, id, "BgFJFQhB"));
        assertEquals(id, binary(doc, "field.template_id"));
        assertEquals("Found  errors for service []", binary(doc, "field.template"));
        assertEquals("5 cheddar1", binary(doc, "field.args"));
    }

    public void testTemplateIdAcceptsBase64urlCharacters() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        ParsedDocument doc = parse(mapper, PreParsedTestUtils.object(M1, "AZaz09-_AAA", "BgFJFQhB"));
        assertEquals("AZaz09-_AAA", binary(doc, "field.template_id"));
    }

    public void testObjectSyntheticSourceIsMessage() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(patternTextMapping()).documentMapper();
        for (int i = 0; i < 10; i++) {
            String message = randomBoolean()
                ? PatternTextIntegrationTests.randomMessage()
                : PatternTextIntegrationTests.randomMessage(PatternTextValueProcessor.MAX_LOG_LEN_TO_STORE_AS_DOC_VALUE + 1);
            Map<String, Object> object = PreParsedTestUtils.randomValid(message);
            String expected = Strings.toString(JsonXContent.contentBuilder().startObject().field("field", message).endObject());
            assertEquals(expected, syntheticSourceWithoutRoundTrip(mapper, object));
        }
    }

    /**
     * {@link #syntheticSource(DocumentMapper, CheckedConsumer)} also re-indexes the synthetic source and expects identical fields,
     * which cannot hold here: the synthetic source is the message string, which Elasticsearch splits itself.
     */
    private String syntheticSourceWithoutRoundTrip(DocumentMapper mapper, Object value) throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = parse(mapper, value);
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();
            try (DirectoryReader reader = wrapInMockESDirectoryReader(DirectoryReader.open(directory))) {
                return syntheticSource(mapper, reader, doc.docs().size() - 1);
            }
        }
    }

    public void testObjectStoredSourceKeepsObject() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        Map<String, Object> object = PreParsedTestUtils.randomValid(PatternTextIntegrationTests.randomMessage());
        ParsedDocument doc = parse(mapper, object);
        BytesRef storedSource = doc.rootDoc().getField(SourceFieldMapper.NAME).binaryValue();
        assertEquals(Map.of("field", object), XContentHelper.convertToMap(new BytesArray(storedSource), false, XContentType.JSON).v2());
    }

    public void testObjectSpansWithSpaces() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        ParsedDocument doc = parse(mapper, PreParsedTestUtils.object(M3, PreParsedTestUtils.randomTemplateId(), "AxdU"));
        assertEquals("at      job done", binary(doc, "field.template"));
        assertEquals("Mon Jan 5 10:00:00 2026", binary(doc, "field.args"));
    }

    public void testObjectNonAsciiOffsets() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        ParsedDocument doc = parse(mapper, PreParsedTestUtils.object(M2, PreParsedTestUtils.randomTemplateId(), "DAJJEAg0"));
        assertEquals("naïve user  logged in from ", binary(doc, "field.template"));
        assertEquals("42 10.0.0.1", binary(doc, "field.args"));
        assertEquals(List.of(11, 27), argOffsets(doc));
    }

    public void testObjectJsonEscapes() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        String message = "say \"hi\" to café 42";
        int start = new BytesRef("say \"hi\" to café ").length;
        String spans = PreParsedTestUtils.encodeSpans(new int[][] { { start, 2, 'I' } });
        String id = PreParsedTestUtils.randomTemplateId();
        String json = "{\"field\":{\"message\":\"say \\\"hi\\\" to caf\\u00e9 42\",\"id\":\"" + id + "\",\"spans\":\"" + spans + "\"}}";
        ParsedDocument doc = mapper.parse(source(json));
        assertEquals(message, doc.rootDoc().getField("field").stringValue());
        assertEquals("say \"hi\" to café ", binary(doc, "field.template"));
        assertEquals("42", binary(doc, "field.args"));
    }

    public void testObjectLengthExceeded() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        String message = "x1 " + "a".repeat(PatternTextValueProcessor.MAX_LOG_LEN_TO_STORE_AS_DOC_VALUE);
        String id = PreParsedTestUtils.randomTemplateId();
        ParsedDocument doc = parse(
            mapper,
            PreParsedTestUtils.object(message, id, PreParsedTestUtils.encodeSpans(new int[][] { { 0, 2, 'A' } }))
        );
        assertEquals(id, binary(doc, "field.template_id"));
        assertNotNull(doc.rootDoc().getField("field.stored"));
        assertNull(doc.rootDoc().getField("field.template"));
        assertNull(doc.rootDoc().getField("field.args"));
    }

    public void testObjectDisableTemplating() throws IOException {
        DocumentMapper mapper = createMapperService(fieldMapping(b -> b.field("type", "pattern_text").field("disable_templating", true)))
            .documentMapper();
        ParsedDocument doc = parse(mapper, PreParsedTestUtils.object(M1, PreParsedTestUtils.randomTemplateId(), "BgFJFQhB"));
        assertEquals(fields(parse(mapper, M1)), fields(doc));
        assertNull(doc.rootDoc().getField("field.template_id"));
        assertNotNull(doc.rootDoc().getField("field.stored"));

        assertRejected(mapper, PreParsedTestUtils.object(M1, PreParsedTestUtils.randomTemplateId(), "HghB"), "beyond the message length");
    }

    public void testMessageOnlyObjectMatchesString() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        for (int i = 0; i < 10; i++) {
            String message = PatternTextIntegrationTests.randomMessage();
            assertEquals(fields(parse(mapper, message)), fields(parse(mapper, PreParsedTestUtils.messageOnly(message))));
        }
    }

    public void testEmptyMessage() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        assertEquals(fields(parse(mapper, "")), fields(parse(mapper, PreParsedTestUtils.messageOnly(""))));

        String id = PreParsedTestUtils.randomTemplateId();
        ParsedDocument doc = parse(mapper, PreParsedTestUtils.object("", id, ""));
        assertEquals(id, binary(doc, "field.template_id"));
        assertEquals("", binary(doc, "field.template"));
        assertNull(doc.rootDoc().getField("field.args"));
    }

    public void testEmptyObjectRejected() throws IOException {
        assertRejected(createMapperService(patternTextMapping()).documentMapper(), Map.of(), "requires [message]");
    }

    public void testInvalidObjectsRejected() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        String id = PreParsedTestUtils.randomTemplateId();
        Map<Map<String, Object>, String> cases = new LinkedHashMap<>();
        cases.put(with(PreParsedTestUtils.object(M1, id, "BgFJFQhB"), "foo", "bar"), "unknown key [foo]");
        cases.put(with(PreParsedTestUtils.messageOnly(M1), "template_id", id), "unknown key [template_id]");
        cases.put(with(PreParsedTestUtils.messageOnly(M1), "id", id), "takes [id] and [spans] together");
        cases.put(with(PreParsedTestUtils.messageOnly(M1), "spans", "BgFJFQhB"), "takes [id] and [spans] together");
        cases.put(Map.<String, Object>of("id", id, "spans", "BgFJFQhB"), "requires [message]");
        cases.put(Map.<String, Object>of("message", 42), "[message] must be a string but was [VALUE_NUMBER]");
        cases.put(with(PreParsedTestUtils.object(M1, id, "BgFJFQhB"), "id", null), "[id] must be a string but was [VALUE_NULL]");
        cases.put(
            with(PreParsedTestUtils.object(M1, id, "BgFJFQhB"), "spans", Map.of("a", "b")),
            "[spans] must be a string but was [START_OBJECT]"
        );
        cases.put(
            with(PreParsedTestUtils.object(M1, id, "BgFJFQhB"), "spans", List.of("BgFJFQhB")),
            "[spans] must be a string but was [START_ARRAY]"
        );
        for (String bad : List.of("short", "mOVsnxlxda", "mOVsnxlxdacc", "", "mOVsnx+xdac", "mOVsnx/xdac", "mOVsnxlxda=", "mOVsnxlxdé")) {
            cases.put(PreParsedTestUtils.object(M1, bad, "BgFJFQhB"), "[id] must be 11 base64url characters but was [" + bad + "]");
        }
        cases.put(PreParsedTestUtils.object(M2, id, "AwFB"), "span [0] starts inside a UTF-8 sequence at byte [3]");
        cases.put(PreParsedTestUtils.object(M1, id, "HghB"), "span [0] ends at byte [38], beyond the message length [37]");
        cases.put(PreParsedTestUtils.object(M1, id, "BgBJ"), "span [0] is empty");
        cases.put(PreParsedTestUtils.object(M1, id, "gA=="), "[spans] ends inside span [0]");
        cases.put(PreParsedTestUtils.object(M1, id, "BgE="), "[spans] ends inside span [0]");
        cases.put(PreParsedTestUtils.object("b".repeat(200), id, "AMgBQQ"), "[spans] is not valid padded base64");
        cases.put(PreParsedTestUtils.object(M1, id, "Cv////8HQQ=="), "span [0] ends at byte [2147483657]");
        cases.put(PreParsedTestUtils.object(M1, id, "/////wf/////B0E="), "span [0] starts at byte [2147483647]");
        cases.put(PreParsedTestUtils.object(M1, id, "AAFB/////wcBQQ=="), "span [1] starts at byte [2147483648]");
        cases.put(PreParsedTestUtils.object(M1, id, "gICAgIAAAUE="), "span [0] has a varint longer than 5 bytes");
        for (Map.Entry<Map<String, Object>, String> c : cases.entrySet()) {
            assertRejected(mapper, c.getKey(), c.getValue());
        }
    }

    public void testDuplicateKeyRejectedByParser() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        String json = "{\"field\":{\"message\":\"" + M1 + "\",\"id\":\"mOVsnxlxdac\",\"id\":\"mOVsnxlxdac\",\"spans\":\"BgFJFQhB\"}}";
        Exception e = expectThrows(Exception.class, () -> mapper.parse(source(json)));
        assertCauseMessageContains(e, "Duplicate field 'id'");
    }

    public void testInvalidUtf8MessageMatchesString() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        byte[] invalid = { 'a', (byte) 0xC3, 0x28, 'b' };
        Exception asString = expectThrows(Exception.class, () -> mapper.parse(rawJson("{\"field\":\"", invalid, "\"}")));
        Exception asObject = expectThrows(Exception.class, () -> mapper.parse(rawJson("{\"field\":{\"message\":\"", invalid, "\"}}")));
        assertEquals(asString.getClass(), asObject.getClass());
        assertEquals(rootCause(asString).getClass(), rootCause(asObject).getClass());
        assertEquals(stripLocation(rootCause(asString).getMessage()), stripLocation(rootCause(asObject).getMessage()));
    }

    public void testTwoObjectsRejected() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        Map<String, Object> object = PreParsedTestUtils.object(M1, PreParsedTestUtils.randomTemplateId(), "BgFJFQhB");
        assertRejected(mapper, List.of(object, object), "Multiple values are not allowed for field [field]");
    }

    public void testSingleElementArrayMatchesObject() throws IOException {
        DocumentMapper mapper = createMapperService(patternTextMapping()).documentMapper();
        Map<String, Object> object = PreParsedTestUtils.randomObject(PatternTextIntegrationTests.randomMessage(), true);
        assertEquals(fields(parse(mapper, object)), fields(parse(mapper, List.of(object))));
    }

    public void testObjectWithKeywordMultiField() throws IOException {
        DocumentMapper mapper = createMapperService(
            fieldMapping(
                b -> b.field("type", "pattern_text")
                    .startObject("fields")
                    .startObject("kw")
                    .field("type", "keyword")
                    .endObject()
                    .endObject()
            )
        ).documentMapper();
        ParsedDocument doc = parse(mapper, PreParsedTestUtils.object(M1, PreParsedTestUtils.randomTemplateId(), "BgFJFQhB"));
        List<IndexableField> kw = doc.rootDoc().getFields("field.kw");
        assertThat(kw, not(empty()));
        for (IndexableField f : kw) {
            assertEquals(M1, f.binaryValue().utf8ToString());
        }
        assertEquals(fields(parse(mapper, M1), "field.kw"), fields(doc, "field.kw"));
    }

    public void testObjectWithCopyToRejected() throws IOException {
        DocumentMapper mapper = createMapperService(mapping(b -> {
            b.startObject("field").field("type", "pattern_text").field("copy_to", "other").endObject();
            b.startObject("other").field("type", "keyword").endObject();
        })).documentMapper();
        Exception e = expectThrows(
            DocumentParsingException.class,
            () -> parse(mapper, PreParsedTestUtils.object(M1, PreParsedTestUtils.randomTemplateId(), "BgFJFQhB"))
        );
        assertThat(e.getMessage(), containsString("Copy-to currently only works for value-type fields"));
    }

    public void testObjectUnderSubobjectsFalseParent() throws IOException {
        DocumentMapper mapper = createMapperService(subobjectsFalseMapping("false")).documentMapper();
        String id = PreParsedTestUtils.randomTemplateId();
        ParsedDocument doc = mapper.parse(
            source(b -> b.startObject("p").field("f", PreParsedTestUtils.object(M1, id, "BgFJFQhB")).endObject())
        );
        assertEquals(id, binary(doc, "p.f.template_id"));
        assertEquals("5 cheddar1", binary(doc, "p.f.args"));
        assertNull(doc.dynamicMappingsUpdate());
    }

    public void testArbitraryObjectUnderSubobjectsFalseParentRejected() throws IOException {
        for (String dynamic : List.of("false", "true")) {
            DocumentMapper mapper = createMapperService(subobjectsFalseMapping(dynamic)).documentMapper();
            Exception e = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(source(b -> b.startObject("p").startObject("f").field("foo", "bar").endObject().endObject()))
            );
            assertCauseMessageContains(e, "unknown key [foo]");
        }
    }

    public void testUnmappedSinkSkipsPreParsedObject() throws IOException {
        assumeTrue("flattened_unmapped_fields is enabled", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(settings, topMapping(b -> {
            b.field("dynamic", "flattened");
            b.startObject("properties").startObject("f").field("type", "pattern_text").endObject().endObject();
        }));
        String id = PreParsedTestUtils.randomTemplateId();
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("f", PreParsedTestUtils.object(M1, id, "BgFJFQhB"))));
        assertEquals(id, binary(doc, "f.template_id"));
        for (IndexableField field : doc.rootDoc()) {
            assertThat(field.name(), not(startsWith(FlattenedFieldMapper.UNMAPPED_SINK_NAME)));
        }
    }

    private static XContentBuilder subobjectsFalseMapping(String dynamic) throws IOException {
        return mapping(b -> {
            b.startObject("p").field("type", "object").field("subobjects", false).field("dynamic", dynamic);
            b.startObject("properties").startObject("f").field("type", "pattern_text").endObject().endObject();
            b.endObject();
        });
    }

    private static Map<String, Object> with(Map<String, Object> object, String key, Object value) {
        Map<String, Object> copy = new LinkedHashMap<>(object);
        copy.put(key, value);
        return copy;
    }

    private void assertRejected(DocumentMapper mapper, Object value, String reason) {
        Exception e = expectThrows(DocumentParsingException.class, () -> parse(mapper, value));
        assertCauseMessageContains(e, reason);
    }

    private static void assertCauseMessageContains(Throwable e, String fragment) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t.getMessage() != null && t.getMessage().contains(fragment)) {
                return;
            }
        }
        throw new AssertionError("expected a cause containing [" + fragment + "]", e);
    }

    private static Throwable rootCause(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static String stripLocation(String message) {
        int at = message.indexOf(" at [Source");
        return at < 0 ? message : message.substring(0, at);
    }

    private static SourceToParse rawJson(String prefix, byte[] middle, String suffix) {
        byte[] head = prefix.getBytes(StandardCharsets.UTF_8);
        byte[] tail = suffix.getBytes(StandardCharsets.UTF_8);
        byte[] bytes = new byte[head.length + middle.length + tail.length];
        System.arraycopy(head, 0, bytes, 0, head.length);
        System.arraycopy(middle, 0, bytes, head.length, middle.length);
        System.arraycopy(tail, 0, bytes, head.length + middle.length, tail.length);
        return new SourceToParse("1", new BytesArray(bytes), XContentType.JSON);
    }

    private static String binary(ParsedDocument doc, String name) {
        IndexableField field = doc.rootDoc().getField(name);
        assertNotNull(name, field);
        return field.binaryValue().utf8ToString();
    }

    private static List<Integer> argOffsets(ParsedDocument doc) throws IOException {
        List<Integer> offsets = new ArrayList<>();
        for (Arg.Info info : Arg.decodeInfo(binary(doc, "field.args_info"))) {
            offsets.add(info.offsetInTemplate());
        }
        return offsets;
    }

    private static List<String> fields(ParsedDocument doc) {
        return fields(doc, "field");
    }

    /** Describes every Lucene field named {@code prefix} or {@code prefix.*}: name, type and value. */
    private static List<String> fields(ParsedDocument doc, String prefix) {
        List<String> fields = new ArrayList<>();
        for (IndexableField field : doc.rootDoc()) {
            if (field.name().equals(prefix) || field.name().startsWith(prefix + ".")) {
                fields.add(PreParsedTestUtils.describe(field));
            }
        }
        fields.sort(String::compareTo);
        return fields;
    }
}
