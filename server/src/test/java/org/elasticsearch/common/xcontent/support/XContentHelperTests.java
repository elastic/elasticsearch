/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.xcontent.support;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.compress.NotXContentException;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class XContentHelperTests extends ESTestCase {

    protected XContentParser decorateParser(XContentParser parser) {
        return parser;
    }

    Map<String, Object> getMap(Object... keyValues) {
        Map<String, Object> map = new HashMap<>();
        for (int i = 0; i < keyValues.length; i++) {
            map.put((String) keyValues[i], keyValues[++i]);
        }
        return map;
    }

    Map<String, Object> getNamedMap(String name, Object... keyValues) {
        Map<String, Object> map = getMap(keyValues);

        Map<String, Object> namedMap = Maps.newMapWithExpectedSize(1);
        namedMap.put(name, map);
        return namedMap;
    }

    List<Object> getList(Object... values) {
        return Arrays.asList(values);
    }

    public void testMergingListValuesAreMapsOfOne() {
        Map<String, Object> defaults = getMap("test", getList(getNamedMap("name1", "t1", "1"), getNamedMap("name2", "t2", "2")));
        Map<String, Object> content = getMap("test", getList(getNamedMap("name2", "t3", "3"), getNamedMap("name4", "t4", "4")));
        Map<String, Object> expected = getMap(
            "test",
            getList(getNamedMap("name2", "t2", "2", "t3", "3"), getNamedMap("name4", "t4", "4"), getNamedMap("name1", "t1", "1"))
        );

        XContentHelper.mergeDefaults(content, defaults);

        assertThat(content, equalTo(expected));
    }

    public void testMergingDefaults() {
        Map<String, Object> base = getMap("key1", "old", "key3", "old", "map", getMap("key1", "old", "key3", "old"));
        Map<String, Object> toMerge = getMap("key2", "new", "key3", "new", "map", getMap("key2", "new", "key3", "new"));
        XContentHelper.mergeDefaults(base, toMerge);
        Map<String, Object> expected = getMap(
            "key1",
            "old",
            "key2",
            "new",
            "key3",
            "old",
            "map",
            Map.of("key1", "old", "key2", "new", "key3", "old")
        );
        assertThat(base, equalTo(expected));
    }

    public void testMergingWithCustomMerge() {
        Map<String, Object> base = getMap("key1", "old", "key3", "old", "key4", "old");
        Map<String, Object> toMerge = getMap("key2", "new", "key3", "new", "key4", "new");
        XContentHelper.merge(base, toMerge, (parent, key, oldValue, newValue) -> "key3".equals(key) ? newValue : oldValue);
        Map<String, Object> expected = getMap("key1", "old", "key2", "new", "key3", "new", "key4", "old");
        assertThat(base, equalTo(expected));
    }

    public void testMergingWithCustomMapReplacement() {
        Map<String, Object> base = getMap(
            "key1",
            "old",
            "key3",
            "old",
            "key4",
            "old",
            "map",
            Map.of("key1", "old", "key3", "old", "key4", "old")
        );
        Map<String, Object> toMerge = getMap(
            "key2",
            "new",
            "key3",
            "new",
            "key4",
            "new",
            "map",
            Map.of("key2", "new", "key3", "new", "key4", "new")
        );
        XContentHelper.merge(
            base,
            toMerge,
            (parent, key, oldValue, newValue) -> "key3".equals(key) || "map".equals(key) ? newValue : oldValue
        );
        Map<String, Object> expected = getMap(
            "key1",
            "old",
            "key2",
            "new",
            "key3",
            "new",
            "key4",
            "old",
            "map",
            Map.of("key2", "new", "key3", "new", "key4", "new")
        );
        assertThat(base, equalTo(expected));
    }

    public void testMergingWithCustomMapMerge() {
        Map<String, Object> base = getMap(
            "key1",
            "old",
            "key3",
            "old",
            "key4",
            "old",
            "map",
            new HashMap<>(Map.of("key1", "old", "key3", "old", "key4", "old"))
        );
        Map<String, Object> toMerge = getMap(
            "key2",
            "new",
            "key3",
            "new",
            "key4",
            "new",
            "map",
            Map.of("key2", "new", "key3", "new", "key4", "new")
        );
        XContentHelper.merge(base, toMerge, (parent, key, oldValue, newValue) -> "key3".equals(key) ? oldValue : null);
        Map<String, Object> expected = getMap(
            "key1",
            "old",
            "key2",
            "new",
            "key3",
            "old",
            "key4",
            "old",
            "map",
            Map.of("key1", "old", "key2", "new", "key3", "old", "key4", "old")
        );
        assertThat(base, equalTo(expected));
    }

    public void testMergingListValueWithCustomMapReplacement() {
        Map<String, Object> base = getMap(
            "key",
            List.of("value1", "value3", "value4"),
            "list",
            List.of(new HashMap<>(Map.of("map", new HashMap<>(Map.of("key1", "old", "key3", "old", "key4", "old")))))
        );
        Map<String, Object> toMerge = getMap(
            "key",
            List.of("value1", "value2", "value4"),
            "list",
            List.of(Map.of("map", Map.of("key2", "new", "key3", "new", "key4", "new")))
        );
        XContentHelper.merge(
            base,
            toMerge,
            (parent, key, oldValue, newValue) -> "key3".equals(key) || "map".equals(key) ? newValue : oldValue
        );
        Map<String, Object> expected = getMap(
            "key",
            List.of("value1", "value2", "value4", "value3"),
            "list",
            List.of(Map.of("map", Map.of("key2", "new", "key3", "new", "key4", "new")))
        );
        assertThat(base, equalTo(expected));
    }

    public void testMergingListValueWithCustomMapMerge() {
        Map<String, Object> base = getMap(
            "key",
            List.of("value1", "value3", "value4"),
            "list",
            List.of(new HashMap<>(Map.of("map", new HashMap<>(Map.of("key1", "old", "key3", "old", "key4", "old")))))
        );
        Map<String, Object> toMerge = getMap(
            "key",
            List.of("value1", "value2", "value4"),
            "list",
            List.of(Map.of("map", Map.of("key2", "new", "key3", "new", "key4", "new")))
        );
        XContentHelper.merge(base, toMerge, (parent, key, oldValue, newValue) -> "key3".equals(key) ? newValue : null);
        Map<String, Object> expected = getMap(
            "key",
            List.of("value1", "value2", "value4", "value3"),
            "list",
            List.of(Map.of("map", Map.of("key1", "old", "key2", "new", "key3", "new", "key4", "old")))
        );
        assertThat(base, equalTo(expected));
    }

    public void testMergingWithCustomMergeWithException() {
        final Map<String, Object> base = getMap("key1", "old", "key3", "old", "key4", "old");
        final Map<String, Object> toMerge = getMap("key2", "new", "key3", "new", "key4", "new");
        final XContentHelper.CustomMerge customMerge = (parent, key, oldValue, newValue) -> {
            if ("key3".equals(key)) {
                throw new IllegalArgumentException(key + " is not allowed");
            }
            return oldValue;
        };
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> XContentHelper.merge(base, toMerge, customMerge));
        assertThat(e.getMessage(), containsString("key3 is not allowed"));
    }

    public void testToXContent() throws IOException {
        final XContentType xContentType = randomFrom(XContentType.values());
        final ToXContent toXContent;
        final boolean error;
        if (randomBoolean()) {
            if (randomBoolean()) {
                error = false;
                toXContent = (builder, params) -> builder.field("field", "value");
            } else {
                error = true;
                toXContent = (builder, params) -> builder.startObject().field("field", "value").endObject();
            }
        } else {
            if (randomBoolean()) {
                error = false;
                toXContent = (ToXContentObject) (builder, params) -> builder.startObject().field("field", "value").endObject();
            } else {
                error = true;
                toXContent = (ToXContentObject) (builder, params) -> builder.field("field", "value");
            }
        }
        if (error) {
            expectThrows(IOException.class, () -> XContentHelper.toXContent(toXContent, xContentType, randomBoolean()));
        } else {
            BytesReference bytes = XContentHelper.toXContent(toXContent, xContentType, randomBoolean());
            try (
                XContentParser parser = decorateParser(
                    xContentType.xContent().createParser(XContentParserConfiguration.EMPTY, bytes.streamInput())
                )
            ) {
                assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertTrue(parser.nextToken().isValue());
                assertEquals("value", parser.text());
                assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
                assertNull(parser.nextToken());
            }
        }
    }

    public void testChildBytes() throws IOException {

        for (XContentType xContentType : XContentType.values()) {

            XContentBuilder builder = XContentBuilder.builder(xContentType.xContent());
            builder.startObject().startObject("level1");
            builder.startObject("level2")
                .startObject("object")
                .field("text", "string")
                .field("number", 10)
                .endObject()
                .startObject("object2")
                .field("boolean", true)
                .nullField("null")
                .startArray("array_of_strings")
                .value("string1")
                .value("string2")
                .endArray()
                .endObject()
                .endObject();
            builder.field("field", "value");
            builder.endObject().endObject();
            BytesReference input = BytesReference.bytes(builder);

            BytesReference bytes;
            try (
                XContentParser parser = decorateParser(
                    xContentType.xContent().createParser(XContentParserConfiguration.EMPTY, input.streamInput())
                )
            ) {

                assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertEquals("level2", parser.currentName());
                // Extract everything under 'level2' as a bytestream
                bytes = XContentHelper.childBytes(parser);
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertEquals("field", parser.currentName());
            }

            // now parse the contents of 'level2'
            try (
                XContentParser parser = decorateParser(
                    xContentType.xContent().createParser(XContentParserConfiguration.EMPTY, bytes.streamInput())
                )
            ) {
                assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertEquals("object", parser.currentName());
                assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertEquals("text", parser.currentName());
                assertEquals(XContentParser.Token.VALUE_STRING, parser.nextToken());
                assertEquals("string", parser.text());
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertEquals("number", parser.currentName());
                assertEquals(XContentParser.Token.VALUE_NUMBER, parser.nextToken());
                assertEquals(10, parser.numberValue());
                assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertEquals("object2", parser.currentName());
                assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertEquals("boolean", parser.currentName());
                assertEquals(XContentParser.Token.VALUE_BOOLEAN, parser.nextToken());
                assertTrue(parser.booleanValue());
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertEquals("null", parser.currentName());
                assertEquals(XContentParser.Token.VALUE_NULL, parser.nextToken());
                assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
                assertEquals("array_of_strings", parser.currentName());
                assertEquals(XContentParser.Token.START_ARRAY, parser.nextToken());
                assertEquals(XContentParser.Token.VALUE_STRING, parser.nextToken());
                assertEquals("string1", parser.text());
                assertEquals(XContentParser.Token.VALUE_STRING, parser.nextToken());
                assertEquals("string2", parser.text());
                assertEquals(XContentParser.Token.END_ARRAY, parser.nextToken());
                assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
                assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
                assertNull(parser.nextToken());
            }

        }
    }

    public void testEmbeddedObject() throws IOException {
        // Need to test this separately as XContentType.JSON never produces VALUE_EMBEDDED_OBJECT
        XContentBuilder builder = XContentBuilder.builder(XContentType.CBOR.xContent());
        builder.startObject().startObject("root");
        CompressedXContent embedded = new CompressedXContent("{\"field\":\"value\"}");
        builder.field("bytes", embedded.compressed());
        builder.endObject().endObject();
        BytesReference bytes = BytesReference.bytes(builder);

        BytesReference inner;
        try (
            XContentParser parser = decorateParser(
                XContentType.CBOR.xContent().createParser(XContentParserConfiguration.EMPTY, bytes.streamInput())
            )
        ) {

            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
            inner = XContentHelper.childBytes(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
            assertNull(parser.nextToken());
        }

        try (
            XContentParser parser = decorateParser(
                XContentType.CBOR.xContent().createParser(XContentParserConfiguration.EMPTY, inner.streamInput())
            )
        ) {

            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
            assertEquals("bytes", parser.currentName());
            assertEquals(XContentParser.Token.VALUE_EMBEDDED_OBJECT, parser.nextToken());
            assertEquals(embedded, new CompressedXContent(parser.binaryValue()));
            assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
            assertNull(parser.nextToken());

        }
    }

    public void testEmptyChildBytes() throws IOException {

        String inputJson = "{ \"mappings\" : {} }";
        try (
            XContentParser parser = decorateParser(XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, inputJson))
        ) {

            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
            BytesReference bytes = XContentHelper.childBytes(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
            assertNull(parser.nextToken());

            assertEquals("{}", bytes.utf8ToString());

        }

    }

    public void testParseToType() throws IOException {
        String json = """
            { "a": "b", "c": "d"}
            """;
        Set<String> names = XContentHelper.parseToType(parser -> {
            Set<String> fields = new HashSet<>();
            XContentParser.Token token = parser.currentToken();
            if (token == null) {
                token = parser.nextToken();
            }
            if (token == XContentParser.Token.START_OBJECT) {
                fields.add(parser.nextFieldName());
            }
            for (token = parser.nextToken(); token != null; token = parser.nextToken()) {
                if (token == XContentParser.Token.FIELD_NAME) {
                    fields.add(parser.currentName());
                }
            }
            return fields;
        }, new BytesArray(json), XContentType.JSON, null).v2();

        assertThat(names, equalTo(Set.of("a", "c")));
    }

    public void testGetParserWithInvalidInput() throws IOException {
        assertThrows(
            "Should detect bad JSON",
            NotXContentException.class,
            () -> decorateParser(XContentHelper.createParser(XContentParserConfiguration.EMPTY, new BytesArray("not actually XContent")))
        );
        XContentParser parser = decorateParser(
            XContentHelper.createParser(XContentParserConfiguration.EMPTY, new BytesArray("not actually XContent"), XContentType.JSON)
        );
        assertNotNull("Should not detect bad JSON", parser); // This is more like assertNotThrows
        assertThrows("Should detect bad JSON at parse time", XContentParseException.class, parser::numberValue);
    }

    public void testXContentTypeOfSourceDetectsJsonAsUsual() {
        assertEquals(XContentType.JSON, XContentHelper.xContentTypeOfSource(new BytesArray("{\"a\":1}")));
    }

    public void testXContentTypeOfSourceDetectsMarkedYamlAsUsual() {
        assertEquals(XContentType.YAML, XContentHelper.xContentTypeOfSource(new BytesArray("---\na: 1\n")));
    }

    public void testXContentTypeOfSourceFallsBackToYamlWithoutMarker() {
        assertEquals(XContentType.YAML, XContentHelper.xContentTypeOfSource(new BytesArray("a: 1\nb:\n  - x\n")));
    }

    public void testXContentTypeOfSourceRejectsAPlainScalar() {
        // "a plain sentence" is a valid YAML scalar, not an object: must not be mistaken for a document.
        assertNull(XContentHelper.xContentTypeOfSource(new BytesArray("a plain sentence")));
    }

    public void testXContentTypeOfSourceRejectsASequence() {
        // A YAML sequence at the root is not an object either: _source is always an object.
        assertNull(XContentHelper.xContentTypeOfSource(new BytesArray("- a\n- b\n")));
    }

    public void testXContentTypeOfSourceRejectsGarbageBytes() {
        assertNull(XContentHelper.xContentTypeOfSource(new BytesArray(new byte[] { (byte) 0xff, (byte) 0xfe, 0x00, 0x01, 0x02 })));
    }

    public void testXContentTypeOfSourceRejectsEmptyBytes() {
        assertNull(XContentHelper.xContentTypeOfSource(new BytesArray(new byte[0])));
    }

    public void testXContentTypeOfSourceDetectsJsonPrecededByAComment() {
        // The sniff misses these, and a YAML parser reads the first one as a single key, so JSON has to be tried first.
        for (String source : List.of("/* note: x */ {\"a\":1}", "// note\n{\"a\":1}")) {
            BytesArray bytes = new BytesArray(source);
            XContentType type = XContentHelper.xContentTypeOfSource(bytes);
            assertEquals(source, XContentType.JSON, type);
            assertEquals(source, Map.of("a", 1), XContentHelper.convertToMap(bytes, true, type).v2());
        }
    }

    public void testXContentTypeOfSourceRejectsACommentFollowedByANonObject() {
        assertNull(XContentHelper.xContentTypeOfSource(new BytesArray("/* note */ [1, 2]")));
    }
}
