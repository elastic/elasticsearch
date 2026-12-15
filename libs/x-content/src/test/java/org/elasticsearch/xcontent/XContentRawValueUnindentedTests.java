/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.xcontent;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class XContentRawValueUnindentedTests extends ESTestCase {

    private static final String VALUE = "{\"a\":1,\"b\":[1,2,{\"c\":\"x\"}],\"d\":{\"e\":null}}";
    private static final Map<String, Object> PARSED_VALUE;
    static {
        try {
            PARSED_VALUE = parse(VALUE);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private enum Mode {
        /** {@link XContentBuilder#rawValue} */
        RAW,
        /** {@link XContentBuilder#rawValueUnindented} */
        UNINDENTED,
        /** A token by token copy, which is what the others do when they cannot copy the bytes. */
        COPY
    }

    private static void write(XContentBuilder builder, Mode mode, String value, XContentType valueType) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        switch (mode) {
            case RAW -> builder.rawValue(new ByteArrayInputStream(bytes), valueType);
            case UNINDENTED -> builder.rawValueUnindented(new ByteArrayInputStream(bytes), valueType);
            case COPY -> {
                try (XContentParser parser = valueType.xContent().createParser(XContentParserConfiguration.EMPTY, bytes)) {
                    parser.nextToken();
                    builder.copyCurrentStructure(parser);
                }
            }
            default -> throw new AssertionError(mode);
        }
    }

    /** A document with the value in the rows of an array, in an object field, in a nested object and in a second array. */
    private static byte[] document(XContentBuilder builder, Mode mode) throws IOException {
        builder.startObject();
        builder.startArray("columns").value("c").endArray();
        builder.startArray("values");
        for (int row = 0; row < 3; row++) {
            builder.startArray();
            builder.value("r" + row);
            write(builder, mode, VALUE, XContentType.JSON);
            builder.value(row);
            builder.endArray();
        }
        builder.endArray();
        builder.field("doc");
        write(builder, mode, VALUE, XContentType.JSON);
        builder.startObject("nested");
        builder.field("inner");
        write(builder, mode, VALUE, XContentType.JSON);
        builder.field("n", 2);
        builder.endObject();
        builder.startArray("arr");
        write(builder, mode, VALUE, XContentType.JSON);
        write(builder, mode, VALUE, XContentType.JSON);
        builder.endArray();
        builder.field("last", "z");
        builder.endObject();
        builder.flush();
        return BytesReference.toBytes(BytesReference.bytes(builder));
    }

    private static byte[] render(XContentType outputType, boolean pretty, Mode mode) throws IOException {
        try (XContentBuilder builder = XContentBuilder.builder(outputType.xContent())) {
            if (pretty) {
                builder.prettyPrint();
            }
            return document(builder, mode);
        }
    }

    private static Map<String, Object> parse(String json) throws IOException {
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            return parser.map();
        }
    }

    private static Map<String, Object> parse(XContentType type, byte[] bytes) throws IOException {
        try (XContentParser parser = type.xContent().createParser(XContentParserConfiguration.EMPTY, bytes)) {
            return parser.map();
        }
    }

    /** The value is copied as it is under pretty printing, in every place a value can be, and the result is the same document. */
    public void testPrettyPrintedOutputIsTheSameDocumentAsTheCopy() throws IOException {
        byte[] unindented = render(XContentType.JSON, true, Mode.UNINDENTED);
        String json = new String(unindented, StandardCharsets.UTF_8);
        assertThat(json, containsString("\n"));
        assertThat(json, containsString(VALUE));
        assertThat(parse(XContentType.JSON, unindented), equalTo(parse(XContentType.JSON, render(XContentType.JSON, true, Mode.COPY))));
        Map<String, Object> parsed = parse(XContentType.JSON, unindented);
        assertThat(parsed.get("doc"), equalTo(PARSED_VALUE));
        assertThat(((Map<?, ?>) parsed.get("nested")).get("inner"), equalTo(PARSED_VALUE));
        assertThat(parsed.get("arr"), equalTo(List.of(PARSED_VALUE, PARSED_VALUE)));
        assertThat(parsed.get("last"), equalTo("z"));
    }

    /** What precedes and follows the value is laid out as without it: only the value is not indented. */
    public void testTheLayoutAroundTheValueIsThePrettyPrintersOwn() throws IOException {
        String unindented = new String(render(XContentType.JSON, true, Mode.UNINDENTED), StandardCharsets.UTF_8);
        String copied = new String(render(XContentType.JSON, true, Mode.COPY), StandardCharsets.UTF_8);
        String withoutValues = unindented.replace(VALUE, "V");
        // the copy, with each value reduced to one line, has the same lines as the unindented output
        String copiedWithOneLineValues = copied.replaceAll("(?s)\\{\\s*\"a\" : 1,.*?\"e\" : null\\s*\\}\\s*\\}", "V");
        assertThat(withoutValues, equalTo(copiedWithOneLineValues));
    }

    /** Without pretty printing there is nothing to add: the output is byte for byte that of rawValue. */
    public void testCompactOutputIsThatOfRawValue() throws IOException {
        assertThat(render(XContentType.JSON, false, Mode.UNINDENTED), equalTo(render(XContentType.JSON, false, Mode.RAW)));
    }

    /** CBOR, SMILE and YAML cannot hold raw JSON, so they copy token by token, like rawValue, pretty printed or not. */
    public void testOtherFormatsCopyTokenByToken() throws IOException {
        for (XContentType type : List.of(XContentType.CBOR, XContentType.SMILE, XContentType.YAML)) {
            for (boolean pretty : new boolean[] { false, true }) {
                byte[] unindented = render(type, pretty, Mode.UNINDENTED);
                assertThat(type + " pretty=" + pretty, unindented, equalTo(render(type, pretty, Mode.RAW)));
                assertThat(type + " pretty=" + pretty, parse(type, unindented).get("doc"), equalTo(PARSED_VALUE));
            }
        }
    }

    /** A value of another content type than the output cannot be copied either: it is converted, indented under pretty printing. */
    public void testAValueOfAnotherContentTypeIsConverted() throws IOException {
        byte[] smile;
        try (XContentBuilder value = XContentBuilder.builder(XContentType.SMILE.xContent())) {
            value.startObject().field("a", 1).startObject("b").field("c", "x").endObject().endObject();
            smile = BytesReference.toBytes(BytesReference.bytes(value));
        }
        try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON.xContent())) {
            builder.prettyPrint();
            builder.startObject().field("doc");
            builder.rawValueUnindented(new ByteArrayInputStream(smile), XContentType.SMILE);
            builder.endObject().flush();
            String json = BytesReference.bytes(builder).utf8ToString();
            assertThat(parse(json).get("doc"), equalTo(Map.of("a", 1, "b", Map.of("c", "x"))));
            // converted token by token, and so indented
            assertThat(json, not(containsString("{\"a\":1")));
        }
    }

    /** A filter has to see the tokens, so a filtered builder copies them, as rawValue does. */
    public void testAFilteredBuilderCopiesTokenByToken() throws IOException {
        for (boolean pretty : new boolean[] { false, true }) {
            byte[] expected;
            byte[] unindented;
            try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON, Set.of("doc.a", "doc.d.*"), Set.of())) {
                if (pretty) {
                    builder.prettyPrint();
                }
                builder.startObject().field("doc");
                write(builder, Mode.RAW, VALUE, XContentType.JSON);
                builder.endObject().flush();
                expected = BytesReference.toBytes(BytesReference.bytes(builder));
            }
            try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON, Set.of("doc.a", "doc.d.*"), Set.of())) {
                if (pretty) {
                    builder.prettyPrint();
                }
                builder.startObject().field("doc");
                write(builder, Mode.UNINDENTED, VALUE, XContentType.JSON);
                builder.endObject().flush();
                unindented = BytesReference.toBytes(BytesReference.bytes(builder));
            }
            assertThat("pretty=" + pretty, unindented, equalTo(expected));
            assertThat(parse(XContentType.JSON, unindented), equalTo(parse("{\"doc\":{\"a\":1,\"d\":{\"e\":null}}}")));
        }
    }
}
