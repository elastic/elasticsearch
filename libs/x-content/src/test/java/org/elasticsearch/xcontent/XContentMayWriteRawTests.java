/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.xcontent;

import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

/**
 * {@link XContentBuilder#mayWriteRawValue(XContentType)} tells a caller whether {@link XContentBuilder#rawValue} copies a value's bytes
 * as they are or parses them and writes them again token by token, so that a caller which has to bound the work of one call can tell
 * the two apart.
 */
public class XContentMayWriteRawTests extends ESTestCase {

    private static final List<XContentType> TYPES = List.of(XContentType.JSON, XContentType.SMILE, XContentType.CBOR, XContentType.YAML);

    /** Has whitespace that a token by token copy drops, so the output shows which of the two ways the value was written. */
    private static final String SPACED_JSON = "{ \"a\" :  [ 1,  2 ] }";

    public void testOnlyCompactJsonOfTheSameTypeIsCopiedRaw() throws IOException {
        for (XContentType outputType : TYPES) {
            try (XContentBuilder builder = XContentBuilder.builder(outputType.xContent())) {
                builder.startObject();
                for (XContentType sourceType : TYPES) {
                    boolean expected = outputType == XContentType.JSON && sourceType == XContentType.JSON;
                    assertThat(outputType + " output, " + sourceType + " source", builder.mayWriteRawValue(sourceType), is(expected));
                }
                builder.endObject();
            }
        }
    }

    public void testPrettyPrintingIsNotCopiedRaw() throws IOException {
        try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON.xContent()).prettyPrint()) {
            builder.startObject();
            assertThat(builder.mayWriteRawValue(XContentType.JSON), is(false));
            builder.endObject();
        }
    }

    public void testAFilterIsNotCopiedRaw() throws IOException {
        try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON, Set.of("values"), Set.of())) {
            builder.startObject();
            assertThat(builder.mayWriteRawValue(XContentType.JSON), is(false));
            builder.endObject();
        }
    }

    public void testTrueMeansTheBytesAreCopiedAsTheyAre() throws IOException {
        try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON.xContent())) {
            assertThat(builder.mayWriteRawValue(XContentType.JSON), is(true));
            builder.startArray();
            builder.rawValue(new ByteArrayInputStream(SPACED_JSON.getBytes(StandardCharsets.UTF_8)), XContentType.JSON);
            builder.endArray();
            assertThat(utf8(builder), equalTo("[" + SPACED_JSON + "]"));
        }
    }

    public void testFalseMeansTheValueIsWrittenAgainTokenByToken() throws IOException {
        try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON, Set.of("*"), Set.of())) {
            assertThat(builder.mayWriteRawValue(XContentType.JSON), is(false));
            builder.startArray();
            builder.rawValue(new ByteArrayInputStream(SPACED_JSON.getBytes(StandardCharsets.UTF_8)), XContentType.JSON);
            builder.endArray();
            assertThat(utf8(builder), equalTo("[{\"a\":[1,2]}]"));
        }
    }

    private static String utf8(XContentBuilder builder) throws IOException {
        builder.flush();
        return ((ByteArrayOutputStream) builder.getOutputStream()).toString(StandardCharsets.UTF_8);
    }
}
