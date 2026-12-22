/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.indices;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;

import static org.hamcrest.Matchers.containsString;

public class TermsLookupTests extends ESTestCase {
    public void testTermsLookup() {
        String index = randomAlphaOfLengthBetween(1, 10);
        String id = randomAlphaOfLengthBetween(1, 10);
        String path = randomAlphaOfLengthBetween(1, 10);
        String routing = randomAlphaOfLengthBetween(1, 10);
        TermsLookup termsLookup = new TermsLookup(index, id, path);
        termsLookup.routing(routing);
        assertEquals(index, termsLookup.index());
        assertEquals(id, termsLookup.id());
        assertEquals(path, termsLookup.path());
        assertEquals(routing, termsLookup.routing());
    }

    public void testIllegalArguments() {
        String id = randomAlphaOfLength(5);
        String path = randomAlphaOfLength(5);
        String index = randomAlphaOfLength(5);
        switch (randomIntBetween(0, 2)) {
            case 0 -> id = null;
            case 1 -> path = null;
            case 2 -> index = null;
            default -> fail("unknown case");
        }
        try {
            new TermsLookup(index, id, path);
        } catch (IllegalArgumentException e) {
            assertThat(e.getMessage(), containsString("[terms] query lookup element requires specifying"));
        }
    }

    public void testSerialization() throws IOException {
        TermsLookup termsLookup = randomTermsLookup();
        try (BytesStreamOutput output = new BytesStreamOutput()) {
            termsLookup.writeTo(output);
            try (StreamInput in = output.bytes().streamInput()) {
                TermsLookup deserializedLookup = new TermsLookup(in);
                assertEquals(deserializedLookup, termsLookup);
                assertEquals(deserializedLookup.hashCode(), termsLookup.hashCode());
                assertNotSame(deserializedLookup, termsLookup);
            }
        }
    }

    public void testXContentParsing() throws IOException {
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, """
            { "index" : "index", "id" : "id", "path" : "path", "routing" : "routing" }""")) {

            TermsLookup tl = TermsLookup.parseTermsLookup(parser);
            assertEquals("index", tl.index());
            assertEquals("id", tl.id());
            assertEquals("path", tl.path());
            assertEquals("routing", tl.routing());
        }
    }

    public void testQueryNameInMessages() throws IOException {
        // another query that reads its input from a document names itself in validation and parsing messages ...
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new TermsLookup("index", null, "path", "other"));
        assertEquals("[other] query lookup element requires specifying the id.", e.getMessage());
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, """
            { "index" : "index", "id" : "id", "path" : "path", "foo" : "bar" }""")) {
            XContentParseException pe = expectThrows(XContentParseException.class, () -> TermsLookup.parseTermsLookup(parser, "other"));
            assertThat(pe.getMessage(), containsString("[other_lookup] unknown field [foo]"));
        }
        // ... while the terms query keeps its messages
        e = expectThrows(IllegalArgumentException.class, () -> new TermsLookup("index", null, "path"));
        assertEquals("[terms] query lookup element requires specifying the id.", e.getMessage());
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, """
            { "index" : "index", "id" : "id", "path" : "path", "foo" : "bar" }""")) {
            XContentParseException pe = expectThrows(XContentParseException.class, () -> TermsLookup.parseTermsLookup(parser));
            assertThat(pe.getMessage(), containsString("[terms_lookup] unknown field [foo]"));
        }
        // the query name is not part of the lookup
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, """
            { "index" : "index", "id" : "id", "path" : "path" }""")) {
            assertEquals(new TermsLookup("index", "id", "path"), TermsLookup.parseTermsLookup(parser, "other"));
        }
    }

    public static TermsLookup randomTermsLookup() {
        return new TermsLookup(randomAlphaOfLength(10), randomAlphaOfLength(10), randomAlphaOfLength(10).replace('.', '_')).routing(
            randomBoolean() ? randomAlphaOfLength(10) : null
        );
    }

}
