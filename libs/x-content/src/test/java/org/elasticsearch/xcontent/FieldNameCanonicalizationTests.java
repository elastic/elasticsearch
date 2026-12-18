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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Parsers hand out the same {@link String} instance for a field name each time they read it, across separately parsed documents. Ingest
 * relies on this so that the documents of a bulk request that share a structure share their keys, instead of each document holding its
 * own copy of every key.
 * <p>
 * The sharing comes from the symbol table that Jackson keeps for each factory (<code>JsonFactory.Feature#CANONICALIZE_FIELD_NAMES</code>):
 * a parser reads names into a private table that starts as a copy of the factory's, and merges what it learned back into the factory's
 * table when it is closed. That is why the first parser is closed before the second is created here. It is not related to
 * <code>JsonFactory.Feature#INTERN_FIELD_NAMES</code>, which only additionally puts each new name in the string table of the JVM. These
 * tests compare the instances that two parsers return with each other, not with pre-interned strings, and so the behavior here holds
 * regardless of whether names are interned in the jvm.
 * <p>
 * The guarantee is not absolute: the factory's table is emptied when merging a parser's table would take it past a limit (6,000 names), and
 * parsers that run at the same time can fail to merge their names. These tests parse sequentially on one thread, so the second does not
 * apply. The first can: if the table is just under the limit when a test starts, merging the names of its first parse empties the table
 * instead, and the second parse then makes new strings. Interning would hide that, since it hands back the same instance after the table
 * is emptied, and not interning does not. So each test that compares separate parses parses a warm-up document first, after which the
 * compared parses cannot add enough names to empty the table, whatever state the table was in.
 */
public class FieldNameCanonicalizationTests extends ESTestCase {

    /**
     * YAML is left out on purpose: its parser has no symbol table, so it returns a new string for every name it reads, even a repeat
     * within one document. That is how it is today and not necessarily something that is _wanted_, so it's just not pinned here either way.
     */
    private static final List<XContentType> TYPES = List.of(XContentType.JSON, XContentType.SMILE, XContentType.CBOR);

    /**
     * Names are randomly made at run time so that no other test or code is likely to have put them in a symbol table already. The lengths
     * cover the shapes that Jackson stores differently, names of up to 4, 8 and 12 bytes (one, two and three 32 bit quads) and longer ones.
     */
    private static List<String> randomFieldNames() {
        List<String> names = new ArrayList<>();
        for (int length : new int[] { 3, 7, 11, 12, 13, 40 }) {
            names.add(randomAlphaOfLength(length));
        }
        return names;
    }

    private static byte[] document(XContentType type, List<String> names) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (XContentBuilder builder = new XContentBuilder(type.xContent(), bytes)) {
            builder.startObject();
            for (String name : names) {
                builder.field(name, randomInt());
            }
            // The same structure one level down, as in the nested objects of a typical document.
            builder.startObject("nested");
            for (String name : names) {
                builder.field(name, randomAlphaOfLength(5));
            }
            builder.endObject();
            builder.endObject();
        }
        return bytes.toByteArray();
    }

    private interface ParserFactory {
        XContentParser create(XContentType type, byte[] document) throws IOException;
    }

    private static final ParserFactory FROM_BYTES = (type, document) -> type.xContent()
        .createParser(XContentParserConfiguration.EMPTY, document);

    private static final ParserFactory FROM_STREAM = (type, document) -> type.xContent()
        .createParser(XContentParserConfiguration.EMPTY, new ByteArrayInputStream(document));

    /** The keys of a document in the order that they were written, nested keys included, as the map that ingest makes of it. */
    @SuppressWarnings("unchecked")
    private static List<String> keys(ParserFactory parserFactory, XContentType type, byte[] document) throws IOException {
        // try-with-resources, the close is what gives the names that the parser found to the factory
        try (XContentParser parser = parserFactory.create(type, document)) {
            Map<String, Object> map = parser.mapOrdered();
            List<String> keys = new ArrayList<>(map.keySet());
            keys.addAll(((Map<String, Object>) map.get("nested")).keySet());
            return keys;
        }
    }

    /**
     * Parses a document with the names that the test is about to compare, and throws the result away.
     * <p>
     * Either the table already had the names, or merging them would have taken it past its limit and emptied it, and then the names that
     * this parse found are gone again. In both cases the parses that follow start from a table in which they can't overflow it themselves:
     * they either find the names, or learn them into a table that is empty, well under the limit.
     */
    private static void warmUp(XContentType type, List<String> names) throws IOException {
        keys(FROM_BYTES, type, document(type, names));
    }

    private void assertKeysAreShared(ParserFactory parserFactory) throws IOException {
        for (XContentType type : TYPES) {
            List<String> names = randomFieldNames();
            warmUp(type, names);

            List<String> first = keys(parserFactory, type, document(type, names));
            List<String> second = keys(parserFactory, type, document(type, names));

            // every name twice, plus "nested"
            assertThat(type.toString(), first.size(), equalTo(2 * names.size() + 1));
            assertThat(type.toString(), second, equalTo(first));
            for (int i = 0; i < first.size(); i++) {
                assertThat(type + " key " + first.get(i), second.get(i), sameInstance(first.get(i)));
            }
        }
    }

    public void testKeysOfSeparateDocumentsAreSharedWhenParsingBytes() throws IOException {
        assertKeysAreShared(FROM_BYTES);
    }

    public void testKeysOfSeparateDocumentsAreSharedWhenParsingStream() throws IOException {
        assertKeysAreShared(FROM_STREAM);
    }

    /** The bytes path and the stream path of a factory use the same symbol table, so a document read one way shares with the other. */
    public void testKeysAreSharedBetweenBytesAndStream() throws IOException {
        for (XContentType type : TYPES) {
            List<String> names = randomFieldNames();
            warmUp(type, names);

            List<String> fromBytes = keys(FROM_BYTES, type, document(type, names));
            List<String> fromStream = keys(FROM_STREAM, type, document(type, names));

            for (int i = 0; i < fromBytes.size(); i++) {
                assertThat(type + " key " + fromBytes.get(i), fromStream.get(i), sameInstance(fromBytes.get(i)));
            }
        }
    }

    /**
     * A name that occurs at two levels of one document is a single instance. This is the table of the one parser, not the table of the
     * factory, so it does not need a warm-up.
     * <p>
     * For SMILE this check does not depend on the symbol table: the format has back-references for names that repeat within a document, so
     * it passes even with canonicalization disabled. It still guards JSON and CBOR.
     */
    public void testRepeatedKeysWithinOneDocumentAreShared() throws IOException {
        for (XContentType type : TYPES) {
            List<String> names = randomFieldNames();
            List<String> keys = keys(FROM_BYTES, type, document(type, names));
            // the top level names, then "nested", then the names inside "nested", which are the same names again
            int n = names.size();
            for (int i = 0; i < n; i++) {
                assertThat(type + " key " + keys.get(i), keys.get(n + 1 + i), sameInstance(keys.get(i)));
            }
        }
    }
}
