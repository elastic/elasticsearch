/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.ingest;

import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The documents of a bulk request that share a structure share the {@link String} instances of their keys once they are
 * {@link IngestDocument}s, so that a large bulk does not hold a separate copy of every key for every document.
 * <p>
 * This test builds each {@link IngestDocument} the way {@code IngestService} does, from {@link IndexRequest#sourceAsMap()}, and relies on
 * the parsers of x-content handing out the same instance for a name that they have read before, which
 * {@code FieldNameCanonicalizationTests} in x-content tests by itself. It is kept apart from that test so that a change in either place
 * shows up as a failure there, and the two are not mistaken for each other.
 * <p>
 * Like that test, it compares the instances of two documents with each other and never with an interned string. The guarantee is
 * "usually", not "always": the table that the parsers share is emptied when merging a parser's table would take it past a limit (6,000
 * names), and parsers that run at the same time can fail to share what they learn. The documents here are parsed one after the other, on
 * one thread, so the second does not apply. The first can: if the table is just under the limit when a test starts, merging the names of
 * its first parse empties the table instead, and the next parse then makes new strings. Interning would hide that and not interning does
 * not, so the first document of each test is a warm-up that is not compared. After it, the table either has the names or is empty, and
 * the parses that are compared cannot overflow it themselves.
 */
public class IngestDocumentKeySharingTests extends ESTestCase {

    // YAML is not here because its parser does not share the strings of names at all, see FieldNameCanonicalizationTests in x-content.
    private static final List<XContentType> TYPES = List.of(XContentType.JSON, XContentType.SMILE, XContentType.CBOR);

    /**
     * Names are made at run time, so that no earlier test has put them in the table of a parser. The lengths cover the shapes that Jackson
     * stores differently, one, two and three 32 bit quads and longer names.
     */
    private static List<String> randomFieldNames() {
        List<String> names = new ArrayList<>();
        for (int length : new int[] { 3, 7, 11, 12, 13, 40 }) {
            names.add(randomAlphaOfLength(length));
        }
        return names;
    }

    /** The same structure each time, as in the documents of one bulk request, with values that are different. */
    private static Map<String, Object> source(List<String> names) {
        Map<String, Object> source = new LinkedHashMap<>();
        for (String name : names) {
            source.put(name, randomInt());
        }
        Map<String, Object> nested = new LinkedHashMap<>();
        for (String name : names) {
            nested.put(name, randomAlphaOfLength(5));
        }
        source.put("nested", nested);
        List<Object> objects = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            Map<String, Object> element = new LinkedHashMap<>();
            for (String name : names) {
                element.put(name, randomBoolean());
            }
            objects.add(element);
        }
        source.put("objects", objects);
        return source;
    }

    private static BytesReference serialize(XContentType type, Map<String, Object> source) throws IOException {
        try (XContentBuilder builder = XContentFactory.contentBuilder(type)) {
            builder.map(source);
            return BytesReference.bytes(builder);
        }
    }

    /** Built as {@code IngestService#newIngestDocument} does it. */
    private static IngestDocument ingestDocument(IndexRequest request) {
        return new IngestDocument(
            request.index(),
            request.id(),
            request.version(),
            request.routing(),
            request.versionType(),
            request.sourceAsMap()
        );
    }

    /** Every key of a document, with where it is, so that the keys of two documents can be matched up whatever order a map iterates in. */
    private static Map<String, String> keysByPath(Map<String, Object> source) {
        Map<String, String> keys = new LinkedHashMap<>();
        collectKeys("", source, keys);
        return keys;
    }

    @SuppressWarnings("unchecked")
    private static void collectKeys(String path, Object value, Map<String, String> keys) {
        if (value instanceof Map<?, ?> map) {
            for (Map.Entry<String, Object> entry : ((Map<String, Object>) map).entrySet()) {
                String childPath = path + "/" + entry.getKey();
                // the instance that the document holds, not the equal string that was used to build the path
                keys.put(childPath, entry.getKey());
                collectKeys(childPath, entry.getValue(), keys);
            }
        } else if (value instanceof List<?> list) {
            for (int i = 0; i < list.size(); i++) {
                collectKeys(path + "[" + i + "]", list.get(i), keys);
            }
        }
    }

    private static void assertSameKeyInstances(String description, Map<String, Object> first, Map<String, Object> second) {
        Map<String, String> firstKeys = keysByPath(first);
        Map<String, String> secondKeys = keysByPath(second);
        assertThat(description, secondKeys.keySet(), equalTo(firstKeys.keySet()));
        for (Map.Entry<String, String> entry : firstKeys.entrySet()) {
            assertThat(description + " key at " + entry.getKey(), secondKeys.get(entry.getKey()), sameInstance(entry.getValue()));
        }
    }

    /** Documents of a bulk request, as the REST layer parses it, share the keys that they have in common. */
    public void testDocumentsOfABulkRequestShareKeys() throws IOException {
        List<String> names = randomFieldNames();
        int documents = between(3, 10);
        StringBuilder bulk = new StringBuilder();
        for (int i = 0; i < documents; i++) {
            bulk.append("{\"index\":{\"_index\":\"index\"}}\n");
            bulk.append(serialize(XContentType.JSON, source(names)).utf8ToString()).append('\n');
        }
        byte[] bytes = bulk.toString().getBytes(StandardCharsets.UTF_8);

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(bytes, 0, bytes.length, null, XContentType.JSON);

        List<IngestDocument> ingestDocuments = new ArrayList<>();
        for (DocWriteRequest<?> request : bulkRequest.requests()) {
            ingestDocuments.add(ingestDocument((IndexRequest) request));
        }
        assertThat(ingestDocuments.size(), equalTo(documents));

        // The first document is the warm-up and is not compared, see the class comment. At least two are left, as there are three or more.
        Map<String, Object> first = ingestDocuments.get(1).getSource();
        for (int i = 2; i < documents; i++) {
            assertSameKeyInstances("document " + i, first, ingestDocuments.get(i).getSource());
        }
    }

    /** The same for every format that a request can have its source in, one request at a time. */
    public void testDocumentsOfEachFormatShareKeys() throws IOException {
        for (XContentType type : TYPES) {
            List<String> names = randomFieldNames();
            // the warm-up, see the class comment
            ingestDocument(new IndexRequest("index").source(serialize(type, source(names)), type));
            IngestDocument first = ingestDocument(new IndexRequest("index").source(serialize(type, source(names)), type));
            IngestDocument second = ingestDocument(new IndexRequest("index").source(serialize(type, source(names)), type));
            assertSameKeyInstances(type.toString(), first.getSource(), second.getSource());
        }
    }
}
