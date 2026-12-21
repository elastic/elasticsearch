/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.vectors;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * With {@code index.mapping.exclude_source_vectors} the vectors are removed from the stored {@code _source} and put back when it is
 * read. These tests index documents whose shape does not follow the mapping's object hierarchy one to one (dotted keys, {@code null}
 * array elements, {@code subobjects: false}) and check that the vectors go back to where they came from.
 *
 * <p>The patched {@code _source} can differ from the original one in key order, and where a nested object had no object of its own in
 * {@code _source} (it was written through a dotted key and nothing but its vectors was left) it becomes a regular object. It must
 * index to the same Lucene documents, which {@link #assertVectorsRestored} checks as well.
 */
public class SyntheticVectorsDocumentShapeTests extends MapperServiceTestCase {

    private static final String VECTOR = "{\"type\":\"dense_vector\",\"element_type\":\"float\",\"dims\":3,\"index\":true,"
        + "\"similarity\":\"l2_norm\"}";

    private static final String MAPPING = Strings.format("""
        {
          "_doc": {
            "properties": {
              "vector7": %s,
              "obj": {
                "properties": {
                  "vector7": %s,
                  "nst": {
                    "type": "nested",
                    "properties": { "name": { "type": "keyword" }, "vector7": %s }
                  }
                }
              },
              "nst": {
                "type": "nested",
                "properties": {
                  "name": { "type": "keyword" },
                  "vector7": %s,
                  "vector8": %s,
                  "obj": { "properties": { "label": { "type": "keyword" }, "vector7": %s } },
                  "sub": {
                    "type": "nested",
                    "properties": { "secret1": { "type": "keyword" }, "vector7": %s }
                  }
                }
              },
              "flat": { "subobjects": false, "properties": { "v": { "type": "keyword" }, "v.vector7": %s } }
            }
          }
        }
        """, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR);

    /** {@link #MAPPING} where the {@code _source} leaves out {@code nst.secret}. */
    private static final String MAPPING_WITH_EXCLUDES = MAPPING.replace(
        "\"_doc\": {",
        "\"_doc\": { \"_source\": { \"excludes\": [\"nst.secret\"] },"
    ).replace("\"name\": { \"type\": \"keyword\" }", "\"name\": { \"type\": \"keyword\" }, \"secret\": { \"type\": \"keyword\" }");

    /**
     * {@link #MAPPING} where the {@code _source} leaves out fields with a wildcard. A wildcard filters the stored {@code _source} through
     * its map, which does not keep the order of the keys.
     */
    private static final String MAPPING_WITH_WILDCARD_EXCLUDES = MAPPING.replace(
        "\"_doc\": {",
        "\"_doc\": { \"_source\": { \"excludes\": [\"unused*\", \"nst.sub.secret*\"] },"
    );

    /** A dotted key into a nested field is a nested document that has nothing left in {@code _source} once the vector is removed. */
    public void testDottedPathIntoNested() throws IOException {
        assertVectorsRestored("""
            {"nst.vector7":[1.5,2.5,3.5]}""", """
            {"nst":{"vector7":[1.5,2.5,3.5]}}""", 1);
    }

    public void testObjectArrayWithNullElement() throws IOException {
        assertVectorsRestored("""
            {"obj":[null,{"vector7":[1.5,2.5,3.5]}]}""", """
            {"obj":[null,{"vector7":[1.5,2.5,3.5]}]}""", 0);
    }

    /** The dotted key and the array element are two nested documents, the vector is in the second one. */
    public void testDottedAndArrayNested() throws IOException {
        String source = """
            {"nst.name":"x","nst":[{"vector7":[1.5,2.5,3.5]}]}""";
        assertVectorsRestored(source, source, 2);
    }

    public void testSubobjectsFalseLeafSharingPrefix() throws IOException {
        String source = """
            {"flat":{"v":"k","v.vector7":[1.5,2.5,3.5]}}""";
        assertVectorsRestored(source, source, 0);
    }

    /** When nothing of the nested field is left in the filtered {@code _source}, every document with a vector is a missing one. */
    public void testFilteredSourceWithNothingLeftOfNestedField() throws IOException {
        assertVectorsRestored(MAPPING_WITH_EXCLUDES, """
            {"nst.vector7":[1.5,2.5,3.5]}""", """
            {"nst":{"vector7":[1.5,2.5,3.5]}}""", 1);
    }

    /** Every document with vectors is a missing one when there is nothing left of the nested field, and each is restored on its own. */
    public void testSeveralDocumentsWithNothingLeftOfNestedField() throws IOException {
        assertVectorsRestored("""
            {"nst.vector7":[1.5,2.5,3.5],"nst.vector8":[4.5,5.5,6.5]}""", """
            {"nst":[{"vector7":[1.5,2.5,3.5]},{"vector8":[4.5,5.5,6.5]}]}""", 2);
    }

    /**
     * A document that is only vectors and was written through a dotted key leaves nothing in {@code _source}. When there are other
     * objects it cannot be told which of the nested documents it is, so the vectors are not guessed into one of them.
     */
    public void testMissingDocumentNextToOtherObjectsFails() {
        for (String source : List.of("""
            {"nst.vector7":[1.5,2.5,3.5],"nst":[{"name":"a"}]}""", """
            {"nst.name":"x","nst.vector7":[1.5,2.5,3.5]}""", """
            {"nst.vector7":[1.5,2.5,3.5],"nst":[{"vector7":[4.5,5.5,6.5]}]}""")) {
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> assertVectorsRestored(source, "{}", 2));
            assertTrue(e.getMessage(), e.getMessage().contains("not possible to tell which objects are missing"));
        }
    }

    /**
     * With {@code _source.excludes} a nested document can disappear from the stored {@code _source} without having any vector: here the
     * one written through {@code "nst.secret"}. That looks the same as when it is the document with the vector that is gone, so the
     * vector must not be put into the object that is left.
     */
    public void testExcludedNestedDocumentIsNotGuessed() {
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> assertVectorsRestored(MAPPING_WITH_EXCLUDES, """
            {"nst.secret":"x","nst":[{"name":"a","vector7":[1.5,2.5,3.5]}]}""", "{}", 2));
        assertTrue(e.getMessage(), e.getMessage().contains("not possible to tell which objects are missing"));
    }

    /** The document of a dotted key keeps no object of its own in {@code _source}, which used to fail with a null pointer. */
    public void testVectorInObjectOfDottedKeyFailsClearly() {
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> {
            String source = """
                {"nst.obj":{"label":"a","vector7":[1.5,2.5,3.5]}}""";
            assertVectorsRestored(source, source, 1);
        });
        assertTrue(e.getMessage(), e.getMessage().contains("dotted key"));
    }

    /** The sources where {@code obj.nst} and {@code obj} are two keys for the same nested field, with a vector in either of them. */
    private static final List<String> MIXED_KEYS_SOURCES = List.of("""
        {"obj.nst":[{"name":"a","vector7":[1.5,2.5,3.5]}],"obj":{"nst":[{"name":"b"}]}}""", """
        {"obj.nst":[{"name":"a"}],"obj":{"nst":[{"name":"b","vector7":[1.5,2.5,3.5]}]}}""", """
        {"obj":{"nst":[{"name":"a","vector7":[1.5,2.5,3.5]}]},"obj.nst":[{"name":"b"}]}""", """
        {"obj":{"nst":[{"name":"a"}]},"obj.nst":[{"name":"b","vector7":[1.5,2.5,3.5]}]}""", """
        {"obj.nst":[{"name":"a","vector7":[1.5,2.5,3.5]}],"obj":{"nst":[{"name":"b","vector7":[4.5,5.5,6.5]}]}}""");

    /**
     * The nested documents are in the order of the keys. Looking the field up by its key returns the objects under the shorter key
     * first, which is not that order when the longer one is first.
     */
    public void testNestedFieldReachedByDottedKeyAndByObject() throws IOException {
        for (String source : MIXED_KEYS_SOURCES) {
            assertVectorsRestored(source, source, 2);
        }
        String several = """
            {"obj.nst":[{"name":"a","vector7":[1.5,2.5,3.5]},{"name":"b"}],"obj":{"nst":[{"name":"c","vector7":[4.5,5.5,6.5]}]}}""";
        assertVectorsRestored(several, several, 3);
    }

    public void testFilteredSourceDoesNotKeepOrderOfMixedKeys() {
        for (String source : MIXED_KEYS_SOURCES) {
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> assertVectorsRestored(MAPPING_WITH_WILDCARD_EXCLUDES, source, source, 2)
            );
            assertTrue(e.getMessage(), e.getMessage().contains("order"));
        }
    }

    public void testFilteredSourceWithPlainExcludeKeepsOrderOfMixedKeys() throws IOException {
        for (String source : MIXED_KEYS_SOURCES) {
            assertVectorsRestored(MAPPING_WITH_EXCLUDES, source, source, 2);
        }
    }

    public void testFilteredSourceDoesNotKeepOrderOfKeys() {
        String source = """
            {"nst.obj":{"label":"a"},"nst":[{"name":"b","vector7":[1.5,2.5,3.5]}]}""";
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> assertVectorsRestored(MAPPING_WITH_WILDCARD_EXCLUDES, source, source, 2)
        );
        assertTrue(e.getMessage(), e.getMessage().contains("order"));
    }

    /** An exclude without a wildcard filters the bytes of the source, which keeps the order of its keys. */
    public void testFilteredSourceWithPlainExcludeKeepsOrderOfKeys() throws IOException {
        String source = """
            {"nst.obj":{"label":"a"},"nst":[{"name":"b","vector7":[1.5,2.5,3.5]}]}""";
        assertVectorsRestored(MAPPING_WITH_EXCLUDES, source, source, 2);
    }

    public void testFilteredSourceWhenOrderDoesNotMatter() throws IOException {
        String source = """
            {"nst":[{"name":"a","vector7":[1.5,2.5,3.5]},{"name":"b"}]}""";
        assertVectorsRestored(MAPPING_WITH_WILDCARD_EXCLUDES, source, source, 2);
    }

    public void testRegularShapesAreUnchanged() throws IOException {
        String source = """
            {"vector7":[1.5,2.5,3.5],"obj":{"vector7":[1.5,2.5,3.5]},\
            "nst":[{"name":"a","vector7":[1.5,2.5,3.5]},{"name":"b"}]}""";
        assertVectorsRestored(source, source, 2);
    }

    /**
     * Indexes {@code source}, reads it back as a search would with vectors included, and checks that it is {@code expected} and that
     * indexing it again makes {@code nestedDocs} nested documents, as the original did.
     */
    private void assertVectorsRestored(String source, String expected, int nestedDocs) throws IOException {
        assertVectorsRestored(MAPPING, source, expected, nestedDocs);
    }

    private void assertVectorsRestored(String mapping, String source, String expected, int nestedDocs) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.getKey(), true).build();
        // from a builder, not from a string: a string is merged into an empty mapping, which cannot add the excludes of _source
        MapperService mapperService;
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, mapping)) {
            parser.nextToken();
            mapperService = createMapperService(settings, XContentFactory.jsonBuilder().copyCurrentStructure(parser));
        }
        ParsedDocument parsedDoc = mapperService.documentMapper().parse(new SourceToParse("0", new BytesArray(source), XContentType.JSON));
        assertEquals(nestedDocs + 1, parsedDoc.docs().size());
        Map<String, Object> actual;
        try (var directory = newDirectory()) {
            IndexWriterConfig config = newIndexWriterConfig(random(), new StandardAnalyzer());
            try (var iw = new RandomIndexWriter(random(), directory, config)) {
                parsedDoc.updateSeqID(0, 1);
                parsedDoc.version().setLongValue(0);
                iw.addDocuments(parsedDoc.docs());
            }
            try (var indexReader = wrapInMockESDirectoryReader(DirectoryReader.open(directory))) {
                var provider = SourceProvider.fromLookup(
                    mapperService.mappingLookup(),
                    null,
                    mapperService.getMapperMetrics().sourceFieldMetrics(),
                    null
                );
                var searchSource = provider.getSource(indexReader.leaves().get(0), parsedDoc.docs().size() - 1);
                actual = XContentHelper.convertToMap(searchSource.internalSourceRef(), true, XContentType.JSON).v2();
                assertEquals(toMap(expected), actual);
                ParsedDocument reindexed = mapperService.documentMapper()
                    .parse(new SourceToParse("0", searchSource.internalSourceRef(), XContentType.JSON));
                assertEquals(parsedDoc.docs().size(), reindexed.docs().size());
            }
        }
    }

    private static Map<String, Object> toMap(String json) {
        return XContentHelper.convertToMap(new BytesArray(json), true, XContentType.JSON).v2();
    }
}
