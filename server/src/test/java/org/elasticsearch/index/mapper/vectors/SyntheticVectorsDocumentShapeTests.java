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
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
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
              "obj": { "properties": { "vector7": %s } },
              "nst": { "type": "nested", "properties": { "name": { "type": "keyword" }, "vector7": %s, "vector8": %s } },
              "flat": { "subobjects": false, "properties": { "v": { "type": "keyword" }, "v.vector7": %s } }
            }
          }
        }
        """, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR);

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

    /** The vector is in the first nested document, which is the one written through the dotted key. */
    public void testVectorOfDottedKeyBeforeArray() throws IOException {
        assertVectorsRestored("""
            {"nst.vector7":[1.5,2.5,3.5],"nst":[{"name":"a"}]}""", """
            {"nst":[{"name":"a"},{"vector7":[1.5,2.5,3.5]}]}""", 2);
    }

    /** The object under the nested field's own key is a single object, not an array, when the missing document is added. */
    public void testMissingDocumentAddedNextToSingleObject() throws IOException {
        assertVectorsRestored("""
            {"nst":{"name":"a"},"nst.vector7":[1.5,2.5,3.5]}""", """
            {"nst":[{"name":"a"},{"vector7":[1.5,2.5,3.5]}]}""", 2);
    }

    /** One dotted key is one nested document, so two dotted keys are two. */
    public void testDottedKeysAreSeparateNestedDocuments() throws IOException {
        assertVectorsRestored("""
            {"nst.name":"x","nst.vector7":[1.5,2.5,3.5]}""", """
            {"nst.name":"x","nst":{"vector7":[1.5,2.5,3.5]}}""", 2);
    }

    public void testNestedDocumentsAcrossDottedKeysAndArrays() throws IOException {
        String source = """
            {"nst":[{"name":"a"},{"name":"c"}],"nst.name":"b","nst.vector7":[4.5,5.5,6.5]}""";
        // the document written through "nst.vector7" has nothing left in _source, so the other three are found and it is added
        assertVectorsRestored(source, """
            {"nst":[{"name":"a"},{"name":"c"},{"vector7":[4.5,5.5,6.5]}],"nst.name":"b"}""", 4);
    }

    /**
     * Several documents are written back into the array of a nested field that has a lot of objects. They all go in at once, the array
     * is not rebuilt for each of them.
     */
    public void testManyNestedObjectsWithSeveralMissingDocuments() throws IOException {
        int objects = between(100, 300);
        StringBuilder array = new StringBuilder();
        for (int i = 0; i < objects; i++) {
            array.append(i == 0 ? "" : ",").append("{\"name\":\"n").append(i).append("\"}");
        }
        String source = "{\"nst\":[" + array + "],\"nst.vector7\":[1.5,2.5,3.5],\"nst.vector8\":[4.5,5.5,6.5]}";
        String expected = "{\"nst\":[" + array + ",{\"vector7\":[1.5,2.5,3.5]},{\"vector8\":[4.5,5.5,6.5]}]}";
        assertVectorsRestored(source, expected, objects + 2);
    }

    /**
     * Two vector only documents, one of them written through a dotted key: nothing in {@code _source} says which of the three nested
     * documents is the one that is gone, so it cannot be restored and must not be guessed.
     */
    public void testAmbiguousMissingNestedDocumentFails() throws IOException {
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> assertVectorsRestored("""
            {"nst.vector7":[1.5,2.5,3.5],"nst":[{"vector7":[4.5,5.5,6.5]}]}""", "{}", 2));
        assertTrue(e.getMessage(), e.getMessage().contains("not possible to tell which objects are missing"));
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
        Settings settings = Settings.builder().put(IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.getKey(), true).build();
        MapperService mapperService = createMapperService(settings, MAPPING);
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
