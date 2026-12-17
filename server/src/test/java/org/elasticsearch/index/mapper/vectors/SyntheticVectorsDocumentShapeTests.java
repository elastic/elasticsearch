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
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.LinkedHashMap;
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

    /** The parser reads {@code "nst."} as {@code "nst"}: with a {@code null} value it is not a nested document. */
    public void testTrailingDotKeyWithNullValueIsNotANestedDocument() throws IOException {
        String source = """
            {"nst.":null,"nst":[{"name":"a","vector7":[1.5,2.5,3.5]}]}""";
        assertVectorsRestored(source, source, 1);
    }

    /** ... and with an object value it is one, the same as any other object under {@code "nst"}. */
    public void testTrailingDotKeyWithObjectValueIsANestedDocument() throws IOException {
        String source = """
            {"nst.":{"name":"b"},"nst":[{"vector7":[1.5,2.5,3.5]}]}""";
        assertVectorsRestored(source, source, 2);
    }

    /** When nothing of the nested field is left in the filtered {@code _source}, every document with a vector is a missing one. */
    public void testFilteredSourceWithNothingLeftOfNestedField() throws IOException {
        assertVectorsRestored(MAPPING_WITH_EXCLUDES, """
            {"nst.vector7":[1.5,2.5,3.5]}""", """
            {"nst":{"vector7":[1.5,2.5,3.5]}}""", 1);
    }

    /** A key that is only a dot away from the field is not one of its nested documents, and does not change which one is which. */
    public void testTrailingDotKeyDoesNotCountAmongNestedDocuments() throws IOException {
        String source = """
            {"nst.":null,"nst.name":"x","nst":[{"vector7":[1.5,2.5,3.5]}]}""";
        assertVectorsRestored(source, source, 2);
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

    /**
     * The same nested field reached by a dotted key and through an object. The nested documents are made in the order of the keys, and
     * the lookup under the key of the field finds the ones of the shorter key first, which is not that order.
     */
    public void testNestedFieldReachedByDottedKeyAndByObject() throws IOException {
        String source = """
            {"obj.nst":[{"name":"a","vector7":[1.5,2.5,3.5]}],"obj":{"nst":[{"name":"b"}]}}""";
        assertVectorsRestored(source, source, 2);
    }

    /** The object of a dotted key that is left in {@code _source} is where the vector goes: there is one nested document and no gap. */
    public void testVectorInObjectOfDottedKey() throws IOException {
        String source = """
            {"nst.obj":{"label":"a","vector7":[1.5,2.5,3.5]}}""";
        assertVectorsRestored(source, source, 1);
    }

    /** ... also when the object of the dotted key comes before the objects under the key of the nested field. */
    public void testVectorInObjectOfDottedKeyNextToOtherObjects() throws IOException {
        String source = """
            {"nst.obj":{"label":"a","vector7":[1.5,2.5,3.5]},"nst":[{"name":"b","vector7":[4.5,5.5,6.5]}]}""";
        assertVectorsRestored(source, source, 2);
    }

    /**
     * A vector that does not go through the object of a dotted key would be put in a map that is not part of {@code _source}. A real
     * document cannot do that, as nothing but that object is in the nested document, but a lost vector must not go unnoticed.
     */
    public void testVectorBesideTheObjectOfADottedKeyFails() {
        Source source = Source.fromMap(new LinkedHashMap<>(Map.of("nst.name", "x")), XContentType.JSON);
        List<SourceLoader.SyntheticVectorPatch> patches = List.of(
            new SourceLoader.NestedSyntheticVectorPath(
                "nst",
                List.of(
                    new SourceLoader.NestedOffsetSyntheticVectorPath(
                        0,
                        List.of(new SourceLoader.LeafSyntheticVectorPath("nst.vector7", 1.5))
                    )
                )
            )
        );
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> SourceLoader.applySyntheticVectors(source, patches, false)
        );
        assertTrue(e.getMessage(), e.getMessage().contains("not in the object of its dotted key"));
    }

    /**
     * The order of the keys of a filtered {@code _source} is not the order the nested documents were made in, so which object is which
     * cannot be told when the same nested field is reached by more than one key. It must not be guessed, whatever the order of the keys.
     */
    public void testFilteredSourceDoesNotKeepOrderOfKeys() {
        for (String source : List.of("""
            {"obj":{"nst":[{"name":"a","vector7":[1.5,2.5,3.5]}]},"obj.nst":[{"name":"b"}]}""", """
            {"obj.nst":[{"name":"a","vector7":[1.5,2.5,3.5]}],"obj":{"nst":[{"name":"b"}]}}""", """
            {"nst.obj":{"label":"a"},"nst":[{"name":"b","vector7":[1.5,2.5,3.5]}]}""")) {
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> assertVectorsRestored(MAPPING_WITH_WILDCARD_EXCLUDES, source, source, 2)
            );
            assertTrue(e.getMessage(), e.getMessage().contains("order"));
        }
    }

    /** A filtered {@code _source} is fine when nothing depends on the order of its keys. */
    public void testFilteredSourceWhenOrderDoesNotMatter() throws IOException {
        String source = """
            {"nst":[{"name":"a","vector7":[1.5,2.5,3.5]},{"name":"b"}]}""";
        assertVectorsRestored(MAPPING_WITH_WILDCARD_EXCLUDES, source, source, 2);
    }

    /**
     * The nested documents of a nested field that is under a dotted key of another one: what is left of them is in the value of that
     * key, which the vectors must go into and not into a copy of it.
     */
    public void testNestedFieldUnderDottedKeyOfNestedField() {
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> assertVectorsRestored(MAPPING_WITH_WILDCARD_EXCLUDES, """
            {"nst.sub":[{"vector7":[1.5,2.5,3.5]}]}""", """
            {"nst.sub":[{"vector7":[1.5,2.5,3.5]}]}""", 2));
        assertTrue(e.getMessage(), e.getMessage().contains("not in the object of its dotted key"));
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
