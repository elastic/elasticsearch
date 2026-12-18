/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Operation-based peer recovery and CCR read the operations of a shard through {@link LuceneChangesSnapshot}, which adds the vectors
 * that {@code index.mapping.exclude_source_vectors} leaves out of {@code _source} back to it.
 */
public class LuceneChangesSnapshotSyntheticVectorsTests extends EngineTestCase {

    private static final String VECTOR = "{\"type\":\"dense_vector\",\"element_type\":\"float\",\"dims\":3,\"index\":true,"
        + "\"similarity\":\"l2_norm\"}";

    @Override
    protected Settings indexSettings() {
        return Settings.builder()
            .put(super.indexSettings())
            .put(IndexSettings.INDEX_SOFT_DELETES_SETTING.getKey(), true)
            .put(IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.getKey(), true)
            .build();
    }

    @Override
    protected String defaultMapping() {
        return Strings.format("""
            {
              "properties": {
                "vector7": %s,
                "obj": { "properties": { "vector7": %s } },
                "nst": {
                  "type": "nested",
                  "properties": { "name": { "type": "keyword" }, "vector7": %s }
                },
                "flat": { "subobjects": false, "properties": { "v": { "type": "keyword" }, "v.vector7": %s } }
              }
            }
            """, VECTOR, VECTOR, VECTOR, VECTOR);
    }

    /** A dotted key into a nested field is a nested document that has nothing left in {@code _source} once the vector is removed. */
    public void testDottedPathIntoNested() throws IOException {
        assertOperationSource("""
            {"nst.vector7":[1.5,2.5,3.5]}""", """
            {"nst":{"vector7":[1.5,2.5,3.5]}}""", 1);
    }

    public void testObjectArrayWithNullElement() throws IOException {
        String source = """
            {"obj":[null,{"vector7":[1.5,2.5,3.5]}]}""";
        assertOperationSource(source, source, 0);
    }

    public void testDottedAndArrayNested() throws IOException {
        String source = """
            {"nst.name":"x","nst":[{"vector7":[1.5,2.5,3.5]}]}""";
        assertOperationSource(source, source, 2);
    }

    public void testSubobjectsFalseLeafSharingPrefix() throws IOException {
        String source = """
            {"flat":{"v":"k","v.vector7":[1.5,2.5,3.5]}}""";
        assertOperationSource(source, source, 0);
    }

    /** The control of the issue: a top-level vector and a vector in a nested array. */
    public void testTopLevelAndNestedVectors() throws IOException {
        String source = """
            {"vector7":[1.5,2.5,3.5],"nst":[{"name":"a","vector7":[4.5,5.5,6.5]}]}""";
        assertOperationSource(source, source, 1);
    }

    /**
     * Indexes the document and reads it back as an operation, as a recovering replica or a CCR follower does, then checks that the
     * source of the operation has its vectors.
     */
    private void assertOperationSource(String source, String expected, int nestedDocs) throws IOException {
        ParsedDocument doc = engine.engineConfig.getMapperService()
            .documentMapper()
            .parse(new SourceToParse("1", new BytesArray(source), XContentType.JSON));
        assertEquals(nestedDocs + 1, doc.docs().size());
        engine.index(indexForDoc(doc));
        engine.refresh("test");

        List<Translog.Operation> operations = new ArrayList<>();
        try (
            Translog.Snapshot snapshot = engine.newChangesSnapshot(
                "test",
                0,
                engine.getProcessedLocalCheckpoint(),
                true,
                randomBoolean(),
                randomBoolean(),
                1L << 20
            )
        ) {
            Translog.Operation operation;
            while ((operation = snapshot.next()) != null) {
                operations.add(operation);
            }
        }
        assertEquals(1, operations.size());
        Translog.Index index = (Translog.Index) operations.get(0);
        Map<String, Object> actual = XContentHelper.convertToMap(index.source(), true, XContentType.JSON).v2();
        assertEquals(XContentHelper.convertToMap(new BytesArray(expected), true, XContentType.JSON).v2(), actual);
    }
}
