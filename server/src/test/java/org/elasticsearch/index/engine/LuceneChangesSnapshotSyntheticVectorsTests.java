/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

/**
 * Operation-based peer recovery and CCR read the operations of a shard through {@link LuceneChangesSnapshot}, which adds the vectors
 * that {@code index.mapping.exclude_source_vectors} leaves out of {@code _source} back to it. These are the documents of
 * <a href="https://github.com/elastic/elasticsearch/issues/168602">#168602</a>, for which that used to throw and so failed the recovery.
 * <p>
 * They run for a mapping without a {@code _source} filter, with an exclude without a wildcard, which filters the bytes of the source
 * and keeps the order of its keys, and with an exclude with a wildcard, which filters a map and does not. A mapping with a filter
 * stores a {@code _recovery_source} next to the filtered {@code _source}, and the operation is read from it. That is the unfiltered
 * document, so it has the order of the keys. Merges prune it once the operation is not needed for recovery any more, which leaves the
 * filtered {@code _source}, so each document is also read after that.
 */
public class LuceneChangesSnapshotSyntheticVectorsTests extends EngineTestCase {

    private static final String VECTOR = "{\"type\":\"dense_vector\",\"element_type\":\"float\",\"dims\":3,\"index\":true,"
        + "\"similarity\":\"l2_norm\"}";

    private final String sourceFilter;
    private final boolean filterKeepsKeyOrder;

    public LuceneChangesSnapshotSyntheticVectorsTests(
        @Name("name") String name,
        @Name("sourceFilter") String sourceFilter,
        @Name("filterKeepsKeyOrder") boolean filterKeepsKeyOrder
    ) {
        this.sourceFilter = sourceFilter;
        this.filterKeepsKeyOrder = filterKeepsKeyOrder;
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        return List.of(
            new Object[] { "no filter", null, true },
            new Object[] { "exclude without wildcard", "\"_source\": { \"excludes\": [\"nst.secret\"] },", true },
            new Object[] { "exclude with wildcard", "\"_source\": { \"excludes\": [\"unused*\"] },", false }
        );
    }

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
              %s
              "properties": {
                "vector7": %s,
                "obj": {
                  "properties": {
                    "vector7": %s,
                    "nst": { "type": "nested", "properties": { "name": { "type": "keyword" }, "vector7": %s } }
                  }
                },
                "nst": {
                  "type": "nested",
                  "properties": {
                    "name": { "type": "keyword" },
                    "secret": { "type": "keyword" },
                    "obj": { "properties": { "label": { "type": "keyword" } } },
                    "vector7": %s
                  }
                },
                "flat": { "subobjects": false, "properties": { "v": { "type": "keyword" }, "v.vector7": %s } }
              }
            }
            """, sourceFilter == null ? "" : sourceFilter, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR);
    }

    /**
     * The checks that the base class makes of the engine when the test is over read every operation of it, and some of the documents
     * of these tests are not readable on purpose. It does not make them for an engine that is closed.
     */
    @After
    public void closeEngineBeforeItIsChecked() throws IOException {
        engine.close();
    }

    /** A dotted key into a nested field is a nested document that has nothing left in {@code _source} once the vector is removed. */
    public void testDottedPathIntoNested() throws IOException {
        assertVectorsRestored("""
            {"nst.vector7":[1.5,2.5,3.5]}""", """
            {"nst":{"vector7":[1.5,2.5,3.5]}}""", 1, false);
    }

    public void testObjectArrayWithNullElement() throws IOException {
        String source = """
            {"obj":[null,{"vector7":[1.5,2.5,3.5]}]}""";
        assertVectorsRestored(source, source, 0, false);
    }

    /**
     * The dotted key and the array element are two nested documents of the same field, and which is which depends on the order of the
     * keys. The filter of a wildcard has lost it.
     */
    public void testDottedAndArrayNested() throws IOException {
        String source = """
            {"nst.name":"x","nst":[{"vector7":[1.5,2.5,3.5]}]}""";
        assertVectorsRestored(source, source, 2, true);
    }

    public void testSubobjectsFalseLeafSharingPrefix() throws IOException {
        String source = """
            {"flat":{"v":"k","v.vector7":[1.5,2.5,3.5]}}""";
        assertVectorsRestored(source, source, 0, false);
    }

    /** As {@link #testDottedAndArrayNested} with a dotted key of an object, which a filter of a wildcard does not change. */
    public void testDottedObjectAndArrayNested() throws IOException {
        String source = """
            {"nst.obj":{"label":"a"},"nst":[{"name":"b","vector7":[1.5,2.5,3.5]}]}""";
        assertVectorsRestored(source, source, 2, true);
    }

    /** {@code obj.nst} and {@code obj} are two keys for the same nested field, and its documents are in the order of the keys. */
    public void testNestedFieldReachedByDottedKeyAndByObject() throws IOException {
        for (String source : List.of("""
            {"obj.nst":[{"name":"a","vector7":[1.5,2.5,3.5]}],"obj":{"nst":[{"name":"b"}]}}""", """
            {"obj":{"nst":[{"name":"a"}]},"obj.nst":[{"name":"b","vector7":[1.5,2.5,3.5]}]}""", """
            {"obj.nst":[{"name":"a","vector7":[1.5,2.5,3.5]}],"obj":{"nst":[{"name":"b","vector7":[4.5,5.5,6.5]}]}}""")) {
            assertVectorsRestored(source, source, 2, true);
        }
    }

    /** The control of the issue: a top-level vector and a vector in a nested array. */
    public void testTopLevelAndNestedVectors() throws IOException {
        String source = """
            {"vector7":[1.5,2.5,3.5],"nst":[{"name":"a","vector7":[4.5,5.5,6.5]}]}""";
        assertVectorsRestored(source, source, 1, false);
    }

    /**
     * Checks that the operation of the document has its vectors, read from the {@code _recovery_source} when the mapping has a filter
     * and from {@code _source} once that is pruned.
     *
     * @param needsKeyOrder whether the vectors can only be put back by the order of the keys, so that they cannot when the filter lost it
     */
    private void assertVectorsRestored(String source, String expected, int nestedDocs, boolean needsKeyOrder) throws IOException {
        for (boolean pruneRecoverySource : new boolean[] { false, true }) {
            long seqNo = index(source, nestedDocs, pruneRecoverySource);
            if (needsKeyOrder && filterKeepsKeyOrder == false && pruneRecoverySource) {
                IllegalStateException e = expectThrows(IllegalStateException.class, () -> readOperation(seqNo));
                assertThat(e.getMessage(), containsString("Cannot add the vectors back to the nested field ["));
            } else {
                Map<String, Object> actual = XContentHelper.convertToMap(readOperation(seqNo).source(), true, XContentType.JSON).v2();
                assertEquals(XContentHelper.convertToMap(new BytesArray(expected), true, XContentType.JSON).v2(), actual);
            }
        }
    }

    /** Indexes the document and returns its sequence number. */
    private long index(String source, int nestedDocs, boolean pruneRecoverySource) throws IOException {
        ParsedDocument doc = engine.engineConfig.getMapperService()
            .documentMapper()
            .parse(new SourceToParse(randomAlphaOfLength(10), new BytesArray(source), XContentType.JSON));
        assertEquals(nestedDocs + 1, doc.docs().size());
        // a mapping with a filter stores a _recovery_source, as the filtered _source is not the one to recover from
        boolean hasRecoverySource = doc.rootDoc().getField(SourceFieldMapper.RECOVERY_SOURCE_NAME) != null;
        assertEquals(sourceFilter != null, hasRecoverySource);
        if (pruneRecoverySource) {
            doc.rootDoc().getFields().removeIf(field -> SourceFieldMapper.RECOVERY_SOURCE_NAME.equals(field.name()));
        }
        Engine.IndexResult result = engine.index(indexForDoc(doc));
        engine.refresh("test");
        return result.getSeqNo();
    }

    /** Reads the operation as a recovering replica or a CCR follower does. */
    private Translog.Index readOperation(long seqNo) throws IOException {
        List<Translog.Operation> operations = new ArrayList<>();
        // the source is also read ahead of time, which is a different way to get to the same document, unless that is turned off
        long maxPreloadedSourceBytes = randomBoolean() ? 0L : RecoverySettings.DEFAULT_MAX_PRELOADED_SOURCE_SIZE.getBytes();
        try (
            Translog.Snapshot snapshot = engine.newChangesSnapshot(
                "test",
                seqNo,
                seqNo,
                true,
                randomBoolean(),
                randomBoolean(),
                1L << 20,
                maxPreloadedSourceBytes
            )
        ) {
            Translog.Operation operation;
            while ((operation = snapshot.next()) != null) {
                operations.add(operation);
            }
        }
        assertEquals(1, operations.size());
        return (Translog.Index) operations.get(0);
    }
}
