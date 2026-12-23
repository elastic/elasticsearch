/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.apache.lucene.codecs.perfield.PerFieldPostingsFormat;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.test.ESSingleNodeTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

public class ColumnarIndexedIdTests extends ESSingleNodeTestCase {

    private static final String INDEX = "indexed-id";

    private void createIndexedIdIndex(String mapping) {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        indicesAdmin().prepareCreate(INDEX)
            .setSettings(Settings.builder().put(IndexSettings.MODE.getKey(), mode))
            .setMapping(mapping)
            .get();
    }

    private static final String MAPPING = """
        {"properties":{"@timestamp":{"type":"date"},"kw":{"type":"keyword"}}}""";

    public void testIdsAreServedByTheIndexedColumn() throws IOException {
        createIndexedIdIndex(MAPPING);
        final int numDocs = between(20, 300);
        final Set<String> ids = new TreeSet<>();
        final BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < numDocs; i++) {
            final String id = randomAlphaOfLengthBetween(1, 20) + i;
            ids.add(id);
            bulk.add(prepareIndex(INDEX).setId(id).setSource("@timestamp", "2024-01-01T00:00:00Z", "kw", "v" + i % 3));
        }
        assertFalse(bulk.get().hasFailures());
        indicesAdmin().prepareRefresh(INDEX).get();
        if (randomBoolean()) {
            indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
        }

        assertIdIsNotInverted();
        for (String id : ids) {
            assertTrue(id, client().prepareGet(INDEX, id).get().isExists());
            assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.idsQuery().addIds(id)), 1);
            assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("_id", id)), 1);
        }
        assertFalse(client().prepareGet(INDEX, "no-such-id").get().isExists());
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termsQuery("_id", List.copyOf(ids))), numDocs);
        assertThat(termsOfId(), equalTo(new ArrayList<>(ids)));
    }

    public void testUpdatesAndDeletesFindTheDocumentById() throws IOException {
        createIndexedIdIndex(MAPPING);
        for (int round = 0; round < 3; round++) {
            for (int i = 0; i < 50; i++) {
                prepareIndex(INDEX).setId("id-" + i).setSource("@timestamp", "2024-01-01T00:00:00Z", "kw", "round" + round).get();
            }
            if (randomBoolean()) {
                indicesAdmin().prepareRefresh(INDEX).get();
            }
        }
        for (int i = 0; i < 50; i += 2) {
            assertEquals(DocWriteResponse.Result.DELETED, client().prepareDelete(INDEX, "id-" + i).get().getResult());
        }
        indicesAdmin().prepareRefresh(INDEX).get();
        assertHitCount(client().prepareSearch(INDEX).setSize(0).setTrackTotalHits(true), 25);
        for (int i = 0; i < 50; i++) {
            final var get = client().prepareGet(INDEX, "id-" + i).get();
            assertEquals("id-" + i, i % 2 == 1, get.isExists());
            if (get.isExists()) {
                assertEquals("round2", get.getSourceAsMap().get("kw"));
            }
        }
        // Deleted and replaced documents are gone from the postings of the live ones.
        indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
        indicesAdmin().prepareRefresh(INDEX).get();
        assertHitCount(client().prepareSearch(INDEX).setSize(0).setTrackTotalHits(true), 25);
        assertIdIsNotInverted();
        // A deleted id can be indexed again.
        prepareIndex(INDEX).setId("id-0").setSource("@timestamp", "2024-01-01T00:00:00Z", "kw", "again").get();
        assertEquals("again", client().prepareGet(INDEX, "id-0").get().getSourceAsMap().get("kw"));
    }

    public void testNestedDocumentsFollowTheirRoot() throws IOException {
        createIndexedIdIndex("""
            {"properties":{"@timestamp":{"type":"date"},"n":{"type":"nested","properties":{"v":{"type":"keyword"}}}}}""");
        for (int round = 0; round < 2; round++) {
            for (int i = 0; i < 20; i++) {
                prepareIndex(INDEX).setId("id-" + i)
                    .setSource("@timestamp", "2024-01-01T00:00:00Z", "n", List.of(Map.of("v", "a"), Map.of("v", "b")))
                    .get();
            }
            indicesAdmin().prepareRefresh(INDEX).get();
        }
        client().prepareDelete(INDEX, "id-3").get();
        indicesAdmin().prepareRefresh(INDEX).get();
        // 19 roots, each with two children.
        assertHitCount(
            client().prepareSearch(INDEX).setQuery(QueryBuilders.nestedQuery("n", QueryBuilders.termQuery("n.v", "a"), ScoreMode.None)),
            19
        );
        indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
        indicesAdmin().prepareRefresh(INDEX).get();
        assertHitCount(client().prepareSearch(INDEX).setSize(0).setTrackTotalHits(true), 19);
        assertHitCount(
            client().prepareSearch(INDEX).setQuery(QueryBuilders.nestedQuery("n", QueryBuilders.termQuery("n.v", "b"), ScoreMode.None)),
            19
        );
    }

    public void testExplicitDocumentModeIsNotAnIndexedId() {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        expectThrows(
            Exception.class,
            () -> indicesAdmin().prepareCreate(INDEX).setSettings(Settings.builder().put(IndexSettings.MODE.getKey(), mode)).setMapping("""
                {"_id":{"mode":"document"},"properties":{"kw":{"type":"keyword"}}}""").get()
        );
    }

    /** Every leaf reads the terms of {@code _id} through the fake postings format, and no real postings exist for it. */
    private void assertIdIsNotInverted() throws IOException {
        final IndexShard shard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(INDEX)).getShard(0);
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            assertThat(searcher.getLeafContexts().size(), greaterThan(0));
            for (LeafReaderContext leaf : searcher.getLeafContexts()) {
                final FieldInfo info = leaf.reader().getFieldInfos().fieldInfo(IdFieldMapper.NAME);
                assertEquals(ColumnarIdPostingsFormat.FORMAT_NAME, info.getAttribute(PerFieldPostingsFormat.PER_FIELD_FORMAT_KEY));
                assertEquals(DocValuesType.BINARY, info.getDocValuesType());
                assertTrue(ColumnarIdPostingsFormat.isColumnarId(info));
            }
        }
    }

    private List<String> termsOfId() throws IOException {
        final IndexShard shard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(INDEX)).getShard(0);
        final TreeSet<String> ids = new TreeSet<>();
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            for (LeafReaderContext leaf : searcher.getLeafContexts()) {
                final LeafReader reader = leaf.reader();
                final Terms terms = reader.terms(IdFieldMapper.NAME);
                final TermsEnum termsEnum = terms.iterator();
                long count = 0;
                BytesRef previous = null;
                for (BytesRef term = termsEnum.next(); term != null; term = termsEnum.next()) {
                    if (previous != null) {
                        assertThat(term.compareTo(previous), greaterThan(0));
                    }
                    previous = BytesRef.deepCopyOf(term);
                    ids.add(Uid.decodeId(term.bytes, term.offset, term.length));
                    final PostingsEnum postings = termsEnum.postings(null, PostingsEnum.NONE);
                    assertNotEquals(DocIdSetIterator.NO_MORE_DOCS, postings.nextDoc());
                    assertThat(termsEnum.docFreq(), equalTo(1));
                    count++;
                }
                assertEquals(count, terms.size());
                assertThat(terms.getDocCount(), equalTo(reader.maxDoc()));
                final BinaryDocValues values = reader.getBinaryDocValues(IdFieldMapper.NAME);
                assertNotNull(values);
            }
        }
        return new ArrayList<>(ids);
    }
}
