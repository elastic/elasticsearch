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
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Terms;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.test.ESSingleNodeTestCase;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class ColumnarIdBloomFilterTests extends ESSingleNodeTestCase {

    private static final String INDEX = "columnar-id-index";
    private static final String MAPPING = """
        {"properties":{"@timestamp":{"type":"date"},"v":{"type":"keyword"}}}""";

    @Override
    protected boolean forbidPrivateIndexSettings() {
        return false;
    }

    private IndexShard createIndex(IndexMode mode) {
        indicesAdmin().prepareCreate(INDEX)
            .setSettings(Settings.builder().put(IndexSettings.MODE.getKey(), mode).build())
            .setMapping(MAPPING)
            .get();
        final IndexShard shard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(INDEX)).getShard(0);
        assertTrue("the index has no inverted index for _id", shard.indexSettings().useColumnarIdBloomFilter());
        return shard;
    }

    public void testIdsHaveNoTerms() throws IOException {
        final IndexShard shard = createIndex(randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR));
        bulk(0, 100, "first");
        client().prepareDelete(INDEX, "id-3").get();
        indicesAdmin().prepareRefresh(INDEX).get();
        bulk(50, 150, "second");
        indicesAdmin().prepareRefresh(INDEX).get();

        for (int round = 0; round < 2; round++) {
            try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                assertFalse(searcher.getLeafContexts().isEmpty());
                for (LeafReaderContext leaf : searcher.getLeafContexts()) {
                    final FieldInfo info = leaf.reader().getFieldInfos().fieldInfo("_id");
                    assertThat(
                        info.getAttribute(PerFieldPostingsFormat.PER_FIELD_FORMAT_KEY),
                        equalTo(ColumnarIdPostingsFormat.FORMAT_NAME)
                    );
                    final Terms terms = leaf.reader().terms("_id");
                    assertNotNull(terms);
                    assertThat(terms.iterator().next(), nullValue());
                }
            }
            indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
        }
    }

    public void testIndexUpdateDeleteAndGet() {
        createIndex(randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR));
        final Map<String, String> expected = new HashMap<>();
        final int docs = randomIntBetween(50, 300);
        for (int round = 0; round < 3; round++) {
            // Each round updates some ids of earlier rounds, deletes some, and adds new ones, across refreshes and merges.
            final int from = round * docs / 2;
            for (int i = from; i < from + docs; i++) {
                expected.put("id-" + i, "round-" + round);
            }
            bulk(from, from + docs, "round-" + round);
            final Set<String> deleted = new HashSet<>();
            for (int i = 0; i < docs / 10; i++) {
                final String id = "id-" + randomIntBetween(0, from + docs - 1);
                client().prepareDelete(INDEX, id).get();
                expected.remove(id);
                deleted.add(id);
            }
            if (randomBoolean()) {
                indicesAdmin().prepareRefresh(INDEX).get();
            }
            if (round == 1) {
                indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
            }
        }
        indicesAdmin().prepareRefresh(INDEX).get();

        assertHitCount(client().prepareSearch(INDEX).setSize(0).setTrackTotalHits(true), expected.size());
        for (var entry : expected.entrySet()) {
            final GetResponse get = client().prepareGet(INDEX, entry.getKey()).get();
            assertTrue(entry.getKey(), get.isExists());
            assertThat(entry.getKey(), get.getSource().get("v"), equalTo(entry.getValue()));
        }
        for (int i = 0; i < 3 * docs; i++) {
            final String id = "id-" + i;
            assertThat(id, client().prepareGet(INDEX, id).get().isExists(), equalTo(expected.containsKey(id)));
        }
        final String some = randomFrom(expected.keySet());
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("_id", some)), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("_id", "absent")), 0);
        final String other = randomFrom(expected.keySet());
        assertHitCount(
            client().prepareSearch(INDEX).setQuery(QueryBuilders.idsQuery().addIds(some, other, "absent")),
            some.equals(other) ? 1 : 2
        );

        // Creating an id that exists is a conflict, which takes a version lookup to find.
        expectThrows(
            VersionConflictEngineException.class,
            () -> prepareIndex(INDEX).setId(some).setCreate(true).setSource("@timestamp", "2024-01-01T00:00:00Z", "v", "x").get()
        );
    }

    public void testNestedDocumentsFollowTheirRoot() {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        indicesAdmin().prepareCreate(INDEX).setSettings(Settings.builder().put(IndexSettings.MODE.getKey(), mode).build()).setMapping("""
            {"properties":{"@timestamp":{"type":"date"},"n":{"type":"nested","properties":{"a":{"type":"keyword"}}}}}""").get();
        final IndexShard shard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(INDEX)).getShard(0);
        assertTrue(shard.indexSettings().useColumnarIdBloomFilter());
        final int docs = randomIntBetween(20, 100);
        final Set<Integer> live = new HashSet<>();
        for (int round = 0; round < 2; round++) {
            final BulkRequestBuilder bulk = client().prepareBulk();
            for (int i = 0; i < docs; i++) {
                bulk.add(
                    prepareIndex(INDEX).setId("id-" + i)
                        .setSource(
                            "@timestamp",
                            "2024-01-01T00:00:00Z",
                            "n",
                            new Object[] { Map.of("a", "x" + round), Map.of("a", "y" + round) }
                        )
                );
                live.add(i);
            }
            final BulkResponse response = bulk.get();
            assertFalse(response.buildFailureMessage(), response.hasFailures());
            for (int i = 0; i < docs / 5; i++) {
                final int id = randomIntBetween(0, docs - 1);
                client().prepareDelete(INDEX, "id-" + id).get();
                live.remove(id);
            }
            indicesAdmin().prepareRefresh(INDEX).get();
        }
        indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
        indicesAdmin().prepareRefresh(INDEX).get();
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            // Each root carries two nested children, which an update or a delete of the root takes along.
            assertThat(searcher.getIndexReader().numDocs(), equalTo(live.size() * 3));
        }
        assertHitCount(client().prepareSearch(INDEX).setSize(0).setTrackTotalHits(true), live.size());
    }

    private void bulk(int from, int to, String value) {
        final BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = from; i < to; i++) {
            bulk.add(prepareIndex(INDEX).setId("id-" + i).setSource("@timestamp", "2024-01-01T00:00:00Z", "v", value));
        }
        final BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
    }
}
