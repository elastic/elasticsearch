/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.elasticsearch.action.admin.indices.shrink.ResizeType;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.test.ESIntegTestCase;

import java.util.HashSet;
import java.util.Set;

import static org.elasticsearch.action.admin.indices.ResizeIndexTestUtils.executeResize;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;

/**
 * A columnar index keeps its ids only in an indexed column. Replicas, a restart and a split read the ids back through the fake
 * postings format, and a split drops the documents of other shards by walking the id terms.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 2)
public class ColumnarIndexedIdIT extends ESIntegTestCase {

    private static final String SOURCE = "source";

    public void testReplicasRestartAndSplit() throws Exception {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        assertAcked(
            indicesAdmin().prepareCreate(SOURCE)
                .setSettings(indexSettings(2, 1).put(IndexSettings.MODE.getKey(), mode).put("index.number_of_routing_shards", 8))
                .setMapping("""
                    {"properties":{"@timestamp":{"type":"date"},"kw":{"type":"keyword"}}}""")
        );
        ensureGreen();
        final int numDocs = between(50, 300);
        final Set<String> live = new HashSet<>();
        for (int round = 0; round < 2; round++) {
            final BulkRequestBuilder bulk = client().prepareBulk();
            for (int i = 0; i < numDocs; i++) {
                bulk.add(prepareIndex(SOURCE).setId("id-" + i).setSource("@timestamp", "2024-01-01T00:00:00Z", "kw", "round" + round));
                live.add("id-" + i);
            }
            assertNoFailures(bulk.get());
            refresh(SOURCE);
        }
        for (int i = 0; i < numDocs; i += 3) {
            client().prepareDelete(SOURCE, "id-" + i).get();
            live.remove("id-" + i);
        }
        flushAndRefresh(SOURCE);
        assertLive(SOURCE, live, numDocs);

        // A restart reopens every segment, and a replica recovers them.
        internalCluster().fullRestart();
        ensureGreen();
        assertLive(SOURCE, live, numDocs);

        indicesAdmin().prepareForceMerge(SOURCE).setMaxNumSegments(1).get();
        refresh(SOURCE);
        assertLive(SOURCE, live, numDocs);

        updateIndexSettings(Settings.builder().put("index.blocks.write", true), SOURCE);
        assertAcked(executeResize(ResizeType.SPLIT, SOURCE, "target", indexSettings(4, 0).putNull("index.blocks.write")));
        ensureGreen();
        assertLive("target", live, numDocs);

        // The split index takes updates and deletes by id.
        for (int i = 1; i < numDocs; i += 3) {
            prepareIndex("target").setId("id-" + i).setSource("@timestamp", "2024-01-01T00:00:00Z", "kw", "after").get();
        }
        client().prepareDelete("target", "id-2").get();
        live.remove("id-2");
        refresh("target");
        assertLive("target", live, numDocs);
    }

    private void assertLive(String index, Set<String> live, int numDocs) {
        assertHitCount(prepareSearch(index).setSize(0).setTrackTotalHits(true), live.size());
        for (int i = 0; i < numDocs; i++) {
            final String id = "id-" + i;
            assertEquals(id, live.contains(id), client().prepareGet(index, id).get().isExists());
            assertHitCount(prepareSearch(index).setQuery(QueryBuilders.idsQuery().addIds(id)), live.contains(id) ? 1 : 0);
        }
    }
}
