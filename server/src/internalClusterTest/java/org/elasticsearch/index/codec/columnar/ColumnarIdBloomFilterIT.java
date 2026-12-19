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
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.test.ESIntegTestCase;

import static org.elasticsearch.action.admin.indices.ResizeIndexTestUtils.executeResize;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;

/**
 * The {@code _id} of a strictly columnar index has no inverted index, and the paths that rebuild or move its segments still find
 * every id: splitting the index, and a replica that is promoted to primary after it applied the operations of the old one.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 2)
public class ColumnarIdBloomFilterIT extends ESIntegTestCase {

    private static final String INDEX = "ids";
    private static final String MAPPING = """
        {"properties":{"@timestamp":{"type":"date"},"v":{"type":"keyword"}}}""";

    private void createIndex(int shards, int replicas) {
        assertAcked(
            indicesAdmin().prepareCreate(INDEX)
                .setSettings(
                    indexSettings(shards, replicas).put(
                        IndexSettings.MODE.getKey(),
                        randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)
                    )
                )
                .setMapping(MAPPING)
        );
    }

    public void testSplitKeepsEachIdInOneShard() {
        createIndex(1, 0);
        final int docs = between(100, 400);
        for (int round = 0; round < 2; round++) {
            index(0, docs, round);
            for (int i = 0; i < docs / 10; i++) {
                client().prepareDelete(INDEX, "id-" + between(0, docs - 1)).get();
            }
            indicesAdmin().prepareRefresh(INDEX).get();
        }
        final long expected = count(INDEX);
        updateIndexSettings(Settings.builder().put("index.blocks.write", true), INDEX);
        ensureGreen();
        assertAcked(executeResize(ResizeType.SPLIT, INDEX, "split", indexSettings(4, 0).putNull("index.blocks.write")));
        ensureGreen();
        // A document left behind in the shards that do not own it would count more than once.
        assertHitCount(client().prepareSearch("split").setSize(0).setTrackTotalHits(true), expected);
    }

    public void testPromotedReplicaFindsIds() throws Exception {
        createIndex(1, 1);
        ensureGreen(INDEX);
        final int docs = between(100, 300);
        index(0, docs, 0);
        indicesAdmin().prepareRefresh(INDEX).get();
        index(docs / 2, docs + docs / 2, 1);
        for (int i = 0; i < docs / 10; i++) {
            client().prepareDelete(INDEX, "id-" + between(0, docs - 1)).get();
        }
        indicesAdmin().prepareRefresh(INDEX).get();
        final long before = count(INDEX);

        final ClusterState state = clusterService().state();
        final String primaryNode = state.nodes().get(state.routingTable().index(INDEX).shard(0).primaryShard().currentNodeId()).getName();
        internalCluster().stopNode(primaryNode);
        ensureYellow(INDEX);
        assertHitCount(client().prepareSearch(INDEX).setSize(0).setTrackTotalHits(true), before);

        // The new primary decides conflicts and updates from the ids it holds.
        index(0, docs, 2);
        indicesAdmin().prepareRefresh(INDEX).get();
        assertHitCount(client().prepareSearch(INDEX).setSize(0).setTrackTotalHits(true), docs + docs / 2);
        assertTrue(client().prepareGet(INDEX, "id-" + (docs + docs / 2 - 1)).get().isExists());
    }

    private long count(String index) {
        final SearchResponse response = client().prepareSearch(index).setSize(0).setTrackTotalHits(true).get();
        try {
            return response.getHits().getTotalHits().value();
        } finally {
            response.decRef();
        }
    }

    private void index(int from, int to, int round) {
        final BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.NONE);
        for (int i = from; i < to; i++) {
            bulk.add(prepareIndex(INDEX).setId("id-" + i).setSource("@timestamp", "2024-01-01T00:00:00Z", "v", "round-" + round));
        }
        final BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
    }
}
