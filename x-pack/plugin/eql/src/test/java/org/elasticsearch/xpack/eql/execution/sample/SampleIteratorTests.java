/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.execution.sample;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.SearchSortValues;
import org.elasticsearch.search.sort.ShardDocSortField;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;

import java.util.ArrayList;
import java.util.List;

import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;

public class SampleIteratorTests extends ESTestCase {

    private final List<SearchHit> pooledHitsToRelease = new ArrayList<>();

    @After
    public void releasePooledSearchHits() {
        for (SearchHit h : pooledHitsToRelease) {
            h.decRef();
        }
        pooledHitsToRelease.clear();
    }

    public void testMatchSamples() {
        assertEquals(
            List.of(asSearchHitsList(2, 1, 3)),
            matchSamples(asList(asSearchHitsList(1, 1, 2), asSearchHitsList(1, 1, 1), asSearchHitsList(1, 1, 3)), 3, 1)
        );
        assertEquals(
            List.of(asSearchHitsList(1, 4, 5)),
            matchSamples(asList(asSearchHitsList(1, 2, 3), asSearchHitsList(4, 5), asSearchHitsList(4, 5, 3)), 3, 1)
        );
        assertEquals(
            List.of(asSearchHitsList(1, 2, 3)),
            matchSamples(asList(asSearchHitsList(1), asSearchHitsList(2), asSearchHitsList(3)), 3, 1)
        );
        assertTrue(matchSamples(asList(asSearchHitsList(3), asSearchHitsList(3), asSearchHitsList(3)), 3, 1).isEmpty());
        assertTrue(matchSamples(asList(asSearchHitsList(1), asSearchHitsList(1), asSearchHitsList(3)), 3, 1).isEmpty());
        assertTrue(matchSamples(asList(asSearchHitsList(1), asSearchHitsList(3), asSearchHitsList(3)), 3, 1).isEmpty());
        assertTrue(matchSamples(asList(asSearchHitsList(1, 1, 1), asSearchHitsList(1, 1, 1), asSearchHitsList(1, 1, 3)), 3, 1).isEmpty());
        assertTrue(matchSamples(asList(asSearchHitsList(1), asSearchHitsList(2)), 3, 1).isEmpty());

        // multiple matches per key
        List<List<SearchHit>> combinations = List.of(
            asSearchHitsList(1, 3, 4),
            asSearchHitsList(1, 4, 3),
            asSearchHitsList(2, 1, 3),
            asSearchHitsList(2, 1, 4),
            asSearchHitsList(2, 3, 1),
            asSearchHitsList(2, 3, 4),
            asSearchHitsList(2, 4, 1),
            asSearchHitsList(2, 4, 3),
            asSearchHitsList(3, 1, 4),
            asSearchHitsList(3, 4, 1)
        );
        for (int i = 1; i <= combinations.size(); i++) {
            assertEquals(
                combinations.subList(0, i),
                matchSamples(asList(asSearchHitsList(1, 2, 3), asSearchHitsList(1, 3, 4), asSearchHitsList(1, 3, 4)), 3, i)
            );
        }
        assertEquals(
            combinations,
            matchSamples(
                asList(asSearchHitsList(1, 2, 3), asSearchHitsList(1, 3, 4), asSearchHitsList(1, 3, 4)),
                3,
                combinations.size() + 1
            )
        );

    }

    public void testWithAnExternalPointInTimeAReferenceIdentifiesADocumentServedByTwoNodes() {
        ShardId shard = new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
        SearchHit beforeRelocation = referencedHit("a", shard, 0, "node_1", 7);
        SearchHit afterRelocation = referencedHit("a", shard, 1, "node_2", 7);
        SearchHit other = referencedHit("b", shard, 1, "node_2", 8);
        List<List<SearchHit>> hits = asList(List.of(beforeRelocation), List.of(afterRelocation, other));

        assertEquals(List.of(List.of(beforeRelocation, other)), SampleIterator.matchSamples(hits, 2, 2, true));
        assertEquals(List.of(List.of(beforeRelocation, other)), SampleIterator.matchSamples(hits, 2, 1, true));
        assertEquals(List.of(), SampleIterator.matchSamples(asList(List.of(beforeRelocation), List.of(afterRelocation)), 2, 1, true));
    }

    public void testSameDocumentServedByTwoNodesWithoutShardDocSort() {
        ShardId shard = new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
        SearchHit before = hit("a", shard, "node_1", null, 7);
        SearchHit after = hit("a", shard, "node_2", null, 7);
        SearchHit other = hit("b", shard, "node_2", null, 8);

        assertTrue(matchSamples(List.of(List.of(before), List.of(after)), 2, 1).isEmpty());
        assertEquals(List.of(List.of(before, other)), matchSamples(List.of(List.of(before), List.of(after, other)), 2, 1));
    }

    public void testSameIdOnDifferentShardsOrClustersWithoutShardDocSort() {
        ShardId shard = new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 0);
        SearchHit local = hit("a", shard, "node_1", null, 7);
        SearchHit otherShard = hit("a", new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 1), "node_1", null, 7);
        SearchHit remote = hit("a", shard, "node_1", "remote", 7);

        assertEquals(
            List.of(List.of(local, otherShard, remote)),
            matchSamples(List.of(List.of(local), List.of(otherShard), List.of(remote)), 3, 1)
        );
    }

    public void testWithAnExternalPointInTimeTheSameIdOnTwoShardsIsTwoDocuments() {
        SearchHit onShard0 = referencedHit("a", new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 0), 0, "node_1", 7);
        SearchHit onShard1 = referencedHit("a", new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 1), 1, "node_1", 7);
        SearchHit third = referencedHit("c", new ShardId("logs", IndexMetadata.INDEX_UUID_NA_VALUE, 0), 0, "node_1", 9);
        List<List<SearchHit>> hits = asList(List.of(onShard0), List.of(onShard1), List.of(onShard0, third));

        assertEquals(List.of(List.of(onShard0, onShard1, third)), SampleIterator.matchSamples(hits, 3, 1, true));
    }

    private static List<List<SearchHit>> matchSamples(List<List<SearchHit>> hits, int hitsCount, int maxSamplesPerKey) {
        return SampleIterator.matchSamples(hits, hitsCount, maxSamplesPerKey, false);
    }

    private SearchHit hit(String id, ShardId shard, String node, String clusterAlias, int doc) {
        SearchHit hit = new SearchHit(doc, id);
        pooledHitsToRelease.add(hit);
        hit.shard(new SearchShardTarget(node, shard, clusterAlias));
        return hit;
    }

    private SearchHit referencedHit(String id, ShardId shard, int shardRequestIndex, String node, int doc) {
        SearchHit hit = hit(id, shard, node, null, doc);
        long shardDoc = ShardDocSortField.encodeShardAndDoc(shardRequestIndex, doc);
        hit.sortValues(new SearchSortValues(new Object[] { shardDoc }, new DocValueFormat[] { DocValueFormat.RAW }));
        return hit;
    }

    private List<SearchHit> asSearchHitsList(Integer... docIds) {
        if (docIds == null || docIds.length == 0) {
            return emptyList();
        }
        List<SearchHit> searchHits = new ArrayList<>(docIds.length);
        for (Integer docId : docIds) {
            SearchHit h = new SearchHit(docId, docId.toString());
            pooledHitsToRelease.add(h);
            searchHits.add(h);
        }

        return searchHits;
    }
}
