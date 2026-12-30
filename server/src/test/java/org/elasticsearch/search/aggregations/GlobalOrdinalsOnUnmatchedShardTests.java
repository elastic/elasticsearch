/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.aggregations.bucket.composite.CompositeAggregation;
import org.elasticsearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.elasticsearch.search.aggregations.bucket.terms.StringTerms;
import org.elasticsearch.test.ESSingleNodeTestCase;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;

/**
 * Aggregations should not build global ordinals on a shard the query cannot match.
 */
public class GlobalOrdinalsOnUnmatchedShardTests extends ESSingleNodeTestCase {

    private int indexOldAndNew() {
        int segments = between(2, 4);
        for (String index : new String[] { "old", "new" }) {
            client().admin()
                .indices()
                .prepareCreate(index)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
                .setMapping("@timestamp", "type=date", "id", "type=keyword")
                .get();
            String timestamp = index.equals("old") ? "2020-01-01T00:00:00Z" : "2026-01-01T00:00:00Z";
            for (int s = 0; s < segments; s++) {
                BulkRequestBuilder bulk = client().prepareBulk(index).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
                for (int i = 0; i < 100; i++) {
                    bulk.add(client().prepareIndex(index).setSource("@timestamp", timestamp, "id", index + "-" + s + "-" + i));
                }
                bulk.get();
            }
        }
        client().admin().indices().prepareClearCache("old", "new").setFieldDataCache(true).get();
        return segments * 100;
    }

    public void testTerms() {
        int docsPerIndex = indexOldAndNew();
        assertResponse(
            client().prepareSearch("old", "new")
                .setSize(0)
                .setRequestCache(false)
                .setQuery(QueryBuilders.rangeQuery("@timestamp").gte("2025-01-01T00:00:00Z"))
                .addAggregation(AggregationBuilders.terms("ids").field("id").size(5)),
            response -> {
                assertEquals(docsPerIndex, response.getHits().getTotalHits().value());
                StringTerms terms = response.getAggregations().get("ids");
                assertEquals(5, terms.getBuckets().size());
                terms.getBuckets().forEach(bucket -> assertTrue(bucket.getKeyAsString().startsWith("new-")));
            }
        );
        assertNoGlobalOrdinals("old");
    }

    public void testComposite() {
        int docsPerIndex = indexOldAndNew();
        assertResponse(
            client().prepareSearch("old", "new")
                .setSize(0)
                .setRequestCache(false)
                .setQuery(QueryBuilders.rangeQuery("@timestamp").gte("2025-01-01T00:00:00Z"))
                .addAggregation(new CompositeAggregationBuilder("ids", List.of(new TermsValuesSourceBuilder("id").field("id"))).size(5)),
            response -> {
                assertEquals(docsPerIndex, response.getHits().getTotalHits().value());
                CompositeAggregation composite = response.getAggregations().get("ids");
                assertEquals(5, composite.getBuckets().size());
                composite.getBuckets().forEach(bucket -> assertTrue(bucket.getKeyAsString().contains("new-")));
            }
        );
        assertNoGlobalOrdinals("old");
    }

    public void testCompositeAfterKeyOnUnmappedField() {
        client().admin().indices().prepareCreate("dates").setMapping("key", "type=date").get();
        client().admin().indices().prepareCreate("missing").setMapping("other", "type=keyword").get();
        client().prepareIndex("dates")
            .setSource("key", "2022-12-17T00:00:00Z")
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        client().prepareIndex("missing").setSource("other", "a").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        assertResponse(
            client().prepareSearch("dates", "missing")
                .setSize(0)
                .setQuery(QueryBuilders.existsQuery("key"))
                .addAggregation(
                    new CompositeAggregationBuilder("keys", List.of(new TermsValuesSourceBuilder("key").field("key"))).aggregateAfter(
                        Map.of("key", 1L)
                    )
                ),
            response -> {
                assertEquals(0, response.getFailedShards());
                CompositeAggregation composite = response.getAggregations().get("keys");
                assertEquals(1, composite.getBuckets().size());
            }
        );
    }

    private void assertNoGlobalOrdinals(String index) {
        long bytes = client().admin()
            .indices()
            .prepareStats(index)
            .setFieldData(true)
            .setFieldDataFields("id")
            .get()
            .getTotal()
            .getFieldData()
            .getFields()
            .get("id");
        assertEquals("global ordinals on [" + index + "]", 0, bytes);
    }
}
