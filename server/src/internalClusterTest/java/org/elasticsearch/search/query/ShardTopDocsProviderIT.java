/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.query;

import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.elasticsearch.action.admin.indices.alias.Alias;
import org.elasticsearch.action.search.SearchRequestBuilder;
import org.elasticsearch.action.search.SearchType;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.ESIntegTestCase;

import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.elasticsearch.index.query.QueryBuilders.matchAllQuery;
import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.search.aggregations.AggregationBuilders.terms;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCountAndNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailuresAndResponse;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertSearchHits;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1)
public class ShardTopDocsProviderIT extends ESIntegTestCase {
    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), TopDocsPlugin.class);
    }

    public static class TopDocsPlugin extends Plugin {
        private volatile ShardTopDocsProvider provider;

        @Override
        public void onIndexModule(IndexModule module) {
            if (module.getIndex().getName().equals("provided")) {
                module.setShardTopDocsProvider((searcher, query, n, threshold) -> provider.search(searcher, query, n, threshold));
            }
        }
    }

    private void installProvider(ShardTopDocsProvider provider) {
        PluginsService plugins = internalCluster().getDataNodeInstance(PluginsService.class);
        plugins.filterPlugins(TopDocsPlugin.class).findFirst().orElseThrow().provider = provider;
    }

    public void testFetchUsesTheSameReaderAcrossRefresh() throws Exception {
        CountDownLatch collected = new CountDownLatch(1);
        CountDownLatch refreshed = new CountDownLatch(1);
        installProvider((searcher, query, numHits, threshold) -> {
            assertEquals(1, searcher.getIndexReader().maxDoc());
            collected.countDown();
            safeAwait(refreshed);
            return new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(0, 1f) });
        });
        assertAcked(prepareCreate("provided").setSettings(indexSettings(1, 0)));
        prepareIndex("provided").setId("1").setSource("value", "before").setRefreshPolicy(IMMEDIATE).get();

        var response = prepareSearch("provided").setSearchType(SearchType.QUERY_THEN_FETCH)
            .setQuery(matchAllQuery())
            .setRequestCache(false)
            .execute();
        try {
            safeAwait(collected);
            prepareIndex("provided").setId("1").setSource("value", "after").setRefreshPolicy(IMMEDIATE).get();
        } finally {
            refreshed.countDown();
        }
        assertNoFailuresAndResponse(response, r -> {
            assertSearchHits(r, "1");
            assertEquals("before", r.getHits().getAt(0).getSourceAsMap().get("value"));
        });
    }

    public void testRequestCacheAndReductionWithOrdinaryShard() {
        AtomicInteger calls = new AtomicInteger();
        installProvider((searcher, query, numHits, threshold) -> {
            calls.incrementAndGet();
            return searcher.search(query, numHits);
        });
        for (String index : new String[] { "provided", "ordinary" }) {
            assertAcked(prepareCreate(index).setSettings(indexSettings(1, 0)).setMapping("tag", "type=keyword"));
            prepareIndex(index).setId(index).setSource("tag", "a").setRefreshPolicy(IMMEDIATE).get();
        }
        for (int i = 0; i < 2; i++) {
            // Keep the cache key identical across requests, including the timeout that the test client may randomize.
            var request = new SearchRequestBuilder(client()).setIndices("provided", "ordinary")
                .setSearchType(SearchType.QUERY_THEN_FETCH)
                .setQuery(termQuery("tag", "a"))
                .setRequestCache(true);
            assertNoFailuresAndResponse(request, r -> {
                assertSearchHits(r, "provided", "ordinary");
                assertEquals(2, r.getHits().getTotalHits().value());
                assertEquals(r.getHits().getAt(0).getScore(), r.getHits().getMaxScore(), 0f);
            });
        }
        assertEquals(1, calls.get());
        assertHitCountAndNoFailures(prepareSearch("provided", "ordinary").setSearchType(SearchType.DFS_QUERY_THEN_FETCH), 2);
        assertEquals(1, calls.get());
    }

    public void testFiltersAndOtherCollectorsStayOnTheOrdinaryPath() {
        AtomicInteger calls = new AtomicInteger();
        installProvider((searcher, query, numHits, threshold) -> {
            calls.incrementAndGet();
            return null;
        });
        assertAcked(
            prepareCreate("provided").setSettings(indexSettings(1, 0))
                .setMapping("tag", "type=keyword")
                .addAlias(new Alias("filtered").filter(termQuery("tag", "a")))
        );
        prepareIndex("provided").setId("1").setSource("tag", "a").get();
        prepareIndex("provided").setId("2").setSource("tag", "b").setRefreshPolicy(IMMEDIATE).get();
        assertSearchHits(prepareSearch("filtered"), "1");
        assertSearchHits(prepareSearch("provided").setPostFilter(termQuery("tag", "b")), "2");
        assertHitCountAndNoFailures(prepareSearch("provided").setMinScore(2f), 0);
        assertHitCountAndNoFailures(prepareSearch("provided").addSort("tag", SortOrder.ASC), 2);
        assertHitCountAndNoFailures(prepareSearch("provided").addAggregation(terms("tags").field("tag")), 2);
        assertHitCountAndNoFailures(prepareSearch("provided").setProfile(true), 2);
        assertHitCountAndNoFailures(prepareSearch("provided").setSize(0), 2);
        assertEquals(0, calls.get());
    }
}
