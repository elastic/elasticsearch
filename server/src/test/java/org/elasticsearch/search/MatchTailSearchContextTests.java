/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search;

import org.apache.lucene.search.SortField;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchShardTask;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.fielddata.fieldcomparator.LongValuesComparatorSource;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.script.MockScriptEngine;
import org.elasticsearch.script.MockScriptPlugin;
import org.elasticsearch.search.SearchService.ResultsType;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ReaderContext;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.util.Collection;
import java.util.Map;
import java.util.function.Function;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.mockito.Mockito.mock;

/**
 * Checks which searches read only the tail of each segment. The tail gives the same hits as a full read, so a test of hits cannot
 * tell if a search uses it. These tests build a real search context and check the flag that the search sets on the sort.
 */
public class MatchTailSearchContextTests extends ESSingleNodeTestCase {

    private static final String INDEX = "match_tail";

    public void testMatchAllOnDataStreamTimestamp() throws IOException {
        createIndex(true);
        assertTrue(usesMatchTail(new SearchRequest().allowPartialSearchResults(true).source(source())));
    }

    public void testWithoutDataStreamTimestampMapper() throws IOException {
        createIndex(false);
        assertFalse(usesMatchTail(new SearchRequest().allowPartialSearchResults(true).source(source())));
    }

    public void testPostFilter() throws IOException {
        createIndex(true);
        assertFalse(
            usesMatchTail(new SearchRequest().allowPartialSearchResults(true).source(source().postFilter(QueryBuilders.matchAllQuery())))
        );
    }

    public void testMinScore() throws IOException {
        createIndex(true);
        assertFalse(usesMatchTail(new SearchRequest().allowPartialSearchResults(true).source(source().minScore(0.5f))));
    }

    public void testTerminateAfter() throws IOException {
        createIndex(true);
        assertFalse(usesMatchTail(new SearchRequest().allowPartialSearchResults(true).source(source().terminateAfter(100))));
    }

    public void testScroll() throws IOException {
        createIndex(true);
        assertFalse(
            usesMatchTail(new SearchRequest().allowPartialSearchResults(true).source(source()).scroll(TimeValue.timeValueMinutes(1)))
        );
    }

    /** A second sort key can prefer documents before the tail. */
    public void testSecondSortKey() throws IOException {
        createIndex(true);
        assertFalse(
            usesMatchTail(new SearchRequest().allowPartialSearchResults(true).source(source().sort(SortBuilders.fieldSort("_doc"))))
        );
    }

    /** A runtime field can shadow {@code @timestamp}, and its values are not in index sort order. */
    public void testRuntimeTimestamp() throws IOException {
        createIndex(true);
        SearchSourceBuilder source = source().runtimeMappings(
            Map.of("@timestamp", Map.of("type", "long", "script", Map.of("source", "emit", "lang", MockScriptEngine.NAME)))
        );
        assertFalse(usesMatchTail(new SearchRequest().allowPartialSearchResults(true).source(source)));
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return pluginList(RuntimeScriptPlugin.class);
    }

    /** Declares the script of the runtime field. The mock engine of a long field script emits the same value for any script. */
    public static class RuntimeScriptPlugin extends MockScriptPlugin {
        @Override
        protected Map<String, Function<Map<String, Object>, Object>> pluginScripts() {
            return Map.of("emit", vars -> 1L);
        }
    }

    /** A kNN query turns off unmapped fields on the search context, and then looking up a field that is not mapped fails. */
    public void testIndexWithoutTimestampField() throws IOException {
        assertAcked(
            indicesAdmin().prepareCreate(INDEX)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
        );
        SearchRequest request = new SearchRequest().allowPartialSearchResults(true)
            .source(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()).size(10));
        withSearchContext(request, context -> {
            context.getSearchExecutionContext().setAllowUnmappedFields(false);
            return context.rewrittenQuery();
        });
    }

    /** A descending sort needs the start of each segment, where the newest documents are. */
    public void testDescendingSort() throws IOException {
        createIndex(true);
        SearchSourceBuilder source = new SearchSourceBuilder().query(QueryBuilders.matchAllQuery())
            .sort("@timestamp", SortOrder.DESC)
            .size(10);
        assertFalse(usesMatchTail(new SearchRequest().allowPartialSearchResults(true).source(source)));
    }

    /**
     * A range on the timestamp. The collector counts its hits, so it counts the first ones before the tail starts, which the
     * sort does when it has counted as many as it was told to.
     */
    public void testRange() throws IOException {
        createIndex(true);
        assertTrue(usesMatchTail(rangeRequest(source())));
    }

    public void testRangeWithoutTotalHits() throws IOException {
        createIndex(true);
        assertTrue(usesMatchTail(rangeRequest(source().trackTotalHits(false))));
    }

    /** The collector has to count every hit, and the tail would skip the ones before it. */
    public void testRangeWithAccurateTotalHits() throws IOException {
        createIndex(true);
        assertFalse(usesMatchTail(rangeRequest(source().trackTotalHits(true))));
    }

    /** A filter on another field removes documents of the range, so its end does not hold the top hits. */
    public void testRangeAndAnotherFilter() throws IOException {
        createIndex(true);
        QueryBuilder query = QueryBuilders.boolQuery()
            .filter(QueryBuilders.rangeQuery("@timestamp").gte(0))
            .filter(QueryBuilders.termQuery("host.name", "a"));
        assertFalse(usesMatchTail(rangeRequest(source().query(query))));
    }

    /** The index needs a document, or the range query is rewritten to one that matches nothing. */
    private SearchRequest rangeRequest(SearchSourceBuilder source) {
        prepareIndex(INDEX).setSource("@timestamp", 1_000_000L, "host.name", "a")
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        if (source.query() instanceof MatchAllQueryBuilder) {
            source.query(QueryBuilders.rangeQuery("@timestamp").gte(0));
        }
        return new SearchRequest().allowPartialSearchResults(true).source(source);
    }

    private static SearchSourceBuilder source() {
        return new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()).sort("@timestamp", SortOrder.ASC).size(10);
    }

    private void createIndex(boolean dataStreamTimestamp) throws IOException {
        XContentBuilder mapping = XContentFactory.jsonBuilder().startObject();
        if (dataStreamTimestamp) {
            mapping.startObject("_data_stream_timestamp").field("enabled", true).endObject();
        }
        mapping.startObject("properties")
            .startObject("@timestamp")
            .field("type", "date")
            .endObject()
            .startObject("host.name")
            .field("type", "keyword")
            .endObject()
            .endObject()
            .endObject();
        assertAcked(
            indicesAdmin().prepareCreate(INDEX)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.sort.field", "@timestamp")
                        .put("index.sort.order", "desc")
                )
                .setMapping(mapping)
        );
    }

    private boolean usesMatchTail(SearchRequest searchRequest) throws IOException {
        return withSearchContext(searchRequest, context -> {
            // The query phase rewrites the query, which is when the search marks the sort
            context.rewrittenQuery();
            SortField primarySort = context.sort().sort.getSort()[0];
            return primarySort.getComparatorSource() instanceof LongValuesComparatorSource source && source.isMatchTailQuery();
        });
    }

    private <T> T withSearchContext(SearchRequest searchRequest, CheckedFunction<SearchContext, T, IOException> function)
        throws IOException {
        SearchService service = getInstanceFromNode(SearchService.class);
        IndexService indexService = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(INDEX));
        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        // A scroll request needs the reader context that the service creates for it
        ReaderContext reader = service.createOrGetReaderContext(request, null);
        try (
            SearchContext context = service.createContext(reader, request, mock(SearchShardTask.class), ResultsType.NONE, randomBoolean())
        ) {
            return function.apply(context);
        } finally {
            service.freeReaderContext(reader.id());
        }
    }
}
