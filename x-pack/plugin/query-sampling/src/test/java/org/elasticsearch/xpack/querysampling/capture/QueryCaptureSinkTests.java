/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling.capture;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.action.search.SearchCaptureContext;
import org.elasticsearch.action.search.SearchCaptureContextBuilder;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.search.vectors.RescoreVectorBuilder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.querysampling.QuerySamplingSettings;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class QueryCaptureSinkTests extends ESTestCase {

    private final List<CapturedSearch> captured = new ArrayList<>();

    public void testCapturesKnnSearch() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);
        float[] vector = randomVector(8);
        SearchRequest request = knnSearch(vector);

        search(sink, request, TaskId.EMPTY_TASK_ID);

        assertThat(captured.size(), equalTo(1));
        CapturedQuery query = captured.get(0).query();
        assertArrayEquals(new String[] { "idx" }, query.indices());
        assertThat(query.field(), equalTo("vec"));
        assertArrayEquals(vector, query.queryVector(), 0f);
        assertThat("the vector must be copied out of the request", query.queryVector(), not(sameInstance(vector)));
        assertThat(query.k(), equalTo(10));
        assertThat("the default size, as big as k", query.size(), equalTo(10));
        assertThat(query.numCandidates(), equalTo(100));
        assertThat(query.oversample(), equalTo(2f));
        assertThat(query.filters(), equalTo(List.of(Strings.toString(QueryBuilders.termQuery("category", 3)))));
        assertThat(query.opaqueId(), equalTo("q7"));
    }

    public void testTheKOfTheSearchIsKeptApartFromTheHitsItReturns() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);
        KnnSearchBuilder knn = new KnnSearchBuilder("vec", randomVector(8), 50, 100, null, null, null);

        search(sink, new SearchRequest("idx").source(new SearchSourceBuilder().knnSearch(List.of(knn))), TaskId.EMPTY_TASK_ID);

        assertThat("it decides how many candidates are kept and rescored", captured.get(0).query().k(), equalTo(50));
        assertThat("the default size: recall is measured on the 10 hits returned", captured.get(0).query().size(), equalTo(10));
    }

    public void testAChangeToTheFiltersOfTheRequestAfterTheSearchDoesNotReachTheCapture() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);
        SearchRequest request = knnSearch(randomVector(8));

        search(sink, request, TaskId.EMPTY_TASK_ID);
        // a caller in the same node owns its request and may reuse and change it after the search
        request.source().knnSearch().get(0).getFilterQueries().get(0).queryName("changed").boost(5f);

        assertThat(captured.get(0).query().filters(), equalTo(List.of(Strings.toString(QueryBuilders.termQuery("category", 3)))));
    }

    public void testIgnoresSearchesThatAreNotOverAllTheDocumentsOfTheirIndicesOrDoNotReturnTheNearestK() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);
        List<SearchRequest> notComparable = new ArrayList<>();
        notComparable.add(knnSearch(randomVector(8)).routing("a"));
        notComparable.add(knnSearch(randomVector(8)).preference("_shards:0"));
        notComparable.add(knnSearch(randomVector(8)).preference("_local"));
        notComparable.add(knnSearch(randomVector(8)).preference("_only_local"));
        notComparable.add(knnSearch(randomVector(8)).preference("session-7"));
        notComparable.add(knnSearch(randomVector(8)).scroll(TimeValue.timeValueMinutes(1)));
        notComparable.add(knnSearch(randomVector(8)).source(knnSource().from(5)));
        notComparable.add(knnSearch(randomVector(8)).source(knnSource().minScore(0.5f)));
        notComparable.add(knnSearch(randomVector(8)).source(knnSource().sort("category"))); // its hits have no score
        notComparable.add(knnSearch(randomVector(8)).source(knnSource().sort(SortBuilders.scoreSort().order(SortOrder.ASC)))); // the worst
        notComparable.add(knnSearch(randomVector(8)).indices("remote:idx")); // its hits do not say which cluster they are from
        notComparable.add(knnSearch(new float[DenseVectorFieldMapper.MAX_DIMS_COUNT + 1])); // no mapping has so many dimensions
        notComparable.add(knnSearch(randomVector(8)).source(knnSource().postFilter(QueryBuilders.termQuery("category", 1))));
        notComparable.add(knnSearch(randomVector(8)).source(knnSource().searchAfter(new Object[] { 1 })));
        notComparable.add(knnSearch(randomVector(8)).source(knnSource().terminateAfter(5)));
        notComparable.add(knnSearch(randomVector(8)).source(knnSource().indexBoost("idx", 2f)));
        notComparable.add(knnSearch(randomVector(8)).source(knnSource().size(0)));
        // a filter could use the field the request defines, and the capture does not keep its definition
        notComparable.add(knnSearch(randomVector(8)).source(knnSource().runtimeMappings(Map.of("x", Map.of("type", "long")))));
        for (SearchRequest request : notComparable) {
            search(sink, request, TaskId.EMPTY_TASK_ID);
        }

        assertTrue(captured.isEmpty());
        assertThat(sink.knnSearches(), equalTo(0L));
    }

    public void testASearchSortedByItsScoreIsTheDefaultOrderAndIsCaptured() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);

        search(sink, knnSearch(randomVector(8)).source(knnSource().sort(SortBuilders.scoreSort())), TaskId.EMPTY_TASK_ID);

        assertThat(captured.size(), equalTo(1));
    }

    public void testTheHitsAreCopiedInOrderAndStayAfterTheResponseIsReleased() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);
        SearchShardTarget shard = new SearchShardTarget("node", new ShardId("idx", "_na_", 0), null);
        SearchHit[] hits = new SearchHit[3];
        for (int i = 0; i < hits.length; i++) {
            hits[i] = new SearchHit(i, "doc" + i); // pooled: released together with the response
            hits[i].score(3f - i);
            hits[i].shard(shard);
        }

        search(sink, knnSearch(randomVector(8)), TaskId.EMPTY_TASK_ID, response(7, hits)); // the response is released after it

        assertThat(captured.size(), equalTo(1));
        assertThat(captured.get(0).tookMillis(), equalTo(7L));
        assertThat(
            captured.get(0).hits(),
            equalTo(
                List.of(
                    new CapturedSearch.Hit("idx", "doc0", 3f),
                    new CapturedSearch.Hit("idx", "doc1", 2f),
                    new CapturedSearch.Hit("idx", "doc2", 1f)
                )
            )
        );
    }

    public void testASearchOfAMultiSearchHasAParentTaskAndIsCaptured() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);

        search(sink, knnSearch(randomVector(8)), new TaskId("node", 5));

        assertThat(captured.size(), equalTo(1));
    }

    public void testOnlyASearchThatIsHandedOnCountsAsCaptured() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);

        search(sink, knnSearch(randomVector(8)), TaskId.EMPTY_TASK_ID, SearchResponseUtils.response().timedOut(true).build());
        assertThat("a partial answer is dropped", sink.captured(), equalTo(0L));

        search(sink, knnSearch(randomVector(8)), TaskId.EMPTY_TASK_ID);
        assertThat(sink.captured(), equalTo(1L));
        assertThat(sink.knnSearches(), equalTo(2L));

        QueryCaptureSink full = sink(true, 1.0, search -> false);
        search(full, knnSearch(randomVector(8)), TaskId.EMPTY_TASK_ID);
        assertThat("a search the handoff dropped, its queue being full, is not counted", full.captured(), equalTo(0L));
        assertThat(full.knnSearches(), equalTo(1L));

        QueryCaptureSink failing = sink(true, 1.0, search -> { throw new IllegalStateException("broken"); });
        search(failing, knnSearch(randomVector(8)), TaskId.EMPTY_TASK_ID);
        assertThat("a search the handoff failed to take is not counted", failing.captured(), equalTo(0L));
        assertThat(failing.knnSearches(), equalTo(1L));
    }

    // what the cluster of the tests has: the indices idx, idx-1 and idx-2, and an alias "filtered" of idx with a filter; a wildcard comes
    // back in no particular order
    private static ResolvedIndices resolveLikeTheTestCluster(SearchRequest request) {
        List<String> resolved = new ArrayList<>();
        for (String expression : request.indices()) {
            switch (expression) {
                case "idx", "idx-1", "idx-2" -> resolved.add(expression);
                case "filtered" -> resolved.add("idx");
                case "idx-*" -> resolved.addAll(List.of("idx-2", "idx-1"));
                default -> throw new IndexNotFoundException(expression);
            }
        }
        // filtered is an alias with a filter; the others are plain
        boolean constrained = Arrays.asList(request.indices()).contains("filtered");
        return new ResolvedIndices(resolved.toArray(String[]::new), constrained);
    }

    public void testTheIndicesAreTheConcreteOnesTheExpressionsResolveToAndAreSorted() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);

        search(sink, knnSearch(randomVector(8)).indices("idx-*"), TaskId.EMPTY_TASK_ID);

        assertThat("the expressions are expanded, with the options of the request", captured.size(), equalTo(1));
        assertArrayEquals(new String[] { "idx-1", "idx-2" }, captured.get(0).query().indices());
    }

    public void testASearchOfAnAliasThatNarrowsTheDocumentsIsNotCaptured() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);

        search(sink, knnSearch(randomVector(8)).indices("filtered"), TaskId.EMPTY_TASK_ID);

        assertThat("the index it points at has other documents", captured.size(), equalTo(0));
        assertThat(sink.captured(), equalTo(0L));
    }

    public void testASearchWhoseIndicesCannotBeResolvedIsNotCaptured() {
        QueryCaptureSink sink = sink(true, 1.0, captured::add);

        search(sink, knnSearch(randomVector(8)).indices("deleted-since"), TaskId.EMPTY_TASK_ID);

        assertThat(captured.size(), equalTo(0));
        assertThat(sink.captured(), equalTo(0L));
        assertThat("it was a kNN search that could have been captured", sink.knnSearches(), equalTo(1L));
    }

    private static QueryCaptureSink sink(boolean enabled, double rate, Predicate<CapturedSearch> handoff) {
        return new QueryCaptureSink(clusterSettings(enabled, rate), handoff, () -> 0L, QueryCaptureSinkTests::resolveLikeTheTestCluster);
    }

    private static ClusterSettings clusterSettings(boolean enabled, double rate) {
        Settings settings = Settings.builder()
            .put(QuerySamplingSettings.ENABLED.getKey(), enabled)
            .put(QuerySamplingSettings.CAPTURE_RATE.getKey(), rate)
            .build();
        return new ClusterSettings(settings, Set.of(QuerySamplingSettings.ENABLED, QuerySamplingSettings.CAPTURE_RATE));
    }

    private static SearchSourceBuilder knnSource() {
        KnnSearchBuilder knn = new KnnSearchBuilder("vec", randomVector(8), 10, 100, null, null, null);
        return new SearchSourceBuilder().knnSearch(List.of(knn));
    }

    private static SearchRequest knnSearch(float[] vector) {
        KnnSearchBuilder knn = new KnnSearchBuilder("vec", vector, 10, 100, null, new RescoreVectorBuilder(2f), null).addFilterQuery(
            QueryBuilders.termQuery("category", 3)
        );
        return new SearchRequest("idx").source(new SearchSourceBuilder().knnSearch(List.of(knn)));
    }

    private static SearchResponse response(long tookMillis, SearchHit... hits) {
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 1f);
        try {
            return SearchResponseUtils.response(searchHits).tookInMillis(tookMillis).build();
        } finally {
            searchHits.decRef();
        }
    }

    /** What the query interceptor does with a sink: hand it the context of the completed search if it is enabled. */
    private static void search(QueryCaptureSink sink, SearchRequest request, TaskId parent) {
        search(sink, request, parent, response(1));
    }

    /** As above, with the response that the search got, which is released once the sink has handled it. */
    private static void search(QueryCaptureSink sink, SearchRequest request, TaskId parent, SearchResponse response) {
        Task task = new Task(1, "transport", TransportSearchAction.NAME, "", parent, Map.of(Task.X_OPAQUE_ID_HTTP_HEADER, "q7"));
        try {
            SearchCaptureContext context = new SearchCaptureContextBuilder(task, new NamedWriteableRegistry(List.of()), request).build(
                response
            );
            if (sink.isEnabled()) {
                sink.accept(context);
            }
        } finally {
            response.decRef();
        }
    }

    private static float[] randomVector(int dims) {
        float[] vector = new float[dims];
        for (int i = 0; i < dims; i++) {
            vector[i] = randomFloat();
        }
        return vector;
    }
}
