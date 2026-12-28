/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.xcontent.VectorFormat;
import org.elasticsearch.index.mapper.vectors.DecodedVector;
import org.elasticsearch.index.query.InnerHitBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.search.AbstractSearchTestCase;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.bucket.terms.SignificantTermsAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.terms.SignificantTextAggregationBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.collapse.CollapseBuilder;
import org.elasticsearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.elasticsearch.search.rescore.QueryRescorerBuilder;
import org.elasticsearch.search.retriever.KnnRetrieverBuilder;
import org.elasticsearch.search.retriever.StandardRetrieverBuilder;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.search.sort.NestedSortBuilder;
import org.elasticsearch.search.sort.ScriptSortBuilder;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.search.vectors.KnnVectorQueryBuilder;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class SearchCaptureContextTests extends AbstractSearchTestCase {

    private static final ToXContent.Params BASE64_PARAMS = new ToXContent.MapParams(
        Map.of(VectorFormat.PARAM, VectorFormat.BASE64.paramValue())
    );

    private static final float[] VECTOR = new float[] { 0.1f, -1.5f, 3.25f, 42.125f };

    private static SearchCaptureContext captureContext(SearchSourceBuilder source) {
        var task = new Task(randomNonNegativeLong(), "test", "test", "", TaskId.EMPTY_TASK_ID, Map.of());
        var request = new SearchRequest().source(source);
        return new SearchCaptureContext(task, new NamedWriteableRegistry(List.of()), request, 1L, new RuntimeException("test"));
    }

    public void testFailedSearchReportsTheLoadSoFar() {
        SearchLoadMetrics load = new SearchLoadMetrics(randomLongBetween(1, 1000), randomLongBetween(0, 1000), randomNonNegativeLong());
        DirectoryMetrics.Builder builder = new DirectoryMetrics.Builder();
        builder.add(SearchLoadMetrics.NAME, load);
        DirectoryMetrics soFar = builder.build();
        var task = new SearchTask(randomNonNegativeLong(), "test", "test", () -> "", TaskId.EMPTY_TASK_ID, Map.of());
        task.setDirectoryMetricsSoFar(() -> soFar);
        var context = new SearchCaptureContext(
            task,
            new NamedWriteableRegistry(List.of()),
            new SearchRequest(),
            1L,
            new RuntimeException()
        );
        assertEquals(load, context.getSearchLoad());
    }

    public void testFailedSearchWithoutSearchTaskReportsNoLoad() {
        assertNull(captureContext(new SearchSourceBuilder()).getSearchLoad());
    }

    public void testCancelledByCaller() {
        SearchTask task = new SearchTask(1, "test", TransportSearchAction.NAME, () -> "", TaskId.EMPTY_TASK_ID, Map.of());
        assertFalse(cancelledContext(task).isCancelled());
        TaskCancelHelper.cancel(task, "channel closed");
        assertTrue(cancelledContext(task).isCancelled());
    }

    public void testCancelledAfterShardFailure() {
        SearchTask task = new SearchTask(1, "test", TransportSearchAction.NAME, () -> "", TaskId.EMPTY_TASK_ID, Map.of());
        TaskCancelHelper.cancel(task, "Fatal failure during search: " + AbstractSearchAsyncAction.INTERNAL_PARTIAL_RESULTS_CANCEL_REASON);
        assertFalse(cancelledContext(task).isCancelled());
    }

    private static SearchCaptureContext cancelledContext(SearchTask task) {
        return new SearchCaptureContext(task, new NamedWriteableRegistry(List.of()), new SearchRequest(), 1L, new RuntimeException("test"));
    }

    /** Asserts the logged query holds the base64 form of the vector and not the numeric array form. */
    private static void assertBase64Vector(String query) {
        assertThat(query, containsString("\"" + DecodedVector.floatsToBase64(VECTOR) + "\""));
        assertThat(query, not(containsString("42.125")));
    }

    public void testTopLevelKnnQueryVectorIsBase64Encoded() {
        var source = new SearchSourceBuilder().knnSearch(List.of(new KnnSearchBuilder("field", VECTOR, 5, 10, null, null, null)));
        assertBase64Vector(captureContext(source).getQuery(BASE64_PARAMS));
    }

    public void testKnnQueryVectorIsBase64Encoded() {
        var source = new SearchSourceBuilder().query(new KnnVectorQueryBuilder("field", VECTOR, 5, 10, null, null, null));
        assertBase64Vector(captureContext(source).getQuery(BASE64_PARAMS));
    }

    public void testKnnRetrieverQueryVectorIsBase64Encoded() {
        var source = new SearchSourceBuilder().retriever(new KnnRetrieverBuilder("field", VECTOR, null, 5, 10, null, null, null));
        assertBase64Vector(captureContext(source).getQuery(BASE64_PARAMS));
    }

    public void testKnnInFilterAggregationIsBase64Encoded() {
        var knn = new KnnVectorQueryBuilder("field", VECTOR, 5, 10, null, null, null);
        var source = new SearchSourceBuilder().aggregation(AggregationBuilders.filter("agg", knn));
        assertBase64Vector(captureContext(source).getQuery(BASE64_PARAMS));
    }

    public void testStandardRetrieverKnnQueryIsBase64Encoded() {
        var knn = new KnnVectorQueryBuilder("field", VECTOR, 5, 10, null, null, null);
        var source = new SearchSourceBuilder().retriever(new StandardRetrieverBuilder(knn));
        assertBase64Vector(captureContext(source).getQuery(BASE64_PARAMS));
    }

    public void testRetrieverPreFilterKnnQueryIsBase64Encoded() {
        var knn = new KnnVectorQueryBuilder("field", VECTOR, 5, 10, null, null, null);
        var retriever = new StandardRetrieverBuilder(QueryBuilders.matchAllQuery());
        retriever.getPreFilterQueryBuilders().add(knn);
        assertBase64Vector(captureContext(new SearchSourceBuilder().retriever(retriever)).getQuery(BASE64_PARAMS));
    }

    public void testHighlightQueryKnnIsBase64Encoded() {
        var knn = new KnnVectorQueryBuilder("field", VECTOR, 5, 10, null, null, null);
        var source = new SearchSourceBuilder().highlighter(new HighlightBuilder().field("f").highlightQuery(knn));
        assertBase64Vector(captureContext(source).getQuery(BASE64_PARAMS));
    }

    public void testFieldSortNestedFilterKnnIsBase64Encoded() {
        var knn = new KnnVectorQueryBuilder("field", VECTOR, 5, 10, null, null, null);
        var sort = SortBuilders.fieldSort("nested.f").setNestedSort(new NestedSortBuilder("nested").setFilter(knn));
        assertBase64Vector(captureContext(new SearchSourceBuilder().sort(sort)).getQuery(BASE64_PARAMS));
    }

    public void testSignificantTermsBackgroundFilterKnnIsBase64Encoded() {
        var knn = new KnnVectorQueryBuilder("field", VECTOR, 5, 10, null, null, null);
        var agg = new SignificantTermsAggregationBuilder("agg").field("f").backgroundFilter(knn);
        assertBase64Vector(captureContext(new SearchSourceBuilder().aggregation(agg)).getQuery(BASE64_PARAMS));
    }

    public void testSignificantTextBackgroundFilterKnnIsBase64Encoded() {
        var knn = new KnnVectorQueryBuilder("field", VECTOR, 5, 10, null, null, null);
        var agg = new SignificantTextAggregationBuilder("agg", "f").backgroundFilter(knn);
        assertBase64Vector(captureContext(new SearchSourceBuilder().aggregation(agg)).getQuery(BASE64_PARAMS));
    }

    public void testNonVectorQueryIsUnaffected() {
        var source = new SearchSourceBuilder().query(QueryBuilders.matchAllQuery());
        assertThat(captureContext(source).getQuery(BASE64_PARAMS), containsString("match_all"));
    }

    public void testByteVectorIsStillHexEncoded() {
        var vector = VectorData.fromBytes(new byte[] { 1, 2, 3 });
        var source = new SearchSourceBuilder().knnSearch(List.of(new KnnSearchBuilder("field", vector, 5, 10, null, null, null)));
        assertThat(captureContext(source).getQuery(BASE64_PARAMS), containsString("\"010203\""));
    }

    /** Random request options and nested query locations must preserve everything except vector contents. */
    public void testRandomQueryVectorFormats() throws IOException {
        for (int location = 0; location < 12; location++) {
            var source = createSearchSourceBuilder();
            float[] vector = new float[randomIntBetween(2, 32)];
            for (int i = 0; i < vector.length; i++) {
                vector[i] = randomFloatBetween(10000f, 20000f, true);
            }
            QueryBuilder query = new KnnVectorQueryBuilder("vector", vector, 5, 10, null, null, null);
            for (int depth = randomIntBetween(0, 4); depth > 0; depth--) {
                query = randomBoolean() ? QueryBuilders.boolQuery().filter(query) : QueryBuilders.constantScoreQuery(query);
            }
            var highlight = new HighlightBuilder().field("text").highlightQuery(query);
            var nested = new NestedSortBuilder("nested.child").setFilter(query);
            for (int depth = randomIntBetween(1, 3); depth > 0; depth--) {
                nested = new NestedSortBuilder("nested").setNestedSort(nested);
            }
            switch (location) {
                case 0 -> source.query(query);
                case 1 -> source.postFilter(query);
                case 2 -> source.highlighter(highlight);
                case 3 -> source.addRescorer(new QueryRescorerBuilder(query));
                case 4 -> source.aggregation(AggregationBuilders.filter("vector_filter", query));
                case 5 -> source.aggregation(AggregationBuilders.topHits("vector_hits").highlighter(highlight));
                case 6 -> source.sort(SortBuilders.fieldSort("nested.value").setNestedSort(nested));
                case 7 -> source.sort(SortBuilders.geoDistanceSort("nested.point", 10, 20).setNestedSort(nested));
                case 8 -> source.sort(
                    SortBuilders.scriptSort(mockScript("1"), ScriptSortBuilder.ScriptSortType.NUMBER).setNestedSort(nested)
                );
                case 9 -> {
                    var collapse = new CollapseBuilder("group").setInnerHits(
                        new InnerHitBuilder().setName("hits").setHighlightBuilder(highlight)
                    );
                    for (int depth = randomIntBetween(1, 3); depth > 0; depth--) {
                        collapse = new CollapseBuilder("group").setInnerHits(
                            new InnerHitBuilder().setName("hits").setInnerCollapse(collapse)
                        );
                    }
                    source.collapse(collapse);
                }
                case 10 -> source.retriever(new StandardRetrieverBuilder(query));
                case 11 -> {
                    var retriever = new StandardRetrieverBuilder(QueryBuilders.matchAllQuery());
                    retriever.getPreFilterQueryBuilders().add(query);
                    source.retriever(retriever);
                }
                default -> throw new AssertionError(location);
            }
            String raw = captureContext(source).getQuery(ToXContent.EMPTY_PARAMS);
            for (float component : vector) {
                assertThat(raw, containsString(Float.toString(component)));
            }
            assertEquals(raw, captureContext(source).getQuery(new ToXContent.MapParams(Map.of(VectorFormat.PARAM, "raw"))));
            var params = new ToXContent.MapParams(Map.of(VectorFormat.PARAM, "elided"));
            String elided = captureContext(source).getQuery(params);
            for (float component : vector) {
                assertThat(elided, not(containsString(Float.toString(component))));
            }
            try (
                var rawParser = createParser(JsonXContent.jsonXContent, raw);
                var elidedParser = createParser(JsonXContent.jsonXContent, elided)
            ) {
                assertEquals("location " + location, elideVectors(rawParser.map()), elidedParser.map());
            }
        }
    }

    // Compare the complete JSON tree so removing a query, filter, or vector field cannot pass the test.
    private static Object elideVectors(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> result = new LinkedHashMap<>();
            for (var entry : map.entrySet()) {
                String key = (String) entry.getKey(); // JSON object keys are strings.
                result.put(
                    key,
                    key.equals("query_vector") ? (entry.getValue() instanceof List<?> ? List.of() : "") : elideVectors(entry.getValue())
                );
            }
            return result;
        }
        if (value instanceof List<?> list) {
            List<Object> result = new ArrayList<>();
            for (Object item : list) {
                result.add(elideVectors(item));
            }
            return result;
        }
        return value;
    }

}
