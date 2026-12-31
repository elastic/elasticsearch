/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.diversification;

import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.MockResolvedIndices;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.search.MultiSearchRequest;
import org.elasticsearch.action.search.MultiSearchResponse;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.TransportMultiSearchAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.Mapping;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.MetadataFieldMapper;
import org.elasticsearch.index.mapper.RootObjectMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.inference.VectorType;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.rank.RankDoc;
import org.elasticsearch.search.retriever.CompoundRetrieverBuilder;
import org.elasticsearch.search.retriever.RetrieverBuilder;
import org.elasticsearch.search.retriever.StandardRetrieverBuilder;
import org.elasticsearch.search.retriever.TestRetrieverBuilder;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.ScoreSortBuilder;
import org.elasticsearch.search.sort.ShardDocSortField;
import org.elasticsearch.search.vectors.TestQueryVectorBuilderPlugin;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterAware;
import org.junit.Assert;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;

public class DiversifyRetrieverBuilderTests extends ESTestCase {

    public void testValidate() {
        SearchSourceBuilder source = new SearchSourceBuilder();

        var retrieverWithZeroSize = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "test_field",
            10,
            0,
            new VectorData(getRandomFloatQueryVector()),
            null,
            0.3f
        );
        var validationZeroSize = retrieverWithZeroSize.validate(source, null, false, false);
        assertEquals(1, validationZeroSize.validationErrors().size());
        assertEquals(
            "[diversify] MMR result diversification [size] of 0 must be greater than zero",
            validationZeroSize.validationErrors().getFirst()
        );

        var retrieverWithNegativeSize = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "test_field",
            10,
            -1,
            new VectorData(getRandomFloatQueryVector()),
            null,
            0.3f
        );
        var validationNegativeSize = retrieverWithNegativeSize.validate(source, null, false, false);
        assertEquals(1, validationNegativeSize.validationErrors().size());
        assertEquals(
            "[diversify] MMR result diversification [size] of -1 must be greater than zero",
            validationNegativeSize.validationErrors().getFirst()
        );

        var retrieverWithLargeSize = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "test_field",
            10,
            20,
            new VectorData(getRandomFloatQueryVector()),
            null,
            0.3f
        );
        var validationSize = retrieverWithLargeSize.validate(source, null, false, false);
        assertEquals(1, validationSize.validationErrors().size());
        assertEquals(
            "[diversify] MMR result diversification [size] of 20 cannot be greater than the [rank_window_size] of 10",
            validationSize.validationErrors().getFirst()
        );

        int rankWindowSize = randomIntBetween(1, 20);
        Integer size = randomBoolean() ? null : randomIntBetween(1, rankWindowSize);

        // ensure lambda is within range and set
        var retrieverHighLambda = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "test_field",
            rankWindowSize,
            size,
            new VectorData(getRandomFloatQueryVector()),
            null,
            2.0f
        );
        var validationLambda = retrieverHighLambda.validate(source, null, false, false);
        assertEquals(1, validationLambda.validationErrors().size());
        assertEquals(
            "[diversify] MMR result diversification must have a [lambda] between 0.0 and 1.0. The value provided was 2.0",
            validationLambda.validationErrors().getFirst()
        );

        var retrieverLowLambda = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "test_field",
            rankWindowSize,
            size,
            new VectorData(getRandomFloatQueryVector()),
            null,
            -0.1f
        );
        validationLambda = retrieverLowLambda.validate(source, null, false, false);
        assertEquals(1, validationLambda.validationErrors().size());
        assertEquals(
            "[diversify] MMR result diversification must have a [lambda] between 0.0 and 1.0. The value provided was -0.1",
            validationLambda.validationErrors().getFirst()
        );

        var retrieverNullLambda = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "test_field",
            rankWindowSize,
            size,
            new VectorData(getRandomFloatQueryVector()),
            null,
            null
        );
        validationLambda = retrieverNullLambda.validate(source, null, false, false);
        assertEquals(1, validationLambda.validationErrors().size());
        assertEquals(
            "[diversify] MMR result diversification must have a [lambda] between 0.0 and 1.0. The value provided was null",
            validationLambda.validationErrors().getFirst()
        );

        var retrieverWithBothQueryVectorAndBuilder = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "test_field",
            rankWindowSize,
            size,
            new VectorData(getRandomFloatQueryVector()),
            new TestQueryVectorBuilderPlugin.TestQueryVectorBuilder(getRandomFloatQueryVector()),
            0.5f
        );
        var validationQueryVectors = retrieverWithBothQueryVectorAndBuilder.validate(source, null, false, false);
        assertEquals(1, validationQueryVectors.validationErrors().size());
        assertEquals(
            "[diversify] MMR result diversification can have one of [query_vector] or [query_vector_builder], but not both",
            validationQueryVectors.validationErrors().getFirst()
        );
    }

    public void testClone() {
        var original = createRandomRetriever();
        var clonedWithSameRetriever = original.clone(List.of(original.innerRetrievers().getFirst()), null);
        assertNotSame(original, clonedWithSameRetriever);
        assertTrue(original.doEquals(clonedWithSameRetriever));

        CompoundRetrieverBuilder.RetrieverSource newInnerRetriever = getInnerRetriever();
        var cloned = original.clone(List.of(newInnerRetriever), null);
        assertNotSame(original, cloned);
        assertFalse(original.doEquals(cloned));

        // make sure we have to have one and only one new inner retriever
        AssertionError exNoRetrievers = Assert.assertThrows(AssertionError.class, () -> original.clone(List.of(), null));
        assertEquals("ResultDiversificationRetrieverBuilder must have a single child retriever", exNoRetrievers.getMessage());

        AssertionError exTooMany = Assert.assertThrows(
            AssertionError.class,
            () -> original.clone(List.of(newInnerRetriever, newInnerRetriever), null)
        );
        assertEquals("ResultDiversificationRetrieverBuilder must have a single child retriever", exTooMany.getMessage());
    }

    public void testDoRewrite() {
        var queryRewriteContext = getQueryRewriteContext();
        var original = createRandomRetriever("dense_vector_field", 256);
        var rewritten = original.doRewrite(queryRewriteContext);
        assertSame(original, rewritten);
        assertCompoundRetriever(original, rewritten);

        float[] queryVectorToUse = getRandomFloatQueryVector(256);
        CompoundRetrieverBuilder.RetrieverSource innerRetriever = getInnerRetriever();

        var withQueryVectorBuilder = new DiversifyRetrieverBuilder(
            innerRetriever,
            ResultDiversificationType.MMR,
            "dense_vector_field",
            10,
            5,
            null,
            new TestQueryVectorBuilderPlugin.TestQueryVectorBuilder(queryVectorToUse),
            0.7f
        );
        var builderRewritten = (DiversifyRetrieverBuilder) withQueryVectorBuilder.doRewrite(queryRewriteContext);
        assertNotSame(withQueryVectorBuilder, builderRewritten);
        // should not be equal as the query vector should now be set from the builder
        assertNotEquals(withQueryVectorBuilder, builderRewritten);
        assertCompoundRetriever(withQueryVectorBuilder, builderRewritten);

        queryRewriteContext.executeAsyncActions(new ActionListener<Void>() {
            @Override
            public void onResponse(Void unused) {
                var withQueryVector = new DiversifyRetrieverBuilder(
                    innerRetriever,
                    ResultDiversificationType.MMR,
                    "dense_vector_field",
                    10,
                    5,
                    new VectorData(queryVectorToUse),
                    null,
                    0.7f
                );

                assertEquals(withQueryVector, builderRewritten);
            }

            @Override
            public void onFailure(Exception e) {
                fail(e);
            }
        });
    }

    public void testCreatesMinimalSubSearchSource() {
        var retriever = new DiversifyRetrieverBuilder(
            new CompoundRetrieverBuilder.RetrieverSource(new StandardRetrieverBuilder(new MatchAllQueryBuilder()), null),
            ResultDiversificationType.MMR,
            "dense_vector_field",
            10,
            3,
            new VectorData(getRandomFloatQueryVector(256)),
            null,
            0.3f
        );

        SetOnce<MultiSearchRequest> subSearchRequest = new SetOnce<>();
        RuntimeException expectedFailure = new RuntimeException("sub-searches are not executed by this test");
        try (var threadPool = createThreadPool()) {
            // capture the sub-searches instead of running them, as we are only interested in what they ask for
            var client = new NoOpClient(threadPool) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    assertEquals(TransportMultiSearchAction.TYPE, action);
                    subSearchRequest.set((MultiSearchRequest) request);
                    listener.onFailure(expectedFailure);
                }
            };

            // rewrite the same way the search action does, so that we assert on the requests that would actually be sent
            PlainActionFuture<RetrieverBuilder> future = new PlainActionFuture<>();
            Rewriteable.rewriteAndFetch(retriever, getQueryRewriteContext(client), future);
            assertTrue(future.isDone());
            assertSame(expectedFailure, expectThrows(RuntimeException.class, future::actionGet));
        }

        assertNotNull("the rewrite did not reach the sub-search", subSearchRequest.get());
        assertEquals(1, subSearchRequest.get().requests().size());
        SearchSourceBuilder source = subSearchRequest.get().requests().getFirst().source();

        // stored fields are disabled, which also suppresses _source on the data node
        assertNotNull(source.storedFields());
        assertFalse(source.storedFields().fetchFields());
        assertNull(source.fetchSource());

        assertEquals(Map.of("dense_vector_field", VectorType.DENSE_VECTOR), source.fetchEmbeddingsFields());
        // the sub-search sorts by _score, so hit scores come from the sort values and must not be re-computed in the fetch phase
        assertFalse(source.trackScores());
    }

    /**
     * With {@code _score} in the sort the coordinator takes hit scores from the sort values, so the sub-search must not set
     * {@code track_scores}: that would make the fetch phase re-run the query to re-score every hit.
     */
    public void testSubSearchDoesNotTrackScoresWhenSortedByScore() {
        SearchSourceBuilder source = new SearchSourceBuilder().sort(new ScoreSortBuilder())
            .sort(new FieldSortBuilder(FieldSortBuilder.SHARD_DOC_FIELD_NAME));
        assertFalse(newRetrieverForSourceTests().finalizeSourceBuilder(source).trackScores());
    }

    /** Without {@code _score} in the sort, scores are only available if tracked. */
    public void testSubSearchTracksScoresWhenNotSortedByScore() {
        SearchSourceBuilder source = new SearchSourceBuilder().sort(new FieldSortBuilder("price"))
            .sort(new FieldSortBuilder(FieldSortBuilder.SHARD_DOC_FIELD_NAME));
        assertTrue(newRetrieverForSourceTests().finalizeSourceBuilder(source).trackScores());
    }

    private static DiversifyRetrieverBuilder newRetrieverForSourceTests() {
        return new DiversifyRetrieverBuilder(
            new CompoundRetrieverBuilder.RetrieverSource(new StandardRetrieverBuilder(new MatchAllQueryBuilder()), null),
            ResultDiversificationType.MMR,
            "dense_vector_field",
            10,
            3,
            new VectorData(getRandomFloatQueryVector(256)),
            null,
            0.3f
        );
    }

    /**
     * The sub-search response may be delivered on a transport thread, so diversification must not run inline on it but be
     * forked to the search coordination pool instead. The response carries hits with vectors so that MMR really runs, and the
     * cancellation check, which MMR polls on every round, records the thread it is called on.
     */
    public void testCombinesResultsOnSearchCoordinationThread() {
        int dims = 256;
        var retriever = new DiversifyRetrieverBuilder(
            new CompoundRetrieverBuilder.RetrieverSource(new StandardRetrieverBuilder(new MatchAllQueryBuilder()), null),
            ResultDiversificationType.MMR,
            "dense_vector_field",
            10,
            3,
            new VectorData(getRandomFloatQueryVector(dims)),
            null,
            0.3f
        );

        SetOnce<String> completingThread = new SetOnce<>();
        List<String> checkingThreads = new CopyOnWriteArrayList<>();
        try (var threadPool = createThreadPool()) {
            // respond inline on the calling thread, which stands in for the transport thread delivering the response
            var client = new NoOpClient(threadPool) {
                @Override
                @SuppressWarnings("unchecked")
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    assertEquals(TransportMultiSearchAction.TYPE, action);
                    int numHits = 5;
                    SearchHit[] hits = new SearchHit[numHits];
                    for (int i = 0; i < numHits; i++) {
                        hits[i] = new SearchHit(i);
                        hits[i].score(numHits - i);
                        hits[i].setDocumentField(new DocumentField("dense_vector_field", List.of(getRandomFloatQueryVector(dims))));
                        hits[i].sortValues(
                            new Object[] { ShardDocSortField.encodeShardAndDoc(0, i) },
                            new DocValueFormat[] { DocValueFormat.RAW }
                        );
                    }
                    var searchHits = new SearchHits(hits, new TotalHits(numHits, TotalHits.Relation.EQUAL_TO), numHits);
                    SearchResponse searchResponse;
                    try {
                        searchResponse = SearchResponseUtils.successfulResponse(searchHits);
                    } finally {
                        searchHits.decRef();
                    }
                    var response = new MultiSearchResponse(
                        new MultiSearchResponse.Item[] { new MultiSearchResponse.Item(searchResponse, null) },
                        1L
                    );
                    ActionListener.respondAndRelease((ActionListener<MultiSearchResponse>) listener, response);
                }
            };

            var ctx = getQueryRewriteContext(client);
            ctx.setCancellationCheck(() -> checkingThreads.add(Thread.currentThread().getName()));
            PlainActionFuture<RetrieverBuilder> future = new PlainActionFuture<>();
            Rewriteable.rewriteAndFetch(retriever, ctx, future.delegateFailure((l, rewritten) -> {
                completingThread.set(Thread.currentThread().getName());
                l.onResponse(rewritten);
            }));
            assertNotNull(safeGet(future));
        }

        assertThat(completingThread.get(), containsString(ThreadPool.Names.SEARCH_COORDINATION));
        // two checks come from the compound retriever itself, the rest from MMR, which proves diversification ran
        assertThat(checkingThreads.size(), greaterThan(3));
        for (String thread : checkingThreads) {
            assertThat(thread, containsString(ThreadPool.Names.SEARCH_COORDINATION));
        }
    }

    /**
     * If the search is cancelled while the inner searches run, the combine step must be skipped and the cancellation passed back
     * to the caller as is rather than wrapped as a retriever failure.
     */
    public void testCancelledSearchSkipsCombine() {
        var retriever = new DiversifyRetrieverBuilder(
            new CompoundRetrieverBuilder.RetrieverSource(new StandardRetrieverBuilder(new MatchAllQueryBuilder()), null),
            ResultDiversificationType.MMR,
            "dense_vector_field",
            10,
            3,
            new VectorData(getRandomFloatQueryVector(256)),
            null,
            0.3f
        );

        var cancellation = new TaskCancelledException("task cancelled");
        try (var threadPool = createThreadPool()) {
            var client = new NoOpClient(threadPool) {
                @Override
                @SuppressWarnings("unchecked")
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    assertEquals(TransportMultiSearchAction.TYPE, action);
                    var response = new MultiSearchResponse(
                        new MultiSearchResponse.Item[] {
                            new MultiSearchResponse.Item(SearchResponseUtils.successfulResponse(SearchHits.EMPTY_WITH_TOTAL_HITS), null) },
                        1L
                    );
                    ActionListener.respondAndRelease((ActionListener<MultiSearchResponse>) listener, response);
                }
            };

            var ctx = getQueryRewriteContext(client);
            ctx.setCancellationCheck(() -> { throw cancellation; });
            var failure = safeAwaitFailure(
                TaskCancelledException.class,
                RetrieverBuilder.class,
                l -> Rewriteable.rewriteAndFetch(retriever, ctx, l)
            );
            assertSame(cancellation, failure);
        }
    }

    public void testMmrResultDiversification() {
        var queryRewriteContext = getQueryRewriteContext();
        var retriever = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "dense_vector_field",
            10,
            3,
            new VectorData(new float[] { 0.5f, 0.2f, 0.4f, 0.4f }),
            null,
            0.3f
        );

        // run the rewrite to set the internal diversification context
        retriever.doRewrite(queryRewriteContext);

        List<ScoreDoc[]> docs = new ArrayList<>();
        ScoreDoc[] hits = getTestSearchHits();
        docs.add(hits);

        try {
            var result = retriever.combineInnerRetrieverResults(docs, false);
            var explained = retriever.combineInnerRetrieverResults(docs, true);

            assertEquals(3, result.length);
            assertEquals(3, result[0].rank);
            assertEquals(4, result[1].rank);
            assertEquals(6, result[2].rank);
            assertEquals(result.length, explained.length);
            for (int i = 0; i < result.length; i++) {
                assertEquals(result[i].doc, explained[i].doc);
                assertEquals(result[i].shardIndex, explained[i].shardIndex);
                assertEquals(result[i].score, explained[i].score, 0f);
                Explanation explanation = explained[i].explain(new Explanation[0], new String[0]);
                assertEquals(i + 1, explanation.getValue());
                assertThat(explanation.getDescription(), containsString("rank [" + (i + 1) + "]"));
            }

            var retrieverWithoutRewrite = new DiversifyRetrieverBuilder(
                getInnerRetriever(),
                ResultDiversificationType.MMR,
                "dense_vector_field",
                10,
                3,
                new VectorData(new float[] { 0.5f, 0.2f, 0.4f, 0.4f }),
                null,
                0.3f
            );

            retrieverWithoutRewrite.doRewrite(queryRewriteContext);

            var emptyDocs = retrieverWithoutRewrite.combineInnerRetrieverResults(List.of(), false);
            assertEquals(0, emptyDocs.length);

            docs.add(hits);
            ElasticsearchStatusException exMultipleDocs = assertThrows(
                ElasticsearchStatusException.class,
                () -> retrieverWithoutRewrite.combineInnerRetrieverResults(docs, false)
            );
            assertEquals("rank results must have only one result set", exMultipleDocs.getMessage());
            assertEquals(400, exMultipleDocs.status().getStatus());
        } finally {
            cleanDocsAndHits(docs, hits);
        }
    }

    public void testMmrResultDiversificationStopsWhenCancelled() {
        var retriever = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "dense_vector_field",
            10,
            3,
            new VectorData(new float[] { 0.5f, 0.2f, 0.4f, 0.4f }),
            null,
            0.3f
        );
        retriever.doRewrite(getQueryRewriteContext());

        List<ScoreDoc[]> docs = new ArrayList<>();
        ScoreDoc[] hits = getTestSearchHits();
        docs.add(hits);

        expectThrows(TaskCancelledException.class, () -> retriever.combineInnerRetrieverResults(docs, false, () -> {
            throw new TaskCancelledException("cancelled");
        }));

        cleanDocsAndHits(docs, hits);
    }

    public void testThrowsExceptionOnBadFieldTypes() {
        var queryRewriteContext = getQueryRewriteContext();
        var retriever = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "dense_vector_field",
            10,
            3,
            new VectorData(new float[] { 0.5f, 0.2f, 0.4f, 0.4f }),
            null,
            0.3f
        );

        // run the rewrite to set the internal diversification context
        retriever.doRewrite(queryRewriteContext);

        List<ScoreDoc[]> docs = new ArrayList<>();
        ScoreDoc[] hits = getTestNonVectorSearchHits();
        docs.add(hits);

        RankDoc[] results = retriever.combineInnerRetrieverResults(docs, false);
        assertEquals(0, results.length);

        cleanDocsAndHits(docs, hits);

        ScoreDoc[] hitsWithNoValues = getTestSearchHitsWithNoValues();
        docs.add(hitsWithNoValues);

        RankDoc[] resultsWithNoValues = retriever.combineInnerRetrieverResults(docs, false);
        assertEquals(0, resultsWithNoValues.length);

        cleanDocsAndHits(docs, hitsWithNoValues);
    }

    public void testCombineInnerRetrieverResultsWithAllMissingVectors() {
        var queryRewriteContext = getQueryRewriteContext();
        var retriever = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "rgb_vector",
            10,
            3,
            new VectorData(new float[] { 0.5f, 0.2f, 0.4f, 0.4f }),
            null,
            0.5f
        );

        retriever.doRewrite(queryRewriteContext);

        List<ScoreDoc[]> docs = new ArrayList<>();
        ScoreDoc[] hits = new DiversifyRetrieverBuilder.RankDocWithSearchHit[] { getTestSearchHitWithNoValue(1, 90002, 1.0f) };
        docs.add(hits);

        try {
            RankDoc[] results = retriever.combineInnerRetrieverResults(docs, false);
            assertEquals(0, results.length);
        } finally {
            cleanDocsAndHits(docs, hits);
        }
    }

    public void testCombineInnerRetrieverResultsDropsMissingVectorDocs() {
        var queryRewriteContext = getQueryRewriteContext();
        var retriever = new DiversifyRetrieverBuilder(
            getInnerRetriever(),
            ResultDiversificationType.MMR,
            "dense_vector_field",
            10,
            10,
            new VectorData(new float[] { 0.5f, 0.2f, 0.4f, 0.4f }),
            null,
            0.5f
        );

        retriever.doRewrite(queryRewriteContext);

        List<ScoreDoc[]> docs = new ArrayList<>();
        ScoreDoc[] hits = new DiversifyRetrieverBuilder.RankDocWithSearchHit[] {
            getTestSearchHitWithNoValue(1, 90002, 1.0f),
            getTestSearchHit(2, 4, 4.0f, new float[] { 0.5f, 0.2f, 0.4f, 0.4f }) };
        docs.add(hits);

        try {
            RankDoc[] results = retriever.combineInnerRetrieverResults(docs, false);
            assertEquals(1, results.length);
        } finally {
            cleanDocsAndHits(docs, hits);
        }
    }

    private void cleanDocsAndHits(List<ScoreDoc[]> docs, ScoreDoc[] hits) {
        docs.clear();
        for (ScoreDoc hit : hits) {
            ((DiversifyRetrieverBuilder.RankDocWithSearchHit) hit).hit().decRef();
        }
        Arrays.fill(hits, null);
    }

    private ScoreDoc[] getTestSearchHits() {
        return new DiversifyRetrieverBuilder.RankDocWithSearchHit[] {
            getTestSearchHit(1, 1, 2.0f, new float[] { 0.4f, 0.2f, 0.4f, 0.4f }),
            getTestSearchHit(2, 2, 1.8f, new float[] { 0.4f, 0.2f, 0.3f, 0.3f }),
            getTestSearchHit(3, 0, 1.8f, new float[] { 0.4f, 0.1f, 0.3f, 0.3f }),
            getTestSearchHit(4, 0, 1.0f, new float[] { 0.1f, 0.9f, 0.5f, 0.9f }),
            getTestSearchHit(5, 1, 0.8f, new float[] { 0.1f, 0.9f, 0.5f, 0.9f }),
            getTestSearchHit(6, 1, 0.8f, new float[] { 0.05f, 0.05f, 0.05f, 0.05f }) };
    }

    private ScoreDoc[] getTestNonVectorSearchHits() {
        return new DiversifyRetrieverBuilder.RankDocWithSearchHit[] {
            getTestNonVectorSearchHit(1, 1, 2.0f),
            getTestNonVectorSearchHit(2, 2, 1.8f),
            getTestNonVectorSearchHit(3, 1, 1.8f) };
    }

    private ScoreDoc[] getTestSearchHitsWithNoValues() {
        return new DiversifyRetrieverBuilder.RankDocWithSearchHit[] {
            getTestSearchHitWithNoValue(1, 1, 2.0f),
            getTestSearchHitWithNoValue(2, 1, 1.8f),
            getTestSearchHitWithNoValue(3, 1, 1.8f) };
    }

    private DiversifyRetrieverBuilder.RankDocWithSearchHit getTestSearchHit(int rank, int docId, float score, float[] value) {
        SearchHit hit = new SearchHit(docId);
        hit.setDocumentField(new DocumentField("dense_vector_field", List.of(value)));
        DiversifyRetrieverBuilder.RankDocWithSearchHit doc = new DiversifyRetrieverBuilder.RankDocWithSearchHit(docId, score, 1, hit);
        doc.rank = rank;
        return doc;
    }

    private DiversifyRetrieverBuilder.RankDocWithSearchHit getTestNonVectorSearchHit(int rank, int docId, float score) {
        SearchHit hit = new SearchHit(docId);
        Object value = randomBoolean() ? randomAlphanumericOfLength(16) : generateRandomStringArray(8, 16, false);
        hit.setDocumentField(new DocumentField("dense_vector_field", List.of(value)));
        DiversifyRetrieverBuilder.RankDocWithSearchHit doc = new DiversifyRetrieverBuilder.RankDocWithSearchHit(docId, score, 1, hit);
        doc.rank = rank;
        return doc;
    }

    private DiversifyRetrieverBuilder.RankDocWithSearchHit getTestSearchHitWithNoValue(int rank, int docId, float score) {
        SearchHit hit = new SearchHit(docId);
        DiversifyRetrieverBuilder.RankDocWithSearchHit doc = new DiversifyRetrieverBuilder.RankDocWithSearchHit(docId, score, 1, hit);
        doc.rank = rank;
        return doc;
    }

    protected void assertCompoundRetriever(DiversifyRetrieverBuilder originalRetriever, RetrieverBuilder rewrittenRetriever) {
        assertTrue(rewrittenRetriever instanceof DiversifyRetrieverBuilder);
        DiversifyRetrieverBuilder actualRetrieverBuilder = (DiversifyRetrieverBuilder) rewrittenRetriever;
        assertEquals(originalRetriever.rankWindowSize(), actualRetrieverBuilder.rankWindowSize());
    }

    private static DiversifyRetrieverBuilder createRandomRetriever() {
        return createRandomRetriever(null, null);
    }

    private static DiversifyRetrieverBuilder createRandomRetriever(@Nullable String fieldName, @Nullable Integer vectorDimensions) {
        String field = fieldName == null ? "test_field" : fieldName;
        int rankWindowSize = randomIntBetween(1, 20);
        Integer size = randomBoolean() ? null : randomIntBetween(1, 20);

        VectorData queryVector = vectorDimensions == null
            ? randomBoolean() ? new VectorData(getRandomFloatQueryVector()) : null
            : new VectorData(getRandomFloatQueryVector(vectorDimensions));
        Float lambda = randomFloatBetween(0.0f, 1.0f, true);
        CompoundRetrieverBuilder.RetrieverSource innerRetriever = getInnerRetriever();
        return new DiversifyRetrieverBuilder(
            innerRetriever,
            ResultDiversificationType.MMR,
            field,
            rankWindowSize,
            size,
            queryVector,
            null,
            lambda
        );
    }

    private static CompoundRetrieverBuilder.RetrieverSource getInnerRetriever() {
        return new CompoundRetrieverBuilder.RetrieverSource(TestRetrieverBuilder.createRandomTestRetrieverBuilder(), null);
    }

    private static float[] getRandomFloatQueryVector() {
        return getRandomFloatQueryVector(null);
    }

    private static float[] getRandomFloatQueryVector(@Nullable Integer vectorDimensions) {
        int vectorSize = vectorDimensions == null ? randomIntBetween(5, 256) : vectorDimensions;
        float[] queryVector = new float[vectorSize];
        for (int i = 0; i < queryVector.length; i++) {
            queryVector[i] = randomFloatBetween(0.0f, 1.0f, true);
        }
        return queryVector;
    }

    private static ResolvedIndices createMockResolvedIndices(Map<String, List<String>> localIndexDenseVectorFields) {
        Map<Index, IndexMetadata> indexMetadata = new HashMap<>();

        for (var indexEntry : localIndexDenseVectorFields.entrySet()) {
            String indexName = indexEntry.getKey();
            List<String> denseVectorFields = indexEntry.getValue();

            Index index = new Index(indexName, randomAlphaOfLength(10));

            IndexMetadata.Builder indexMetadataBuilder = IndexMetadata.builder(index.getName())
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                        .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
                )
                .numberOfShards(1)
                .numberOfReplicas(0);

            List<String> denseVectorFieldsList = new ArrayList<>();
            for (String denseVectorField : denseVectorFields) {
                denseVectorFieldsList.add(
                    String.format(Locale.ROOT, "\"%s\": { \"type\": \"dense_vector\", \"dims\": 256 }", denseVectorField)
                );
            }
            String mapping = String.format(Locale.ROOT, "{ \"properties\": {%s}}", String.join(",", denseVectorFieldsList));
            indexMetadataBuilder.putMapping(mapping);
            indexMetadata.put(index, indexMetadataBuilder.build());
        }

        Map<String, OriginalIndices> remoteIndices = new HashMap<>();
        return new MockResolvedIndices(
            remoteIndices,
            new OriginalIndices(localIndexDenseVectorFields.keySet().toArray(new String[0]), IndicesOptions.DEFAULT),
            indexMetadata
        );
    }

    private QueryRewriteContext getQueryRewriteContext() {
        return getQueryRewriteContext(null);
    }

    private QueryRewriteContext getQueryRewriteContext(Client client) {
        final String indexName = "test-index";
        final List<String> testDenseVectorFields = List.of("dense_vector_field");
        final ResolvedIndices resolvedIndices = createMockResolvedIndices(Map.of(indexName, testDenseVectorFields));
        final Index localIndex = resolvedIndices.getConcreteLocalIndices()[0];
        final Predicate<String> nameMatcher = testDenseVectorFields::contains;
        final MappingLookup mappingLookup = MappingLookup.fromMapping(getTestMapping(), randomFrom(IndexMode.availableModes()));

        var indexMetadata = IndexMetadata.builder("index")
            .settings(
                indexSettings(IndexVersion.current(), 1, 1).put(
                    Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build()
                )
            )
            .build();

        return new QueryRewriteContext(
            parserConfig(),
            client,
            null,
            null,
            mappingLookup,
            Collections.emptyMap(),
            new IndexSettings(indexMetadata, Settings.EMPTY),
            TransportVersion.current(),
            RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
            localIndex,
            nameMatcher,
            null,
            null,
            () -> false,
            null,
            resolvedIndices,
            new PointInTimeBuilder(new BytesArray("pitid")),
            null,
            null,
            false,
            false
        );
    }

    private Mapping getTestMapping() {
        SourceFieldMapper sourceMapper = new SourceFieldMapper.Builder(null, Settings.EMPTY, false, false, false).setSynthetic().build();
        RootObjectMapper root = new RootObjectMapper.Builder("_doc").add(
            new DenseVectorFieldMapper.Builder(
                "dense_vector_field",
                IndexVersion.current(),
                IndexMode.STANDARD,
                false,
                false,
                List.of(),
                false
            )
        ).build(MapperBuilderContext.root(true, false));

        return new Mapping(root, new MetadataFieldMapper[] { sourceMapper }, Map.of());
    }
}
