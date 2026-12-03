/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.queries;

import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.mapper.IndexFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.TermsQueryBuilder;
import org.elasticsearch.inference.DataFormat;
import org.elasticsearch.inference.DataType;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.inference.MinimalServiceSettings;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.plugins.internal.rewriter.QueryRewriteInterceptor;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.vectors.KnnVectorQueryBuilder;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.xpack.core.XPackPlugin;
import org.elasticsearch.xpack.core.inference.results.EmbeddingByteResults;
import org.elasticsearch.xpack.core.inference.results.EmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingByteResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.core.ml.search.SparseVectorQueryBuilder;
import org.elasticsearch.xpack.core.ml.search.TokenPruningConfigTests;
import org.elasticsearch.xpack.core.ml.vectors.TextEmbeddingQueryVectorBuilder;
import org.elasticsearch.xpack.inference.InferenceException;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper;
import org.elasticsearch.xpack.inference.mapper.SemanticTextField;
import org.elasticsearch.xpack.inference.vectors.EmbeddingQueryVectorBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.elasticsearch.transport.RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
import static org.elasticsearch.xpack.core.inference.action.GetInferenceFieldsInternalAction.GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV;
import static org.elasticsearch.xpack.core.inference.action.GetInferenceFieldsInternalAction.GET_INFERENCE_FIELDS_EMBEDDING_INPUT_TV;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class InterceptedInferenceKnnVectorQueryBuilderTests extends AbstractInterceptedInferenceQueryBuilderTestCase<
    KnnVectorQueryBuilder> {

    private static final TransportVersion NEW_SEMANTIC_QUERY_INTERCEPTORS = TransportVersion.fromName("new_semantic_query_interceptors");

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        List<Plugin> plugins = new ArrayList<>(super.getPlugins());
        plugins.add(new FakeMlPlugin());
        plugins.add(new XPackPlugin(Settings.EMPTY));
        return plugins;
    }

    @Override
    protected KnnVectorQueryBuilder createQueryBuilder(String field, boolean explicitInferenceId) {
        return new KnnVectorQueryBuilder(
            field,
            new TextEmbeddingQueryVectorBuilder(explicitInferenceId ? DENSE_INFERENCE_ID : null, "foo"),
            30,
            200,
            30f,
            0.2f
        ).boost(randomFloatBetween(0.1f, 4.0f, true))
            .queryName(randomAlphanumericOfLength(5))
            .addFilterQuery(new TermsQueryBuilder(IndexFieldMapper.NAME, randomAlphanumericOfLength(5)));
    }

    @Override
    protected InterceptedInferenceQueryBuilder<KnnVectorQueryBuilder> createInterceptedQueryBuilder(
        KnnVectorQueryBuilder originalQuery,
        Map<FullyQualifiedInferenceId, InferenceResults> inferenceResultsMap
    ) {
        return new InterceptedInferenceKnnVectorQueryBuilder(originalQuery, inferenceResultsMap);
    }

    @Override
    protected List<QueryRewriteInterceptor> createQueryRewriteInterceptors() {
        return List.of(
            new SemanticKnnVectorQueryRewriteInterceptor(),
            new SemanticMatchQueryRewriteInterceptor(),
            new SemanticSparseVectorQueryRewriteInterceptor()
        );
    }

    @Override
    protected TransportVersion getMinimalSupportedVersion() {
        return createQueryBuilder("foo").getMinimalSupportedVersion();
    }

    @Override
    protected void assertCoordinatorNodeRewriteOnInferenceField(
        QueryBuilder original,
        QueryBuilder rewritten,
        TransportVersion transportVersion,
        QueryRewriteContext queryRewriteContext
    ) {
        assertThat(original, instanceOf(KnnVectorQueryBuilder.class));
        if (transportVersion.supports(NEW_SEMANTIC_QUERY_INTERCEPTORS)) {
            assertThat(rewritten, instanceOf(InterceptedInferenceKnnVectorQueryBuilder.class));

            // Rewrite the original query to populate the query vector
            QueryBuilder originalWithQueryVector = rewriteAndFetch(original, queryRewriteContext);

            InterceptedInferenceKnnVectorQueryBuilder intercepted = (InterceptedInferenceKnnVectorQueryBuilder) rewritten;
            assertThat(intercepted.originalQuery, equalTo(originalWithQueryVector));
            assertThat(intercepted.inferenceResultsMap, notNullValue());
            assertThat(intercepted.inferenceResultsMap.isEmpty(), is(true));
        } else {
            // Rewrite using the query rewrite context to populate the inference results
            @SuppressWarnings("deprecation")
            QueryBuilder expectedLegacyIntercepted = new LegacySemanticKnnVectorQueryRewriteInterceptor().interceptAndRewrite(
                queryRewriteContext,
                original
            );
            QueryBuilder expectedLegacyRewritten = rewriteAndFetch(expectedLegacyIntercepted, queryRewriteContext);
            assertThat(rewritten, equalTo(expectedLegacyRewritten));
        }
    }

    @Override
    protected void assertCoordinatorNodeRewriteOnNonInferenceField(QueryBuilder original, QueryBuilder rewritten) {
        assertThat(original, instanceOf(KnnVectorQueryBuilder.class));
        assertThat(rewritten, instanceOf(KnnVectorQueryBuilder.class));
        KnnVectorQueryBuilder originalKnn = (KnnVectorQueryBuilder) original;
        KnnVectorQueryBuilder intercepted = (KnnVectorQueryBuilder) rewritten;

        VectorData interceptedQueryVector = intercepted.queryVector();
        assertThat(interceptedQueryVector, notNullValue());
        assertThat(interceptedQueryVector.floatVector().length, equalTo(DENSE_INFERENCE_ID_SETTINGS.dimensions()));

        // The rewrite replaced the query vector builder with a query vector, so we can't directly compare the original query to the
        // rewritten one. Make a version of the original with the query vector that we can use for comparison.
        KnnVectorQueryBuilder originalKnnWithQueryVector = new KnnVectorQueryBuilder(
            originalKnn.getFieldName(),
            interceptedQueryVector,
            originalKnn.k(),
            originalKnn.numCands(),
            originalKnn.visitPercentage(),
            originalKnn.rescoreVectorBuilder(),
            originalKnn.getVectorSimilarity()
        ).boost(originalKnn.boost()).queryName(originalKnn.queryName()).addFilterQueries(originalKnn.filterQueries());
        assertThat(intercepted, equalTo(originalKnnWithQueryVector));
    }

    public void testInterceptAndRewrite() throws Exception {
        final String field = "test_field";
        final TestIndex testIndex1 = new TestIndex("test-index-1", Map.of(field, DENSE_INFERENCE_ID), Map.of());
        final TestIndex testIndex2 = new TestIndex(
            "test-index-2",
            Map.of(),
            Map.of(
                field,
                Map.of(
                    "type",
                    "dense_vector",
                    "element_type",
                    DENSE_INFERENCE_ID_SETTINGS.elementType().toString(),
                    "dims",
                    DENSE_INFERENCE_ID_SETTINGS.dimensions()
                )
            )
        );
        final KnnVectorQueryBuilder knnQuery = new KnnVectorQueryBuilder(
            field,
            new TextEmbeddingQueryVectorBuilder(DENSE_INFERENCE_ID, "foo"),
            50,
            500,
            50f,
            null
        ).boost(3.0f).queryName("bar").addFilterQuery(new TermsQueryBuilder(IndexFieldMapper.NAME, "test-index-*"));

        // Perform coordinator node rewrite
        QueryRewriteContext queryRewriteContext = createQueryRewriteContext(
            Map.of(testIndex1.name(), testIndex1.semanticTextFields(), testIndex2.name(), testIndex2.semanticTextFields()),
            Map.of(),
            TransportVersion.current(),
            null
        );
        queryRewriteContext = instrumentQueryRewriteContext(queryRewriteContext, assertSingleUniqueAsyncAction(queryRewriteContext));

        QueryBuilder coordinatorRewritten = rewriteAndFetch(knnQuery, queryRewriteContext);

        // Use a serialization cycle to strip InterceptedQueryBuilderWrapper
        coordinatorRewritten = copyNamedWriteable(coordinatorRewritten, writableRegistry(), QueryBuilder.class);
        VectorData queryVector = assertQueryIsInterceptedKnnWithValidResults(coordinatorRewritten);

        // Perform data node rewrite on test index 1
        final QueryRewriteContext indexMetadataContextTestIndex1 = createIndexMetadataContext(
            testIndex1.name(),
            testIndex1.semanticTextFields(),
            testIndex1.nonInferenceFields()
        );
        QueryBuilder dataRewrittenTestIndex1 = rewriteAndFetch(coordinatorRewritten, indexMetadataContextTestIndex1);
        NestedQueryBuilder expectedDataRewrittenTestIndex1 = buildExpectedNestedQuery(
            knnQuery,
            queryVector,
            indexMetadataContextTestIndex1
        );
        assertThat(dataRewrittenTestIndex1, equalTo(expectedDataRewrittenTestIndex1));

        // Perform data node rewrite on test index 2
        final QueryRewriteContext indexMetadataContextTestIndex2 = createIndexMetadataContext(
            testIndex2.name(),
            testIndex2.semanticTextFields(),
            testIndex2.nonInferenceFields()
        );
        QueryBuilder dataRewrittenTestIndex2 = rewriteAndFetch(coordinatorRewritten, indexMetadataContextTestIndex2);
        QueryBuilder expectedDataRewrittenTestIndex2 = buildExpectedKnnQuery(knnQuery, queryVector, indexMetadataContextTestIndex2);
        assertThat(dataRewrittenTestIndex2, equalTo(expectedDataRewrittenTestIndex2));
    }

    public void testInterceptAndRewriteSemanticField() throws Exception {
        final String field = "test_field";
        final TestIndex testIndex = new TestIndex("test-index-1", Map.of(field, EMBEDDING_INFERENCE_ID), Map.of());
        final KnnVectorQueryBuilder knnQuery = new KnnVectorQueryBuilder(
            field,
            new EmbeddingQueryVectorBuilder(EMBEDDING_INFERENCE_ID, new InferenceStringGroup("foo"), null),
            50,
            500,
            50f,
            null
        ).boost(3.0f).queryName("bar").addFilterQuery(new TermsQueryBuilder(IndexFieldMapper.NAME, "test-index-*"));

        // Perform coordinator node rewrite
        QueryRewriteContext queryRewriteContext = createQueryRewriteContext(
            Map.of(testIndex.name(), testIndex.semanticTextFields()),
            Map.of(),
            TransportVersion.current(),
            null
        );
        queryRewriteContext = instrumentQueryRewriteContext(queryRewriteContext, assertSingleUniqueAsyncAction(queryRewriteContext));

        QueryBuilder coordinatorRewritten = rewriteAndFetch(knnQuery, queryRewriteContext);

        // Use a serialization cycle to strip InterceptedQueryBuilderWrapper
        coordinatorRewritten = copyNamedWriteable(coordinatorRewritten, writableRegistry(), QueryBuilder.class);
        VectorData queryVector = assertQueryIsInterceptedKnnWithValidResults(coordinatorRewritten);

        // Perform data node rewrite using a semantic field (not semantic_text)
        final QueryRewriteContext indexMetadataContextSemanticField = createIndexMetadataContext(
            testIndex.name(),
            testIndex.semanticTextFields(),
            testIndex.nonInferenceFields(),
            SemanticFieldMapper.CONTENT_TYPE
        );
        QueryBuilder dataRewrittenSemanticField = rewriteAndFetch(coordinatorRewritten, indexMetadataContextSemanticField);
        NestedQueryBuilder expectedDataRewritten = buildExpectedNestedQuery(knnQuery, queryVector, indexMetadataContextSemanticField);
        assertThat(dataRewrittenSemanticField, equalTo(expectedDataRewritten));
    }

    public void testRewriteSearchRequestOnNonInferenceField() throws Exception {
        final String field = "test_field";
        final TestIndex testIndex = new TestIndex(
            "test-index",
            Map.of(),
            Map.of(
                field,
                Map.of(
                    "type",
                    "dense_vector",
                    "element_type",
                    DENSE_INFERENCE_ID_SETTINGS.elementType().toString(),
                    "dims",
                    DENSE_INFERENCE_ID_SETTINGS.dimensions()
                )
            )
        );
        final KnnVectorQueryBuilder knnQuery = new KnnVectorQueryBuilder(
            field,
            new TextEmbeddingQueryVectorBuilder(DENSE_INFERENCE_ID, "foo"),
            50,
            500,
            50f,
            null
        );

        // Search request rewriting has a small quirk: it internally calls Rewriteable.rewrite on the queries in the request
        // (see SearchSourceBuilder#rewrite), which allows rewrite logic that doesn't depend on executing async actions to "run ahead" of
        // logic that does. In the case of knn queries that only target local non-inference fields, this allows the logic that determines
        // that the query doesn't need to be intercepted to outpace the query vector builder handling logic, which depends on async actions
        // to complete. The end result is that we can determine that the query doesn't need to be intercepted before the query vector
        // builder is converted to a query vector. This test verifies that this case does not result in an orphaned unique async action
        // consumer.
        SearchRequest searchRequest = new SearchRequest();
        searchRequest.source(new SearchSourceBuilder().query(knnQuery));

        // Perform coordinator node rewrite
        QueryRewriteContext queryRewriteContext = createQueryRewriteContext(
            Map.of(testIndex.name(), testIndex.semanticTextFields()),
            Map.of(),
            TransportVersion.current(),
            null
        );
        queryRewriteContext = instrumentQueryRewriteContext(queryRewriteContext, assertSingleUniqueAsyncAction(queryRewriteContext));

        SearchRequest coordinatorRewritten = rewriteAndFetch(searchRequest, queryRewriteContext);
        QueryBuilder coordinatorRewrittenQuery = coordinatorRewritten.source().query();

        // Use a serialization cycle to strip InterceptedQueryBuilderWrapper
        coordinatorRewrittenQuery = copyNamedWriteable(coordinatorRewrittenQuery, writableRegistry(), QueryBuilder.class);
        assertThat(coordinatorRewrittenQuery, instanceOf(KnnVectorQueryBuilder.class));

        KnnVectorQueryBuilder coordinatorRewrittenKnn = (KnnVectorQueryBuilder) coordinatorRewrittenQuery;
        assertThat(coordinatorRewrittenKnn.queryVector(), notNullValue());
    }

    public void testCoordinatorNodeRewrite_GivenKnnQueryWithSemanticFilters_ShouldInterceptFilters() throws Exception {
        final String denseField1 = "dense_field_1";
        final String denseField2 = "dense_field_2";
        final String sparseField = "sparse_field";
        final TestIndex testIndex = new TestIndex(
            "test-index",
            Map.of(denseField1, DENSE_INFERENCE_ID, denseField2, DENSE_INFERENCE_ID, sparseField, SPARSE_INFERENCE_ID),
            Map.of()
        );
        final KnnVectorQueryBuilder knnQuery = new KnnVectorQueryBuilder(
            denseField1,
            new TextEmbeddingQueryVectorBuilder(DENSE_INFERENCE_ID, "foo"),
            50,
            500,
            50f,
            null
        ).boost(3.0f)
            .queryName("bar")
            .addFilterQuery(
                QueryBuilders.boolQuery()
                    .filter(
                        new KnnVectorQueryBuilder(
                            denseField2,
                            new TextEmbeddingQueryVectorBuilder(DENSE_INFERENCE_ID, "some query"),
                            50,
                            500,
                            50f,
                            null
                        )
                    )
            )
            .addFilterQuery(
                new KnnVectorQueryBuilder(
                    denseField2,
                    new TextEmbeddingQueryVectorBuilder(DENSE_INFERENCE_ID, "some query"),
                    50,
                    500,
                    50f,
                    null
                ).addFilterQuery(
                    new SparseVectorQueryBuilder(
                        sparseField,
                        null,
                        SPARSE_INFERENCE_ID,
                        "some other query",
                        randomBoolean(),
                        TokenPruningConfigTests.testInstance()
                    )
                )
            )
            .addFilterQuery(new MatchQueryBuilder(sparseField, "some other query"));

        // Perform coordinator node rewrite
        final QueryRewriteContext queryRewriteContext = createQueryRewriteContext(
            Map.of(testIndex.name(), testIndex.semanticTextFields()),
            Map.of(),
            TransportVersion.current(),
            null
        );
        QueryBuilder coordinatorRewritten = rewriteAndFetch(knnQuery, queryRewriteContext);

        // Use a serialization cycle to strip InterceptedQueryBuilderWrapper
        coordinatorRewritten = copyNamedWriteable(coordinatorRewritten, writableRegistry(), QueryBuilder.class);

        assertQueryIsInterceptedKnnWithValidResults(coordinatorRewritten);
        InterceptedInferenceKnnVectorQueryBuilder coordinatorIntercepted = (InterceptedInferenceKnnVectorQueryBuilder) coordinatorRewritten;
        assertThat(coordinatorIntercepted.originalQuery.filterQueries(), hasSize(3));

        // Assertions on first filter
        {
            assertThat(coordinatorIntercepted.originalQuery.filterQueries().get(0), instanceOf(BoolQueryBuilder.class));
            BoolQueryBuilder filter = (BoolQueryBuilder) coordinatorIntercepted.originalQuery.filterQueries().get(0);
            assertThat(filter.filter(), hasSize(1));
            assertQueryIsInterceptedKnnWithValidResults(filter.filter().get(0));
        }

        // Assertions on second filter
        {
            assertQueryIsInterceptedKnnWithValidResults(coordinatorIntercepted.originalQuery.filterQueries().get(1));
            InterceptedInferenceKnnVectorQueryBuilder filter =
                (InterceptedInferenceKnnVectorQueryBuilder) coordinatorIntercepted.originalQuery.filterQueries().get(1);
            assertThat(filter.originalQuery.filterQueries(), hasSize(1));
            assertQueryIsInterceptedSparseVectorWithValidResults(filter.originalQuery.filterQueries().get(0));
        }

        // Assertions on third filter
        {
            assertQueryIsInterceptedMatchWithValidResults(
                coordinatorIntercepted.originalQuery.filterQueries().get(2),
                Map.of(SPARSE_INFERENCE_ID, TextExpansionResults.class)
            );
        }
    }

    public void testCoordinatorNodeRewrite_GenericQueryVectorBuilder_Success() throws Exception {
        final String field = "test_field";
        final TestIndex testIndex1 = new TestIndex("test-index-1", Map.of(field, DENSE_INFERENCE_ID), Map.of());
        final TestIndex testIndex2 = new TestIndex(
            "test-index-2",
            Map.of(),
            Map.of(
                field,
                Map.of(
                    "type",
                    "dense_vector",
                    "element_type",
                    DENSE_INFERENCE_ID_SETTINGS.elementType().toString(),
                    "dims",
                    DENSE_INFERENCE_ID_SETTINGS.dimensions()
                )
            )
        );

        final float[] expectedQueryVector = new float[DENSE_INFERENCE_ID_SETTINGS.dimensions()];
        Arrays.fill(expectedQueryVector, 1.0f);

        final KnnVectorQueryBuilder knnQuery = new KnnVectorQueryBuilder(
            field,
            new GenericQueryVectorBuilder(expectedQueryVector),
            10,
            100,
            10f,
            null
        );

        final CheckedConsumer<List<TestIndex>, IOException> assertQueryInferenceField = (testIndices) -> {
            QueryRewriteContext queryRewriteContext = createQueryRewriteContext(testIndices, Map.of(), TransportVersion.current(), null);
            QueryBuilder coordinatorRewritten = rewriteAndFetch(knnQuery, queryRewriteContext);

            // Use a serialization cycle to strip InterceptedQueryBuilderWrapper
            coordinatorRewritten = copyNamedWriteable(coordinatorRewritten, writableRegistry(), QueryBuilder.class);
            VectorData vectorData = assertQueryIsInterceptedKnnWithValidResults(coordinatorRewritten);
            assertThat(vectorData.floatVector(), equalTo(expectedQueryVector));
        };

        final CheckedConsumer<List<TestIndex>, IOException> assertQueryDenseVectorField = (testIndices) -> {
            QueryRewriteContext queryRewriteContext = createQueryRewriteContext(testIndices, Map.of(), TransportVersion.current(), null);
            QueryBuilder coordinatorRewritten = rewriteAndFetch(knnQuery, queryRewriteContext);

            // Use a serialization cycle to strip InterceptedQueryBuilderWrapper
            coordinatorRewritten = copyNamedWriteable(coordinatorRewritten, writableRegistry(), QueryBuilder.class);
            assertThat(coordinatorRewritten, instanceOf(KnnVectorQueryBuilder.class));
            VectorData vectorData = ((KnnVectorQueryBuilder) coordinatorRewritten).queryVector();
            assertThat(vectorData.floatVector(), equalTo(expectedQueryVector));
        };

        assertQueryInferenceField.accept(List.of(testIndex1));
        assertQueryInferenceField.accept(List.of(testIndex1, testIndex2));
        assertQueryDenseVectorField.accept(List.of(testIndex2));
    }

    public void testCoordinatorNodeRewrite_GenericQueryVectorBuilder_Error() {
        final String field = "test_field";
        final TestIndex testIndex1 = new TestIndex("test-index-1", Map.of(field, DENSE_INFERENCE_ID), Map.of());
        final TestIndex testIndex2 = new TestIndex(
            "test-index-2",
            Map.of(),
            Map.of(
                field,
                Map.of(
                    "type",
                    "dense_vector",
                    "element_type",
                    DENSE_INFERENCE_ID_SETTINGS.elementType().toString(),
                    "dims",
                    DENSE_INFERENCE_ID_SETTINGS.dimensions()
                )
            )
        );

        final Exception genericQueryVectorBuilderError = new IllegalArgumentException("foo");
        final KnnVectorQueryBuilder knnQuery = new KnnVectorQueryBuilder(
            field,
            new GenericQueryVectorBuilder(genericQueryVectorBuilderError),
            10,
            100,
            10f,
            null
        );

        final Consumer<List<TestIndex>> assertQuery = (testIndices) -> {
            QueryRewriteContext queryRewriteContext = createQueryRewriteContext(testIndices, Map.of(), TransportVersion.current(), null);
            assertThrows(genericQueryVectorBuilderError.getClass(), () -> rewriteAndFetch(knnQuery, queryRewriteContext));
        };

        assertQuery.accept(List.of(testIndex1));
        assertQuery.accept(List.of(testIndex1, testIndex2));
        assertQuery.accept(List.of(testIndex2));
    }

    public void testCoordinatorNodeRewrite_CombineMultipleEmbeddings() throws Exception {
        final String inferenceId = randomAlphaOfLength(8);
        var multipleEmbeddings = new GenericDenseEmbeddingFloatResults(
            List.of(
                new EmbeddingFloatResults.Embedding(new float[] { 1.0f, 0.0f }),
                new EmbeddingFloatResults.Embedding(new float[] { 0.0f, 1.0f })
            )
        );

        CheckedBiConsumer<SimilarityMeasure, Double, Exception> assertCombined = (similarity, expectedValue) -> {
            MinimalServiceSettings endpoint = new MinimalServiceSettings(
                null,
                TaskType.EMBEDDING,
                2,
                similarity,
                DenseVectorFieldMapper.ElementType.FLOAT
            );
            QueryBuilder rewritten = coordinatorRewriteWithResults(inferenceId, endpoint, multipleEmbeddings);

            // Use a serialization cycle to strip InterceptedQueryBuilderWrapper
            rewritten = copyNamedWriteable(rewritten, writableRegistry(), QueryBuilder.class);
            assertThat(rewritten, instanceOf(InterceptedInferenceKnnVectorQueryBuilder.class));
            InterceptedInferenceKnnVectorQueryBuilder intercepted = (InterceptedInferenceKnnVectorQueryBuilder) rewritten;

            InferenceResults inferenceResults = intercepted.inferenceResultsMap.get(
                new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, inferenceId)
            );
            assertThat(inferenceResults, instanceOf(MlDenseEmbeddingResults.class));
            assertArrayEquals(
                new double[] { expectedValue, expectedValue },
                ((MlDenseEmbeddingResults) inferenceResults).getInference(),
                1e-6
            );
        };

        // dot_product requires unit vectors, so the average is re-normalized
        assertCombined.accept(SimilarityMeasure.DOT_PRODUCT, 1.0 / Math.sqrt(2.0));
        assertCombined.accept(randomFrom(EnumSet.complementOf(EnumSet.of(SimilarityMeasure.DOT_PRODUCT))), 0.5);
    }

    public void testCoordinatorNodeRewrite_MultipleNonFloatEmbeddings() {
        final String inferenceId = randomAlphaOfLength(8);
        var multipleByteEmbeddings = new GenericDenseEmbeddingByteResults(
            List.of(new EmbeddingByteResults.Embedding(new byte[] { 1, 2 }), new EmbeddingByteResults.Embedding(new byte[] { 3, 4 }))
        );

        MinimalServiceSettings endpoint = new MinimalServiceSettings(
            null,
            TaskType.EMBEDDING,
            2,
            randomFrom(SimilarityMeasure.values()),
            DenseVectorFieldMapper.ElementType.BYTE
        );

        InferenceException e = assertThrows(
            InferenceException.class,
            () -> coordinatorRewriteWithResults(inferenceId, endpoint, multipleByteEmbeddings)
        );

        assertThat(e.getMessage(), equalTo("Inference ID [" + inferenceId + "] query inference error"));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getCause(), instanceOf(IllegalArgumentException.class));
        assertThat(
            e.getCause().getMessage(),
            equalTo(
                "2 embeddings of type ["
                    + GenericDenseEmbeddingByteResults.NAME
                    + "] were returned for a single query input by inference ID ["
                    + inferenceId
                    + "]. Combining multiple embeddings is only supported for dense float embeddings."
            )
        );

    }

    @Override
    public void testCcsSerializationWithMinimizeRoundTripsFalse() throws Exception {
        ccsSerializationWithMinimizeRoundTripsFalseTestCase(TaskType.TEXT_EMBEDDING, KnnVectorQueryBuilder.NAME);
        ccsSerializationWithMinimizeRoundTripsFalseTestCase(TaskType.EMBEDDING, KnnVectorQueryBuilder.NAME);
    }

    public void testCcsNonTextInputRejectedForOldRemoteTransportVersion() throws Exception {
        assertCcsInputRejectedForOldRemoteTransportVersion(
            new InferenceStringGroup(new InferenceString(DataType.IMAGE, DataFormat.BASE64, "data:image/jpeg;base64,aGVsbG8="))
        );
    }

    public void testCcsMultipleInputsRejectedForOldRemoteTransportVersion() throws Exception {
        assertCcsInputRejectedForOldRemoteTransportVersion(
            new InferenceStringGroup(List.of(InferenceString.ofText("first input"), InferenceString.ofText("second input")))
        );
    }

    /**
     * Performs a coordinator node rewrite of a knn query over an inference field backed by an embedding endpoint with the given
     * settings, where the endpoint responds to every request with the given results.
     */
    private QueryBuilder coordinatorRewriteWithResults(
        String inferenceId,
        MinimalServiceSettings endpoint,
        InferenceServiceResults results
    ) {
        Map<String, MinimalServiceSettings> endpoints = Map.of(inferenceId, endpoint);
        MockInferenceGenerator generator = new MockInferenceGenerator(endpoints) {
            @Override
            public InferenceServiceResults generateServiceResults(String requestedInferenceId, String input) {
                assertThat(requestedInferenceId, equalTo(inferenceId));
                return results;
            }
        };

        final String field = randomAlphaOfLength(8);
        QueryRewriteContext queryRewriteContext = createQueryRewriteContext(
            Map.of(randomAlphaOfLength(8), Map.of(field, inferenceId)),
            TransportVersion.current(),
            null,
            Map.of(),
            new MockInferenceClient(threadPool, endpoints, Map.of(), generator)
        );
        KnnVectorQueryBuilder knnQuery = new KnnVectorQueryBuilder(
            field,
            new EmbeddingQueryVectorBuilder(null, new InferenceStringGroup("foo"), null),
            10,
            100,
            null,
            null
        );

        return rewriteAndFetch(knnQuery, queryRewriteContext);
    }

    /**
     * Asserts that {@code RemoteInferenceInfoAsyncAction} rejects the given input when the remote cluster transport version is
     * {@code GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV} (supports the basic action but not non-text or multiple inputs),
     * and succeeds when the remote cluster is at {@code TransportVersion.current()}.
     * <p>
     * The builder must use a {@code null} inferenceId so the input is forwarded through {@code InferenceQueryUtils} to the
     * field's inference ID, triggering {@code RemoteInferenceInfoAsyncAction}. With an explicit inferenceId the builder is
     * standalone and remote inference is skipped entirely. Local inference fields must also be empty for the same reason.
     */
    private void assertCcsInputRejectedForOldRemoteTransportVersion(InferenceStringGroup input) throws Exception {
        final String indexName = "test-index";
        final String inferenceField = "semantic_field";

        KnnVectorQueryBuilder knnQuery = new KnnVectorQueryBuilder(
            inferenceField,
            new EmbeddingQueryVectorBuilder(null, input, null),
            10,
            100,
            null,
            null
        );

        MockInferenceRemoteClusterClient.RemoteClusterConfig oldRemoteConfig = new MockInferenceRemoteClusterClient.RemoteClusterConfig(
            Map.of(EMBEDDING_INFERENCE_ID, EMBEDDING_INFERENCE_ID_SETTINGS),
            List.of(new MockInferenceRemoteClusterClient.RemoteIndexConfig(indexName, Map.of(inferenceField, EMBEDDING_INFERENCE_ID))),
            GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV
        );
        QueryRewriteContext oldVersionContext = createQueryRewriteContext(
            Map.of(),
            TransportVersion.current(),
            false,
            Map.of("remote-cluster", oldRemoteConfig)
        );

        Exception e = assertThrows(Exception.class, () -> rewriteAndFetch(knnQuery, oldVersionContext));
        assertThat(
            e.getMessage(),
            equalTo(
                "Cannot send non-text or multiple inputs to remote cluster [remote-cluster] that does not support it. "
                    + "Please update the remote cluster to at least "
                    + GET_INFERENCE_FIELDS_EMBEDDING_INPUT_TV.toReleaseVersion()
            )
        );

        MockInferenceRemoteClusterClient.RemoteClusterConfig currentRemoteConfig = new MockInferenceRemoteClusterClient.RemoteClusterConfig(
            Map.of(EMBEDDING_INFERENCE_ID, EMBEDDING_INFERENCE_ID_SETTINGS),
            List.of(new MockInferenceRemoteClusterClient.RemoteIndexConfig(indexName, Map.of(inferenceField, EMBEDDING_INFERENCE_ID))),
            TransportVersion.current()
        );
        QueryRewriteContext currentVersionContext = createQueryRewriteContext(
            Map.of(),
            TransportVersion.current(),
            false,
            Map.of("remote-cluster", currentRemoteConfig)
        );

        rewriteAndFetch(knnQuery, currentVersionContext);
    }

    private static VectorData assertQueryIsInterceptedKnnWithValidResults(QueryBuilder query) {
        assertThat(query, instanceOf(InterceptedInferenceKnnVectorQueryBuilder.class));
        InterceptedInferenceKnnVectorQueryBuilder interceptedKnn = (InterceptedInferenceKnnVectorQueryBuilder) query;
        assertThat(interceptedKnn.inferenceResultsMap, notNullValue());
        assertThat(interceptedKnn.inferenceResultsMap.isEmpty(), is(true));
        assertThat(interceptedKnn.originalQuery.queryVector(), notNullValue());

        return interceptedKnn.originalQuery.queryVector();
    }

    private static void assertQueryIsInterceptedSparseVectorWithValidResults(QueryBuilder query) {
        assertThat(query, instanceOf(InterceptedInferenceSparseVectorQueryBuilder.class));
        InterceptedInferenceSparseVectorQueryBuilder interceptedSparse = (InterceptedInferenceSparseVectorQueryBuilder) query;
        assertThat(interceptedSparse.inferenceResultsMap, notNullValue());
        assertThat(interceptedSparse.inferenceResultsMap.isEmpty(), is(true));
        assertThat(interceptedSparse.originalQuery.getQueryVectors(), notNullValue());
    }

    private static void assertQueryIsInterceptedMatchWithValidResults(
        QueryBuilder query,
        Map<String, Class<? extends InferenceResults>> expectedInferenceResults
    ) {
        assertThat(query, instanceOf(InterceptedInferenceMatchQueryBuilder.class));
        InterceptedInferenceMatchQueryBuilder interceptedMatch = (InterceptedInferenceMatchQueryBuilder) query;

        assertThat(interceptedMatch.inferenceResultsMap, notNullValue());
        assertThat(interceptedMatch.inferenceResultsMap.size(), equalTo(expectedInferenceResults.size()));
        for (var entry : expectedInferenceResults.entrySet()) {
            String inferenceId = entry.getKey();
            Class<? extends InferenceResults> expectedInferenceResultsClass = entry.getValue();

            InferenceResults actualInferenceResults = interceptedMatch.inferenceResultsMap.get(
                new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, inferenceId)
            );
            assertThat(actualInferenceResults, instanceOf(expectedInferenceResultsClass));
        }
    }

    private static NestedQueryBuilder buildExpectedNestedQuery(
        KnnVectorQueryBuilder knnQuery,
        VectorData queryVector,
        QueryRewriteContext indexMetadataContext
    ) {
        List<QueryBuilder> rewrittenFilterQueries = rewriteFilterQueries(knnQuery, indexMetadataContext);
        boolean rewriteInnerToMatchNone = rewrittenFilterQueries.stream().anyMatch(q -> q instanceof MatchNoneQueryBuilder);

        QueryBuilder expectedInnerQuery;
        if (rewriteInnerToMatchNone) {
            expectedInnerQuery = new MatchNoneQueryBuilder();
        } else {
            expectedInnerQuery = new KnnVectorQueryBuilder(
                SemanticTextField.getEmbeddingsFieldName(knnQuery.getFieldName()),
                queryVector,
                knnQuery.k(),
                knnQuery.numCands(),
                knnQuery.visitPercentage(),
                knnQuery.rescoreVectorBuilder(),
                knnQuery.getVectorSimilarity()
            ).addFilterQueries(rewrittenFilterQueries.stream().<QueryBuilder>map(RootScopedQueryBuilder::new).toList());
        }

        return QueryBuilders.nestedQuery(SemanticTextField.getChunksFieldName(knnQuery.getFieldName()), expectedInnerQuery, ScoreMode.Max)
            .boost(knnQuery.boost())
            .queryName(knnQuery.queryName());
    }

    private static QueryBuilder buildExpectedKnnQuery(
        KnnVectorQueryBuilder knnQuery,
        VectorData queryVector,
        QueryRewriteContext indexMetadataContext
    ) {
        List<QueryBuilder> rewrittenFilterQueries = rewriteFilterQueries(knnQuery, indexMetadataContext);
        boolean rewriteToMatchNone = rewrittenFilterQueries.stream().anyMatch(q -> q instanceof MatchNoneQueryBuilder);

        QueryBuilder expectedQuery;
        if (rewriteToMatchNone) {
            expectedQuery = new MatchNoneQueryBuilder();
        } else {
            expectedQuery = new KnnVectorQueryBuilder(
                knnQuery.getFieldName(),
                queryVector,
                knnQuery.k(),
                knnQuery.numCands(),
                knnQuery.visitPercentage(),
                knnQuery.rescoreVectorBuilder(),
                knnQuery.getVectorSimilarity()
            ).boost(knnQuery.boost()).queryName(knnQuery.queryName()).addFilterQueries(rewrittenFilterQueries);
        }

        return expectedQuery;
    }

    private static List<QueryBuilder> rewriteFilterQueries(KnnVectorQueryBuilder knnQuery, QueryRewriteContext indexMetadataContext) {
        List<QueryBuilder> rewrittenFilterQueries = new ArrayList<>();
        for (QueryBuilder filterQuery : knnQuery.filterQueries()) {
            QueryBuilder rewrittenFilterQuery = rewriteAndFetch(filterQuery, indexMetadataContext);
            rewrittenFilterQueries.add(rewrittenFilterQuery);
        }

        return rewrittenFilterQueries;
    }

    private static class FakeMlPlugin extends Plugin implements SearchPlugin {
        @Override
        public List<QueryVectorBuilderSpec<?>> getQueryVectorBuilders() {
            return List.of(
                new QueryVectorBuilderSpec<>(
                    TextEmbeddingQueryVectorBuilder.NAME,
                    TextEmbeddingQueryVectorBuilder::new,
                    TextEmbeddingQueryVectorBuilder.PARSER
                )
            );
        }
    }
}
