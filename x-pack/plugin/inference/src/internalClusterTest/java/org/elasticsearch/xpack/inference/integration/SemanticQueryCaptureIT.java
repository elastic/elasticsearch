/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.integration;

import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.SearchCaptureContext;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.logging.activity.QueryCaptureContext;
import org.elasticsearch.common.logging.activity.QueryLogger;
import org.elasticsearch.common.logging.activity.QuerySink;
import org.elasticsearch.common.logging.activity.QuerySinkProvider;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.InterceptedQueryBuilderWrapper;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.inference.EmbeddingRequest;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.inference.InputType;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.license.LicenseSettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.reindex.ReindexPlugin;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.retriever.StandardRetrieverBuilder;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.search.vectors.KnnVectorQueryBuilder;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.core.inference.action.EmbeddingAction;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.core.ml.vectors.TextEmbeddingQueryVectorBuilder;
import org.elasticsearch.xpack.inference.FakeMlPlugin;
import org.elasticsearch.xpack.inference.LocalStateInferencePlugin;
import org.elasticsearch.xpack.inference.mock.TestInferenceServicePlugin;
import org.elasticsearch.xpack.inference.queries.FullyQualifiedInferenceId;
import org.elasticsearch.xpack.inference.queries.InterceptedInferenceQueryBuilder;
import org.elasticsearch.xpack.inference.queries.SemanticQueryBuilder;
import org.junit.After;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.transport.RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/** Verifies that real searches deliver completed semantic inference results to a sink loaded through SPI. */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class SemanticQueryCaptureIT extends ESIntegTestCase {
    private static final String INDEX_NAME = "test_index";
    private static final String FIELD_NAME = "semantic_field";
    private static final String VECTOR_FIELD_NAME = "vector_field";
    private static final String INFERENCE_ID = "capture_endpoint";
    private static final String QUERY_TEXT = "query text";
    private static final int DIMENSIONS = 16;

    private TaskType inferenceTaskType;

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(LicenseSettings.SELF_GENERATED_LICENSE_TYPE.getKey(), "trial")
            .put(QueryLogger.QUERY_LOGGER_ENABLED.getKey(), false)
            .build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(
            LocalStateInferencePlugin.class,
            TestInferenceServicePlugin.class,
            ReindexPlugin.class,
            FakeMlPlugin.class,
            CapturePlugin.class
        );
    }

    @After
    public void cleanUp() {
        IntegrationTestUtils.deleteIndex(client(), INDEX_NAME);
        IntegrationTestUtils.deleteInferenceEndpoint(client(), inferenceTaskType, INFERENCE_ID);
    }

    public void testSemanticTextQueryCapturesDenseVectors() throws Exception {
        inferenceTaskType = TaskType.TEXT_EMBEDDING;
        createEndpointAndSemanticIndex();
        assertCapturesResults(new SearchSourceBuilder().query(new SemanticQueryBuilder(FIELD_NAME, QUERY_TEXT)));
    }

    public void testSemanticFieldCapturesDenseVectors() throws Exception {
        inferenceTaskType = TaskType.EMBEDDING;
        createEndpointAndSemanticIndex();
        assertCapturesResults(new SearchSourceBuilder().query(new SemanticQueryBuilder(FIELD_NAME, QUERY_TEXT)));
    }

    public void testMatchQueryCapturesDenseVectors() throws Exception {
        inferenceTaskType = TaskType.TEXT_EMBEDDING;
        createEndpointAndSemanticIndex();
        assertCapturesResults(new SearchSourceBuilder().query(new MatchQueryBuilder(FIELD_NAME, QUERY_TEXT)));
    }

    public void testSemanticQueryNestedInBoolCapturesDenseVectors() throws Exception {
        inferenceTaskType = TaskType.TEXT_EMBEDDING;
        createEndpointAndSemanticIndex();
        // Both inference clauses use the same endpoint and query text so they share a single captured result
        var query = QueryBuilders.boolQuery()
            .must(new SemanticQueryBuilder(FIELD_NAME, QUERY_TEXT))
            .should(new MatchQueryBuilder(FIELD_NAME, QUERY_TEXT))
            .filter(QueryBuilders.matchAllQuery());
        assertCapturesResults(new SearchSourceBuilder().query(query));
    }

    public void testRetrieverWrappingSemanticQueryCapturesDenseVectors() throws Exception {
        inferenceTaskType = TaskType.TEXT_EMBEDDING;
        createEndpointAndSemanticIndex();
        var retriever = new StandardRetrieverBuilder(new SemanticQueryBuilder(FIELD_NAME, QUERY_TEXT));
        assertCapturesResults(new SearchSourceBuilder().retriever(retriever));
    }

    public void testSearchWithPointInTimeCapturesDenseVectors() throws Exception {
        inferenceTaskType = TaskType.TEXT_EMBEDDING;
        createEndpointAndSemanticIndex();
        // Opening the point in time is a separate action from the search, and is not captured
        var openRequest = new OpenPointInTimeRequest(INDEX_NAME).keepAlive(TimeValue.timeValueMinutes(1));
        BytesReference pitId = client().execute(TransportOpenPointInTimeAction.TYPE, openRequest)
            .actionGet(TEST_REQUEST_TIMEOUT)
            .getPointInTimeId();
        try {
            var query = new SemanticQueryBuilder(FIELD_NAME, QUERY_TEXT);
            assertCapturesResults(new SearchSourceBuilder().query(query).pointInTimeBuilder(new PointInTimeBuilder(pitId)));
        } finally {
            client().execute(TransportClosePointInTimeAction.TYPE, new ClosePointInTimeRequest(pitId)).actionGet(TEST_REQUEST_TIMEOUT);
        }
    }

    public void testSemanticQueryCapturesSparseVectors() throws Exception {
        inferenceTaskType = TaskType.SPARSE_EMBEDDING;
        createEndpointAndSemanticIndex();
        assertCapturesResults(new SearchSourceBuilder().query(new SemanticQueryBuilder(FIELD_NAME, QUERY_TEXT)));
    }

    public void testMatchQueryCapturesSparseVectors() throws Exception {
        inferenceTaskType = TaskType.SPARSE_EMBEDDING;
        createEndpointAndSemanticIndex();
        assertCapturesResults(new SearchSourceBuilder().query(new MatchQueryBuilder(FIELD_NAME, QUERY_TEXT)));
    }

    public void testKnnQueryVectorBuilderCapturesDenseVectors() throws Exception {
        inferenceTaskType = TaskType.TEXT_EMBEDDING;
        createEndpointAndDenseVectorIndex();
        var query = new KnnVectorQueryBuilder(
            VECTOR_FIELD_NAME,
            new TextEmbeddingQueryVectorBuilder(INFERENCE_ID, QUERY_TEXT),
            1,
            10,
            null,
            null
        );
        assertCapturesQueryVector(new SearchSourceBuilder().query(query));
        assertThat(query.queryVectorBuilder(), notNullValue());
    }

    public void testTopLevelKnnQueryVectorBuilderCapturesDenseVectors() throws Exception {
        inferenceTaskType = TaskType.TEXT_EMBEDDING;
        createEndpointAndDenseVectorIndex();
        var knn = new KnnSearchBuilder(
            VECTOR_FIELD_NAME,
            new TextEmbeddingQueryVectorBuilder(INFERENCE_ID, QUERY_TEXT),
            1,
            10,
            null,
            null,
            null
        );
        assertCapturesQueryVector(new SearchSourceBuilder().knnSearch(List.of(knn)));
        assertThat(knn.getQueryVectorBuilder(), notNullValue());
    }

    private void createEndpoint() throws Exception {
        IntegrationTestUtils.createInferenceEndpoint(
            client(),
            inferenceTaskType,
            INFERENCE_ID,
            inferenceTaskType == TaskType.SPARSE_EMBEDDING
                ? Map.of("model", "my_model", "api_key", "my_api_key")
                : Map.of("model", "my_model", "dimensions", DIMENSIONS, "similarity", "cosine", "api_key", "my_api_key")
        );
    }

    /** Creates the endpoint and an index with a semantic field, which is populated using ingest inference. */
    private void createEndpointAndSemanticIndex() throws Exception {
        createEndpoint();
        try (
            var mapping = inferenceTaskType == TaskType.EMBEDDING
                ? IntegrationTestUtils.generateSemanticMapping(Map.of(FIELD_NAME, INFERENCE_ID))
                : IntegrationTestUtils.generateSemanticTextMapping(Map.of(FIELD_NAME, INFERENCE_ID))
        ) {
            assertAcked(prepareCreate(INDEX_NAME).setMapping(mapping));
        }
        // Populate the embedding mapping using ingest inference before observing query-time inference.
        client().prepareIndex(INDEX_NAME).setId("1").setSource(Map.of(FIELD_NAME, "document text")).get();
        waitForIndexReady();
    }

    /** Creates the endpoint, for query vector builders to use, and an index with a dense_vector field. */
    private void createEndpointAndDenseVectorIndex() throws Exception {
        createEndpoint();
        assertAcked(
            prepareCreate(INDEX_NAME).setMapping(
                Map.of("properties", Map.of(VECTOR_FIELD_NAME, Map.of("type", "dense_vector", "dims", DIMENSIONS, "similarity", "cosine")))
            )
        );
        client().prepareIndex(INDEX_NAME).setId("1").setSource(Map.of(VECTOR_FIELD_NAME, Collections.nCopies(DIMENSIONS, 1.0f))).get();
        waitForIndexReady();
    }

    private void waitForIndexReady() {
        refresh(INDEX_NAME);
        ensureGreen(INDEX_NAME);
        clusterAdmin().prepareHealth(TEST_REQUEST_TIMEOUT).setWaitForEvents(Priority.LANGUID).get();
    }

    /** The query text embedded directly through the endpoint, in the form the coordinator holds it after rewriting. */
    private InferenceResults expectedQueryEmbedding() {
        InferenceAction.Response inferenceResponse;
        if (inferenceTaskType == TaskType.EMBEDDING) {
            inferenceResponse = client().execute(
                EmbeddingAction.INSTANCE,
                new EmbeddingAction.Request(
                    INFERENCE_ID,
                    inferenceTaskType,
                    new EmbeddingRequest(List.of(new InferenceStringGroup(QUERY_TEXT)), InputType.INTERNAL_SEARCH, Map.of()),
                    TEST_REQUEST_TIMEOUT
                )
            ).actionGet(TEST_REQUEST_TIMEOUT);
        } else {
            inferenceResponse = client().execute(
                InferenceAction.INSTANCE,
                new InferenceAction.Request(
                    inferenceTaskType,
                    INFERENCE_ID,
                    List.of(QUERY_TEXT),
                    Map.of(),
                    InputType.INTERNAL_SEARCH,
                    TEST_REQUEST_TIMEOUT,
                    false
                )
            ).actionGet(TEST_REQUEST_TIMEOUT);
        }
        var expectedResults = inferenceResponse.getResults().transformToCoordinationFormat();
        assertThat(expectedResults, hasSize(1));
        InferenceResults expected = expectedResults.getFirst();
        if (inferenceTaskType == TaskType.SPARSE_EMBEDDING) {
            assertThat(expected, instanceOf(TextExpansionResults.class));
        } else {
            assertThat(expected, instanceOf(MlDenseEmbeddingResults.class));
            assertThat(((MlDenseEmbeddingResults) expected).getInference().length, equalTo(DIMENSIONS));
        }
        return expected;
    }

    /** The search captures the completed inference results of every semantic clause, wherever it is in the source. */
    private void assertCapturesResults(SearchSourceBuilder source) throws Exception {
        InferenceResults expected = expectedQueryEmbedding();
        CapturedSearch capture = searchWithCapture(source);
        assertThat(capture.results(), equalTo(Map.of(new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, INFERENCE_ID), expected)));
        assertThat(capture.queryVectors(), empty());
    }

    /** The search captures the vector a query vector builder produced. */
    private void assertCapturesQueryVector(SearchSourceBuilder source) throws Exception {
        InferenceResults expected = expectedQueryEmbedding();
        CapturedSearch capture = searchWithCapture(source);
        assertThat(capture.queryVectors(), hasSize(1));
        assertArrayEquals(((MlDenseEmbeddingResults) expected).getInferenceAsFloat(), capture.queryVectors().getFirst(), 0.0f);
        assertThat(capture.results().isEmpty(), is(true));
    }

    private CapturedSearch searchWithCapture(SearchSourceBuilder source) throws Exception {
        var plugin = internalCluster().getInstance(PluginsService.class).filterPlugins(CapturePlugin.class).findFirst().orElseThrow();
        // A search with a point in time takes its indices from the point in time, and must not name any
        SearchRequest request = source.pointInTimeBuilder() == null
            ? new SearchRequest(INDEX_NAME).source(source)
            : new SearchRequest().source(source);
        assertResponse(client().search(request), response -> assertThat(response.getHits().getHits().length, equalTo(1)));

        assertThat(plugin.captures, hasSize(1));
        CapturedSearch capture = plugin.captures.getFirst();
        assertThat(capture.success(), is(true));
        assertThat("rewritten source must be captured", capture.hasRewrittenSource(), is(true));
        // The captured query is the request's own source, not the rewritten one, so it still has any query vector builder text.
        // The request source is compared after the search because rewriting a retriever extracts its query into the request source.
        assertThat(capture.query(), equalTo(request.source().toString(ToXContent.EMPTY_PARAMS)));
        assertThat(capture.query(), containsString(QUERY_TEXT));
        return capture;
    }

    private record CapturedSearch(
        String query,
        boolean success,
        boolean hasRewrittenSource,
        Map<FullyQualifiedInferenceId, InferenceResults> results,
        List<float[]> queryVectors
    ) {}

    /** Collects what the sink asserts on from the borrowed rewritten source, which must not be retained after the callback returns. */
    private static class CaptureCollector {
        private final Map<FullyQualifiedInferenceId, InferenceResults> results = new HashMap<>();
        private final List<float[]> queryVectors = new ArrayList<>();

        void collect(SearchSourceBuilder source) {
            // A source with only a top-level knn section has no query
            if (source.query() != null) {
                collect(source.query());
            }
            for (KnnSearchBuilder knn : source.knnSearch()) {
                addKnn(knn.getQueryVector());
            }
        }

        private void collect(QueryBuilder query) {
            QueryBuilder unwrapped = query instanceof InterceptedQueryBuilderWrapper wrapper ? wrapper.query() : query;
            switch (unwrapped) {
                case MatchAllQueryBuilder ignored -> {
                }
                case KnnVectorQueryBuilder knn -> addKnn(knn.queryVector());
                case SemanticQueryBuilder semantic -> addResults(semantic.getInferenceResults());
                case InterceptedInferenceQueryBuilder<?> intercepted -> addResults(intercepted.getInferenceResults());
                case BoolQueryBuilder bool -> {
                    bool.must().forEach(this::collect);
                    bool.should().forEach(this::collect);
                    bool.filter().forEach(this::collect);
                    bool.mustNot().forEach(this::collect);
                }
                default -> throw new IllegalStateException("Unexpected rewritten query: " + unwrapped);
            }
        }

        private void addKnn(VectorData queryVector) {
            if (queryVector != null) {
                queryVectors.add(queryVector.asFloatVector());
            }
        }

        private void addResults(Map<FullyQualifiedInferenceId, InferenceResults> inferenceResults) {
            results.putAll(inferenceResults);
        }
    }

    /** Keeps captures scoped to this test's node, with query logging disabled. */
    public static class CapturePlugin extends Plugin {
        private final List<CapturedSearch> captures = new CopyOnWriteArrayList<>();
    }

    /** Loaded only for nodes with CapturePlugin installed, using the production query-sink SPI. */
    public static class CaptureSinkProvider implements QuerySinkProvider {
        private final CapturePlugin plugin;

        public CaptureSinkProvider(CapturePlugin plugin) {
            this.plugin = plugin;
        }

        @Override
        public List<QuerySink<QueryCaptureContext>> getQuerySinks() {
            return List.of(new QuerySink<>(() -> "semantic inference capture test") {
                @Override
                public boolean isEnabled() {
                    return true;
                }

                @Override
                public void accept(QueryCaptureContext context) {
                    // Searches on other indices, such as the inference plugin's own, also reach the sink
                    if (Arrays.asList(context.getIndices()).contains(INDEX_NAME) == false) {
                        return;
                    }
                    // Assertions here would run on a search thread, so the test asserts on what was recorded instead.
                    if (context instanceof SearchCaptureContext searchContext) {
                        var collector = new CaptureCollector();
                        SearchSourceBuilder rewrittenSource = searchContext.getRewrittenSource();
                        if (rewrittenSource != null) {
                            collector.collect(rewrittenSource);
                        }
                        plugin.captures.add(
                            new CapturedSearch(
                                context.getQuery(ToXContent.EMPTY_PARAMS),
                                context.isSuccess(),
                                rewrittenSource != null,
                                Map.copyOf(collector.results),
                                List.copyOf(collector.queryVectors)
                            )
                        );
                    }
                }
            });
        }
    }
}
