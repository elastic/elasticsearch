/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.queries;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.TextField;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.KnnByteVectorQuery;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.InferenceMetadataFieldsMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapperTestUtils;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.search.ESToParentBlockJoinQuery;
import org.elasticsearch.inference.EndpointClusterState;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.InputType;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.vectors.KnnVectorQueryBuilder;
import org.elasticsearch.search.vectors.SparseVectorQueryWrapper;
import org.elasticsearch.test.AbstractQueryTestCase;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.XPackClientPlugin;
import org.elasticsearch.xpack.core.inference.action.EmbeddingAction;
import org.elasticsearch.xpack.core.inference.action.GetInferenceModelAction;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.core.inference.results.DenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.SparseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.inference.FakeMlPlugin;
import org.elasticsearch.xpack.inference.InferencePlugin;
import org.elasticsearch.xpack.inference.Utils;
import org.elasticsearch.xpack.inference.mapper.SemanticInferenceMetadataFieldsMapperTests;
import org.elasticsearch.xpack.inference.mapper.SemanticTextField;
import org.elasticsearch.xpack.inference.model.TestModel;
import org.elasticsearch.xpack.inference.registry.ModelRegistry;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.apache.lucene.search.BooleanClause.Occur.FILTER;
import static org.apache.lucene.search.BooleanClause.Occur.MUST;
import static org.elasticsearch.index.query.MatchQueryBuilder.ESQL_SEMANTIC_MATCH_K;
import static org.elasticsearch.transport.RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
import static org.elasticsearch.xpack.core.ml.inference.trainedmodel.InferenceConfig.DEFAULT_RESULTS_FIELD;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.getEmbeddingsFieldName;
import static org.elasticsearch.xpack.inference.queries.SemanticQueryBuilder.INFERENCE_RESULTS_MAP_WITH_CLUSTER_ALIAS;
import static org.elasticsearch.xpack.inference.queries.SemanticQueryBuilder.SEMANTIC_QUERY_MULTIPLE_INFERENCE_IDS_TV;
import static org.elasticsearch.xpack.inference.queries.SemanticQueryBuilder.SEMANTIC_SEARCH_CCS_SUPPORT;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class SemanticQueryBuilderTests extends AbstractQueryTestCase<SemanticQueryBuilder> {
    private static final String SEMANTIC_TEXT_FIELD = "semantic";
    private static final float TOKEN_WEIGHT = 0.5f;
    private static final int QUERY_TOKEN_LENGTH = 4;
    private static final int TEXT_EMBEDDING_DIMENSION_COUNT = 16; // Must be a multiple of 8 to be a valid bit embedding
    private static final String INFERENCE_ID = "test_service";
    private static final String SEARCH_INFERENCE_ID = "search_test_service";

    private static InferenceResultType inferenceResultType;
    private static DenseVectorFieldMapper.ElementType denseVectorElementType;
    private static boolean useSearchInferenceId;
    private final boolean useLegacyFormat;

    private enum InferenceResultType {
        NONE,
        SPARSE_EMBEDDING,
        TEXT_EMBEDDING,
        EMBEDDING
    }

    private Integer queryTokenCount;

    public SemanticQueryBuilderTests(boolean useLegacyFormat) {
        this.useLegacyFormat = useLegacyFormat;
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() throws Exception {
        return List.of(new Object[] { true }, new Object[] { false });
    }

    @BeforeClass
    public static void setInferenceResultType() {
        // These are class variables because they are used when initializing additional mappings, which happens once per test suite run in
        // AbstractBuilderTestCase#beforeTest as part of service holder creation.
        inferenceResultType = randomFrom(InferenceResultType.values());
        denseVectorElementType = randomValueOtherThan(
            DenseVectorFieldMapper.ElementType.BFLOAT16,
            () -> randomFrom(DenseVectorFieldMapper.ElementType.values())
        );
        useSearchInferenceId = randomBoolean();
    }

    @BeforeClass
    public static void startModelRegistry() {
        threadPool = new TestThreadPool(SemanticQueryBuilderTests.class.getName());
        var clusterService = ClusterServiceUtils.createClusterService(threadPool);
        modelRegistry = new ModelRegistry(clusterService, new NoOpClient(threadPool), Utils.noopInferenceIndexMappingManager());
        modelRegistry.clusterChanged(new ClusterChangedEvent("init", clusterService.state(), clusterService.state()) {
            @Override
            public boolean localNodeMaster() {
                return false;
            }
        });
    }

    @AfterClass
    public static void stopModelRegistry() {
        IOUtils.closeWhileHandlingException(threadPool);
    }

    @Before
    public void resetQueryTokenCount() throws Exception {
        queryTokenCount = null;
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(XPackClientPlugin.class, InferencePluginWithModelRegistry.class, FakeMlPlugin.class);
    }

    @Override
    protected Settings createTestIndexSettings() {
        return SemanticInferenceMetadataFieldsMapperTests.randomIndexSettings(useLegacyFormat);
    }

    @Override
    protected void initializeAdditionalMappings(MapperService mapperService) throws IOException {
        String mappingConfig = "type=semantic_text,inference_id=" + INFERENCE_ID;
        if (useSearchInferenceId) {
            mappingConfig += ",search_inference_id=" + SEARCH_INFERENCE_ID;
        }

        mapperService.merge(
            "_doc",
            new CompressedXContent(Strings.toString(PutMappingRequest.simpleMapping(SEMANTIC_TEXT_FIELD, mappingConfig))),
            MapperService.MergeReason.MAPPING_UPDATE
        );

        applyRandomInferenceResults(mapperService);
    }

    @Override
    protected boolean rebuildServiceHolderForEachTest() {
        return true;
    }

    @Override
    protected IndexReaderManager getIndexReaderManager() {
        // note that because token pruning for sparse vector types are on by default now
        // we have to have at least one document with the `semantic.inference.chunks.embeddings`
        // populated or else the weightedTokenUtils will return a MatchNoDocsQuery instead of the
        // expected BooleanQuery.
        return new IndexReaderManager() {
            @Override
            protected void initIndexWriter(RandomIndexWriter indexWriter) throws IOException {
                Document document = new Document();
                document.add(new TextField("semantic.inference.chunks.embeddings", "a b x y", Field.Store.NO));
                indexWriter.addDocument(document);
            }
        };
    }

    private void applyRandomInferenceResults(MapperService mapperService) throws IOException {
        // Parse random inference results (or no inference results) to set up the dynamic inference result mappings under the semantic text
        // field
        SourceToParse sourceToParse = buildSemanticTextFieldWithInferenceResults(
            inferenceResultType,
            denseVectorElementType,
            useLegacyFormat
        );
        if (sourceToParse != null) {
            ParsedDocument parsedDocument = mapperService.documentMapper().parse(sourceToParse);
            mapperService.merge("_doc", parsedDocument.dynamicMappingsUpdate(), MapperService.MergeReason.MAPPING_AUTO_UPDATE);
        }
    }

    @Override
    protected SemanticQueryBuilder doCreateTestQueryBuilder() {
        queryTokenCount = randomIntBetween(1, 5);
        List<String> queryTokens = new ArrayList<>(queryTokenCount);
        for (int i = 0; i < queryTokenCount; i++) {
            queryTokens.add(randomAlphaOfLength(QUERY_TOKEN_LENGTH));
        }

        SemanticQueryBuilder builder = new SemanticQueryBuilder(SEMANTIC_TEXT_FIELD, String.join(" ", queryTokens));
        if (randomBoolean()) {
            builder.boost((float) randomDoubleBetween(0.1, 10.0, true));
        }
        if (randomBoolean()) {
            builder.queryName(randomAlphaOfLength(4));
        }

        return builder;
    }

    @Override
    protected void doAssertLuceneQuery(SemanticQueryBuilder queryBuilder, Query query, SearchExecutionContext context) throws IOException {
        assertThat(queryTokenCount, notNullValue());
        assertThat(query, notNullValue());
        assertThat(query, instanceOf(ESToParentBlockJoinQuery.class));

        ESToParentBlockJoinQuery nestedQuery = (ESToParentBlockJoinQuery) query;
        assertThat(nestedQuery.getScoreMode(), equalTo(ScoreMode.Max));

        switch (inferenceResultType) {
            case NONE -> assertThat(nestedQuery.getChildQuery(), instanceOf(MatchNoDocsQuery.class));
            case SPARSE_EMBEDDING -> assertSparseEmbeddingLuceneQuery(nestedQuery.getChildQuery());
            case TEXT_EMBEDDING -> assertTextEmbeddingLuceneQuery(nestedQuery.getChildQuery());
            case EMBEDDING -> assertTextEmbeddingLuceneQuery(nestedQuery.getChildQuery());
        }
    }

    private void assertSparseEmbeddingLuceneQuery(Query query) {
        Query innerQuery = assertOuterBooleanQuery(query);
        assertThat(innerQuery, instanceOf(SparseVectorQueryWrapper.class));
        var sparseQuery = (SparseVectorQueryWrapper) innerQuery;
        assertThat(sparseQuery.getTermsQuery(), instanceOf(BooleanQuery.class));

        // If token pruning is enabled, tokens are pruned because they don't exist in the index
        final int expectedClauseCount = tokenPruningEnabledByDefault(indexSettings().getIndexVersionCreated()) ? 0 : queryTokenCount;
        BooleanQuery innerBooleanQuery = (BooleanQuery) sparseQuery.getTermsQuery();
        assertThat(innerBooleanQuery.clauses().size(), equalTo(expectedClauseCount));
    }

    private void assertTextEmbeddingLuceneQuery(Query query) {
        Query innerQuery = assertOuterBooleanQuery(query);

        Class<? extends Query> expectedKnnQueryClass = switch (denseVectorElementType) {
            case FLOAT, BFLOAT16 -> KnnFloatVectorQuery.class;
            case BYTE, BIT -> KnnByteVectorQuery.class;
        };
        assertThat(innerQuery, instanceOf(expectedKnnQueryClass));
    }

    private Query assertOuterBooleanQuery(Query query) {
        assertThat(query, instanceOf(BooleanQuery.class));
        BooleanQuery outerBooleanQuery = (BooleanQuery) query;

        List<BooleanClause> outerMustClauses = new ArrayList<>();
        List<BooleanClause> outerFilterClauses = new ArrayList<>();
        for (BooleanClause clause : outerBooleanQuery.clauses()) {
            BooleanClause.Occur occur = clause.occur();
            if (occur == MUST) {
                outerMustClauses.add(clause);
            } else if (occur == FILTER) {
                outerFilterClauses.add(clause);
            } else {
                fail("Unexpected boolean " + occur + " clause");
            }
        }

        assertThat(outerMustClauses.size(), equalTo(1));
        assertThat(outerFilterClauses.size(), equalTo(1));

        return outerMustClauses.get(0).query();
    }

    @Override
    protected boolean canSimulateMethod(Method method, Object[] args) throws NoSuchMethodException {
        return method.equals(Client.class.getMethod("execute", ActionType.class, ActionRequest.class, ActionListener.class))
            && (args[0] instanceof GetInferenceModelAction || args[0] instanceof EmbeddingAction || args[0] instanceof InferenceAction);
    }

    @Override
    protected Object simulateMethod(Method method, Object[] args) {
        if (args[0] instanceof GetInferenceModelAction) {
            GetInferenceModelAction.Request request = (GetInferenceModelAction.Request) args[1];
            assertThat(request.getInferenceEntityId(), equalTo(useSearchInferenceId ? SEARCH_INFERENCE_ID : INFERENCE_ID));

            TaskType taskType = switch (inferenceResultType) {
                // NONE means that the semantic_text field doesn't have model settings yet - we just generate results and let the query
                // rewrite to MatchNoDocs as there are no model settings
                case NONE -> randomBoolean() ? TaskType.SPARSE_EMBEDDING : TaskType.TEXT_EMBEDDING;
                case SPARSE_EMBEDDING -> TaskType.SPARSE_EMBEDDING;
                case TEXT_EMBEDDING -> TaskType.TEXT_EMBEDDING;
                case EMBEDDING -> TaskType.EMBEDDING;
            };

            ModelConfigurations modelConfig = new ModelConfigurations(
                request.getInferenceEntityId(),
                taskType,
                "mock-service",
                new TestModel.TestServiceSettings("mock", null, null, null)
            );

            @SuppressWarnings("unchecked")
            ActionListener<GetInferenceModelAction.Response> listener = (ActionListener<GetInferenceModelAction.Response>) args[2];
            listener.onResponse(new GetInferenceModelAction.Response(List.of(modelConfig)));
            return null;
        } else if (args[0] instanceof EmbeddingAction) {
            EmbeddingAction.Request request = (EmbeddingAction.Request) args[1];
            assertThat(request.getInferenceEntityId(), equalTo(useSearchInferenceId ? SEARCH_INFERENCE_ID : INFERENCE_ID));
            assertThat(request.getTaskType(), equalTo(TaskType.EMBEDDING));
            assertThat(request.getEmbeddingRequest().inputType(), equalTo(InputType.INTERNAL_SEARCH));
            assertThat("Expected a single query as input", request.getEmbeddingRequest().inputs().size(), equalTo(1));

            @SuppressWarnings("unchecked")
            ActionListener<InferenceAction.Response> listener = (ActionListener<InferenceAction.Response>) args[2];
            listener.onResponse(generateTextEmbeddingInferenceResponse());
            return null;
        } else {
            // InferenceAction
            InferenceAction.Request request = (InferenceAction.Request) args[1];
            assertThat(request.getInferenceEntityId(), equalTo(useSearchInferenceId ? SEARCH_INFERENCE_ID : INFERENCE_ID));
            assertThat(request.getInputType(), equalTo(InputType.INTERNAL_SEARCH));
            assertThat("Expected a single query as input", request.getInput().size(), equalTo(1));

            String query = request.getInput().get(0);
            InferenceAction.Response response = switch (inferenceResultType) {
                case NONE -> randomBoolean() ? generateSparseEmbeddingInferenceResponse(query) : generateTextEmbeddingInferenceResponse();
                case SPARSE_EMBEDDING -> generateSparseEmbeddingInferenceResponse(query);
                case TEXT_EMBEDDING -> generateTextEmbeddingInferenceResponse();
                case EMBEDDING -> throw new AssertionError("EMBEDDING type should route to EmbeddingAction, not InferenceAction");
            };

            @SuppressWarnings("unchecked")
            ActionListener<InferenceAction.Response> listener = (ActionListener<InferenceAction.Response>) args[2];
            listener.onResponse(response);
            return null;
        }
    }

    private InferenceAction.Response generateSparseEmbeddingInferenceResponse(String query) {
        List<WeightedToken> weightedTokens = Arrays.stream(query.split("\\s+")).map(s -> new WeightedToken(s, TOKEN_WEIGHT)).toList();
        TextExpansionResults textExpansionResults = new TextExpansionResults(DEFAULT_RESULTS_FIELD, weightedTokens, false);

        return new InferenceAction.Response(SparseEmbeddingResults.of(List.of(textExpansionResults)));
    }

    private InferenceAction.Response generateTextEmbeddingInferenceResponse() {
        int inferenceLength = DenseVectorFieldMapperTestUtils.getEmbeddingLength(denseVectorElementType, TEXT_EMBEDDING_DIMENSION_COUNT);
        double[] inference = new double[inferenceLength];
        Arrays.fill(inference, 1.0);
        MlDenseEmbeddingResults textEmbeddingResults = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, inference, false);

        return new InferenceAction.Response(DenseEmbeddingFloatResults.of(List.of(textEmbeddingResults)));
    }

    @Override
    public void testMustRewrite() throws IOException {
        SearchExecutionContext context = createSearchExecutionContext();
        SemanticQueryBuilder builder = new SemanticQueryBuilder("foo", "bar");
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> builder.toQuery(context));
        assertThat(e.getMessage(), equalTo(SemanticQueryBuilder.NAME + " should have been rewritten to another query type"));
    }

    public void testIllegalValues() {
        {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new SemanticQueryBuilder(null, "query"));
            assertThat(e.getMessage(), equalTo("[semantic] requires a field value"));
        }
        {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new SemanticQueryBuilder("fieldName", null));
            assertThat(e.getMessage(), equalTo("[semantic] requires a query value"));
        }
    }

    public void testSerializationRemoteClusterInferenceResults() throws IOException {
        InferenceResults inferenceResults1 = new TextExpansionResults(
            DEFAULT_RESULTS_FIELD,
            List.of(new WeightedToken("foo", 1.0f)),
            false
        );
        InferenceResults inferenceResults2 = new TextExpansionResults(
            DEFAULT_RESULTS_FIELD,
            List.of(new WeightedToken("bar", 2.0f)),
            false
        );

        Map<FullyQualifiedInferenceId, InferenceResults> inferenceResultsMap = Map.of(
            new FullyQualifiedInferenceId(randomAlphaOfLength(5), randomAlphaOfLength(5)),
            inferenceResults1,
            new FullyQualifiedInferenceId(randomAlphaOfLength(5), randomAlphaOfLength(5)),
            inferenceResults2
        );

        SemanticQueryBuilder originalQuery = new SemanticQueryBuilder(
            randomAlphaOfLength(5),
            randomAlphaOfLength(5),
            null,
            inferenceResultsMap
        );

        QueryBuilder deserializedQuery = copyNamedWriteable(originalQuery, namedWriteableRegistry(), QueryBuilder.class);
        assertThat(deserializedQuery, equalTo(originalQuery));
    }

    public void testSerializationBwc() throws IOException {
        InferenceResults inferenceResults1 = new TextExpansionResults(
            DEFAULT_RESULTS_FIELD,
            List.of(new WeightedToken("foo", 1.0f)),
            false
        );
        InferenceResults inferenceResults2 = new TextExpansionResults(
            DEFAULT_RESULTS_FIELD,
            List.of(new WeightedToken("bar", 2.0f)),
            false
        );

        // Single inference result
        CheckedBiConsumer<InferenceResults, TransportVersion, IOException> assertSingleInferenceResult = (inferenceResults, version) -> {
            String fieldName = randomAlphaOfLength(5);
            String query = randomAlphaOfLength(5);

            SemanticQueryBuilder originalQuery = new SemanticQueryBuilder(
                fieldName,
                query,
                null,
                Map.of(new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, randomAlphaOfLength(5)), inferenceResults)
            );
            SemanticQueryBuilder bwcQuery = new SemanticQueryBuilder(
                fieldName,
                query,
                null,
                SemanticQueryBuilder.buildSingleResultInferenceResultsMap(inferenceResults)
            );

            QueryBuilder deserializedQuery = copyNamedWriteable(originalQuery, namedWriteableRegistry(), QueryBuilder.class, version);
            SemanticQueryBuilder expectedQuery = version.supports(SEMANTIC_QUERY_MULTIPLE_INFERENCE_IDS_TV) ? originalQuery : bwcQuery;
            assertThat(deserializedQuery, equalTo(expectedQuery));
        };

        for (int i = 0; i < 100; i++) {
            TransportVersion transportVersion = TransportVersionUtils.randomCompatibleVersion();
            assertSingleInferenceResult.accept(inferenceResults1, transportVersion);
        }

        // Multiple inference results
        CheckedBiConsumer<List<InferenceResults>, TransportVersion, IOException> assertMultipleInferenceResults = (
            inferenceResultsList,
            version) -> {
            boolean remoteCluster = randomBoolean();
            Map<FullyQualifiedInferenceId, InferenceResults> inferenceResultsMap = new HashMap<>(inferenceResultsList.size());
            inferenceResultsList.forEach(
                result -> inferenceResultsMap.put(
                    new FullyQualifiedInferenceId(remoteCluster ? randomAlphaOfLength(5) : LOCAL_CLUSTER_GROUP_KEY, randomAlphaOfLength(5)),
                    result
                )
            );
            SemanticQueryBuilder originalQuery = new SemanticQueryBuilder(
                randomAlphaOfLength(5),
                randomAlphaOfLength(5),
                null,
                inferenceResultsMap
            );

            String expectedErrorMessage;
            if (version.supports(INFERENCE_RESULTS_MAP_WITH_CLUSTER_ALIAS)) {
                expectedErrorMessage = null;
            } else if (version.supports(SEMANTIC_QUERY_MULTIPLE_INFERENCE_IDS_TV)) {
                expectedErrorMessage = remoteCluster
                    ? "Cannot serialize remote cluster inference results in a mixed-version cluster"
                    : null;
            } else {
                expectedErrorMessage = "Cannot query multiple inference IDs in a mixed-version cluster";
            }

            if (expectedErrorMessage != null) {
                IllegalArgumentException e = assertThrows(
                    IllegalArgumentException.class,
                    () -> copyNamedWriteable(originalQuery, namedWriteableRegistry(), QueryBuilder.class, version)
                );
                assertThat(e.getMessage(), equalTo(expectedErrorMessage));
            } else {
                QueryBuilder deserializedQuery = copyNamedWriteable(originalQuery, namedWriteableRegistry(), QueryBuilder.class, version);
                assertThat(deserializedQuery, equalTo(originalQuery));
            }
        };

        for (int i = 0; i < 100; i++) {
            TransportVersion transportVersion = TransportVersionUtils.randomCompatibleVersion();
            assertMultipleInferenceResults.accept(List.of(inferenceResults1, inferenceResults2), transportVersion);
        }
    }

    /**
     * {@code semanticK} is not part of the XContent format. It is only set internally (e.g. by ES|QL).
     * The randomized builder from {@code doCreateTestQueryBuilder()} is round-tripped through XContent by
     * the base class tests such as {@code testToQuery()}, so it can never carry {@code semanticK}.
     * That is why this behavior is tested explicitly here.
     */
    public void testSemanticKSelection() throws IOException {
        assumeTrue(
            "k only applies to dense vector fields",
            inferenceResultType == InferenceResultType.TEXT_EMBEDDING || inferenceResultType == InferenceResultType.EMBEDDING
        );
        int k = randomIntBetween(1, 1000);
        SemanticQueryBuilder builder = new SemanticQueryBuilder(SEMANTIC_TEXT_FIELD, randomAlphaOfLength(QUERY_TOKEN_LENGTH)).semanticK(k);

        SearchExecutionContext context = createSearchExecutionContext();
        Query query = rewriteQuery(builder, createQueryRewriteContext(), new SearchExecutionContext(context)).toQuery(context);

        ESToParentBlockJoinQuery nestedQuery = (ESToParentBlockJoinQuery) query;
        Query knnQuery = assertOuterBooleanQuery(nestedQuery.getChildQuery());
        // Build the expected Lucene query from a KnnVectorQueryBuilder with the same k so that the test does
        // not depend on how it derives the number of candidates.
        String embeddingsField = getEmbeddingsFieldName(SEMANTIC_TEXT_FIELD);
        KnnVectorQueryBuilder expectedBuilder = switch (denseVectorElementType) {
            case FLOAT, BFLOAT16 -> new KnnVectorQueryBuilder(
                embeddingsField,
                ((KnnFloatVectorQuery) knnQuery).getTargetCopy(),
                k,
                null,
                null,
                null,
                null
            );
            case BYTE, BIT -> new KnnVectorQueryBuilder(
                embeddingsField,
                ((KnnByteVectorQuery) knnQuery).getTargetCopy(),
                k,
                null,
                null,
                null,
                null
            );
        };
        Query expectedQuery = expectedBuilder.setAutoPrefilteringEnabled(true).toQuery(context);
        int expectedK = switch (denseVectorElementType) {
            case FLOAT, BFLOAT16 -> ((KnnFloatVectorQuery) expectedQuery).getK();
            case BYTE, BIT -> ((KnnByteVectorQuery) expectedQuery).getK();
        };
        int actualK = switch (denseVectorElementType) {
            case FLOAT, BFLOAT16 -> ((KnnFloatVectorQuery) knnQuery).getK();
            case BYTE, BIT -> ((KnnByteVectorQuery) knnQuery).getK();
        };
        assertThat(actualK, equalTo(expectedK));
    }

    public void testSemanticKSerialization() throws IOException {
        SemanticQueryBuilder originalQuery = new SemanticQueryBuilder(randomAlphaOfLength(5), randomAlphaOfLength(5), null, Map.of(), false)
            .semanticK(randomIntBetween(1, 1000));
        QueryBuilder deserializedQuery = copyNamedWriteable(originalQuery, namedWriteableRegistry(), QueryBuilder.class);
        assertThat(deserializedQuery, equalTo(originalQuery));
        assertThat(((SemanticQueryBuilder) deserializedQuery).semanticK(), equalTo(originalQuery.semanticK()));
    }

    public void testSemanticKSerializationBwc() throws IOException {
        SemanticQueryBuilder originalQuery = new SemanticQueryBuilder(randomAlphaOfLength(5), randomAlphaOfLength(5), null, Map.of(), false)
            .semanticK(randomIntBetween(1, 1000));

        for (int i = 0; i < 100; i++) {
            TransportVersion transportVersion = TransportVersionUtils.randomCompatibleVersion();
            SemanticQueryBuilder deserializedQuery = (SemanticQueryBuilder) copyNamedWriteable(
                originalQuery,
                namedWriteableRegistry(),
                QueryBuilder.class,
                transportVersion
            );
            if (transportVersion.supports(ESQL_SEMANTIC_MATCH_K)) {
                assertThat(deserializedQuery, equalTo(originalQuery));
                assertThat(deserializedQuery.semanticK(), equalTo(originalQuery.semanticK()));
            } else {
                // Older nodes cannot receive k, so it is dropped
                assertThat(deserializedQuery.semanticK(), nullValue());
            }
        }
    }

    public void testSerializationCcs() throws Exception {
        SemanticQueryBuilder originalQuery = new SemanticQueryBuilder(randomAlphaOfLength(5), randomAlphaOfLength(5), null, Map.of(), true);
        QueryBuilder deserializedQuery = copyNamedWriteable(originalQuery, namedWriteableRegistry(), QueryBuilder.class);
        assertThat(deserializedQuery, equalTo(originalQuery));
    }

    public void testSerializationCcsBwc() throws Exception {
        SemanticQueryBuilder originalQuery = new SemanticQueryBuilder(randomAlphaOfLength(5), randomAlphaOfLength(5), null, Map.of(), true);

        for (int i = 0; i < 100; i++) {
            TransportVersion transportVersion = TransportVersionUtils.randomVersionNotSupporting(TransportVersion.current());

            if (transportVersion.supports(SEMANTIC_SEARCH_CCS_SUPPORT)) {
                QueryBuilder deserializedQuery = copyNamedWriteable(
                    originalQuery,
                    namedWriteableRegistry(),
                    QueryBuilder.class,
                    transportVersion
                );
                assertThat(deserializedQuery, equalTo(originalQuery));
            } else {
                IllegalArgumentException e = assertThrows(
                    IllegalArgumentException.class,
                    () -> copyNamedWriteable(originalQuery, namedWriteableRegistry(), QueryBuilder.class, transportVersion)
                );
                assertThat(e.getMessage(), containsString("One or more nodes does not support semantic query cross-cluster search"));
            }
        }
    }

    public void testCaptureCoordinatorInferenceResults() {
        assumeTrue("requires an inference endpoint", inferenceResultType != InferenceResultType.NONE);
        var original = new SemanticQueryBuilder(SEMANTIC_TEXT_FIELD, "query text");
        assertThat(original.getInferenceResults().keySet(), empty());
        var rewritten = (SemanticQueryBuilder) rewriteAndFetch(original, createQueryRewriteContext());
        assertThat(rewritten.getInferenceResults().keySet(), not(empty()));
        assertThat(original.getInferenceResults().keySet(), empty());
        // Capture consumers cannot modify the query builder's own map
        expectThrows(UnsupportedOperationException.class, () -> rewritten.getInferenceResults().clear());
        expectThrows(UnsupportedOperationException.class, () -> original.getInferenceResults().clear());
        // Logging still uses the query text; capture consumers access the inference results directly.
        assertEquals(original.toString(), rewritten.toString());
    }

    public void testToXContent() throws IOException {
        QueryBuilder queryBuilder = new SemanticQueryBuilder("foo", "bar");
        checkGeneratedJson("""
            {
              "semantic": {
                "field": "foo",
                "query": "bar"
              }
            }""", queryBuilder);
    }

    public void testSerializingQueryWhenNoInferenceId() throws IOException {
        // Test serializing the query after rewriting on the coordinator node when no inference ID could be resolved for the field
        SemanticQueryBuilder builder = new SemanticQueryBuilder(SEMANTIC_TEXT_FIELD + "_missing", "query text");

        QueryRewriteContext queryRewriteContext = createQueryRewriteContext();
        queryRewriteContext.setAllowUnmappedFields(true);

        SearchExecutionContext searchExecutionContext = createSearchExecutionContext();
        searchExecutionContext.setAllowUnmappedFields(true);

        QueryBuilder rewritten = rewriteQuery(builder, queryRewriteContext, searchExecutionContext);
        assertThat(rewritten, instanceOf(MatchNoneQueryBuilder.class));
    }

    private static SourceToParse buildSemanticTextFieldWithInferenceResults(
        InferenceResultType inferenceResultType,
        DenseVectorFieldMapper.ElementType denseVectorElementType,
        boolean useLegacyFormat
    ) throws IOException {
        var modelSettings = getModelSettingsForInferenceResultType(inferenceResultType, denseVectorElementType);

        SourceToParse sourceToParse = null;
        if (modelSettings != null) {
            SemanticTextField semanticTextField = new SemanticTextField(
                useLegacyFormat,
                SEMANTIC_TEXT_FIELD,
                null,
                new SemanticTextField.InferenceResult(INFERENCE_ID, modelSettings, null, Map.of(SEMANTIC_TEXT_FIELD, List.of())),
                XContentType.JSON
            );

            XContentBuilder builder = JsonXContent.contentBuilder().startObject();
            if (useLegacyFormat == false) {
                builder.startObject(InferenceMetadataFieldsMapper.NAME);
            }
            builder.field(semanticTextField.fieldName(), semanticTextField);
            if (useLegacyFormat == false) {
                builder.endObject();
            }
            builder.endObject();
            sourceToParse = new SourceToParse("test", BytesReference.bytes(builder), XContentType.JSON);
        }

        return sourceToParse;
    }

    private static EndpointClusterState getModelSettingsForInferenceResultType(
        InferenceResultType inferenceResultType,
        @Nullable DenseVectorFieldMapper.ElementType denseVectorElementType
    ) {
        return switch (inferenceResultType) {
            case NONE -> null;
            case SPARSE_EMBEDDING -> new EndpointClusterState("my-service", TaskType.SPARSE_EMBEDDING, null, null, null);
            case TEXT_EMBEDDING -> new EndpointClusterState(
                "my-service",
                TaskType.TEXT_EMBEDDING,
                TEXT_EMBEDDING_DIMENSION_COUNT,
                // l2_norm similarity is required for bit embeddings
                denseVectorElementType == DenseVectorFieldMapper.ElementType.BIT ? SimilarityMeasure.L2_NORM : SimilarityMeasure.COSINE,
                denseVectorElementType
            );
            case EMBEDDING -> new EndpointClusterState(
                "my-service",
                TaskType.EMBEDDING,
                TEXT_EMBEDDING_DIMENSION_COUNT,
                denseVectorElementType == DenseVectorFieldMapper.ElementType.BIT ? SimilarityMeasure.L2_NORM : SimilarityMeasure.COSINE,
                denseVectorElementType
            );
        };
    }

    private static boolean tokenPruningEnabledByDefault(IndexVersion indexVersion) {
        return indexVersion.onOrAfter(IndexVersions.SPARSE_VECTOR_PRUNING_INDEX_OPTIONS_SUPPORT)
            || indexVersion.between(
                IndexVersions.SPARSE_VECTOR_PRUNING_INDEX_OPTIONS_SUPPORT_BACKPORT_8_X,
                IndexVersions.UPGRADE_TO_LUCENE_10_0_0
            );
    }

    private static TestThreadPool threadPool;
    private static ModelRegistry modelRegistry;

    public static class InferencePluginWithModelRegistry extends InferencePlugin {
        public InferencePluginWithModelRegistry(Settings settings) {
            super(settings);
        }

        @Override
        protected Supplier<ModelRegistry> getModelRegistry() {
            return () -> modelRegistry;
        }
    }
}
