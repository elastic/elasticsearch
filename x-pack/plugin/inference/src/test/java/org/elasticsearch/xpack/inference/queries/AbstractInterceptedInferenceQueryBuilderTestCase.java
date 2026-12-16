/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.queries;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.MockResolvedIndices;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.RemoteClusterClient;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.InferenceFieldMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.QueryRewriteContextTestUtils;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.inference.EndpointClusterState;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.plugins.internal.rewriter.QueryRewriteInterceptor;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xpack.core.ml.inference.MlInferenceNamedXContentProvider;
import org.elasticsearch.xpack.core.ml.inference.results.ErrorInferenceResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.inference.InferenceException;
import org.elasticsearch.xpack.inference.InferencePlugin;
import org.elasticsearch.xpack.inference.Utils;
import org.elasticsearch.xpack.inference.mapper.SemanticTextFieldMapper;
import org.elasticsearch.xpack.inference.registry.ModelRegistry;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.mockito.stubbing.Answer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.core.inference.action.GetInferenceFieldsInternalAction.GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV;
import static org.elasticsearch.xpack.core.ml.inference.trainedmodel.InferenceConfig.DEFAULT_RESULTS_FIELD;
import static org.elasticsearch.xpack.inference.queries.InterceptedInferenceQueryBuilder.INFERENCE_RESULTS_MAP_WITH_CLUSTER_ALIAS;
import static org.elasticsearch.xpack.inference.queries.SemanticQueryBuilder.SEMANTIC_SEARCH_CCS_SUPPORT;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

public abstract class AbstractInterceptedInferenceQueryBuilderTestCase<T extends AbstractQueryBuilder<T>> extends MapperServiceTestCase {
    protected static TestThreadPool threadPool;
    private static ModelRegistry modelRegistry;

    protected static final String SPARSE_INFERENCE_ID = "sparse-inference-id";
    protected static final EndpointClusterState SPARSE_INFERENCE_ID_SETTINGS = new EndpointClusterState(
        null,
        TaskType.SPARSE_EMBEDDING,
        null,
        null,
        null
    );

    protected static final String DENSE_INFERENCE_ID = "dense-inference-id";
    protected static final EndpointClusterState DENSE_INFERENCE_ID_SETTINGS = new EndpointClusterState(
        null,
        TaskType.TEXT_EMBEDDING,
        256,
        SimilarityMeasure.COSINE,
        DenseVectorFieldMapper.ElementType.FLOAT
    );

    protected static final String EMBEDDING_INFERENCE_ID = "embedding-inference-id";
    protected static final EndpointClusterState EMBEDDING_INFERENCE_ID_SETTINGS = new EndpointClusterState(
        null,
        TaskType.EMBEDDING,
        256,
        SimilarityMeasure.COSINE,
        DenseVectorFieldMapper.ElementType.FLOAT
    );

    private static final Map<String, EndpointClusterState> INFERENCE_ENDPOINT_MAP = Map.of(
        SPARSE_INFERENCE_ID,
        SPARSE_INFERENCE_ID_SETTINGS,
        DENSE_INFERENCE_ID,
        DENSE_INFERENCE_ID_SETTINGS,
        EMBEDDING_INFERENCE_ID,
        EMBEDDING_INFERENCE_ID_SETTINGS
    );

    private static final TransportVersion NEW_SEMANTIC_QUERY_INTERCEPTORS = TransportVersion.fromName("new_semantic_query_interceptors");

    private NamedWriteableRegistry namedWriteableRegistry = null;

    private static class InferencePluginWithModelRegistry extends InferencePlugin {
        InferencePluginWithModelRegistry(Settings settings) {
            super(settings);
        }

        @Override
        protected Supplier<ModelRegistry> getModelRegistry() {
            return () -> modelRegistry;
        }
    }

    @BeforeClass
    public static void beforeClass() {
        threadPool = new TestThreadPool(AbstractInterceptedInferenceQueryBuilderTestCase.class.getName());
        modelRegistry = createModelRegistry(threadPool);
    }

    @AfterClass
    public static void afterClass() {
        threadPool.close();
    }

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new InferencePluginWithModelRegistry(Settings.EMPTY));
    }

    @Override
    protected NamedWriteableRegistry writableRegistry() {
        if (namedWriteableRegistry == null) {
            namedWriteableRegistry = new NamedWriteableRegistry(getNamedWriteables());
        }

        return namedWriteableRegistry;
    }

    @Override
    public void testFieldHasValue() {
        assumeTrue("random test inherited from MapperServiceTestCase", false);
    }

    @Override
    public void testFieldHasValueWithEmptyFieldInfos() {
        assumeTrue("random test inherited from MapperServiceTestCase", false);
    }

    public void testSerialization() throws Exception {
        serializationTestCase(TransportVersion.current());
    }

    public void testBwCSerialization() throws Exception {
        for (int i = 0; i < 100; i++) {
            TransportVersion transportVersion = TransportVersionUtils.randomVersionNotSupporting(TransportVersion.current());
            serializationTestCase(transportVersion);
        }
    }

    public void testCcsSerializationWithMinimizeRoundTripsTrue() throws Exception {
        final String inferenceField = "semantic_field";
        final T inferenceFieldQuery = createQueryBuilder(inferenceField);
        final T nonInferenceFieldQuery = createQueryBuilder("non_inference_field");

        // Test with the current transport version. This simulates sending the query to a remote cluster that supports semantic search CCS.
        final QueryRewriteContext contextCurrent = createQueryRewriteContext(
            Map.of("local-index", Map.of(inferenceField, SPARSE_INFERENCE_ID)),
            Map.of("remote-alias", "remote-index"),
            TransportVersion.current(),
            true
        );

        assertRewriteAndSerializeOnInferenceField(inferenceFieldQuery, contextCurrent, null, null);
        assertRewriteAndSerializeOnNonInferenceField(nonInferenceFieldQuery, contextCurrent);
    }

    public abstract void testCcsSerializationWithMinimizeRoundTripsFalse() throws Exception;

    protected void ccsSerializationWithMinimizeRoundTripsFalseTestCase(TaskType taskType, String queryName) throws Exception {
        final String inferenceId;
        final EndpointClusterState serviceSettings;
        switch (taskType) {
            case SPARSE_EMBEDDING:
                inferenceId = SPARSE_INFERENCE_ID;
                serviceSettings = SPARSE_INFERENCE_ID_SETTINGS;
                break;
            case TEXT_EMBEDDING:
                inferenceId = DENSE_INFERENCE_ID;
                serviceSettings = DENSE_INFERENCE_ID_SETTINGS;
                break;
            case EMBEDDING:
                inferenceId = EMBEDDING_INFERENCE_ID;
                serviceSettings = EMBEDDING_INFERENCE_ID_SETTINGS;
                break;
            default:
                throw new AssertionError("Unsupported task type");
        }

        final String indexName = "test-index";
        final String inferenceField = "semantic_field";
        final T inferenceFieldQuery = createQueryBuilder(inferenceField);
        final T nonInferenceFieldQuery = createQueryBuilder("non_inference_field");
        final Map<String, Map<String, String>> localIndexInferenceFields = Map.of(indexName, Map.of(inferenceField, inferenceId));

        final var remoteInferenceEndpoints = Map.of(inferenceId, serviceSettings);
        final var remoteIndexConfigs = List.of(
            new MockInferenceRemoteClusterClient.RemoteIndexConfig(indexName, Map.of(inferenceField, inferenceId))
        );

        final String currentRemoteClusterAlias = "current-remote-cluster";
        final MockInferenceRemoteClusterClient.RemoteClusterConfig currentRemoteClusterConfig =
            new MockInferenceRemoteClusterClient.RemoteClusterConfig(
                remoteInferenceEndpoints,
                remoteIndexConfigs,
                TransportVersion.current()
            );

        QueryRewriteContext currentRemoteClusterContext = createQueryRewriteContext(
            localIndexInferenceFields,
            TransportVersion.current(),
            false,
            Map.of(currentRemoteClusterAlias, currentRemoteClusterConfig)
        );
        assertRewriteAndSerializeOnInferenceField(inferenceFieldQuery, currentRemoteClusterContext, null, null);
        assertRewriteAndSerializeOnNonInferenceField(nonInferenceFieldQuery, currentRemoteClusterContext);

        final String preCcsRemoteClusterAlias = "pre-ccs-remote-cluster";
        final MockInferenceRemoteClusterClient.RemoteClusterConfig preCcsRemoteClusterConfig =
            new MockInferenceRemoteClusterClient.RemoteClusterConfig(
                remoteInferenceEndpoints,
                remoteIndexConfigs,
                TransportVersionUtils.getPreviousVersion(GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV)
            );

        QueryRewriteContext preCcsRemoteClusterContext = createQueryRewriteContext(
            localIndexInferenceFields,
            TransportVersion.current(),
            false,
            Map.of(preCcsRemoteClusterAlias, preCcsRemoteClusterConfig)
        );
        String unsupportedRemote = "One or more remote clusters do not support "
            + queryName
            + " against a [semantic_text] field in cross-cluster search. Please update all clusters to at least "
            + GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV.toReleaseVersion()
            + ".";

        assertRewriteAndSerializeOnInferenceField(
            inferenceFieldQuery,
            preCcsRemoteClusterContext,
            // A search request can turn the setting back on, so it is offered the alternative.
            new IllegalArgumentException(unsupportedRemote + " Alternatively, set [ccs_minimize_roundtrips] to true."),
            null
        );
        assertRewriteAndSerializeOnNonInferenceField(nonInferenceFieldQuery, preCcsRemoteClusterContext);

        // A caller that leaves the setting unset - ES|QL - has no such alternative and is not offered one.
        QueryRewriteContext esqlStyleContext = createQueryRewriteContext(
            localIndexInferenceFields,
            TransportVersion.current(),
            null,
            Map.of(preCcsRemoteClusterAlias, preCcsRemoteClusterConfig)
        );
        assertRewriteAndSerializeOnInferenceField(
            inferenceFieldQuery,
            esqlStyleContext,
            new IllegalArgumentException(unsupportedRemote),
            null
        );
    }

    public void testCcsBwCSerialization() throws Exception {
        final String inferenceField = "semantic_field";
        final T inferenceFieldQuery = createQueryBuilder(inferenceField);
        final T nonInferenceFieldQuery = createQueryBuilder("non_inference_field");

        for (int i = 0; i < 100; i++) {
            TransportVersion transportVersion = TransportVersionUtils.randomVersionNotSupporting(TransportVersion.current());

            QueryRewriteContext queryRewriteContext = createQueryRewriteContext(
                Map.of("local-index", Map.of(inferenceField, SPARSE_INFERENCE_ID)),
                Map.of("remote-alias", "remote-index"),
                transportVersion,
                true
            );

            Exception expectedRewriteException = null;
            Exception expectedSerializationException = null;
            if (transportVersion.supports(SEMANTIC_SEARCH_CCS_SUPPORT) == false) {
                if (transportVersion.supports(NEW_SEMANTIC_QUERY_INTERCEPTORS)) {
                    // Transport version is new enough to support the new interceptors, but not new enough to support CCS. This simulates if
                    // one of the local or remote cluster data nodes is out of date.
                    expectedSerializationException = new IllegalArgumentException(
                        "One or more nodes does not support "
                            + inferenceFieldQuery.getName()
                            + " query cross-cluster search when querying a ["
                            + SemanticTextFieldMapper.CONTENT_TYPE
                            + "] field. Please update all nodes to at least Elasticsearch "
                            + SEMANTIC_SEARCH_CCS_SUPPORT.toReleaseVersion()
                            + "."
                    );
                } else {
                    // Transport version indicates usage of the legacy interceptors. This simulates if one of the local cluster data nodes
                    // is out of date to the point that it can't use the new interceptors.
                    expectedRewriteException = new IllegalArgumentException(
                        inferenceFieldQuery.getName()
                            + " query does not support cross-cluster search when querying a ["
                            + SemanticTextFieldMapper.CONTENT_TYPE
                            + "] field in a mixed-version cluster. Please update all nodes to at least Elasticsearch "
                            + SEMANTIC_SEARCH_CCS_SUPPORT.toReleaseVersion()
                            + "."
                    );
                }
            }

            assertRewriteAndSerializeOnInferenceField(
                inferenceFieldQuery,
                queryRewriteContext,
                expectedRewriteException,
                expectedSerializationException
            );
            assertRewriteAndSerializeOnNonInferenceField(nonInferenceFieldQuery, queryRewriteContext);
        }
    }

    public void testSerializationRemoteClusterInferenceResults() throws Exception {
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

        // It doesn't matter that the original query doesn't refer to an inference ID in the inference results map or if the inference
        // results in the map don't match the type expected by the query. This only tests serialization, so it only matters that both
        // the original query and the inference results map exists.
        QueryBuilder interceptedQuery = createInterceptedQueryBuilder(createQueryBuilder(randomAlphaOfLength(5)), inferenceResultsMap);

        // Test with the current transport version, which should work
        QueryBuilder deserializedQuery = copyNamedWriteable(interceptedQuery, writableRegistry(), QueryBuilder.class);
        assertThat(deserializedQuery, equalTo(interceptedQuery));

        // Test with a transport version prior to cluster alias support, which should fail
        TransportVersion transportVersion = TransportVersionUtils.getPreviousVersion(INFERENCE_RESULTS_MAP_WITH_CLUSTER_ALIAS);
        IllegalArgumentException e = assertThrows(
            IllegalArgumentException.class,
            () -> copyNamedWriteable(interceptedQuery, writableRegistry(), QueryBuilder.class, transportVersion)
        );
        assertThat(e.getMessage(), equalTo("Cannot serialize remote cluster inference results in a mixed-version cluster"));
    }

    protected List<NamedWriteableRegistry.Entry> getNamedWriteables() {
        List<NamedWriteableRegistry.Entry> entries = new ArrayList<>();
        getPlugins().forEach(plugin -> entries.addAll(plugin.getNamedWriteables()));
        entries.addAll(new MlInferenceNamedXContentProvider().getNamedWriteables());

        SearchModule searchModule = new SearchModule(
            Settings.EMPTY,
            getPlugins().stream().filter(p -> p instanceof SearchPlugin).map(p -> (SearchPlugin) p).toList()
        );
        entries.addAll(searchModule.getNamedWriteables());

        return entries;
    }

    protected T createQueryBuilder(String field) {
        return createQueryBuilder(field, true);
    }

    /**
     * Creates a query for the given field. When {@code explicitInferenceId} is {@code false}, the query must not specify an inference
     * ID, so that its input is forwarded to the field's inference endpoint. Query types that have no inference ID ignore the flag.
     */
    protected abstract T createQueryBuilder(String field, boolean explicitInferenceId);

    protected abstract InterceptedInferenceQueryBuilder<T> createInterceptedQueryBuilder(
        T originalQuery,
        Map<FullyQualifiedInferenceId, InferenceResults> inferenceResultsMap
    );

    protected abstract List<QueryRewriteInterceptor> createQueryRewriteInterceptors();

    protected abstract TransportVersion getMinimalSupportedVersion();

    protected abstract void assertCoordinatorNodeRewriteOnInferenceField(
        QueryBuilder original,
        QueryBuilder rewritten,
        TransportVersion transportVersion,
        QueryRewriteContext queryRewriteContext
    ) throws Exception;

    protected abstract void assertCoordinatorNodeRewriteOnNonInferenceField(QueryBuilder original, QueryBuilder rewritten);

    protected void serializationTestCase(TransportVersion transportVersion) throws Exception {
        final String semanticField = "semantic_field";
        final String mixedField = "mixed_field";
        final String textField = "text_field";
        final TestIndex testIndex1 = new TestIndex(
            "test-index-1",
            Map.of(semanticField, SPARSE_INFERENCE_ID, mixedField, DENSE_INFERENCE_ID),
            Map.of(textField, Map.of("type", "text"))
        );
        final TestIndex testIndex2 = new TestIndex(
            "test-index-2",
            Map.of(semanticField, SPARSE_INFERENCE_ID),
            Map.of(mixedField, Map.of("type", "text"), textField, Map.of("type", "text"))
        );
        final QueryRewriteContext queryRewriteContext = createQueryRewriteContext(
            Map.of(testIndex1.name(), testIndex1.semanticTextFields(), testIndex2.name(), testIndex2.semanticTextFields()),
            Map.of(),
            transportVersion,
            null
        );

        // Query a semantic text field in both indices
        QueryBuilder originalSemantic = createQueryBuilder(semanticField);
        assertRewriteAndSerializeOnInferenceField(originalSemantic, queryRewriteContext, null, null);

        // Query a field that is a semantic text field in one index
        QueryBuilder originalMixed = createQueryBuilder(mixedField);
        assertRewriteAndSerializeOnInferenceField(originalMixed, queryRewriteContext, null, null);

        // Query a text field in both indices
        QueryBuilder originalText = createQueryBuilder(textField);
        assertRewriteAndSerializeOnNonInferenceField(originalText, queryRewriteContext);
    }

    public void testCoordinatorNodeRewrite_RemoteInferenceError() throws Exception {
        final String inferenceId = randomAlphaOfLength(8);
        final String field = randomAlphaOfLength(8);
        final String remoteClusterAlias = randomAlphaOfLength(8);

        // The generator below fails every request, so the settings of the endpoint don't matter
        Map<String, EndpointClusterState> remoteEndpoints = Map.of(inferenceId, EMBEDDING_INFERENCE_ID_SETTINGS);
        var remoteConfig = new MockInferenceRemoteClusterClient.RemoteClusterConfig(
            remoteEndpoints,
            List.of(new MockInferenceRemoteClusterClient.RemoteIndexConfig(randomAlphaOfLength(8), Map.of(field, inferenceId))),
            TransportVersion.current()
        );

        // Without an explicit inference ID, the query input is forwarded to the field's inference endpoint, on the remote cluster
        T query = createQueryBuilder(field, false);

        CheckedBiConsumer<Exception, RestStatus, Exception> assertRemoteError = (cause, expectedStatus) -> {
            MockInferenceGenerator remoteGenerator = new MockInferenceGenerator(remoteEndpoints) {
                @Override
                public InferenceResults generate(String requestedInferenceId, String input) {
                    assertThat(requestedInferenceId, equalTo(inferenceId));
                    return new ErrorInferenceResults(cause);
                }
            };
            var remoteClient = new MockInferenceRemoteClusterClient(remoteConfig, remoteGenerator);
            var remoteClusterConfigs = Map.of(remoteClusterAlias, remoteConfig);

            // MockInferenceClient creates its own remote cluster clients from the configs, so swap in the one with the failing generator
            var client = new MockInferenceClient(threadPool, Map.of(), remoteClusterConfigs) {
                @Override
                public RemoteClusterClient getRemoteClusterClient(
                    String clusterAlias,
                    Executor responseExecutor,
                    RemoteClusterService.DisconnectedStrategy disconnectedStrategy
                ) {
                    return remoteClient;
                }
            };

            // Remote inference is only requested when the coordinator node does not minimize round trips
            QueryRewriteContext queryRewriteContext = createQueryRewriteContext(
                Map.of(),
                TransportVersion.current(),
                false,
                remoteClusterConfigs,
                client
            );

            InferenceException e = assertThrows(InferenceException.class, () -> rewriteAndFetch(query, queryRewriteContext));

            // The message names the remote cluster that the inference ID was resolved on
            assertThat(e.getMessage(), equalTo("Inference ID [" + remoteClusterAlias + ":" + inferenceId + "] query inference error"));
            assertThat(e.getCause(), instanceOf(cause.getClass()));
            assertThat(e.getCause().getMessage(), equalTo(cause.getMessage()));
            assertThat(e.status(), equalTo(expectedStatus));
        };

        // The status of the failure is taken from the remote error
        assertRemoteError.accept(new IllegalArgumentException(randomAlphaOfLength(10)), RestStatus.BAD_REQUEST);
        assertRemoteError.accept(new IllegalStateException(randomAlphaOfLength(10)), RestStatus.INTERNAL_SERVER_ERROR);
    }

    protected QueryRewriteContext createQueryRewriteContext(
        List<TestIndex> testIndices,
        Map<String, String> remoteIndexNames,
        TransportVersion minTransportVersion,
        Boolean ccsMinimizeRoundTrips
    ) {
        Map<String, Map<String, String>> localIndexInferenceFields = new HashMap<>();
        for (TestIndex testIndex : testIndices) {
            localIndexInferenceFields.put(testIndex.name(), testIndex.semanticTextFields());
        }

        return createQueryRewriteContext(localIndexInferenceFields, remoteIndexNames, minTransportVersion, ccsMinimizeRoundTrips);
    }

    protected QueryRewriteContext createQueryRewriteContext(
        Map<String, Map<String, String>> localIndexInferenceFields,
        Map<String, String> remoteIndexNames,
        TransportVersion minTransportVersion,
        Boolean ccsMinimizeRoundTrips
    ) {
        // Convert remote index names into remote cluster configs
        Map<String, MockInferenceRemoteClusterClient.RemoteClusterConfig> remoteClusterConfigs = remoteIndexNames.entrySet()
            .stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    entry -> new MockInferenceRemoteClusterClient.RemoteClusterConfig(
                        Map.of(),
                        List.of(new MockInferenceRemoteClusterClient.RemoteIndexConfig(entry.getValue(), Map.of())),
                        TransportVersion.current()
                    )
                )
            );

        return createQueryRewriteContext(localIndexInferenceFields, minTransportVersion, ccsMinimizeRoundTrips, remoteClusterConfigs);
    }

    protected QueryRewriteContext createQueryRewriteContext(
        Map<String, Map<String, String>> localIndexInferenceFields,
        TransportVersion minTransportVersion,
        Boolean ccsMinimizeRoundTrips,
        Map<String, MockInferenceRemoteClusterClient.RemoteClusterConfig> remoteClusterConfigs
    ) {
        return createQueryRewriteContext(
            localIndexInferenceFields,
            minTransportVersion,
            ccsMinimizeRoundTrips,
            remoteClusterConfigs,
            new MockInferenceClient(threadPool, INFERENCE_ENDPOINT_MAP, remoteClusterConfigs)
        );
    }

    protected QueryRewriteContext createQueryRewriteContext(
        Map<String, Map<String, String>> localIndexInferenceFields,
        TransportVersion minTransportVersion,
        Boolean ccsMinimizeRoundTrips,
        Map<String, MockInferenceRemoteClusterClient.RemoteClusterConfig> remoteClusterConfigs,
        MockInferenceClient inferenceClient
    ) {
        Map<Index, IndexMetadata> indexMetadata = new HashMap<>();
        for (var indexEntry : localIndexInferenceFields.entrySet()) {
            String indexName = indexEntry.getKey();
            Map<String, String> inferenceFields = localIndexInferenceFields.get(indexName);

            Index index = new Index(indexName, randomAlphaOfLength(10));
            IndexMetadata.Builder indexMetadataBuilder = IndexMetadata.builder(index.getName())
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                        .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
                )
                .numberOfShards(1)
                .numberOfReplicas(0);

            for (var inferenceFieldEntry : inferenceFields.entrySet()) {
                String inferenceFieldName = inferenceFieldEntry.getKey();
                String inferenceId = inferenceFieldEntry.getValue();
                indexMetadataBuilder.putInferenceField(
                    new InferenceFieldMetadata(inferenceFieldName, inferenceId, new String[] { inferenceFieldName }, null)
                );
            }

            indexMetadata.put(index, indexMetadataBuilder.build());
        }

        Map<String, OriginalIndices> remoteIndices = new HashMap<>();
        remoteClusterConfigs.forEach((clusterAlias, remoteClusterConfig) -> {
            String[] indices = remoteClusterConfig.indexConfigs()
                .stream()
                .map(MockInferenceRemoteClusterClient.RemoteIndexConfig::indexName)
                .toArray(String[]::new);
            remoteIndices.put(clusterAlias, new OriginalIndices(indices, IndicesOptions.DEFAULT));
        });

        ResolvedIndices resolvedIndices = new MockResolvedIndices(
            remoteIndices,
            new OriginalIndices(localIndexInferenceFields.keySet().toArray(new String[0]), IndicesOptions.DEFAULT),
            indexMetadata
        );

        QueryRewriteInterceptor interceptor = QueryRewriteInterceptor.multi(
            createQueryRewriteInterceptors().stream().collect(Collectors.toMap(QueryRewriteInterceptor::getQueryName, Function.identity()))
        );

        return new QueryRewriteContext(
            null,
            inferenceClient,
            null,
            minTransportVersion,
            RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
            resolvedIndices,
            null,
            interceptor,
            ccsMinimizeRoundTrips
        );
    }

    protected QueryRewriteContext createIndexMetadataContext(
        String indexName,
        Map<String, String> semanticTextFields,
        Map<String, Map<String, Object>> nonInferenceFields
    ) throws IOException {
        return createIndexMetadataContext(indexName, semanticTextFields, nonInferenceFields, SemanticTextFieldMapper.CONTENT_TYPE);
    }

    protected QueryRewriteContext createIndexMetadataContext(
        String indexName,
        Map<String, String> semanticFields,
        Map<String, Map<String, Object>> nonInferenceFields,
        String semanticFieldContentType
    ) throws IOException {
        Client client = new NoOpClient(threadPool);

        Index index = new Index(indexName, randomAlphaOfLength(10));
        IndexMetadata.Builder indexMetadataBuilder = IndexMetadata.builder(index.getName())
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_INDEX_UUID, index.getUUID())
            )
            .numberOfShards(1)
            .numberOfReplicas(0);

        try (XContentBuilder mappings = XContentFactory.jsonBuilder()) {
            mappings.startObject().startObject("_doc").startObject("properties");

            for (var entry : semanticFields.entrySet()) {
                String fieldName = entry.getKey();
                String inferenceId = entry.getValue();
                EndpointClusterState modelSettings = INFERENCE_ENDPOINT_MAP.get(inferenceId);
                if (modelSettings == null) {
                    throw new IllegalArgumentException("No model settings for inference ID [" + inferenceId + "]");
                }

                mappings.startObject(fieldName);
                mappings.field("type", semanticFieldContentType);
                mappings.field("inference_id", inferenceId);
                mappings.field("model_settings", modelSettings);
                mappings.endObject();
            }
            for (var entry : nonInferenceFields.entrySet()) {
                String fieldName = entry.getKey();
                Map<String, Object> properties = entry.getValue();

                mappings.startObject(fieldName);
                for (var propertyEntry : properties.entrySet()) {
                    mappings.field(propertyEntry.getKey(), propertyEntry.getValue());
                }
                mappings.endObject();
            }

            mappings.endObject().endObject().endObject();

            MapperService mapperService = createMapperService(mappings);
            MappingLookup mappingLookup = mapperService.mappingLookup();
            IndexSettings indexSettings = new IndexSettings(indexMetadataBuilder.build(), Settings.EMPTY);

            return new QueryRewriteContext(
                null,
                client,
                null,
                mapperService,
                mappingLookup,
                Map.of(),
                indexSettings,
                null,
                RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
                index,
                pattern -> Regex.simpleMatch(pattern, index.getName()),
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                false,
                false
            );
        }
    }

    protected void assertRewriteAndSerializeOnInferenceField(
        QueryBuilder originalQuery,
        QueryRewriteContext queryRewriteContext,
        Exception expectedRewriteException,
        Exception expectedSerializationException
    ) throws Exception {
        if (expectedRewriteException != null) {
            Exception actualException = assertThrows(Exception.class, () -> rewriteAndFetch(originalQuery, queryRewriteContext));
            assertThat(actualException, instanceOf(expectedRewriteException.getClass()));
            assertThat(actualException.getMessage(), equalTo(expectedRewriteException.getMessage()));
            return;
        }
        QueryBuilder rewrittenQuery = rewriteAndFetch(originalQuery, queryRewriteContext);

        TransportVersion serializationTransportVersion = queryRewriteContext.getMinTransportVersion();
        if (expectedSerializationException != null) {
            Exception actualException = assertThrows(
                Exception.class,
                () -> copyNamedWriteable(rewrittenQuery, writableRegistry(), QueryBuilder.class, serializationTransportVersion)
            );
            assertThat(actualException, instanceOf(expectedSerializationException.getClass()));
            assertThat(actualException.getMessage(), equalTo(expectedSerializationException.getMessage()));
            return;
        }
        QueryBuilder serializedQuery = copyNamedWriteable(
            rewrittenQuery,
            writableRegistry(),
            QueryBuilder.class,
            serializationTransportVersion
        );

        // Run the original query through a serialization cycle to account for any BwC logic applied through the transport version
        QueryBuilder originalSerializedQuery = copyNamedWriteable(
            originalQuery,
            writableRegistry(),
            QueryBuilder.class,
            serializationTransportVersion
        );

        // Disable query interception when checking the results of coordinator node rewrite so that the query rewrite context can be used
        // to populate inference results without triggering another query interception. In production this is achieved by wrapping with
        // InterceptedQueryBuilderWrapper, but we do not have access to that in this test.
        disableQueryInterception(
            queryRewriteContext,
            () -> assertCoordinatorNodeRewriteOnInferenceField(
                originalSerializedQuery,
                serializedQuery,
                queryRewriteContext.getMinTransportVersion(),
                queryRewriteContext
            )
        );
    }

    protected void assertRewriteAndSerializeOnNonInferenceField(QueryBuilder originalQuery, QueryRewriteContext queryRewriteContext)
        throws IOException {
        TransportVersion serializationVersion = queryRewriteContext.getMinTransportVersion();

        // Run the original query through a serialization cycle to account for any BwC logic applied through the transport version
        QueryBuilder originalSerializedQuery = copyNamedWriteable(
            originalQuery,
            writableRegistry(),
            QueryBuilder.class,
            serializationVersion
        );

        QueryBuilder rewrittenQuery = rewriteAndFetch(originalQuery, queryRewriteContext);
        QueryBuilder serializedQuery = copyNamedWriteable(rewrittenQuery, writableRegistry(), QueryBuilder.class, serializationVersion);
        assertCoordinatorNodeRewriteOnNonInferenceField(originalSerializedQuery, serializedQuery);
    }

    protected static <T extends Rewriteable<T>> T rewriteAndFetch(T rewritable, QueryRewriteContext queryRewriteContext) {
        PlainActionFuture<T> future = new PlainActionFuture<>();
        Rewriteable.rewriteAndFetch(rewritable, queryRewriteContext, future);
        return future.actionGet();
    }

    protected static void disableQueryInterception(QueryRewriteContext queryRewriteContext, CheckedRunnable<Exception> runnable)
        throws Exception {
        disableQueryInterception(queryRewriteContext, () -> {
            runnable.run();
            return null;
        });
    }

    protected static <T> T disableQueryInterception(QueryRewriteContext queryRewriteContext, CheckedSupplier<T, Exception> supplier)
        throws Exception {

        T result;
        QueryRewriteInterceptor interceptor = queryRewriteContext.getQueryRewriteInterceptor();
        try {
            queryRewriteContext.setQueryRewriteInterceptor(null);
            result = supplier.get();
        } finally {
            queryRewriteContext.setQueryRewriteInterceptor(interceptor);
        }

        return result;
    }

    protected static QueryRewriteContext instrumentQueryRewriteContext(
        QueryRewriteContext queryRewriteContext,
        Answer<?> executeAsyncActionsAnswer
    ) {
        QueryRewriteContext instrumented = spy(queryRewriteContext);
        doAnswer(executeAsyncActionsAnswer).when(instrumented).executeAsyncActions(any());
        return instrumented;
    }

    protected static Answer<?> assertSingleUniqueAsyncAction(QueryRewriteContext queryRewriteContext) {
        return invocation -> {
            var uniqueAsyncActions = QueryRewriteContextTestUtils.getUniqueAsyncActions(queryRewriteContext);
            assertThat(uniqueAsyncActions.size(), equalTo(1));
            uniqueAsyncActions.forEach((k, v) -> assertThat(v.size(), equalTo(1)));
            return invocation.callRealMethod();
        };
    }

    private static ModelRegistry createModelRegistry(ThreadPool threadPool) {
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        ModelRegistry modelRegistry = spy(
            new ModelRegistry(clusterService, new NoOpClient(threadPool), Utils.noopInferenceIndexMappingManager())
        );
        modelRegistry.clusterChanged(new ClusterChangedEvent("init", clusterService.state(), clusterService.state()) {
            @Override
            public boolean localNodeMaster() {
                return false;
            }
        });

        doAnswer(i -> {
            String inferenceId = i.getArgument(0);
            EndpointClusterState settings = INFERENCE_ENDPOINT_MAP.get(inferenceId);
            if (settings == null) {
                throw new ResourceNotFoundException(inferenceId + " does not exist");
            }
            return settings;
        }).when(modelRegistry).getEndpointClusterState(anyString());

        return modelRegistry;
    }

    protected record TestIndex(String name, Map<String, String> semanticTextFields, Map<String, Map<String, Object>> nonInferenceFields) {}
}
