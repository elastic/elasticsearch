/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.queries;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.plugins.internal.rewriter.QueryRewriteInterceptor;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.transport.RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

public class InterceptedInferenceMatchQueryBuilderTests extends AbstractInterceptedInferenceQueryBuilderTestCase<MatchQueryBuilder> {

    private static final TransportVersion NEW_SEMANTIC_QUERY_INTERCEPTORS = TransportVersion.fromName("new_semantic_query_interceptors");

    @Override
    protected MatchQueryBuilder createQueryBuilder(String field, boolean explicitInferenceId) {
        // A match query has no inference ID, so the flag is ignored
        return new MatchQueryBuilder(field, "foo").boost(randomFloatBetween(0.1f, 4.0f, true)).queryName(randomAlphanumericOfLength(5));
    }

    @Override
    protected InterceptedInferenceQueryBuilder<MatchQueryBuilder> createInterceptedQueryBuilder(
        MatchQueryBuilder originalQuery,
        Map<FullyQualifiedInferenceId, InferenceResults> inferenceResultsMap
    ) {
        return new InterceptedInferenceMatchQueryBuilder(originalQuery, inferenceResultsMap);
    }

    @Override
    protected List<QueryRewriteInterceptor> createQueryRewriteInterceptors() {
        return List.of(new SemanticMatchQueryRewriteInterceptor());
    }

    @Override
    protected TransportVersion getMinimalSupportedVersion() {
        return new MatchQueryBuilder("foo", "bar").getMinimalSupportedVersion();
    }

    @Override
    protected void assertCoordinatorNodeRewriteOnInferenceField(
        QueryBuilder original,
        QueryBuilder rewritten,
        TransportVersion transportVersion,
        QueryRewriteContext queryRewriteContext
    ) throws Exception {
        assertThat(original, instanceOf(MatchQueryBuilder.class));
        if (transportVersion.supports(NEW_SEMANTIC_QUERY_INTERCEPTORS)) {
            assertThat(rewritten, instanceOf(InterceptedInferenceMatchQueryBuilder.class));

            InterceptedInferenceMatchQueryBuilder intercepted = (InterceptedInferenceMatchQueryBuilder) rewritten;
            assertThat(intercepted.originalQuery, equalTo(original));
            assertThat(intercepted.getInferenceResults(), notNullValue());
            assertThat(intercepted.getInferenceResults().keySet(), not(empty()));
        } else {
            // Rewrite using the query rewrite context to populate the inference results
            @SuppressWarnings("deprecation")
            QueryBuilder expectedLegacyIntercepted = new LegacySemanticMatchQueryRewriteInterceptor().interceptAndRewrite(
                queryRewriteContext,
                original
            );
            QueryBuilder expectedLegacyRewritten = rewriteAndFetch(expectedLegacyIntercepted, queryRewriteContext);

            // Run the expected query through a serialization cycle to align the inference results map representations
            QueryBuilder expectedLegacySerialized = copyNamedWriteable(
                expectedLegacyRewritten,
                writableRegistry(),
                QueryBuilder.class,
                transportVersion
            );

            assertThat(rewritten, equalTo(expectedLegacySerialized));
        }
    }

    @Override
    protected void assertCoordinatorNodeRewriteOnNonInferenceField(QueryBuilder original, QueryBuilder rewritten) {
        assertThat(original, instanceOf(MatchQueryBuilder.class));
        assertThat(rewritten, equalTo(original));
    }

    public void testInterceptAndRewrite() throws Exception {
        final String field = "test_field";
        final String queryText = "foo";
        final TestIndex testIndex1 = new TestIndex("test-index-1", Map.of(field, DENSE_INFERENCE_ID), Map.of());
        final TestIndex testIndex2 = new TestIndex("test-index-2", Map.of(field, SPARSE_INFERENCE_ID), Map.of());
        final TestIndex testIndex3 = new TestIndex("test-index-3", Map.of(), Map.of(field, Map.of("type", "text")));
        final MatchQueryBuilder matchQuery = new MatchQueryBuilder(field, queryText).boost(3.0f).queryName("bar");

        // Perform coordinator node rewrite
        final QueryRewriteContext queryRewriteContext = createQueryRewriteContext(
            Map.of(
                testIndex1.name(),
                testIndex1.semanticTextFields(),
                testIndex2.name(),
                testIndex2.semanticTextFields(),
                testIndex3.name(),
                testIndex3.semanticTextFields()
            ),
            Map.of(),
            TransportVersion.current(),
            null
        );
        QueryBuilder coordinatorRewritten = rewriteAndFetch(matchQuery, queryRewriteContext);

        // Use a serialization cycle to strip InterceptedQueryBuilderWrapper
        coordinatorRewritten = copyNamedWriteable(coordinatorRewritten, writableRegistry(), QueryBuilder.class);
        assertThat(coordinatorRewritten, instanceOf(InterceptedInferenceMatchQueryBuilder.class));
        InterceptedInferenceMatchQueryBuilder coordinatorIntercepted = (InterceptedInferenceMatchQueryBuilder) coordinatorRewritten;
        assertThat(coordinatorIntercepted.originalQuery, equalTo(matchQuery));
        assertThat(coordinatorIntercepted.inferenceResultsMap, notNullValue());
        assertThat(coordinatorIntercepted.inferenceResultsMap.size(), equalTo(2));
        assertThat(
            coordinatorIntercepted.inferenceResultsMap.containsKey(
                new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, DENSE_INFERENCE_ID)
            ),
            is(true)
        );
        assertThat(
            coordinatorIntercepted.inferenceResultsMap.containsKey(
                new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, SPARSE_INFERENCE_ID)
            ),
            is(true)
        );

        final SemanticQueryBuilder expectedSemanticQuery = new SemanticQueryBuilder(
            field,
            queryText,
            null,
            coordinatorIntercepted.inferenceResultsMap
        ).boost(matchQuery.boost()).queryName(matchQuery.queryName());

        // Perform data node rewrite on test index 1
        final QueryRewriteContext indexMetadataContextTestIndex1 = createIndexMetadataContext(
            testIndex1.name(),
            testIndex1.semanticTextFields(),
            testIndex1.nonInferenceFields()
        );
        QueryBuilder dataRewrittenTestIndex1 = rewriteAndFetch(coordinatorIntercepted, indexMetadataContextTestIndex1);
        assertThat(dataRewrittenTestIndex1, equalTo(expectedSemanticQuery));

        // Perform data node rewrite on test index 2
        final QueryRewriteContext indexMetadataContextTestIndex2 = createIndexMetadataContext(
            testIndex2.name(),
            testIndex2.semanticTextFields(),
            testIndex2.nonInferenceFields()
        );
        QueryBuilder dataRewrittenTestIndex2 = rewriteAndFetch(coordinatorIntercepted, indexMetadataContextTestIndex2);
        assertThat(dataRewrittenTestIndex2, equalTo(expectedSemanticQuery));

        // Perform data node rewrite on test index 3
        final QueryRewriteContext indexMetadataContextTestIndex3 = createIndexMetadataContext(
            testIndex3.name(),
            testIndex3.semanticTextFields(),
            testIndex3.nonInferenceFields()
        );
        QueryBuilder dataRewrittenTestIndex3 = rewriteAndFetch(coordinatorIntercepted, indexMetadataContextTestIndex3);
        assertThat(dataRewrittenTestIndex3, equalTo(matchQuery));
    }

    public void testAliasWithDifferentConcreteTargetsCollectsBothInferenceResults() throws Exception {
        String alias = "body_alias";
        TestIndex first = new TestIndex(
            "first",
            Map.of("article.body", DENSE_INFERENCE_ID),
            Map.of(alias, Map.of("type", "alias", "path", "article.body"))
        );
        TestIndex second = new TestIndex(
            "second",
            Map.of("message", SPARSE_INFERENCE_ID),
            Map.of(alias, Map.of("type", "alias", "path", "message"))
        );
        Map<String, QueryRewriteContext> shardContexts = new HashMap<>();
        MockInferenceClient client = new MockInferenceClient(
            threadPool,
            Map.of(DENSE_INFERENCE_ID, DENSE_INFERENCE_ID_SETTINGS, SPARSE_INFERENCE_ID, SPARSE_INFERENCE_ID_SETTINGS),
            Map.of()
        );
        QueryRewriteContext context = createQueryRewriteContext(
            Map.of(first.name(), first.semanticTextFields(), second.name(), second.semanticTextFields()),
            TransportVersion.current(),
            null,
            Map.of(),
            client
        );
        Map<Index, IndexMetadata> metadata = new HashMap<>(context.getResolvedIndices().getConcreteLocalIndicesMetadata());
        for (TestIndex testIndex : List.of(first, second)) {
            QueryRewriteContext shardContext = createIndexMetadataContext(
                testIndex.name(),
                testIndex.semanticTextFields(),
                testIndex.nonInferenceFields()
            );
            shardContexts.put(testIndex.name(), shardContext);
            assertThat(
                shardContext.getMappingLookup().getFieldType(alias).name(),
                equalTo(testIndex.semanticTextFields().keySet().iterator().next())
            );
            MappingMetadata mapping = testIndex == first
                ? new MappingMetadata(createMapperService(shardContext.getMappingLookup().mappingSource().string()).documentMapper())
                : new MappingMetadata(shardContext.getMappingLookup().mappingSource());
            metadata.replaceAll(
                (index, value) -> index.getName().equals(testIndex.name())
                    ? IndexMetadata.builder(value).putMapping(mapping).build()
                    : value
            );
        }
        context = new QueryRewriteContext(
            null,
            client,
            null,
            TransportVersion.current(),
            LOCAL_CLUSTER_GROUP_KEY,
            new ResolvedIndices(Map.of(), context.getResolvedIndices().getLocalIndices(), metadata),
            null,
            new SemanticMatchQueryRewriteInterceptor(),
            null
        );

        // Both concrete names work; only the per-index alias resolution differs in the query under test.
        assertNotNull(
            SemanticMatchResults.find(rewriteAndFetch(new MatchQueryBuilder("article.body", "foo"), context), null, DENSE_INFERENCE_ID)
        );
        assertNotNull(
            SemanticMatchResults.find(rewriteAndFetch(new MatchQueryBuilder("message", "foo"), context), null, SPARSE_INFERENCE_ID)
        );
        QueryBuilder rewritten = rewriteAndFetch(new MatchQueryBuilder(alias, "foo"), context);
        assertNotNull(SemanticMatchResults.find(rewritten, null, DENSE_INFERENCE_ID));
        assertNotNull(SemanticMatchResults.find(rewritten, null, SPARSE_INFERENCE_ID));
        QueryBuilder unwrapped = copyNamedWriteable(rewritten, writableRegistry(), QueryBuilder.class);
        assertThat(unwrapped, instanceOf(InterceptedInferenceMatchQueryBuilder.class));
        for (QueryRewriteContext shardContext : shardContexts.values()) {
            assertThat(rewriteAndFetch(unwrapped, shardContext), instanceOf(SemanticQueryBuilder.class));
        }
    }

    public void testOverlappingEndpointSetsShareInferenceForTheSameText() throws Exception {
        Map<String, Integer> requests = new HashMap<>();
        // Count requests at the existing fake service boundary; the interceptor and inference action registry are real.
        MockInferenceClient client = new MockInferenceClient(
            threadPool,
            Map.of(DENSE_INFERENCE_ID, DENSE_INFERENCE_ID_SETTINGS, SPARSE_INFERENCE_ID, SPARSE_INFERENCE_ID_SETTINGS),
            Map.of()
        ) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof InferenceAction.Request inference) {
                    requests.merge(inference.getInferenceEntityId(), 1, Integer::sum);
                }
                super.doExecute(action, request, listener);
            }
        };
        QueryRewriteContext context = createQueryRewriteContext(
            Map.of("first", Map.of("body", DENSE_INFERENCE_ID, "title", DENSE_INFERENCE_ID), "second", Map.of("body", SPARSE_INFERENCE_ID)),
            TransportVersion.current(),
            null,
            Map.of(),
            client
        );
        ScopedQueries rewritten = rewriteAndFetch(scopedQueries(context, "dragons"), context);

        assertNotNull(SemanticMatchResults.find(rewritten.broad(), null, DENSE_INFERENCE_ID));
        assertNotNull(SemanticMatchResults.find(rewritten.broad(), null, SPARSE_INFERENCE_ID));
        assertNotNull(SemanticMatchResults.find(rewritten.narrow(), null, DENSE_INFERENCE_ID));
        assertNotNull(SemanticMatchResults.find(rewritten.otherText(), null, DENSE_INFERENCE_ID));
        // Both dragons queries share one dense request; phoenix requires another in the same async batch.
        assertThat(requests, equalTo(Map.of(DENSE_INFERENCE_ID, 2, SPARSE_INFERENCE_ID, 1)));
    }

    public void testRequiredEndpointFailureCompletesSharedScopedRewrite() {
        MockInferenceClient client = new MockInferenceClient(threadPool, Map.of(), Map.of());
        QueryRewriteContext context = createQueryRewriteContext(
            Map.of("first", Map.of("body", DENSE_INFERENCE_ID, "title", DENSE_INFERENCE_ID)),
            TransportVersion.current(),
            null,
            Map.of(),
            client
        );
        PlainActionFuture<ScopedQueries> result = new PlainActionFuture<>();

        Rewriteable.rewriteAndFetch(scopedQueries(context, "dragons"), context, EsExecutors.DIRECT_EXECUTOR_SERVICE, result);

        assertTrue(result.isDone());
        assertThat(
            expectThrows(IllegalArgumentException.class, result::actionGet).getMessage(),
            equalTo("Inference endpoint [" + DENSE_INFERENCE_ID + "] does not exist")
        );
    }

    private static ScopedQueries scopedQueries(QueryRewriteContext context, String text) {
        ResolvedIndices all = context.getResolvedIndices();
        Map<Index, IndexMetadata> first = new HashMap<>();
        all.getConcreteLocalIndicesMetadata().forEach((index, metadata) -> {
            if (index.getName().equals("first")) {
                first.put(index, metadata);
            }
        });
        QueryRewriteContext narrow = context.withResolvedIndices(
            new ResolvedIndices(Map.of(), new OriginalIndices(new String[] { "first" }, IndicesOptions.DEFAULT), first)
        );
        return new ScopedQueries(
            new MatchQueryBuilder("body", text),
            new MatchQueryBuilder("title", text),
            new MatchQueryBuilder("title", "phoenix"),
            context.withResolvedIndices(all),
            narrow
        );
    }

    /** Runs distinct relation scopes in one rewrite round, as ES|QL's MATCH and chunk builders do. */
    private record ScopedQueries(
        QueryBuilder broad,
        QueryBuilder narrow,
        QueryBuilder otherText,
        QueryRewriteContext broadContext,
        QueryRewriteContext narrowContext
    ) implements Rewriteable<ScopedQueries> {
        @Override
        public ScopedQueries rewrite(QueryRewriteContext context) throws IOException {
            QueryBuilder rewrittenBroad = broad.rewrite(broadContext);
            QueryBuilder rewrittenNarrow = narrow.rewrite(narrowContext);
            QueryBuilder rewrittenOtherText = otherText.rewrite(narrowContext);
            return rewrittenBroad == broad && rewrittenNarrow == narrow && rewrittenOtherText == otherText
                ? this
                : new ScopedQueries(rewrittenBroad, rewrittenNarrow, rewrittenOtherText, broadContext, narrowContext);
        }
    }

    @Override
    public void testCcsSerializationWithMinimizeRoundTripsFalse() throws Exception {
        ccsSerializationWithMinimizeRoundTripsFalseTestCase(TaskType.SPARSE_EMBEDDING, MatchQueryBuilder.NAME);
        ccsSerializationWithMinimizeRoundTripsFalseTestCase(TaskType.TEXT_EMBEDDING, MatchQueryBuilder.NAME);
        ccsSerializationWithMinimizeRoundTripsFalseTestCase(TaskType.EMBEDDING, MatchQueryBuilder.NAME);
    }
}
