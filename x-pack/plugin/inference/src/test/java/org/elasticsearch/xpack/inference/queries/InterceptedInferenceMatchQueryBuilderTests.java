/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.queries;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.plugins.internal.rewriter.QueryRewriteInterceptor;
import org.elasticsearch.search.vectors.KnnVectorQueryBuilder;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;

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

    public void testDenseMatchPreservesSmallSemanticK() throws Exception {
        var mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", "semantic_text");
            b.field("inference_id", DENSE_INFERENCE_ID);
            b.field("model_settings", DENSE_INFERENCE_ID_SETTINGS);
        }));
        var context = createSearchExecutionContext(mapperService);
        var results = new MlDenseEmbeddingResults("embedding", new double[DENSE_INFERENCE_ID_SETTINGS.dimensions()], false);
        var intercepted = new InterceptedInferenceMatchQueryBuilder(
            new MatchQueryBuilder("field", "violins").semanticK(3),
            SemanticQueryBuilder.buildSingleResultInferenceResultsMap(results)
        );

        var transported = copyNamedWriteable(intercepted, writableRegistry(), QueryBuilder.class);
        var semantic = transported.rewrite(context);
        assertThat(semantic, instanceOf(SemanticQueryBuilder.class));
        var nested = copyNamedWriteable(semantic, writableRegistry(), QueryBuilder.class).rewrite(context);
        assertThat(nested, instanceOf(NestedQueryBuilder.class));
        var child = ((NestedQueryBuilder) nested).query();
        assertThat(child, instanceOf(KnnVectorQueryBuilder.class));
        assertEquals(Integer.valueOf(3), ((KnnVectorQueryBuilder) child).k());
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

    @Override
    public void testCcsSerializationWithMinimizeRoundTripsFalse() throws Exception {
        ccsSerializationWithMinimizeRoundTripsFalseTestCase(TaskType.SPARSE_EMBEDDING, MatchQueryBuilder.NAME);
        ccsSerializationWithMinimizeRoundTripsFalseTestCase(TaskType.TEXT_EMBEDDING, MatchQueryBuilder.NAME);
        ccsSerializationWithMinimizeRoundTripsFalseTestCase(TaskType.EMBEDDING, MatchQueryBuilder.NAME);
    }
}
