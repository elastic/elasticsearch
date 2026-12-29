/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.ml.search;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.FeatureField;
import org.apache.lucene.document.FloatDocValuesField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
import org.elasticsearch.index.mapper.vectors.TokenPruningConfig;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.vectors.SparseVectorQueryWrapper;
import org.elasticsearch.test.AbstractQueryTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xpack.core.XPackClientPlugin;
import org.elasticsearch.xpack.core.ml.action.CoordinatedInferenceAction;
import org.elasticsearch.xpack.core.ml.action.InferModelAction;
import org.elasticsearch.xpack.core.ml.inference.TrainedModelPrefixStrings;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.hasSize;

public class TextExpansionQueryBuilderTests extends AbstractQueryTestCase<TextExpansionQueryBuilder> {

    private static final String RANK_FEATURES_FIELD = "rank";
    private static final String SPARSE_VECTOR_FIELD = "sparse";
    private static final int NUM_TOKENS = 10;

    @Override
    protected TextExpansionQueryBuilder doCreateTestQueryBuilder() {
        TokenPruningConfig tokenPruningConfig = randomBoolean()
            ? new TokenPruningConfig(randomIntBetween(1, 100), randomFloat(), randomBoolean())
            : null;
        var builder = new TextExpansionQueryBuilder(
            RANK_FEATURES_FIELD,
            randomAlphaOfLength(4),
            randomAlphaOfLength(4),
            tokenPruningConfig
        );
        if (randomBoolean()) {
            builder.boost((float) randomDoubleBetween(0.1, 10.0, true));
        }
        if (randomBoolean()) {
            builder.queryName(randomAlphaOfLength(4));
        }
        return builder;
    }

    /**
     * The query needs a non-null {@link IndexReader}.
     * The query rewrites to a weighted_tokens query, whose token pruning reads token document frequencies from the reader.
     */
    @Override
    protected IndexReaderManager getIndexReaderManager() {
        return new IndexReaderManager() {
            @Override
            protected void initIndexWriter(RandomIndexWriter indexWriter) throws IOException {
                Document document = new Document();
                document.add(new FloatDocValuesField(RANK_FEATURES_FIELD, 1.0f));
                indexWriter.addDocument(document);
            }
        };
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(MapperExtrasPlugin.class, XPackClientPlugin.class);
    }

    @Override
    protected Settings createTestIndexSettings() {
        // The sparse_vector mapping was reintroduced during 8.x.
        return Settings.builder()
            .put(
                IndexMetadata.SETTING_VERSION_CREATED,
                IndexVersionUtils.randomVersionBetween(IndexVersions.NEW_SPARSE_VECTOR, IndexVersion.current())
            )
            .build();
    }

    public void testUnprunedTextExpansionOnTextFieldShouldRejectFieldType() {
        SearchExecutionContext context = createSearchExecutionContext();
        assertEquals("text", context.getFieldType(TEXT_FIELD_NAME).typeName());
        var builder = new TextExpansionQueryBuilder(TEXT_FIELD_NAME, "model text", "model id");
        var failure = expectThrows(ElasticsearchParseException.class, () -> rewriteAndFetch(builder, context));
        assertThat(failure.getMessage(), containsString("[" + TEXT_FIELD_NAME + "]"));
        assertThat(failure.getMessage(), containsString("[text]"));
    }

    public void testUnprunedTextExpansionOnSupportedFieldsShouldRewrite() throws IOException {
        for (String field : List.of(RANK_FEATURES_FIELD, SPARSE_VECTOR_FIELD)) {
            var builder = new TextExpansionQueryBuilder(field, "model text", "model id");
            SearchExecutionContext context = createSearchExecutionContext();
            QueryBuilder rewritten = rewriteQuery(builder, createQueryRewriteContext(), context);
            assertNotSame(builder, rewritten);
            assertThat(rewritten.toQuery(context), instanceOf(SparseVectorQueryWrapper.class));
        }
    }

    public void testCoordinatorRewriteOfTextExpansionShouldValidateFieldTypeOnShard() throws IOException {
        for (boolean prune : new boolean[] { false, true }) {
            SearchExecutionContext context = createSearchExecutionContext();
            var coordinator = createCoordinatorRewriteContext((DateFieldMapper.DateFieldType) context.getFieldType(DATE_FIELD_NAME), 0, 0);
            var builder = new TextExpansionQueryBuilder(
                TEXT_FIELD_NAME,
                "model text",
                "model id",
                prune ? new TokenPruningConfig(4, 0.3f, false) : null
            );
            QueryBuilder weighted = assertSerialization(rewriteAndFetch(builder, coordinator), TransportVersion.minimumCompatible());
            var failure = expectThrows(ElasticsearchParseException.class, () -> rewriteAndFetch(weighted, context));
            assertThat(failure.getMessage(), containsString("[text] is not an appropriate field type"));
            assertThat(failure.getMessage(), containsString("[" + TEXT_FIELD_NAME + "]"));
        }
    }

    public void testUnmappedTextExpansionFieldShouldRewriteToMatchNoneDuringCanMatch() throws IOException {
        SearchExecutionContext searchContext = createSearchExecutionContext();
        var coordinator = createCoordinatorRewriteContext(
            (DateFieldMapper.DateFieldType) searchContext.getFieldType(DATE_FIELD_NAME),
            0,
            0
        );
        var builder = new TextExpansionQueryBuilder("unmapped", "model text", "model id");
        QueryBuilder weighted = assertSerialization(rewriteAndFetch(builder, coordinator), TransportVersion.minimumCompatible());
        assertThat(weighted, instanceOf(WeightedTokensQueryBuilder.class));

        QueryRewriteContext indexMetadata = createQueryRewriteContext();
        assertNull(indexMetadata.convertToSearchExecutionContext());
        assertNotNull(indexMetadata.convertToIndexMetadataContext());
        assertNull(indexMetadata.getFieldType("unmapped"));
        assertThat(rewriteAndFetch(weighted, indexMetadata), instanceOf(MatchNoneQueryBuilder.class));
    }

    public void testTextExpansionOnUnmappedFieldShouldMatchNoDocuments() throws IOException {
        for (boolean prune : new boolean[] { false, true }) {
            var builder = new TextExpansionQueryBuilder(
                "unmapped",
                "model text",
                "model id",
                prune ? new TokenPruningConfig(4, 0.3f, false) : null
            );
            SearchExecutionContext context = createSearchExecutionContext();
            QueryBuilder rewritten = rewriteQuery(builder, createQueryRewriteContext(), context);
            assertThat(rewritten.toQuery(context), instanceOf(MatchNoDocsQuery.class));
        }
    }

    @Override
    public void testMustRewrite() {
        SearchExecutionContext context = createSearchExecutionContext();
        TextExpansionQueryBuilder builder = new TextExpansionQueryBuilder("foo", "bar", "baz");
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> builder.toQuery(context));
        assertEquals("text_expansion should have been rewritten to another query type", e.getMessage());
    }

    @Override
    protected boolean canSimulateMethod(Method method, Object[] args) throws NoSuchMethodException {
        return method.equals(Client.class.getMethod("execute", ActionType.class, ActionRequest.class, ActionListener.class))
            && (args[0] instanceof CoordinatedInferenceAction);
    }

    @Override
    protected Object simulateMethod(Method method, Object[] args) {
        CoordinatedInferenceAction.Request request = (CoordinatedInferenceAction.Request) args[1];
        assertEquals(InferModelAction.Request.DEFAULT_TIMEOUT_FOR_API, request.getInferenceTimeout());
        assertEquals(TrainedModelPrefixStrings.PrefixType.SEARCH, request.getPrefixType());
        assertEquals(CoordinatedInferenceAction.Request.RequestModelType.NLP_MODEL, request.getRequestModelType());

        // Randomisation cannot be used here as {@code #doAssertLuceneQuery}
        // asserts that 2 rewritten queries are the same
        var tokens = new ArrayList<WeightedToken>();
        for (int i = 0; i < NUM_TOKENS; i++) {
            tokens.add(new WeightedToken(Integer.toString(i), (i + 1) * 1.0f));
        }

        var response = InferModelAction.Response.builder()
            .setId(request.getModelId())
            .addInferenceResults(List.of(new TextExpansionResults("foo", tokens, randomBoolean())))
            .build();
        @SuppressWarnings("unchecked")  // We matched the method above.
        ActionListener<InferModelAction.Response> listener = (ActionListener<InferModelAction.Response>) args[2];
        listener.onResponse(response);
        return null;
    }

    @Override
    protected void initializeAdditionalMappings(MapperService mapperService) throws IOException {
        mapperService.merge(
            "_doc",
            new CompressedXContent(
                Strings.toString(
                    PutMappingRequest.simpleMapping(RANK_FEATURES_FIELD, "type=rank_features", SPARSE_VECTOR_FIELD, "type=sparse_vector")
                )
            ),
            MapperService.MergeReason.MAPPING_UPDATE
        );
    }

    @Override
    protected void doAssertLuceneQuery(TextExpansionQueryBuilder queryBuilder, Query query, SearchExecutionContext context) {
        assertThat(query, instanceOf(SparseVectorQueryWrapper.class));
        var sparseQuery = (SparseVectorQueryWrapper) query;
        assertThat(sparseQuery.getTermsQuery(), instanceOf(BooleanQuery.class));
        BooleanQuery booleanQuery = (BooleanQuery) sparseQuery.getTermsQuery();
        assertEquals(booleanQuery.getMinimumNumberShouldMatch(), 1);
        assertThat(booleanQuery.clauses(), hasSize(NUM_TOKENS));

        Class<?> featureQueryClass = FeatureField.newLinearQuery("", "", 0.5f).getClass();
        // if the weight is 1.0f a BoostQuery is returned
        Class<?> boostQueryClass = FeatureField.newLinearQuery("", "", 1.0f).getClass();

        for (var clause : booleanQuery.clauses()) {
            assertEquals(BooleanClause.Occur.SHOULD, clause.occur());
            assertThat(clause.query(), either(instanceOf(featureQueryClass)).or(instanceOf(boostQueryClass)));
        }
    }

    /**
     * Overridden to ensure that {@link SearchExecutionContext} has a non-null {@link IndexReader}
     */
    @Override
    public void testCacheability() throws IOException {
        try (Directory directory = newDirectory(); RandomIndexWriter iw = new RandomIndexWriter(random(), directory)) {
            Document document = new Document();
            document.add(new FloatDocValuesField(RANK_FEATURES_FIELD, 1.0f));
            iw.addDocument(document);
            try (IndexReader reader = iw.getReader()) {
                SearchExecutionContext context = createSearchExecutionContext(newSearcher(reader));
                TextExpansionQueryBuilder queryBuilder = createTestQueryBuilder();
                QueryBuilder rewriteQuery = rewriteQuery(queryBuilder, new SearchExecutionContext(context));

                assertNotNull(rewriteQuery.toQuery(context));
                assertTrue("query should be cacheable: " + queryBuilder.toString(), context.isCacheable());
            }
        }
    }

    /**
    * Overridden to ensure that {@link SearchExecutionContext} has a non-null {@link IndexReader}; this query should always be rewritten
    */
    @Override
    public void testToQuery() throws IOException {
        try (Directory directory = newDirectory(); RandomIndexWriter iw = new RandomIndexWriter(random(), directory)) {
            Document document = new Document();
            document.add(new FloatDocValuesField(RANK_FEATURES_FIELD, 1.0f));
            iw.addDocument(document);
            try (IndexReader reader = iw.getReader()) {
                SearchExecutionContext context = createSearchExecutionContext(newSearcher(reader));
                TextExpansionQueryBuilder queryBuilder = createTestQueryBuilder();
                IllegalStateException e = expectThrows(IllegalStateException.class, () -> queryBuilder.toQuery(context));
                assertEquals("text_expansion should have been rewritten to another query type", e.getMessage());
            }
        }
    }

    @Override
    public void testFromXContent() throws IOException {
        super.testFromXContent();
        assertWarnings(TextExpansionQueryBuilder.TEXT_EXPANSION_DEPRECATION_MESSAGE);
    }

    @Override
    public void testUnknownField() throws IOException {
        super.testUnknownField();
        assertWarnings(TextExpansionQueryBuilder.TEXT_EXPANSION_DEPRECATION_MESSAGE);
    }

    @Override
    public void testUnknownObjectException() throws IOException {
        super.testUnknownObjectException();
        assertWarnings(TextExpansionQueryBuilder.TEXT_EXPANSION_DEPRECATION_MESSAGE);
    }

    @Override
    public void testValidOutput() throws IOException {
        super.testValidOutput();
        assertWarnings(TextExpansionQueryBuilder.TEXT_EXPANSION_DEPRECATION_MESSAGE);
    }

    public void testIllegalValues() {
        {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> new TextExpansionQueryBuilder(null, "model text", "model id")
            );
            assertEquals("[text_expansion] requires a fieldName", e.getMessage());
        }
        {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> new TextExpansionQueryBuilder("field name", null, "model id")
            );
            assertEquals("[text_expansion] requires a model_text value", e.getMessage());
        }
        {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> new TextExpansionQueryBuilder("field name", "model text", null)
            );
            assertEquals("[text_expansion] requires a model_id value", e.getMessage());
        }
    }

    public void testToXContent() throws IOException {
        QueryBuilder query = new TextExpansionQueryBuilder("foo", "bar", "baz");
        checkGeneratedJson("""
            {
              "text_expansion": {
                "foo": {
                  "model_text": "bar",
                  "model_id": "baz"
                }
              }
            }""", query);
    }

    public void testToXContentWithThresholds() throws IOException {
        QueryBuilder query = new TextExpansionQueryBuilder("foo", "bar", "baz", new TokenPruningConfig(4, 0.3f, false));
        checkGeneratedJson("""
            {
              "text_expansion": {
                "foo": {
                  "model_text": "bar",
                  "model_id": "baz",
                  "pruning_config": {
                    "tokens_freq_ratio_threshold": 4.0,
                    "tokens_weight_threshold": 0.3
                  }
                }
              }
            }""", query);
    }

    public void testToXContentWithThresholdsAndOnlyScorePrunedTokens() throws IOException {
        QueryBuilder query = new TextExpansionQueryBuilder("foo", "bar", "baz", new TokenPruningConfig(4, 0.3f, true));
        checkGeneratedJson("""
            {
              "text_expansion": {
                "foo": {
                  "model_text": "bar",
                  "model_id": "baz",
                  "pruning_config": {
                    "tokens_freq_ratio_threshold": 4.0,
                    "tokens_weight_threshold": 0.3,
                    "only_score_pruned_tokens": true
                  }
                }
              }
            }""", query);
    }

    @Override
    protected String[] shuffleProtectedFields() {
        return new String[] { WeightedTokensQueryBuilder.TOKENS_FIELD.getPreferredName() };
    }

    public void testTextExpansionWithPruningConfigShouldRewriteToWeightedTokens() {
        var builder = new TextExpansionQueryBuilder(RANK_FEATURES_FIELD, "model text", "model id", new TokenPruningConfig(4, 0.3f, false));
        QueryBuilder rewritten = rewriteAndFetch(builder, createSearchExecutionContext());
        assertThat(rewritten, instanceOf(WeightedTokensQueryBuilder.class));
    }
}
