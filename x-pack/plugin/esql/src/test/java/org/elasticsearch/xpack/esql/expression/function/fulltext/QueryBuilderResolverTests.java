/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.search.Query;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.InferenceFieldMetadata;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.index.query.InterceptedQueryBuilderWrapper;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.plugins.internal.rewriter.QueryRewriteInterceptor;
import org.elasticsearch.search.internal.MaxClauseCountQueryVisitor;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryBuilderResolver.FunctionsRewriteable;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags.FetchPhaseMode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@link QueryBuilderResolver} for semantic chunk columns. The inference plugin is not available here, so a test
 * {@link QueryRewriteInterceptor} stands in for it: like the inference plugin's, it turns the {@code MATCH} the resolver builds into a
 * builder that needs several rewrite rounds, and that builder equals its earlier rounds, as the real one does while it waits for its
 * embedding.
 */
public class QueryBuilderResolverTests extends ESTestCase {

    private static final int ROUNDS = 3;

    private final List<String> matchedFields = new ArrayList<>();
    private final AtomicInteger rewrites = new AtomicInteger();

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testColumnWithoutMatchGetsABuilderAndIsRewritten() throws IOException {
        assumeChunkColumns();
        LogicalPlan plan = planWithAllCopiesOf(chunkColumn(null, "body", null));
        QueryRewriteContext ctx = rewriteContext();
        assertTrue(QueryBuilderResolver.needsQueryBuilderRewrite(plan));

        FunctionsRewriteable round = new FunctionsRewriteable(plan);
        QueryBuilder previous = null;
        int rounds = 0;
        for (FunctionsRewriteable next = round.rewrite(ctx); next != round; next = round.rewrite(ctx)) {
            round = next;
            QueryBuilder builder = assertEveryCopyHoldsOneBuilder(round.plan());
            assertThat("round " + rounds + " must produce a new instance", builder, not(sameInstance(previous)));
            previous = builder;
            rounds++;
        }

        // One round builds the MATCH, ROUNDS rounds fill it in.
        assertThat(rounds, equalTo(ROUNDS + 1));
        assertThat(((RoundsBuilder) ((InterceptedQueryBuilderWrapper) previous).query()).remaining, equalTo(0));
        assertThat(matchedFields, contains("body"));
        assertThat(rewrites.get(), equalTo(ROUNDS + 1));
    }

    public void testEntryPointRewritesUntilTheBuilderIsSettled() {
        assumeChunkColumns();
        LogicalPlan plan = planWithAllCopiesOf(chunkColumn(null, "body", null));
        PlainActionFuture<LogicalPlan> result = new PlainActionFuture<>();

        QueryBuilderResolver.resolveQueryBuilders(plan, rewriteContext(), EsExecutors.DIRECT_EXECUTOR_SERVICE, result);

        assertThat(assertEveryCopyHoldsOneBuilder(result.actionGet()), instanceOf(InterceptedQueryBuilderWrapper.class));
        assertThat(rewrites.get(), equalTo(ROUNDS + 1));
    }

    public void testColumnWithABuilderIsRewrittenWithoutBuildingAnother() throws IOException {
        assumeChunkColumns();
        FieldAttribute column = chunkColumn(null, "body", new RoundsBuilder("body", 1, rewrites));
        QueryRewriteContext ctx = rewriteContext();

        FunctionsRewriteable first = new FunctionsRewriteable(planWithAllCopiesOf(column));
        FunctionsRewriteable second = first.rewrite(ctx);
        FunctionsRewriteable third = second.rewrite(ctx);

        assertThat(second, not(sameInstance(first)));
        assertThat(((RoundsBuilder) assertEveryCopyHoldsOneBuilder(second.plan())).remaining, equalTo(0));
        assertThat("a settled builder ends the rewrite", third, sameInstance(second));
        assertThat(matchedFields, hasSize(0));
    }

    public void testDottedFieldQueriesItsFullPath() throws IOException {
        assumeChunkColumns();
        new FunctionsRewriteable(planWithAllCopiesOf(chunkColumn("article", "body", null))).rewrite(rewriteContext());

        assertThat(matchedFields, contains("article.body"));
    }

    public void testRewrittenFieldPreservesEachOccurrenceMetadata() {
        FieldAttribute column = chunkColumn("article", "body", null);
        FieldAttribute projected = (FieldAttribute) column.withName("snippets")
            .withNullability(Nullability.FALSE)
            .withQualifier("view")
            .withLocation(new Source(4, 12, "snippets").withViewName("saved_query"));
        Project plan = new Project(Source.EMPTY, relation(List.of(column)), List.of(projected));
        PlainActionFuture<LogicalPlan> result = new PlainActionFuture<>();

        QueryBuilderResolver.resolveQueryBuilders(plan, rewriteContext(), EsExecutors.DIRECT_EXECUTOR_SERVICE, result);

        Project rewritten = (Project) result.actionGet();
        FieldAttribute rewrittenProjection = (FieldAttribute) rewritten.projections().getFirst();
        FieldAttribute rewrittenColumn = (FieldAttribute) rewritten.child().output().getFirst();
        assertThat(rewrittenProjection.name(), equalTo(projected.name()));
        assertThat(rewrittenProjection.nullable(), equalTo(projected.nullable()));
        assertThat(rewrittenProjection.qualifier(), equalTo(projected.qualifier()));
        assertThat(rewrittenProjection.source(), equalTo(projected.source()));
        assertThat(rewrittenProjection.parentName(), equalTo(projected.parentName()));
        assertThat(rewrittenProjection.synthetic(), equalTo(projected.synthetic()));
        assertThat(rewrittenProjection.id(), equalTo(column.id()));
        assertThat(rewrittenProjection.field(), sameInstance(rewrittenColumn.field()));
        assertThat(builderOf(rewrittenProjection), sameInstance(builderOf(rewrittenColumn)));
        assertThat(matchedFields, contains("article.body"));
    }

    public void testChunkInferenceUsesOnlyItsOwningRelation() {
        assertChunkInferenceScope(false);
    }

    public void testRequiredChunkEndpointFailureCompletesListener() {
        assertChunkInferenceScope(true);
    }

    private void assertChunkInferenceScope(boolean failRequiredEndpoint) {
        FieldAttribute chunks = chunkColumn(null, "body", null);
        EsRelation first = new EsRelation(
            Source.EMPTY,
            "first",
            IndexMode.STANDARD,
            Map.of("", List.of("first")),
            Map.of("", List.of("first")),
            Map.of(),
            List.of(chunks)
        );
        EsRelation second = new EsRelation(
            Source.EMPTY,
            "second",
            IndexMode.STANDARD,
            Map.of("", List.of("second")),
            Map.of("", List.of("second")),
            Map.of(),
            List.of(new FieldAttribute(Source.EMPTY, "body", keyword("body")))
        );
        LogicalPlan plan = new UnionAll(Source.EMPTY, List.of(first, second), first.output());
        IndexMetadata firstMetadata = inferenceIndex("first", "first-endpoint");
        IndexMetadata secondMetadata = inferenceIndex("second", "unavailable-unrelated-endpoint");
        ResolvedIndices indices = new ResolvedIndices(
            Map.of(),
            new OriginalIndices(new String[] { "first", "second" }, IndicesOptions.DEFAULT),
            Map.of(firstMetadata.getIndex(), firstMetadata, secondMetadata.getIndex(), secondMetadata)
        );
        Set<String> requestedEndpoints = new HashSet<>();
        QueryRewriteInterceptor interceptor = new QueryRewriteInterceptor() {
            @Override
            public QueryBuilder interceptAndRewrite(QueryRewriteContext context, QueryBuilder queryBuilder) {
                MatchQueryBuilder match = (MatchQueryBuilder) queryBuilder;
                for (IndexMetadata metadata : context.getResolvedIndices().getConcreteLocalIndicesMetadata().values()) {
                    for (InferenceFieldMetadata field : metadata.getMatchingInferenceFields(Map.of(match.fieldName(), 1f), false, false)
                        .keySet()) {
                        requestedEndpoints.add(field.getSearchInferenceId());
                    }
                }
                context.registerAsyncAction((client, listener) -> {
                    if (requestedEndpoints.contains("unavailable-unrelated-endpoint")) {
                        listener.onFailure(new IllegalStateException("unrelated endpoint is unavailable"));
                    } else if (failRequiredEndpoint) {
                        listener.onFailure(new IllegalStateException("required endpoint is unavailable"));
                    } else {
                        listener.onResponse(null);
                    }
                });
                return new MatchAllQueryBuilder();
            }

            @Override
            public String getQueryName() {
                return MatchQueryBuilder.NAME;
            }
        };
        QueryRewriteContext context = new QueryRewriteContext(
            XContentParserConfiguration.EMPTY,
            null,
            System::currentTimeMillis,
            TransportVersion.current(),
            "",
            indices,
            null,
            interceptor,
            null
        );
        PlainActionFuture<LogicalPlan> result = new PlainActionFuture<>();

        QueryBuilderResolver.resolveQueryBuilders(plan, context, EsExecutors.DIRECT_EXECUTOR_SERVICE, result);

        assertTrue(result.isDone());
        if (failRequiredEndpoint) {
            assertEquals("required endpoint is unavailable", expectThrows(IllegalStateException.class, result::actionGet).getMessage());
        } else {
            assertNotNull(result.actionGet());
        }
        assertThat(requestedEndpoints, equalTo(Set.of("first-endpoint")));
    }

    public void testChunkInferenceScopesRemoteIndicesAndClusters() {
        FieldAttribute chunks = chunkColumn(null, "body", null);
        EsRelation relation = new EsRelation(
            Source.EMPTY,
            "remote:first",
            IndexMode.STANDARD,
            Map.of("remote", List.of("first")),
            Map.of("remote", List.of("first")),
            Map.of(),
            List.of(chunks)
        );
        Map<String, OriginalIndices> remotes = Map.of(
            "remote",
            new OriginalIndices(new String[] { "first", "second" }, IndicesOptions.DEFAULT),
            "unrelated",
            new OriginalIndices(new String[] { "third" }, IndicesOptions.DEFAULT)
        );
        QueryRewriteInterceptor interceptor = new QueryRewriteInterceptor() {
            @Override
            public QueryBuilder interceptAndRewrite(QueryRewriteContext context, QueryBuilder queryBuilder) {
                assertNull(context.getResolvedIndices().getLocalIndices());
                assertTrue(context.getResolvedIndices().getConcreteLocalIndicesMetadata().isEmpty());
                assertEquals(Set.of("remote"), context.getResolvedIndices().getRemoteClusterIndices().keySet());
                assertArrayEquals(new String[] { "first" }, context.getResolvedIndices().getRemoteClusterIndices().get("remote").indices());
                matchedFields.add(((MatchQueryBuilder) queryBuilder).fieldName());
                return new MatchAllQueryBuilder();
            }

            @Override
            public String getQueryName() {
                return MatchQueryBuilder.NAME;
            }
        };
        QueryRewriteContext context = new QueryRewriteContext(
            XContentParserConfiguration.EMPTY,
            null,
            System::currentTimeMillis,
            TransportVersion.current(),
            "",
            new ResolvedIndices(remotes, null, Map.of()),
            null,
            interceptor,
            null
        );
        PlainActionFuture<LogicalPlan> result = new PlainActionFuture<>();

        QueryBuilderResolver.resolveQueryBuilders(relation, context, EsExecutors.DIRECT_EXECUTOR_SERVICE, result);

        assertNotNull(result.actionGet());
        assertEquals(List.of("body"), matchedFields);
    }

    private static IndexMetadata inferenceIndex(String name, String endpoint) {
        return IndexMetadata.builder(name)
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putInferenceField(new InferenceFieldMetadata("body", endpoint, new String[] { "body" }, null))
            .build();
    }

    public void testColumnTheOptimizerRemovedIsNotRewritten() throws IOException {
        EsRelation relation = relation(List.of(new FieldAttribute(Source.EMPTY, "plain", keyword("plain"))));
        LogicalPlan plan = new Project(Source.EMPTY, relation, relation.output());

        assertFalse(QueryBuilderResolver.needsQueryBuilderRewrite(plan));
        FunctionsRewriteable unchanged = new FunctionsRewriteable(plan);
        assertThat(unchanged.rewrite(rewriteContext()), sameInstance(unchanged));
        assertThat(rewrites.get(), equalTo(0));
    }

    public void testEachColumnIsRewrittenOncePerRound() throws IOException {
        assumeChunkColumns();
        FieldAttribute body = chunkColumn(null, "body", null);
        FieldAttribute title = chunkColumn(null, "title", null);
        EsRelation relation = relation(List.of(body, title));
        LogicalPlan plan = new Project(Source.EMPTY, new Project(Source.EMPTY, relation, List.of(title, body)), List.of(body, title));
        QueryRewriteContext ctx = rewriteContext();

        FunctionsRewriteable round = new FunctionsRewriteable(plan);
        for (FunctionsRewriteable next = round.rewrite(ctx); next != round; next = round.rewrite(ctx)) {
            round = next;
        }

        assertThat(matchedFields, contains("body", "title"));
        assertThat(rewrites.get(), equalTo(2 * (ROUNDS + 1)));
        List<QueryBuilder> builders = new ArrayList<>();
        round.plan().forEachDown(Project.class, p -> p.projections().forEach(e -> builders.add(builderOf(e))));
        // The upper project lists body, title; the lower one title, body.
        assertThat(builders, hasSize(4));
        assertThat(builders.get(0), sameInstance(builders.get(3)));
        assertThat(builders.get(1), sameInstance(builders.get(2)));
        assertThat(builders.get(0), not(sameInstance(builders.get(1))));
    }

    /**
     * Analyzed and optimized queries: a {@code TOP_SNIPPETS} call whose value the query drops, or that only a part of
     * {@code SCORE} reads that scores 0 without being evaluated, requests no embedding, so an unavailable endpoint cannot fail the
     * query. The relation still declares its chunk column; only what reads the column counts.
     */
    public void testChunksNothingReadsRequestNoInference() {
        assumeTrue(
            "requires capability fn_top_snippets_semantic_chunks",
            EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false).capabilities().contains("fn_top_snippets_semantic_chunks")
        );
        String dropped = "(FROM semantic_chunks | EVAL s = TOP_SNIPPETS(body, \"dragons\") | KEEP title)";
        String kept = "(FROM semantic_chunks | EVAL s = TOP_SNIPPETS(body, \"dragons\") | KEEP title, s)";
        String other = "(FROM semantic_chunks | KEEP title)";
        for (String query : List.of(
            "FROM semantic_chunks | EVAL unused = TOP_SNIPPETS(body, \"dragons\") | KEEP title",
            "FROM semantic_chunks | WHERE TOP_SNIPPETS(body, \"dragons\") IS NOT NULL OR true | KEEP title",
            "FROM semantic_chunks | FORK (EVAL c = TOP_SNIPPETS(body, \"dragons\")) (EVAL c = \"none\") | KEEP title",
            "FROM semantic_chunks | EVAL s = SCORE(TOP_SNIPPETS(body, \"dragons\")) | KEEP title, s",
            "FROM " + dropped + ", " + other,
            "FROM (FROM semantic_chunks | EVAL s = TOP_SNIPPETS(body, \"dragons\") | WHERE title IS NOT NULL | KEEP title), " + other,
            "FROM " + kept + ", " + other + " | KEEP title",
            "FROM semantic_chunks | EVAL s = SCORE(TOP_SNIPPETS(body, \"dragons\") IS NOT NULL OR title IS NULL) | KEEP title, s",
            "FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\") | EVAL s = SCORE(c IS NOT NULL) | KEEP s"
        )) {
            LogicalPlan resolved = resolve(query);
            assertThat(query, matchedFields, empty());
            assertThat(query, chunkBuilders(resolved), allOf(not(empty()), everyItem(instanceOf(MatchNoneQueryBuilder.class))));
        }
        assertThat(embeddedFields("FROM semantic_chunks | EVAL c = TOP_SNIPPETS(body, \"dragons\") | KEEP c"), contains("body"));
        assertThat(embeddedFields("FROM " + kept + ", " + other), contains("body"));
        assertThat(
            embeddedFields(
                "FROM semantic_chunks | EVAL s = SCORE(TOP_SNIPPETS(body, \"dragons\") IS NOT NULL),"
                    + " c = TOP_SNIPPETS(body_dense, \"dragons\")"
            ),
            contains("body_dense")
        );
    }

    /**
     * {@code INTO} writes every column of its input, though neither its expressions nor its output name them, so a column it writes
     * is embedded. The writer reads the plan under {@code INTO}, so the builder must be there.
     */
    public void testIntoEmbedsTheChunksItWrites() {
        assumeTrue("requires the INTO command", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeChunkColumns();
        for (String query : List.of(
            "FROM semantic_chunks | EVAL s = TOP_SNIPPETS(body, \"dragons\") | KEEP s | INTO dst",
            "FROM semantic_chunks | EVAL s = TOP_SNIPPETS(body, \"dragons\") | INTO dst"
        )) {
            assertThat(query, embeddedFields(query), contains("body"));
            Into into = as(resolve(query), Into.class);
            assertThat(query, chunkBuilders(into.child()), contains(instanceOf(InterceptedQueryBuilderWrapper.class)));
        }
    }

    /**
     * Each alias of a long {@code EVAL} chain reads the one before it, and only the last is kept. The liveness walk follows each
     * column once instead of finding one more alias per pass over the plan.
     */
    public void testLongAliasChainIsFollowedToTheChunks() {
        assumeChunkColumns();
        FieldAttribute chunks = chunkColumn(null, "body", null);
        FieldAttribute title = new FieldAttribute(Source.EMPTY, "title", keyword("title"));
        EsRelation relation = relation(List.of(title, chunks));
        List<Alias> aliases = new ArrayList<>();
        Attribute previous = chunks;
        for (int i = 0; i < 20_000; i++) {
            Alias alias = new Alias(Source.EMPTY, "a" + i, previous);
            aliases.add(alias);
            previous = alias.toAttribute();
        }
        Eval eval = new Eval(Source.EMPTY, relation, aliases);

        LogicalPlan keepsLast = new Project(Source.EMPTY, eval, List.of(previous));
        assertThat(QueryBuilderResolver.markUnevaluatedChunkColumns(keepsLast), sameInstance(keepsLast));

        LogicalPlan keepsTitle = new Project(Source.EMPTY, eval, List.of(title));
        assertThat(
            chunkBuilders(QueryBuilderResolver.markUnevaluatedChunkColumns(keepsTitle)),
            contains(instanceOf(MatchNoneQueryBuilder.class))
        );
    }

    /** The fetch phase plans before the resolver runs, so the chunk column the {@link Fetch} loads gets the rewritten builder too. */
    public void testFetchLoadsTheRewrittenBuilder() {
        assumeChunkColumns();
        LogicalPlan plan = resolve("""
            FROM semantic_chunks
            | SORT title
            | LIMIT 3
            | EVAL chunks = TOP_SNIPPETS(body, "dragons")
            | KEEP title, chunks
            """, EsqlFlags.withFetchPhase(FetchPhaseMode.ALWAYS));

        List<Fetch> fetches = plan.collect(Fetch.class);
        assertThat(fetches, hasSize(1));
        List<Attribute> fetched = fetches.getFirst().fetchedAttributes();
        assertThat(fetched, hasSize(1));
        QueryBuilder builder = builderOf(fetched.getFirst());
        assertThat(builder, instanceOf(InterceptedQueryBuilderWrapper.class));
        assertThat(chunkBuilders(plan), contains(sameInstance(builder)));
    }

    /** Two branches that cut their rows, then {@code FUSE}, a cut of its own, and the call on the winners. */
    private static final String FUSED = """
        FROM semantic_chunks METADATA _id, _index, _score
        | FORK (WHERE title IS NOT NULL | SORT title | LIMIT 5) (WHERE title IS NULL | SORT title | LIMIT 5)
        | FUSE
        | SORT _score DESC
        | LIMIT 3
        """;

    /**
     * After {@code FUSE} the fetch loads the chunks under the id of the copy {@code FUSE} kept, which no relation declares. The
     * resolver gives that column, and the projection above the fetch that returns it, the rewritten builder. The branch columns no
     * longer reach the output, so they are marked and only the fetched column requests an embedding.
     */
    public void testFetchAfterFuseLoadsTheRewrittenBuilder() {
        assumeChunkColumns();
        assumeQuerySnapshot();
        assertFetchLoadsTheRewrittenBuilder(FUSED + "| EVAL chunks = TOP_SNIPPETS(body, \"dragons\") | KEEP title, chunks");
    }

    /** Right after a {@code FORK} the fetch loads the chunks under the id of the {@code FORK}'s merged column. */
    public void testFetchAfterForkLoadsTheRewrittenBuilder() {
        assumeChunkColumns();
        assumeQuerySnapshot();
        assertFetchLoadsTheRewrittenBuilder("""
            FROM semantic_chunks
            | FORK (WHERE title IS NOT NULL | SORT title | LIMIT 5) (WHERE title IS NULL | SORT title | LIMIT 5)
            | SORT title
            | LIMIT 3
            | EVAL chunks = TOP_SNIPPETS(body, "dragons")
            | KEEP title, chunks
            """);
    }

    private void assertFetchLoadsTheRewrittenBuilder(String query) {
        LogicalPlan plan = resolve(query, EsqlFlags.withFetchPhase(FetchPhaseMode.ALWAYS), TransportVersion.current());

        List<Fetch> fetches = plan.collect(Fetch.class);
        assertThat(fetches, hasSize(1));
        List<Attribute> fetched = fetches.getFirst().fetchedAttributes().stream().filter(a -> a.name().startsWith("$$body")).toList();
        assertThat(fetched, hasSize(1));
        QueryBuilder builder = builderOf(fetched.getFirst());
        assertThat(builder, instanceOf(InterceptedQueryBuilderWrapper.class));
        // The projection above returns the fetched column by its id. A copy of the column there carries the same builder.
        List<Attribute> returned = new ArrayList<>();
        as(plan, Project.class).forEachExpression(Attribute.class, a -> {
            if (a.id().equals(fetched.getFirst().id())) {
                returned.add(a);
            }
        });
        assertThat(returned, not(empty()));
        for (Attribute column : returned) {
            if (column instanceof FieldAttribute) {
                assertThat(builderOf(column), sameInstance(builder));
            }
        }
        assertThat("the branch columns", chunkBuilders(plan), allOf(hasSize(2), everyItem(instanceOf(MatchNoneQueryBuilder.class))));
        assertThat(matchedFields, contains("body"));
    }

    /**
     * Without the fetch every branch scores the chunks of its own rows, so each branch column gets the builder, rewritten for the
     * indices of its own relation. The inference plugin sends one request for the same text, endpoint and cluster; this stand-in
     * counts every builder it intercepts.
     */
    public void testEagerFuseGivesEveryBranchColumnABuilder() {
        assumeChunkColumns();
        LogicalPlan plan = resolve(
            FUSED + "| EVAL chunks = TOP_SNIPPETS(body, \"dragons\") | KEEP title, chunks",
            EsqlFlags.withFetchPhase(FetchPhaseMode.DISABLED)
        );

        assertThat(plan.collect(Fetch.class), empty());
        assertThat(chunkBuilders(plan), allOf(hasSize(2), everyItem(instanceOf(InterceptedQueryBuilderWrapper.class))));
        assertThat(matchedFields, contains("body", "body"));
    }

    /**
     * A call after {@code FUSE} whose value the query drops: the optimizer prunes the copy {@code FUSE} kept and the {@code FORK}
     * column, so nothing reads the branch columns and none requests an embedding.
     */
    public void testAnUnusedCallAfterFuse() {
        assumeChunkColumns();
        for (FetchPhaseMode mode : List.of(FetchPhaseMode.DISABLED, FetchPhaseMode.ALWAYS)) {
            LogicalPlan plan = resolve(
                FUSED + "| EVAL unused = TOP_SNIPPETS(body, \"dragons\") | KEEP title",
                EsqlFlags.withFetchPhase(mode),
                TransportVersion.current()
            );
            assertThat(mode.toString(), matchedFields, empty());
            assertThat(mode.toString(), chunkBuilders(plan), everyItem(instanceOf(MatchNoneQueryBuilder.class)));
        }
    }

    /**
     * {@code FUSE} reads a {@code FORK} column in two places: its aggregation keeps any value of it, and its score evaluation
     * groups the rows by the discriminator. Chunks a branch computes are embedded when either reads them, even when the query then
     * drops the column, as {@code KEEP title} does after {@code GROUP BY c}.
     */
    public void testChunksThatFuseReadsAreEmbedded() {
        assumeChunkColumns();
        String forked = """
            FROM semantic_chunks METADATA _id, _index, _score
            | FORK (WHERE title IS NOT NULL | EVAL c = TOP_SNIPPETS(body, "dragons") | SORT title | LIMIT 5)
                   (WHERE title IS NULL | SORT title | LIMIT 5)
            """;
        for (String query : List.of(forked + "| FUSE | KEEP title, c", forked + "| FUSE GROUP BY c | KEEP title")) {
            LogicalPlan plan = resolve(query, EsqlFlags.withFetchPhase(FetchPhaseMode.DISABLED));

            assertThat(query, matchedFields, contains("body"));
            assertThat(query, chunkBuilders(plan), contains(instanceOf(InterceptedQueryBuilderWrapper.class)));
        }
    }

    /** The fetch of a {@code FORK} reads the query snapshot, which exists only behind its feature flag. */
    private static void assumeQuerySnapshot() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
    }

    /** Release builds never create chunk columns, and the resolver takes the same path as without them. */
    public void testReleaseLeavesChunkColumnsAlone() throws IOException {
        assumeFalse("release builds only", TopSnippets.TYPE_OPTION_ENABLED);
        LogicalPlan plan = planWithAllCopiesOf(chunkColumn(null, "body", null));

        assertFalse(QueryBuilderResolver.needsQueryBuilderRewrite(plan));
        FunctionsRewriteable unchanged = new FunctionsRewriteable(plan);
        assertThat(unchanged.rewrite(rewriteContext()), sameInstance(unchanged));
        assertThat(rewrites.get(), equalTo(0));
    }

    private static void assumeChunkColumns() {
        assumeTrue("semantic chunks columns are snapshot-only", TopSnippets.TYPE_OPTION_ENABLED);
    }

    /** The fields whose chunk query {@code query} embeds, after analysis and logical optimization. */
    private List<String> embeddedFields(String query) {
        resolve(query);
        return List.copyOf(matchedFields);
    }

    /** {@code query} analyzed, optimized and with its query builders resolved, as the coordinator plans it. */
    private LogicalPlan resolve(String query) {
        return resolve(query, EsqlFlags.DEFAULTS);
    }

    private LogicalPlan resolve(String query, EsqlFlags flags) {
        return resolve(query, flags, TransportVersionUtils.randomVersionSupporting(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN));
    }

    /**
     * @param minimumVersion the minimum version of the cluster the optimizer plans for. The fetch of a {@code FORK} needs one that
     *                       reads the query snapshot.
     */
    private LogicalPlan resolve(String query, EsqlFlags flags, TransportVersion minimumVersion) {
        LogicalPlan analyzed = EsqlTestUtils.analyzer()
            .minimumTransportVersion(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN)
            .addIndex(AnalyzerTestUtils.loadMappingWithSemanticText("mapping-semantic_chunks.json", "semantic_chunks"))
            .query(query);
        LogicalOptimizerContext context = new LogicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), minimumVersion, flags);
        LogicalPlan optimized = new LogicalPlanOptimizer(context).optimize(analyzed);
        matchedFields.clear();
        PlainActionFuture<LogicalPlan> result = new PlainActionFuture<>();
        QueryBuilderResolver.resolveQueryBuilders(optimized, rewriteContext(), EsExecutors.DIRECT_EXECUTOR_SERVICE, result);
        return result.actionGet();
    }

    /** The builder of each chunk column the relations of {@code plan} declare. */
    private static List<QueryBuilder> chunkBuilders(LogicalPlan plan) {
        List<QueryBuilder> builders = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relation -> relation.output().forEach(attribute -> {
            if (attribute instanceof FieldAttribute fa && fa.field() instanceof SemanticChunksEsField field) {
                builders.add(field.queryBuilder());
            }
        }));
        return builders;
    }

    /** The chunk column as the analyzer creates it: synthetic, named apart from the field it reads. */
    private static FieldAttribute chunkColumn(String parentName, String fieldName, QueryBuilder builder) {
        EsField field = new SemanticChunksEsField(keyword(fieldName), 3, true, null, "dragons", builder, Source.EMPTY);
        return new FieldAttribute(Source.EMPTY, parentName, null, "$$chunks$" + fieldName, field, true);
    }

    private static EsField keyword(String name) {
        return new EsField(name, DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static EsRelation relation(List<Attribute> output) {
        return new EsRelation(Source.EMPTY, "idx", IndexMode.STANDARD, Map.of(), Map.of(), Map.of(), output);
    }

    /**
     * A plan with four copies of the column: the {@link EsRelation} output, two {@link Project}s, and one under a {@link Highlight}.
     * The resolver skips {@link Highlight} nodes for functions, so that copy is the one a rewrite round could miss.
     */
    private static LogicalPlan planWithAllCopiesOf(FieldAttribute column) {
        EsRelation relation = relation(List.of(column));
        Project lower = new Project(Source.EMPTY, relation, List.of(column));
        Project upper = new Project(Source.EMPTY, lower, List.of(column));
        return new Highlight(
            Source.EMPTY,
            upper,
            "h_",
            Literal.keyword(Source.EMPTY, "dragons"),
            false,
            false,
            List.of(column),
            null,
            List.of(),
            null,
            Map.of()
        );
    }

    /** Asserts that the relation, both projects and the highlight hold the column with one builder instance, and returns it. */
    private static QueryBuilder assertEveryCopyHoldsOneBuilder(LogicalPlan plan) {
        List<QueryBuilder> builders = new ArrayList<>();
        plan.forEachDown(node -> {
            if (node instanceof EsRelation relation) {
                relation.output().forEach(e -> builders.add(builderOf(e)));
            } else if (node instanceof Project project) {
                project.projections().forEach(e -> builders.add(builderOf(e)));
            } else if (node instanceof Highlight highlight) {
                highlight.fields().forEach(e -> builders.add(builderOf(e)));
            }
        });
        assertThat(builders, hasSize(4));
        assertThat(builders.get(0), notNullValue());
        builders.forEach(b -> assertThat(b, sameInstance(builders.get(0))));
        return builders.get(0);
    }

    private static QueryBuilder builderOf(Object column) {
        return ((SemanticChunksEsField) ((FieldAttribute) column).field()).queryBuilder();
    }

    private QueryRewriteContext rewriteContext() {
        QueryRewriteInterceptor interceptor = new QueryRewriteInterceptor() {
            @Override
            public QueryBuilder interceptAndRewrite(QueryRewriteContext context, QueryBuilder queryBuilder) {
                if (queryBuilder instanceof MatchQueryBuilder match) {
                    matchedFields.add(match.fieldName());
                    return new RoundsBuilder(match.fieldName(), ROUNDS, rewrites);
                }
                return queryBuilder;
            }

            @Override
            public String getQueryName() {
                return MatchQueryBuilder.NAME;
            }
        };
        return new QueryRewriteContext(
            XContentParserConfiguration.EMPTY,
            null,
            System::currentTimeMillis,
            null,
            null,
            null,
            null,
            interceptor,
            null
        );
    }

    /**
     * Stands in for the inference plugin's builder: each rewrite returns a new instance until {@code remaining} reaches zero, like
     * the rounds it takes to register and then receive an embedding. It is equal to its other rounds, because the real builder's
     * {@code equals} ignores the embedding it is waiting for, so only comparing instances tells the rounds apart.
     */
    private static final class RoundsBuilder extends AbstractQueryBuilder<RoundsBuilder> {
        private final String field;
        private final int remaining;
        private final AtomicInteger rewrites;

        RoundsBuilder(String field, int remaining, AtomicInteger rewrites) {
            this.field = field;
            this.remaining = remaining;
            this.rewrites = rewrites;
        }

        @Override
        protected QueryBuilder doRewrite(QueryRewriteContext context) {
            rewrites.incrementAndGet();
            return remaining > 0 ? new RoundsBuilder(field, remaining - 1, rewrites) : this;
        }

        @Override
        protected void doWriteTo(StreamOutput out) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected void doXContent(XContentBuilder builder, Params params) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected Query doToQuery(SearchExecutionContext context, MaxClauseCountQueryVisitor visitor) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected boolean doEquals(RoundsBuilder other) {
            return field.equals(other.field);
        }

        @Override
        protected int doHashCode() {
            return Objects.hash(field);
        }

        @Override
        public String getWriteableName() {
            return "rounds_builder";
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.zero();
        }
    }
}
