/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.search.Query;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.index.query.InterceptedQueryBuilderWrapper;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.plugins.internal.rewriter.QueryRewriteInterceptor;
import org.elasticsearch.search.internal.MaxClauseCountQueryVisitor;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryBuilderResolver.FunctionsRewriteable;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@link QueryBuilderResolver} for {@code TOP_SEMANTIC_CHUNKS} columns. The inference plugin is not available here, so a test
 * {@link QueryRewriteInterceptor} stands in for it: like the inference plugin's, it turns the {@code MATCH} the resolver builds into a
 * builder that needs several rewrite rounds, and that builder equals its earlier rounds, as the real one does while it waits for its
 * embedding.
 */
public class QueryBuilderResolverTests extends ESTestCase {

    private static final int ROUNDS = 3;

    private final List<String> matchedFields = new ArrayList<>();
    private final AtomicInteger rewrites = new AtomicInteger();

    public void testColumnWithoutMatchGetsABuilderAndIsRewritten() throws IOException {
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
        LogicalPlan plan = planWithAllCopiesOf(chunkColumn(null, "body", null));
        PlainActionFuture<LogicalPlan> result = new PlainActionFuture<>();

        QueryBuilderResolver.resolveQueryBuilders(plan, rewriteContext(), EsExecutors.DIRECT_EXECUTOR_SERVICE, result);

        assertThat(assertEveryCopyHoldsOneBuilder(result.actionGet()), instanceOf(InterceptedQueryBuilderWrapper.class));
        assertThat(rewrites.get(), equalTo(ROUNDS + 1));
    }

    public void testColumnWithABuilderIsRewrittenWithoutBuildingAnother() throws IOException {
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
        new FunctionsRewriteable(planWithAllCopiesOf(chunkColumn("article", "body", null))).rewrite(rewriteContext());

        assertThat(matchedFields, contains("article.body"));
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

    /** The chunk column as the analyzer creates it: synthetic, named apart from the field it reads. */
    private static FieldAttribute chunkColumn(String parentName, String fieldName, QueryBuilder builder) {
        EsField field = new SemanticChunksEsField(keyword(fieldName), 3, true, 0, "dragons", builder, Source.EMPTY);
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
