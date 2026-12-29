/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.esql.capabilities.RewriteableAware;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.fuse.FuseScoreEval;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;
import org.elasticsearch.xpack.esql.plugin.TransportActionServices;
import org.elasticsearch.xpack.esql.score.ScoreMapper;
import org.elasticsearch.xpack.esql.session.IndexResolver;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;

/**
 * Some {@link RewriteableAware} implementations such as {@link org.elasticsearch.xpack.esql.expression.function.fulltext.Match}
 * will be translated to a {@link QueryBuilder} that require a rewrite phase on the coordinator.
 * {@link QueryBuilderResolver#resolveQueryBuilders(LogicalPlan, TransportActionServices, ActionListener)} will rewrite the plan by
 * replacing {@link RewriteableAware} expression with new ones that hold rewritten {@link QueryBuilder}s.
 */
public final class QueryBuilderResolver {

    private QueryBuilderResolver() {}

    public static void resolveQueryBuilders(LogicalPlan plan, TransportActionServices services, ActionListener<LogicalPlan> listener) {
        if (needsQueryBuilderRewrite(plan)) {
            resolveQueryBuilders(
                plan,
                queryRewriteContext(services, indexNames(plan)),
                services.transportService().getThreadPool().executor(ThreadPool.Names.SEARCH_COORDINATION),
                listener
            );
        } else {
            listener.onResponse(plan);
        }
    }

    /** Separate from the public entry point so tests can run the rewrite without transport services. */
    static void resolveQueryBuilders(LogicalPlan plan, QueryRewriteContext ctx, Executor executor, ActionListener<LogicalPlan> listener) {
        Rewriteable.rewriteAndFetch(
            new FunctionsRewriteable(TopSnippets.TYPE_OPTION_ENABLED ? markUnevaluatedChunkColumns(plan) : plan),
            ctx,
            executor,
            listener.delegateFailureAndWrap((l, r) -> l.onResponse(r.plan))
        );
    }

    /** A semantic chunks column without a builder needs one even when the query has no {@code MATCH}: its embedding, or the marker. */
    static boolean needsQueryBuilderRewrite(LogicalPlan plan) {
        if (TopSnippets.TYPE_OPTION_ENABLED && chunkColumns(plan).values().stream().anyMatch(c -> chunksField(c).queryBuilder() == null)) {
            return true;
        }
        return plan.anyMatch(p -> {
            Holder<Boolean> hasRewriteable = new Holder<>(false);
            p.forEachExpression(expr -> {
                if (expr instanceof RewriteableAware rewriteableAware && rewriteableAware.requiresQueryBuilderRewrite()) {
                    hasRewriteable.set(true);
                }
            });
            return hasRewriteable.get();
        });
    }

    /**
     * The semantic chunks columns of {@code plan}, by id: those its relations declare, and those a {@link Fetch} loads. Over one
     * relation the fetch loads the relation's column under its own id. After a {@code FORK} it loads the column under the id of
     * the merged column it replaces, which no relation declares.
     */
    private static Map<NameId, FieldAttribute> chunkColumns(LogicalPlan plan) {
        Map<NameId, FieldAttribute> columns = new LinkedHashMap<>();
        plan.forEachDown(EsRelation.class, relation -> addChunkColumns(relation.output(), columns));
        plan.forEachDown(Fetch.class, fetch -> addChunkColumns(fetch.fetchedAttributes(), columns));
        return columns;
    }

    private static void addChunkColumns(List<Attribute> attributes, Map<NameId, FieldAttribute> columns) {
        for (Attribute attribute : attributes) {
            if (attribute instanceof FieldAttribute fa && fa.field() instanceof SemanticChunksEsField) {
                columns.putIfAbsent(attribute.id(), fa);
            }
        }
    }

    private static SemanticChunksEsField chunksField(FieldAttribute column) {
        return (SemanticChunksEsField) column.field();
    }

    /**
     * Gives every semantic chunks column that nothing in {@code plan} evaluates a {@link MatchNoneQueryBuilder}, the marker the data
     * node loads as null. A query that matches nothing finds no chunks, so the marker means what it says and needs nothing new on
     * the wire. The analyzer declares each column on its relation, so a column the query drops, or that only a part of
     * {@code SCORE} that scores 0 reads, would otherwise request an embedding, and an unavailable inference endpoint would fail a
     * query that does not need the chunks. Every other column keeps a {@code null} builder until it is embedded, and the data node
     * rejects a column that reaches it without one.
     */
    static LogicalPlan markUnevaluatedChunkColumns(LogicalPlan plan) {
        Map<NameId, FieldAttribute> columns = chunkColumns(plan);
        if (columns.isEmpty()) {
            return plan;
        }
        columns.keySet().removeAll(new Liveness(plan).used);
        Map<NameId, FieldAttribute> replacements = new HashMap<>();
        columns.forEach((id, column) -> {
            if (chunksField(column).queryBuilder() instanceof MatchNoneQueryBuilder == false) {
                QueryBuilder marker = new MatchNoneQueryBuilder("nothing evaluates the semantic chunks of [" + column.fieldName() + "]");
                replacements.put(id, column.withField(chunksField(column).withQueryBuilder(marker)));
            }
        });
        if (replacements.isEmpty()) {
            return plan;
        }
        return plan.transformDown(
            node -> node.transformExpressionsOnly(FieldAttribute.class, fa -> replacements.getOrDefault(fa.id(), fa))
        );
    }

    /**
     * The columns {@code plan} evaluates, by id. Use starts at the plan's output and flows to what each used column is computed
     * from. Only these nodes narrow it, because only their reads are fully known:
     * <ul>
     *     <li>{@link LeafPlan}: reads nothing.</li>
     *     <li>{@link Eval} and {@link Project} ({@code KEEP}, {@code DROP}, {@code RENAME}): a column reads its expression only
     *     when it is used.</li>
     *     <li>{@link MergePlan} ({@code UnionAll}, {@code BranchPlan}, {@code Fork}): a used column reads the column of the same
     *     name in every branch.</li>
     *     <li>{@link Filter}, {@link Limit}, {@link OrderBy}, {@link TopN}, {@link Subquery}, {@link FuseScoreEval} and
     *     {@link Aggregate} itself (not its subclasses): pass their input through or replace it, and read only their own
     *     expressions. {@code FUSE} scores rows from their score and branch only, so a {@code FORK} column its aggregation no
     *     longer reads is not evaluated, though the {@code FORK} still passes it on.</li>
     * </ul>
     * {@code SCORE} reads only what {@link ScoreMapper#forEachScored} evaluates. Any other node, such as {@code INTO}, which writes
     * its whole input, keeps every column of its inputs and everything it references used, so a node this does not know about can
     * cost an embedding but never lose one.
     * <p>
     * The definitions are collected in one pass and then followed with a worklist, so each column is visited once, whatever the
     * order of the nodes and aliases.
     */
    private static final class Liveness {
        private final Map<NameId, List<Expression>> reads = new HashMap<>();
        private final Set<NameId> used = new HashSet<>();
        private final Deque<NameId> pending = new ArrayDeque<>();

        Liveness(LogicalPlan plan) {
            plan.output().forEach(this::use);
            plan.forEachDown(this::visit);
            while (pending.isEmpty() == false) {
                reads.getOrDefault(pending.pop(), List.of()).forEach(this::read);
            }
        }

        private void visit(LogicalPlan node) {
            switch (node) {
                case LeafPlan leaf -> {
                }
                case Eval eval -> eval.fields().forEach(field -> define(field.id(), field.child()));
                case Project project -> project.projections().forEach(projection -> define(projection.id(), projection));
                case MergePlan merge -> {
                    Map<String, List<NameId>> idsByName = new HashMap<>();
                    merge.output().forEach(c -> idsByName.computeIfAbsent(c.name(), k -> new ArrayList<>()).add(c.id()));
                    merge.children()
                        .forEach(
                            branch -> branch.output().forEach(c -> idsByName.getOrDefault(c.name(), List.of()).forEach(id -> define(id, c)))
                        );
                }
                case UnaryPlan unary when readsOnlyItsExpressions(unary) -> unary.expressions().forEach(this::read);
                default -> {
                    node.references().forEach(this::use);
                    node.children().forEach(child -> child.output().forEach(this::use));
                }
            }
        }

        private static boolean readsOnlyItsExpressions(UnaryPlan node) {
            return node instanceof Filter
                || node instanceof Limit
                || node instanceof OrderBy
                || node instanceof TopN
                || node instanceof Subquery
                || node instanceof FuseScoreEval
                || node.getClass() == Aggregate.class;
        }

        private void define(NameId id, Expression expression) {
            reads.computeIfAbsent(id, k -> new ArrayList<>()).add(expression);
        }

        private void read(Expression expression) {
            if (expression.anyMatch(Score.class::isInstance) == false) {
                expression.references().forEach(this::use);
            } else if (expression instanceof Score score) {
                ScoreMapper.forEachScored(score.children().getFirst(), this::read);
            } else {
                expression.children().forEach(this::read);
            }
        }

        private void use(Attribute attribute) {
            if (used.add(attribute.id())) {
                pending.push(attribute.id());
            }
        }
    }

    private static QueryRewriteContext queryRewriteContext(TransportActionServices services, Set<String> indexNames) {
        ClusterState clusterState = services.clusterService().state();
        ResolvedIndices resolvedIndices = ResolvedIndices.resolveWithIndexNamesAndOptions(
            indexNames.toArray(String[]::new),
            IndexResolver.DEFAULT_OPTIONS,
            services.projectResolver().getProjectMetadata(clusterState),
            services.indexNameExpressionResolver(),
            services.transportService().getRemoteClusterService(),
            System.currentTimeMillis()
        );

        // Set the cluster alias to the local cluster. CCS minimize round-trips is left unset rather than false: ES|QL does
        // not perform a remote cluster coordinator node rewrite, and has no request option to do otherwise, so the setting
        // does not apply here. Consumers treat unset the same as false, but can tell not to suggest changing it.
        return services.searchService()
            .getRewriteContext(
                System::currentTimeMillis,
                clusterState.getMinTransportVersion(),
                RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
                resolvedIndices,
                null,
                null
            );
    }

    private static Set<String> indexNames(LogicalPlan plan) {
        Set<String> indexNames = new HashSet<>();
        plan.forEachDown(EsRelation.class, esRelation -> indexNames.addAll(esRelation.concreteQualifiedIndices()));
        return indexNames;
    }

    record FunctionsRewriteable(LogicalPlan plan) implements Rewriteable<FunctionsRewriteable> {
        @Override
        public FunctionsRewriteable rewrite(QueryRewriteContext ctx) throws IOException {
            Holder<IOException> exceptionHolder = new Holder<>();
            Holder<Boolean> updated = new Holder<>(false);
            LogicalPlan withChunkColumns = TopSnippets.TYPE_OPTION_ENABLED ? rewriteChunkColumns(plan, ctx, updated) : plan;
            LogicalPlan newPlan = withChunkColumns.transformDown(
                node -> node.transformExpressionsOnly(
                    Expression.class,
                    expr -> rewriteExpression(node, expr, ctx, exceptionHolder, updated)
                )
            );
            if (exceptionHolder.get() != null) {
                throw exceptionHolder.get();
            }
            return updated.get() ? new FunctionsRewriteable(newPlan) : this;
        }

        /**
         * Rewrites the builder of each evaluated semantic chunks column once and puts the result into every copy of the column, under
         * every node, {@link Highlight} included, so none keeps a builder that is still waiting for its embedding. Columns compare their
         * builder by identity, so the plan transform keeps the new column instead of treating it as equal to the old one.
         */
        private static LogicalPlan rewriteChunkColumns(LogicalPlan plan, QueryRewriteContext ctx, Holder<Boolean> updated)
            throws IOException {
            Map<NameId, FieldAttribute> columns = chunkColumns(plan);
            Map<NameId, Map<String, Set<String>>> columnIndices = new HashMap<>();
            plan.forEachDown(EsRelation.class, relation -> addIndices(relation.output(), relation, columns, columnIndices));
            // A fetch loads its documents from the relations under it that read its index pattern, every branch of a FORK alike.
            plan.forEachDown(Fetch.class, fetch -> fetch.child().forEachDown(EsRelation.class, relation -> {
                if (relation.indexPattern().equals(fetch.indexPattern())) {
                    addIndices(fetch.fetchedAttributes(), relation, columns, columnIndices);
                }
            }));
            Map<NameId, SemanticChunksEsField> replacements = new HashMap<>();
            for (FieldAttribute column : columns.values()) {
                SemanticChunksEsField field = chunksField(column);
                QueryBuilder initial = field.queryBuilder();
                if (initial instanceof MatchNoneQueryBuilder) {
                    continue;
                }
                // The field holds only its leaf name; the query needs the column's full path.
                QueryBuilder builder = initial != null ? initial : QueryBuilders.matchQuery(column.fieldName().string(), field.queryText());
                QueryBuilder rewritten = builder.rewrite(chunkRewriteContext(ctx, columnIndices.get(column.id())));
                if (rewritten != initial) {
                    replacements.put(column.id(), field.withQueryBuilder(rewritten));
                    updated.set(true);
                }
            }
            if (replacements.isEmpty()) {
                return plan;
            }
            return plan.transformDown(node -> node.transformExpressionsOnly(FieldAttribute.class, fa -> {
                SemanticChunksEsField replacement = replacements.get(fa.id());
                return replacement == null ? fa : fa.withField(replacement);
            }));
        }

        /** Adds the concrete indices of {@code relation} to those of each chunk column among {@code attributes}. */
        private static void addIndices(
            List<Attribute> attributes,
            EsRelation relation,
            Map<NameId, FieldAttribute> columns,
            Map<NameId, Map<String, Set<String>>> columnIndices
        ) {
            for (Attribute attribute : attributes) {
                if (columns.containsKey(attribute.id())) {
                    Map<String, Set<String>> indices = columnIndices.computeIfAbsent(attribute.id(), ignored -> new HashMap<>());
                    relation.concreteIndices()
                        .forEach((cluster, names) -> indices.computeIfAbsent(cluster, ignored -> new HashSet<>()).addAll(names));
                }
            }
        }

        /**
         * {@code ctx} scoped to {@code indices}, the indices the column is read from, so the embedding is computed for each cluster
         * and inference endpoint those indices use. A column without known indices keeps the whole query's scope.
         */
        private static QueryRewriteContext chunkRewriteContext(QueryRewriteContext ctx, @Nullable Map<String, Set<String>> indices) {
            ResolvedIndices resolved = ctx.getResolvedIndices();
            if (resolved == null || indices == null) {
                return ctx;
            }
            Set<String> localNames = indices.getOrDefault(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, Set.of());
            Map<Index, IndexMetadata> localMetadata = new HashMap<>();
            resolved.getConcreteLocalIndicesMetadata().forEach((index, metadata) -> {
                if (localNames.contains(index.getName())) {
                    localMetadata.put(index, metadata);
                }
            });
            OriginalIndices localIndices = resolved.getLocalIndices() == null || localNames.isEmpty()
                ? null
                : new OriginalIndices(localNames.stream().sorted().toArray(String[]::new), resolved.getLocalIndices().indicesOptions());
            Map<String, OriginalIndices> remoteIndices = new HashMap<>();
            resolved.getRemoteClusterIndices().forEach((cluster, original) -> {
                Set<String> names = indices.getOrDefault(cluster, Set.of());
                if (names.isEmpty() == false) {
                    remoteIndices.put(
                        cluster,
                        new OriginalIndices(names.stream().sorted().toArray(String[]::new), original.indicesOptions())
                    );
                }
            });
            return ctx.withResolvedIndices(new ResolvedIndices(remoteIndices, localIndices, localMetadata));
        }

        private static Expression rewriteExpression(
            LogicalPlan node,
            Expression expr,
            QueryRewriteContext ctx,
            Holder<IOException> exceptionHolder,
            Holder<Boolean> updated
        ) {
            // HIGHLIGHT queries run against a MemoryIndex and must be rewritten using its search context.
            if (node instanceof Highlight) {
                return expr;
            }
            if (expr instanceof RewriteableAware rewriteableAware && rewriteableAware.requiresQueryBuilderRewrite()) {
                QueryBuilder initial = rewriteableAware.queryBuilder();
                QueryBuilder builder = initial != null
                    ? initial
                    : rewriteableAware.asQuery(LucenePushdownPredicates.DEFAULT, TranslatorHandler.TRANSLATOR_HANDLER).toQueryBuilder();
                try {
                    builder = builder.rewrite(ctx);
                } catch (IOException e) {
                    exceptionHolder.setIfAbsent(e);
                }
                if (builder != initial) {
                    updated.set(true);
                    return rewriteableAware.replaceQueryBuilder(builder);
                }
            }
            return expr;
        }
    }
}
