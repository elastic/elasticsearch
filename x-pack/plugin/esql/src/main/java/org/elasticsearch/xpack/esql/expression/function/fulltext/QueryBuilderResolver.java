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
import org.elasticsearch.index.Index;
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
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;
import org.elasticsearch.xpack.esql.plugin.TransportActionServices;
import org.elasticsearch.xpack.esql.session.IndexResolver;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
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
            new FunctionsRewriteable(plan),
            ctx,
            executor,
            listener.delegateFailureAndWrap((l, r) -> l.onResponse(r.plan))
        );
    }

    /** A semantic chunks column needs a builder even when the query has no {@code MATCH}. */
    static boolean needsQueryBuilderRewrite(LogicalPlan plan) {
        return plan.anyMatch(p -> {
            if (p instanceof EsRelation relation && relation.output().stream().anyMatch(QueryBuilderResolver::isChunkColumn)) {
                return true;
            }
            Holder<Boolean> hasRewriteable = new Holder<>(false);
            p.forEachExpression(expr -> {
                if (expr instanceof RewriteableAware rewriteableAware && rewriteableAware.requiresQueryBuilderRewrite()) {
                    hasRewriteable.set(true);
                }
            });
            return hasRewriteable.get();
        });
    }

    private static boolean isChunkColumn(Attribute attribute) {
        return attribute instanceof FieldAttribute fa && fa.field() instanceof SemanticChunksEsField;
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
            LogicalPlan withChunkColumns = rewriteChunkColumns(plan, ctx, updated);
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
         * Rewrites the builder of each semantic chunks column once and puts the result into every copy of the column, under
         * every node, {@link Highlight} included, so none keeps a builder that is still waiting for its embedding. Columns compare their
         * builder by identity, so the plan transform keeps the new column instead of treating it as equal to the old one.
         */
        private static LogicalPlan rewriteChunkColumns(LogicalPlan plan, QueryRewriteContext ctx, Holder<Boolean> updated)
            throws IOException {
            Map<NameId, FieldAttribute> columns = new LinkedHashMap<>();
            Map<NameId, Map<String, Set<String>>> columnIndices = new HashMap<>();
            plan.forEachDown(EsRelation.class, relation -> {
                for (Attribute attribute : relation.output()) {
                    if (isChunkColumn(attribute)) {
                        columns.putIfAbsent(attribute.id(), (FieldAttribute) attribute);
                        Map<String, Set<String>> indices = columnIndices.computeIfAbsent(attribute.id(), ignored -> new HashMap<>());
                        relation.concreteIndices()
                            .forEach((cluster, names) -> indices.computeIfAbsent(cluster, ignored -> new HashSet<>()).addAll(names));
                    }
                }
            });
            Map<NameId, SemanticChunksEsField> replacements = new HashMap<>();
            for (FieldAttribute column : columns.values()) {
                SemanticChunksEsField field = (SemanticChunksEsField) column.field();
                QueryBuilder initial = field.queryBuilder();
                // The field's config holds only the leaf name; the query needs the full path.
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

        private static QueryRewriteContext chunkRewriteContext(QueryRewriteContext ctx, Map<String, Set<String>> indices) {
            ResolvedIndices resolved = ctx.getResolvedIndices();
            if (resolved == null) {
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
