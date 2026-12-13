/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware.FinishedTranslatable;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware.Translatable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.querydsl.query.MatchAll;
import org.elasticsearch.xpack.esql.core.querydsl.query.NestedQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Queries;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.capabilities.TranslationAware.translatable;
import static org.elasticsearch.xpack.esql.planner.TranslatorHandler.TRANSLATOR_HANDLER;

/**
 * Runs {@code WHERE NESTED_ANY(<predicate>)} in Lucene as a {@code nested} query, so only parents with a matching child document
 * leave the index. Every shard must accept nested queries, which {@code search.allow_expensive_queries: false} refuses. Each shard
 * mapping must allow Lucene to compare the child values as their block loaders read them, including
 * having searchable doc values and no keyword normalizer that changes query literals. An exact translation replaces the
 * predicate; one that needs a recheck is pushed and still evaluated. Only the conjuncts of the predicate that Lucene can run on
 * every shard are pushed; with any left out the query is a superset and the predicate is still evaluated, and with none pushed
 * the predicate stays in memory. A {@code true} predicate, as in {@code NESTED_ANY(items, true)}, matches any child document.
 * {@code NOT NESTED_ANY(<predicate>)} is pushed as {@code NOT nested(<predicate>)} only when the translation is exact: negating
 * a superset would drop parents that match. Even then it is a superset of the parents the negation keeps unless the predicate is
 * never {@code null}, because a parent with a {@code null} child and no {@code true} one is {@code null}, not {@code false}, so
 * the negation stays in the filter to be evaluated over the children.
 */
public final class PushNestedPredicateToSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    FilterExec,
    LocalPhysicalOptimizerContext> {
    @Override
    protected PhysicalPlan rule(FilterExec filter, LocalPhysicalOptimizerContext context) {
        if (scan(filter.child()) == null) {
            return filter;
        }
        LucenePushdownPredicates children = childFields(context.flags());
        List<QueryBuilder> queries = new ArrayList<>();
        List<Expression> remaining = new ArrayList<>();
        for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
            boolean negated = conjunct instanceof Not;
            Expression candidate = negated ? ((Not) conjunct).field() : conjunct;
            Pushed pushed = candidate instanceof NestedPredicate predicate
                ? push(predicate, negated, children, context.searchStats())
                : null;
            if (pushed != null) {
                queries.add(pushed.query);
            }
            if (pushed == null || pushed.exact == false) {
                remaining.add(conjunct);
            }
        }
        if (queries.isEmpty()) {
            return filter;
        }
        PhysicalPlan child = withQuery(filter.child(), queries);
        return remaining.isEmpty() ? child : new FilterExec(filter.source(), child, Predicates.combineAnd(remaining));
    }

    record Pushed(QueryBuilder query, boolean exact) {}

    static Pushed push(NestedPredicate predicate, boolean negated, LucenePushdownPredicates children, SearchStats stats) {
        Translation translation = translate(predicate, children, stats);
        if (translation == null) {
            return null;
        }
        if (negated && translation.exact() == false) {
            return null;
        }
        return new Pushed(
            negated ? QueryBuilders.boolQuery().mustNot(translation.query()) : translation.query(),
            negated ? predicate.nullable() == Nullability.FALSE : translation.translatable().finish() == FinishedTranslatable.YES
        );
    }

    /**
     * The nested query for {@code predicate}, and how well it translates, or {@code null} when it cannot be a query on every
     * shard here. {@link Translation#exact} says the query matches exactly the parents the predicate does.
     */
    static Translation translate(NestedPredicate predicate, LucenePushdownPredicates children, SearchStats stats) {
        if (stats.nestedQueriesAllowed() == false) {
            return null;
        }
        NestedPredicate.ChildConjuncts childConjuncts = predicate.childConjuncts();
        List<Expression> conjuncts = childConjuncts.conjuncts()
            .stream()
            .filter(conjunct -> Literal.TRUE.equals(conjunct) == false)
            .toList();
        List<Expression> pushable = new ArrayList<>();
        Map<QueryableField, Boolean> queryableFields = new HashMap<>();
        Translatable translatable = Translatable.YES;
        for (Expression conjunct : conjuncts) {
            Translatable conjunctTranslatable = translatable(conjunct, children);
            if (conjunctTranslatable.finish() != FinishedTranslatable.NO && queryable(conjunct, stats, queryableFields)) {
                pushable.add(conjunct);
                translatable = translatable.merge(conjunctTranslatable);
            }
        }
        if (pushable.isEmpty() && (conjuncts.isEmpty() == false || childConjuncts.complete() == false)) {
            return null;
        }
        if (childConjuncts.complete() == false || pushable.size() < conjuncts.size()) {
            translatable = translatable.merge(Translatable.RECHECK);
        }
        Query child = pushable.isEmpty()
            ? new MatchAll(predicate.source())
            : TRANSLATOR_HANDLER.asQuery(children, Predicates.combineAnd(pushable));
        QueryBuilder nested = new NestedQuery(predicate.source(), predicate.path(), child, ScoreMode.None).toQueryBuilder();
        return new Translation(nested, translatable);
    }

    /**
     * Keeps an exact conjunct of {@code predicate} as a query over child documents and leaves every other conjunct to be evaluated.
     * A negated, approximate or unqueryable conjunct stays in the body. When nothing can be separated, or the whole body is the
     * exact part, {@code predicate} is returned unchanged: an exact whole is a nested query, which {@link #push} handles.
     */
    public static NestedPredicate exactChildFilter(NestedPredicate predicate, LucenePushdownPredicates children, SearchStats stats) {
        ChildSplit split = splitExactChildren(predicate, children, stats);
        if (split == null || split.residual().isEmpty()) {
            return predicate;
        }
        return predicate.withChildFilter(must(split.filters()), Predicates.combineAnd(split.residual()));
    }

    /** The exact conjuncts of a predicate as queries over child documents, and the conjuncts that are left to evaluate. */
    private record ChildSplit(List<QueryBuilder> filters, List<Expression> residual) {}

    /** The split of {@code predicate}, or {@code null} when nested queries are refused or no conjunct is exact. */
    private static ChildSplit splitExactChildren(NestedPredicate predicate, LucenePushdownPredicates children, SearchStats stats) {
        if (stats.nestedQueriesAllowed() == false) {
            return null;
        }
        List<QueryBuilder> filters = new ArrayList<>();
        List<Expression> residual = new ArrayList<>();
        for (Expression conjunct : Predicates.splitAnd(predicate.body())) {
            Expression overChildren = predicate.overChildFields(conjunct);
            if (overChildren != null && exactChildConjunct(overChildren, children, stats)) {
                filters.add(TRANSLATOR_HANDLER.asQuery(children, overChildren).toQueryBuilder());
            } else {
                residual.add(conjunct);
            }
        }
        return filters.isEmpty() ? null : new ChildSplit(filters, residual);
    }

    private static boolean exactChildConjunct(Expression conjunct, LucenePushdownPredicates children, SearchStats stats) {
        if (conjunct instanceof Not) {
            return false;
        }
        AttributeSet referenced = conjunct.references();
        if (referenced.isEmpty()) {
            return false;
        }
        for (Attribute attribute : referenced) {
            if (attribute instanceof FieldAttribute field) {
                if (stats.nestedFieldIsQueryable(field.fieldName(), field.dataType()) == false) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return translatable(conjunct, children) == Translatable.YES;
    }

    private static QueryBuilder must(List<QueryBuilder> filters) {
        if (filters.size() == 1) {
            return filters.getFirst();
        }
        var bool = QueryBuilders.boolQuery();
        for (QueryBuilder filter : filters) {
            bool.must(filter);
        }
        return bool;
    }

    record Translation(QueryBuilder query, Translatable translatable) {
        boolean exact() {
            return translatable == Translatable.YES || translatable == Translatable.YES_BUT_RECHECK_NEGATED;
        }
    }

    /** The scan below row-preserving steps, if a filter there keeps the same rows; not once a limit is pushed into it. */
    static EsQueryExec scan(PhysicalPlan plan) {
        while (plan instanceof ProjectExec || plan instanceof EvalExec) {
            plan = ((UnaryExec) plan).child();
        }
        return plan instanceof EsQueryExec query && query.limit() == null ? query : null;
    }

    private record QueryableField(FieldAttribute.FieldName name, DataType type) {}

    private static boolean queryable(Expression conjunct, SearchStats stats, Map<QueryableField, Boolean> queryableFields) {
        return conjunct.references()
            .stream()
            .allMatch(
                attribute -> attribute instanceof FieldAttribute field
                    && queryableFields.computeIfAbsent(
                        new QueryableField(new FieldAttribute.FieldName(field.name()), field.dataType()),
                        key -> stats.nestedFieldIsQueryable(key.name(), key.type())
                    )
            );
    }

    static PhysicalPlan withQuery(PhysicalPlan plan, List<QueryBuilder> queries) {
        if (plan instanceof EsQueryExec scan) {
            List<QueryBuilder> all = new ArrayList<>();
            all.add(scan.query());
            all.addAll(queries);
            return scan.withQuery(Queries.combine(scan.hasScoring() ? Queries.Clause.MUST : Queries.Clause.FILTER, all));
        }
        UnaryExec unary = (UnaryExec) plan;
        return unary.replaceChild(withQuery(unary.child(), queries));
    }

    /** Child fields reach here only once every applicable shard can query their values as read. */
    static LucenePushdownPredicates childFields(EsqlFlags flags) {
        return new LucenePushdownPredicates() {
            @Override
            public TransportVersion minTransportVersion() {
                return null;
            }

            @Override
            public EsqlFlags flags() {
                return flags;
            }

            @Override
            public boolean hasExactSubfield(FieldAttribute attr) {
                return false;
            }

            @Override
            public boolean isQueryable(FieldAttribute attr) {
                return true;
            }

            @Override
            public boolean isIndexed(FieldAttribute attr) {
                return true;
            }

            @Override
            public boolean canUseEqualityOnSyntheticSourceDelegate(FieldAttribute attr, String value) {
                return false;
            }

            @Override
            public boolean supportsLoaderConfig(
                FieldAttribute field,
                BlockLoaderFunctionConfig config,
                MappedFieldType.FieldExtractPreference preference
            ) {
                return false;
            }

            @Override
            public boolean hasValueQueries(FieldAttribute attr) {
                return false;
            }
        };
    }
}
