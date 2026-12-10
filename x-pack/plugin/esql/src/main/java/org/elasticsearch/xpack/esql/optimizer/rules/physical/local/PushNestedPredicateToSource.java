/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware.FinishedTranslatable;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware.Translatable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.querydsl.query.BoolQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.ExistsQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.MatchAll;
import org.elasticsearch.xpack.esql.core.querydsl.query.NestedQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.NotQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.util.Queries;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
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
import java.util.List;

import static org.elasticsearch.xpack.esql.capabilities.TranslationAware.translatable;
import static org.elasticsearch.xpack.esql.planner.TranslatorHandler.TRANSLATOR_HANDLER;

/**
 * Runs {@code WHERE NESTED_ANY(<predicate>)} in Lucene as a {@code nested} query, so only parents with a matching child document
 * leave the index. Every shard must accept nested queries, which {@code search.allow_expensive_queries: false} refuses. Each shard
 * mapping must allow Lucene to compare the child values as their block loaders read them, including
 * having searchable doc values and no keyword normalizer that changes query literals. An exact translation replaces the
 * predicate; one that needs a recheck is pushed and still evaluated; anything else stays in memory. A {@code true} predicate, as
 * in {@code NESTED_ANY(items, true)}, matches any child document. {@code NOT NESTED_ANY(<predicate>)} is pushed as
 * {@code NOT nested(<predicate>)} only when the translation is exact: negating a superset would drop parents that match. Even
 * then it is a superset of the parents the negation keeps, because a parent with a {@code null} child and no {@code true} one is
 * {@code null}, not {@code false}, so the negation stays in the filter to be evaluated over the children. It leaves the filter
 * when the predicate is never {@code null}, or when a second nested query finds the parents with a {@code null} child, which are
 * then excluded too.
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
        if (negated == false) {
            return new Pushed(translation.query(), translation.translatable().finish() == FinishedTranslatable.YES);
        }
        if (translation.exact() == false) {
            return null;
        }
        BoolQueryBuilder noTrueChild = QueryBuilders.boolQuery().mustNot(translation.query());
        if (predicate.nullable() == Nullability.FALSE) {
            return new Pushed(noTrueChild, true);
        }
        if (translation.unknown() != null) {
            return new Pushed(noTrueChild.mustNot(translation.unknown()), true);
        }
        return new Pushed(noTrueChild, false);
    }

    /**
     * The nested query for {@code predicate}, and how well it translates, or {@code null} when it cannot be a query on every
     * shard here. {@link Translation#exact} says the query matches exactly the parents the predicate does, and
     * {@link Translation#unknown}, when not {@code null}, exactly the parents with a child the predicate is {@code null} for.
     */
    static Translation translate(NestedPredicate predicate, LucenePushdownPredicates children, SearchStats stats) {
        if (stats.nestedQueriesAllowed() == false) {
            return null;
        }
        Expression childPredicate = childPredicate(predicate, stats);
        if (childPredicate == null) {
            return null;
        }
        boolean matchAll = Literal.TRUE.equals(childPredicate);
        Translatable translatable = matchAll ? Translatable.YES : translatable(childPredicate, children);
        if (translatable.finish() == FinishedTranslatable.NO) {
            return null;
        }
        Query child = matchAll ? new MatchAll(predicate.source()) : TRANSLATOR_HANDLER.asQuery(children, childPredicate);
        QueryBuilder nested = new NestedQuery(predicate.source(), predicate.path(), child, ScoreMode.None).toQueryBuilder();
        Translation translation = new Translation(nested, translatable, null);
        return translation.exact() ? new Translation(nested, translatable, unknownChildren(predicate, stats)) : translation;
    }

    record Translation(QueryBuilder query, Translatable translatable, @Nullable QueryBuilder unknown) {
        boolean exact() {
            return translatable == Translatable.YES || translatable == Translatable.YES_BUT_RECHECK_NEGATED;
        }
    }

    /**
     * The nested query for the parents with a child the predicate is {@code null} for, or {@code null} when Lucene cannot find
     * those children. It can when the body compares child fields with constants, which is {@code null} only for a child without
     * one of the fields or with several values of one, and no child on these shards has several values of a field: then a child is
     * {@code null} exactly when it lacks one of the fields.
     */
    @Nullable
    private static QueryBuilder unknownChildren(NestedPredicate predicate, SearchStats stats) {
        boolean comparesFieldsAndConstants = predicate.body() instanceof EsqlBinaryComparison comparison
            && isFieldOrConstant(comparison.left(), predicate)
            && isFieldOrConstant(comparison.right(), predicate);
        if (comparesFieldsAndConstants == false) {
            return null;
        }
        List<Query> missing = new ArrayList<>();
        for (String name : predicate.fieldNames()) {
            if (stats.nestedFieldIsSingleValued(new FieldAttribute.FieldName(name)) == false) {
                return null;
            }
            missing.add(new NotQuery(predicate.source(), new ExistsQuery(predicate.source(), name)));
        }
        Query child = missing.size() == 1 ? missing.getFirst() : new BoolQuery(predicate.source(), false, missing);
        return new NestedQuery(predicate.source(), predicate.path(), child, ScoreMode.None).toQueryBuilder();
    }

    private static boolean isFieldOrConstant(Expression operand, NestedPredicate predicate) {
        if (operand instanceof Literal literal) {
            return literal.value() != null && literal.value() instanceof List<?> == false;
        }
        return operand instanceof Attribute attribute && predicate.inputs().contains(attribute);
    }

    /** The scan below row-preserving steps, if a filter there keeps the same rows; not once a limit is pushed into it. */
    static EsQueryExec scan(PhysicalPlan plan) {
        while (plan instanceof ProjectExec || plan instanceof EvalExec) {
            plan = ((UnaryExec) plan).child();
        }
        return plan instanceof EsQueryExec query && query.limit() == null ? query : null;
    }

    private static Expression childPredicate(NestedPredicate predicate, SearchStats stats) {
        List<String> names = predicate.fieldNames();
        for (int i = 0; i < names.size(); i++) {
            if (stats.nestedFieldIsQueryable(new FieldAttribute.FieldName(names.get(i)), predicate.inputs().get(i).dataType()) == false) {
                return null;
            }
        }
        return predicate.childPredicate();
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
