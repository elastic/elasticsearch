/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DateEsField;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.KeywordEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Moves the filter that {@link PushFiltersToSource} could not hand to Lucene into the source, which then evaluates it on the
 * docs its query matches one batch at a time: it reads the columns the filter needs for the docs of the batch, evaluates the
 * expression and passes on only the docs that pass. This says nothing about how Lucene scans the shard. Only a filter
 * directly above the source moves, and only where the source can do that: no sort, limit, scores or tags, and a filter
 * whose every field is a plain mapped field the source can load.
 * <p>
 * A conjunct that is a {@code NESTED_ANY} or its negation moves too, as a stage that reads the children of each parent in the same
 * pass. One that Lucene already evaluates, or sits inside another expression, stays in the plan.
 */
public final class PushResidualToSourcePass extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    FilterExec,
    LocalPhysicalOptimizerContext> {
    private static final Set<DataType> LOADABLE_TYPES = Set.of(
        DataType.BOOLEAN,
        DataType.INTEGER,
        DataType.LONG,
        DataType.UNSIGNED_LONG,
        DataType.DOUBLE,
        DataType.DATETIME,
        DataType.DATE_NANOS,
        DataType.KEYWORD,
        DataType.IP,
        DataType.VERSION
    );

    @Override
    protected PhysicalPlan rule(FilterExec filter, LocalPhysicalOptimizerContext context) {
        if (context.configuration().pragmas().sourcePass() == false) {
            return filter;
        }
        if (filter.child() instanceof EsQueryExec source && canTake(source, filter)) {
            Expression filterCondition = withChildFilters(filter.condition(), context);
            Expression condition = source.residualFilter() == null
                ? filterCondition
                : Predicates.combineAnd(List.of(source.residualFilter(), filterCondition));
            return source.withResidualFilter(condition);
        }
        return filter;
    }

    /**
     * The source reads the children of a {@code NESTED_ANY} in the same pass, so the exact part of its predicate becomes a Lucene query
     * over the child documents and only the rest is evaluated on the children.
     */
    private static Expression withChildFilters(Expression condition, LocalPhysicalOptimizerContext context) {
        LucenePushdownPredicates children = PushNestedPredicateToSource.childFields(context.flags());
        List<Expression> conjuncts = new ArrayList<>();
        for (Expression conjunct : Predicates.splitAnd(condition)) {
            if (conjunct instanceof NestedPredicate predicate) {
                conjuncts.add(PushNestedPredicateToSource.exactChildFilter(predicate, children, context.searchStats()));
            } else if (conjunct instanceof Not not && not.field() instanceof NestedPredicate predicate) {
                NestedPredicate filtered = PushNestedPredicateToSource.exactChildFilter(predicate, children, context.searchStats());
                conjuncts.add(filtered == predicate ? conjunct : not.replaceChildren(List.of(filtered)));
            } else {
                conjuncts.add(conjunct);
            }
        }
        return Predicates.combineAnd(conjuncts);
    }

    private static boolean canTake(EsQueryExec source, FilterExec filter) {
        if (source.indexMode().isTsdb() || source.limit() != null || (source.sorts() != null && source.sorts().isEmpty() == false)) {
            return false;
        }
        if (source.hasScoring() || PlannerUtils.usesScoring(filter)) {
            return false;
        }
        if (source.queryBuilderAndTags().size() > 1 || source.queryBuilderAndTags().stream().anyMatch(q -> q.tags().isEmpty() == false)) {
            return false;
        }
        for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
            if (conjunct.anyMatch(e -> e instanceof FullTextFunction)) {
                return false;
            }
            NestedPredicate nested = nestedPredicate(conjunct);
            if (nested != null) {
                if (canTake(nested) == false) {
                    return false;
                }
            } else if (conjunct.anyMatch(e -> e instanceof NestedPredicate) || referencesOnlyLoadableFields(conjunct) == false) {
                return false;
            }
        }
        return true;
    }

    /** The predicate when {@code conjunct} is a {@code NESTED_ANY} or its negation, which the source runs as a stage of its own. */
    private static NestedPredicate nestedPredicate(Expression conjunct) {
        if (conjunct instanceof NestedPredicate predicate) {
            return predicate;
        }
        return conjunct instanceof Not not && not.field() instanceof NestedPredicate predicate ? predicate : null;
    }

    /**
     * A predicate that Lucene already evaluates, or one that already carries a child filter, is not run by the source. The source
     * loads the child fields it reads like any other column, so only those of a type it loads qualify.
     */
    private static boolean canTake(NestedPredicate predicate) {
        if (predicate.queryBuilder() != null || predicate.childFilter() != null) {
            return false;
        }
        if (predicate.body().anyMatch(e -> e instanceof FullTextFunction || e instanceof NestedPredicate)) {
            return false;
        }
        return predicate.inputs().stream().allMatch(input -> LOADABLE_TYPES.contains(input.dataType()));
    }

    private static boolean referencesOnlyLoadableFields(Expression expression) {
        for (Attribute attribute : expression.references()) {
            if (attribute instanceof FieldAttribute field) {
                if (loadable(field) == false) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return true;
    }

    static boolean loadable(FieldAttribute attribute) {
        Class<?> fieldClass = attribute.field().getClass();
        boolean plain = fieldClass == EsField.class || fieldClass == KeywordEsField.class || fieldClass == DateEsField.class;
        return plain && LOADABLE_TYPES.contains(attribute.dataType());
    }
}
