/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.ArrayList;
import java.util.List;

/**
 * Lets Lucene evaluate a {@code NESTED_ANY} predicate that {@link PushNestedPredicateToSource} could not remove from the plan,
 * as in {@code EVAL} or beside a parent condition in a disjunction. It matches the parent against a nested query, which stops
 * at the parent's first matching child and never reads the children. Only an exact translation can replace the evaluator,
 * because one that needs a recheck would match parents the predicate does not.
 * <p>
 * The query cannot tell a parent whose children are all {@code false} from one with a {@code null} child, where the
 * predicate is {@code null}. So it only replaces the evaluator where that difference cannot show: for a predicate that is never
 * {@code null}, or for one in a filter that only {@code AND} and {@code OR} separate from the condition, since a filter keeps a
 * row only when the condition is {@code true}. Anywhere else, such as {@code NOT}, {@code IS NULL} or {@code EVAL}, it needs a
 * second nested query for the parents with a {@code null} child, which only some predicates have (see
 * {@link PushNestedPredicateToSource#translate}); without one the children are read.
 * </p>
 */
public final class EvaluateNestedPredicateInLucene extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    PhysicalPlan,
    LocalPhysicalOptimizerContext> {
    @Override
    protected PhysicalPlan rule(PhysicalPlan plan, LocalPhysicalOptimizerContext context) {
        if (plan instanceof FilterExec filter) {
            Expression condition = withQueries(filter.condition(), true, context);
            return condition == filter.condition() ? plan : new FilterExec(filter.source(), filter.child(), condition);
        }
        if (plan instanceof EvalExec) {
            return plan.transformExpressionsOnly(NestedPredicate.class, predicate -> withQuery(predicate, false, context));
        }
        return plan;
    }

    private static Expression withQueries(Expression expression, boolean onlyTrueMatters, LocalPhysicalOptimizerContext context) {
        if (expression instanceof NestedPredicate predicate) {
            return withQuery(predicate, onlyTrueMatters, context);
        }
        boolean stillOnlyTrueMatters = onlyTrueMatters && (expression instanceof And || expression instanceof Or);
        List<Expression> children = expression.children();
        List<Expression> replaced = null;
        for (int i = 0; i < children.size(); i++) {
            Expression child = children.get(i);
            Expression next = withQueries(child, stillOnlyTrueMatters, context);
            if (next != child) {
                if (replaced == null) {
                    replaced = new ArrayList<>(children);
                }
                replaced.set(i, next);
            }
        }
        return replaced == null ? expression : expression.replaceChildren(replaced);
    }

    private static NestedPredicate withQuery(NestedPredicate predicate, boolean onlyTrueMatters, LocalPhysicalOptimizerContext context) {
        if (predicate.queryBuilder() != null) {
            return predicate;
        }
        LucenePushdownPredicates children = PushNestedPredicateToSource.childFields(context.flags());
        SearchStats stats = context.searchStats();
        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(predicate, children, stats);
        if (translation == null || translation.exact() == false) {
            return predicate;
        }
        if (onlyTrueMatters || predicate.nullable() == Nullability.FALSE) {
            return predicate.withQueryBuilder(translation.query());
        }
        return translation.unknown() == null ? predicate : predicate.withQueryBuilders(translation.query(), translation.unknown());
    }
}
