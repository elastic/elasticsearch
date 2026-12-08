/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.BinaryLogic;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.List;

import static org.elasticsearch.xpack.esql.core.expression.Literal.FALSE;
import static org.elasticsearch.xpack.esql.core.expression.Literal.TRUE;

/**
 * Removes a filter whose condition is always {@code true} and empties the plan when it is never {@code true}, after folding the
 * {@code null} operands of the {@code AND} and {@code OR} that join the condition's top level. A filter keeps a row only when its
 * condition is {@code true}, so there a {@code null} operand drops the row as {@code false} does. Below any other expression,
 * such as {@code NOT}, {@code IS NULL} or a function, {@code null} and {@code false} give different results, so it is kept.
 */
public class PruneFilters extends OptimizerRules.OptimizerRule<Filter> {
    @Override
    protected LogicalPlan rule(Filter filter) {
        Expression condition = foldWhereOnlyTrueMatters(filter.condition());

        if (condition instanceof Literal) {
            if (TRUE.equals(condition)) {
                return filter.child();
            }
            if (FALSE.equals(condition) || Expressions.isGuaranteedNull(condition)) {
                return handleAlwaysFalseFilter(filter);
            }
        }

        if (condition.equals(filter.condition()) == false) {
            return new Filter(filter.source(), filter.child(), condition);
        }
        return filter;
    }

    /**
     * Handles a filter whose condition has been folded to {@code false} or {@code null}.
     * By default, collapses the plan via {@link PruneEmptyPlans#skipPlan}; subclasses may
     * override to preserve plan structure when collapsing is not appropriate (e.g. lookup plans).
     */
    protected LogicalPlan handleAlwaysFalseFilter(Filter filter) {
        return PruneEmptyPlans.skipPlan(filter);
    }

    private static Expression foldWhereOnlyTrueMatters(Expression expression) {
        if (expression instanceof BinaryLogic logic) {
            Expression left = foldWhereOnlyTrueMatters(logic.left());
            Expression right = foldWhereOnlyTrueMatters(logic.right());
            boolean unchanged = left == logic.left() && right == logic.right();
            return foldBinaryLogic(unchanged ? logic : (BinaryLogic) logic.replaceChildren(List.of(left, right)));
        }
        return expression;
    }

    private static Expression foldBinaryLogic(BinaryLogic binaryLogic) {
        if (binaryLogic instanceof Or or) {
            boolean nullLeft = Expressions.isGuaranteedNull(or.left());
            boolean nullRight = Expressions.isGuaranteedNull(or.right());
            if (nullLeft && nullRight) {
                return new Literal(binaryLogic.source(), null, DataType.NULL);
            }
            if (nullLeft) {
                return or.right();
            }
            if (nullRight) {
                return or.left();
            }
        }
        if (binaryLogic instanceof And and) {
            if (Expressions.isGuaranteedNull(and.left()) || Expressions.isGuaranteedNull(and.right())) {
                return new Literal(binaryLogic.source(), null, DataType.NULL);
            }
        }
        return binaryLogic;
    }

}
