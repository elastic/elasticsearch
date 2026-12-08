/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;

import java.util.ArrayList;
import java.util.List;

/**
 * A dataset's reader is the only place that can evaluate {@code NESTED_ANY}, so the {@link Eval} that holds it has to end up on the
 * source. {@link PushDownEval} already moves an {@link Eval} below {@link OrderBy} and {@link Project}, but not below {@link Limit}.
 * This rule moves only the nested predicate fields below the {@link Limit}, and leaves every other field above it so it still runs on
 * the surviving rows only.
 */
public final class PushDownNestedPredicateEvalPastLimit extends OptimizerRules.OptimizerRule<Eval> {

    @Override
    protected LogicalPlan rule(Eval eval) {
        if (eval.child() instanceof Limit limit == false || readsFromExternalRelation(eval.child()) == false) {
            return eval;
        }
        List<Alias> nested = new ArrayList<>();
        List<Alias> others = new ArrayList<>();
        for (Alias field : eval.fields()) {
            (isNestedPredicate(field.child()) ? nested : others).add(field);
        }
        if (nested.isEmpty()) {
            return eval;
        }
        LogicalPlan pushed = ((Limit) eval.child()).replaceChild(new Eval(eval.source(), ((Limit) eval.child()).child(), nested));
        if (others.isEmpty()) {
            return pushed;
        }
        return new Project(eval.source(), new Eval(eval.source(), pushed, others), eval.output());
    }

    /**
     * Whether the {@link Eval} holds a nested predicate that only a dataset's reader can evaluate. A {@link Limit} must stay above such
     * an {@link Eval}, also on a data node: pushing it below would leave the {@link Eval} off the source and undo this rule.
     */
    public static boolean needsReader(Eval eval) {
        return eval.fields().stream().anyMatch(field -> isNestedPredicate(field.child())) && readsFromExternalRelation(eval);
    }

    private static boolean isNestedPredicate(Expression value) {
        return value instanceof NestedPredicate || (value instanceof Not not && not.field() instanceof NestedPredicate);
    }

    private static boolean readsFromExternalRelation(LogicalPlan plan) {
        LogicalPlan current = plan;
        while (true) {
            if (current instanceof ExternalRelation) {
                return true;
            }
            if (current instanceof Limit
                || current instanceof OrderBy
                || current instanceof Project
                || current instanceof Filter
                || current instanceof Eval) {
                current = current.children().get(0);
            } else {
                return false;
            }
        }
    }
}
