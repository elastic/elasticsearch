/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.expression.function.blockloader.EvaluatedOnDataNodes;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Computes the conjuncts of a {@code WHERE} that hold a hoistable call in an {@code EVAL} above the cut.
 * {@link HoistOnDataNodes} then moves that {@code EVAL}.
 * <pre>{@code
 * Filter[V_COSINE(vec, [..]) > 0.5]            Filter[$$1]
 * \_TopN[k, 20]                      =>        \_Eval[$$1 = V_COSINE(vec, [..]) > 0.5]
 *                                                \_TopN[k, 20]
 * }</pre>
 * A conjunct with a scoring search, or one that reads a column computed after the cut, stays in the {@code WHERE}. Only its calls move.
 */
public final class ExtractOnDataNodes extends ParameterizedRule<LogicalPlan, LogicalPlan, LogicalOptimizerContext> {
    private static final String PREFIX = "$$on_data_nodes$";

    @Override
    public LogicalPlan apply(LogicalPlan plan, LogicalOptimizerContext context) {
        if (context.configuration().pragmas().evaluateOnDataNodes() == false) {
            return plan;
        }
        Set<String> taken = names(plan);
        LogicalPlan rewritten = plan.transformDown(Filter.class, filter -> extract(filter, taken));
        return keepOutput(rewritten, plan);
    }

    static Set<String> names(LogicalPlan plan) {
        Set<String> names = new HashSet<>();
        plan.forEachDown(node -> node.output().forEach(attribute -> names.add(attribute.name())));
        return names;
    }

    private static LogicalPlan extract(Filter filter, Set<String> taken) {
        LogicalPlan cut = filter.child();
        while (cut instanceof Eval eval) {
            cut = eval.child();
        }
        boolean global = switch (cut) {
            case TopN topN -> topN.local() == false;
            case Limit limit -> limit.local() == false;
            default -> false;
        };
        if (global == false || filter.condition().anyMatch(EvaluatedOnDataNodes::hoistable) == false) {
            return filter;
        }
        List<Alias> aliases = new ArrayList<>();
        Map<Expression, Alias> calls = new HashMap<>();
        List<Expression> conjuncts = new ArrayList<>();
        for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
            if (conjunct.anyMatch(EvaluatedOnDataNodes::hoistable) == false) {
                conjuncts.add(conjunct);
            } else if (FullTextFunction.containsScoringSearch(conjunct) || cut.outputSet().containsAll(conjunct.references()) == false) {
                conjuncts.add(extractCalls(conjunct, taken, calls));
            } else {
                Alias alias = new Alias(filter.source(), freshName(taken), conjunct);
                aliases.add(alias);
                conjuncts.add(alias.toAttribute());
            }
        }
        aliases.addAll(calls.values());
        if (aliases.isEmpty()) {
            return filter;
        }
        LogicalPlan target = cut;
        LogicalPlan withEval = filter.child()
            .transformUp(LogicalPlan.class, node -> node == target ? new Eval(node.source(), node, aliases) : node);
        return new Filter(filter.source(), withEval, Predicates.combineAnd(conjuncts));
    }

    /**
     * Replaces the hoistable calls in {@code expression} with the attributes of aliases, which are added to {@code calls}.
     * A call in a lazy argument of a {@code CASE} or a {@code COALESCE} stays, as the alias would evaluate it for every row.
     */
    static Expression extractCalls(Expression expression, Set<String> taken, Map<Expression, Alias> calls) {
        return extractCalls(expression, false, taken, calls);
    }

    private static Expression extractCalls(Expression expression, boolean lazy, Set<String> taken, Map<Expression, Alias> calls) {
        if (lazy == false && EvaluatedOnDataNodes.hoistable(expression)) {
            return calls.computeIfAbsent(expression, call -> new Alias(call.source(), freshName(taken), call)).toAttribute();
        }
        // only the first condition or argument is evaluated for every row
        boolean lazyArguments = expression instanceof Case || expression instanceof Coalesce;
        List<Expression> children = expression.children();
        List<Expression> rewritten = new ArrayList<>(children.size());
        boolean changed = false;
        for (int i = 0; i < children.size(); i++) {
            Expression child = extractCalls(children.get(i), lazy || (lazyArguments && i > 0), taken, calls);
            changed |= child != children.get(i);
            rewritten.add(child);
        }
        return changed ? expression.replaceChildren(rewritten) : expression;
    }

    private static String freshName(Set<String> taken) {
        int n = 0;
        while (taken.contains(PREFIX + n)) {
            n++;
        }
        taken.add(PREFIX + n);
        return PREFIX + n;
    }

    /** Restores the output of the query with a projection, as the rewrite adds columns. */
    static LogicalPlan keepOutput(LogicalPlan rewritten, LogicalPlan original) {
        var output = original.output();
        if (rewritten.output().stream().map(Attribute::id).toList().equals(output.stream().map(Attribute::id).toList())) {
            return rewritten;
        }
        return new Project(original.source(), rewritten, new ArrayList<>(output));
    }
}
