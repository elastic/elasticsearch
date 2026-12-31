/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.expression.function.blockloader.EvaluatedOnDataNodes;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Moves the {@code EVAL}s after a {@code TopN} or a {@code LIMIT} below the global cut, to the data nodes. It does so when one
 * of them holds a hoistable call, see {@link EvaluatedOnDataNodes#hoistable}. Only the results cross the exchange.
 * A {@code WHERE} in between stays above the cut.
 * <pre>{@code
 * Eval[s = V_COSINE(vec, [..]) + k]          TopN[key, 60]
 * \_Eval[k = key * 2]                        \_Eval[s = V_COSINE(vec, [..]) + k]
 *   \_TopN[key, 60]                  =>        \_Eval[k = key * 2]
 *     \_EsRelation                                \_TopN[key, 60, local]
 *                                                   \_EsRelation
 * }</pre>
 * Each node evaluates its own cut, which holds its share of the global one, so the results do not change. The node reduce driver
 * runs the {@code EVAL}s above its {@code TopN}, see {@code LateMaterializationPlanner}. Otherwise the data drivers run them.
 * <p>
 * A {@code WHERE} with a search adds to {@code _score} only once it has filtered, so a run that holds one stays where it is.
 */
public final class HoistOnDataNodes extends ParameterizedRule<LogicalPlan, LogicalPlan, LogicalOptimizerContext> {

    @Override
    public LogicalPlan apply(LogicalPlan plan, LogicalOptimizerContext context) {
        if (context.configuration().pragmas().evaluateOnDataNodes() == false) {
            return plan;
        }
        return plan.transformDown(Eval.class, HoistOnDataNodes::hoist);
    }

    private static LogicalPlan hoist(Eval top) {
        List<Eval> evals = new ArrayList<>();
        List<Filter> filters = new ArrayList<>();
        LogicalPlan cut = top;
        while (cut instanceof Eval || cut instanceof Filter) {
            switch (cut) {
                case Eval eval -> evals.add(eval);
                case Filter filter -> filters.add(filter);
                default -> throw new IllegalStateException("unexpected node [" + cut.nodeName() + "]");
            }
            cut = cut.children().getFirst();
        }
        if (isGlobalCut(cut) == false
            || hasHoistableCall(evals) == false
            || hidesAColumn(evals, cut)
            || filters.stream().anyMatch(filter -> FullTextFunction.containsScoringSearch(filter.condition()))) {
            return top;
        }
        LogicalPlan plan = localCut(cut);
        for (int i = evals.size() - 1; i >= 0; i--) {
            plan = evals.get(i).replaceChild(plan);
        }
        plan = cut.replaceChildrenSameSize(List.of(plan));
        for (int i = filters.size() - 1; i >= 0; i--) {
            plan = filters.get(i).replaceChild(plan);
        }
        return plan;
    }

    private static boolean isGlobalCut(LogicalPlan plan) {
        return switch (plan) {
            case TopN topN -> topN.local() == false;
            case Limit limit -> limit.local() == false;
            default -> false;
        };
    }

    private static LogicalPlan localCut(LogicalPlan cut) {
        return switch (cut) {
            case TopN topN -> topN.withLocal(true);
            case Limit limit -> new Limit(limit.source(), limit.limit(), limit.child(), limit.duplicated(), true);
            default -> throw new IllegalStateException("unexpected cut [" + cut.nodeName() + "]");
        };
    }

    private static boolean hasHoistableCall(List<Eval> evals) {
        return evals.stream().anyMatch(eval -> eval.fields().stream().anyMatch(alias -> alias.anyMatch(EvaluatedOnDataNodes::hoistable)));
    }

    /** An alias named like a column of the cut, or of another alias, would hide that column from the commands above. */
    private static boolean hidesAColumn(List<Eval> evals, LogicalPlan cut) {
        Set<String> names = new HashSet<>();
        cut.output().forEach(attribute -> names.add(attribute.name()));
        for (Eval eval : evals) {
            for (Alias alias : eval.fields()) {
                if (names.add(alias.name()) == false) {
                    return true;
                }
            }
        }
        return false;
    }
}
