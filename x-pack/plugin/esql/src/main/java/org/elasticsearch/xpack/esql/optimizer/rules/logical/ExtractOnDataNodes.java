/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.expression.function.blockloader.EvaluatedOnDataNodes;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Computes the condition of a {@code WHERE} in an {@code EVAL} above the cut when it holds a hoistable call.
 * {@link HoistOnDataNodes} then moves that {@code EVAL}.
 * <pre>{@code
 * Filter[V_COSINE(vec, [..]) > 0.5]            Filter[$$1]
 * \_TopN[k, 20]                      =>        \_Eval[$$1 = V_COSINE(vec, [..]) > 0.5]
 *                                                \_TopN[k, 20]
 * }</pre>
 * A condition that reads a column computed after the cut, or holds a search that adds to {@code _score}, stays where it is.
 */
public final class ExtractOnDataNodes extends ParameterizedRule<LogicalPlan, LogicalPlan, LogicalOptimizerContext> {
    private static final String PREFIX = "$$on_data_nodes$";

    @Override
    public LogicalPlan apply(LogicalPlan plan, LogicalOptimizerContext context) {
        if (context.configuration().pragmas().evaluateOnDataNodes() == false) {
            return plan;
        }
        Set<String> taken = new HashSet<>();
        plan.forEachDown(node -> node.output().forEach(attribute -> taken.add(attribute.name())));
        LogicalPlan rewritten = plan.transformDown(Filter.class, filter -> extract(filter, taken));
        return keepOutput(rewritten, plan);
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
        if (global == false
            || filter.condition().anyMatch(EvaluatedOnDataNodes::hoistable) == false
            || cut.outputSet().containsAll(filter.condition().references()) == false
            || FullTextFunction.containsScoringSearch(filter.condition())) {
            return filter;
        }
        int n = 0;
        while (taken.contains(PREFIX + n)) {
            n++;
        }
        taken.add(PREFIX + n);
        Alias alias = new Alias(filter.source(), PREFIX + n, filter.condition());
        LogicalPlan target = cut;
        LogicalPlan withEval = filter.child()
            .transformUp(LogicalPlan.class, node -> node == target ? new Eval(node.source(), node, List.of(alias)) : node);
        return new Filter(filter.source(), withEval, alias.toAttribute());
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
