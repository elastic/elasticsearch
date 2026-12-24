/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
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
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Moves the {@code EVAL}s after a {@code TopN} or a {@code LIMIT} to the data nodes, below the global cut. It does so when one
 * of them holds a hoistable call, see {@link EvaluatedOnDataNodes#hoistable}. Only the results cross the exchange.
 * A {@code WHERE} in between stays above the cut.
 * <pre>{@code
 * Eval[s = V_COSINE(vec, [..]) + k]          TopN[key, 60]
 * \_Eval[k = key * 2]                        \_Eval[s = V_COSINE(vec, [..]) + k]
 *   \_TopN[key, 60]                  =>        \_Eval[k = key * 2]
 *     \_EsRelation                                \_TopN[key, 60, local]
 *                                                   \_EsRelation
 * }</pre>
 * Each node evaluates its local cut, which holds its share of the global one, so the results do not change.
 * <p>
 * An {@code EVAL} that reads {@code _score} after a {@code WHERE} with a search stays above the cut, as the search adds to the score
 * only once it has filtered. Its hoistable calls move alone.
 */
public final class HoistOnDataNodes extends ParameterizedRule<LogicalPlan, LogicalPlan, LogicalOptimizerContext> {

    @Override
    public LogicalPlan apply(LogicalPlan plan, LogicalOptimizerContext context) {
        if (context.configuration().pragmas().evaluateOnDataNodes() == false) {
            return plan;
        }
        Set<String> taken = ExtractOnDataNodes.names(plan);
        LogicalPlan rewritten = plan.transformDown(Eval.class, eval -> hoist(eval, taken));
        return ExtractOnDataNodes.keepOutput(rewritten, plan);
    }

    private static LogicalPlan hoist(Eval top, Set<String> taken) {
        List<LogicalPlan> commands = new ArrayList<>();
        LogicalPlan cut = top;
        while (cut instanceof Eval || cut instanceof Filter) {
            commands.add(cut);
            cut = cut.children().getFirst();
        }
        if (isGlobalCut(cut) == false) {
            return top;
        }
        Set<Eval> staying = readingTheScoreAfterASearch(commands);
        // all or nothing: the evals move together, and only when one of them holds a hoistable call
        List<Eval> moving = commands.stream().filter(c -> c instanceof Eval e && staying.contains(e) == false).map(c -> (Eval) c).toList();
        if (hasHoistableCall(moving) == false) {
            moving = List.of();
        }
        if (hidesAColumn(moving, cut)) {
            return top;
        }
        // an eval that stays still gives its hoistable calls to the data nodes
        Map<Expression, Alias> calls = new LinkedHashMap<>();
        List<LogicalPlan> above = new ArrayList<>();
        for (LogicalPlan command : commands) {
            if (command instanceof Eval eval) {
                if (staying.contains(eval)) {
                    above.add(withCallsExtracted(eval, taken, calls));
                } else if (moving.contains(eval) == false) {
                    above.add(eval);
                }
            } else {
                above.add(command);
            }
        }
        if (moving.isEmpty() && calls.isEmpty()) {
            return top;
        }
        LogicalPlan plan = localCut(cut);
        if (calls.isEmpty() == false) {
            plan = new Eval(cut.source(), plan, new ArrayList<>(calls.values()));
        }
        for (int i = moving.size() - 1; i >= 0; i--) {
            plan = moving.get(i).replaceChild(plan);
        }
        plan = cut.replaceChildrenSameSize(List.of(plan));
        for (int i = above.size() - 1; i >= 0; i--) {
            plan = above.get(i).replaceChildrenSameSize(List.of(plan));
        }
        return plan;
    }

    /** The evals that read {@code _score} after a {@code WHERE} with a search, or read a column of such an eval. */
    private static Set<Eval> readingTheScoreAfterASearch(List<LogicalPlan> commands) {
        Set<Eval> staying = Collections.newSetFromMap(new IdentityHashMap<>());
        Set<NameId> stayingColumns = new HashSet<>();
        boolean search = false;
        for (int i = commands.size() - 1; i >= 0; i--) {
            switch (commands.get(i)) {
                case Filter filter -> search |= FullTextFunction.containsScoringSearch(filter.condition());
                case Eval eval -> {
                    boolean reads = eval.fields()
                        .stream()
                        .anyMatch(
                            alias -> alias.anyMatch(MetadataAttribute::isScoreAttribute)
                                || alias.references().stream().anyMatch(reference -> stayingColumns.contains(reference.id()))
                        );
                    if (search && reads) {
                        staying.add(eval);
                        eval.fields().forEach(alias -> stayingColumns.add(alias.id()));
                    }
                }
                default -> throw new IllegalStateException("unexpected node [" + commands.get(i).nodeName() + "]");
            }
        }
        return staying;
    }

    private static Eval withCallsExtracted(Eval eval, Set<String> taken, Map<Expression, Alias> calls) {
        List<Alias> fields = eval.fields()
            .stream()
            .map(alias -> alias.replaceChild(ExtractOnDataNodes.extractCalls(alias.child(), taken, calls)))
            .toList();
        return new Eval(eval.source(), eval.child(), fields);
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
