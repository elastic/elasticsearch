/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Removes the nested collection columns once {@code NESTED_EXPAND} and {@code NESTED_ANY} have resolved their names through them.
 * A collection column is not a value, so a plan that still reads one after that, such as a {@code WHERE}, a {@code STATS} or a
 * {@code FORK} branch, is rejected.
 */
public final class RemoveNestedReferences extends Rule<LogicalPlan, LogicalPlan> {
    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        Map<NameId, String> aliases = NestedReference.references(plan);
        if (aliases.isEmpty()) {
            return plan;
        }
        Map<NameId, String> references = withMergeColumns(plan, aliases);
        Predicate<Expression> reference = e -> e instanceof NamedExpression named && references.containsKey(named.id());
        LogicalPlan cleaned = plan.transformUp(p -> remove(p, reference));
        cleaned.forEachDown(p -> {
            p.forEachExpression(Attribute.class, a -> checkNotAReference(a, references));
            if (p.resolved()) {
                p.output().forEach(a -> checkNotAReference(a, references));
            }
        });
        return cleaned;
    }

    /**
     * A merge gives each column of its branches an attribute of its own, so a collection column that a branch made is a different
     * attribute in the merge's output. This adds those attributes to {@code references}.
     */
    private static Map<NameId, String> withMergeColumns(LogicalPlan plan, Map<NameId, String> references) {
        Map<NameId, String> all = new HashMap<>(references);
        plan.forEachUp(MergePlan.class, merge -> {
            if (merge.resolved() == false) {
                return;
            }
            for (Attribute column : merge.output()) {
                for (LogicalPlan branch : merge.children()) {
                    for (Attribute branchColumn : branch.output()) {
                        String path = all.get(branchColumn.id());
                        if (path != null && branchColumn.name().equals(column.name())) {
                            all.put(column.id(), path);
                        }
                    }
                }
            }
        });
        return all;
    }

    private static LogicalPlan remove(LogicalPlan plan, Predicate<Expression> reference) {
        if (plan instanceof MergePlan merge) {
            List<Attribute> columns = merge.output().stream().filter(column -> reference.test(column) == false).toList();
            return columns.size() == merge.output().size() ? merge : merge.replaceSubPlansAndOutput(merge.children(), columns);
        }
        if (plan instanceof Project project) {
            List<? extends NamedExpression> projections = project.projections().stream().filter(p -> reference.test(p) == false).toList();
            return projections.size() == project.projections().size() ? project : project.withProjections(projections);
        }
        if (plan instanceof Eval eval) {
            var fields = eval.fields().stream().filter(f -> reference.test(f) == false).toList();
            if (fields.size() != eval.fields().size()) {
                return fields.isEmpty() ? eval.child() : new Eval(eval.source(), eval.child(), fields);
            }
        }
        return plan;
    }

    private static void checkNotAReference(Attribute attribute, Map<NameId, String> references) {
        String path = references.get(attribute.id());
        if (path != null) {
            throw new VerificationException(
                List.of(
                    Failure.fail(
                        attribute,
                        "[" + attribute.name() + "] is a nested collection [" + path + "]; read it with NESTED_EXPAND or NESTED_ANY"
                    )
                )
            );
        }
    }
}
