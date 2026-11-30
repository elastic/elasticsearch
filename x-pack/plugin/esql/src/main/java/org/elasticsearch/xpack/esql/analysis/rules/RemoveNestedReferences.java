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
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
        Map<NameId, DataType> ordinaryTypes = new HashMap<>();
        Map<NameId, String> references = withMergeColumns(plan, aliases, ordinaryTypes);
        Predicate<Expression> reference = e -> e instanceof NamedExpression named && references.containsKey(named.id());
        LogicalPlan removed = plan.transformUp(p -> remove(p, reference, ordinaryTypes));
        LogicalPlan cleaned = ordinaryTypes.isEmpty()
            ? removed
            : removed.transformExpressionsUp(
                Attribute.class,
                a -> ordinaryTypes.containsKey(a.id()) ? a.withDataType(ordinaryTypes.get(a.id())) : a
            );
        Set<String> expanded = new HashSet<>();
        cleaned.forEachDown(NestedExpand.class, expand -> expand.expanded().forEach(a -> {
            int dot = a.name().lastIndexOf('.');
            if (dot > 0) {
                expanded.add(a.name().substring(0, dot));
            }
        }));
        cleaned.forEachDown(p -> {
            p.forEachExpression(Attribute.class, a -> checkNotAReference(a, references, expanded));
            if (p.resolved()) {
                p.output().forEach(a -> checkNotAReference(a, references, expanded));
            }
        });
        return cleaned;
    }

    /**
     * A merge gives each column of its branches an attribute of its own, so a collection column that a branch made is a different
     * attribute in the merge's output. This adds those attributes to {@code references}, unless a branch has an ordinary column of
     * that name, which the merge's column then holds, with the data type of that branch's column put in {@code ordinaryTypes}.
     */
    private static Map<NameId, String> withMergeColumns(
        LogicalPlan plan,
        Map<NameId, String> references,
        Map<NameId, DataType> ordinaryTypes
    ) {
        Map<NameId, String> all = new HashMap<>(references);
        plan.forEachUp(MergePlan.class, merge -> {
            if (merge.resolved() == false) {
                return;
            }
            for (Attribute column : merge.output()) {
                String path = null;
                DataType ordinary = null;
                for (LogicalPlan branch : merge.children()) {
                    for (Attribute branchColumn : branch.output()) {
                        if (branchColumn.name().equals(column.name())) {
                            String branchPath = all.get(branchColumn.id());
                            if (branchPath == null) {
                                ordinary = ordinary == null ? branchColumn.dataType() : ordinary;
                            } else {
                                path = branchPath;
                            }
                        }
                    }
                }
                if (path != null && ordinary == null) {
                    all.put(column.id(), path);
                } else if (path != null) {
                    ordinaryTypes.put(column.id(), ordinary);
                }
            }
        });
        return all;
    }

    private static LogicalPlan remove(LogicalPlan plan, Predicate<Expression> reference, Map<NameId, DataType> ordinaryTypes) {
        if (plan instanceof MergePlan merge) {
            List<Attribute> columns = merge.output()
                .stream()
                .filter(column -> reference.test(column) == false)
                .map(column -> ordinaryTypes.containsKey(column.id()) ? column.withDataType(ordinaryTypes.get(column.id())) : column)
                .toList();
            return columns.equals(merge.output()) ? merge : merge.replaceSubPlansAndOutput(merge.children(), columns);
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

    private static void checkNotAReference(Attribute attribute, Map<NameId, String> references, Set<String> expanded) {
        String path = references.get(attribute.id());
        if (path != null) {
            String advice = expanded.contains(attribute.name())
                ? " that NESTED_EXPAND already expanded; read its fields, such as [" + attribute.name() + ".<field>]"
                : "; read it with NESTED_EXPAND or NESTED_ANY";
            throw new VerificationException(
                List.of(Failure.fail(attribute, "[" + attribute.name() + "] is a nested collection [" + path + "]" + advice))
            );
        }
    }
}
