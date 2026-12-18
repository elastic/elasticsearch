/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;

import java.util.List;
import java.util.function.Predicate;

/**
 * Questions the commands that read a nested object's child documents, {@code NESTED_EXPAND} and {@code NESTED_ANY}, ask about
 * the plan below them. Child documents belong to a row of the index the query reads, so each question is about whether the rows
 * of the plan still are those.
 */
public final class NestedRowChecks {
    private NestedRowChecks() {}

    /**
     * Whether {@code id} comes from the right side of a LOOKUP JOIN, whose documents are not the rows of the plan below the
     * command.
     */
    public static boolean fromLookupIndex(LogicalPlan plan, NameId id) {
        if (plan instanceof LookupJoin join) {
            if (containsAttribute(join.right(), id)) {
                return true;
            }
            return containsAttribute(join.left(), id) && fromLookupIndex(join.left(), id);
        }
        if (plan instanceof EsRelation) {
            return false;
        }
        for (LogicalPlan child : plan.children()) {
            if (containsAttribute(child, id)) {
                return fromLookupIndex(child, id);
            }
        }
        return false;
    }

    /**
     * The aggregate that turned the index's rows into groups, which have no child documents, or {@code null} when the rows
     * of the plan are still those of the index.
     */
    public static LogicalPlan aggregateBelow(LogicalPlan input) {
        LogicalPlan plan = input;
        while (plan instanceof EsRelation == false && plan.children().isEmpty() == false) {
            if (plan instanceof Aggregate) {
                return plan;
            }
            plan = plan instanceof Join join ? join.left() : plan.children().getFirst();
        }
        return null;
    }

    /**
     * Whether {@code plan} or a plan that made its rows matches {@code predicate}. The rows of a join are those of its left side: its
     * right side, such as an {@code IN} subquery or a lookup index, has rows of its own. Those of a merge are those of all its branches.
     */
    public static boolean anyMatchAlongRows(LogicalPlan plan, Predicate<LogicalPlan> predicate) {
        if (predicate.test(plan)) {
            return true;
        }
        List<LogicalPlan> inputs = plan instanceof Join join ? List.of(join.left()) : plan.children();
        return inputs.stream().anyMatch(input -> anyMatchAlongRows(input, predicate));
    }

    private static boolean containsAttribute(LogicalPlan plan, NameId id) {
        if (plan instanceof EsRelation relation) {
            for (Attribute attribute : relation.output()) {
                if (attribute.id().equals(id)) {
                    return true;
                }
            }
        }
        for (LogicalPlan child : plan.children()) {
            if (containsAttribute(child, id)) {
                return true;
            }
        }
        return false;
    }
}
