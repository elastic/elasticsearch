/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;

import java.util.List;

/**
 * Questions the commands that read a row's nested children, {@code NESTED_EXPAND} and {@code NESTED_ANY}, ask about the plan below
 * them. Those children are an index's nested documents or the elements of a dataset's list of structures, and they belong to a row
 * of the source the query reads, so each question is about which source that is and whether the rows of the plan still are its.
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
     * The aggregate that turned the source's rows into groups, which have no nested children, or {@code null} when the rows
     * of the plan are still those of the index or dataset.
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
     * The dataset whose rows the rows of {@code input} still are, or {@code null}. A union's or a fork's rows are no one source's,
     * and a join's are those of its left side.
     */
    @Nullable
    public static ExternalRelation datasetBelow(LogicalPlan input) {
        LogicalPlan plan = input;
        while (true) {
            if (plan instanceof ExternalRelation dataset) {
                return dataset;
            }
            if (plan instanceof Join join) {
                plan = join.left();
            } else if (plan instanceof UnaryPlan unary) {
                plan = unary.child();
            } else {
                return null;
            }
        }
    }

    /**
     * Fails a plan that expands a dataset's list of structures, which analysis binds and nothing can run yet. It runs right after
     * analysis: later, optimization may have dropped the command, and a subquery may have run already.
     */
    public static void rejectOverDatasets(LogicalPlan plan) {
        plan.forEachDown(NestedExpand.class, expand -> {
            if (expand.bound() && readsDatasetList(expand)) {
                throw new VerificationException(List.of(Failure.fail(expand, "NESTED_EXPAND is not yet supported over datasets")));
            }
        });
    }

    private static boolean readsDatasetList(NestedExpand expand) {
        ExternalRelation dataset = datasetBelow(expand.child());
        return dataset != null && dataset.metadata().nestedColumns().get(expand.path()) != null;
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
