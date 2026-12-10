/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;

import java.util.ArrayList;
import java.util.List;

/**
 * Reads the parent columns used above a {@code NESTED_EXPAND} before the expansion, once per parent document, and lets the
 * expansion repeat them on each child row. Read above it, a column is read once per child row from the same parent document, so a
 * runtime field runs its script for each child, and a script that is not deterministic gives the children different values.
 */
public final class ReadParentFieldsBeforeNestedExpand extends PhysicalOptimizerRules.OptimizerRule<FieldExtractExec> {
    @Override
    protected PhysicalPlan rule(FieldExtractExec extract) {
        NestedExpandExec expand = expansionBelow(extract.child());
        if (expand == null) {
            return extract;
        }
        AttributeSet children = AttributeSet.of(expand.expanded());
        List<Attribute> parent = new ArrayList<>();
        List<Attribute> rest = new ArrayList<>();
        for (Attribute attribute : extract.attributesToExtract()) {
            (children.contains(attribute) ? rest : parent).add(attribute);
        }
        if (parent.isEmpty()) {
            return extract;
        }
        FieldExtractExec readParent = ((FieldExtractExec) extract.replaceChild(expand.child())).withAttributesToExtract(parent);
        PhysicalPlan below = replaceExpansion(extract.child(), expand, expand.replaceChild(readParent));
        if (below.outputSet().containsAll(parent) == false) {
            // A node between the read and the expansion does not pass the parent columns on
            return extract;
        }
        return rest.isEmpty() ? below : ((FieldExtractExec) extract.replaceChild(below)).withAttributesToExtract(rest);
    }

    /**
     * The expansion that the nodes of {@code plan} lead down to, each with one input, or {@code null} if there is none. A read above
     * a {@code TopNExec} stays there: it reads only the rows that survive the sort and limit, and moving it below the expansion would
     * read every parent the expansion sees.
     */
    private static NestedExpandExec expansionBelow(PhysicalPlan plan) {
        while (plan instanceof UnaryExec unary) {
            if (unary instanceof NestedExpandExec expand) {
                return expand;
            }
            if (unary instanceof TopNExec) {
                return null;
            }
            plan = unary.child();
        }
        return null;
    }

    private static PhysicalPlan replaceExpansion(PhysicalPlan plan, NestedExpandExec expand, PhysicalPlan replacement) {
        if (plan == expand) {
            return replacement;
        }
        UnaryExec unary = (UnaryExec) plan;
        return unary.replaceChild(replaceExpansion(unary.child(), expand, replacement));
    }
}
