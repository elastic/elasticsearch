/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;

import java.util.ArrayList;
import java.util.List;

/**
 * Reads a runtime field named under the nested path of a {@code NESTED_EXPAND}, such as {@code items.calc} for
 * {@code NESTED_EXPAND items}, before the expansion, once per parent document, and lets the expansion repeat it on each child row.
 * Read above it, a runtime field runs its script for each child row of the same parent, so a script that is not deterministic gives
 * the children of one parent different values. Other parent columns, including runtime fields outside the nested path, stay where
 * they are read.
 */
public final class ReadParentFieldsBeforeNestedExpand extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    FieldExtractExec,
    LocalPhysicalOptimizerContext> {
    @Override
    protected PhysicalPlan rule(FieldExtractExec extract, LocalPhysicalOptimizerContext context) {
        NestedExpandExec expand = expansionBelow(extract.child());
        if (expand == null) {
            return extract;
        }
        AttributeSet children = AttributeSet.of(expand.expanded());
        List<Attribute> parent = new ArrayList<>();
        List<Attribute> rest = new ArrayList<>();
        for (Attribute attribute : extract.attributesToExtract()) {
            boolean runtimeFieldOfTheParent = children.contains(attribute) == false
                && attribute instanceof FieldAttribute field
                && isNamedUnderNestedPath(expand.path(), field.fieldName().string())
                && context.searchStats().isRuntimeField(field.fieldName());
            (runtimeFieldOfTheParent ? parent : rest).add(attribute);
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
     * Whether {@code fieldName} is named under {@code nestedPath}, such as {@code items.calc} under {@code items}. Only a runtime
     * field named this way is read before the expansion.
     */
    public static boolean isNamedUnderNestedPath(String nestedPath, String fieldName) {
        return fieldName.startsWith(nestedPath + ".");
    }

    /** The expansion that the nodes of {@code plan} lead down to, each with one input, or {@code null} if there is none. */
    private static NestedExpandExec expansionBelow(PhysicalPlan plan) {
        while (plan instanceof UnaryExec unary) {
            if (unary instanceof NestedExpandExec expand) {
                return expand;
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
