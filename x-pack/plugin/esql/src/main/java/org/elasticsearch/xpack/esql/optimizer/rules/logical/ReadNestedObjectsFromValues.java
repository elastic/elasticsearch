/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.analysis.rules.MergedNestedReads;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergedNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.ValueNestedExpand;

import java.util.ArrayList;
import java.util.List;

/**
 * Makes a {@code NESTED_EXPAND} that follows a {@code LIMIT} or a {@code SORT} and {@code LIMIT} read the objects of each row from
 * the value of its nested column, see {@link ValueNestedExpand}. Such a command runs on the coordinator, which has no child
 * documents, and so does the expansion after it. The expansion of a merge's column that {@link PushNestedReadsIntoMerges} could not
 * move into the branches is one, and so is one it moved into a branch that ends in its own {@code LIMIT}. An expansion that reads
 * its column's children by name needs the column to hold its value: a column that holds none, as on a cluster with a node that can't
 * read it, see {@link Attribute#isAlwaysNull}, keeps the expansion as it is, to be refused, as does one that converts a child to one
 * type from the types the indices map it as.
 * <p>
 * It runs before {@link PruneColumns}, which then keeps the column the expansion reads.
 */
public final class ReadNestedObjectsFromValues extends OptimizerRules.OptimizerRule<AbstractNestedExpand> {
    @Override
    protected LogicalPlan rule(AbstractNestedExpand expand) {
        if (expand instanceof NestedExpand == false && expand instanceof MergedNestedExpand == false) {
            return expand;
        }
        if (followsACoordinatorLimit(expand.child()) == false || convertsAChild(expand)) {
            return expand;
        }
        Attribute column = expand instanceof MergedNestedExpand merged ? merged.column() : column((NestedExpand) expand);
        if (column == null || column.isAlwaysNull()) {
            return expand;
        }
        return new ValueNestedExpand(expand.source(), expand.child(), column, expand.expanded(), expand.paths());
    }

    /** Whether a child column is converted to one type from the types the indices map it as, which a value doesn't know. */
    private static boolean convertsAChild(AbstractNestedExpand expand) {
        return expand.expanded()
            .stream()
            .anyMatch(child -> child instanceof FieldAttribute field && field.field() instanceof UnionTypeEsField);
    }

    /** Whether the first command below {@code input} that an expansion does not move past is a limit the coordinator applies. */
    private static boolean followsACoordinatorLimit(LogicalPlan input) {
        LogicalPlan plan = input;
        while (MergedNestedReads.movesPast(plan)) {
            plan = ((UnaryPlan) plan).child();
        }
        return (plan instanceof Limit limit && limit.local() == false) || plan instanceof TopN;
    }

    /**
     * The nested column of the child of {@code expand} that it expands, by the name its child columns are named under, or by its
     * path when it reads none. {@code null} when no one column is it.
     */
    @Nullable
    private static Attribute column(NestedExpand expand) {
        String name = expand.expanded().isEmpty() ? null : parentName(expand.expanded().getFirst(), expand.paths().getFirst());
        List<Attribute> candidates = new ArrayList<>();
        for (Attribute attribute : expand.child().output()) {
            if (attribute.dataType() != DataType.NESTED) {
                continue;
            }
            boolean matches = name != null
                ? attribute.name().equals(name)
                : NestedAttribute.of(attribute) instanceof IndexNestedAttribute nested && nested.fieldPath().equals(expand.path());
            if (matches) {
                candidates.add(attribute);
            }
        }
        return candidates.size() == 1 ? candidates.getFirst() : null;
    }

    /** The name of the collection a child column is named under: its name without the child's {@code path}. */
    @Nullable
    private static String parentName(Attribute child, String path) {
        String suffix = "." + path;
        return child.name().endsWith(suffix) ? child.name().substring(0, child.name().length() - suffix.length()) : null;
    }
}
