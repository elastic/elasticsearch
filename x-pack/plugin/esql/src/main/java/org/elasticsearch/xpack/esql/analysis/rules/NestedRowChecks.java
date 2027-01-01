/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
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
     * The index collection that {@code column}, a column of {@code input}, is, if its nested documents are those of the rows of
     * {@code input}, or {@code null}. The column says everything about the collection, see {@link NestedEsField#children}. This only
     * asks where its rows come from: an index that {@code input} reads on its own rows. A merge's branches read their own nested
     * documents, and an expansion below already turned the collection into rows of its nested documents.
     */
    @Nullable
    public static IndexNestedAttribute collectionOfTheRows(LogicalPlan input, Attribute column) {
        return NestedAttribute.of(column) instanceof IndexNestedAttribute collection && mappedParent(input, collection) != null
            ? collection
            : null;
    }

    /** Whether {@code collection}, a collection of the rows of {@code input}, is a copy an EVAL or a RENAME made of the index's column. */
    public static boolean isACopy(LogicalPlan input, IndexNestedAttribute collection) {
        Attribute parent = mappedParent(input, collection);
        return parent != null && parent.id().equals(collection.id()) == false;
    }

    /**
     * The LOOKUP JOIN whose index {@code column} is a collection of: the mapped parent of one, also where it was read without the
     * nested type, or a copy of it. That index's documents are not the rows of {@code input}. {@code null} when {@code column} is not
     * a collection of a LOOKUP JOIN index.
     */
    @Nullable
    public static LookupJoin lookupOfTheCollection(LogicalPlan input, Attribute column) {
        Attribute parent = NestedAttribute.of(column) instanceof IndexNestedAttribute collection ? mappedParent(input, collection)
            : CollectionColumnBoundary.isMappedParent(column) ? column
            : null;
        return parent == null ? null : lookupOf(input, parent.id());
    }

    /** The error of {@code command} reading {@code name}, a collection of the index of {@code lookup}. */
    public static String lookupIndexRead(String command, String name, LookupJoin lookup) {
        return command
            + " cannot read ["
            + name
            + "] from a LOOKUP JOIN index; that index's documents are not the rows being read, so it cannot follow ["
            + lookup.sourceText()
            + "]";
    }

    /**
     * The column of the index that {@code collection} is the parent or a copy of, as the index gives it, or {@code null}. A copy keeps
     * the field of the parent, so it is found by that field, and the parent by its id.
     */
    @Nullable
    private static Attribute mappedParent(LogicalPlan plan, IndexNestedAttribute collection) {
        if (plan instanceof EsRelation relation) {
            for (Attribute attribute : relation.output()) {
                if (attribute.id().equals(collection.id())
                    || (attribute instanceof FieldAttribute mapped && mapped.field() == collection.field())) {
                    return attribute;
                }
            }
            return null;
        }
        if (plan instanceof MergePlan
            || (plan instanceof NestedExpand expand && expand.bound() && expand.path().equals(collection.fieldPath()))) {
            return null;
        }
        for (LogicalPlan child : IndependentSubqueryJoin.mainScopeChildren(plan)) {
            Attribute parent = mappedParent(child, collection);
            if (parent != null) {
                return parent;
            }
        }
        return null;
    }

    /**
     * Whether {@code id} comes from the right side of a LOOKUP JOIN, whose documents are not the rows of the plan below the
     * command.
     */
    public static boolean fromLookupIndex(LogicalPlan plan, NameId id) {
        return lookupOf(plan, id) != null;
    }

    @Nullable
    private static LookupJoin lookupOf(LogicalPlan plan, NameId id) {
        if (plan instanceof LookupJoin join) {
            if (containsAttribute(join.right(), id)) {
                return join;
            }
            return containsAttribute(join.left(), id) ? lookupOf(join.left(), id) : null;
        }
        if (plan instanceof EsRelation) {
            return null;
        }
        for (LogicalPlan child : plan.children()) {
            if (containsAttribute(child, id)) {
                return lookupOf(child, id);
            }
        }
        return null;
    }

    /**
     * The merge whose branches the rows of the plan come from, a {@code FORK} or a subquery, or {@code null} when they come from an
     * index without one. The merged rows have no child documents of their own: those of each branch's rows are in that branch.
     */
    @Nullable
    public static MergePlan mergeBelow(LogicalPlan input) {
        LogicalPlan plan = input;
        while (plan instanceof EsRelation == false && plan.children().isEmpty() == false) {
            if (plan instanceof MergePlan merge) {
                return merge;
            }
            plan = plan instanceof Join join ? join.left() : plan.children().getFirst();
        }
        return null;
    }

    /**
     * The aggregate that turned the index's rows into groups, which have no child documents, or {@code null} when the rows
     * of the plan are still those of the index, or of a merge, whose branches each have rows of their own.
     */
    public static LogicalPlan aggregateBelow(LogicalPlan input) {
        LogicalPlan plan = input;
        while (plan instanceof EsRelation == false && plan instanceof MergePlan == false && plan.children().isEmpty() == false) {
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
