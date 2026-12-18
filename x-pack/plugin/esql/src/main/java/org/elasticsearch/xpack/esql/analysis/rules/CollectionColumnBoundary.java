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
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A nested collection column holds no value: it stands for the nested documents of a row, which {@code NESTED_EXPAND} and
 * {@code NESTED_ANY} read through it. Once they have, a plan that still reads a collection column as a value, in a {@code WHERE}, a
 * {@code STATS}, a function or a {@code FORK} branch, is rejected. Copying or moving it is not reading it, and the columns that are
 * left are not part of the result, nor of the rows {@code INTO} writes.
 * <p>
 * The children a collection column carries are read only while the plan is analyzed. This is the last rule that reads them, so it
 * leaves the plan without them, as it is written to other nodes.
 * <p>
 * An index's nested parent and a dataset's list of structs are such columns. A dataset's other lists and its maps have the unsupported
 * type, and stay in the result as unsupported columns.
 * <p>
 * This is transitional: once the column holds the nested objects of its row as its value, it is read and returned like any other
 * column, and only the stripping of the children is left. Which collections it covers is decided by their type, see
 * {@link #isCollectionColumn}, and not by their source.
 */
public final class CollectionColumnBoundary extends Rule<LogicalPlan, LogicalPlan> {
    private static final String NOT_A_VALUE = "[{}] is a nested collection [{}]; read it with NESTED_EXPAND or NESTED_ANY";
    private static final String ALREADY_EXPANDED = "[{}] is a nested collection [{}] that NESTED_EXPAND already expanded; "
        + "read its fields, such as [{}.<field>]";

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        if (plan.resolved() == false) {
            return plan;
        }
        if (readsACollection(plan) == false) {
            return plan;
        }
        Map<NameId, String> paths = new HashMap<>();
        Set<NameId> collections = collectionColumns(plan, paths);
        checkNoCollectionReads(plan, paths, collections);
        LogicalPlan written = plan.transformDown(Into.class, into -> {
            LogicalPlan rows = withoutCollections(into.child(), collections);
            return rows == into.child() ? into : into.replaceChild(rows);
        });
        return withoutCarriedChildren(withoutCollections(written, collections));
    }

    /** Whether {@code plan} reads a source that has a collection column, whichever source it is. */
    public static boolean readsACollection(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof LeafPlan && p.output().stream().anyMatch(CollectionColumnBoundary::isCollectionColumn));
    }

    /**
     * Whether the expression is a collection column that no result can hold, see {@link Attribute#isCollection}: the mapped parent, a
     * copy of it, or a column of a merge of such columns. A collection of a type a result can hold, such as the unsupported column of
     * a dataset's list of structs or of a parent where a node does not know the nested type yet, is an unsupported column like any
     * other, which is returned as null and read as no value.
     */
    public static boolean isCollectionColumn(Expression expression) {
        return expression instanceof Attribute attribute
            && attribute.isCollection()
            && DataType.isRepresentableInOutput(attribute.dataType()) == false;
    }

    /**
     * Whether the expression is the column of the parent of a nested object as the index maps it, and not a copy of it. Where a node
     * does not know the nested type yet, field discovery gives the parent as an unsupported field of the original type nested, which
     * is the same column for the commands that read the collection.
     */
    public static boolean isMappedParent(Expression expression) {
        return expression instanceof FieldAttribute field && field.isCollection();
    }

    /**
     * {@code plan} with the collection columns as plain columns: the mapped parents without the fields of their nested objects, and
     * their copies as plain references, which an {@code EVAL} or a {@code RENAME} of a plain parent gives too.
     */
    private static LogicalPlan withoutCarriedChildren(LogicalPlan plan) {
        return plan.transformUp(
            LogicalPlan.class,
            p -> p.transformExpressionsOnly(Attribute.class, CollectionColumnBoundary::withoutChildren)
        );
    }

    private static Attribute withoutChildren(Attribute attribute) {
        if (attribute instanceof FieldAttribute field && field.field() instanceof NestedEsField nested) {
            return field.withField(
                new EsField(
                    nested.getName(),
                    nested.getDataType(),
                    nested.getProperties(),
                    nested.isAggregatable(),
                    nested.isAlias(),
                    nested.getTimeSeriesFieldType(),
                    nested.isPassthrough(),
                    nested.isStaticallySingleValued()
                )
            );
        }
        if (attribute instanceof IndexNestedAttribute copy) {
            return new ReferenceAttribute(
                copy.source(),
                copy.qualifier(),
                copy.name(),
                copy.dataType(),
                copy.nullable(),
                copy.id(),
                copy.synthetic()
            );
        }
        return attribute;
    }

    /**
     * The ids of the collection columns of {@code plan}, with the path of the nested object of each that is the mapped parent or a copy
     * of it in {@code paths}. A column of a merge that a branch has as a collection column is one too: it has no path of its own, as
     * each branch fills it with its own collection. Where another branch has a value of that name, the merge has a type conflict,
     * which the merge reports, and the column is no collection column.
     */
    private static Set<NameId> collectionColumns(LogicalPlan plan, Map<NameId, String> paths) {
        Set<NameId> ids = new HashSet<>();
        plan.forEachUp(p -> {
            List<Attribute> columns = new ArrayList<>(p.output());
            // An alias that a later one of the same EVAL shadows is no output column, but the later ones may read it
            if (p instanceof Eval eval) {
                eval.fields().forEach(field -> columns.add(field.toAttribute()));
            }
            for (Attribute column : columns) {
                if (isCollectionColumn(column)) {
                    ids.add(column.id());
                    NestedAttribute<?> nested = NestedAttribute.of(column);
                    if (nested != null) {
                        paths.put(column.id(), nested.fieldPath());
                    }
                }
            }
            if (p instanceof MergePlan merge && merge.resolved()) {
                Set<String> inBranches = new HashSet<>();
                Set<String> valuesInBranches = new HashSet<>();
                for (LogicalPlan branch : merge.children()) {
                    for (Attribute column : branch.output()) {
                        (ids.contains(column.id()) ? inBranches : valuesInBranches).add(column.name());
                    }
                }
                for (Attribute column : merge.output()) {
                    if (inBranches.contains(column.name()) && valuesInBranches.contains(column.name()) == false) {
                        ids.add(column.id());
                    }
                }
            }
        });
        return ids;
    }

    /**
     * The names of the collection columns {@code expand} expanded: each expanded column is named by the collection column followed by
     * the field's path in the nested object, which may hold dots. Columns that are not named that way, such as the generated columns of
     * a type conversion, name no collection column.
     */
    private static Set<String> expandedColumns(AbstractNestedExpand expand) {
        Set<String> columns = new HashSet<>();
        for (int i = 0; i < expand.expanded().size(); i++) {
            String name = expand.expanded().get(i).name();
            String field = "." + expand.paths().get(i);
            if (name.endsWith(field)) {
                columns.add(name.substring(0, name.length() - field.length()));
            }
        }
        return columns;
    }

    /** The rows of {@code plan} without the collection columns: those of the result, and those {@code INTO} writes. */
    private static LogicalPlan withoutCollections(LogicalPlan plan, Set<NameId> collections) {
        List<Attribute> visible = plan.output().stream().filter(column -> collections.contains(column.id()) == false).toList();
        return visible.size() == plan.output().size() ? plan : new Project(plan.source(), plan, visible);
    }

    /**
     * Rejects a read of a collection column as a value anywhere in {@code plan}, and gives the names of the collection columns that a
     * {@code NESTED_EXPAND} in {@code plan} expanded. Only an expansion below a read, and not one after it or in another branch, makes
     * that read one of an expanded collection.
     */
    private static Set<String> checkNoCollectionReads(LogicalPlan plan, Map<NameId, String> paths, Set<NameId> collections) {
        Set<String> expanded = new HashSet<>();
        for (LogicalPlan child : plan.children()) {
            expanded.addAll(checkNoCollectionReads(child, paths, collections));
        }
        checkNoCollectionRead(plan, paths, collections, expanded);
        if (plan instanceof AbstractNestedExpand expand) {
            expanded.addAll(expandedColumns(expand));
        }
        return expanded;
    }

    private static void checkNoCollectionRead(LogicalPlan plan, Map<NameId, String> paths, Set<NameId> collections, Set<String> expanded) {
        if (plan instanceof LeafPlan || plan instanceof MergePlan || plan instanceof Project || plan instanceof AbstractNestedExpand) {
            return;
        }
        if (plan instanceof Eval eval) {
            eval.fields().forEach(field -> {
                if (field.child() instanceof Attribute == false) {
                    field.child()
                        .forEachDown(Attribute.class, attribute -> failIfCollectionColumn(attribute, paths, collections, expanded));
                }
            });
            return;
        }
        plan.forEachExpression(Attribute.class, attribute -> failIfCollectionColumn(attribute, paths, collections, expanded));
    }

    private static void failIfCollectionColumn(
        Attribute attribute,
        Map<NameId, String> paths,
        Set<NameId> collections,
        Set<String> expanded
    ) {
        if (collections.contains(attribute.id())) {
            String column = attribute.name();
            String path = paths.getOrDefault(attribute.id(), column);
            Failure failure = expanded.contains(column)
                ? Failure.fail(attribute, ALREADY_EXPANDED, column, path, column)
                : Failure.fail(attribute, NOT_A_VALUE, column, path);
            throw new VerificationException(List.of(failure));
        }
    }
}
