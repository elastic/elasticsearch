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
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A nested collection column holds no value: it stands for the nested documents of a row, which {@code NESTED_EXPAND} and
 * {@code NESTED_ANY} read through it. Once they have, a plan that still reads a collection column as a value, in a {@code WHERE}, a
 * {@code STATS}, a function or a {@code FORK} branch, is rejected. Copying, moving or returning it is not reading it: the result
 * shows it as an unsupported column of nulls, see {@link Attribute#isAlwaysNull}.
 * <p>
 * The children a collection column carries are read only while the plan is analyzed. This is the last rule that reads them, so it
 * leaves the plan without them, as it is written to other nodes.
 * <p>
 * An index's nested parent and a dataset's list of structs are such columns. A dataset's other lists and its maps have the unsupported
 * type, and are unsupported columns like any other.
 * <p>
 * This is transitional: once the column holds the nested objects of its row as its value, it is read like any other column, and
 * only the stripping of the children is left. Which collections it covers is decided by their type, see {@link #isCollectionColumn},
 * and not by their source.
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
        checkNoCollectionReads(plan);
        return withoutCarriedChildren(plan);
    }

    /** Whether {@code plan} reads a source that has a collection column, whichever source it is. */
    public static boolean readsACollection(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof LeafPlan && p.output().stream().anyMatch(CollectionColumnBoundary::isCollectionColumn));
    }

    /**
     * Whether the expression is a collection column of the {@link DataType#NESTED nested} type, see {@link Attribute#isCollection}: the
     * mapped parent, a copy of it, or a column of a merge of such columns. A collection of another type, such as the unsupported column
     * of a dataset's list of structs or of a parent where a node does not know the nested type yet, is an unsupported column like any
     * other, which is read as no value.
     */
    public static boolean isCollectionColumn(Expression expression) {
        return expression instanceof Attribute attribute && attribute.isCollection() && attribute.dataType() == DataType.NESTED;
    }

    /**
     * Whether the expression is the column of the parent of a nested object as the index maps it, and not a copy of it. Where a node
     * does not know the nested type yet, field discovery gives the parent as an unsupported field of the original type nested, which
     * is the same column for the commands that read the collection. A column that is nested in some branches of a merge and something
     * else in others is a type conflict like any other, and no collection.
     */
    public static boolean isMappedParent(Expression expression) {
        return expression instanceof FieldAttribute field && field.isCollection();
    }

    /**
     * Whether {@code NESTED_EXPAND} and {@code NESTED_ANY} find a collection by this column: a collection column, or the mapped parent
     * of an index read without the nested type, such as a LOOKUP JOIN index, whose documents the commands then refuse to read.
     */
    public static boolean namesACollection(Expression expression) {
        return isCollectionColumn(expression) || isMappedParent(expression);
    }

    /**
     * The column of {@code output} called {@code name}, or {@code null}. A later column of the name replaces an earlier one, and the
     * private nested schema is no column.
     */
    @Nullable
    public static Attribute column(List<Attribute> output, String name) {
        Attribute column = null;
        for (Attribute attribute : output) {
            if (attribute.synthetic() == false && attribute.name().equals(name)) {
                column = attribute;
            }
        }
        return column;
    }

    /**
     * The private nested schema of a collection that an index of {@code plan} maps under {@code name}, or {@code null}. A name binds
     * to a collection through its column only. This only says why a name that is no collection column here cannot be read.
     */
    @Nullable
    public static NestedScopeField mappedCollection(LogicalPlan plan, String name) {
        NestedScopeField[] found = new NestedScopeField[1];
        plan.forEachDown(EsRelation.class, relation -> {
            for (Attribute attribute : relation.output()) {
                if (found[0] == null
                    && attribute instanceof FieldAttribute field
                    && field.field() instanceof NestedScopeField scope
                    && field.name().equals(NestedScopeField.PREFIX + name)) {
                    found[0] = scope;
                }
            }
        });
        return found[0] != null && found[0].kind() == NestedScopeField.Kind.COLLECTION ? found[0] : null;
    }

    /**
     * Whether {@code plan} reads an index that maps a nested collection, also where a node does not know the nested type and the
     * collection has no column.
     */
    public static boolean mapsACollection(LogicalPlan plan) {
        return plan.anyMatch(
            p -> p instanceof EsRelation relation
                && relation.output()
                    .stream()
                    .anyMatch(
                        attribute -> attribute instanceof FieldAttribute field
                            && field.field() instanceof NestedScopeField scope
                            && scope.kind() == NestedScopeField.Kind.COLLECTION
                    )
        );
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

    /**
     * Rejects a read of a collection column as a value anywhere in {@code plan}, and gives the names of the collection columns that a
     * {@code NESTED_EXPAND} in {@code plan} expanded. Only an expansion below a read, and not one after it, in another branch or on
     * the right side of a join, whose rows are not those of the read, makes that read one of an expanded collection.
     */
    private static Set<String> checkNoCollectionReads(LogicalPlan plan) {
        Set<String> expanded = new HashSet<>();
        LogicalPlan rows = plan instanceof Join join ? join.left() : null;
        for (LogicalPlan child : plan.children()) {
            Set<String> expandedInChild = checkNoCollectionReads(child);
            if (rows == null || child == rows) {
                expanded.addAll(expandedInChild);
            }
        }
        checkNoCollectionRead(plan, expanded);
        if (plan instanceof AbstractNestedExpand expand) {
            expanded.addAll(expandedColumns(expand));
        }
        return expanded;
    }

    private static void checkNoCollectionRead(LogicalPlan plan, Set<String> expanded) {
        if (plan instanceof LeafPlan || plan instanceof MergePlan || plan instanceof Project || plan instanceof AbstractNestedExpand) {
            return;
        }
        if (plan instanceof Eval eval) {
            eval.fields().forEach(field -> {
                if (field.child() instanceof Attribute == false) {
                    field.child().forEachDown(Attribute.class, attribute -> failIfCollectionColumn(attribute, expanded));
                }
            });
            return;
        }
        plan.forEachExpression(Attribute.class, attribute -> failIfCollectionColumn(attribute, expanded));
    }

    /**
     * Rejects {@code attribute} if it is a collection column. The message names the nested object it is the parent or a copy of; a
     * column of a merge has none of its own, as each branch fills it with its own collection, so it is named by itself.
     */
    private static void failIfCollectionColumn(Attribute attribute, Set<String> expanded) {
        if (isCollectionColumn(attribute)) {
            String column = attribute.name();
            NestedAttribute<?> nested = NestedAttribute.of(attribute);
            String path = nested != null ? nested.fieldPath() : column;
            Failure failure = expanded.contains(column)
                ? Failure.fail(attribute, ALREADY_EXPANDED, column, path, column)
                : Failure.fail(attribute, NOT_A_VALUE, column, path);
            throw new VerificationException(List.of(failure));
        }
    }
}
