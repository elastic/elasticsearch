/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * A nested collection column stands for the nested documents of a row, which {@code NESTED_EXPAND} and {@code NESTED_ANY} read
 * through it. Once they have, a plan that still reads a collection column as a value, in a {@code WHERE}, a {@code STATS}, a function
 * or a {@code FORK} branch, is rejected. Copying, moving or returning it is not reading it.
 * <p>
 * Where every node reads the value at {@link NestedEsField#ESQL_NESTED_CONTAINER}, the parent of an index's nested objects and its
 * copies hold the nested objects of their row, which the data node reads from the child documents: the result returns them, and
 * {@code DEDUP} compares them, as does the parent of a {@code LOOKUP JOIN} index, which the lookup node reads, and a column of a merge
 * whose branches hold the same nested object. The other collection columns hold no value yet: those of a merge whose branches hold
 * different ones, of a dataset, one an index's {@code NESTED_EXPAND} expanded, the rows {@code INTO} writes, and all of them on an
 * older cluster. The result shows them as unsupported
 * columns of nulls, see {@link Attribute#isAlwaysNull}.
 * <p>
 * The children a collection column carries are read while the plan is analyzed and, for the value, by the data node. This is the last
 * rule that reads them, so it leaves the plan with what the data node reads: the path and type of each child of a column that holds
 * its value, and no children otherwise. A column is left without its children, a copy as a plain reference, exactly where it holds
 * no value, which is how {@link Attribute#isAlwaysNull} tells them apart.
 * <p>
 * An index's nested parent and a dataset's list of structs are such columns. A dataset's other lists and its maps have the unsupported
 * type, and are unsupported columns like any other. Which collections it covers is decided by their type, see
 * {@link #isCollectionColumn}, and not by their source.
 */
public final class CollectionColumnBoundary extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
    private static final String NOT_A_VALUE = "[{}] is a nested collection [{}]; read it with NESTED_EXPAND or NESTED_ANY";
    private static final String ALREADY_EXPANDED = "[{}] is a nested collection [{}] that NESTED_EXPAND already expanded; "
        + "read its fields, such as [{}.<field>]";

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        if (plan.resolved() == false) {
            return plan;
        }
        if (readsACollection(plan) == false) {
            return plan;
        }
        checkNoCollectionReads(plan);
        Map<NameId, IndexNestedAttribute> values = context.minimumVersion().supports(NestedEsField.ESQL_NESTED_CONTAINER)
            ? valueColumns(plan)
            : Map.of();
        LogicalPlan carried = withoutCarriedChildren(plan, values);
        // DEDUP chose its keys while a collection column could not say yet whether it holds a value
        return carried.transformUp(Dedup.class, dedup -> new Dedup(dedup.source(), dedup.child()));
    }

    /**
     * The columns that hold the nested objects of their row, by id, each with the nested object it holds: the parent of an index's
     * nested objects as the index maps it, and its copies by {@code EVAL} or {@code RENAME}, also of a {@code LOOKUP JOIN} index, whose
     * lookup node reads it. The parent of a relation below {@code INTO}, which writes no collection, is not one. Above a
     * {@code NESTED_EXPAND} of an index's own rows the column it expanded stands for the current nested object, and has no value
     * either. One that reads a lookup document's objects from the column's value leaves it.
     * <p>
     * Each branch of a merge reads the value of its own rows, so a column of the merge holds one where every branch's column holds
     * the same nested object, or is filled with nulls. Which nested object a column would hold whose branches hold different ones
     * is not decided, so such a column holds none.
     */
    public static Map<NameId, IndexNestedAttribute> valueColumns(LogicalPlan plan) {
        Set<EsRelation> withoutValues = Collections.newSetFromMap(new IdentityHashMap<>());
        plan.forEachDown(Into.class, into -> into.forEachDown(EsRelation.class, withoutValues::add));
        Map<NameId, IndexNestedAttribute> values = new HashMap<>();
        Set<NameId> nullFills = new HashSet<>();
        plan.forEachUp(p -> {
            if (p instanceof AbstractNestedExpand expand && readsAValue(expand) == false) {
                Set<String> expanded = expandedColumns(expand);
                for (Attribute column : expand.child().output()) {
                    if (expanded.contains(column.name())) {
                        values.remove(column.id());
                    }
                }
            }
            if (p instanceof EsRelation relation && withoutValues.contains(relation) == false) {
                for (Attribute column : relation.output()) {
                    if (isMappedParent(column)
                        && column.dataType() == DataType.NESTED
                        && NestedAttribute.of(column) instanceof IndexNestedAttribute value) {
                        values.put(column.id(), value);
                    }
                }
            }
            if (p instanceof MergePlan merge) {
                for (Attribute column : merge.output()) {
                    IndexNestedAttribute value = mergedValue(merge, column, values, nullFills);
                    if (value != null) {
                        values.put(column.id(), value);
                    } else {
                        values.remove(column.id());
                    }
                }
            }
            p.forEachExpression(Alias.class, alias -> {
                if (alias.child() instanceof Attribute source && values.containsKey(source.id())) {
                    values.put(alias.id(), values.get(source.id()));
                } else if (alias.child() instanceof Literal literal && literal.value() == null) {
                    nullFills.add(alias.id());
                }
            });
        });
        return values;
    }

    /**
     * The nested object {@code column} of {@code merge} holds, or {@code null}: the one every branch's column holds, where each holds
     * the same or is filled with nulls.
     */
    @Nullable
    private static IndexNestedAttribute mergedValue(
        MergePlan merge,
        Attribute column,
        Map<NameId, IndexNestedAttribute> values,
        Set<NameId> nullFills
    ) {
        if (column.dataType() != DataType.NESTED) {
            return null;
        }
        IndexNestedAttribute merged = null;
        for (LogicalPlan branch : merge.children()) {
            Attribute branchColumn = column(branch.output(), column.name());
            if (branchColumn == null || nullFills.contains(branchColumn.id())) {
                continue;
            }
            IndexNestedAttribute value = values.get(branchColumn.id());
            if (value == null) {
                return null;
            }
            if (merged == null) {
                merged = value;
            } else if (merged.field().equals(value.field()) == false || merged.fieldPath().equals(value.fieldPath()) == false) {
                return null;
            }
        }
        return merged;
    }

    /** Whether {@code expand} reads the nested objects from the value of a column, which it then leaves in place. */
    private static boolean readsAValue(AbstractNestedExpand expand) {
        return expand instanceof NestedExpand indexExpand && indexExpand.container() != null;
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
     * is the same column for the commands that read the collection.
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
     * The column of {@code output} called {@code name}, or {@code null}. A later column of the name replaces an earlier one, and a
     * synthetic column is none.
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
     * Whether {@code plan} reads an index that maps a nested collection, also where a node does not know the nested type and the
     * parent is an unsupported column, see {@link #isMappedParent}.
     */
    public static boolean mapsACollection(LogicalPlan plan) {
        return plan.anyMatch(
            p -> p instanceof EsRelation relation && relation.output().stream().anyMatch(CollectionColumnBoundary::isMappedParent)
        );
    }

    /**
     * {@code plan} with the collection columns that hold a value carrying what the data node reads of them, and the others as plain
     * columns: the mapped parents without the fields of their nested objects, and their copies as plain references, which an
     * {@code EVAL} or a {@code RENAME} of a plain parent gives too.
     */
    private static LogicalPlan withoutCarriedChildren(LogicalPlan plan, Map<NameId, IndexNestedAttribute> values) {
        return plan.transformUp(
            LogicalPlan.class,
            p -> p.transformExpressionsOnly(Attribute.class, attribute -> withoutChildren(attribute, values))
        );
    }

    /**
     * {@code attribute} carrying what the data node reads of it where it holds a value, also a column of a merge that is a plain
     * reference, and its copies, which carry the nested object of the branches.
     */
    private static Attribute withoutChildren(Attribute attribute, Map<NameId, IndexNestedAttribute> values) {
        IndexNestedAttribute value = values.get(attribute.id());
        if (value != null) {
            if (attribute instanceof FieldAttribute field && field.field() instanceof NestedEsField nested) {
                return field.withField(new NestedEsField(nested, readChildren(nested)));
            }
            if (attribute instanceof IndexNestedAttribute || attribute.getClass() == ReferenceAttribute.class) {
                return new IndexNestedAttribute(
                    attribute.source(),
                    attribute.qualifier(),
                    attribute.name(),
                    new NestedEsField(value.field(), readChildren(value.field())),
                    value.fieldPath(),
                    attribute.nullable(),
                    attribute.id(),
                    attribute.synthetic()
                );
            }
        }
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
     * The child fields the data node reads for the value of {@code nested}: each field of one nested object by its path, with only its
     * type. A field of a type conflict or of the private nested schema is written to other nodes as no more than that, and an inner
     * nested object is no field of the value.
     */
    private static Map<String, EsField> readChildren(NestedEsField nested) {
        Map<String, EsField> children = new TreeMap<>();
        for (Map.Entry<String, EsField> child : nested.childFields().entrySet()) {
            EsField field = child.getValue();
            children.put(
                child.getKey(),
                new EsField(child.getKey(), field.getDataType(), Map.of(), field.isAggregatable(), EsField.TimeSeriesFieldType.NONE)
            );
        }
        return children;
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
        // DEDUP compares the columns of its child, which is no read of a collection as a value: it keeps only those that hold one
        if (plan instanceof LeafPlan
            || plan instanceof MergePlan
            || plan instanceof Project
            || plan instanceof AbstractNestedExpand
            || plan instanceof Dedup) {
            return;
        }
        if (plan instanceof Eval eval) {
            eval.fields().forEach(field -> {
                if (field.child() instanceof Attribute == false) {
                    failIfReadsACollection(field.child(), expanded);
                }
            });
            return;
        }
        plan.expressions().forEach(expression -> failIfReadsACollection(expression, expanded));
    }

    /** Rejects a collection column that {@code expression} reads as a value. The column a nested predicate reads its objects from is not. */
    private static void failIfReadsACollection(Expression expression, Set<String> expanded) {
        if (expression instanceof NestedPredicate predicate) {
            failIfReadsACollection(predicate.body(), expanded);
        } else if (expression instanceof Attribute attribute) {
            failIfCollectionColumn(attribute, expanded);
        } else {
            expression.children().forEach(child -> failIfReadsACollection(child, expanded));
        }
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
