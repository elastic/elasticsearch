/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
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
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.AbstractNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.MergedNestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * A nested collection column stands for the nested documents of a row, which {@code NESTED_EXPAND} and {@code NESTED_ANY} read
 * through it. Once they have, a plan that still reads a collection column as a value, in a {@code WHERE}, a {@code STATS}, a function
 * or a {@code FORK} branch, is rejected. Copying, moving or returning it is not reading it.
 * <p>
 * Where every node reads the value at {@link NestedEsField#ESQL_NESTED_VALUE}, the parent of an index's nested objects and its
 * copies hold the nested objects of their row, which the data node reads from the child documents: the result returns them, and
 * {@code DEDUP} compares them, in each row of a {@code NESTED_EXPAND} too, as does a column of a merge whose branches each hold a
 * nested object. The other collection columns hold no value yet: those of a {@code LOOKUP JOIN} index, of a dataset, the rows
 * {@code INTO} writes, of a merge with such a branch, and all of them on an older cluster. The result shows them as unsupported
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
 * <p>
 * This is transitional. Which columns hold a value is worked out here by walking the plan, see {@link #valueColumns}. The column is
 * to say so itself instead, set by the plan node that outputs it, as it already carries its children. Once every source gives the
 * column its value and functions read it by its type, this rule is left with nothing to do.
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
        Map<NameId, IndexNestedAttribute> values = context.minimumVersion().supports(NestedEsField.ESQL_NESTED_VALUE)
            ? valueColumns(plan)
            : Map.of();
        LogicalPlan withChildren = withChildrenToRead(plan, values);
        // DEDUP chose its keys while a collection column could not say yet whether it holds a value
        return withChildren.transformUp(Dedup.class, dedup -> new Dedup(dedup.source(), dedup.child()));
    }

    /**
     * The columns that hold the nested objects of their row, by id, each with the nested object it holds: the parent of an index's
     * nested objects as the index maps it, and its copies by {@code EVAL} or {@code RENAME}. The parent of a {@code LOOKUP JOIN} index
     * is not one. Above a {@code NESTED_EXPAND} the column it expanded still holds all the nested objects of its row, in each row the
     * expansion makes. {@code INTO} writes no collection, so the columns it writes hold none, below it too, as a column keeps its id
     * there; a collection that never reaches {@code INTO} keeps its value.
     * <p>
     * Each branch of a merge reads the value of its own rows, so a column of the merge holds one where every branch's column holds
     * one, or is filled with nulls, see {@link #mergedValue}.
     */
    private static Map<NameId, IndexNestedAttribute> valueColumns(LogicalPlan plan) {
        Map<NameId, IndexNestedAttribute> values = new HashMap<>();
        Set<NameId> nullFills = new HashSet<>();
        plan.forEachUp(p -> {
            if (p instanceof EsRelation relation && relation.indexMode() != IndexMode.LOOKUP) {
                for (Attribute column : relation.output()) {
                    if (isMappedParent(column)
                        && column.dataType() == DataType.NESTED
                        && NestedAttribute.of(column) instanceof IndexNestedAttribute value) {
                        values.put(column.id(), value);
                    }
                }
            }
            if (p instanceof Into into) {
                into.child().output().forEach(column -> values.remove(column.id()));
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
     * The nested object {@code column} of {@code merge} holds, or {@code null} where a branch's column holds none. A branch's column
     * filled with nulls is left out. Where the branches hold the same nested object it is that one, else one whose children are those
     * of every branch, see {@link #unionOfChildren}, at the path of the first branch's. Each row's value is the one its branch read,
     * which names and types its own children, so the result returns it as it is.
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
        List<IndexNestedAttribute> branchValues = new ArrayList<>();
        for (LogicalPlan branch : merge.children()) {
            Attribute branchColumn = column(branch.output(), column.name());
            if (branchColumn == null || nullFills.contains(branchColumn.id())) {
                continue;
            }
            IndexNestedAttribute value = values.get(branchColumn.id());
            if (value == null) {
                return null;
            }
            branchValues.add(value);
        }
        if (branchValues.isEmpty()) {
            return null;
        }
        IndexNestedAttribute first = branchValues.getFirst();
        if (branchValues.stream().allMatch(v -> v.field().equals(first.field()) && v.fieldPath().equals(first.fieldPath()))) {
            return first;
        }
        NestedEsField field = new NestedEsField(first.field(), unionOfChildren(branchValues), first.field().parentRuntimeFields());
        return new IndexNestedAttribute(
            column.source(),
            column.qualifier(),
            column.name(),
            field,
            first.fieldPath(),
            column.nullable(),
            column.id(),
            column.synthetic()
        );
    }

    /**
     * The children of the nested objects of {@code branchValues}, by their path. A child the branches give different types is
     * unsupported, as it is for a read of the merged column's children.
     */
    private static Map<String, EsField> unionOfChildren(List<IndexNestedAttribute> branchValues) {
        Map<String, List<EsField>> byPath = new TreeMap<>();
        for (IndexNestedAttribute value : branchValues) {
            value.field().childFields().forEach((path, child) -> byPath.computeIfAbsent(path, p -> new ArrayList<>()).add(child));
        }
        Map<String, EsField> children = new TreeMap<>();
        byPath.forEach((path, fields) -> {
            boolean conflicting = fields.stream().map(EsField::getDataType).distinct().count() > 1;
            children.put(
                path,
                conflicting ? new EsField(path, DataType.UNSUPPORTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE) : fields.getFirst()
            );
        });
        return children;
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
    private static LogicalPlan withChildrenToRead(LogicalPlan plan, Map<NameId, IndexNestedAttribute> values) {
        return plan.transformUp(
            LogicalPlan.class,
            p -> p.transformExpressionsOnly(Attribute.class, attribute -> withChildrenToRead(attribute, values))
        );
    }

    /**
     * {@code attribute} carrying what the data node reads of it where it holds a value, also a column of a merge that is a plain
     * reference, and its copies, which carry the nested object of the branches.
     */
    private static Attribute withChildrenToRead(Attribute attribute, Map<NameId, IndexNestedAttribute> values) {
        IndexNestedAttribute value = values.get(attribute.id());
        if (value != null) {
            if (attribute instanceof FieldAttribute field && field.field() instanceof NestedEsField nested) {
                return field.withField(new NestedEsField(nested, childrenToRead(nested), nested.parentRuntimeFields()));
            }
            if (attribute instanceof IndexNestedAttribute || attribute.getClass() == ReferenceAttribute.class) {
                return new IndexNestedAttribute(
                    attribute.source(),
                    attribute.qualifier(),
                    attribute.name(),
                    new NestedEsField(value.field(), childrenToRead(value.field()), value.field().parentRuntimeFields()),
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
     * type. A field of a type conflict is written to other nodes as no more than that, and an inner
     * nested object is no field of the value.
     */
    private static Map<String, EsField> childrenToRead(NestedEsField nested) {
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

    /**
     * A predicate of a merge's collection column reads that column as the collection it is, so only its body is checked, see
     * {@link MergedNestedPredicate#column}.
     */
    private static void checkNoCollectionRead(LogicalPlan node, Set<String> expanded) {
        // DEDUP compares the columns of its child, which is no read of a collection as a value: it keeps only those that hold one
        if (node instanceof LeafPlan
            || node instanceof MergePlan
            || node instanceof Project
            || node instanceof AbstractNestedExpand
            || node instanceof Dedup) {
            return;
        }
        // LIMIT BY compares a grouping column by its value, as DEDUP does; an expression over a collection still reads it
        if (node instanceof LimitBy limitBy) {
            limitBy.groupings().forEach(grouping -> {
                if (grouping instanceof Attribute == false) {
                    grouping.forEachDown(Attribute.class, attribute -> failIfCollectionColumn(attribute, expanded));
                }
            });
            return;
        }
        LogicalPlan plan = node.transformExpressionsOnly(MergedNestedPredicate.class, AbstractNestedPredicate::body);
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
