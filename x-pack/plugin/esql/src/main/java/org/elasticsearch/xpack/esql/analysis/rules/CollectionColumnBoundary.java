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
import org.elasticsearch.xpack.esql.core.type.CompactMultiTypeEsField;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDateNanos;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergeBranchAlignment;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;
import org.elasticsearch.xpack.esql.session.Configuration;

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
 * nested object. The other collection columns hold no value yet: those of a {@code LOOKUP JOIN} index, of a dataset, of
 * a merge with such a branch, and all of them on an older cluster. The result shows them as unsupported columns of nulls, see
 * {@link Attribute#isAlwaysNull}. {@code INTO} writes no collection column, see {@link #withoutCollectionsToWrite}.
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
        plan = plan.transformUp(Into.class, CollectionColumnBoundary::withoutCollectionsToWrite);
        Map<NameId, IndexNestedAttribute> values = context.minimumVersion().supports(NestedEsField.ESQL_NESTED_VALUE)
            ? valueColumns(plan)
            : Map.of();
        LogicalPlan withChildren = withChildrenToRead(plan, values, context.configuration());
        withChildren.forEachUp(LimitBy.class, CollectionColumnBoundary::checkGroupingsHoldValues);
        // DEDUP chose its keys while a collection column could not say yet whether it holds a value
        return withChildren.transformUp(Dedup.class, dedup -> new Dedup(dedup.source(), dedup.child()));
    }

    /**
     * {@code into} without the collection columns of the rows it writes, which a destination cannot take yet. They are left out right
     * below the write, as its metadata columns are, so the commands before it still read their values.
     */
    private static Into withoutCollectionsToWrite(Into into) {
        List<Attribute> output = into.child().output();
        List<Attribute> written = output.stream().filter(column -> isCollectionColumn(column) == false).toList();
        return written.size() == output.size() ? into : into.replaceChild(new Project(into.source(), into.child(), written));
    }

    /**
     * The columns that hold the nested objects of their row, by id, each with the nested object it holds: the parent of an index's
     * nested objects as the index maps it, and its copies by {@code EVAL} or {@code RENAME}. The parent of a {@code LOOKUP JOIN} index
     * is not one. Above a {@code NESTED_EXPAND} the column it expanded still holds all the nested objects of its row, in each row the
     * expansion makes.
     * <p>
     * Each branch of a merge reads the value of its own rows, so a column of the merge holds one where every branch's column holds
     * one, or is filled with nulls, see {@link #holdsMergedValue}. It has the children of every branch, which is what the commands
     * above the merge, another merge too, find in it.
     * <p>
     * A value is written with the schema of its column's children and read back with it, so every column a value reaches through
     * copies and merges has the same children: those of every column it is joined with, see {@link #unionOfChildren}. A child that
     * columns joined this way give different types follows the rules of a column of different types: the branches of a {@code FORK}
     * are rejected, see {@link #checkForkChildTypes}, and elsewhere it has their common type, which each branch reads it as, see
     * {@link #childrenToRead}, or is unsupported where they have none, which no value holds, so it is null in every row.
     */
    private static Map<NameId, IndexNestedAttribute> valueColumns(LogicalPlan plan) {
        Map<NameId, IndexNestedAttribute> values = new HashMap<>();
        Map<NameId, NameId> joined = new HashMap<>();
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
            if (p instanceof MergePlan merge) {
                for (Attribute column : merge.output()) {
                    List<Attribute> branchColumns = holdsMergedValue(merge, column, values, nullFills);
                    if (branchColumns == null) {
                        values.remove(column.id());
                        continue;
                    }
                    if (merge instanceof Fork) {
                        checkForkChildTypes(column, branchColumns, values);
                    }
                    values.put(column.id(), mergedValue(branchColumns.stream().map(c -> values.get(c.id())).toList()));
                    branchColumns.forEach(branchColumn -> join(joined, column.id(), branchColumn.id()));
                }
            }
            p.forEachExpression(Alias.class, alias -> {
                if (alias.child() instanceof Attribute source && values.containsKey(source.id())) {
                    values.put(alias.id(), values.get(source.id()));
                    join(joined, alias.id(), source.id());
                } else if (alias.child() instanceof Literal literal && literal.value() == null) {
                    nullFills.add(alias.id());
                }
            });
        });
        return withChildrenOfJoinedColumns(values, joined);
    }

    /**
     * The columns of the branches of {@code merge} that hold the value of its {@code column}, or {@code null} where a branch's column
     * holds none. A branch's column filled with nulls is left out.
     */
    @Nullable
    private static List<Attribute> holdsMergedValue(
        MergePlan merge,
        Attribute column,
        Map<NameId, IndexNestedAttribute> values,
        Set<NameId> nullFills
    ) {
        if (column.dataType() != DataType.NESTED) {
            return null;
        }
        List<Attribute> branchColumns = new ArrayList<>();
        for (LogicalPlan branch : merge.children()) {
            Attribute branchColumn = column(branch.output(), column.name());
            if (branchColumn == null || nullFills.contains(branchColumn.id())) {
                continue;
            }
            if (values.containsKey(branchColumn.id()) == false) {
                return null;
            }
            branchColumns.add(branchColumn);
        }
        return branchColumns.isEmpty() ? null : branchColumns;
    }

    /**
     * Rejects a child of {@code column} of a {@code FORK} that its branches give different types, as a {@code FORK} rejects a column
     * of different types. Subqueries give such a child the common type of its types instead, as they give such a column, see
     * {@link #unionOfChildren}.
     */
    private static void checkForkChildTypes(Attribute column, List<Attribute> branchColumns, Map<NameId, IndexNestedAttribute> values) {
        Map<String, DataType> types = new HashMap<>();
        for (Attribute branchColumn : branchColumns) {
            for (Map.Entry<String, EsField> child : values.get(branchColumn.id()).field().childFields().entrySet()) {
                DataType type = child.getValue().getDataType();
                DataType merged = types.putIfAbsent(child.getKey(), type);
                if (merged != null && merged != type) {
                    throw new VerificationException(
                        List.of(
                            Failure.fail(
                                column,
                                "Column [{}] has conflicting data types in FORK branches: [{}] and [{}]",
                                column.name() + "." + child.getKey(),
                                type,
                                merged
                            )
                        )
                    );
                }
            }
        }
    }

    /** Records that {@code a} and {@code b} hold the same values, see {@link #representative}. */
    private static void join(Map<NameId, NameId> joined, NameId a, NameId b) {
        NameId ra = representative(joined, a);
        NameId rb = representative(joined, b);
        if (ra.equals(rb) == false) {
            joined.put(ra, rb);
        }
    }

    /** The column that stands for all those {@code id} is joined with. */
    private static NameId representative(Map<NameId, NameId> joined, NameId id) {
        NameId current = id;
        for (NameId next = joined.get(current); next != null; next = joined.get(current)) {
            current = next;
        }
        return current;
    }

    /**
     * {@code values} with each column holding, at its own path, a nested object with the children of every column it is joined with.
     */
    private static Map<NameId, IndexNestedAttribute> withChildrenOfJoinedColumns(
        Map<NameId, IndexNestedAttribute> values,
        Map<NameId, NameId> joined
    ) {
        Map<NameId, List<IndexNestedAttribute>> byRepresentative = new HashMap<>();
        values.forEach((id, value) -> byRepresentative.computeIfAbsent(representative(joined, id), r -> new ArrayList<>()).add(value));
        Map<NameId, NestedEsField> fields = new HashMap<>();
        byRepresentative.forEach((representative, joinedValues) -> { fields.put(representative, mergedValue(joinedValues).field()); });
        Map<NameId, IndexNestedAttribute> result = new HashMap<>();
        values.forEach((id, value) -> { result.put(id, withField(value, fields.get(representative(joined, id)))); });
        return result;
    }

    /** The first of {@code values} with the children of all of them, see {@link #unionOfChildren}. */
    private static IndexNestedAttribute mergedValue(List<IndexNestedAttribute> values) {
        IndexNestedAttribute first = values.getFirst();
        NestedEsField field = first.field();
        boolean same = values.stream().allMatch(v -> v.field().equals(field));
        return same ? first : withField(first, new NestedEsField(field, unionOfChildren(values), field.parentRuntimeFields()));
    }

    private static IndexNestedAttribute withField(IndexNestedAttribute value, NestedEsField field) {
        return field == value.field()
            ? value
            : new IndexNestedAttribute(
                value.source(),
                value.qualifier(),
                value.name(),
                field,
                value.fieldPath(),
                value.nullable(),
                value.id(),
                value.synthetic()
            );
    }

    /**
     * The children of the nested objects of {@code values}, by their path. A child they give different types has their common type,
     * as a column of subqueries has, see {@link MergeBranchAlignment#commonType}, and is unsupported where they have none.
     */
    private static Map<String, EsField> unionOfChildren(List<IndexNestedAttribute> values) {
        Map<String, List<EsField>> byPath = new TreeMap<>();
        for (IndexNestedAttribute value : values) {
            value.field().childFields().forEach((path, child) -> byPath.computeIfAbsent(path, p -> new ArrayList<>()).add(child));
        }
        Map<String, EsField> children = new TreeMap<>();
        byPath.forEach((path, fields) -> {
            if (fields.stream().map(EsField::getDataType).distinct().count() == 1) {
                children.put(path, fields.getFirst());
                return;
            }
            DataType type = fields.getFirst().getDataType();
            for (EsField field : fields) {
                type = MergeBranchAlignment.commonType(type, field.getDataType());
            }
            children.put(
                path,
                new EsField(path, type == null ? DataType.UNSUPPORTED : type, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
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
    private static LogicalPlan withChildrenToRead(LogicalPlan plan, Map<NameId, IndexNestedAttribute> values, Configuration configuration) {
        return plan.transformUp(
            LogicalPlan.class,
            p -> p.transformExpressionsOnly(Attribute.class, attribute -> withChildrenToRead(attribute, values, configuration))
        );
    }

    /**
     * {@code attribute} carrying what the data node reads of it where it holds a value, also a column of a merge that is a plain
     * reference, and its copies, which carry the nested object of the branches.
     */
    private static Attribute withChildrenToRead(
        Attribute attribute,
        Map<NameId, IndexNestedAttribute> values,
        Configuration configuration
    ) {
        IndexNestedAttribute value = values.get(attribute.id());
        if (value != null) {
            if (attribute instanceof FieldAttribute field && field.field() instanceof NestedEsField nested) {
                return field.withField(
                    new NestedEsField(nested, childrenToRead(value.field(), field, nested, configuration), nested.parentRuntimeFields())
                );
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
            children.put(child.getKey(), typeOnly(child.getKey(), child.getValue().getDataType(), child.getValue().isAggregatable()));
        }
        return children;
    }

    /**
     * The child fields {@code parent} reads for the value of {@code nested}, as {@link #childrenToRead(NestedEsField)} does, each as
     * the type {@code nested} gives it. A child that {@code mapped}, the field of {@code parent}, maps as {@code date} where
     * {@code nested} gives it {@code date_nanos} carries the conversion to it, and a child the indices of {@code parent} map as both
     * keeps the conversion the analysis gave it.
     */
    private static Map<String, EsField> childrenToRead(
        NestedEsField nested,
        FieldAttribute parent,
        NestedEsField mapped,
        Configuration configuration
    ) {
        Map<String, EsField> children = new TreeMap<>();
        for (Map.Entry<String, EsField> child : nested.childFields().entrySet()) {
            String path = child.getKey();
            DataType type = child.getValue().getDataType();
            EsField own = mapped.childFields().get(path);
            if (own instanceof UnionTypeEsField union && union.getDataType() == type) {
                children.put(path, union.withProperties(Map.of()));
            } else if (own != null && type == DataType.DATE_NANOS && own.getDataType() == DataType.DATETIME) {
                children.put(path, nanosFromMillis(parent, path, own, configuration));
            } else {
                children.put(path, typeOnly(path, type, child.getValue().isAggregatable()));
            }
        }
        return children;
    }

    /** The child {@code path} of {@code parent}, mapped as {@code date}, read as {@code date_nanos}. */
    private static EsField nanosFromMillis(FieldAttribute parent, String path, EsField millis, Configuration configuration) {
        String parentPath = parent.fieldName().string();
        FieldAttribute child = new FieldAttribute(
            parent.source(),
            parentPath,
            null,
            parentPath + "." + path,
            millis.withProperties(Map.of()),
            true
        );
        return new CompactMultiTypeEsField(
            path,
            DataType.DATE_NANOS,
            false,
            Map.of(DataType.DATETIME, new ToDateNanos(parent.source(), child, configuration)),
            EsField.TimeSeriesFieldType.NONE,
            null
        );
    }

    private static EsField typeOnly(String path, DataType type, boolean aggregatable) {
        return new EsField(path, type, Map.of(), aggregatable, EsField.TimeSeriesFieldType.NONE);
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
        // LIMIT BY compares a grouping column by its value, as DEDUP does; an expression over a collection still reads it
        if (plan instanceof LimitBy limitBy) {
            limitBy.groupings().forEach(grouping -> {
                if (grouping instanceof Attribute == false) {
                    grouping.forEachDown(Attribute.class, attribute -> failIfCollectionColumn(attribute, expanded));
                }
            });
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
     * Rejects a grouping of {@code limitBy} that is a collection column holding no value, see {@link Attribute#isAlwaysNull}: it is
     * {@code null} in every row, so it tells no rows apart.
     */
    private static void checkGroupingsHoldValues(LimitBy limitBy) {
        for (Expression grouping : limitBy.groupings()) {
            if (grouping instanceof Attribute attribute && attribute.isAlwaysNull()) {
                failIfCollectionColumn(attribute, Set.of());
            }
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
