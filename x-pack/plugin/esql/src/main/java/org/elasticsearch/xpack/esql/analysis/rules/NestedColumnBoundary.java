/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * A nested collection column stands for the nested documents of a row, which {@code NESTED_EXPAND} and {@code NESTED_ANY} read
 * through it. Once they have, a plan that still reads a collection column as a value, in a {@code WHERE}, a {@code STATS}, a function
 * or a {@code FORK} branch, is rejected. Copying or moving it is not reading it.
 * <p>
 * Where every node reads the value at {@link NestedEsField#ESQL_NESTED_CONTAINER}, the parent of an index's nested objects and its
 * copies are returned with the nested objects of their row, which the data node reads from the child documents. The other collection
 * columns, of a merge or of a {@code LOOKUP JOIN} index, and all of them on an older cluster, have no value yet: they are not part of
 * the result. No collection column is part of the rows {@code INTO} writes.
 * <p>
 * The children a collection column carries are read while the plan is analyzed and, for the value, by the data node. This is the last
 * rule that reads them, so it leaves the plan with what the data node reads: the path and type of each child of a parent whose value
 * the nodes read, and no children otherwise, nor for a copy, which is written to other nodes as a plain reference.
 */
public final class NestedColumnBoundary extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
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
        Map<NameId, String> paths = new HashMap<>();
        Set<NameId> collections = collectionColumns(plan, paths);
        Set<String> expanded = new HashSet<>();
        plan.forEachDown(NestedExpand.class, expand -> expanded.addAll(expandedColumns(expand)));
        plan.forEachDown(p -> checkNoCollectionRead(p, paths, collections, expanded));
        LogicalPlan written = plan.transformDown(Into.class, into -> {
            LogicalPlan rows = withoutCollections(into.child(), collections);
            return rows == into.child() ? into : into.replaceChild(rows);
        });
        boolean values = context.minimumVersion().supports(NestedEsField.ESQL_NESTED_CONTAINER);
        Set<NameId> withoutValue = collections;
        if (values) {
            withoutValue = new HashSet<>(collections);
            withoutValue.removeAll(indexParentColumns(plan));
        }
        return withoutCarriedChildren(withoutCollections(written, withoutValue), values);
    }

    /**
     * The ids of the columns that hold the nested objects of an index the query reads with {@code FROM}: the parent column as the
     * index maps it, and its copies by {@code EVAL} or {@code RENAME}. A merge or a {@code LOOKUP JOIN} index gives other columns.
     * The column that a {@code NESTED_EXPAND} expanded has no value above it yet: there it stands for the current nested object.
     */
    private static Set<NameId> indexParentColumns(LogicalPlan plan) {
        Set<NameId> ids = new HashSet<>();
        plan.forEachUp(p -> {
            if (p instanceof NestedExpand expand) {
                Set<String> expanded = expandedColumns(expand);
                for (Attribute column : expand.child().output()) {
                    if (expanded.contains(column.name())) {
                        ids.remove(column.id());
                    }
                }
            }
            if (p instanceof EsRelation relation && relation.indexMode() != IndexMode.LOOKUP) {
                for (Attribute column : relation.output()) {
                    if (column instanceof FieldAttribute field && field.dataType() == DataType.NESTED) {
                        ids.add(column.id());
                    }
                }
            }
            p.forEachExpression(Alias.class, alias -> {
                if (alias.child() instanceof Attribute source && ids.contains(source.id())) {
                    ids.add(alias.id());
                }
            });
        });
        return ids;
    }

    /** Whether {@code plan} reads an index that maps a nested parent, the only place a collection column starts. */
    public static boolean readsACollection(LogicalPlan plan) {
        return plan.anyMatch(
            p -> p instanceof EsRelation relation && relation.output().stream().anyMatch(NestedColumnBoundary::isMappedParent)
        );
    }

    /**
     * Whether the expression is the column of a nested collection: a column of the nested type, which the mapped parent, a copy of
     * it and a column of a merge of such columns are, or the mapped parent where a node does not know the nested type yet, see
     * {@link #isMappedParent}.
     */
    public static boolean isCollectionColumn(Expression expression) {
        return expression instanceof Attribute attribute && (attribute.dataType() == DataType.NESTED || isMappedParent(attribute));
    }

    /**
     * Whether the expression is the column of the parent of a nested object as the index maps it, and not a copy of it. Where a node
     * does not know the nested type yet, field discovery gives the parent as an unsupported field of the original type nested, which
     * is the same column for the commands that read the collection. A column that is nested in some branches of a merge and something
     * else in others is a type conflict like any other, and no collection.
     */
    public static boolean isMappedParent(Expression expression) {
        if (expression instanceof UnsupportedAttribute unsupported) {
            return unsupported.field() instanceof UnsupportedEsField field
                && field.getOriginalTypes().isEmpty() == false
                && field.getOriginalTypes().stream().allMatch(DataType.NESTED.esType()::equals);
        }
        return expression instanceof FieldAttribute field && field.dataType() == DataType.NESTED;
    }

    /**
     * {@code plan} with the copies of collection columns as plain references, which an {@code EVAL} or a {@code RENAME} of a plain
     * parent gives too, and, unless the nodes read the {@code values} of the mapped parents, those without the fields of their nested
     * objects.
     */
    private static LogicalPlan withoutCarriedChildren(LogicalPlan plan, boolean values) {
        return plan.transformUp(
            LogicalPlan.class,
            p -> p.transformExpressionsOnly(Attribute.class, attribute -> withoutChildren(attribute, values))
        );
    }

    private static Attribute withoutChildren(Attribute attribute, boolean values) {
        if (values && attribute instanceof FieldAttribute field && field.field() instanceof NestedEsField nested) {
            return field.withField(new NestedEsField(nested, readChildren(nested)));
        }
        if (values == false && attribute instanceof FieldAttribute field && field.field() instanceof NestedEsField nested) {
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
     * The ids of the collection columns of {@code plan}, with the path of the nested object of each that is the mapped parent or a copy
     * of it in {@code paths}. A column of a merge that a branch has as a collection column is one too: it has no path of its own, as
     * each branch fills it with its own collection.
     */
    private static Set<NameId> collectionColumns(LogicalPlan plan, Map<NameId, String> paths) {
        Set<NameId> ids = new HashSet<>();
        plan.forEachUp(p -> {
            for (Attribute column : p.output()) {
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
                for (LogicalPlan branch : merge.children()) {
                    for (Attribute column : branch.output()) {
                        if (ids.contains(column.id())) {
                            inBranches.add(column.name());
                        }
                    }
                }
                for (Attribute column : merge.output()) {
                    if (inBranches.contains(column.name())) {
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
    private static Set<String> expandedColumns(NestedExpand expand) {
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

    private static void checkNoCollectionRead(LogicalPlan plan, Map<NameId, String> paths, Set<NameId> collections, Set<String> expanded) {
        if (plan instanceof EsRelation || plan instanceof MergePlan || plan instanceof Project || plan instanceof NestedExpand) {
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
