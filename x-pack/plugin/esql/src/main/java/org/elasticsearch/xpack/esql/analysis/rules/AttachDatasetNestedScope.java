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
import org.elasticsearch.xpack.esql.core.expression.NestedScopeAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedField;
import org.elasticsearch.xpack.esql.datasources.DatasetNestedField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.plan.logical.BinaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Gives a dataset relation the nested scope of each list column that a {@code NESTED_EXPAND} or {@code NESTED_ANY} above it names:
 * one synthetic attribute for the column and one per field of its elements, each carrying a {@link DatasetNestedField}. This is the
 * scope an index gets from field caps when the query has a nested command, and {@code HideNestedScopeFields} removes it before the
 * plan leaves the analyzer. The list column itself stays in the output as it is.
 * <p>
 * Only a relation the command can read gets the scope. A command above a merge reads the merge's columns, and one above a join
 * reads the rows of its left side, so neither passes its names on to the other branches. A scope a command cannot bind would
 * otherwise reach a union and become one of its columns. A query without a nested command is not changed.
 */
public final class AttachDatasetNestedScope extends Rule<LogicalPlan, LogicalPlan> {
    static final String UNKNOWN_ELEMENTS = "its element fields are not known: it is not a list of objects, "
        + "or its objects have more fields than [schema_max_fields] allows";
    static final String RENAMED = "the dataset maps it to another column, which NESTED_EXPAND cannot follow yet";

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        return attachBelow(plan, Map.of());
    }

    /**
     * {@code plan} with the scope of {@code names}, the names the nested commands above it read, attached to its relations. Each
     * name maps to where a command reads it.
     */
    private static LogicalPlan attachBelow(LogicalPlan plan, Map<String, Expression> names) {
        if (plan instanceof MergePlan) {
            names = Map.of();
        }
        Map<String, Expression> named = namedBy(plan);
        if (named.isEmpty() == false) {
            names.forEach(named::putIfAbsent);
            names = named;
        }
        if (plan instanceof ExternalRelation relation) {
            return names.isEmpty() ? relation : attach(relation, names);
        }
        List<LogicalPlan> children = plan.children();
        List<LogicalPlan> attached = new ArrayList<>(children.size());
        boolean changed = false;
        for (int i = 0; i < children.size(); i++) {
            LogicalPlan child = children.get(i);
            LogicalPlan updated = attachBelow(child, plan instanceof BinaryPlan && i > 0 ? Map.of() : names);
            changed |= updated != child;
            attached.add(updated);
        }
        return changed ? plan.replaceChildren(attached) : plan;
    }

    /**
     * The names {@code plan} itself reads as nested: the target of an unbound {@code NESTED_EXPAND}, and every name inside a
     * {@code NESTED_ANY}, which this batch has not resolved yet.
     */
    private static Map<String, Expression> namedBy(LogicalPlan plan) {
        Map<String, Expression> names = new HashMap<>();
        if (plan instanceof NestedExpand expand && expand.bound() == false) {
            names.put(expand.target().name(), expand.target());
        }
        plan.forEachExpression(UnresolvedFunction.class, function -> {
            if (function.name().equalsIgnoreCase("nested_any")) {
                function.forEachDown(UnresolvedAttribute.class, attribute -> names.putIfAbsent(attribute.name(), attribute));
            }
        });
        return names;
    }

    private static ExternalRelation attach(ExternalRelation relation, Map<String, Expression> names) {
        List<Attribute> scope = new ArrayList<>();
        Expression reader = null;
        for (DatasetField field : relation.metadata().schema()) {
            // Only a column with no type of its own is a list whose elements can be described. A name below the column, such as a
            // field of its elements, needs the scope too, to be refused as the same name over an index is.
            Expression readBy = null;
            if (field.dataType() == DataType.UNSUPPORTED) {
                for (Map.Entry<String, Expression> name : names.entrySet()) {
                    if (name.getKey().equals(field.name()) || name.getKey().startsWith(field.name() + ".")) {
                        readBy = name.getValue();
                    }
                }
            }
            if (readBy == null) {
                continue;
            }
            Attribute column = column(relation, field.name());
            if (column == null) {
                continue;
            }
            reader = reader == null ? readBy : reader;
            String conflict = relation.declaredReadSpec().renames().containsKey(field.name()) ? RENAMED
                : field.children().isEmpty() ? UNKNOWN_ELEMENTS
                : null;
            scope.add(
                scopeAttribute(
                    relation,
                    field.name(),
                    DataType.SOURCE,
                    new DatasetNestedField(NestedField.Kind.COLLECTION, field.name(), conflict, column.id())
                )
            );
            List<DatasetField> children = new ArrayList<>(field.children().values());
            children.sort(Comparator.comparing(DatasetField::name));
            for (DatasetField child : children) {
                // A field of a struct inside the element is already named by its dotted path relative to the element
                scope.add(
                    scopeAttribute(
                        relation,
                        field.name() + "." + child.name(),
                        child.dataType(),
                        new DatasetNestedField(NestedField.Kind.VALUE, field.name(), null, null)
                    )
                );
            }
        }
        if (scope.isEmpty()) {
            return relation;
        }
        for (Attribute attribute : relation.output()) {
            if (attribute.name().startsWith(NestedField.PREFIX)) {
                throw new VerificationException(
                    List.of(Failure.fail(reader, "column [{}] conflicts with the nested scope", attribute.name()))
                );
            }
        }
        List<Attribute> output = new ArrayList<>(relation.output());
        output.addAll(scope);
        return relation.withAttributes(output);
    }

    private static Attribute column(ExternalRelation relation, String name) {
        for (Attribute attribute : relation.output()) {
            if (attribute.synthetic() == false && attribute.name().equals(name)) {
                return attribute;
            }
        }
        return null;
    }

    private static NestedScopeAttribute scopeAttribute(ExternalRelation relation, String name, DataType type, NestedField field) {
        return new NestedScopeAttribute(relation.source(), NestedField.PREFIX + name, type, Nullability.TRUE, null, true, field);
    }
}
