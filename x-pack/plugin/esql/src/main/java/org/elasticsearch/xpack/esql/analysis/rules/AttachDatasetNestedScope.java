/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NestedScopeAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedField;
import org.elasticsearch.xpack.esql.datasources.DatasetNestedField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Gives a dataset relation the nested scope of each list column a {@code NESTED_EXPAND} of the query names: one synthetic
 * attribute for the column and one per field of its elements, each carrying a {@link DatasetNestedField}. This is the scope an
 * index gets from field caps when the query has a nested command, and {@code HideNestedScopeFields} removes both before the
 * plan leaves the analyzer. The list column itself stays in the output as it is. A query without {@code NESTED_EXPAND} is not
 * changed.
 */
public final class AttachDatasetNestedScope extends Rule<LogicalPlan, LogicalPlan> {
    static final String UNKNOWN_ELEMENTS = "its element fields are not known: it is not a list of objects, "
        + "or its objects have more fields than [schema_max_fields] allows";
    static final String RENAMED = "the dataset maps it to another column, which NESTED_EXPAND cannot follow yet";

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        Set<String> names = new HashSet<>();
        plan.forEachDown(NestedExpand.class, expand -> {
            if (expand.bound() == false) {
                names.add(expand.target().name());
            }
        });
        if (names.isEmpty()) {
            return plan;
        }
        return plan.transformUp(ExternalRelation.class, relation -> attach(relation, names));
    }

    private static ExternalRelation attach(ExternalRelation relation, Set<String> names) {
        List<Attribute> scope = new ArrayList<>();
        for (DatasetField field : relation.metadata().schema()) {
            // Only a column with no type of its own is a list whose elements can be described
            if (names.contains(field.name()) == false || field.dataType() != DataType.UNSUPPORTED) {
                continue;
            }
            Attribute column = column(relation, field.name());
            if (column == null) {
                continue;
            }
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
                throw new VerificationException("column [{}] conflicts with the nested scope", attribute.name());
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
