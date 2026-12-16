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
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A nested collection column holds no value: it stands for the nested documents of a row, which {@code NESTED_EXPAND} and
 * {@code NESTED_ANY} read through it. Once they have, a plan that still reads a collection column as a value, in a {@code WHERE}, a
 * {@code STATS}, a function or a {@code FORK} branch, is rejected. Copying or moving it is not reading it, and the columns that are
 * left are not part of the result, nor of the rows {@code INTO} writes.
 */
public final class NestedColumnBoundary extends Rule<LogicalPlan, LogicalPlan> {
    private static final String NOT_A_VALUE = "[{}] is a nested collection [{}]; read it with NESTED_EXPAND or NESTED_ANY";
    private static final String ALREADY_EXPANDED = "[{}] is a nested collection [{}] that NESTED_EXPAND already expanded; "
        + "read its fields, such as [{}.<field>]";

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        if (plan.resolved() == false) {
            return plan;
        }
        NestedReference.CollectionColumns found = NestedReference.collections(plan);
        Set<NameId> collections = found.ids();
        if (collections.isEmpty()) {
            return plan;
        }
        Map<NameId, FieldAttribute> origins = found.origins();
        Set<String> expanded = new HashSet<>();
        plan.forEachDown(NestedExpand.class, expand -> expanded.addAll(expandedColumns(expand)));
        plan.forEachDown(p -> checkNoCollectionRead(p, origins, collections, expanded));
        LogicalPlan written = plan.transformDown(Into.class, into -> {
            LogicalPlan rows = withoutCollections(into.child(), collections);
            return rows == into.child() ? into : into.replaceChild(rows);
        });
        return withoutCollections(written, collections);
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

    private static void checkNoCollectionRead(
        LogicalPlan plan,
        Map<NameId, FieldAttribute> origins,
        Set<NameId> collections,
        Set<String> expanded
    ) {
        if (plan instanceof EsRelation || plan instanceof MergePlan || plan instanceof Project || plan instanceof NestedExpand) {
            return;
        }
        if (plan instanceof Eval eval) {
            eval.fields().forEach(field -> {
                if (field.child() instanceof Attribute == false) {
                    field.child()
                        .forEachDown(Attribute.class, attribute -> failIfCollectionColumn(attribute, origins, collections, expanded));
                }
            });
            return;
        }
        plan.forEachExpression(Attribute.class, attribute -> failIfCollectionColumn(attribute, origins, collections, expanded));
    }

    private static void failIfCollectionColumn(
        Attribute attribute,
        Map<NameId, FieldAttribute> origins,
        Set<NameId> collections,
        Set<String> expanded
    ) {
        if (collections.contains(attribute.id())) {
            String column = attribute.name();
            FieldAttribute origin = origins.get(attribute.id());
            String path = origin == null ? column : origin.name();
            Failure failure = expanded.contains(column)
                ? Failure.fail(attribute, ALREADY_EXPANDED, column, path, column)
                : Failure.fail(attribute, NOT_A_VALUE, column, path);
            throw new VerificationException(List.of(failure));
        }
    }
}
