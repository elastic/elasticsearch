/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

/**
 * The parent of a nested object is a column of the rows it belongs to, of the nested type. {@code EVAL o = items} gives it another
 * name and a {@code RENAME} moves it, as for any column, and {@code NESTED_EXPAND} and {@code NESTED_ANY} read the collection through
 * the column that has the name they are given. Where a column came from is found by attribute id, so that a later column of the
 * same name, a {@code DROP} or a {@code KEEP} decide what a name means, as they do for any column.
 */
public final class NestedReference {
    private NestedReference() {}

    /** The mapped nested field each collection column in the rows {@code plan} produces came from, by attribute id. */
    public static Map<NameId, FieldAttribute> origins(LogicalPlan plan) {
        return collections(plan).origins();
    }

    /**
     * The ids of the collection columns in the rows {@code plan} produces: those {@link #origins} finds, the columns of a merge that a
     * branch has as a collection column, and the copies of either. A merge gives each column an attribute of its own, so those have no
     * origin.
     */
    public static Set<NameId> collectionIds(LogicalPlan plan) {
        return collections(plan).ids();
    }

    private record Found(Map<NameId, FieldAttribute> origins, Set<NameId> ids) {}

    /** Walks the plan from the leaves up, so an alias or a merge sees the collection columns of everything below it. */
    private static Found collections(LogicalPlan plan) {
        Map<NameId, FieldAttribute> origins = new HashMap<>();
        Set<NameId> ids = new HashSet<>();
        plan.forEachUp(p -> {
            if (p.resolved()) {
                for (Attribute attribute : p.output()) {
                    if (path(attribute) != null) {
                        origins.put(attribute.id(), (FieldAttribute) attribute);
                        ids.add(attribute.id());
                    }
                }
            }
            p.forEachExpression(Alias.class, alias -> {
                if (alias.child() instanceof Attribute source) {
                    FieldAttribute origin = origins.get(source.id());
                    if (origin != null) {
                        origins.put(alias.id(), origin);
                    }
                    if (ids.contains(source.id())) {
                        ids.add(alias.id());
                    }
                }
            });
            if (p instanceof MergePlan merge && ids.isEmpty() == false && merge.resolved()) {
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
        return new Found(origins, ids);
    }

    /** The nested path each collection column in the rows {@code plan} produces stands for, by attribute id. */
    public static Map<NameId, String> references(LogicalPlan plan) {
        Map<NameId, String> references = new HashMap<>();
        origins(plan).forEach((id, origin) -> references.put(id, origin.name()));
        return references;
    }

    /** The mapped nested field the column of {@code input} called {@code name} came from, or {@code null} if it is no collection. */
    @Nullable
    public static FieldAttribute origin(LogicalPlan input, String name) {
        Map<NameId, FieldAttribute> origins = origins(input);
        for (Attribute column : input.output()) {
            if (column.name().equals(name)) {
                return origins.get(column.id());
            }
        }
        return null;
    }

    /**
     * The message for reading a collection column as a value. {@code expanded} is whether a {@code NESTED_EXPAND} already made
     * columns of the collection's fields under that name.
     */
    public static String notAValue(String column, String path, boolean expanded) {
        String advice = expanded
            ? " that NESTED_EXPAND already expanded; read its fields, such as [" + column + ".<field>]"
            : "; read it with NESTED_EXPAND or NESTED_ANY";
        return "[" + column + "] is a nested collection [" + path + "]" + advice;
    }

    /**
     * Adds to the projections of a {@code KEEP} the private nested schema of each collection column it keeps, so that the column can
     * still be expanded or searched afterwards. Returns {@code projections} itself when nothing is added.
     */
    public static List<NamedExpression> withKeptSchema(List<NamedExpression> projections, LogicalPlan child, List<Attribute> input) {
        Map<NameId, String> references = references(child);
        if (references.isEmpty()) {
            return projections;
        }
        Set<String> paths = new HashSet<>();
        for (NamedExpression projection : projections) {
            String path = references.get(projection.id());
            if (path != null) {
                paths.add(path);
            }
        }
        if (paths.isEmpty()) {
            return projections;
        }
        Set<NameId> kept = new HashSet<>();
        projections.forEach(p -> kept.add(p.id()));
        List<NamedExpression> result = new ArrayList<>(projections);
        for (Attribute attribute : input) {
            if (attribute instanceof FieldAttribute field
                && field.field() instanceof NestedScopeField
                && kept.contains(field.id()) == false
                && paths.stream()
                    .anyMatch(
                        path -> field.name().equals(NestedScopeField.PREFIX + path)
                            || field.name().startsWith(NestedScopeField.PREFIX + path + ".")
                    )) {
                result.add(field);
            }
        }
        return result;
    }

    /**
     * Replaces a leading collection column of {@code input} in an attribute's name by the collection it stands for, and returns the
     * attribute itself when its name does not start with one. A column of {@code input} that is no collection and has the name of a
     * prefix does not stop the search: inside {@code NESTED_ANY} the members of a collection are read through the collection column,
     * whatever other columns are called.
     */
    public static UnaryOperator<UnresolvedAttribute> dereferencer(@Nullable LogicalPlan input) {
        Map<NameId, String> references = input == null ? Map.of() : references(input);
        if (references.isEmpty()) {
            return attribute -> attribute;
        }
        return attribute -> {
            String name = attribute.name();
            for (int end = name.length(); end > 0; end = name.lastIndexOf('.', end - 1)) {
                String prefix = name.substring(0, end);
                for (Attribute column : input.output()) {
                    String path = column.name().equals(prefix) ? references.get(column.id()) : null;
                    if (path != null) {
                        return path.equals(prefix) ? attribute : new UnresolvedAttribute(attribute.source(), path + name.substring(end));
                    }
                }
            }
            return attribute;
        };
    }

    /** The collection a column of {@code input} called {@code name} stands for, or {@code null}. */
    @Nullable
    public static String referencedPath(LogicalPlan input, String name) {
        FieldAttribute origin = origin(input, name);
        return origin == null ? null : origin.name();
    }

    /** Whether a column of the rows, not a private schema entry or a collection column, has this name. */
    public static boolean replacedByColumn(List<Attribute> output, Set<NameId> references, String name) {
        return output.stream()
            .anyMatch(column -> column.synthetic() == false && column.name().equals(name) && references.contains(column.id()) == false);
    }

    /**
     * The path of the nested object a mapped column is the parent of, or {@code null} if it is no such column. Where a node does not
     * know the nested type yet, field discovery gives the parent as an unsupported field of the original type nested, which is the same
     * column for the commands that read the collection.
     */
    @Nullable
    public static String path(Expression expression) {
        if (expression instanceof UnsupportedAttribute unsupported) {
            return unsupported.field() instanceof UnsupportedEsField field && field.getOriginalTypes().contains(DataType.NESTED.esType())
                ? unsupported.name()
                : null;
        }
        return expression instanceof FieldAttribute field && field.dataType() == DataType.NESTED ? field.name() : null;
    }
}
