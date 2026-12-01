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
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.MapEsField;
import org.elasticsearch.xpack.esql.core.type.MapType;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.local.ResolvingProject;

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

    /**
     * The mapped field each {@code map} column in the rows {@code plan} produces came from, by attribute id. A column is a {@code map}
     * when its field has a map type ({@link EsField#mapType}), whatever kind of field it is: a {@code nested} parent and a
     * {@code flattened} root alike.
     */
    public static Map<NameId, FieldAttribute> origins(LogicalPlan plan) {
        Map<NameId, FieldAttribute> origins = new HashMap<>();
        plan.forEachDown(p -> {
            if (p.resolved()) {
                p.output().forEach(attribute -> {
                    if (attribute instanceof FieldAttribute field && field.synthetic() == false && mapColumn(field)) {
                        origins.put(attribute.id(), field);
                    }
                });
            }
        });
        plan.forEachUp(p -> p.forEachExpression(Alias.class, alias -> {
            if (alias.child() instanceof Attribute source && origins.containsKey(source.id())) {
                origins.put(alias.id(), origins.get(source.id()));
            }
        }));
        return origins;
    }

    /**
     * The ids of the collection columns in the rows {@code plan} produces: those {@link #origins} finds, and the columns of a merge
     * that a branch has as a collection column. A merge gives each column an attribute of its own, so those have no origin.
     */
    public static Set<NameId> collectionIds(LogicalPlan plan) {
        Map<NameId, FieldAttribute> origins = valuelessOrigins(plan);
        Set<NameId> ids = new HashSet<>(origins.keySet());
        plan.forEachUp(MergePlan.class, merge -> {
            if (merge.resolved()) {
                for (Attribute column : merge.output()) {
                    boolean collection = merge.children()
                        .stream()
                        .anyMatch(branch -> branch.output().stream().anyMatch(b -> b.name().equals(column.name()) && ids.contains(b.id())));
                    if (collection) {
                        ids.add(column.id());
                    }
                }
            }
        });
        return ids;
    }

    /** The nested path each collection column in the rows {@code plan} produces stands for, by attribute id. */
    public static Map<NameId, String> references(LogicalPlan plan) {
        Map<NameId, String> references = new HashMap<>();
        origins(plan).forEach((id, origin) -> references.put(id, origin.name()));
        return references;
    }

    /** As {@link #references}, for the columns that are copies of the mapped field, not the mapped field itself. */
    public static Map<NameId, String> copies(LogicalPlan plan) {
        Map<NameId, String> copies = new HashMap<>();
        origins(plan).forEach((id, origin) -> {
            if (id.equals(origin.id()) == false) {
                copies.put(id, origin.name());
            }
        });
        return copies;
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
     * Rejects a {@code KEEP} that names the mapped parent of a nested object. A pattern may match it, and then it is left out of the
     * output with the other columns that are not values, but naming it asks for a value it does not have.
     */
    public static void checkNotKeptByName(List<? extends NamedExpression> projections, List<Attribute> output) {
        for (NamedExpression projection : projections) {
            if (projection instanceof UnresolvedAttribute name) {
                for (Attribute column : output) {
                    if (column.name().equals(name.name()) && valueless(column)) {
                        throw new VerificationException(List.of(Failure.fail(projection, notAValue(column.name(), column.name(), false))));
                    }
                }
            }
        }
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
     * attribute itself when its name does not start with one. A column of {@code input} called exactly like a prefix of the name
     * keeps its ordinary meaning, so a collection column never hides a column.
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
                    if (column.name().equals(prefix)) {
                        String path = references.get(column.id());
                        if (path == null || path.equals(prefix)) {
                            return attribute;
                        }
                        return new UnresolvedAttribute(attribute.source(), path + name.substring(end));
                    }
                }
            }
            return attribute;
        };
    }

    /**
     * A name read under a {@code map} column: the column, the mapped field it came from, and the struct field the rest of the name
     * is. PROTOTYPE (map type).
     */
    public record MapRead(Attribute column, FieldAttribute origin, String field) {
        /** The path of the map the column stands for. */
        public String path() {
            return origin.name();
        }

        /** The map column's field: the map's type, which says what the rest of the name reads, and its binding to the mapping. */
        public MapEsField map() {
            return origin.field().map();
        }
    }

    /**
     * The {@code map} column of {@code input} that a leading part of {@code name} is, and the rest. The map is found through the
     * column's id, as {@link #origin} finds it, so a renamed or copied map reads like the original and the original's name stops
     * reading it once no column has it. {@code null} when no leading part of the name is a column, or the column that is one is no
     * map: a column keeps its meaning. PROTOTYPE (map type): projection and consumption both ask this.
     */
    @Nullable
    public static MapRead mapRead(LogicalPlan input, String name) {
        for (int end = name.lastIndexOf('.'); end > 0; end = name.lastIndexOf('.', end - 1)) {
            String prefix = name.substring(0, end);
            for (Attribute column : input.output()) {
                if (column.synthetic() == false && column.name().equals(prefix)) {
                    FieldAttribute origin = origins(input).get(column.id());
                    return origin == null ? null : new MapRead(column, origin, name.substring(end + 1));
                }
            }
        }
        return null;
    }

    /**
     * The ids of the columns of {@code plan} that project the {@code map} at {@code path}, whatever their names: a struct field or a
     * keyed read of an open map, as the field says ({@link EsField#inStructs}), and every {@code RENAME} of one. A copy an
     * {@code EVAL} makes is a column of its own, as a copy of the map is. Another copy of the map, or a column whose name merely starts with the path, is not one.
     * PROTOTYPE (map type): what {@code NESTED_EXPAND} consumes beyond the names under the map's current name.
     */
    public static Set<NameId> projectionsOf(LogicalPlan plan, String path) {
        Set<NameId> ids = new HashSet<>();
        plan.forEachDown(p -> p.output().forEach(column -> {
            if (column instanceof FieldAttribute field
                && field.synthetic() == false
                && field.field().inStructs() != null
                && (field.field().inStructs().path().equals(path) || field.field().inStructs().path().startsWith(path + "."))) {
                ids.add(column.id());
            }
        }));
        // a RENAME, or the name a keyed read is bound under: the same column under another name. An EVAL makes a new column.
        plan.forEachUp(Project.class, project -> project.forEachExpression(Alias.class, alias -> {
            if (alias.child() instanceof Attribute source && ids.contains(source.id())) {
                ids.add(alias.id());
            }
        }));
        return ids;
    }

    /**
     * {@code input} with {@code field}, a projection of the map {@code origin}, added where the map's column flows: to the relation
     * that has {@code origin}, and to each {@link Project} on the way up that keeps a column of that map. A projection of a map
     * travels with the map column, found by id. A {@link ResolvingProject} is left as it is, and so is any plan that does not carry
     * the field on: the caller checks the result's output for it.
     */
    public static LogicalPlan withField(LogicalPlan input, FieldAttribute origin, FieldAttribute field) {
        Set<NameId> mapColumns = new HashSet<>();
        origins(input).forEach((id, o) -> {
            if (o.id().equals(origin.id())) {
                mapColumns.add(id);
            }
        });
        return input.transformUp(p -> {
            if (p.outputSet().contains(field)) {
                return p;
            }
            if (p instanceof EsRelation relation && relation.outputSet().contains(origin)) {
                List<Attribute> attributes = new ArrayList<>(relation.output());
                attributes.add(field);
                return relation.withAttributes(attributes);
            }
            if (p instanceof Project project
                && project instanceof ResolvingProject == false
                && project.child().outputSet().contains(field)
                && project.projections().stream().anyMatch(projection -> mapColumns.contains(projection.id()))) {
                List<NamedExpression> projections = new ArrayList<>(project.projections());
                projections.add(field);
                return project.withProjections(projections);
            }
            return p;
        });
    }

    /** The collection a column of {@code input} called {@code name} stands for, or {@code null}. */
    @Nullable
    public static String referencedPath(LogicalPlan input, String name) {
        FieldAttribute origin = origin(input, name);
        return origin == null ? null : origin.name();
    }

    /**
     * Whether a column of the rows, not a private schema entry or a collection column, has this name. PROTOTYPE (map type): nor a
     * projection of that same struct field, {@code items.sku} as read from the structs of {@code items}, which reads what the name
     * names rather than replacing it.
     */
    public static boolean replacedByColumn(List<Attribute> output, Set<NameId> references, String name) {
        return output.stream()
            .anyMatch(
                column -> column.synthetic() == false
                    && column.name().equals(name)
                    && references.contains(column.id()) == false
                    && projects(column, name) == false
            );
    }

    /** Whether {@code column} is the struct field that {@code name}, a map's path and a field of its struct, names. */
    private static boolean projects(Attribute column, String name) {
        EsField.InStructs in = column instanceof FieldAttribute field ? field.field().inStructs() : null;
        return in != null && in.keyed() == false && in.name().equals(name);
    }

    /**
     * As {@link #origins}, for the {@code map} columns that hold no value of their own: only those stand for a collection and nothing
     * else, so only those are rejected when read as a value and left out of the result.
     */
    public static Map<NameId, FieldAttribute> valuelessOrigins(LogicalPlan plan) {
        Map<NameId, FieldAttribute> valueless = new HashMap<>();
        origins(plan).forEach((id, origin) -> {
            if (valueless(origin)) {
                valueless.put(id, origin);
            }
        });
        return valueless;
    }

    /**
     * Whether a column is a map column: one with a map type, which index resolution gives map columns under the pragma
     * {@code map_type}, or, without it, a {@code nested} column, as on the base.
     */
    private static boolean mapColumn(FieldAttribute field) {
        return field.field().mapType() != null || field.dataType() == DataType.NESTED;
    }

    /** Whether a column is a map column that holds no value of its own: its map type says so, and without one its nested type. */
    private static boolean valueless(Expression column) {
        if (column instanceof FieldAttribute field && mapColumn(field)) {
            MapType type = field.field().mapType();
            return type == null || type.holdsValue() == false;
        }
        return false;
    }
}
