/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.MapEsField;
import org.elasticsearch.xpack.esql.core.type.MapType;
import org.elasticsearch.xpack.esql.core.type.StructFieldEsField;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * PROTOTYPE (map type, pragma {@code map_type}). Binds a name under a {@code map} column, {@code items.sku} or {@code attrs._key}, to a
 * field of the relation: a {@link FieldAttribute} whose {@link StructFieldEsField} says which map and which struct field it reads.
 * Field extraction loads it like any other field, on the data node, after a {@code LIMIT} or {@code TopN}, once per map for all its
 * fields. The same rule for every kind: it asks the projection rule what the name reads from the column's map type ({@link
 * MapProjection}), never which
 * kind the map is.
 * <ul>
 *   <li>The map is found through the column's id ({@link NestedReference#mapRead}), so {@code RENAME items AS o | KEEP o.sku} reads
 *       {@code items.sku}, and {@code items.sku} no longer does once no column is {@code items}.</li>
 *   <li>A name the map does not have stays unresolved: {@code items.nope} is an unknown column.</li>
 *   <li>Precedence: a column of that exact name wins, as a later definition does everywhere else.</li>
 * </ul>
 * Runs while the command's names are still unresolved. The field is added where the map column flows
 * ({@link NestedReference#withField}), and a {@link Project} below the command adds it to the command's input.
 */
public final class BindMapProjection {
    private BindMapProjection() {}

    public static LogicalPlan scope(LogicalPlan plan, Configuration configuration, TransportVersion minimumVersion) {
        if (configuration.pragmas().mapType() == false
            // every node must read a struct field and the map type it projects
            || minimumVersion.supports(MapType.VERSION) == false
            || plan.children().size() != 1
            || plan instanceof NestedExpand) {
            return plan;
        }
        Set<String> names = new LinkedHashSet<>();
        plan.forEachExpression(UnresolvedAttribute.class, u -> names.add(u.name()));
        if (names.isEmpty()) {
            return plan;
        }
        LogicalPlan input = plan.children().getFirst();
        Set<String> columns = new HashSet<>();
        input.output().forEach(a -> {
            if (a.synthetic() == false) {
                columns.add(a.name());
            }
        });
        // A name under an open map is its key only where every node reads keys, as an index-resolved key column is
        boolean keys = configuration.flattenedKeys(minimumVersion);
        LogicalPlan withFields = input;
        List<NamedExpression> fields = new ArrayList<>();
        for (String name : names) {
            NestedReference.MapRead read = columns.contains(name) ? null : NestedReference.mapRead(input, name);
            MapEsField map = read == null ? null : read.map();
            MapProjection.Read projected = map == null ? null : MapProjection.of(map.type(), read.field());
            StructFieldEsField field = projected == null ? null : MapProjection.bind(map, projected);
            if (field == null
                || (field.inStructs().keyed() && keys == false)
                || map.readableBy(minimumVersion) == false
                || NestedRowChecks.fromLookupIndex(input, read.origin().id())
                || NestedRowChecks.aggregateBelow(input) != null
                || underAnExpandedMap(input, field.inStructs().path())) {
                continue;
            }
            FieldAttribute attribute = field.inStructs().keyed()
                ? keyedRead(plan, withFields, field)
                : structField(plan, withFields, name, field);
            LogicalPlan carried = NestedReference.withField(withFields, read.origin(), attribute);
            if (carried.outputSet().contains(attribute) == false) {
                // the field does not travel with the map column here (a merge, a ResolvingProject): the name stays unresolved
                continue;
            }
            withFields = carried;
            fields.add(name.equals(attribute.name()) ? attribute : new Alias(plan.source(), name, attribute));
        }
        if (fields.isEmpty()) {
            return plan;
        }
        List<NamedExpression> projections = new ArrayList<>(input.output());
        projections.addAll(fields);
        return plan.replaceChildren(List.of(new Project(plan.source(), withFields, projections)));
    }

    /**
     * Whether a {@code NESTED_EXPAND} in {@code input} expanded a map the map at {@code path} is under. Its rows then keep the row's
     * document, not the outer struct's, so the inner map's structs read from there would be those of every outer struct of the row.
     */
    private static boolean underAnExpandedMap(LogicalPlan input, String path) {
        return input.anyMatch(p -> p instanceof NestedExpand expand && expand.bound() && path.startsWith(expand.path() + "."));
    }

    /**
     * The struct field {@code field} under the name {@code name}: an id of its own for each binding, unless the plan below already
     * binds that same field under that same name (a {@code NESTED_EXPAND} consumed it above, and the name reads it again through
     * another copy of the map), which is then read again rather than given a second column of the same name.
     */
    private static FieldAttribute structField(LogicalPlan plan, LogicalPlan input, String name, StructFieldEsField field) {
        FieldAttribute[] existing = new FieldAttribute[1];
        input.forEachExpressionDown(FieldAttribute.class, f -> {
            if (f.name().equals(name) && field.inStructs().equals(f.field().inStructs())) {
                existing[0] = f;
            }
        });
        if (existing[0] != null) {
            return existing[0];
        }
        return new FieldAttribute(plan.source(), null, null, name, field, Nullability.TRUE, new NameId(), false);
    }

    /**
     * The read of the value under one name of an open map, {@code attrs.color}: a projection of the map like a struct field
     * ({@link EsField.InStructs#keyed}), whose values the row's document holds at {@link EsField.InStructs#name}, the map's keyed
     * field. The attribute has that name, which pushdown and the shard's statistics go by, whatever the name the query reads it
     * under; a renamed map reads it through an {@link Alias}. One key is one field of the relation: a read of the same key the plan
     * already has, the property says which, is read again.
     */
    private static FieldAttribute keyedRead(LogicalPlan plan, LogicalPlan input, StructFieldEsField field) {
        EsField.InStructs key = field.inStructs();
        FieldAttribute[] existing = new FieldAttribute[1];
        input.forEachExpressionDown(FieldAttribute.class, f -> {
            if (key.equals(f.field().inStructs())) {
                existing[0] = f;
            }
        });
        if (existing[0] != null) {
            return existing[0];
        }
        return new FieldAttribute(plan.source(), key.path(), null, key.name(), field, Nullability.TRUE, new NameId(), false);
    }
}
