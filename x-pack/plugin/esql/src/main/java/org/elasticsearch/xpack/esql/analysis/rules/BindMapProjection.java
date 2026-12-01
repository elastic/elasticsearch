/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.StructFieldEsField;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * PROTOTYPE (map type, pragma {@code map_type}). Binds a name under a {@code map} column that is a field of the map's struct
 * schema, {@code items.sku} or {@code attrs._key}, to a field of the relation: a {@link FieldAttribute} over the schema's leaf whose
 * {@link StructFieldEsField} says which map and which struct field it reads. Field extraction loads it like any other field, on the
 * data node, after a {@code LIMIT} or {@code TopN}, once per map for all its fields. The same rule for every kind: it asks the struct
 * schema whether the name is one of its fields, never which kind the map is.
 * <ul>
 *   <li>The map is found through the column's id ({@link NestedReference#mapRead}), so {@code RENAME items AS o | KEEP o.sku} reads
 *       {@code items.sku}, and {@code items.sku} no longer does once no column is {@code items}.</li>
 *   <li>A name the schema does not have stays unresolved: {@code items.nope} is an unknown column, and {@code attrs.color} stays the
 *       open-name read it is today.</li>
 *   <li>Precedence: a column of that exact name wins, as a later definition does everywhere else.</li>
 * </ul>
 * Runs while the command's names are still unresolved, as {@link BindNestedAny#scope} does, because name resolution skips the
 * private schema's synthetic attributes. It puts a {@link Project} below the command that adds the fields to its input.
 */
public final class BindMapProjection {
    private BindMapProjection() {}

    public static LogicalPlan scope(
        LogicalPlan plan,
        List<Attribute> childrenOutput,
        Configuration configuration,
        TransportVersion minimumVersion
    ) {
        if (configuration.pragmas().mapType() == false
            // every node must read a struct field, as NESTED_EXPAND requires (resolveNestedExpand)
            || minimumVersion.supports(NestedExpand.VERSION) == false
            || plan.children().size() != 1
            || plan instanceof NestedExpand) {
            return plan;
        }
        Set<String> names = new LinkedHashSet<>();
        plan.forEachExpression(UnresolvedAttribute.class, u -> names.add(u.name()));
        if (names.isEmpty()) {
            return plan;
        }
        Map<String, FieldAttribute> scoped = new HashMap<>();
        Set<String> columns = new HashSet<>();
        Set<String> collections = new HashSet<>();
        for (Attribute attribute : childrenOutput) {
            if (attribute instanceof FieldAttribute field && field.field() instanceof NestedScopeField scope) {
                scoped.put(field.name(), field);
                if (scope.kind() == NestedScopeField.Kind.COLLECTION) {
                    collections.add(scope.path());
                }
            } else if (attribute.synthetic() == false) {
                columns.add(attribute.name());
            }
        }
        // A name under an open map is its key only where every node reads keys, as an index-resolved key column is
        boolean keys = configuration.flattenedKeys(minimumVersion);
        LogicalPlan input = plan.children().getFirst();
        List<NamedExpression> fields = new ArrayList<>();
        Map<EsField.InStructs, FieldAttribute> keyed = new HashMap<>();
        for (String name : names) {
            NestedReference.MapRead read = columns.contains(name) ? null : NestedReference.mapRead(input, name);
            if (read == null) {
                continue;
            }
            FieldAttribute leaf = scoped.get(NestedScopeField.schemaName(read.path(), read.field()));
            FieldAttribute map = scoped.get(NestedScopeField.PREFIX + read.path());
            // A struct that holds names, an open map, has a value under every name it does not declare: the value of that key
            NestedScopeField open = leaf == null && keys && map != null && map.field() instanceof NestedScopeField scope ? scope : null;
            FieldAttribute bound = open != null && open.openValue() != null ? map : leaf;
            if (bound == null) {
                continue;
            }
            NestedScopeField schema = (NestedScopeField) bound.field();
            EsField value = open != null ? schema.openValue() : schema.leaf();
            DataType type = value == null ? DataType.UNSUPPORTED : value.getDataType();
            if (schema.kind() != (open != null ? NestedScopeField.Kind.COLLECTION : NestedScopeField.Kind.VALUE)
                || schema.path().equals(read.path()) == false
                || schema.conflict() != null
                || type == DataType.UNSUPPORTED
                // one nesting level, as for NESTED_EXPAND
                || collections.stream().anyMatch(parent -> read.path().startsWith(parent + "."))
                || NestedRowChecks.fromLookupIndex(input, bound.id())
                || NestedRowChecks.aggregateBelow(input) != null) {
                continue;
            }
            if (open != null) {
                fields.add(keyedRead(plan, input, name, new EsField.InStructs(read.path(), read.field(), true), type, keyed));
                continue;
            }
            StructFieldEsField field = new StructFieldEsField(read.field(), type, read.path(), read.field());
            // An id of its own for each binding; HideNestedScopeFields puts the field where the leaf it reads is, the relation too
            fields.add(new FieldAttribute(plan.source(), null, null, name, field, bound.nullable(), new NameId(), false));
        }
        if (fields.isEmpty()) {
            return plan;
        }
        List<NamedExpression> projections = new ArrayList<>(input.output());
        projections.addAll(fields);
        return plan.replaceChildren(List.of(new Project(plan.source(), input, projections)));
    }

    /**
     * The read of the value under one name of an open map, {@code attrs.color}, under the name {@code name}: a projection of the map
     * like a struct field ({@link EsField.InStructs#keyed}), whose values the row's document holds at {@link EsField.InStructs#name},
     * the map's keyed field, so the shard reads and queries it as it does today and its pushdown stays. A renamed map reads it under
     * the name the query gives, as a rename of that field. One key is one field of the relation: a read of the same key the plan
     * already has, the property says which, is read again. HideNestedScopeFields puts the field where the map's schema is.
     */
    private static NamedExpression keyedRead(
        LogicalPlan plan,
        LogicalPlan input,
        String name,
        EsField.InStructs in,
        DataType type,
        Map<EsField.InStructs, FieldAttribute> keyed
    ) {
        FieldAttribute field = keyed.computeIfAbsent(in, key -> {
            FieldAttribute[] existing = new FieldAttribute[1];
            input.forEachExpressionDown(FieldAttribute.class, f -> {
                if (key.equals(f.field().inStructs())) {
                    existing[0] = f;
                }
            });
            if (existing[0] != null) {
                return existing[0];
            }
            StructFieldEsField read = new StructFieldEsField(key.field(), type, key);
            return new FieldAttribute(plan.source(), key.path(), null, key.name(), read, Nullability.TRUE, new NameId(), false);
        });
        return name.equals(field.name()) ? field : new Alias(plan.source(), name, field);
    }
}
