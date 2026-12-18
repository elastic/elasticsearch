/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapLike;

import java.util.Collection;
import java.util.List;

/**
 * What a dotted name that no column has means under a map-like column, see {@link MapLike}: an expression on the most specific
 * map-like column in scope whose name is a prefix of it. {@code RENAME attrs AS a | WHERE a.host == "x"} reads the key
 * {@code host} of {@code a}.
 * <p>
 * A column that is map-like in some indices and of another type in others answers the name too: the column cannot be used while
 * its types conflict, and neither can a name under it. Otherwise {@code unmapped_fields} would decide for the name until the
 * conflict is gone, and the name would mean something else afterwards.
 * <p>
 * {@link Analyzer.ResolveRefs} asks for the read where a command takes an expression and no column has the name. A command that
 * takes the name of a column, such as {@code KEEP}, does not take a child, and the name stays an unknown column there.
 */
public final class ChildReads {

    private ChildReads() {}

    /**
     * Whether a name under a map-like column is a child of it.
     */
    public static boolean enabled(AnalyzerContext context) {
        return context.configuration() != null && context.configuration().flattenedKeys(context.minimumVersion());
    }

    /**
     * The read of {@code name} from the column that {@link #mapColumn} picks in {@code scope}, or {@code null} if it picks none.
     * Under a column whose types conflict, this is an unsupported column of that name with the error of the conflict.
     */
    @Nullable
    public static Expression read(UnresolvedAttribute name, List<Attribute> scope) {
        Attribute map = mapColumn(name, scope);
        if (map == null) {
            return null;
        }
        if (MapLike.isMapLike(map.dataType()) == false) {
            // Only a field has conflicting types, and flagging them makes it the unsupported column with the error of the conflict
            UnsupportedAttribute conflicted = (UnsupportedAttribute) ((FieldAttribute) map).flagTypeConflicts();
            return new UnsupportedAttribute(name.source(), name.name(), conflicted.field(), conflicted.unresolvedMessage());
        }
        String path = name.name().substring(map.name().length() + 1);
        // The map was picked because its type has this child
        DataType childType = MapLike.of(map.dataType()).childType(path);
        return new ChildRead(name.source(), map, path, childType);
    }

    /**
     * The column that {@code name} is read from: the most specific column of {@code scope} whose name is a prefix of it and whose
     * type is map-like and has such a child, in all indices or in some of the indices whose types for it conflict. {@code null} when
     * a column of {@code scope} has that name, or when there is no such map.
     */
    @Nullable
    public static Attribute mapColumn(UnresolvedAttribute name, List<Attribute> scope) {
        String full = name.name();
        if (full.indexOf('.') < 0 || name.qualifier() != null) {
            return null;
        }
        for (Attribute column : scope) {
            if (column.synthetic() == false && column.name().equals(full)) {
                return null;
            }
        }
        for (int dot = full.lastIndexOf('.'); dot > 0; dot = full.lastIndexOf('.', dot - 1)) {
            String prefix = full.substring(0, dot);
            String path = full.substring(dot + 1);
            for (Attribute column : scope) {
                if (column.synthetic() || column.name().equals(prefix) == false) {
                    continue;
                }
                Collection<String> conflicting = conflictingTypes(column);
                if (hasChild(column.dataType(), path) || conflicting.stream().anyMatch(t -> hasChild(DataType.fromTypeName(t), path))) {
                    return column;
                }
            }
        }
        return null;
    }

    private static boolean hasChild(@Nullable DataType type, String path) {
        return type != null && MapLike.isMapLike(type) && MapLike.of(type).childType(path) != null;
    }

    /**
     * The names of the types that the indices map {@code column} as when they do not agree, else none.
     */
    private static Collection<String> conflictingTypes(Attribute column) {
        Collection<String> types = List.of();
        if (column instanceof UnsupportedAttribute unsupported) {
            types = unsupported.originalTypes();
        } else if (column instanceof FieldAttribute field && field.field() instanceof TypeConflictedField conflicted) {
            types = conflicted.getTypesToIndices().keySet();
        }
        return types.size() > 1 ? types : List.of();
    }
}
