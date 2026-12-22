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
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapLike;

import java.util.List;

/**
 * What a dotted name that no column has means under a map-like column, see {@link MapLike}: an expression on the most specific
 * map-like column in scope whose name is a prefix of it. {@code RENAME attrs AS a | WHERE a.host == "x"} reads the key
 * {@code host} of {@code a}.
 * <p>
 * A column that is map-like in some indices and of another type in others answers the name too: the column cannot be used while
 * its types conflict, and neither can a name under it. Otherwise {@code unmapped_fields} would decide for the name until the
 * conflict is gone, and the name would mean something else afterwards. A column of the name still comes first, also a key under
 * such a column that the index resolver made a column.
 * <p>
 * {@link Analyzer.ResolveRefs} asks for the read where a command takes an expression and no column has the name. A command that
 * takes the name of a column, such as {@code KEEP}, does not take a child, and the name stays an unknown column there, in every
 * mode of {@code unmapped_fields}: a name that a map-like column answers is never an unmapped field.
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
     * Under a column whose types conflict, this is that column, which the verifier rejects like any other use of it.
     */
    @Nullable
    public static Expression read(UnresolvedAttribute name, List<Attribute> scope) {
        Attribute map = mapColumn(name, scope);
        if (map == null) {
            return null;
        }
        String path = name.name().substring(map.name().length() + 1);
        UnsupportedAttribute conflicted = conflicted(map, path);
        if (conflicted != null) {
            return conflicted.withLocation(name.source());
        }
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
        Attribute answer = answer(name, scope);
        return answer == null || answer instanceof UnresolvedAttribute || answer.name().equals(name.name()) ? null : answer;
    }

    /**
     * Whether {@code name} is the child of a map-like column of {@code scope}, or may turn out to be one. Unlike for
     * {@link #mapColumn}, {@code scope} may hold names that are not resolved yet, as {@link UnresolvedAttribute}s: what such a name
     * is, or what is under it, is only known once it is resolved, so it may be a child until then.
     */
    public static boolean mayBeChild(UnresolvedAttribute name, List<Attribute> scope) {
        Attribute answer = answer(name, scope);
        return answer != null && (answer instanceof UnresolvedAttribute || answer.name().equals(name.name()) == false);
    }

    /**
     * What answers {@code name} in {@code scope}: the column of that name, or else the most specific column whose name is a prefix
     * of it and that is map-like with such a child, in all indices or in some of the indices whose types for it conflict, or not
     * resolved yet. {@code null} if nothing does.
     */
    @Nullable
    private static Attribute answer(UnresolvedAttribute name, List<Attribute> scope) {
        String full = name.name();
        if (full.indexOf('.') < 0 || name.qualifier() != null) {
            return null;
        }
        for (Attribute column : scope) {
            if (column.synthetic() == false && column.name().equals(full)) {
                return column;
            }
        }
        for (int dot = full.lastIndexOf('.'); dot > 0; dot = full.lastIndexOf('.', dot - 1)) {
            String prefix = full.substring(0, dot);
            String path = full.substring(dot + 1);
            for (Attribute column : scope) {
                if (column.synthetic() || column.name().equals(prefix) == false) {
                    continue;
                }
                if (column instanceof UnresolvedAttribute || hasChild(column.dataType(), path) || conflicted(column, path) != null) {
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
     * {@code column} as the unsupported column that it is while its types conflict, if one of them is map-like and has the child
     * {@code path}. Else {@code null}.
     */
    @Nullable
    private static UnsupportedAttribute conflicted(Attribute column, String path) {
        // A field that is only unmapped in some indices has the type of the others, and is not flagged
        if (column.dataType() == DataType.UNSUPPORTED
            && column instanceof FieldAttribute field
            && field.flagTypeConflicts() instanceof UnsupportedAttribute unsupported) {
            List<String> types = unsupported.originalTypes();
            if (types.size() > 1 && types.stream().anyMatch(type -> hasChild(DataType.fromTypeName(type), path))) {
                return unsupported;
            }
        }
        return null;
    }
}
