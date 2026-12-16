/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapValueRead;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.AntiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinConfig;
import org.elasticsearch.xpack.esql.plan.logical.join.MarkJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SemiJoin;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

/**
 * What a dotted name that no column has means under a map-like column, see {@link MapLike}: an expression on the most specific
 * map-like column in scope whose name is a prefix of it. {@code RENAME attrs AS a | WHERE a.host == "x"} reads the key
 * {@code host} of {@code a}.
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
     * The left side of {@code IN (subquery)} is the key of a join, and a key is a column. So a child there is read into a column
     * below the join, as a constant on the left side is, and the key is that column. The column is synthetic and is not part of the
     * output of the query.
     */
    public static AbstractInSubqueryJoin inSubqueryJoin(AbstractInSubqueryJoin join) {
        List<Attribute> scope = join.left().output();
        List<Alias> reads = new ArrayList<>();
        List<Attribute> leftFields = new ArrayList<>(join.config().leftFields().size());
        for (Attribute field : join.config().leftFields()) {
            Expression read = field instanceof UnresolvedAttribute name ? read(name, scope) : null;
            if (read == null) {
                leftFields.add(field);
            } else {
                String column = Attribute.rawTemporaryName("child", field.name(), Integer.toString(reads.size()));
                Alias alias = new Alias(field.source(), column, read, null, true);
                reads.add(alias);
                leftFields.add(alias.toAttribute());
            }
        }
        if (reads.isEmpty()) {
            return join;
        }
        LogicalPlan left = new Eval(join.source(), join.left(), reads);
        JoinConfig config = new JoinConfig(join.config().type(), leftFields, join.config().rightFields(), join.config().joinOnConditions());
        return switch (join) {
            case MarkJoin mark -> new MarkJoin(mark.source(), left, mark.right(), config, mark.markAttribute());
            case AntiJoin anti -> new AntiJoin(anti.source(), left, anti.right(), config);
            case SemiJoin semi -> new SemiJoin(semi.source(), left, semi.right(), config);
            default -> throw new IllegalStateException("unexpected join for IN (subquery) [" + join.getClass().getSimpleName() + "]");
        };
    }

    /**
     * {@code name} with the error of a child that cannot be read because of a type conflict, see {@link #conflictedMapColumn}, or
     * {@code null} if there is no such conflict.
     */
    @Nullable
    public static UnresolvedAttribute typeConflict(UnresolvedAttribute name, List<Attribute> scope) {
        Attribute conflicted = conflictedMapColumn(name, scope);
        if (conflicted == null) {
            return null;
        }
        String message = "Cannot read ["
            + name.name()
            + "] from ["
            + conflicted.name()
            + "], which has conflicting types "
            + new TreeSet<>(conflictingTypes(conflicted));
        // The message is only replaced once, or the plan would change in every pass
        return message.equals(name.unresolvedMessage()) ? name : name.withUnresolvedMessage(message);
    }

    /**
     * The read of {@code name} from the most specific map-like column of {@code scope} whose name is a prefix of it, or {@code null}
     * when a column has that name, when no map-like column is a prefix, or when that column's type has no such child.
     */
    @Nullable
    public static Expression read(UnresolvedAttribute name, List<Attribute> scope) {
        Attribute map = mapColumn(name, scope);
        if (map == null) {
            return null;
        }
        String path = name.name().substring(map.name().length() + 1);
        return new MapValueRead(name.source(), map, path);
    }

    /**
     * The column that {@code name} is read from: the most specific map-like column of {@code scope} whose name is a prefix of it and
     * whose type has such a child. {@code null} when a column of {@code scope} has that name, or when there is no such map.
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
                MapLike type = MapLike.of(column.dataType());
                if (type != null && type.childType(path) != null) {
                    return column;
                }
            }
        }
        return null;
    }

    /**
     * The column that {@code name} would be read from if its type did not conflict: the most specific column of {@code scope} whose
     * name is a prefix of it and that is map-like in some indices and of another type in others. {@code null} when a column of
     * {@code scope} has that name, when a map-like column answers the name, or when there is no such conflict.
     */
    @Nullable
    public static Attribute conflictedMapColumn(UnresolvedAttribute name, List<Attribute> scope) {
        String full = name.name();
        if (full.indexOf('.') < 0 || name.qualifier() != null || mapColumn(name, scope) != null) {
            return null;
        }
        for (Attribute column : scope) {
            if (column.synthetic() == false && column.name().equals(full)) {
                return null;
            }
        }
        for (int dot = full.lastIndexOf('.'); dot > 0; dot = full.lastIndexOf('.', dot - 1)) {
            String prefix = full.substring(0, dot);
            for (Attribute column : scope) {
                if (column.synthetic() || column.name().equals(prefix) == false) {
                    continue;
                }
                List<String> types = conflictingTypes(column);
                if (types.size() > 1 && types.stream().anyMatch(t -> MapLike.of(DataType.fromTypeName(t)) != null)) {
                    return column;
                }
            }
        }
        return null;
    }

    /**
     * The names of the types that the indices map {@code column} as, when they do not agree.
     */
    private static List<String> conflictingTypes(Attribute column) {
        if (column instanceof FieldAttribute field && field.field() instanceof TypeConflictedField conflicted) {
            return List.copyOf(conflicted.getTypesToIndices().keySet());
        }
        if (column instanceof UnsupportedAttribute unsupported) {
            return unsupported.originalTypes();
        }
        return List.of();
    }
}
