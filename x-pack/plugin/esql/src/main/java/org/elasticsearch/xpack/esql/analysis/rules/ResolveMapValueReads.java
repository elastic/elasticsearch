/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.MapLike;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.ResolvingProject;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What a dotted name means when no column has it, see {@link MapLike}: a read from the value of the most specific map-like column in
 * scope whose name is a prefix of it. {@code RENAME attrs AS a | WHERE a.host == "x"} reads the key {@code host} of {@code a}, and so
 * do a name under a map that a {@code LOOKUP JOIN} or an {@code ENRICH} brought in, a name after a {@code STATS}, and a name above a
 * view or a union.
 * <p>
 * The map in scope answers in every mode of {@code unmapped_fields}, and before it: {@link ResolveUnmapped}, which this rule wraps,
 * leaves a name under a map-like column of the input alone. Only a name with no such map is unmapped. That changes released results
 * of {@code nullify}, where the name was a {@code null}, and of {@code load} and {@code load_all}, where it was read from
 * {@code _source}.
 * <p>
 * Where the map is a field of an index of the command's own {@code FROM}, {@link ResolveUnmapped} reads the child from the index
 * instead, which gives the same and can be pushed down. This rule only acts on a plan that it left unchanged, so it reads from the
 * value what could not be read from an index.
 * <p>
 * Naming a child makes it a column, as naming an unmapped field does under {@code unmapped_fields="load"}: this rule puts an
 * {@code EVAL} with the read under the command that names it, so after {@code WHERE a.host == "x"} the output has {@code a.host}.
 */
public final class ResolveMapValueReads extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

    private final ResolveUnmapped unmapped = new ResolveUnmapped();

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        LogicalPlan afterUnmapped = unmapped.apply(plan, context);
        if (afterUnmapped != plan) {
            return afterUnmapped;
        }
        if (context.configuration() == null || context.configuration().flattenedKeys(context.minimumVersion()) == false) {
            return plan;
        }
        // Top down, so that a command is only looked at when its input was resolved before this pass: the rules before this one had
        // their turn on it, and a name that is left is not one of theirs.
        return plan.transformDown(LogicalPlan.class, p -> p.childrenResolved() && p.resolved() == false ? resolve(p) : p);
    }

    private static LogicalPlan resolve(LogicalPlan plan) {
        if (plan instanceof UnaryPlan unary) {
            LogicalPlan withColumns = withColumns(unary);
            return withColumns == plan && plan instanceof Eval eval ? splitEval(eval) : withColumns;
        }
        return plan;
    }

    /**
     * The fields of one {@code EVAL} are evaluated one after the other, like a chain of {@code EVAL}s, so in
     * {@code EVAL a = attrs, h = a.host} the second field reads from the {@code a} of the first. This splits the {@code EVAL} before
     * the first field that names a child of a column that an earlier field defines. The upper half then names a child of a column of
     * its input, and gets it as any other command does.
     */
    private static LogicalPlan splitEval(Eval eval) {
        List<Attribute> scope = new ArrayList<>(eval.child().output());
        List<Alias> fields = eval.fields();
        for (int i = 0; i < fields.size(); i++) {
            Alias field = fields.get(i);
            if (i > 0) {
                List<Attribute> visible = scope;
                if (field.anyMatch(e -> e instanceof UnresolvedAttribute name && valueRead(name, visible) != null)) {
                    Eval lower = new Eval(eval.source(), eval.child(), fields.subList(0, i));
                    return new Eval(eval.source(), lower, fields.subList(i, fields.size()));
                }
            }
            if (field.resolved()) {
                scope.removeIf(a -> a.name().equals(field.name()));
                scope.add(field.toAttribute());
            }
        }
        return eval;
    }

    /**
     * Makes each child that {@code plan} names a column of its input, under its name.
     */
    private static LogicalPlan withColumns(UnaryPlan plan) {
        List<Attribute> scope = plan.child().output();
        Map<String, Alias> columns = new LinkedHashMap<>();
        plan.forEachExpression(UnresolvedAttribute.class, name -> {
            if (columns.containsKey(name.name()) == false) {
                Expression read = valueRead(name, scope);
                if (read != null) {
                    columns.put(name.name(), new Alias(name.source(), name.name(), read));
                }
            }
        });
        if (columns.isEmpty()) {
            return plan;
        }
        LogicalPlan withColumns = plan.replaceChild(new Eval(plan.source(), plan.child(), List.copyOf(columns.values())));
        if (withColumns instanceof ResolvingProject) {
            // It resolves its command again against its new input, which now has the columns.
            return withColumns;
        }
        return withColumns.transformExpressionsOnly(UnresolvedAttribute.class, name -> {
            Alias column = columns.get(name.name());
            return column == null ? name : column.toAttribute();
        });
    }

    /**
     * The read of {@code name} from the most specific map-like column of {@code scope} whose name is a prefix of it, or {@code null}
     * when a column has that name, when no map-like column is a prefix, or when that column's type has no such child.
     */
    @Nullable
    public static Expression valueRead(UnresolvedAttribute name, List<Attribute> scope) {
        Attribute map = mapColumn(name, scope);
        if (map == null) {
            return null;
        }
        String path = name.name().substring(map.name().length() + 1);
        return MapLike.of(map.dataType()).valueRead(name.source(), map, path);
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
}
