/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapLike;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.ChangePoint;
import org.elasticsearch.xpack.esql.plan.logical.CompoundOutputEval;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.RegexExtract;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedIpLocation;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Makes a dotted name that no column has an expression on the most specific map-like column in scope whose name is a prefix of
 * it, see {@link MapLike}: {@code RENAME attrs AS a | WHERE a.host == "x"} reads the key {@code host} of {@code a}.
 * <p>
 * The name is replaced wherever a command takes an expression, and that adds no column. A command that takes the name of a column,
 * such as {@code KEEP}, does not take a child, and the name stays an unknown column there.
 * <p>
 * A column of the name comes first, and {@code unmapped_fields} last: {@link ResolveUnmapped} leaves a name under a map-like
 * column alone, so it is never nullified and never loaded from {@code _source}.
 */
public final class ResolveChildReads extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        if (mapChildren(context) == false) {
            return plan;
        }
        return plan.transformUp(LogicalPlan.class, p -> p.childrenResolved() && p.resolved() == false ? resolve(p) : p);
    }

    /**
     * Whether a name under a map-like column is a child of it.
     */
    public static boolean mapChildren(AnalyzerContext context) {
        return context.configuration() != null && context.configuration().flattenedKeys(context.minimumVersion());
    }

    /**
     * Whether {@code name}, which {@code plan} could not resolve, is under a map-like column in scope where it is written, and so
     * is not unmapped. The scope is the one that this rule reads in: a field of an {@code EVAL} sees the fields before it, and a
     * grouping of a {@code STATS} hides a column of its name from the aggregates. For a join, a map of either side counts.
     */
    public static boolean isChildOfMapInScope(LogicalPlan plan, UnresolvedAttribute name, AnalyzerContext context) {
        if (mapChildren(context) == false) {
            return false;
        }
        if (plan instanceof Eval eval) {
            List<Attribute> scope = new ArrayList<>(eval.child().output());
            for (Alias field : eval.fields()) {
                if (field.anyMatch(e -> e == name)) {
                    return mapColumn(name, scope) != null;
                }
                if (field.resolved()) {
                    define(scope, field);
                } else if (name.name().startsWith(field.name() + ".")) {
                    // The field is not resolved yet, so whether it is a map is not known. The name is left alone until it is.
                    return true;
                } else {
                    scope.removeIf(a -> a.name().equals(field.name()));
                }
            }
            return false;
        }
        if (plan instanceof Aggregate aggregate) {
            List<Attribute> input = aggregate.child().output();
            return mapColumn(name, isInGrouping(aggregate, name) ? input : withoutGroupings(input, groupingNames(aggregate))) != null;
        }
        for (LogicalPlan child : plan.children()) {
            if (mapColumn(name, child.output()) != null) {
                return true;
            }
        }
        return false;
    }

    private static LogicalPlan resolve(LogicalPlan plan) {
        return switch (plan) {
            case Eval eval -> inEval(eval);
            case Aggregate aggregate -> inAggregate(aggregate);
            // Every name in these commands is in the place of an expression
            case Filter filter -> inExpressions(filter);
            case OrderBy orderBy -> inExpressions(orderBy);
            case RegexExtract regexExtract -> inExpressions(regexExtract);
            case LimitBy limitBy -> inExpressions(limitBy);
            case CompoundOutputEval<?> compoundOutputEval -> inExpressions(compoundOutputEval);
            // These also name the columns they add, which are names of columns and not expressions
            case UnresolvedIpLocation ipLocation -> inExpressions(ipLocation, ipLocation.outputPrefix());
            case Completion completion -> inExpressions(completion, completion.targetField());
            case Rerank rerank -> inExpressions(rerank, rerank.scoreAttribute());
            // The groupings are expressions; the value and the key are names of columns, like the two columns that it adds
            case ChangePoint changePoint -> inExpressions(
                changePoint,
                changePoint.value(),
                changePoint.key(),
                changePoint.targetType(),
                changePoint.targetPvalue()
            );
            // Every other command takes the names of columns, and a child is not a column
            default -> plan;
        };
    }

    /**
     * Replaces every name of a child in the expressions of {@code plan}, except {@code columns}: the names that {@code plan} has in
     * the place of a column, such as the one of the column it adds.
     */
    private static LogicalPlan inExpressions(UnaryPlan plan, Expression... columns) {
        List<Attribute> scope = plan.child().output();
        return plan.transformExpressionsOnly(UnresolvedAttribute.class, name -> {
            for (Expression column : columns) {
                if (column == name) {
                    return name;
                }
            }
            return read(name, scope);
        });
    }

    /**
     * The fields of one {@code EVAL} are evaluated one after the other, like a chain of {@code EVAL}s, so in
     * {@code EVAL a = attrs, h = a.host} the second field reads from the {@code a} of the first.
     * <p>
     * A field that does not resolve, as {@code x} in {@code EVAL x = nope, h = attrs.host}, hides a column of its name from the
     * fields after it, and what it is itself is not known: a name that is it or is under it is left alone. Every other name is
     * read, so that the query fails for the field that is wrong and not for a child after it.
     */
    private static LogicalPlan inEval(Eval eval) {
        List<Attribute> scope = new ArrayList<>(eval.child().output());
        Set<String> unknown = new HashSet<>();
        List<Alias> fields = new ArrayList<>(eval.fields().size());
        boolean changed = false;
        for (Alias field : eval.fields()) {
            Alias withReads = (Alias) field.transformDown(
                UnresolvedAttribute.class,
                name -> isOrIsUnder(name.name(), unknown) ? name : read(name, scope)
            );
            changed |= withReads != field;
            fields.add(withReads);
            if (withReads.resolved()) {
                define(scope, withReads);
                unknown.remove(withReads.name());
            } else {
                scope.removeIf(a -> a.name().equals(withReads.name()));
                unknown.add(withReads.name());
            }
        }
        return changed ? new Eval(eval.source(), eval.child(), fields) : eval;
    }

    private static boolean isOrIsUnder(String name, Set<String> parents) {
        for (String parent : parents) {
            if (name.equals(parent) || name.startsWith(parent + ".")) {
                return true;
            }
        }
        return false;
    }

    /**
     * A grouping that is the name of a child, as in {@code STATS ... BY a.host}, becomes a grouping expression under that name.
     * Every other name of a child is inside a grouping expression or an aggregate function.
     * <p>
     * In an aggregate the name of a grouping means that grouping, and comes before a column of the input, as for any other name.
     * So a name that is the name of a grouping is left to the rule that binds the aggregates to the groupings: in
     * {@code STATS m = MAX(a.env) BY a.env = a.host} the {@code a.env} of the {@code MAX} is the grouping and no child of
     * {@code a}. And a grouping hides a column of its name: in {@code STATS v = VALUES(a.host) BY a = id} there is no map
     * {@code a} for the {@code VALUES} to read from.
     * <p>
     * An {@code INLINE STATS} has each grouping with a name of its own in its aggregates a second time, as in
     * {@code INLINE STATS c = COUNT(*) BY a = a.host}. That copy is the grouping, so the names in it are read like the names in
     * the grouping: from the input, where the map {@code a} is not hidden yet.
     */
    private static LogicalPlan inAggregate(Aggregate aggregate) {
        List<Attribute> scope = aggregate.child().output();
        Map<String, Alias> childGroupings = new HashMap<>();
        Set<String> groupingNames = groupingNames(aggregate);
        Set<NameId> groupingIds = groupingIds(aggregate);
        List<Expression> groupings = new ArrayList<>(aggregate.groupings().size());
        boolean changed = false;
        for (Expression grouping : aggregate.groupings()) {
            Expression withReads;
            if (grouping instanceof UnresolvedAttribute name) {
                Expression read = valueRead(name, scope);
                withReads = read == null ? name : childGroupings.computeIfAbsent(name.name(), n -> new Alias(name.source(), n, read));
            } else {
                withReads = grouping.transformDown(UnresolvedAttribute.class, name -> read(name, scope));
            }
            changed |= withReads != grouping;
            groupings.add(withReads);
        }
        List<Attribute> scopeOfAggregates = withoutGroupings(scope, groupingNames);
        List<NamedExpression> aggregates = new ArrayList<>(aggregate.aggregates().size());
        for (NamedExpression agg : aggregate.aggregates()) {
            NamedExpression withReads = (NamedExpression) (isGrouping(agg, groupingIds)
                ? agg.transformDown(UnresolvedAttribute.class, name -> read(name, scope))
                : agg.transformDown(
                    UnresolvedAttribute.class,
                    name -> groupingNames.contains(name.name()) ? name : read(name, scopeOfAggregates)
                ));
            changed |= withReads != agg;
            aggregates.add(withReads);
        }
        return changed ? aggregate.with(groupings, aggregates) : aggregate;
    }

    /**
     * The names of the groupings that have a name of their own, and of those that are the name of a child, which this rule gives
     * that name. A grouping by a column has the name of that column and hides nothing.
     */
    private static Set<String> groupingNames(Aggregate aggregate) {
        List<Attribute> scope = aggregate.child().output();
        Set<String> names = new HashSet<>();
        for (Expression grouping : aggregate.groupings()) {
            if (grouping instanceof Alias alias) {
                names.add(alias.name());
            } else if (grouping instanceof UnresolvedAttribute name && mapColumn(name, scope) != null) {
                names.add(name.name());
            }
        }
        return names;
    }

    private static Set<NameId> groupingIds(Aggregate aggregate) {
        Set<NameId> ids = new HashSet<>();
        for (Expression grouping : aggregate.groupings()) {
            if (grouping instanceof Alias alias) {
                ids.add(alias.id());
            }
        }
        return ids;
    }

    /** Whether {@code aggregate} is a grouping that the aggregates have a second time, which they do under the id of the grouping. */
    private static boolean isGrouping(NamedExpression aggregate, Set<NameId> groupingIds) {
        return aggregate instanceof Alias alias && groupingIds.contains(alias.id());
    }

    /** Whether {@code name} is written in a grouping of {@code aggregate}, or in the copy of one in its aggregates. */
    private static boolean isInGrouping(Aggregate aggregate, UnresolvedAttribute name) {
        for (Expression grouping : aggregate.groupings()) {
            if (grouping.anyMatch(e -> e == name)) {
                return true;
            }
        }
        Set<NameId> groupingIds = groupingIds(aggregate);
        for (NamedExpression agg : aggregate.aggregates()) {
            if (isGrouping(agg, groupingIds) && agg.anyMatch(e -> e == name)) {
                return true;
            }
        }
        return false;
    }

    private static List<Attribute> withoutGroupings(List<Attribute> scope, Set<String> groupingNames) {
        return scope.stream().filter(a -> groupingNames.contains(a.name()) == false).toList();
    }

    private static void define(List<Attribute> scope, Alias field) {
        scope.removeIf(a -> a.name().equals(field.name()));
        scope.add(field.toAttribute());
    }

    private static Expression read(UnresolvedAttribute name, List<Attribute> scope) {
        Expression read = valueRead(name, scope);
        return read == null ? name : read;
    }

    /**
     * The read of {@code name} from the most specific map-like column of {@code scope} whose name is a prefix of it, or {@code null}
     * when a column has that name, when no map-like column is a prefix, or when that column's type has no such child.
     */
    @Nullable
    private static Expression valueRead(UnresolvedAttribute name, List<Attribute> scope) {
        Attribute map = mapColumn(name, scope);
        if (map == null) {
            return null;
        }
        String path = name.name().substring(map.name().length() + 1);
        // The map was picked because its type has this child
        DataType childType = MapLike.of(map.dataType()).childType(path);
        return new ChildRead(name.source(), map, path, childType);
    }

    /**
     * The column that {@code name} is read from: the most specific map-like column of {@code scope} whose name is a prefix of it and
     * whose type has such a child. {@code null} when a column of {@code scope} has that name, or when there is no such map.
     */
    @Nullable
    private static Attribute mapColumn(UnresolvedAttribute name, List<Attribute> scope) {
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
                if (MapLike.isMapLike(column.dataType()) && MapLike.of(column.dataType()).childType(path) != null) {
                    return column;
                }
            }
        }
        return null;
    }
}
