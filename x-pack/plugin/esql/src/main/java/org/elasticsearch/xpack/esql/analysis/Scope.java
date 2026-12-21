/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.xpack.esql.analysis.rules.ViewUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedTimestamp;
import org.elasticsearch.xpack.esql.expression.NamedExpressions;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapLike;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.ResolvingProject;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * What a name can refer to at one place in a command: the columns of the input and the names that the command itself defines
 * before that place. {@link Analyzer.ResolveRefs} resolves the names of a command against its scopes, and builds them here, so
 * that another rule that has to know what a name in a command refers to walks the command with
 * {@link #forEachName} and does not repeat how each command scopes its names. What a name means in a
 * scope is one question, {@link #meaning}, so that no caller has the order of the answers for itself.
 * <p>
 * The scope of something that is no command is {@link #of} its columns: that of one branch of a union, say, to ask what
 * the name of a column of another branch means in it.
 * <p>
 * A name that the command defines with an expression that is not resolved yet is <em>pending</em>: what it is, and what is under
 * it, is only known once it is resolved. It is a name of the command all the same, and so it is never a name that nothing answers,
 * also when its expression cannot be resolved at all.
 * <p>
 * Whether a name under a map-like column is a child of it, see {@link ChildReads#enabled}, is said once, where the scope is built,
 * so that what asks for the meaning of a name does not have to know. A place that takes the name of a column and never a child
 * does not ask for the meaning: it looks up the column.
 */
public final class Scope {

    private final boolean children;
    private final List<Attribute> columns;
    /**
     * The column that has a name: one of {@link #columns}, or for a RENAME one of its input, see {@link #rename}. Built when it
     * is first asked, see {@link #byName()}: a command whose names are all columns resolves them without it.
     */
    private Map<String, Attribute> byName;
    /**
     * The {@link #columns} that are not synthetic, by their name and in their order. This is what the child of a name is looked
     * up in, one lookup per prefix of the name, and what a name is resolved against in a command with many columns or names,
     * so that neither depends on how many columns and names there are. Built when it is first asked, see
     * {@link #columnsByName()}, and kept up with the columns from then on.
     */
    private Map<String, List<Attribute>> columnsByName;
    private final List<Attribute> defined = new ArrayList<>();
    private final Set<String> pending = new HashSet<>();

    private Scope(List<Attribute> columns, boolean children) {
        this.columns = columns;
        this.children = children;
    }

    /**
     * The scope at the start of a command: its input.
     *
     * @param children whether a name under a map-like column is a child of it, see {@link ChildReads#enabled}
     */
    public static Scope of(List<Attribute> input, boolean children) {
        return new Scope(new ArrayList<>(input), children);
    }

    /**
     * The scopes of the inputs of {@code plan}, one per input, for a command that resolves a name against one of them. An input
     * that is a scope of its own is left out, see {@link #isOtherScope}.
     *
     * @param children whether a name under a map-like column is a child of it, see {@link ChildReads#enabled}
     */
    public static List<Scope> ofInputs(LogicalPlan plan, boolean children) {
        List<Scope> inputs = new ArrayList<>(plan.children().size());
        for (int i = 0; i < plan.children().size(); i++) {
            if (isOtherScope(plan, i) == false) {
                inputs.add(of(plan.children().get(i).output(), children));
            }
        }
        return inputs;
    }

    private Map<String, Attribute> byName() {
        if (byName == null) {
            byName = new HashMap<>();
            for (Attribute column : columns) {
                byName.putIfAbsent(column.name(), column);
            }
        }
        return byName;
    }

    /**
     * The {@link #columns()} that are not synthetic, by their name and in their order: an index to resolve a name against in
     * place of going through the columns. Several columns of one name are an ambiguous name. The index changes with the scope.
     */
    public Map<String, List<Attribute>> columnsByName() {
        if (columnsByName == null) {
            columnsByName = new HashMap<>();
            for (Attribute column : columns) {
                index(column);
            }
        }
        return columnsByName;
    }

    /** Called for a column that is added to {@link #columns}, once {@link #columnsByName} is built. */
    private void index(Attribute column) {
        if (column.synthetic() == false) {
            columnsByName.computeIfAbsent(column.name(), name -> new ArrayList<>(1)).add(column);
        }
    }

    /** Called for a column that is removed from {@link #columns}. */
    private void removeFromIndex(Attribute column) {
        List<Attribute> sameName = columnsByName == null ? null : columnsByName.get(column.name());
        if (sameName != null) {
            sameName.removeIf(indexed -> indexed == column);
            if (sameName.isEmpty()) {
                columnsByName.remove(column.name());
            }
        }
    }

    /**
     * The scope of the aggregates of a {@code STATS} that has this scope as its input: its groupings, then its input. The last
     * grouping of a name is what the name means. A grouping that is not resolved yet is pending, and hides the groupings before it
     * and the column of the input that have its name, so that an aggregate does not bind to one of them and miss the grouping once
     * it resolves.
     */
    public Scope ofAggregates(List<Expression> groupings) {
        List<Attribute> resolved = new ArrayList<>(groupings.size());
        Set<String> resolvedNames = new HashSet<>();
        Set<String> unresolved = new HashSet<>();
        for (int i = groupings.size() - 1; i >= 0; i--) {
            Attribute grouping = Expressions.attribute(groupings.get(i));
            if (grouping != null) {
                if (grouping.resolved()) {
                    if (unresolved.contains(grouping.name()) == false) {
                        resolved.add(grouping);
                        resolvedNames.add(grouping.name());
                    }
                } else if (resolvedNames.contains(grouping.name()) == false) {
                    unresolved.add(grouping.name());
                }
            }
        }
        Collections.reverse(resolved);
        List<Attribute> visibleInput = new ArrayList<>(columns);
        visibleInput.removeIf(column -> unresolved.contains(column.name()));
        Scope scope = new Scope(new ArrayList<>(NamedExpressions.mergeOutputAttributes(resolved, visibleInput)), children);
        scope.defined.addAll(resolved);
        scope.pending.addAll(unresolved);
        return scope;
    }

    /**
     * Walks the names that are not resolved in the expressions of {@code plan}, in the order of the command, and hands each one
     * with the scopes that {@code plan} resolves it in: one, or one per input for a command with several inputs, which resolves a
     * name against one of them. The scopes are those at the place of the name and change as the walk goes on, so {@code action} has
     * to ask them what it wants to know right away.
     *
     * @param children whether a name under a map-like column is a child of it, see {@link ChildReads#enabled}
     */
    public static void forEachName(LogicalPlan plan, boolean children, BiConsumer<UnresolvedAttribute, List<Scope>> action) {
        if (plan.expressions().stream().noneMatch(e -> e.anyMatch(UnresolvedAttribute.class::isInstance))) {
            return;
        }
        if (plan instanceof Eval eval) {
            forEachNameOfFields(of(eval.child().output(), children), eval.fields(), action);
        } else if (plan instanceof Row row) {
            forEachNameOfFields(of(List.of(), children), row.fields(), action);
        } else if (plan instanceof Aggregate aggregate) {
            forEachNameOfAggregate(aggregate, of(aggregate.child().output(), children), action);
        } else if (plan instanceof ResolvingProject project && project.kind() == ResolvingProject.Kind.RENAME) {
            forEachNameOfRename(project, children, action);
        } else {
            List<Scope> inputs = ofInputs(plan, children);
            for (Expression expression : plan.expressions()) {
                expression.forEachUp(UnresolvedAttribute.class, name -> action.accept(name, inputs));
            }
        }
    }

    /** A field of an {@code EVAL} or {@code ROW} sees the input and the fields before it. */
    private static void forEachNameOfFields(Scope scope, List<Alias> fields, BiConsumer<UnresolvedAttribute, List<Scope>> action) {
        List<Scope> here = List.of(scope);
        for (Alias field : fields) {
            field.forEachUp(UnresolvedAttribute.class, name -> action.accept(name, here));
            scope.define(field);
        }
    }

    /**
     * An aggregate sees the groupings and then the input, see {@link #ofAggregates}. A grouping sees the input only, and so does
     * the copy of a grouping that an {@code INLINE STATS} has in its aggregates, which is the grouping, and the implicit
     * {@code @timestamp} of an aggregation.
     */
    private static void forEachNameOfAggregate(
        Aggregate aggregate,
        Scope inputScope,
        BiConsumer<UnresolvedAttribute, List<Scope>> action
    ) {
        List<Scope> input = List.of(inputScope);
        List<Scope> aggregates = List.of(inputScope.ofAggregates(aggregate.groupings()));
        Set<Expression> seesGroupings = Collections.newSetFromMap(new IdentityHashMap<>());
        seesGroupings.addAll(aggregate.aggregates());
        Set<NameId> groupingIds = new HashSet<>();
        for (Expression grouping : aggregate.groupings()) {
            seesGroupings.remove(grouping);
            if (grouping instanceof Alias alias) {
                groupingIds.add(alias.id());
            }
        }
        seesGroupings.removeIf(copy -> copy instanceof Alias alias && groupingIds.contains(alias.id()));
        for (Expression expression : aggregate.expressions()) {
            boolean ofAggregate = seesGroupings.contains(expression);
            expression.forEachUp(
                UnresolvedAttribute.class,
                name -> action.accept(name, ofAggregate && name instanceof UnresolvedTimestamp == false ? aggregates : input)
            );
        }
    }

    /**
     * A renaming sees the input as the renamings before it leave it. Only what the renamings could not resolve is left to walk:
     * each such name is in the projections under the alias of its renaming.
     */
    private static void forEachNameOfRename(
        ResolvingProject rename,
        boolean children,
        BiConsumer<UnresolvedAttribute, List<Scope>> action
    ) {
        Map<NameId, UnresolvedAttribute> unresolved = new HashMap<>();
        for (NamedExpression projection : rename.projections()) {
            if (projection instanceof Alias alias && alias.child() instanceof UnresolvedAttribute name) {
                unresolved.put(alias.id(), name);
            }
        }
        Scope scope = of(rename.child().output(), children);
        List<Scope> here = List.of(scope);
        for (NamedExpression renaming : rename.writtenProjections()) {
            // `RENAME a AS a` does nothing
            if (renaming instanceof Alias alias
                && alias.child() instanceof UnresolvedAttribute from
                && alias.name().equals(from.name()) == false) {
                UnresolvedAttribute name = unresolved.remove(alias.id());
                if (name != null) {
                    action.accept(name, here);
                }
                scope.rename(from.name(), alias.name());
            }
        }
        if (unresolved.isEmpty() == false) {
            // Nothing else is expected to be unresolved in a RENAME. If something is, it is a name of the input.
            List<Scope> input = ofInputs(rename, children);
            for (Expression expression : rename.expressions()) {
                expression.forEachUp(UnresolvedAttribute.class, name -> {
                    if (unresolved.containsValue(name)) {
                        action.accept(name, input);
                    }
                });
            }
        }
    }

    /**
     * Whether child {@code childIndex} of {@code parent} is a scope of its own that the names of {@code parent} do not see: the
     * body of a view, and the subquery of a {@link SubqueryJoin}.
     */
    public static boolean isOtherScope(LogicalPlan parent, int childIndex) {
        return ViewUtils.isViewBody(parent, childIndex)
            || (parent instanceof SubqueryJoin && childIndex == IndependentSubqueryJoin.SUBQUERY_CHILD_INDEX);
    }

    /**
     * Adds a name that the command defines for what comes after it, where it hides a column of the same name. A definition that
     * is not resolved yet is pending and hides nothing.
     */
    public void define(NamedExpression definition) {
        if (definition.resolved() == false) {
            pending.add(definition.name());
            return;
        }
        // for proper resolution, duplicate attribute names are problematic, only last occurrence matters
        if (byName().containsKey(definition.name())) {
            Attribute existing = columns.stream().filter(column -> column.name().equals(definition.name())).findFirst().orElse(null);
            if (existing != null) {
                columns.remove(existing);
                removeFromIndex(existing);
            }
        }
        pending.remove(definition.name());
        Attribute attribute = definition.toAttribute();
        columns.add(attribute);
        if (columnsByName != null) {
            index(attribute);
        }
        byName.put(attribute.name(), attribute);
        defined.add(attribute);
    }

    /**
     * Gives the column {@code from} the name {@code to}, which hides a column of that name. Without a column {@code from},
     * {@code to} is pending: it is defined once {@code from} is, be that a pending name, which this takes the place of, or an
     * unmapped field.
     * <p>
     * This changes the columns, which is where the child of a column is looked for, but not the column that a name is the name
     * of: those stay the columns of the input. The renamings resolve the names that they can by themselves, and
     * ResolveRefs resolves a name that they leave unresolved against the input of the command, where {@code from} still is a
     * name and {@code to} has not become one.
     */
    private void rename(String from, String to) {
        // What a name is the name of is not to change with the columns
        byName();
        columns.removeIf(column -> column.name().equals(to));
        if (columnsByName != null) {
            columnsByName.remove(to);
        }
        Attribute renamed = columns.stream().filter(column -> column.name().equals(from)).findFirst().orElse(null);
        if (renamed != null) {
            columns.remove(renamed);
            removeFromIndex(renamed);
            Attribute underNewName = renamed.withName(to);
            columns.add(underNewName);
            if (columnsByName != null) {
                index(underNewName);
            }
            pending.remove(to);
        } else {
            pending.remove(from);
            pending.add(to);
        }
    }

    /**
     * Whether a name under a map-like column is a child of it in this scope. Without, no name is a {@link Child}, and a caller
     * that only wants to know about a child does not have to ask.
     */
    public boolean readsChildren() {
        return children;
    }

    /** The columns to resolve a name against. */
    public List<Attribute> columns() {
        return columns;
    }

    /** The names that the command defines and that are resolved, among {@link #columns()}. */
    public List<Attribute> defined() {
        return defined;
    }

    /**
     * What {@code name} means in this scope. This is the one place that has the order in which a name is answered:
     * <ol>
     * <li>the name that the command defines under it, also while that is {@link Pending},</li>
     * <li>the {@link Column} of that name,</li>
     * <li>in a scope with children, the {@link Child} of the most specific map-like column whose name is a prefix of it and whose
     * type has such a child, see {@link MapLike}; a pending name in the place of that column makes the name {@link Pending},</li>
     * <li>{@link Nothing}, which is where {@code unmapped_fields} decides.</li>
     * </ol>
     * A caller decides what to do with the answer where it is, and not what the answer is: a command that takes an expression
     * reads a child, a command that takes the name of a column leaves it an unknown column, and neither nullifies nor loads it.
     */
    public Meaning meaning(UnresolvedAttribute name) {
        String full = name.name();
        if (pending.contains(full)) {
            return PENDING;
        }
        Attribute column = byName().get(full);
        if (column != null) {
            return new Column(column);
        }
        if (children && name.qualifier() == null) {
            for (int dot = full.lastIndexOf('.'); dot > 0; dot = full.lastIndexOf('.', dot - 1)) {
                String prefix = full.substring(0, dot);
                if (pending.contains(prefix)) {
                    return PENDING;
                }
                String path = full.substring(dot + 1);
                for (Attribute map : columnsByName().getOrDefault(prefix, List.of())) {
                    if (map instanceof UnresolvedAttribute) {
                        return PENDING;
                    }
                    if (MapLike.isMapLike(map.dataType()) && MapLike.of(map.dataType()).childType(path) != null) {
                        return new Child(map, path);
                    }
                }
            }
        }
        return NOTHING;
    }

    /** What a name means in a scope, see {@link #meaning}. */
    public sealed interface Meaning permits Column, Child, Pending, Nothing {}

    /** The name is the name of {@code column}. */
    public record Column(Attribute column) implements Meaning {}

    /** The name is the child {@code path} of the map-like column {@code map}. */
    public record Child(Attribute map, String path) implements Meaning {}

    /** The command defines the name, or the name that it would be a child of, with an expression that is not resolved yet. */
    public record Pending() implements Meaning {}

    /** Nothing in the scope answers the name. */
    public record Nothing() implements Meaning {}

    private static final Meaning PENDING = new Pending();
    private static final Meaning NOTHING = new Nothing();
}
