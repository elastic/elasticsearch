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
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.NamedExpressions;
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
 * {@link #forEachName(LogicalPlan, BiConsumer)} and does not repeat how each command scopes its names.
 * <p>
 * A name that the command defines with an expression that is not resolved yet is <em>pending</em>: what it is, and what is under
 * it, is only known once it is resolved. It is a name of the command all the same, and so it is never a name that nothing answers,
 * also when its expression cannot be resolved at all.
 */
public final class Scope {

    private final List<Attribute> columns;
    /** The names that {@link #answers} looks a name up by: those of {@link #columns}, or for a RENAME those of its input, see {@link #rename}. */
    private final Set<String> names = new HashSet<>();
    private final List<Attribute> defined = new ArrayList<>();
    private final Set<String> pending = new HashSet<>();
    /** {@link #columns} with the pending names, kept until the scope changes. */
    private List<Attribute> withPending;

    private Scope(List<Attribute> columns) {
        this.columns = columns;
        for (Attribute column : columns) {
            names.add(column.name());
        }
    }

    /**
     * The scope at the start of a command: its input.
     */
    public static Scope of(List<Attribute> input) {
        return new Scope(new ArrayList<>(input));
    }

    /**
     * The scopes of the inputs of {@code plan}, one per input, for a command that resolves a name against one of them. An input
     * that is a scope of its own is left out, see {@link #isOtherScope}.
     */
    public static List<Scope> ofInputs(LogicalPlan plan) {
        List<Scope> inputs = new ArrayList<>(plan.children().size());
        for (int i = 0; i < plan.children().size(); i++) {
            if (isOtherScope(plan, i) == false) {
                inputs.add(of(plan.children().get(i).output()));
            }
        }
        return inputs;
    }

    /**
     * The scope of the aggregates of a {@code STATS}: its groupings, then its input. The last grouping of a name is what the name
     * means. A grouping that is not resolved yet is pending, and hides the groupings before it and the column
     * of the input that have its name, so that an aggregate does not bind to one of them and miss the grouping once it resolves.
     */
    public static Scope ofAggregates(List<Expression> groupings, List<Attribute> input) {
        List<Attribute> resolved = new ArrayList<>(groupings.size());
        Set<String> unresolved = new HashSet<>();
        for (int i = groupings.size() - 1; i >= 0; i--) {
            Attribute grouping = Expressions.attribute(groupings.get(i));
            if (grouping != null) {
                if (grouping.resolved()) {
                    if (unresolved.contains(grouping.name()) == false) {
                        resolved.add(grouping);
                    }
                } else {
                    unresolved.add(grouping.name());
                }
            }
        }
        Collections.reverse(resolved);
        List<Attribute> visibleInput = new ArrayList<>(input);
        visibleInput.removeIf(column -> unresolved.contains(column.name()));
        Scope scope = new Scope(new ArrayList<>(NamedExpressions.mergeOutputAttributes(resolved, visibleInput)));
        scope.defined.addAll(resolved);
        scope.pending.addAll(unresolved);
        return scope;
    }

    /**
     * Walks the names that are not resolved in the expressions of {@code plan}, in the order of the command, and hands each one
     * with the scopes that {@code plan} resolves it in: one, or one per input for a command with several inputs, which resolves a
     * name against one of them. The scopes are those at the place of the name and change as the walk goes on, so {@code action} has
     * to ask them what it wants to know right away.
     */
    public static void forEachName(LogicalPlan plan, BiConsumer<UnresolvedAttribute, List<Scope>> action) {
        if (plan.expressions().stream().noneMatch(e -> e.anyMatch(UnresolvedAttribute.class::isInstance))) {
            return;
        }
        if (plan instanceof Eval eval) {
            forEachNameOfFields(eval.child().output(), eval.fields(), action);
        } else if (plan instanceof Row row) {
            forEachNameOfFields(List.of(), row.fields(), action);
        } else if (plan instanceof Aggregate aggregate) {
            forEachNameOfAggregate(aggregate, action);
        } else if (plan instanceof ResolvingProject project && project.kind() == ResolvingProject.Kind.RENAME) {
            forEachNameOfRename(project, action);
        } else {
            List<Scope> inputs = ofInputs(plan);
            for (Expression expression : plan.expressions()) {
                expression.forEachUp(UnresolvedAttribute.class, name -> action.accept(name, inputs));
            }
        }
    }

    /** A field of an {@code EVAL} or {@code ROW} sees the input and the fields before it. */
    private static void forEachNameOfFields(
        List<Attribute> input,
        List<Alias> fields,
        BiConsumer<UnresolvedAttribute, List<Scope>> action
    ) {
        Scope scope = of(input);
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
    private static void forEachNameOfAggregate(Aggregate aggregate, BiConsumer<UnresolvedAttribute, List<Scope>> action) {
        List<Scope> input = List.of(of(aggregate.child().output()));
        List<Scope> aggregates = List.of(ofAggregates(aggregate.groupings(), aggregate.child().output()));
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
    private static void forEachNameOfRename(ResolvingProject rename, BiConsumer<UnresolvedAttribute, List<Scope>> action) {
        Map<NameId, UnresolvedAttribute> unresolved = new HashMap<>();
        for (NamedExpression projection : rename.projections()) {
            if (projection instanceof Alias alias && alias.child() instanceof UnresolvedAttribute name) {
                unresolved.put(alias.id(), name);
            }
        }
        Scope scope = of(rename.child().output());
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
            List<Scope> input = ofInputs(rename);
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
            if (pending.add(definition.name())) {
                withPending = null;
            }
            return;
        }
        // for proper resolution, duplicate attribute names are problematic, only last occurrence matters
        if (names.contains(definition.name())) {
            Attribute existing = columns.stream().filter(column -> column.name().equals(definition.name())).findFirst().orElse(null);
            if (existing != null) {
                columns.remove(existing);
            }
        }
        pending.remove(definition.name());
        Attribute attribute = definition.toAttribute();
        columns.add(attribute);
        names.add(attribute.name());
        defined.add(attribute);
        withPending = null;
    }

    /**
     * Gives the column {@code from} the name {@code to}, which hides a column of that name. Without a column {@code from},
     * {@code to} is pending: it is defined once {@code from} is, be that a pending name, which this takes the place of, or an
     * unmapped field.
     * <p>
     * This changes the columns, which is where the child of a column is looked for, but not the names that the scope
     * {@link #answers}: those stay the names of the input. The renamings resolve the names that they can by themselves, and
     * ResolveRefs resolves a name that they leave unresolved against the input of the command, where {@code from} still is a
     * name and {@code to} has not become one.
     */
    private void rename(String from, String to) {
        columns.removeIf(column -> column.name().equals(to));
        Attribute renamed = columns.stream().filter(column -> column.name().equals(from)).findFirst().orElse(null);
        if (renamed != null) {
            columns.remove(renamed);
            columns.add(renamed.withName(to));
            pending.remove(to);
        } else {
            pending.remove(from);
            pending.add(to);
        }
        withPending = null;
    }

    /** The columns to resolve a name against. */
    public List<Attribute> columns() {
        return columns;
    }

    /** The names that the command defines and that are resolved, among {@link #columns()}. */
    public List<Attribute> defined() {
        return defined;
    }

    /** Whether the command defines {@code name} with an expression that is not resolved yet. */
    public boolean isPending(String name) {
        return pending.contains(name);
    }

    /**
     * Whether {@code name} refers to something in this scope: a column, or a name that is pending. A name that does not, and that
     * is not the child of a column either, see {@link #mayBeChild}, is unknown here, which is what {@code unmapped_fields} is about.
     */
    public boolean answers(String name) {
        return names.contains(name) || pending.contains(name);
    }

    /** Whether {@code name} is the child of a map-like column of this scope, or under a pending name, see {@link ChildReads}. */
    public boolean mayBeChild(UnresolvedAttribute name) {
        if (withPending == null) {
            // A pending name is in the place of the column that it will hide
            withPending = new ArrayList<>(columns);
            withPending.removeIf(column -> pending.contains(column.name()));
            for (String pendingName : pending) {
                withPending.add(new UnresolvedAttribute(Source.EMPTY, pendingName));
            }
        }
        return ChildReads.mayBeChild(name, withPending);
    }
}
