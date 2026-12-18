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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * What a name can refer to at one place in a command: the columns of the input and the names that the command itself defines
 * before that place. {@link Analyzer.ResolveRefs} resolves the names of a command against its scopes, and builds them here, so
 * that another rule that has to know what a name in a command refers to asks {@link #of(LogicalPlan, UnresolvedAttribute)} and
 * does not repeat how each command scopes its names.
 * <p>
 * A name that the command defines with an expression that is not resolved yet is <em>pending</em>: what it is, and what is under
 * it, is only known once it is resolved.
 */
public final class Scope {

    private final List<Attribute> columns;
    private final List<Attribute> defined = new ArrayList<>();
    private final Set<String> pending = new HashSet<>();

    private Scope(List<Attribute> columns) {
        this.columns = columns;
    }

    /**
     * The scope at the start of a command: its input.
     */
    public static Scope of(List<Attribute> input) {
        return new Scope(new ArrayList<>(input));
    }

    /**
     * The scope of the aggregates of a {@code STATS}: its groupings, then its input. The last grouping of a name is what the name
     * means. A grouping that is not resolved yet hides the groupings before it and the column of the input that have its name, so
     * that an aggregate does not bind to one of them and miss the grouping once it resolves.
     */
    public static Scope ofAggregates(List<Expression> groupings, List<Attribute> input) {
        Scope scope = new Scope(new ArrayList<>());
        for (int i = groupings.size() - 1; i >= 0; i--) {
            Attribute grouping = Expressions.attribute(groupings.get(i));
            if (grouping != null) {
                if (grouping.resolved()) {
                    if (scope.pending.contains(grouping.name()) == false) {
                        scope.defined.add(grouping);
                    }
                } else {
                    scope.pending.add(grouping.name());
                }
            }
        }
        Collections.reverse(scope.defined);
        List<Attribute> visibleInput = new ArrayList<>(input);
        visibleInput.removeIf(column -> scope.pending.contains(column.name()));
        scope.columns.addAll(NamedExpressions.mergeOutputAttributes(scope.defined, visibleInput));
        return scope;
    }

    /**
     * The scopes that {@code plan} resolves {@code name} in, which is a name written in {@code plan} itself: one, or one per side
     * for a command with several inputs, which resolves a name against one of them.
     */
    public static List<Scope> of(LogicalPlan plan, UnresolvedAttribute name) {
        if (plan instanceof Eval eval) {
            return List.of(ofField(eval.child().output(), eval.fields(), name));
        }
        if (plan instanceof Row row) {
            return List.of(ofField(List.of(), row.fields(), name));
        }
        if (plan instanceof Aggregate aggregate) {
            // A grouping does not see the groupings, and the implicit @timestamp of an aggregation is that of its input
            boolean ofInput = name instanceof UnresolvedTimestamp || aggregate.groupings().stream().anyMatch(g -> contains(g, name));
            List<Attribute> input = aggregate.child().output();
            return List.of(ofInput ? of(input) : ofAggregates(aggregate.groupings(), input));
        }
        if (plan instanceof ResolvingProject project && project.kind() == ResolvingProject.Kind.RENAME) {
            return List.of(ofRenaming(project, name));
        }
        List<Scope> sides = new ArrayList<>(plan.children().size());
        for (int i = 0; i < plan.children().size(); i++) {
            if (isOtherScope(plan, i) == false) {
                sides.add(of(plan.children().get(i).output()));
            }
        }
        return sides;
    }

    /**
     * Whether child {@code childIndex} of {@code parent} is a scope of its own that the names of {@code parent} do not see: the
     * body of a view, and the subquery of a {@link SubqueryJoin}.
     */
    public static boolean isOtherScope(LogicalPlan parent, int childIndex) {
        return ViewUtils.isViewBody(parent, childIndex)
            || (parent instanceof SubqueryJoin && childIndex == IndependentSubqueryJoin.SUBQUERY_CHILD_INDEX);
    }

    /** The scope of the field of an {@code EVAL} or {@code ROW} that holds {@code name}: the input and the fields before it. */
    private static Scope ofField(List<Attribute> input, List<Alias> fields, UnresolvedAttribute name) {
        Scope scope = of(input);
        for (Alias field : fields) {
            if (contains(field, name)) {
                break;
            }
            scope.define(field);
        }
        return scope;
    }

    /**
     * The scope of the renaming that renames {@code name}: the input with the renamings before it. This repeats what
     * {@code Analyzer.ResolveRefs#projectionsForRename} does, which does not go through a scope.
     */
    private static Scope ofRenaming(ResolvingProject rename, UnresolvedAttribute name) {
        Scope scope = of(rename.child().output());
        for (NamedExpression renaming : rename.writtenProjections()) {
            if (renaming instanceof Alias alias && alias.child() instanceof UnresolvedAttribute from) {
                if (from.name().equals(name.name())) {
                    break;
                }
                Attribute renamed = scope.columns.stream().filter(column -> column.name().equals(from.name())).findFirst().orElse(null);
                if (renamed != null) {
                    scope.columns.remove(renamed);
                    scope.columns.removeIf(hidden -> hidden.name().equals(alias.name()));
                    scope.columns.add(renamed.withName(alias.name()));
                } else {
                    scope.pending.add(alias.name());
                }
            }
        }
        return scope;
    }

    private static boolean contains(Expression expression, UnresolvedAttribute name) {
        return expression.anyMatch(e -> e == name);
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
        Attribute existing = columns.stream().filter(column -> column.name().equals(definition.name())).findFirst().orElse(null);
        if (existing != null) {
            columns.remove(existing);
        }
        pending.remove(definition.name());
        Attribute attribute = definition.toAttribute();
        columns.add(attribute);
        defined.add(attribute);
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
     * Whether {@code name} refers to something in this scope: a column, a name that is pending, or, with {@code children}, the
     * child of a map-like column or of a pending name, see {@link ChildReads}. A name that does not is unknown here, which is
     * what {@code unmapped_fields} is about.
     */
    public boolean answers(UnresolvedAttribute name, boolean children) {
        if (pending.contains(name.name()) || columns.stream().anyMatch(column -> column.name().equals(name.name()))) {
            return true;
        }
        return children && mayBeChild(name);
    }

    /** Whether {@code name} is the child of a map-like column of this scope, or under a pending name, see {@link ChildReads}. */
    public boolean mayBeChild(UnresolvedAttribute name) {
        return ChildReads.mayBeChild(name, withPending());
    }

    /** {@link #columns()}, with a pending name in the place of the column that it will hide, as an {@link UnresolvedAttribute}. */
    private List<Attribute> withPending() {
        List<Attribute> names = new ArrayList<>(columns);
        names.removeIf(column -> pending.contains(column.name()));
        for (String name : pending) {
            names.add(new UnresolvedAttribute(Source.EMPTY, name));
        }
        return names;
    }
}
