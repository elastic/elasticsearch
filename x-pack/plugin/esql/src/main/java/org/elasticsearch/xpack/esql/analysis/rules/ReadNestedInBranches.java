/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NonDeterministic;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The rows a {@code FORK} or a subquery merges come from its branches, each reading its own indices, so a merged row has no nested
 * documents of its own. {@code NESTED_EXPAND} and {@code NESTED_ANY} bind above the merge to the merged collection column, their
 * {@code container}: the column the query names, whose value would hold the nested objects. Nothing reads that value yet, so the read
 * moves into every branch, where it reads the nested documents of that branch's rows. Both act on one row at a time, so reading in
 * the branches gives the rows that reading the merged rows would. Only {@code WHERE} and {@code EVAL} commands may lie between the
 * command and the merge: they keep each row with its documents.
 * <ul>
 *     <li>A {@code NESTED_EXPAND} moves whole, below the commands in between, and its columns keep the place they have without a
 *     merge. It does not move below a value that can differ on each evaluation, which it would compute once per nested object.</li>
 *     <li>A conjunct of a {@code WHERE} that reads nothing but nested documents moves whole.</li>
 *     <li>Any other call of {@code NESTED_ANY} is computed in the branches as a helper column, which the command reads where the call
 *     was. The command stays after the merge, so a column that some branches lack is still null for them, and an {@code EVAL} keeps
 *     the order of its columns. A helper column is synthetic, so it is left out of the result like any other.</li>
 * </ul>
 * In each branch the read is bound again, to the branch's column that the merge made the container of: the column of that name,
 * whichever collection of the branch's indices it is. The fields the read loads may have other types there, and a branch that lacks
 * the column, or one of the fields, cannot read it.
 * <p>
 * TODO: Once a merge carries the value of its collection columns, a read of a container can run where it is, and moving it into
 * the branches is an optimization rather than the only way to run it.
 */
public final class ReadNestedInBranches extends Rule<LogicalPlan, LogicalPlan> {
    private static final String HELPER_PREFIX = "$$nested_any_";
    private static final String FOLLOW_THE_MERGE = "if it is a nested field of the indices of a FORK or a subquery, "
        + "%s has to follow it directly, with only WHERE or EVAL commands in between";

    /** Binds an expansion of {@code column}, a column of {@code branch}, on that branch's rows. */
    @FunctionalInterface
    public interface BranchExpansion {
        LogicalPlan expand(LogicalPlan branch, Attribute column);
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        return plan.transformUp(
            UnaryPlan.class,
            command -> (command instanceof Filter || command instanceof Eval) && readsAContainer(command)
                ? readInBranches(command)
                : command
        );
    }

    private static boolean readsAContainer(UnaryPlan command) {
        boolean[] found = { false };
        command.forEachExpression(NestedPredicate.class, predicate -> found[0] |= predicate.container() != null);
        return found[0];
    }

    /**
     * {@code bound}, the expansion of {@code expand} bound to its container, the merged collection column, moved into every branch of
     * the merge, where {@code inBranch} binds it to the branch's column of the same name.
     */
    public static LogicalPlan expand(NestedExpand expand, NestedExpand bound, BranchExpansion inBranch) {
        List<UnaryPlan> between = new ArrayList<>();
        LogicalPlan below = bound.child();
        while (below instanceof Filter || below instanceof Eval) {
            between.add((UnaryPlan) below);
            below = ((UnaryPlan) below).child();
        }
        MergePlan merge = below instanceof MergePlan m ? m : null;
        Attribute merged = merge == null ? null : mergedColumn(bound.container(), between, merge);
        if (merged == null || definesAnExpandedColumn(between, bound)) {
            String name = expand.target().name();
            throw error(
                expand.target(),
                "NESTED_EXPAND requires a mapped nested field, not ["
                    + name
                    + "]; "
                    + String.format(Locale.ROOT, FOLLOW_THE_MERGE, "NESTED_EXPAND")
            );
        }
        for (UnaryPlan command : between) {
            if (command.expressions().stream().anyMatch(expression -> expression.anyMatch(NonDeterministic.class::isInstance))) {
                throw error(
                    expand.target(),
                    "NESTED_EXPAND cannot follow ["
                        + command.sourceText()
                        + "] after a FORK or a subquery: it computes a value that can differ on each evaluation"
                );
            }
        }
        List<LogicalPlan> branches = new ArrayList<>(merge.children().size());
        for (LogicalPlan branch : merge.children()) {
            Attribute branchColumn = columnOf(branch, merged.name());
            if (branchColumn == null) {
                throw error(expand.target(), "Unknown column [" + merged.name() + "]");
            }
            branches.add(inBranch.expand(branch, branchColumn));
        }
        MergePlan expanded = merge.replaceSubPlans(branches).refreshOutput();
        Set<String> before = new HashSet<>();
        merge.output().forEach(attribute -> before.add(attribute.name()));
        List<Attribute> added = expanded.output().stream().filter(attribute -> before.contains(attribute.name()) == false).toList();
        LogicalPlan top = expanded;
        for (int i = between.size() - 1; i >= 0; i--) {
            top = between.get(i).replaceChild(top);
        }
        return withExpandedColumnsLast(top, added);
    }

    /**
     * Whether a command in between assigns a column of the name of one that the expansion makes. Below the merge, the expansion would
     * make it a column of the merge, which the command replaces, while the expansion as written replaces the command's.
     */
    private static boolean definesAnExpandedColumn(List<UnaryPlan> between, NestedExpand bound) {
        Set<String> expanded = new HashSet<>();
        bound.expanded().forEach(attribute -> expanded.add(attribute.name()));
        return between.stream()
            .anyMatch(command -> command instanceof Eval eval && eval.fields().stream().anyMatch(f -> expanded.contains(f.name())));
    }

    /**
     * The expanded columns come last, as an expansion that is not moved puts them, after the columns of the commands in between.
     */
    private static LogicalPlan withExpandedColumnsLast(LogicalPlan plan, List<Attribute> expanded) {
        Set<NameId> ids = new HashSet<>();
        expanded.forEach(attribute -> ids.add(attribute.id()));
        List<Attribute> ordered = new ArrayList<>(plan.output().size());
        plan.output().stream().filter(attribute -> ids.contains(attribute.id()) == false).forEach(ordered::add);
        ordered.addAll(expanded);
        return ordered.equals(plan.output()) ? plan : new Project(plan.source(), plan, ordered);
    }

    /**
     * The column of the merge that {@code column} is, directly or as a copy that an {@code EVAL} in between makes, or {@code null} if
     * it is none.
     */
    @Nullable
    private static Attribute mergedColumn(Attribute column, List<UnaryPlan> between, MergePlan merge) {
        Attribute current = column;
        for (int i = 0; i < between.size(); i++) {
            if (between.get(i) instanceof Eval eval) {
                for (Alias field : eval.fields().reversed()) {
                    if (field.id().equals(current.id())) {
                        if (field.child() instanceof Attribute source) {
                            current = source;
                        } else {
                            return null;
                        }
                    }
                }
            }
        }
        NameId id = current.id();
        return merge.output().stream().anyMatch(attribute -> attribute.id().equals(id)) ? current : null;
    }

    /**
     * Whether {@code column}, a merged column that is no collection, is a collection in some branch of the merge below: a value of its
     * name in another branch makes it a type conflict, which the merge reports.
     */
    public static boolean isACollectionInSomeBranch(LogicalPlan input, @Nullable Attribute column) {
        MergePlan merge = column == null ? null : NestedRowChecks.mergeBelow(input);
        if (merge == null || merge.output().stream().noneMatch(attribute -> attribute.id().equals(column.id()))) {
            return false;
        }
        return merge.children().stream().anyMatch(branch -> {
            Attribute branchColumn = columnOf(branch, column.name());
            return branchColumn != null && CollectionColumnBoundary.namesACollection(branchColumn);
        });
    }

    /** The last column of {@code plan} called {@code name}, or {@code null} if it has none. */
    @Nullable
    private static Attribute columnOf(LogicalPlan plan, String name) {
        Attribute column = null;
        for (Attribute attribute : plan.output()) {
            if (attribute.synthetic() == false && attribute.name().equals(name)) {
                column = attribute;
            }
        }
        return column;
    }

    /** {@code command} with the calls of {@code NESTED_ANY} over a merge's column computed in the merge's branches. */
    private static LogicalPlan readInBranches(UnaryPlan command) {
        List<UnaryPlan> between = new ArrayList<>();
        LogicalPlan below = command.child();
        while (below instanceof Filter || below instanceof Eval) {
            between.add((UnaryPlan) below);
            below = ((UnaryPlan) below).child();
        }
        Map<NameId, Attribute> merged = new HashMap<>();
        MergePlan merge = below instanceof MergePlan m ? m : null;
        command.forEachExpression(NestedPredicate.class, predicate -> {
            Attribute container = predicate.container();
            Attribute column = merge == null || container == null ? null : mergedColumn(container, between, merge);
            if (container != null && column == null) {
                throw error(
                    predicate,
                    "NESTED_ANY cannot read [" + predicate.path() + "] here; " + String.format(Locale.ROOT, FOLLOW_THE_MERGE, "NESTED_ANY")
                );
            }
            if (column != null) {
                merged.put(container.id(), column);
            }
        });
        List<Expression> moved = new ArrayList<>();
        List<Alias> helpers = new ArrayList<>();
        UnaryPlan rest = withHelpers(command, moved, helpers);
        List<LogicalPlan> branches = new ArrayList<>(merge.children().size());
        for (LogicalPlan branch : merge.children()) {
            branches.add(readIn(branch, command, moved, helpers, merged));
        }
        List<Attribute> output = new ArrayList<>(merge.output());
        helpers.forEach(helper -> output.add(helper.toAttribute()));
        LogicalPlan top = merge.replaceSubPlansAndOutput(branches, output);
        for (int i = between.size() - 1; i >= 0; i--) {
            top = between.get(i).replaceChild(top);
        }
        return rest == null ? top : rest.replaceChild(top);
    }

    /**
     * What of {@code command} stays after the merge, or {@code null} if nothing does. The conjuncts that move whole are added to
     * {@code moved}, and the calls that become helper columns to {@code helpers}.
     */
    @Nullable
    private static UnaryPlan withHelpers(UnaryPlan command, List<Expression> moved, List<Alias> helpers) {
        if (command instanceof Filter filter) {
            List<Expression> kept = new ArrayList<>();
            for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
                if (readsOnlyContainers(conjunct)) {
                    moved.add(conjunct);
                } else {
                    kept.add(helperColumns(conjunct, helpers));
                }
            }
            return kept.isEmpty() ? null : new Filter(filter.source(), filter.child(), Predicates.combineAnd(kept));
        }
        Eval eval = (Eval) command;
        List<Alias> fields = eval.fields().stream().map(field -> field.replaceChild(helperColumns(field.child(), helpers))).toList();
        return new Eval(eval.source(), eval.child(), fields);
    }

    /** Whether {@code conjunct} reads a container, and no column of the merged rows but the containers. */
    private static boolean readsOnlyContainers(Expression conjunct) {
        Set<NameId> containers = new HashSet<>();
        conjunct.forEachDown(NestedPredicate.class, predicate -> {
            if (predicate.container() != null) {
                containers.add(predicate.container().id());
            }
        });
        return containers.isEmpty() == false && conjunct.references().stream().allMatch(column -> containers.contains(column.id()));
    }

    private static Expression helperColumns(Expression expression, List<Alias> helpers) {
        return expression.transformUp(NestedPredicate.class, predicate -> {
            if (predicate.container() == null) {
                return predicate;
            }
            NameId id = new NameId();
            Alias helper = new Alias(predicate.source(), HELPER_PREFIX + id, predicate, id, true);
            helpers.add(helper);
            return helper.toAttribute();
        });
    }

    /**
     * The calls of {@code command} read on the rows of one branch, which may be a merge in turn.
     *
     * @param merged the column of the merge that each container is, by the container's id
     */
    private static LogicalPlan readIn(
        LogicalPlan rows,
        UnaryPlan command,
        List<Expression> moved,
        List<Alias> helpers,
        Map<NameId, Attribute> merged
    ) {
        LogicalPlan plan = rows;
        if (moved.isEmpty() == false) {
            List<Expression> conjuncts = moved.stream().map(conjunct -> bindIn(conjunct, rows, merged)).toList();
            plan = readInBranchesIfNeeded(new Filter(command.source(), plan, Predicates.combineAnd(conjuncts)));
        }
        if (helpers.isEmpty() == false) {
            List<Alias> fields = helpers.stream()
                .map(helper -> new Alias(helper.source(), helper.name(), bindIn(helper.child(), rows, merged), null, true))
                .toList();
            plan = readInBranchesIfNeeded(new Eval(command.source(), plan, fields));
        }
        return plan;
    }

    private static LogicalPlan readInBranchesIfNeeded(UnaryPlan command) {
        return readsAContainer(command) ? readInBranches(command) : command;
    }

    /** {@code expression} with each call of {@code NESTED_ANY} over a container bound to the branch's column, see {@link #bindIn}. */
    private static Expression bindIn(Expression expression, LogicalPlan branch, Map<NameId, Attribute> merged) {
        return expression.transformUp(
            NestedPredicate.class,
            predicate -> predicate.container() == null ? predicate : bindIn(predicate, branch, merged.get(predicate.container().id()))
        );
    }

    /**
     * {@code predicate} reading the collection that {@code branch}'s column of the name of {@code merged}, the container's column of
     * the merge, is. If the branch's rows come from a merge too, that column is its container, which the branch's merge reads in turn.
     */
    private static NestedPredicate bindIn(NestedPredicate predicate, LogicalPlan branch, Attribute merged) {
        String name = predicate.container().name();
        Attribute column = columnOf(branch, merged.name());
        if (column == null) {
            throw error(predicate, "Unknown column [" + name + "]");
        }
        if (NestedRowChecks.mergeBelow(branch) != null) {
            return new NestedPredicate(
                predicate.source(),
                predicate.path(),
                predicate.body(),
                predicate.inputs(),
                predicate.relativePaths(),
                null,
                column,
                predicate.configuration()
            );
        }
        IndexNestedAttribute collection = NestedRowChecks.collectionOfTheRows(branch, column);
        if (collection == null) {
            throw error(predicate, "Unknown column [" + name + "]");
        }
        String path = collection.fieldPath();
        List<Attribute> inputs = new ArrayList<>(predicate.inputs().size());
        Map<NameId, Attribute> replaced = new HashMap<>();
        for (int i = 0; i < predicate.inputs().size(); i++) {
            Attribute input = predicate.inputs().get(i);
            String relative = predicate.relativePaths().get(i);
            NestedScopeField scope = collection.field().scopeOf(relative);
            if (scope == null) {
                throw error(predicate, "Unknown column [" + name + "." + relative + "]");
            }
            String mapped = path + "." + relative;
            if (scope.conflict() != null) {
                throw error(predicate, "NESTED_ANY cannot read [" + mapped + "]: " + scope.conflict());
            }
            Attribute inBranch = input;
            if (input instanceof FieldAttribute field && field.field() instanceof UnionTypeEsField) {
                if (path.equals(predicate.path()) == false) {
                    throw error(
                        predicate,
                        "NESTED_ANY cannot convert [" + name + "." + relative + "]: it is a field of a different collection in each branch"
                    );
                }
            } else {
                NestedScopeField read = (NestedScopeField) scope.withWidenedSmallNumeric();
                FieldAttribute child = new FieldAttribute(
                    input.source(),
                    mapped.substring(0, mapped.lastIndexOf('.')),
                    null,
                    mapped,
                    read.leaf()
                );
                if (child.hasTypeConflicts()) {
                    throw error(predicate, ((UnsupportedAttribute) child.flagTypeConflicts()).unresolvedMessage());
                }
                inBranch = child;
                replaced.put(input.id(), child);
            }
            inputs.add(inBranch);
        }
        Expression body = predicate.body().transformUp(Attribute.class, attribute -> replaced.getOrDefault(attribute.id(), attribute));
        return new NestedPredicate(
            predicate.source(),
            path,
            body,
            inputs,
            predicate.relativePaths(),
            null,
            null,
            predicate.configuration()
        );
    }

    private static VerificationException error(Expression expression, String message) {
        return new VerificationException(List.of(Failure.fail(expression, message)));
    }
}
