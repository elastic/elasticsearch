/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} read the nested documents of the rows of an index. The rows a {@code FORK} or a
 * subquery merge come from several branches, each reading its own index, so the merged rows have no nested documents to read.
 * Both act on one row at a time, so applying them to each branch gives the rows they give the merged rows. This moves such a
 * command, when only {@code WHERE} and {@code EVAL} commands that do not read nested documents lie between it and the merge, into
 * every branch. Only the part that reads nested documents moves: the other conjuncts of a {@code WHERE} and the other fields of an
 * {@code EVAL} stay after the merge, where a column that some branches lack is still null for them. A branch that is itself a merge,
 * behind such commands, gets the part that moves in turn.
 * <p>
 * Fields are assigned from left to right, and a command that moves must still see the names it saw where it was written. The
 * condition of a {@code NESTED_ANY} reads only fields of its collection, never a column of the row, so the only name it reads from
 * the row is the collection: its first argument, or the name the fields of the condition are under. That name may be an alias that
 * earlier fields of its {@code EVAL}, or {@code EVAL} commands between it and the merge, define. Those fields are copied into the
 * branches under names of their own, one for each assignment, so the copies neither replace a name another command reads nor read
 * the wrong one of two assignments of the same name; the originals stay.
 */
public final class DistributeNestedOverBranches extends Rule<LogicalPlan, LogicalPlan> {
    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        return plan.transformUp(UnaryPlan.class, DistributeNestedOverBranches::distributeOverBranches);
    }

    private static LogicalPlan distributeOverBranches(UnaryPlan unary) {
        if (readsNested(unary) == false) {
            return unary;
        }
        List<UnaryPlan> between = new ArrayList<>();
        LogicalPlan below = unary.child();
        while (below instanceof Filter || below instanceof Eval || isHelperDrop(below)) {
            UnaryPlan command = (UnaryPlan) below;
            if (command.expressions().stream().anyMatch(DistributeNestedOverBranches::callsNestedAny)) {
                return unary;
            }
            between.add(command);
            below = command.child();
        }
        if (below instanceof MergePlan == false) {
            return unary;
        }
        MergePlan merge = (MergePlan) below;
        Assignments assignments = assignments(unary, between);
        Extraction extraction = extract(unary, assignments, definedBy(between), readBy(between));
        if (extraction.helpers().isEmpty()) {
            return distribute(unary, between, merge, assignments);
        }
        LogicalPlan moved = distributeOverBranches(new Eval(unary.source(), unary.child(), extraction.helpers()));
        LogicalPlan result = distributeOverBranches(extraction.rest().replaceChild(moved));
        List<NamedExpression> helperNames = extraction.helpers()
            .stream()
            .map(helper -> (NamedExpression) new UnresolvedAttribute(unary.source(), helper.name()))
            .toList();
        return new Drop(unary.source(), result, helperNames);
    }

    /**
     * The fields the {@code EVAL} commands between a command and the merge assign, then the fields of the command itself if it is an
     * {@code EVAL}, in the order they are assigned: from the merge up. The fields from {@code ownStart} on are the command's.
     */
    private record Assignments(List<Alias> fields, int ownStart) {}

    private static Assignments assignments(UnaryPlan unary, List<UnaryPlan> between) {
        List<Alias> fields = new ArrayList<>();
        for (int i = between.size() - 1; i >= 0; i--) {
            if (between.get(i) instanceof Eval eval) {
                fields.addAll(eval.fields());
            }
        }
        int ownStart = fields.size();
        if (unary instanceof Eval eval) {
            fields.addAll(eval.fields());
        }
        return new Assignments(fields, ownStart);
    }

    /**
     * The calls of {@code NESTED_ANY} of a command that cannot move into the branches as they are: one that is combined with a
     * column some branch may lack, which is null for that branch after the merge but unknown inside it, one that another field of
     * the same {@code EVAL} reads or redefines, which would then be moved into the branches too, one that defines a name an
     * {@code EVAL} between the command and the merge defines too, which would override it from above the merge, one that defines a
     * name a command between the command and the merge reads, which would read the new value, and one that reads an alias that an
     * earlier assignment defines. Each call becomes a helper column computed in the branches, after copies of the aliases it reads
     * under names of their own, and {@code rest} reads the helper where the call was.
     */
    private record Extraction(List<Alias> helpers, UnaryPlan rest) {}

    private static Extraction extract(UnaryPlan unary, Assignments assignments, Set<String> definedBetween, Set<String> readBetween) {
        Helpers helpers = new Helpers(assignments.fields(), unary.source().lineNumber() + "_" + unary.source().columnNumber());
        if (unary instanceof Filter filter) {
            int before = assignments.fields().size();
            List<Expression> conjuncts = new ArrayList<>();
            for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
                boolean extract = callsNestedAny(conjunct)
                    && helpers.isShadowed(conjunct, before) == false
                    && (readsOutsideNestedAny(conjunct) || helpers.hasSuppliers(conjunct, before));
                conjuncts.add(extract ? helpers.replaceCalls(conjunct, before) : conjunct);
            }
            return helpers.isEmpty()
                ? new Extraction(List.of(), unary)
                : new Extraction(helpers.aliases(), new Filter(filter.source(), filter.child(), Predicates.combineAnd(conjuncts)));
        }
        if (unary instanceof Eval eval && isHelperEval(eval) == false) {
            List<Alias> own = eval.fields();
            int ownStart = assignments.ownStart();
            Set<Integer> supplied = new HashSet<>();
            for (int i = 0; i < own.size(); i++) {
                if (callsNestedAny(own.get(i).child())) {
                    supplied.addAll(helpers.suppliersOf(own.get(i).child(), ownStart + i));
                }
            }
            List<Alias> nested = new ArrayList<>();
            List<Alias> rest = new ArrayList<>();
            for (int i = 0; i < own.size(); i++) {
                if (callsNestedAny(own.get(i).child())) {
                    nested.add(own.get(i));
                } else if (supplied.contains(ownStart + i) == false) {
                    rest.add(own.get(i));
                }
            }
            boolean dependent = rest.isEmpty() == false && independent(nested, rest) == false;
            List<Alias> fields = new ArrayList<>();
            for (int i = 0; i < own.size(); i++) {
                Alias field = own.get(i);
                boolean extract = callsNestedAny(field.child())
                    && helpers.isShadowed(field.child(), ownStart + i) == false
                    && (dependent
                        || readsOutsideNestedAny(field.child())
                        || definedBetween.contains(field.name())
                        || readBetween.contains(field.name())
                        || helpers.hasSuppliers(field.child(), ownStart + i));
                fields.add(extract ? field.replaceChild(helpers.replaceCalls(field.child(), ownStart + i)) : field);
            }
            return helpers.isEmpty()
                ? new Extraction(List.of(), unary)
                : new Extraction(helpers.aliases(), new Eval(eval.source(), eval.child(), fields));
        }
        return new Extraction(List.of(), unary);
    }

    /** Whether a {@code DROP} only removes the helper columns of a command that moved into the branches before. */
    private static boolean isHelperDrop(LogicalPlan plan) {
        return plan instanceof Drop drop && drop.removals().stream().allMatch(removal -> removal.name().startsWith(HELPER_PREFIX));
    }

    /** Whether an {@code EVAL} is made of helper columns and copies of aliases, which move into the branches as they are. */
    private static boolean isHelperEval(Eval eval) {
        return eval.fields().stream().allMatch(field -> field.name().startsWith(HELPER_PREFIX));
    }

    private static final String HELPER_PREFIX = "$$nested_any_";

    /**
     * The helper columns of a command, with the copies of the aliases they read that come before them. The copies are named after the
     * command, so that two commands that read the same alias each have, and drop, copies of their own.
     */
    private static final class Helpers {
        private final List<Alias> fields;
        private final String command;
        private final List<Alias> aliases = new ArrayList<>();
        private final Set<Integer> copied = new HashSet<>();

        private Helpers(List<Alias> fields, String command) {
            this.fields = fields;
            this.command = command;
        }

        boolean isEmpty() {
            return aliases.isEmpty();
        }

        List<Alias> aliases() {
            return aliases;
        }

        Set<Integer> suppliersOf(Expression expression, int before) {
            return suppliers(fields, nestedAnyReads(expression, before)).indices();
        }

        boolean hasSuppliers(Expression expression, int before) {
            return suppliersOf(expression, before).isEmpty() == false;
        }

        boolean isShadowed(Expression expression, int before) {
            return suppliers(fields, nestedAnyReads(expression, before)).shadowed();
        }

        /** Replaces each call of {@code NESTED_ANY} by a helper column, which is added after the copies of the aliases it reads. */
        Expression replaceCalls(Expression expression, int before) {
            return expression.transformDown(UnresolvedFunction.class, function -> {
                if (isNestedAny(function) == false) {
                    return function;
                }
                for (int supplier : suppliersOf(function, before)) {
                    if (copied.add(supplier)) {
                        Alias original = fields.get(supplier);
                        aliases.add(
                            new Alias(
                                original.source(),
                                freshName(command, supplier, original.name()),
                                renamed(original.child(), fields, supplier, command)
                            )
                        );
                    }
                }
                String name = HELPER_PREFIX + function.source().lineNumber() + "_" + function.source().columnNumber();
                aliases.add(new Alias(function.source(), name, renamed(function, fields, before, command)));
                return new UnresolvedAttribute(function.source(), name);
            });
        }
    }

    private static String freshName(String command, int index, String name) {
        return HELPER_PREFIX + "alias_" + command + "_" + index + "_" + name;
    }

    /**
     * The field before {@code before} that a read of a name refers to, the part of the name it defines, and whether it copies a
     * column, which is the only way it can supply a collection.
     */
    private record Definer(int index, String prefix, boolean copiesAColumn) {}

    /**
     * Finds the field a read of {@code name} refers to, as {@link BindNestedAny} binds it: the whole name before shorter prefixes, and
     * for each the latest earlier field of that name. A field that assigns anything but a column is found too, since it replaces the
     * earlier ones of its name. A {@code member} is a name read in the condition of {@code NESTED_ANY}, which is a field of a
     * collection whatever column has its whole name, so only the names it is under are looked up.
     */
    @Nullable
    private static Definer definerBefore(List<Alias> fields, String name, int before, boolean member) {
        for (int end = member ? name.lastIndexOf('.') : name.length(); end > 0; end = name.lastIndexOf('.', end - 1)) {
            String prefix = name.substring(0, end);
            for (int j = before - 1; j >= 0; j--) {
                Alias field = fields.get(j);
                if (field.name().equals(prefix)) {
                    return new Definer(j, prefix, field.child() instanceof UnresolvedAttribute && callsNestedAny(field.child()) == false);
                }
            }
        }
        return null;
    }

    /**
     * A name read before field {@code before}. A {@code member} is a field of a collection, read in the condition of
     * {@code NESTED_ANY}: it reads from the row only the collection it is under, never a column of its own name.
     */
    private record Read(String name, int before, boolean member) {
        /** Whether this read depends on a column called {@code defined}. */
        boolean dependsOn(String defined) {
            return name.startsWith(defined + ".") || (member == false && name.equals(defined));
        }
    }

    /**
     * The fields that some reads come from, directly or through each other, and whether one of the reads names a field that assigns
     * something other than a column. A call that reads such a name cannot move into the branches with copies of what it reads: there
     * is no collection to copy, and in the branches the name would read the branch's own column.
     */
    private record Suppliers(Set<Integer> indices, boolean shadowed) {}

    private static Suppliers suppliers(List<Alias> fields, Collection<Read> reads) {
        Set<Integer> chosen = new TreeSet<>();
        boolean shadowed = false;
        Deque<Read> queue = new ArrayDeque<>(reads);
        while (queue.isEmpty() == false) {
            Read read = queue.poll();
            Definer definer = definerBefore(fields, read.name(), read.before(), read.member());
            if (definer == null) {
                continue;
            }
            if (definer.copiesAColumn() == false) {
                shadowed = true;
            } else if (chosen.add(definer.index())) {
                queue.add(new Read(((UnresolvedAttribute) fields.get(definer.index()).child()).name(), definer.index(), false));
            }
        }
        return new Suppliers(chosen, shadowed);
    }

    /**
     * The expression with every read of an alias that an earlier field defines made to read the copy of that field, which the
     * command {@code command} made, instead.
     */
    private static Expression renamed(Expression expression, List<Alias> fields, int before, String command) {
        return renamed(expression, fields, before, command, false);
    }

    private static Expression renamed(Expression expression, List<Alias> fields, int before, String command, boolean member) {
        if (expression instanceof UnresolvedAttribute attribute) {
            Definer definer = definerBefore(fields, attribute.name(), before, member);
            if (definer == null || definer.copiesAColumn() == false) {
                return attribute;
            }
            String copy = freshName(command, definer.index(), definer.prefix()) + attribute.name().substring(definer.prefix().length());
            // A field of the collection is unknown when the copy is no collection: report it under the name the query wrote.
            String unknown = member ? UnresolvedAttribute.errorMessage(attribute.name(), List.of()) : null;
            return new UnresolvedAttribute(attribute.source(), copy, unknown);
        }
        List<Expression> children = expression.children();
        List<Expression> renamedChildren = new ArrayList<>(children.size());
        for (int i = 0; i < children.size(); i++) {
            boolean childIsMember = member || readsMembers(expression, i);
            renamedChildren.add(renamed(children.get(i), fields, before, command, childIsMember));
        }
        return renamedChildren.equals(children) ? expression : expression.replaceChildren(renamedChildren);
    }

    /** The names the calls of {@code NESTED_ANY} in an expression read before field {@code before}. */
    private static List<Read> nestedAnyReads(Expression expression, int before) {
        List<Read> reads = new ArrayList<>();
        collectReads(expression, before, false, false, reads);
        return reads;
    }

    /** The names an expression reads. */
    private static List<Read> reads(Expression expression) {
        List<Read> reads = new ArrayList<>();
        collectReads(expression, 0, true, false, reads);
        return reads;
    }

    /**
     * The names an expression reads, with whether each is read in the condition of {@code NESTED_ANY}: every name if {@code all},
     * otherwise only those inside calls of {@code NESTED_ANY}.
     */
    private static void collectReads(Expression expression, int before, boolean all, boolean member, List<Read> reads) {
        if (expression instanceof UnresolvedAttribute attribute) {
            if (all) {
                reads.add(new Read(attribute.name(), before, member));
            }
            return;
        }
        boolean nestedAny = expression instanceof UnresolvedFunction function && isNestedAny(function);
        List<Expression> children = expression.children();
        for (int i = 0; i < children.size(); i++) {
            collectReads(children.get(i), before, all || nestedAny, member || readsMembers(expression, i), reads);
        }
    }

    /**
     * Whether child {@code i} of an expression is the condition of a call of {@code NESTED_ANY}, whose names are fields of the
     * collection, rather than the collection it names first.
     */
    private static boolean readsMembers(Expression expression, int i) {
        return expression instanceof UnresolvedFunction function && isNestedAny(function) && (function.children().size() == 1 || i > 0);
    }

    private static boolean isNestedAny(UnresolvedFunction function) {
        return function.name().equalsIgnoreCase("nested_any");
    }

    private static boolean readsOutsideNestedAny(Expression expression) {
        if (expression instanceof UnresolvedFunction function && isNestedAny(function)) {
            return false;
        }
        if (expression instanceof UnresolvedAttribute) {
            return true;
        }
        return expression.children().stream().anyMatch(DistributeNestedOverBranches::readsOutsideNestedAny);
    }

    private static Set<String> readBy(List<UnaryPlan> between) {
        Set<String> read = new HashSet<>();
        for (UnaryPlan command : between) {
            command.expressions().forEach(e -> e.forEachDown(UnresolvedAttribute.class, a -> read.add(a.name())));
        }
        return read;
    }

    private static Set<String> definedBy(List<UnaryPlan> between) {
        Set<String> defined = new HashSet<>();
        for (UnaryPlan command : between) {
            if (command instanceof Eval eval) {
                eval.fields().forEach(f -> defined.add(f.name()));
            }
        }
        return defined;
    }

    /** The part of a command that reads nested documents, and what is left of it for after the merge. */
    private record Split(UnaryPlan moved, @Nullable UnaryPlan rest) {}

    private static LogicalPlan distribute(UnaryPlan unary, List<UnaryPlan> between, MergePlan merge, Assignments assignments) {
        Split split = split(unary);
        List<Alias> suppliers = List.of();
        if (unary instanceof NestedExpand expand && expand.target() != null) {
            String target = expand.target().name();
            Suppliers found = suppliers(assignments.fields(), List.of(new Read(target, assignments.fields().size(), false)));
            if (found.shadowed() == false) {
                suppliers = found.indices().stream().map(assignments.fields()::get).toList();
            }
            List<Alias> copies = suppliers;
            if (copies.isEmpty() == false && between.stream().anyMatch(command -> readsOrDefinesUnder(command, target, copies))) {
                return unary;
            }
        }
        if (suppliers.isEmpty()) {
            Set<String> defined = definedBy(between);
            List<Read> reads = new ArrayList<>();
            split.moved().expressions().forEach(e -> reads.addAll(reads(e)));
            if (readsAnyOf(reads, defined)) {
                return unary;
            }
            if (unary instanceof NestedExpand expand
                && expand.target() != null
                && between.stream().anyMatch(command -> touches(command, expand.target().name()))) {
                return unary;
            }
        }
        LogicalPlan result = intoBranches(split.moved(), merge, suppliers);
        for (int i = between.size() - 1; i >= 0; i--) {
            result = between.get(i).replaceChild(result);
        }
        return split.rest() == null ? result : split.rest().replaceChild(result);
    }

    /**
     * Whether a command reads a name below the collection an expansion reads through an alias, or defines the alias or a name below
     * it other than by one of the fields that supply the alias. Below the merge, the expansion would make those names columns of the
     * expansion, which the command, as written, does not see. Also whether a command other than those fields reads the name of one of
     * them: the fields are copied into the branches under their own names, so the command would read the collection instead of the
     * column it reads as written.
     */
    private static boolean readsOrDefinesUnder(UnaryPlan command, String target, List<Alias> suppliers) {
        Set<String> reads = new HashSet<>();
        command.expressions()
            .stream()
            .filter(e -> suppliers.stream().noneMatch(supplier -> supplier == e))
            .forEach(e -> e.forEachDown(UnresolvedAttribute.class, a -> reads.add(a.name())));
        if (reads.stream().anyMatch(name -> name.startsWith(target + "."))) {
            return true;
        }
        if (suppliers.stream().anyMatch(supplier -> reads.contains(supplier.name()))) {
            return true;
        }
        return command instanceof Eval eval
            && eval.fields()
                .stream()
                .anyMatch(
                    field -> field.name().startsWith(target + ".")
                        || (field.name().equals(target) && suppliers.stream().noneMatch(supplier -> supplier == field))
                );
    }

    /**
     * Whether a command reads or defines the collection or a name below it. Such a name is a column of the expansion, which is moved
     * under the command, so the command would read columns that, as written, it cannot see.
     */
    private static boolean touches(UnaryPlan command, String collection) {
        Set<String> names = new HashSet<>();
        command.expressions().forEach(e -> e.forEachDown(UnresolvedAttribute.class, a -> names.add(a.name())));
        if (command instanceof Eval eval) {
            eval.fields().forEach(f -> names.add(f.name()));
        }
        return names.stream().anyMatch(name -> name.equals(collection) || name.startsWith(collection + "."));
    }

    private static Split split(UnaryPlan unary) {
        if (unary instanceof Filter filter) {
            List<Expression> conjuncts = Predicates.splitAnd(filter.condition());
            List<Expression> nested = conjuncts.stream().filter(DistributeNestedOverBranches::callsNestedAny).toList();
            List<Expression> rest = conjuncts.stream().filter(e -> callsNestedAny(e) == false).toList();
            Filter moved = new Filter(filter.source(), filter.child(), Predicates.combineAnd(nested));
            return new Split(moved, rest.isEmpty() ? null : new Filter(filter.source(), filter.child(), Predicates.combineAnd(rest)));
        }
        if (unary instanceof Eval eval) {
            List<Alias> nested = eval.fields().stream().filter(f -> callsNestedAny(f.child())).toList();
            List<Alias> rest = eval.fields().stream().filter(f -> callsNestedAny(f.child()) == false).toList();
            if (rest.isEmpty() == false && independent(nested, rest)) {
                return new Split(new Eval(eval.source(), eval.child(), nested), new Eval(eval.source(), eval.child(), rest));
            }
        }
        return new Split(unary, null);
    }

    /** Whether no field of one list reads or redefines a name the other defines, so the two lists can run in either order. */
    private static boolean independent(List<Alias> first, List<Alias> second) {
        Set<String> firstNames = names(first);
        Set<String> secondNames = names(second);
        return readsAnyOf(reads(first), secondNames) == false
            && readsAnyOf(reads(second), firstNames) == false
            && firstNames.stream().noneMatch(secondNames::contains);
    }

    /** Whether a read depends on a defined name. */
    private static boolean readsAnyOf(Collection<Read> reads, Set<String> defined) {
        return reads.stream().anyMatch(read -> defined.stream().anyMatch(read::dependsOn));
    }

    private static Set<String> names(List<Alias> fields) {
        Set<String> names = new HashSet<>();
        fields.forEach(f -> names.add(f.name()));
        return names;
    }

    private static List<Read> reads(List<Alias> fields) {
        List<Read> reads = new ArrayList<>();
        fields.forEach(f -> reads.addAll(reads(f.child())));
        return reads;
    }

    private static LogicalPlan intoBranches(UnaryPlan command, MergePlan merge, List<Alias> suppliers) {
        return merge.replaceSubPlans(merge.children().stream().map(branch -> into(command, branch, suppliers)).toList());
    }

    private static boolean readsNested(UnaryPlan plan) {
        if (plan instanceof NestedExpand expand) {
            return expand.bound() == false;
        }
        return (plan instanceof Filter || plan instanceof Eval)
            && plan.expressions().stream().anyMatch(DistributeNestedOverBranches::callsNestedAny);
    }

    private static boolean callsNestedAny(Expression expression) {
        return expression.anyMatch(e -> e instanceof UnresolvedFunction function && isNestedAny(function));
    }

    private static LogicalPlan into(UnaryPlan command, LogicalPlan branch, List<Alias> suppliers) {
        if (branch instanceof Subquery subquery) {
            return subquery.replaceChild(distributeOverBranches(command.replaceChild(withSuppliers(command, subquery.child(), suppliers))));
        }
        return distributeOverBranches(command.replaceChild(withSuppliers(command, branch, suppliers)));
    }

    private static LogicalPlan withSuppliers(UnaryPlan command, LogicalPlan child, List<Alias> suppliers) {
        return suppliers.isEmpty() ? child : new Eval(command.source(), child, suppliers);
    }
}
