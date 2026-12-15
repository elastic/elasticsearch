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
 * every branch. A branch that is itself a merge, behind such commands, gets what moves in turn.
 * <ul>
 *     <li>A {@code NESTED_EXPAND} moves whole.</li>
 *     <li>The conjuncts of a {@code WHERE} that call {@code NESTED_ANY} move; the others stay after the merge, where a column that
 *     some branches lack is still null for them.</li>
 *     <li>An {@code EVAL} stays after the merge as it is written, so its columns keep their order. Each call of {@code NESTED_ANY}
 *     in it is computed in the branches as a helper column, which the {@code EVAL} reads where the call was.</li>
 * </ul>
 * A command that moves must still read what it read where it was written. Inside {@code NESTED_ANY} the condition reads fields of
 * its collection only, never a column of the row, so the one name it reads from the row is the collection: the column of exactly
 * the name of its first argument, or, without one, the column the names of the condition are under. That column may be an alias
 * that an {@code EVAL} between the call and the merge, or an earlier field of the call's own {@code EVAL}, defines. Those
 * assignments are copied into the branches under names of their own, one for each assignment, so the copies neither replace a name
 * another command reads nor read the wrong one of two assignments of the same name; the originals stay.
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
        List<Alias> fields = assignments(unary, between);
        Extraction extraction = extract(unary, fields, fields.size() - ownFields(unary));
        if (extraction.helpers().isEmpty()) {
            return distribute(unary, between, merge, fields);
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
     * {@code EVAL}, in the order they are assigned: from the merge up.
     */
    private static List<Alias> assignments(UnaryPlan unary, List<UnaryPlan> between) {
        List<Alias> fields = new ArrayList<>();
        for (int i = between.size() - 1; i >= 0; i--) {
            if (between.get(i) instanceof Eval eval) {
                fields.addAll(eval.fields());
            }
        }
        if (unary instanceof Eval eval) {
            fields.addAll(eval.fields());
        }
        return fields;
    }

    private static int ownFields(UnaryPlan unary) {
        return unary instanceof Eval eval ? eval.fields().size() : 0;
    }

    /**
     * The calls of {@code NESTED_ANY} of a command that are computed in the branches as helper columns, after copies of the aliases
     * their collection is read through, and the command, which stays after the merge and reads each helper where its call was.
     * Every call of an {@code EVAL} is one, so that the {@code EVAL} keeps its place and the order of its columns. A conjunct of a
     * {@code WHERE} is one when it reads a column outside {@code NESTED_ANY}, which some branch may lack, or reads its collection
     * through an alias; otherwise it moves as it is. A call whose collection is a column that an assignment of something other than
     * a column replaced is none: it stays after the merge, where it fails as it would without one.
     */
    private record Extraction(List<Alias> helpers, UnaryPlan rest) {}

    private static Extraction extract(UnaryPlan unary, List<Alias> fields, int ownStart) {
        Helpers helpers = new Helpers(fields, unary.source().lineNumber() + "_" + unary.source().columnNumber());
        if (unary instanceof Filter filter) {
            List<Expression> conjuncts = new ArrayList<>();
            for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
                boolean extract = callsNestedAny(conjunct)
                    && helpers.isShadowed(conjunct, fields.size()) == false
                    && (readsOutsideNestedAny(conjunct) || helpers.hasSuppliers(conjunct, fields.size()));
                conjuncts.add(extract ? helpers.replaceCalls(conjunct, fields.size()) : conjunct);
            }
            return helpers.isEmpty()
                ? new Extraction(List.of(), unary)
                : new Extraction(helpers.aliases(), new Filter(filter.source(), filter.child(), Predicates.combineAnd(conjuncts)));
        }
        if (unary instanceof Eval eval && isHelperEval(eval) == false) {
            List<Alias> own = new ArrayList<>(eval.fields().size());
            for (int i = 0; i < eval.fields().size(); i++) {
                Alias field = eval.fields().get(i);
                boolean extract = callsNestedAny(field.child()) && helpers.isShadowed(field.child(), ownStart + i) == false;
                own.add(extract ? field.replaceChild(helpers.replaceCalls(field.child(), ownStart + i)) : field);
            }
            return helpers.isEmpty()
                ? new Extraction(List.of(), unary)
                : new Extraction(helpers.aliases(), new Eval(eval.source(), eval.child(), own));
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

        boolean hasSuppliers(Expression expression, int before) {
            return suppliers(fields, collections(expression, before)).indices().isEmpty() == false;
        }

        boolean isShadowed(Expression expression, int before) {
            return suppliers(fields, collections(expression, before)).shadowed();
        }

        /** Replaces each call of {@code NESTED_ANY} by a helper column, which is added after the copies of the aliases it reads. */
        Expression replaceCalls(Expression expression, int before) {
            return expression.transformDown(UnresolvedFunction.class, function -> {
                if (isNestedAny(function) == false) {
                    return function;
                }
                for (int supplier : suppliers(fields, collections(function, before)).indices()) {
                    if (copied.add(supplier)) {
                        Alias original = fields.get(supplier);
                        aliases.add(
                            new Alias(
                                original.source(),
                                freshName(command, supplier, original.name()),
                                copyOf((UnresolvedAttribute) original.child(), supplier)
                            )
                        );
                    }
                }
                String name = HELPER_PREFIX + function.source().lineNumber() + "_" + function.source().columnNumber();
                aliases.add(new Alias(function.source(), name, readingCopies(function, before)));
                return new UnresolvedAttribute(function.source(), name);
            });
        }

        /** The column a copied assignment reads, or the copy of it if an earlier assignment defines that column too. */
        private UnresolvedAttribute copyOf(UnresolvedAttribute column, int before) {
            Definer definer = definerBefore(fields, new CollectionRead(column.name(), before, true));
            return definer == null || definer.copiesAColumn() == false
                ? column
                : new UnresolvedAttribute(column.source(), freshName(command, definer.index(), definer.prefix()));
        }

        /**
         * The call with its collection read through the copy of the alias that defines it. Its first argument is replaced by the copy,
         * and so is the start of each name of the condition that is under it; without one, the names of the condition that are under
         * the alias start with the copy instead. A field that turns out to be unknown is reported under the name the query wrote.
         */
        private Expression readingCopies(UnresolvedFunction function, int before) {
            if (function.children().size() == 2 && function.children().getFirst() instanceof UnresolvedAttribute argument) {
                Definer definer = definerBefore(fields, new CollectionRead(argument.name(), before, true));
                if (definer == null || definer.copiesAColumn() == false) {
                    return function;
                }
                String copy = freshName(command, definer.index(), definer.prefix());
                Expression condition = function.children().get(1).transformDown(UnresolvedAttribute.class, field -> {
                    String name = field.name();
                    return name.startsWith(argument.name() + ".") ? underCopy(field, copy, argument.name().length()) : field;
                });
                return function.replaceChildren(List.of(new UnresolvedAttribute(argument.source(), copy), condition));
            }
            return function.transformDown(UnresolvedAttribute.class, field -> {
                Definer definer = definerBefore(fields, new CollectionRead(field.name(), before, false));
                return definer == null || definer.copiesAColumn() == false
                    ? field
                    : underCopy(field, freshName(command, definer.index(), definer.prefix()), definer.prefix().length());
            });
        }

        private static UnresolvedAttribute underCopy(UnresolvedAttribute field, String copy, int prefixLength) {
            String name = field.name();
            return new UnresolvedAttribute(
                field.source(),
                copy + name.substring(prefixLength),
                UnresolvedAttribute.errorMessage(name, null)
            );
        }
    }

    private static String freshName(String command, int index, String name) {
        return HELPER_PREFIX + "alias_" + command + "_" + index + "_" + name;
    }

    /**
     * A collection that a call of {@code NESTED_ANY} reads from the row, before field {@code before}: the column of exactly this
     * {@code name} if {@code exact}, otherwise the column one of the names this name is under is called.
     */
    private record CollectionRead(String name, int before, boolean exact) {
        /** Whether the collection may be the column called {@code defined}. */
        boolean mayBe(String defined) {
            return exact ? name.equals(defined) : name.startsWith(defined + ".");
        }
    }

    /**
     * The collections the calls of {@code NESTED_ANY} in an expression read: the first argument of a call that has one, otherwise
     * every name of the condition, as one of the names it is under.
     */
    private static List<CollectionRead> collections(Expression expression, int before) {
        List<CollectionRead> collections = new ArrayList<>();
        expression.forEachDown(UnresolvedFunction.class, function -> {
            if (isNestedAny(function) == false) {
                return;
            }
            if (function.children().size() == 2 && function.children().getFirst() instanceof UnresolvedAttribute argument) {
                collections.add(new CollectionRead(argument.name(), before, true));
            } else {
                function.forEachDown(UnresolvedAttribute.class, field -> collections.add(new CollectionRead(field.name(), before, false)));
            }
        });
        return collections;
    }

    /**
     * The field before {@code before} that a collection is read through, as {@link BindNestedAny} binds it: for an exact collection
     * the latest field of its name, otherwise the latest field of the longest name it is under that a field defines. The part of the
     * name the field defines, and whether the field copies a column, which is the only way it can supply a collection.
     */
    private record Definer(int index, String prefix, boolean copiesAColumn) {}

    @Nullable
    private static Definer definerBefore(List<Alias> fields, CollectionRead collection) {
        String name = collection.name();
        for (int end = collection.exact() ? name.length() : name.lastIndexOf('.'); end > 0; end = name.lastIndexOf('.', end - 1)) {
            String prefix = name.substring(0, end);
            for (int j = collection.before() - 1; j >= 0; j--) {
                Alias field = fields.get(j);
                if (field.name().equals(prefix)) {
                    return new Definer(j, prefix, field.child() instanceof UnresolvedAttribute);
                }
            }
            if (collection.exact()) {
                return null;
            }
        }
        return null;
    }

    /**
     * The fields that collections are read through, directly or through each other, and whether one of the collections is a column
     * that a field assigning something other than a column replaced. A call that reads such a collection cannot move into the
     * branches: there is no collection to copy, and in a branch the name would be the branch's own column.
     */
    private record Suppliers(Set<Integer> indices, boolean shadowed) {}

    private static Suppliers suppliers(List<Alias> fields, List<CollectionRead> collections) {
        Set<Integer> chosen = new TreeSet<>();
        boolean shadowed = false;
        Deque<CollectionRead> queue = new ArrayDeque<>(collections);
        while (queue.isEmpty() == false) {
            CollectionRead collection = queue.poll();
            Definer definer = definerBefore(fields, collection);
            if (definer == null) {
                continue;
            }
            if (definer.copiesAColumn() == false) {
                shadowed = true;
            } else if (chosen.add(definer.index())) {
                queue.add(new CollectionRead(((UnresolvedAttribute) fields.get(definer.index()).child()).name(), definer.index(), true));
            }
        }
        return new Suppliers(chosen, shadowed);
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

    private static Set<String> definedBy(List<UnaryPlan> between) {
        Set<String> defined = new HashSet<>();
        for (UnaryPlan command : between) {
            if (command instanceof Eval eval) {
                eval.fields().forEach(f -> defined.add(f.name()));
            }
        }
        return defined;
    }

    /**
     * Whether a command that moves reads a name that a command between it and the merge defines: a collection of a call of
     * {@code NESTED_ANY}, or a column outside one, as a name or one under it. In the branches it would read the branch's column.
     */
    private static boolean readsWhatIsDefinedBetween(UnaryPlan moved, Set<String> defined) {
        for (Expression expression : moved.expressions()) {
            if (collections(expression, 0).stream().anyMatch(collection -> defined.stream().anyMatch(collection::mayBe))) {
                return true;
            }
            Set<String> outside = new HashSet<>();
            columnsOutsideNestedAny(expression, outside);
            if (outside.stream().anyMatch(read -> defined.stream().anyMatch(name -> read.equals(name) || read.startsWith(name + ".")))) {
                return true;
            }
        }
        return false;
    }

    private static void columnsOutsideNestedAny(Expression expression, Set<String> columns) {
        if (expression instanceof UnresolvedFunction function && isNestedAny(function)) {
            return;
        }
        if (expression instanceof UnresolvedAttribute attribute) {
            columns.add(attribute.name());
            return;
        }
        expression.children().forEach(child -> columnsOutsideNestedAny(child, columns));
    }

    /** The part of a command that moves into the branches, and what is left of it for after the merge. */
    private record Split(UnaryPlan moved, @Nullable UnaryPlan rest) {}

    private static LogicalPlan distribute(UnaryPlan unary, List<UnaryPlan> between, MergePlan merge, List<Alias> fields) {
        Split split = split(unary);
        List<Alias> suppliers = List.of();
        if (unary instanceof NestedExpand expand && expand.target() != null) {
            String target = expand.target().name();
            Suppliers found = suppliers(fields, List.of(new CollectionRead(target, fields.size(), true)));
            if (found.shadowed() == false) {
                suppliers = found.indices().stream().map(fields::get).toList();
            }
            List<Alias> copies = suppliers;
            if (copies.isEmpty() == false && between.stream().anyMatch(command -> readsOrDefinesUnder(command, target, copies))) {
                return unary;
            }
        }
        if (suppliers.isEmpty()) {
            if (readsWhatIsDefinedBetween(split.moved(), definedBy(between))) {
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
        return new Split(unary, null);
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
