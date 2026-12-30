/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.analysis.rules.MergedNestedReads;
import org.elasticsearch.xpack.esql.analysis.rules.MergedNestedReads.BranchCollection;
import org.elasticsearch.xpack.esql.analysis.rules.MergedNestedReads.MergedColumn;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.AbstractNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.MergedNestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.plan.GeneratingPlan;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergeBranchAlignment;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MergedNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.core.util.CollectionUtils.combine;

/**
 * Moves a read of the collection of a merge's rows, {@link MergedNestedExpand} or {@link MergedNestedPredicate}, into each branch of
 * the merge, where the objects of each row are. This rule decides where the read goes and what the merge gets back: the child
 * columns of an expansion, a branch without one of them giving nulls, and the value of a predicate, a field a branch lacks reading
 * {@code null} and a search of one {@code false}. The collection analysis bound in each branch builds the read of its own objects
 * there, see {@link MergedNestedReads.BranchCollection}.
 * <p>
 * An expansion, and a condition that reads the merge's columns only, through renames and copies, move past the plans between them
 * and the merge that are the same for the rows of each branch as for the merged rows, see {@link MergedNestedReads#movesPast}. The
 * condition becomes a filter of each branch, so that the branch can search its child documents. Any other predicate becomes a column
 * each branch computes, past the plans that keep each row tied to its document, see {@link MergedNestedReads#keepsDocuments}. A read
 * that cannot move stays, and fails verification.
 */
public final class PushCollectionReadsIntoMerges extends OptimizerRules.OptimizerRule<LogicalPlan> {
    public PushCollectionReadsIntoMerges() {
        super(OptimizerRules.TransformDirection.DOWN);
    }

    @Override
    protected LogicalPlan rule(LogicalPlan plan) {
        if (plan instanceof MergedNestedExpand read) {
            return pushExpansion(read);
        }
        if ((plan instanceof Filter || plan instanceof Eval) && AbstractNestedPredicate.usedBy(plan, MergedNestedPredicate.class)) {
            return pushPredicates((UnaryPlan) plan);
        }
        return plan;
    }

    private static LogicalPlan pushExpansion(MergedNestedExpand read) {
        Chain chain = Chain.below(read.child(), plan -> MergedNestedReads.movesPast(plan) || plan instanceof Sample);
        List<Sample> samples = chain == null ? List.of() : chain.samples();
        if (samples.isEmpty() == false) {
            chain = chain.withoutSamples();
        }
        MergedColumn merged = MergedNestedReads.of(read.child(), read.column());
        if (chain == null
            || merged == null
            || merged.merge() != chain.merge()
            || read.branches().size() != chain.merge().children().size()) {
            return read;
        }
        // A child replaces a column of its name, as above the merge. Below a plan that defines that name, it goes by another name
        // up to the read, so that the plan's column does not hide it.
        boolean hidden = chain.defines(read.expanded());
        List<Attribute> carried = hidden ? read.expanded().stream().map(PushCollectionReadsIntoMerges::renamed).toList() : read.expanded();
        List<LogicalPlan> branches = new ArrayList<>();
        for (int i = 0; i < chain.merge().children().size(); i++) {
            LogicalPlan branch = sampled(chain.merge().children().get(i), samples);
            AbstractNestedExpand own = read.branches().get(i).expansion(read.source(), branch, merged.in(branch));
            branches.add(withChildren(read, carried, branch, own));
        }
        MergePlan merge = chain.merge().replaceSubPlansAndOutput(branches, combine(chain.merge().output(), carried));
        List<NamedExpression> output = new ArrayList<>(read.output());
        if (hidden) {
            for (int i = 0; i < carried.size(); i++) {
                Attribute child = read.expanded().get(i);
                output.set(output.indexOf(child), new Alias(read.source(), child.name(), carried.get(i), child.id()));
            }
        }
        return new Project(read.source(), chain.over(merge, carried), output);
    }

    /**
     * {@code branch} with the samples taken of the merge's rows. A sample keeps each row on its own, so sampling the rows of each
     * branch is the same, and the branch can then expand the rows it kept.
     */
    private static LogicalPlan sampled(LogicalPlan branch, List<Sample> samples) {
        LogicalPlan plan = branch;
        for (Sample sample : samples.reversed()) {
            plan = sample.replaceChild(plan);
        }
        return plan;
    }

    private static Attribute renamed(Attribute child) {
        return child.withName(TemporaryNameGenerator.locallyUniqueTemporaryName(child.name())).withId(new NameId());
    }

    /**
     * {@code branch} with the child columns of {@code read}, as {@code carried} names them, after its own columns: those of its own
     * expansion {@code own}, and {@code null} where it has none of that path and type.
     */
    private static LogicalPlan withChildren(
        MergedNestedExpand read,
        List<Attribute> carried,
        LogicalPlan branch,
        @Nullable AbstractNestedExpand own
    ) {
        Map<String, Attribute> ownByPath = new HashMap<>();
        if (own != null) {
            for (int i = 0; i < own.paths().size(); i++) {
                ownByPath.put(own.paths().get(i), own.expanded().get(i));
            }
        }
        Source source = read.source();
        List<Alias> children = new ArrayList<>();
        for (int i = 0; i < carried.size(); i++) {
            Attribute merged = carried.get(i);
            Attribute child = ownByPath.get(read.paths().get(i));
            children.add(
                child != null && child.dataType() == merged.dataType() && merged.dataType() != DataType.UNSUPPORTED
                    ? new Alias(source, merged.name(), child)
                    : MergeBranchAlignment.nullFill(source, merged)
            );
        }
        LogicalPlan input = own == null ? branch : own;
        return new Project(source, new Eval(source, input, children), combine(branch.output(), Expressions.asAttributes(children)));
    }

    private static LogicalPlan pushPredicates(UnaryPlan plan) {
        if (plan instanceof Filter filter) {
            Chain chain = Chain.below(filter.child(), MergedNestedReads::movesPast);
            if (chain != null && readsTheCollectionsOf(filter, chain.merge())) {
                LogicalPlan filtered = pushConditions(filter, chain);
                if (filtered != filter) {
                    return filtered;
                }
            }
        }
        Chain chain = Chain.below(plan.child(), MergedNestedReads::keepsDocuments);
        return chain != null && readsTheCollectionsOf(plan, chain.merge()) ? pushValues(plan, chain) : plan;
    }

    /** Whether each predicate of a merged collection of {@code plan} reads a collection of {@code merge}, bound for each branch. */
    private static boolean readsTheCollectionsOf(UnaryPlan plan, MergePlan merge) {
        List<MergedNestedPredicate> predicates = new ArrayList<>();
        plan.forEachExpression(MergedNestedPredicate.class, predicates::add);
        for (MergedNestedPredicate predicate : predicates) {
            MergedColumn merged = MergedNestedReads.of(plan.child(), predicate.column());
            if (merged == null || merged.merge() != merge || predicate.branches().size() != merge.children().size()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Moves the conditions of {@code filter} that read the merge's columns only, and a predicate of a merged collection, into each
     * branch, as a filter. The rest stays.
     */
    private static LogicalPlan pushConditions(Filter filter, Chain chain) {
        List<Expression> pushed = new ArrayList<>();
        List<Expression> kept = new ArrayList<>();
        for (Expression condition : Predicates.splitAnd(filter.condition())) {
            boolean reads = condition.anyMatch(MergedNestedPredicate.class::isInstance);
            (reads && readsTheMergeOnly(condition, filter.child(), chain.merge()) ? pushed : kept).add(condition);
        }
        if (pushed.isEmpty()) {
            return filter;
        }
        Expression condition = Predicates.combineAnd(pushed);
        List<LogicalPlan> branches = new ArrayList<>();
        for (int i = 0; i < chain.merge().children().size(); i++) {
            LogicalPlan branch = chain.merge().children().get(i);
            branches.add(new Filter(filter.source(), branch, inBranch(condition, filter.child(), branch, i)));
        }
        LogicalPlan below = chain.over(chain.merge().replaceSubPlans(branches), List.of());
        return kept.isEmpty() ? below : filter.with(below, Predicates.combineAnd(kept));
    }

    /** Makes each predicate of a merged collection of {@code plan} a column that each branch computes. */
    private static LogicalPlan pushValues(UnaryPlan plan, Chain chain) {
        Map<MergedNestedPredicate, Alias> values = new LinkedHashMap<>();
        plan.forEachExpression(
            MergedNestedPredicate.class,
            predicate -> values.computeIfAbsent(
                predicate,
                p -> new Alias(p.source(), TemporaryNameGenerator.locallyUniqueTemporaryName("nested_any"), p)
            )
        );
        List<LogicalPlan> branches = new ArrayList<>();
        for (int i = 0; i < chain.merge().children().size(); i++) {
            LogicalPlan branch = chain.merge().children().get(i);
            List<Alias> computed = new ArrayList<>();
            for (Alias value : values.values()) {
                computed.add(new Alias(value.source(), value.name(), inBranch(value.child(), plan.child(), branch, i), null, true));
            }
            branches.add(new Eval(plan.source(), branch, computed));
        }
        List<Attribute> columns = Expressions.asAttributes(List.copyOf(values.values()));
        MergePlan merge = chain.merge().replaceSubPlansAndOutput(branches, combine(chain.merge().output(), columns));
        LogicalPlan over = chain.over(merge, columns);
        if (over.outputSet().containsAll(columns) == false) {
            return plan;
        }
        LogicalPlan read = plan.replaceChild(over)
            .transformExpressionsOnly(MergedNestedPredicate.class, predicate -> values.get(predicate).toAttribute());
        return new Project(plan.source(), read, plan.output());
    }

    /** Whether {@code condition}, of a plan over {@code input}, reads only columns of {@code merge}, through renames and copies. */
    private static boolean readsTheMergeOnly(Expression condition, LogicalPlan input, MergePlan merge) {
        for (Attribute attribute : condition.references()) {
            MergedColumn merged = MergedNestedReads.of(input, attribute);
            if (merged == null || merged.merge() != merge) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code expression}, of a plan over {@code input}, as {@code branch} computes it: each column the branch's column of that merge
     * column, and each predicate of a merged collection bound to the collection of the branch.
     */
    private static Expression inBranch(Expression expression, LogicalPlan input, LogicalPlan branch, int index) {
        return expression.transformDown(Expression.class, e -> {
            if (e instanceof MergedNestedPredicate predicate) {
                return predicateInBranch(predicate, input, branch, index);
            }
            if (e instanceof Attribute attribute) {
                MergedColumn merged = MergedNestedReads.of(input, attribute);
                Attribute own = merged == null ? null : merged.in(branch);
                return own == null ? e : own;
            }
            return e;
        });
    }

    /**
     * {@code predicate}, of a plan over {@code input}, as the {@code index}th branch of the merge computes it: over the fields of its
     * objects that analysis bound for it, a field it lacks reading {@code null} and a search of one {@code false}, and {@code false}
     * where its rows have no objects.
     */
    private static Expression predicateInBranch(MergedNestedPredicate predicate, LogicalPlan input, LogicalPlan branch, int index) {
        BranchCollection read = predicate.branches().get(index);
        MergedColumn merged = MergedNestedReads.of(input, predicate.column());
        Attribute column = merged == null ? null : merged.in(branch);
        Map<NameId, Expression> fields = new HashMap<>();
        List<Attribute> inputs = new ArrayList<>();
        List<String> paths = new ArrayList<>();
        for (int i = 0; i < predicate.inputs().size(); i++) {
            Attribute merge = predicate.inputs().get(i);
            Attribute own = read.fields().get(predicate.relativePaths().get(i));
            if (own == null) {
                fields.put(merge.id(), new Literal(merge.source(), null, merge.dataType()));
            } else {
                fields.put(merge.id(), own);
                inputs.add(own);
                paths.add(predicate.relativePaths().get(i));
            }
        }
        Expression body = MergedNestedReads.withoutSearchesOf(
            predicate.body(),
            field -> field instanceof Attribute attribute && fields.get(attribute.id()) instanceof Literal
        ).transformUp(Attribute.class, attribute -> fields.getOrDefault(attribute.id(), attribute));
        return read.predicate(predicate.source(), predicate.path(), body, inputs, paths, column, predicate.configuration());
    }

    /** The plans between a read and a merge, top first, each of which the read moves past. */
    private record Chain(List<LogicalPlan> plans, MergePlan merge) {
        /** The plans below {@code input} that {@code passes} accepts, down to a merge, or {@code null} if a plan before it does not. */
        @Nullable
        static Chain below(LogicalPlan input, Predicate<LogicalPlan> passes) {
            List<LogicalPlan> plans = new ArrayList<>();
            LogicalPlan plan = input;
            while (passes.test(plan)) {
                plans.add(plan);
                plan = MergedNestedReads.input(plan);
            }
            return plan instanceof MergePlan merge ? new Chain(plans, merge) : null;
        }

        /** The samples of the chain, top first. */
        List<Sample> samples() {
            return plans.stream().filter(Sample.class::isInstance).map(Sample.class::cast).toList();
        }

        /**
         * This chain with its samples taken of the merge's rows instead, or {@code null} where that is another sample: a
         * {@code MV_EXPAND} below one gives it several rows for a row of the merge, each kept on its own.
         */
        @Nullable
        Chain withoutSamples() {
            boolean sampled = false;
            for (LogicalPlan plan : plans) {
                sampled |= plan instanceof Sample;
                if (sampled && plan instanceof MvExpand) {
                    return null;
                }
            }
            return new Chain(plans.stream().filter(plan -> plan instanceof Sample == false).toList(), merge);
        }

        /** The same plans over {@code newMerge}, each projection keeping {@code columns} too. */
        LogicalPlan over(MergePlan newMerge, List<Attribute> columns) {
            LogicalPlan plan = newMerge;
            for (int i = plans.size() - 1; i >= 0; i--) {
                LogicalPlan above = plans.get(i);
                if (above instanceof Project project) {
                    plan = new Project(project.source(), plan, combine(project.projections(), columns));
                } else if (above instanceof Join join) {
                    plan = join.replaceLeft(plan);
                } else {
                    plan = ((UnaryPlan) above).replaceChild(plan);
                }
            }
            return plan;
        }

        /** Whether the merge or a plan of the chain has a column named like one of {@code columns}, which they would hide. */
        boolean defines(List<Attribute> columns) {
            Set<String> names = new HashSet<>(Expressions.names(columns));
            List<NamedExpression> defined = new ArrayList<>(merge.output());
            for (LogicalPlan plan : plans) {
                if (plan instanceof Project project) {
                    defined.addAll(project.projections());
                } else if (plan instanceof GeneratingPlan<?> generating) {
                    defined.addAll(generating.generatedAttributes());
                }
            }
            return defined.stream().anyMatch(column -> names.contains(column.name()));
        }
    }
}
