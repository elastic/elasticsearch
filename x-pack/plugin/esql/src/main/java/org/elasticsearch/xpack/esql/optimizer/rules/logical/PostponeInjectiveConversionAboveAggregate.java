/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Postpones total, element-wise, injective widening conversions on {@code STATS BY} keys above
 * {@link Aggregate} so aggregation hashes narrow source types instead of formatted strings.
 */
public final class PostponeInjectiveConversionAboveAggregate extends Rule<LogicalPlan, LogicalPlan>
    implements
        OptimizerRules.LocalAware<LogicalPlan> {

    private static final Set<DataType> EXACT_POSTPONABLE_SOURCE_TYPES = Set.of(
        DataType.INTEGER,
        DataType.LONG,
        DataType.UNSIGNED_LONG,
        DataType.BOOLEAN
    );

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        return plan.transformDownSkipBranch((node, skipBranch) -> {
            if (node instanceof OrderBy orderBy) {
                LogicalPlan transformed = tryTransformUnderSort(orderBy, orderBy.order(), orderBy.child());
                if (transformed != null) {
                    skipBranch.set(true);
                    return transformed;
                }
            } else if (node instanceof TopN topN) {
                LogicalPlan transformed = tryTransformUnderSort(topN, topN.order(), topN.child());
                if (transformed != null) {
                    skipBranch.set(true);
                    return transformed;
                }
            } else if (node instanceof Aggregate aggregate) {
                skipBranch.set(true);
                return postponeAggregate(aggregate, AttributeSet.EMPTY);
            }
            return node;
        });
    }

    @Override
    public Rule<LogicalPlan, LogicalPlan> local() {
        return null;
    }

    private LogicalPlan tryTransformUnderSort(UnaryPlan sortNode, List<Order> order, LogicalPlan sortChild) {
        List<UnaryPlan> wrappers = new ArrayList<>();
        LogicalPlan current = sortChild;
        while (current instanceof Project || current instanceof Eval) {
            UnaryPlan wrapper = (UnaryPlan) current;
            wrappers.add(wrapper);
            current = wrapper.child();
        }
        if (!(current instanceof Aggregate aggregate)) {
            return null;
        }
        SortGuard sortGuard = resolveSortGuard(sortNode, order, wrappers, aggregate);
        if (sortGuard.skipAll()) {
            return sortNode;
        }
        LogicalPlan rewritten = postponeAggregate(aggregate, sortGuard.protectedGroupings());
        if (rewritten == aggregate) {
            return sortNode;
        }
        for (int i = wrappers.size() - 1; i >= 0; i--) {
            rewritten = wrappers.get(i).replaceChild(rewritten);
        }
        return sortNode.replaceChild(rewritten);
    }

    private static SortGuard resolveSortGuard(UnaryPlan sortNode, List<Order> orders, List<UnaryPlan> wrappers, Aggregate aggregate) {
        if (orders.isEmpty()) {
            return SortGuard.NONE;
        }
        AttributeSet.Builder protectedBuilder = AttributeSet.builder(orders.size());
        Attribute primaryGroupAttr = null;
        for (Order order : orders) {
            Attribute attr = Expressions.attribute(order.child());
            if (attr == null) {
                return SortGuard.NONE;
            }
            for (UnaryPlan wrapper : wrappers) {
                List<? extends NamedExpression> expressions = switch (wrapper) {
                    case Project project -> project.projections();
                    case Eval eval -> eval.fields();
                    default -> throw new AssertionError("unexpected wrapper: " + wrapper.getClass().getName());
                };
                attr = resolveAliasAttribute(attr, expressions, wrapper instanceof Eval);
                if (attr == null) {
                    return SortGuard.NONE;
                }
            }
            attr = resolveAliasAttribute(attr, aggregate.aggregates(), true);
            if (attr == null || isGroupingAttribute(attr, aggregate.groupings()) == false) {
                return SortGuard.NONE;
            }
            if (primaryGroupAttr == null) {
                primaryGroupAttr = attr;
            }
            protectedBuilder.add(attr);
        }
        // PushTopNIntoExternalSource requires TopNExec -> AggregateExec directly with no intervening Eval;
        // HoistProjects / PushDownAndCombineOrderBy lift Project wrappers above OrderBy (and Limit), so
        // Project wrappers between OrderBy and Aggregate are transparent for TopN pushdown.
        boolean transparentWrappers = wrappers.isEmpty()
            || (sortNode instanceof OrderBy && wrappers.stream().allMatch(Project.class::isInstance));
        boolean skipAll = transparentWrappers
            && aggregate.anyMatch(ExternalRelation.class::isInstance)
            && isExternalTopNPrimaryType(primaryGroupAttr.dataType());
        return new SortGuard(protectedBuilder.build(), skipAll);
    }

    private static boolean isGroupingAttribute(Attribute target, List<Expression> groupings) {
        for (Expression grouping : groupings) {
            if (grouping instanceof Attribute groupAttr && groupAttr.semanticEquals(target)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isExternalTopNPrimaryType(DataType dataType) {
        ElementType elementType;
        try {
            elementType = PlannerUtils.toElementType(dataType);
        } catch (RuntimeException ignored) {
            return false;
        }
        return elementType == ElementType.LONG || elementType == ElementType.BYTES_REF;
    }

    private static Attribute resolveAliasAttribute(
        Attribute target,
        List<? extends NamedExpression> expressions,
        boolean nullOnNonAttributeDefinition
    ) {
        for (NamedExpression ne : expressions) {
            if (ne.toAttribute().semanticEquals(target)) {
                return Alias.unwrap(ne) instanceof Attribute unwrapped ? unwrapped : (nullOnNonAttributeDefinition ? null : target);
            }
        }
        return target;
    }

    private LogicalPlan postponeAggregate(Aggregate aggregate, AttributeSet protectedSortGroupings) {
        LogicalPlan child = apply(aggregate.child());
        Aggregate currentAggregate = child == aggregate.child() ? aggregate : aggregate.replaceChild(child);

        if (shouldSkipAggregate(currentAggregate)) {
            return currentAggregate;
        }

        Eval childEval = (Eval) currentAggregate.child();
        AttributeMap<Alias> childEvalAliases = indexEvalAliases(childEval);
        AttributeSet nonPassthroughRefs = computeNonPassthroughAggregateReferences(currentAggregate);

        AttributeSet.Builder existingGroupingAttrsBuilder = AttributeSet.builder();
        for (Expression grouping : currentAggregate.groupings()) {
            if (grouping instanceof Attribute attr) {
                existingGroupingAttrsBuilder.add(attr);
            }
        }
        AttributeSet existingGroupingAttrs = existingGroupingAttrsBuilder.build();
        AttributeSet.Builder seenSourceAttrs = AttributeSet.builder();

        Map<NameId, PostponedConversion> candidates = new HashMap<>();
        for (Expression grouping : currentAggregate.groupings()) {
            PostponedConversion candidate = candidateFor(
                grouping,
                protectedSortGroupings,
                childEvalAliases,
                nonPassthroughRefs,
                existingGroupingAttrs,
                seenSourceAttrs
            );
            if (candidate != null) {
                seenSourceAttrs.add(candidate.srcAttr());
                candidates.put(candidate.convAttr().id(), candidate);
            }
        }

        while (candidates.isEmpty() == false) {
            List<Expression> newGroupings = new ArrayList<>(currentAggregate.groupings().size());
            AttributeMap.Builder<PostponedConversion> postponedByAttrBuilder = AttributeMap.builder(candidates.size());
            for (Expression grouping : currentAggregate.groupings()) {
                PostponedConversion candidate = grouping instanceof Attribute attr ? candidates.get(attr.id()) : null;
                if (candidate == null) {
                    newGroupings.add(grouping);
                } else {
                    newGroupings.add(candidate.srcAttr());
                    postponedByAttrBuilder.put(candidate.convAttr(), candidate);
                }
            }

            AttributeMap<PostponedConversion> postponedByAttr = postponedByAttrBuilder.build();
            List<NamedExpression> newAggregates = new ArrayList<>(currentAggregate.aggregates().size());
            List<Alias> postAggregateEvals = new ArrayList<>();
            AttributeSet.Builder emittedSrcAggAttrs = AttributeSet.builder();
            Set<String> fixedOutputNames = new HashSet<>();

            for (NamedExpression aggExpr : currentAggregate.aggregates()) {
                PostponedConversion postponed = matchingPostponed(aggExpr, postponedByAttr);
                if (postponed == null) {
                    newAggregates.add(aggExpr);
                    fixedOutputNames.add(aggExpr.name());
                } else {
                    if (emittedSrcAggAttrs.contains(postponed.srcAttr()) == false) {
                        emittedSrcAggAttrs.add(postponed.srcAttr());
                        newAggregates.add(postponed.srcAttr());
                    }
                    Expression postExpr = postponed.conversion().replaceChildren(List.of(postponed.srcAttr()));
                    postAggregateEvals.add(PruneRedundantAggregateGroupings.reconstruct(aggExpr, postExpr));
                }
            }

            // Reject any postponed conversion whose raw source attribute name collides with a retained
            // aggregate output name or another postponed source attribute name (Aggregate.output() uses
            // last-output-wins by name).
            Set<String> seenPostponedSrcNames = new HashSet<>();
            boolean dropped = false;
            for (PostponedConversion postponed : List.copyOf(candidates.values())) {
                String srcName = postponed.srcAttr().name();
                if (fixedOutputNames.contains(srcName) || seenPostponedSrcNames.add(srcName) == false) {
                    candidates.remove(postponed.convAttr().id());
                    dropped = true;
                }
            }
            if (dropped) {
                continue;
            }

            // Reject any postponed conversion whose raw source attribute ID is shadowed in the pruned child
            // (e.g. a retained Eval field rebinds the same column name before/after the conversion).
            LogicalPlan rebuiltChild = PruneRedundantAggregateGroupings.pruneUnusedChildEvals(childEval, newGroupings, newAggregates);
            AttributeSet rebuiltChildOutput = rebuiltChild.outputSet();
            for (PostponedConversion postponed : List.copyOf(candidates.values())) {
                if (rebuiltChildOutput.contains(postponed.srcAttr()) == false) {
                    candidates.remove(postponed.convAttr().id());
                    dropped = true;
                }
            }
            if (dropped) {
                continue;
            }

            LogicalPlan result = currentAggregate.with(rebuiltChild, newGroupings, newAggregates);
            if (postAggregateEvals.isEmpty() == false) {
                Source source = currentAggregate.source();
                result = new Eval(source, result, postAggregateEvals);
                result = new Project(source, result, currentAggregate.aggregates().stream().map(NamedExpression::toAttribute).toList());
            }
            return result;
        }

        return currentAggregate;
    }

    private static boolean shouldSkipAggregate(Aggregate aggregate) {
        return aggregate.getClass() != Aggregate.class
            || aggregate.groupings().isEmpty()
            || aggregate.expressionsResolved() == false
            || (aggregate.child() instanceof Eval) == false
            || aggregate.child().anyMatch(StubRelation.class::isInstance);
    }

    private static AttributeMap<Alias> indexEvalAliases(Eval childEval) {
        AttributeMap.Builder<Alias> builder = AttributeMap.builder(childEval.fields().size());
        for (Alias alias : childEval.fields()) {
            builder.put(alias.toAttribute(), alias);
        }
        return builder.build();
    }

    private static AttributeSet computeNonPassthroughAggregateReferences(Aggregate aggregate) {
        AttributeSet.Builder refs = AttributeSet.builder();
        for (NamedExpression aggExpr : aggregate.aggregates()) {
            if (isGroupingPassthrough(aggExpr, aggregate.groupings()) == false) {
                refs.addAll(aggExpr.references());
            }
        }
        return refs.build();
    }

    private static boolean isGroupingPassthrough(NamedExpression aggExpr, List<Expression> groupings) {
        Attribute aggAttr = aggExpr.toAttribute();
        Expression unwrapped = Alias.unwrap(aggExpr);
        for (Expression grouping : groupings) {
            if (grouping instanceof Attribute groupAttr && aggAttr.semanticEquals(groupAttr)) {
                return true;
            }
            if (unwrapped.semanticEquals(Alias.unwrap(grouping))) {
                return true;
            }
        }
        return false;
    }

    private static PostponedConversion candidateFor(
        Expression grouping,
        AttributeSet protectedSortGroupings,
        AttributeMap<Alias> childEvalAliases,
        AttributeSet nonPassthroughRefs,
        AttributeSet existingGroupingAttrs,
        AttributeSet.Builder seenSourceAttrs
    ) {
        if (!(grouping instanceof Attribute convAttr)) {
            return null;
        }
        if (protectedSortGroupings.contains(convAttr)) {
            return null;
        }
        if (nonPassthroughRefs.contains(convAttr)) {
            return null;
        }
        Alias def = childEvalAliases.get(convAttr);
        if (def == null || !(def.child() instanceof ToString toString)) {
            return null;
        }
        if (!(toString.field() instanceof Attribute srcAttr)) {
            return null;
        }
        if (EXACT_POSTPONABLE_SOURCE_TYPES.contains(srcAttr.dataType()) == false) {
            return null;
        }
        // Do not collapse distinct grouping keys onto the same source attribute: for multivalued inputs,
        // STATS BY a, b takes the Cartesian product of grouping columns, whereas STATS BY srcAttr would not.
        if (existingGroupingAttrs.contains(srcAttr) || seenSourceAttrs.contains(srcAttr)) {
            return null;
        }
        return new PostponedConversion(convAttr, srcAttr, toString);
    }

    private static PostponedConversion matchingPostponed(NamedExpression aggExpr, AttributeMap<PostponedConversion> postponedByAttr) {
        PostponedConversion byOutAttr = postponedByAttr.get(aggExpr.toAttribute());
        if (byOutAttr != null) {
            return byOutAttr;
        }
        if (Alias.unwrap(aggExpr) instanceof Attribute innerAttr) {
            return postponedByAttr.get(innerAttr);
        }
        return null;
    }

    private record PostponedConversion(Attribute convAttr, Attribute srcAttr, ToString conversion) {}

    private record SortGuard(AttributeSet protectedGroupings, boolean skipAll) {
        static final SortGuard NONE = new SortGuard(AttributeSet.EMPTY, false);
    }
}
