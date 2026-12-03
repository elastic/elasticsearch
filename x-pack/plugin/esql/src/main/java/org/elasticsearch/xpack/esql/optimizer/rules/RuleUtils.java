/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules;

import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

public final class RuleUtils {

    private RuleUtils() {}

    /**
     * @return a tuple of two lists:
     * <ol>
     * <li>A list of aliases to null literals for those data types in the {@code outputAttributes} that {@code shouldBeReplaced}.</li>
     * <li>A list of named expressions where attributes that match the predicate are replaced with their corresponding null alias.</li>
     * </ol>
     *
     * @param outputAttributes The original output attributes.
     * @param shouldBeReplaced A predicate to determine which attributes should be replaced with null aliases.
     */
    public static Tuple<List<Alias>, List<NamedExpression>> aliasedNulls(
        List<Attribute> outputAttributes,
        Predicate<Attribute> shouldBeReplaced
    ) {
        Map<DataType, Alias> nullLiterals = Maps.newLinkedHashMapWithExpectedSize(DataType.types().size());
        List<NamedExpression> newProjections = new ArrayList<>(outputAttributes.size());
        for (Attribute attr : outputAttributes) {
            NamedExpression projection;
            if (shouldBeReplaced.test(attr)) {
                DataType dt = attr.dataType();
                Alias nullAlias = nullLiterals.get(dt);
                // save the first field as null (per datatype)
                if (nullAlias == null) {
                    // Keep the same id so downstream query plans don't need updating
                    // NOTE: THIS IS BRITTLE AND CAN LEAD TO BUGS.
                    // In case some optimizer rule or so inserts a plan node that requires the field BEFORE the Eval that we're adding
                    // on top of the EsRelation, this can trigger a field extraction in the physical optimizer phase, causing wrong
                    // layouts due to a duplicate name id.
                    // If someone reaches here AGAIN when debugging e.g. ClassCastExceptions NPEs from wrong layouts, we should probably
                    // give up on this approach and instead insert EvalExecs in InsertFieldExtraction.
                    Alias alias = new Alias(attr.source(), attr.name(), Literal.of(attr, null), attr.id());
                    nullLiterals.put(dt, alias);
                    projection = alias.toAttribute();
                }
                // otherwise point to it since this avoids creating field copies
                else {
                    projection = new Alias(attr.source(), attr.name(), nullAlias.toAttribute(), attr.id());
                }
            } else {
                projection = attr;
            }
            newProjections.add(projection);
        }

        return new Tuple<>(new ArrayList<>(nullLiterals.values()), newProjections);
    }

    /**
     * Collects references to foldable expressions from the given logical plan, returning an {@link AttributeMap} that maps
     * foldable aliases to their corresponding literal values. Equivalent to calling
     * {@link #foldableReferencesSkipMVGroupings(LogicalPlan, LogicalOptimizerContext, Predicate)} with a predicate that
     * never stops.
     *
     * @param plan The logical plan to analyze.
     * @param ctx The optimizer context providing fold context.
     * @return An {@link AttributeMap} containing foldable references and their literal values.
     */
    public static AttributeMap<Expression> foldableReferencesSkipMVGroupings(LogicalPlan plan, LogicalOptimizerContext ctx) {
        return foldableReferencesSkipMVGroupings(plan, ctx, __ -> false);
    }

    /**
     * Collects references to foldable expressions from the given logical plan, returning an {@link AttributeMap} that maps
     * foldable aliases to their corresponding literal values.
     * <p>
     * Traverses plan nodes bottom-up. At {@link Aggregate} boundaries, multi-valued grouping keys are removed from
     * the collected references — after GROUP BY, these attributes represent expanded single values, not the original
     * multi-valued literals. This prevents resolving post-Aggregate expressions against stale multi-valued literals,
     * which would produce spurious warnings and incorrect fold results.
     * <p>
     * Note: this MV-grouping removal is applied only at {@link Aggregate} boundaries, not at {@link
     * org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin} boundaries (i.e. {@code INLINE STATS}). For
     * {@code INLINE STATS}, the join key is always the grouping, and callers are responsible for excluding
     * {@code InlineJoin} plans before calling this method — see
     * {@link org.elasticsearch.xpack.esql.optimizer.rules.logical.local.PruneLeftJoinOnNullMatchingField} for an
     * example of that explicit exclusion.
     * <p>
     * The subquery of an {@link IndependentSubqueryJoin} is not walked. It is a query of its own, and its constants do not hold
     * above the join: a {@code LEFT JOIN} on a subquery gives a row without a match null for the subquery's columns. Callers that
     * fold the whole plan fold each subquery with the references collected from it alone.
     *
     * @param plan The logical plan to analyze.
     * @param ctx The optimizer context providing fold context.
     * @param stopCondition A predicate that, when it returns {@code true} for a plan node, halts traversal into
     *                      that node and its subtree.
     * @return An {@link AttributeMap} containing foldable references and their literal values.
     */
    public static AttributeMap<Expression> foldableReferencesSkipMVGroupings(
        LogicalPlan plan,
        LogicalOptimizerContext ctx,
        Predicate<LogicalPlan> stopCondition
    ) {
        AttributeMap.Builder<Expression> collectRefsBuilder = AttributeMap.builder();
        collectFoldableRefs(plan, collectRefsBuilder, ctx, stopCondition);
        return collectRefsBuilder.build();
    }

    private static void collectFoldableRefs(
        LogicalPlan plan,
        AttributeMap.Builder<Expression> collectRefsBuilder,
        LogicalOptimizerContext ctx,
        Predicate<LogicalPlan> stopCondition
    ) {
        if (stopCondition.test(plan)) {
            return;
        }
        for (LogicalPlan child : IndependentSubqueryJoin.mainScopeChildren(plan)) {
            collectFoldableRefs(child, collectRefsBuilder, ctx, stopCondition);
        }
        // A constant below does not hold above where a column takes other values there: a LEFT hash join fills its build
        // side's columns with null for a probe row without a match, and a merge's columns, which may share their ids
        // with the columns of the branch that brings them, carry every branch's values.
        if (plan instanceof HashJoin join && join.config().type() == JoinTypes.LEFT) {
            join.right().output().forEach(collectRefsBuilder::remove);
        }
        if (plan instanceof MergePlan merge) {
            merge.output().forEach(collectRefsBuilder::remove);
        }
        // At Aggregate boundaries, remove multi-valued grouping keys before processing this node's expressions.
        // After GROUP BY, these attributes represent expanded single values, not the original multi-valued literals.
        if (plan instanceof Aggregate aggregate) {
            aggregate.groupings().forEach(group -> {
                Expression resolved = collectRefsBuilder.build().resolve(group, group);
                if (resolved instanceof Literal literal && literal.value() instanceof List<?>) {
                    collectRefsBuilder.remove(group);
                }
            });
        }
        plan.forEachExpression(Alias.class, a -> {
            var c = a.child();
            boolean shouldCollect = c.foldable();
            if (shouldCollect == false) {
                // try to resolve the expression based on existing foldables
                c = c.transformUp(ReferenceAttribute.class, r -> collectRefsBuilder.build().resolve(r, r));
                shouldCollect = c.foldable();
            }
            if (shouldCollect) {
                collectRefsBuilder.put(a.toAttribute(), Literal.of(ctx.foldCtx(), c));
            } else {
                // The alias gives its column values of its own from here up: a constant that an alias of the same id holds
                // below, in one branch of a merge or on one side of a join, is no longer that column's value.
                collectRefsBuilder.remove(a.toAttribute());
            }
        });
    }
}
