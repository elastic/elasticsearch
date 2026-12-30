/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.CompoundOutputEval;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegexExtract;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.inference.InferencePlan;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinConfig;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoinKeys;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Perform filters as early as possible in the logical plan by pushing them past certain plan nodes (like {@link Eval},
 * {@link RegexExtract}, {@link Enrich}, {@link Highlight}, {@link Project}, {@link OrderBy} and left {@link Join}s) where possible.
 * Ideally, the filter ends up all the way down at the data source and can be turned into a Lucene query.
 * When pushing down past nodes, only conditions that do not depend on fields created by those nodes are pushed down; if the condition
 * consists of {@code AND}s, we split out the parts that do not depend on the previous node.
 * For joins, it splits the filter condition into parts that can be applied to the left or right side of the join and only pushes down
 * the left hand side filters to the left child. For a {@code JOIN} on a subquery, the right hand side filters move into the subquery
 * when the join is, or can become, an {@code INNER} join.
 *
 * Also combines adjacent filters using a logical {@code AND}.
 */
public final class PushDownAndCombineFilters extends OptimizerRules.ParameterizedOptimizerRule<Filter, LogicalOptimizerContext> {

    public PushDownAndCombineFilters() {
        super(OptimizerRules.TransformDirection.DOWN);
    }

    /**
     * Narrow post-substitution pass: skips untouched already-optimized subtrees (those with
     * {@code optimized() == true} other than the root) and pushes filters only past the operators
     * exposed by sub-plan substitution ({@code Filter}, {@code Eval}, {@code Project}, {@code OrderBy},
     * {@code Join}).
     */
    public static ParameterizedRule<LogicalPlan, LogicalPlan, LogicalOptimizerContext> postSubstitution() {
        return new ParameterizedRule<>() {
            @Override
            public String name() {
                return "PostSubstitutionFilterPushdown";
            }

            @Override
            public LogicalPlan apply(LogicalPlan plan, LogicalOptimizerContext ctx) {
                return plan.transformDownSkipBranch((node, skipBranch) -> {
                    // SubPlans.rewritePieces marks only the root node optimized; untouched subtrees keep
                    // optimized() == true from the initial pass, while newly substituted/rebuilt nodes do not.
                    if (node != plan && node.optimized()) {
                        skipBranch.set(true);
                        return node;
                    }
                    return node instanceof Filter filter ? rulePostSubstitution(filter, ctx) : node;
                });
            }
        };
    }

    private static LogicalPlan rulePostSubstitution(Filter filter, LogicalOptimizerContext ctx) {
        LogicalPlan child = filter.child();
        if (child instanceof Filter f) {
            return f.with(Predicates.combineAnd(List.of(f.condition(), filter.condition())));
        } else if (child instanceof Eval eval) {
            return pushDownPastEval(filter, eval);
        } else if (child instanceof Project) {
            return PushDownUtils.pushDownPastProject(filter);
        } else if (child instanceof OrderBy orderBy) {
            return orderBy.replaceChild(filter.with(orderBy.child(), filter.condition()));
        } else if (child instanceof Join join) {
            return pushDownPastJoin(filter, join, ctx.foldCtx());
        }
        return filter;
    }

    private static LogicalPlan pushDownPastEval(Filter filter, Eval eval) {
        // Don't push if Filter (still) contains references to Eval's fields.
        // Account for simple aliases in the Eval, though - these shouldn't stop us.
        AttributeMap.Builder<Expression> aliasesBuilder = AttributeMap.builder();
        for (Alias alias : eval.fields()) {
            aliasesBuilder.put(alias.toAttribute(), alias.child());
        }
        AttributeMap<Expression> evalAliases = aliasesBuilder.build();

        Function<Expression, Expression> resolveRenames = expr -> expr.transformDown(ReferenceAttribute.class, r -> {
            Expression resolved = evalAliases.resolve(r, null);
            // Avoid resolving to an intermediate attribute that only lives inside the Eval - only replace if the attribute existed
            // before the Eval.
            if (resolved instanceof Attribute && eval.inputSet().contains(resolved)) {
                return resolved;
            }
            return r;
        });

        return maybePushDownPastUnary(filter, eval, evalAliases::containsKey, resolveRenames);
    }

    @Override
    protected LogicalPlan rule(Filter filter, LogicalOptimizerContext ctx) {
        LogicalPlan plan = filter;
        LogicalPlan child = filter.child();
        Expression condition = filter.condition();

        // TODO: Push down past STATS if the filter is only on the groups; but take into account how `STATS ... BY field` handles
        // multi-values: It seems to be equivalent to `EVAL field = MV_DEDUPE(field) | MV_EXPAND(field) | STATS ... BY field`, where the
        // last `STATS ... BY field` can assume that `field` is single-valued (to be checked more thoroughly).
        // https://github.com/elastic/elasticsearch/issues/115311
        if (child instanceof Filter f) {
            // combine nodes into a single Filter with updated ANDed condition
            plan = f.with(Predicates.combineAnd(List.of(f.condition(), condition)));
        } else if (child instanceof Eval eval) {
            plan = pushDownPastEval(filter, eval);
        } else if (child instanceof RegexExtract re) {
            // Push down filters that do not rely on attributes created by RegexExtract
            var attributes = AttributeSet.of(Expressions.asAttributes(re.extractedFields()));
            plan = maybePushDownPastUnary(filter, re, attributes::contains, NO_OP);
        } else if (child instanceof CompoundOutputEval<?> coe) {
            // Push down filters that do not rely on attributes created by CompoundOutputEval
            var attributes = AttributeSet.of(Expressions.asAttributes(coe.generatedAttributes()));
            plan = maybePushDownPastUnary(filter, coe, attributes::contains, NO_OP);
        } else if (child instanceof InferencePlan<?> inferencePlan) {
            // Push down filters that do not rely on attributes created by Completion
            var attributes = AttributeSet.of(inferencePlan.generatedAttributes());
            plan = maybePushDownPastUnary(filter, inferencePlan, attributes::contains, NO_OP);
        } else if (child instanceof Enrich enrich) {
            // Push down filters that do not rely on attributes created by Enrich
            var attributes = AttributeSet.of(Expressions.asAttributes(enrich.enrichFields()));
            plan = maybePushDownPastUnary(filter, enrich, attributes::contains, NO_OP);
        } else if (child instanceof Highlight highlight) {
            var attributes = AttributeSet.of(highlight.generatedAttributes());
            plan = maybePushDownPastUnary(filter, highlight, attributes::contains, NO_OP);
        } else if (child instanceof Project) {
            return PushDownUtils.pushDownPastProject(filter);
        } else if (child instanceof OrderBy orderBy) {
            // swap the filter with its child
            plan = orderBy.replaceChild(filter.with(orderBy.child(), condition));
        } else if (child instanceof Join join) {
            return pushDownPastJoin(filter, join, ctx.foldCtx());
        } else if (child instanceof MvExpand mvExpand) {
            Attribute attribute = mvExpand.expanded();
            return maybePushDownPastUnary(filter, mvExpand, attribute::semanticEquals, NO_OP);
        } else if (child instanceof AbstractNestedExpand expand) {
            AttributeSet expanded = AttributeSet.of(expand.expanded());
            return maybePushDownPastUnary(filter, expand, expanded::contains, NO_OP);
        } else if (child.getClass() == Aggregate.class) {
            // Not its subclasses: time series aggregations group by the time series too, and sampled ones count sampled rows.
            plan = pushSubqueryJoinKeysPastAggregate(filter, (Aggregate) child);
        }
        // cannot push past a Limit, this could change the tailing result set returned
        return plan;
    }

    /**
     * Pushes the {@link SubqueryJoinKeys} on what {@code aggregate} groups by below it. A filter on a group can't simply move below a
     * {@code STATS}, since a row with a multivalued key counts in the group of each of its values (see the TODO in {@link #rule}).
     * A {@link SubqueryJoinKeys} keeps a row if any value of its key matches, so below the {@code STATS} it keeps every row of every
     * group it keeps above it. It may keep groups it would drop above it, groups that share a row with a kept one, but the join it
     * stands in for drops those.
     */
    private static LogicalPlan pushSubqueryJoinKeysPastAggregate(Filter filter, Aggregate aggregate) {
        Map<NameId, Expression> groupedBy = groupedBy(aggregate);
        List<Expression> pushable = new ArrayList<>();
        List<Expression> kept = new ArrayList<>();
        for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
            if (conjunct instanceof SubqueryJoinKeys keys && keys.references().stream().allMatch(a -> groupedBy.containsKey(a.id()))) {
                pushable.add(keys.transformUp(Attribute.class, a -> groupedBy.getOrDefault(a.id(), a)));
            } else {
                kept.add(conjunct);
            }
        }
        if (pushable.isEmpty()) {
            return filter;
        }
        LogicalPlan pushed = aggregate.replaceChild(new Filter(filter.source(), aggregate.child(), Predicates.combineAnd(pushable)));
        return kept.isEmpty() ? pushed : filter.with(pushed, Predicates.combineAnd(kept));
    }

    /**
     * What each output column of {@code aggregate} that holds a group is grouped by, in terms of the aggregate's input.
     */
    private static Map<NameId, Expression> groupedBy(Aggregate aggregate) {
        Map<NameId, Expression> groupings = new HashMap<>();
        for (Expression grouping : aggregate.groupings()) {
            if (grouping instanceof Alias alias) {
                groupings.put(alias.id(), alias.child());
            } else if (grouping instanceof Attribute attribute) {
                groupings.put(attribute.id(), attribute);
            }
        }
        Map<NameId, Expression> outputs = new HashMap<>();
        for (NamedExpression output : aggregate.aggregates()) {
            // The output may name a grouping differently: the optimizer turns BY k = field into BY field, output as field AS k.
            Expression value = output instanceof Alias alias ? alias.child() : output;
            if (value instanceof Attribute attribute && groupings.containsKey(attribute.id())) {
                outputs.put(output.id(), groupings.get(attribute.id()));
            }
        }
        return outputs;
    }

    private record ScopedFilter(List<Expression> commonFilters, List<Expression> leftFilters, List<Expression> rightFilters) {}

    // split the filter condition in 3 parts:
    // 1. filter scoped to the left
    // 2. filter scoped to the right
    // 3. filter that requires both sides to be evaluated
    private static ScopedFilter scopeFilter(List<Expression> filters, LogicalPlan left, LogicalPlan right) {
        List<Expression> rest = new ArrayList<>(filters);
        List<Expression> leftFilters = new ArrayList<>();
        List<Expression> rightFilters = new ArrayList<>();

        AttributeSet leftOutput = left.outputSet();
        AttributeSet rightOutput = right.outputSet();

        // first remove things that are left scoped only
        rest.removeIf(f -> f.references().subsetOf(leftOutput) && leftFilters.add(f));
        // followed by right scoped only
        rest.removeIf(f -> f.references().subsetOf(rightOutput) && rightFilters.add(f));
        return new ScopedFilter(rest, leftFilters, rightFilters);
    }

    // split the filter condition in 3 parts:
    // 1. filters that reference attributes from the right side only
    // 2. filters that reference attributes from both sides
    // 3. filters that reference attributes from the left side only
    private static ScopedFilter scopeInlineStatsFilter(List<Expression> filters, InlineJoin ij) {
        List<Expression> rightFilters = new ArrayList<>();
        List<Expression> bothSides = new ArrayList<>();
        List<Expression> leftFilters = new ArrayList<>(filters);

        AttributeSet leftOutputSet = ij.left().outputSet();
        AttributeSet rightOutputSet = ij.right().outputSet();
        AttributeSet rightOutputSetWithoutKeys = rightOutputSet.subtract(AttributeSet.of(ij.config().rightFields()));

        leftFilters.removeIf(f -> {
            if (f.references().subsetOf(rightOutputSet)) {
                if (f.references().subsetOf(leftOutputSet)) {
                    bothSides.add(f);
                    return true;
                } else if (f.references().subsetOf(rightOutputSetWithoutKeys)) {
                    rightFilters.add(f);
                    return true;
                }
            }
            return false;
        });
        return new ScopedFilter(leftFilters, bothSides, rightFilters);
    }

    private static LogicalPlan pushDownPastJoin(Filter filter, Join join, FoldContext foldCtx) {
        LogicalPlan plan = filter;
        // pushdown only through LEFT joins and INNER joins on a subquery
        // TODO: generalize this for other join types
        if (join.config().type() == JoinTypes.LEFT || (join instanceof SubqueryJoin && join.config().type() == JoinTypes.INNER)) {
            LogicalPlan left = join.left();
            LogicalPlan right = join.right();
            var conjunctions = Predicates.splitAnd(filter.condition());

            // Split the filter condition in 3 parts.
            // For InlineJoin we use a scoping that allows pushing down filters either to right side only or to both sides.
            // Left-only filters deliberately stay above an InlineJoin: it computes its right side from the left branch (through the
            // StubRelation planted by stubSource), so filtering the left branch would also filter the aggregate's input and change
            // its result. Note that relaxing this once the right side has been resolved into a LocalRelation, and thus no longer
            // depends on the left, would be dead code today: the logical optimizer runs exactly once, before any sub-plan is
            // executed, and the plan rebuilt after a sub-plan result is substituted in is marked optimized without being
            // re-optimized (see the TODO in InlineJoin#withSubPlanResult).
            // For the rest of the joins we use the standard scoping:
            // - filters scoped to the left
            // - filters scoped to the right
            // - filter that requires both sides to be evaluated
            var scoped = join instanceof InlineJoin ij ? scopeInlineStatsFilter(conjunctions, ij) : scopeFilter(conjunctions, left, right);
            scoped = keepScorePredicatesWithSearchAbove(scoped);

            boolean optimizationApplied = false;
            // push the left scoped filter down to the left child
            if (scoped.leftFilters.size() > 0) {
                // push the filter down to the left child
                left = new Filter(left.source(), left, Predicates.combineAnd(scoped.leftFilters));
                // update the join with the new left child
                join = (Join) join.replaceLeft(left);
                // we completely applied the left filters, so we can remove them from the scoped filters
                scoped = new ScopedFilter(scoped.commonFilters, List.of(), scoped.rightFilters);
                optimizationApplied = true;
            }
            // A SubqueryJoin moves its right scoped filters into the subquery instead of copying them (see pushIntoSubquery).
            if (join instanceof SubqueryJoin subqueryJoin) {
                SubqueryJoin pushed = pushIntoSubquery(subqueryJoin, scoped.rightFilters, foldCtx);
                if (pushed != null) {
                    join = pushed;
                    scoped = new ScopedFilter(scoped.commonFilters, List.of(), filtersKeptAboveSubqueryJoin(scoped.rightFilters));
                    optimizationApplied = true;
                }
            }
            // push the right scoped filter down to the right child
            // We check if each AND component of the filter is already part of the right side filter before we add it
            // In the future, this optimization can apply to other types of joins as well such as InlineJoin
            // but for now we limit it to LEFT joins only, till filters are supported for other join types.
            // We also skip pushdown when the right side is a LocalRelation: the rewrite produces
            // Join(left, Filter(LocalRelation)) which the mapper does not know how to lower to a
            // HashJoinExec, and a LocalRelation has fixed in-memory data so the pushdown's I/O
            // motivation does not apply. The duplicate filter above the join already enforces the
            // predicate. The only producer today is AbstractInSubqueryJoin.inlineAsHashJoin's sentinel filter
            // (which is a no-op against the constant-TRUE sentinel column anyway).
            // Nor do we copy a filter into the subquery of an IndependentSubqueryJoin: pushIntoSubquery has already moved there every
            // filter that may go, and the ones left must stay above the join.
            if (scoped.rightFilters.isEmpty() == false
                && join instanceof InlineJoin == false
                && join instanceof IndependentSubqueryJoin == false
                && right instanceof LocalRelation == false) {
                List<Expression> rightPushableFilters = buildRightPushableFilters(scoped.rightFilters, foldCtx);
                if (rightPushableFilters.isEmpty() == false) {
                    if (join.right() instanceof Filter existingRightFilter) {
                        // merge the unique AND filter components from rightPushableFilters and existingRightFilter.condition()

                        List<Expression> existingFilters = new ArrayList<>(Predicates.splitAnd(existingRightFilter.condition()));
                        int sizeBefore = existingFilters.size();
                        rightPushableFilters.stream()
                            .filter(e -> existingFilters.stream().anyMatch(x -> x.semanticEquals(e)) == false)
                            .forEach(existingFilters::add);
                        if (sizeBefore != existingFilters.size()) {
                            right = existingRightFilter.with(Predicates.combineAnd(existingFilters));
                            join = (Join) join.replaceRight(right);
                            optimizationApplied = true;
                        } // else nothing needs to be updated
                    } else {
                        // create a new filter on top of the right child
                        right = new Filter(right.source(), right, Predicates.combineAnd(rightPushableFilters));
                        // update the join with the new right child
                        join = (Join) join.replaceRight(right);
                        optimizationApplied = true;
                    }
                }
                /*
                We still want to reapply the filters that we just applied to the right child,
                so we do NOT update scoped, and we do NOT mark optimizationApplied as true.
                This is because by pushing them on the right side, we filter what rows we get from the right side
                But we do not limit the output rows of the join as the rows are kept as not matched on the left side
                So we end up applying the right filters twice, once on the right side and once on top of the join
                This will result in major performance optimization when the lookup join is expanding
                and applying the right filters reduces the expansion significantly.
                For example, consider an expanding lookup join of 100,000 rows table with 10,000 lookup table
                with filter of selectivity 0.1% on the right side(keeps 10 out of 10,000 rows of the lookup table).
                In the non-optimized version the filter is not pushed to the right, and we get an explosion of records.
                We have 100,000x10,000 = 1,000,000,000 rows after the join without the optimization.
                Then we filter then out to only 1,000,000 rows.
                With the optimization we apply the filter early so after the expanding join we only have 1,000,000 rows.
                This reduced max number of rows used by a factor of 1,000

                In the future, once we have inner join support, it is usually possible to convert the lookup join into an inner join
                This would allow us to not reapply the filters pushed to the right side again above the join,
                as the inner join would only return rows that match on both sides.
                */
            }
            if (optimizationApplied) {
                // if we pushed down some filters, we need to update the filters to reapply above the join
                Expression remainingFilter = Predicates.combineAnd(CollectionUtils.combine(scoped.commonFilters(), scoped.rightFilters));
                plan = remainingFilter != null ? filter.with(join, remainingFilter) : join;
            }
        }
        // ignore the rest of the join
        return plan;
    }

    /**
     * Moves the filters on subquery columns into the subquery of {@code join}, or returns {@code null} if they stay above it.
     * <p>
     * They move only if the join is, or can become, an {@code INNER} join. Each row of an {@code INNER} join carries the values of the
     * subquery row it matched, so a filter on those values gives the same rows inside the subquery as above the join, and the subquery
     * then builds a smaller table and the join emits fewer rows. A {@code LEFT OUTER} join becomes an {@code INNER} join when one of
     * the filters rejects the left rows that matched nothing, which have {@code null} in every subquery column (see
     * {@link #isRightPushableFilter}). Otherwise every filter keeps those rows, so the filters stay above the join and, as for a
     * {@code LOOKUP JOIN}, none is copied into the subquery: a copy would drop the subquery rows that the filter rejects, and the left
     * rows that matched them would then have {@code null} in the subquery columns and pass the filter.
     * <p>
     * Full-text functions stay above the join. Even a search that runs row by row on both sides of the join contributes to the
     * main query's {@code _score} only above the join. The subquery scores its own rows independently.
     */
    private static SubqueryJoin pushIntoSubquery(SubqueryJoin join, List<Expression> rightFilters, FoldContext foldCtx) {
        List<Expression> pushable = rightFilters.stream().filter(f -> keptAboveSubqueryJoin(f) == false).toList();
        if (pushable.isEmpty()) {
            return null;
        }
        JoinConfig config = join.config();
        if (config.type() != JoinTypes.INNER && pushable.stream().noneMatch(f -> isRightPushableFilter(f, foldCtx))) {
            return null;
        }
        // The session runs the subquery on its own, as the build side of the HashJoin that replaces this join, so unlike for the other
        // joins, a filter on a LocalRelation needs no special case.
        LogicalPlan right = join.right();
        Filter subqueryFilter = new Filter(right.source(), right, Predicates.combineAnd(rebindToOutput(pushable, right.output())));
        JoinConfig inner = new JoinConfig(JoinTypes.INNER, config.leftFields(), config.rightFields(), config.joinOnConditions());
        return join.withConfig(inner).replaceChildren(join.left(), subqueryFilter);
    }

    private static List<Expression> filtersKeptAboveSubqueryJoin(List<Expression> rightFilters) {
        return rightFilters.stream().filter(PushDownAndCombineFilters::keptAboveSubqueryJoin).toList();
    }

    private static boolean keptAboveSubqueryJoin(Expression rightFilter) {
        return rightFilter.anyMatch(FullTextFunction.class::isInstance);
    }

    /**
     * Above a {@link SubqueryJoin}, the subquery's columns are {@link Join#makeReference references}. Inside the subquery, the filter
     * reads the subquery's own attributes, so that a filter on a field can still be pushed down to Lucene.
     */
    private static List<Expression> rebindToOutput(List<Expression> filters, List<Attribute> output) {
        AttributeMap<Attribute> byId = AttributeMap.mapAll(output, Function.identity());
        return filters.stream().map(filter -> filter.transformUp(Attribute.class, attribute -> {
            Attribute rebound = byId.get(attribute);
            if (rebound == null) {
                // A nested predicate's element fields are local to its body, not references to the subquery's output.
                assert filter.references().contains(attribute) == false : "missing [" + attribute + "] in subquery output " + output;
                return attribute;
            }
            return rebound;
        })).toList();
    }

    /**
     * A search that stays above the join adds to {@code _score} only once its filter has filtered, so a filter that would be pushed
     * below the join and reads {@code _score} stays above with it to see that score, as above a unary plan (see
     * {@link #maybePushDownPastUnary}). Searches in common and right filters stay above the join; for an InlineJoin the common
     * filters are the left only ones and the left filters are the ones on the groupings (see {@link #scopeInlineStatsFilter}).
     */
    private static ScopedFilter keepScorePredicatesWithSearchAbove(ScopedFilter scoped) {
        boolean scoringSearchStays = false;
        for (Expression filter : CollectionUtils.combine(scoped.commonFilters, scoped.rightFilters)) {
            scoringSearchStays |= FullTextFunction.containsScoringSearch(filter);
        }
        if (scoringSearchStays == false) {
            return scoped;
        }
        List<Expression> commonFilters = new ArrayList<>(scoped.commonFilters);
        List<Expression> leftFilters = new ArrayList<>();
        for (Expression filter : scoped.leftFilters) {
            if (filter.anyMatch(MetadataAttribute::isScoreAttribute)) {
                commonFilters.add(filter);
            } else {
                leftFilters.add(filter);
            }
        }
        return new ScopedFilter(commonFilters, leftFilters, scoped.rightFilters);
    }

    /**
     * Builds the right pushable filters for the given expressions.
     */
    private static List<Expression> buildRightPushableFilters(List<Expression> expressions, FoldContext foldCtx) {
        return expressions.stream().filter(x -> isRightPushableFilter(x, foldCtx)).toList();
    }

    /**
     * Determines if the given expression can be pushed down to the right side of a join.
     * A filter is right pushable if the filter's predicate evaluates to false or null when all fields are set to null
     * This rule helps us guard against the case where we don't know if a field is null because:
     * 1. the field is null in the source data or
     * 2. the field is null because there was no match in the join
     * If the null could be an issue we just say the filter is not pushable and we avoid this issue
     * In this context pushable means that we can push the filter down to the right side of a LEFT join
     * We do not check if the filter is pushable to Lucene or not here
     */
    static boolean isRightPushableFilter(Expression filter, FoldContext foldCtx) {
        // traverse the filter tree
        // replace any reference to an attribute with a null literal
        Expression nullifiedFilter = filter.transformUp(Attribute.class, r -> new Literal(r.source(), null, r.dataType()));
        // try to fold the filter
        // check if the folded filter evaluates to false or null, if yes return true
        // pushable WHERE field > 1 (evaluates to null), WHERE field is NOT NULL (evaluates to false)
        // not pushable WHERE field is NULL (evaluates to true), WHERE coalesce(field, 10) == 10 (evaluates to true)
        if (nullifiedFilter.foldable()) {
            Object folded = nullifiedFilter.fold(foldCtx);
            return folded == null || Boolean.FALSE.equals(folded);
        }
        return false;
    }

    private static Function<Expression, Expression> NO_OP = expression -> expression;

    private static LogicalPlan maybePushDownPastUnary(
        Filter filter,
        UnaryPlan unary,
        Predicate<Expression> cannotPush,
        Function<Expression, Expression> resolveRenames
    ) {
        LogicalPlan plan;
        List<Expression> conjuncts = Predicates.splitAnd(filter.condition());
        List<Expression> resolved = conjuncts.stream().map(resolveRenames).toList();
        // A search that stays above the unary only adds to _score once its filter has filtered, so a predicate on _score
        // stays with it to see that score (see LocalExecutionPlanner#planFilter).
        boolean scoringSearchStays = false;
        for (int i = 0; i < conjuncts.size(); i++) {
            scoringSearchStays |= resolved.get(i).anyMatch(cannotPush) && FullTextFunction.containsScoringSearch(conjuncts.get(i));
        }
        List<Expression> pushable = new ArrayList<>();
        List<Expression> nonPushable = new ArrayList<>();
        for (int i = 0; i < conjuncts.size(); i++) {
            Expression exp = conjuncts.get(i);
            Expression resolvedExp = resolved.get(i);
            if (resolvedExp.anyMatch(cannotPush) || (scoringSearchStays && resolvedExp.anyMatch(MetadataAttribute::isScoreAttribute))) {
                // Add the original expression to the non-pushables.
                nonPushable.add(exp);
            } else {
                // When we can push down, we use the resolved expression.
                pushable.add(resolvedExp);
            }
        }
        // Push the filter down even if it might not be pushable all the way to ES eventually: eval'ing it closer to the source,
        // potentially still in the Exec Engine, distributes the computation.
        if (pushable.isEmpty() == false) {
            Filter pushed = filter.with(unary.child(), Predicates.combineAnd(pushable));
            if (nonPushable.isEmpty() == false) {
                plan = filter.with(unary.replaceChild(pushed), Predicates.combineAnd(nonPushable));
            } else {
                plan = unary.replaceChild(pushed);
            }
        } else {
            plan = filter;
        }
        return plan;
    }
}
