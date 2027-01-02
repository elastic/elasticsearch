/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.core.Tuple;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.core.expression.Attribute.SYNTHETIC_ATTRIBUTE_NAME_SEPARATOR;
import static org.elasticsearch.xpack.esql.core.expression.Attribute.rawTemporaryName;

/**
 * Push down filters that can be evaluated by the branches of a {@link MergePlan} ({@code UnionAll} or {@code Fork}) to each branch, and
 * below {@code Subquery}, so that the filters can be pushed down further to the data source when possible. Filters that cannot be pushed
 * down remain above the merge.
 *
 * <p>A {@code Fork} takes the filter only when at least one branch can accept a pipeline breaker, see
 * {@link PushDownUtils#shouldPushDownPipelineBreakerIntoMergeBranch}: an unbounded {@code SORT}, or a branch that has
 * an {@code EsRelation} and no pipeline breaker. That choice decides whether a full text function after the
 * {@code FORK} searches an index-backed column in the branch or the merged column above it, and so which error the
 * query gets. A {@code UnionAll} has no breaker gate.
 *
 * <p>Both operators push only when the filter's child is the merge, every branch is a {@code Project}, an
 * {@code EsRelation}, or an {@code ExternalRelation}, and every pushed conjunct resolves by name against every branch.
 * Otherwise, the original filter stays in place. An {@code AND} is split, so a conjunct that does not resolve stays
 * above the merge while the others are pushed.
 *
 * <p>Pushing below {@code Subquery}, and bounding {@code Knn} and unbounded sorts with a {@code Limit}, apply to
 * {@code UnionAll} only.
 *
 * In case there is mismatched data types on the same field across different branches, a {@code ConvertFunction} could
 * also be added in the optional {@code Eval}.
 *
 * Supported direct children:
 *
 *   Project
 *   EsRelation
 *   ExternalRelation
 */
public class PushDownFilterAndLimitIntoUnionAll extends OptimizerRules.ParameterizedOptimizerRule<LogicalPlan, LogicalOptimizerContext> {

    private static final String MERGEPLAN = "mergeplan";

    private static final String prefix = Attribute.SYNTHETIC_ATTRIBUTE_NAME_PREFIX + MERGEPLAN + SYNTHETIC_ATTRIBUTE_NAME_SEPARATOR;

    public PushDownFilterAndLimitIntoUnionAll() {
        super(OptimizerRules.TransformDirection.DOWN);
    }

    @Override
    protected LogicalPlan rule(LogicalPlan logicalPlan, LogicalOptimizerContext context) {
        // push down filter below the UnionAll if possible, a Fork is handled last, see below
        LogicalPlan planWithFilterPushedDownPastMergePlan = logicalPlan.transformDown(
            Filter.class,
            filter -> filter.child() instanceof UnionAll unionAll ? maybePushDownPastMergePlan(filter, unionAll) : filter
        );

        // push down filter below Subquery
        LogicalPlan planWithFilterPushedDownPastSubquery = planWithFilterPushedDownPastMergePlan.transformDown(
            Filter.class,
            PushDownFilterAndLimitIntoUnionAll::pushFilterPastSubquery
        );

        // Append limit to a subquery if:
        // 1. there is knn in the subquery with implicitK, but there is no limit after knn,
        // 2. there is unbounded sort in the subquery
        LogicalPlan planWithImplicitLimitAdded = planWithFilterPushedDownPastSubquery.transformDown(
            UnionAll.class,
            unionAll -> maybeAppendLimitToSubquery(unionAll, context)
        );

        // push down the implicit limit below Subquery, this is mainly to push limit close to sort,
        // so that they can be transformed to TopN later
        LogicalPlan planWithImplicitLimitPushedDown = planWithImplicitLimitAdded.transformDown(
            Limit.class,
            PushDownFilterAndLimitIntoUnionAll::pushLimitPastSubquery
        );

        // push down filter below the Fork if possible. This runs after the implicit limits above are in place, because the Fork gate looks
        // at the branches, and a Fork over a UnionAll must see the limits added to the union's subqueries. Before the Fork and the
        // UnionAll shared this rule, the UnionAll rule ran to the end first and the Fork rule ran after it.
        return planWithImplicitLimitPushedDown.transformDown(
            Filter.class,
            filter -> filter.child() instanceof Fork fork ? maybePushDownPastMergePlan(filter, fork) : filter
        );
    }

    private static LogicalPlan maybePushDownPastMergePlan(Filter filter, MergePlan mergePlan) {
        // A FORK only takes the filter when at least one branch can then accept a pipeline breaker (a following SORT + LIMIT is pushed
        // into it, see PushDownLimitAndOrderByIntoMergePlan). Otherwise, the filter stays above the FORK, which decides the error
        // reported for a full text function searching the merged column.
        if (mergePlan instanceof Fork
            && mergePlan.children().stream().anyMatch(PushDownUtils::shouldPushDownPipelineBreakerIntoMergeBranch) == false) {
            return filter;
        }
        AttributeSet mergePlanOutputSet = mergePlan.outputSet();
        // check ReferenceAttribute name and id to make sure it is from the merge output
        Tuple<List<Expression>, List<Expression>> pushablesAndNonPushables = splitPushableAndNonPushablePredicates(
            Predicates.splitAnd(filter.condition()),
            exp -> isSubset(exp.references(), mergePlanOutputSet) == false
        );
        List<Expression> pushable = pushablesAndNonPushables.v1();
        List<Expression> nonPushable = pushablesAndNonPushables.v2();

        if (pushable.isEmpty()) {
            return filter; // nothing to push down
        }
        // Push the filter down to each child of the merge.
        // Supported branch shapes:
        // • Project over any plan — AlignMergeBranches puts one on top of a merge branch when its columns need aligning
        // • EsRelation or ExternalRelation — direct-leaf shape from heterogeneous FROM
        // If any branch has an unrecognised shape or cannot resolve the predicate, leave the filter
        // above the merge unchanged.
        List<LogicalPlan> newChildren = new ArrayList<>();
        boolean changed = false;
        for (LogicalPlan child : mergePlan.children()) {
            // Errors about the pushed filter are reported at its source. A FORK keeps the source of the WHERE the user wrote after it, so
            // the error points at that clause; a UnionAll uses the source of the branch the filter lands in.
            Source pushedFilterSource = mergePlan instanceof Fork ? filter.source() : child.source();
            LogicalPlan newChild;
            if (child instanceof Project project) {
                newChild = maybePushDownFilterPastProjectForMergePlanChild(pushedFilterSource, pushable, project);
            } else if (child instanceof EsRelation || child instanceof ExternalRelation) {
                newChild = maybePushDownFilterPastLeafForMergePlanChild(pushedFilterSource, pushable, child);
            } else {
                // Unexpected pattern, keep plan unchanged without pushing down filters
                return filter;
            }

            if (newChild == null) {
                // Unexpected pattern, keep plan unchanged without pushing down filters
                return filter;
            }

            if (newChild != child) {
                changed = true;
                newChildren.add(newChild);
            } else {
                // Theoretically, all the pushable predicates should be pushed down into each child, in case one child is not changed
                // it is because the plan pattern is not as expected, preserve the filter on top of the merge to make sure correct results
                // are returned and avoid infinite loop of the rule.
                return filter;
            }
        }

        if (changed == false) { // nothing changed, return the original plan
            return filter;
        }

        LogicalPlan newMergePlan = mergePlan.replaceChildren(newChildren);
        if (nonPushable.isEmpty()) {
            return newMergePlan;
        } else {
            return filter.with(newMergePlan, Predicates.combineAnd(nonPushable));
        }
    }

    /**
     * Handle the merge branch pattern below, if the pattern does not match, the plan is returned unchanged
     * Filter (pushable predicates)
     *   UnionAll (or Fork)
     *     Project
     *       Eval (optional)
     *           EsRelation
     *      Project
     *        Eval (optional)
     *            Subquery
     *  becomes the following after pushing down the filters that can be evaluated by the merge branches
     *  UnionAll (or Fork)
     *    Filter (pushable predicates)
     *      Project
     *        Eval (optional)
     *          EsRelation
     *    Filter (pushable predicates)
     *      Project
     *        Eval (optional)
     *          Subquery
     *  {@code PushDownAndCombineFilters} will be able to combine the filters pushed down into each branch further,
     *  closer to {@code EsRelation} or {@code Subquery}
     */
    private static LogicalPlan maybePushDownFilterPastProjectForMergePlanChild(
        Source filterSource,
        List<Expression> pushable,
        Project project
    ) {
        List<Expression> resolvedPushable = resolvePushableAgainstOutput(pushable, project.projections());
        if (resolvedPushable == null) {
            return project;
        }
        return filterWithPlanAsChild(filterSource, project, resolvedPushable);
    }

    /**
     * Handle a direct-leaf merge branch ({@link EsRelation} or {@link ExternalRelation}).
     * Resolves the pushable predicates by name against the leaf's output and wraps the leaf in a
     * new {@link Filter}. Returns the original {@code leaf} unchanged if any predicate cannot be
     * resolved (caller treats this as "cannot push", keeping the filter above the merge).
     */
    private static LogicalPlan maybePushDownFilterPastLeafForMergePlanChild(
        Source filterSource,
        List<Expression> pushable,
        LogicalPlan leaf
    ) {
        List<Expression> resolved = resolvePushableAgainstOutput(pushable, leaf.output());
        if (resolved == null) {
            return leaf;
        }
        return filterWithPlanAsChild(filterSource, leaf, resolved);
    }

    /**
     * Create a filter with the given source on top of the logical plan.
     */
    private static Filter filterWithPlanAsChild(Source filterSource, LogicalPlan logicalPlan, List<Expression> predicates) {
        Expression combined = Predicates.combineAnd(predicates);
        return new Filter(filterSource, logicalPlan, combined);
    }

    /**
     * Check if all attributes in subset are also in superset by checking their names and ids.
     */
    private static boolean isSubset(AttributeSet subset, AttributeSet superset) {
        return subset.stream()
            .allMatch(
                attr -> superset.stream().anyMatch(superAttr -> superAttr.name().equals(attr.name()) && superAttr.id().equals(attr.id()))
            );
    }

    /**
     * Split the predicates into pushable and non-pushable based on the given check.
     */
    private static Tuple<List<Expression>, List<Expression>> splitPushableAndNonPushablePredicates(
        List<Expression> predicates,
        Predicate<Expression> nonPushableCheck
    ) {
        List<Expression> pushable = new ArrayList<>();
        List<Expression> nonPushable = new ArrayList<>();
        for (Expression exp : predicates) {
            if (nonPushableCheck.test(exp)) {
                nonPushable.add(exp);
            } else {
                pushable.add(exp);
            }
        }
        return Tuple.tuple(pushable, nonPushable);
    }

    /**
     * Resolve the pushable predicates against the output of the merge, so that the attributes in the predicates can be matched by
     * the attributes in the merge child. If the pushable predicates have no references, they are considered pushable as is,
     * for example some full text functions like QSTR and KQL do not reference any field or reference attribute.
     */
    private static List<Expression> resolvePushableAgainstOutput(List<Expression> pushable, List<? extends NamedExpression> output) {
        List<Expression> resolved = new ArrayList<>();
        for (Expression exp : pushable) {
            // Some full text functions may not have references like QSTR and KQL, if not, it is pushable as is.
            // Limiting the check to full text function is not enough, as there could be a full text function could be under a Not
            if (exp.references().isEmpty()) {
                resolved.add(exp);
                continue;
            }
            Expression resolvedExp = resolveMergePlanOutputByName(exp, output);
            // Make sure the pushable predicates can find their corresponding attributes in the output,
            // if there is any predicate that cannot be resolved, return null to indicate the whole filter push down cannot be done.
            if (resolvedExp == null || resolvedExp == exp) {
                // cannot find the attribute in the child project, cannot push down this filter
                return null;
            }
            resolved.add(resolvedExp);
        }
        // If some pushable predicates cannot be resolved against the output, cannot push filter down.
        // This should not happen, however we need to be cautious here, if the predicate is removed from
        // the main query, and it is not pushed down into the merge child, the result will be incorrect.
        return resolved.size() == pushable.size() ? resolved : null;
    }

    /**
     * The MergePlan outputs have the same names as their children's outputs, however they have different ids.
     * Convert the pushable predicates to use the child's attributes, so that they can be pushed down further.
     */
    private static Expression resolveMergePlanOutputByName(Expression expr, List<? extends NamedExpression> namedExpressions) {
        // A temporary expression is created with temporary attributes names, as sometimes transform expression does not transform
        // one ReferenceAttribute to another ReferenceAttribute with the same name, different id successfully.
        // rename the output of the merge to a temporary name with a prefix
        Expression renamed = expr.transformUp(Attribute.class, attr -> {
            for (NamedExpression ne : namedExpressions) {
                if (ne.name().equals(attr.name())) {
                    // $$mergeplan$attr.name()
                    return attr.withName(rawTemporaryName(MERGEPLAN, ne.name()));
                }
            }
            return attr;
        });

        return renamed.transformUp(Attribute.class, attr -> {
            String originalName = attr.name().startsWith(prefix) ? attr.name().substring(prefix.length()) : attr.name();
            for (NamedExpression ne : namedExpressions) {
                if (ne.name().equals(originalName)) {
                    return ne.toAttribute();
                }
            }
            return attr;
        });
    }

    /**
     * Subquery does not create any new attributes, so filter can be pushed down safely.
     */
    private static LogicalPlan pushFilterPastSubquery(Filter filter) {
        LogicalPlan child = filter.child();
        if (child instanceof Subquery subquery) {
            Filter newFilter = filter.replaceChild(subquery.child());
            return subquery.replaceChild(newFilter);
        }
        return filter;
    }

    /**
     * {@code Knn} requires special handling, as it has an implicitK, it can be set from the limit or optional parameters in the query.
     * implicitK is not serialized, so it is not sent to non-coordinator nodes, therefore we need to push down the limit to the subquery
     * so that Knn can get the limitK from the limit.
     *
     * The input to this method is an {@code UnionAll} branch, check if there is {@code Knn} in the plan, if so collect its implicitK,
     * and append a {@code Limit} to the subquery if there isn't one already.
     *
     * A similar situation happens to {@code Sort} without limit, which means unbounded sort, we also need to append a limit to the subquery
     * to avoid unbounded sort in the subquery.
     */
    private static LogicalPlan maybeAppendLimitToSubquery(UnionAll unionAll, LogicalOptimizerContext context) {
        List<LogicalPlan> oldChildren = unionAll.children();
        List<LogicalPlan> newChildren = new ArrayList<>(oldChildren.size());
        boolean changed = false;
        for (LogicalPlan child : oldChildren) {
            LogicalPlan newChildAfterCheckingKnn = appendLimitIfNeededForKnn(child, context);
            LogicalPlan newChildAfterCheckingOrderBy = appendLimitIfNeededForOrderBy(newChildAfterCheckingKnn, context);
            if (newChildAfterCheckingOrderBy != child) {
                changed = true;
            }
            newChildren.add(newChildAfterCheckingOrderBy);
        }
        return changed ? unionAll.replaceChildren(newChildren) : unionAll;
    }

    /**
     * Bounds an unbounded {@code Knn} in one {@code UnionAll} branch by appending a {@code Limit} at the branch root, or returns the
     * branch unchanged if every {@code Knn} in it is already bounded.
     *
     * <p>A {@code Knn} carries an {@code implicitK} - how many nearest neighbours to fetch - which {@code PushLimitToKnn} derives from
     * the nearest enclosing {@code Limit}. {@code implicitK} is not serialized, so it does not survive the trip to a remote node; the
     * appended {@code Limit} is what lets {@code PushLimitToKnn} re-derive it there. Without one the {@code Knn} arrives with no k and
     * {@code Knn.postOptimizationVerification} rejects the query.
     *
     * <p>The per-path search matches {@link #appendLimitIfNeededForOrderBy}: a {@code Limit} bounds everything below it, a nested
     * {@code UnionAll} ends our concern, and an {@link IndependentSubqueryJoin} is walked on the left only. Unlike that method the first
     * match on a path is not enough, because the appended limit has to cover the largest k any unbounded {@code Knn} asked for, so
     * {@link #maxUnboundedImplicitK} accumulates rather than stopping.
     *
     * <p>{@link #maybeAppendLimitToSubquery} calls this once per branch. In
     * {@code FROM colors, (FROM colors METADATA _score | WHERE knn(rgb_vector, "007800")) METADATA _score | LIMIT 5} only the second
     * branch holds a {@code Knn}, so only it is rewritten. Its {@code implicitK} is 5, taken from the outer {@code LIMIT}:
     * <pre>
     * Project
     *   Subquery
     *     Filter[KNN(rgb_vector, ..., implicitK=5)]
     *       EsRelation[colors]
     * </pre>
     * becomes, with a limit of {@code max(5, resultTruncationMaxSize)}:
     * <pre>
     * Limit[10000]
     *   Project
     *     Subquery
     *       Filter[KNN(rgb_vector, ..., implicitK=5)]
     *         EsRelation[colors]
     * </pre>
     * The limit pushdown rules then walk it under the {@code Subquery} and {@code PushLimitToKnn} re-reads it on the next pass, so the
     * optimized branch ends up as:
     * <pre>
     * Project
     *   Subquery
     *     Limit[10000]
     *       Filter[KNN(rgb_vector, ..., implicitK=10000)]
     *         EsRelation[colors]
     * </pre>
     *
     * <p>With nesting, a {@code Knn} written at an outer level does not stay there. In
     * {@code FROM (FROM (FROM colors METADATA _score | WHERE knn(rgb_vector, "007800")), (FROM colors METADATA _score | WHERE
     * knn(rgb_vector, "0000ff")) METADATA _score | WHERE knn(rgb_vector, "ff0000")), (FROM colors) METADATA _score | LIMIT 5} there is a
     * {@code knn} at the middle level and one in each innermost subquery, and the optimized plan is:
     * <pre>
     * Limit[5]
     *   UnionAll                                                                            (outer)
     *     Project
     *       Subquery
     *         UnionAll                                                                      (inner)
     *           Project
     *             Subquery
     *               Limit[10000]
     *                 Filter[KNN(rgb_vector, [0.0, 120.0, 0.0]) AND KNN(rgb_vector, [-1.0, 0.0, 0.0])]
     *                   EsRelation[colors]
     *           Project
     *             Subquery
     *               Limit[10000]
     *                 Filter[KNN(rgb_vector, [0.0, 0.0, -1.0]) AND KNN(rgb_vector, [-1.0, 0.0, 0.0])]
     *                   EsRelation[colors]
     *     Project
     *       Eval
     *         Subquery
     *           EsRelation[colors]
     * </pre>
     * The middle level's {@code knn} is pushed into both inner branches by {@link #maybePushDownPastMergePlan} before this method runs -
     * they are earlier steps of the same {@link #rule} invocation - and {@code PushDownAndCombineFilters} merges it with each branch's
     * own {@code knn} into one {@code Filter}. So by the time this runs both {@code Knn}s on a path sit in a single node,
     * {@link #maxImplicitK} takes the larger of the two, and one {@code Limit} bounds both; {@code PushLimitToKnn} then re-derives the
     * same k for each of them from that limit.
     *
     * <p>Nothing is appended to the outer union's first branch: the search stops at the inner {@code UnionAll} before reaching any
     * {@code Knn}, and the inner branches are bounded when the enclosing transformDown reaches that inner {@code UnionAll}. The outer
     * union's second branch holds no {@code Knn} and is left alone.
     *
     * <p>A branch that bounds its own {@code Knn} - {@code (FROM colors METADATA _score | WHERE knn(rgb_vector, "007800") | LIMIT 7)} -
     * is returned unchanged, because the search stops at that {@code Limit} before reaching the {@code Filter}, and k stays 7:
     * <pre>
     * Project
     *   Subquery
     *     Limit[7]
     *       Filter[KNN(rgb_vector, ..., implicitK=7)]
     *         EsRelation[colors]
     * </pre>
     */
    private static LogicalPlan appendLimitIfNeededForKnn(LogicalPlan subquery, LogicalOptimizerContext context) {
        Integer k = maxUnboundedImplicitK(subquery);

        if (k != null) {
            // Raise k to the maximum implicit limit when it is lower, so the appended limit never truncates the branch more than an
            // unbounded one would have been truncated anyway.
            int maxImplicitLimit = context.configuration().resultTruncationMaxSize(false);
            return planWithLimit(subquery, Math.max(k, maxImplicitLimit));
        }
        return subquery;
    }

    /**
     * The largest {@code implicitK} of any {@code Knn} reachable from {@code plan} without crossing a {@code Limit} - which already
     * bounds everything below it - or a nested {@code UnionAll} - whose own branches are bounded when the enclosing transformDown
     * reaches them; {@code null} if there is none. An {@link IndependentSubqueryJoin} is walked on the left only: see
     * {@link #limitSearchChildren}.
     *
     * Each path is cut independently, so one branch's {@code Limit} cannot suppress another branch's {@code Knn}, which would make the
     * outcome depend on the order the branches happen to be written in.
     */
    private static Integer maxUnboundedImplicitK(LogicalPlan plan) {
        if (plan instanceof Limit || plan instanceof UnionAll) {
            return null;
        }
        Integer max = maxImplicitK(plan);
        for (LogicalPlan child : limitSearchChildren(plan)) {
            Integer childMax = maxUnboundedImplicitK(child);
            if (childMax != null) {
                max = max == null ? childMax : Math.max(max, childMax);
            }
        }
        return max;
    }

    /**
     * The largest {@code implicitK} of any {@code Knn} in this node's own expressions, or {@code null} if it holds none. Only the node
     * is inspected, not its children, so callers control the traversal.
     */
    private static Integer maxImplicitK(LogicalPlan plan) {
        Holder<Integer> maxImplicitK = new Holder<>(null);
        plan.forEachExpression(Knn.class, knn -> {
            Integer k = knn.implicitK();
            if (k != null) {
                Integer currentMax = maxImplicitK.get();
                maxImplicitK.set(currentMax == null ? k : Math.max(currentMax, k));
            }
        });
        return maxImplicitK.get();
    }

    /**
     * Bounds an unbounded {@code SORT} in one {@code UnionAll} branch by appending a {@code Limit} at the branch root, or returns the
     * branch unchanged if every sort in it is already bounded.
     *
     * <p>For each path down the branch, the search finds the first node that settles the question: a {@code Limit} already bounds
     * whatever is below it, an {@code OrderBy} below no {@code Limit} is the unbounded sort we have to bound, and a nested
     * {@code UnionAll} ends our concern - its own branches are handled when the enclosing transformDown reaches it. An
     * {@link IndependentSubqueryJoin} is walked on the left only: see {@link #limitSearchChildren}.
     *
     * <p>Each path is cut independently. Walking the whole subtree with one shared "found a limit" flag would let an unrelated branch
     * of a nested union abort the search, making the outcome depend on the order the branches happen to be written in.
     *
     * <p>Existence is all this needs - the appended limit is always {@code resultTruncationMaxSize}, with no per-node value to combine -
     * so stopping at the first match on a path loses nothing. Once an {@code OrderBy} is reached without crossing a {@code Limit} the
     * answer is settled, and a deeper sort cannot change it. That is what separates this from {@link #appendLimitIfNeededForKnn}, which
     * takes a maximum and so cannot stop early.
     *
     * <p>{@link #maybeAppendLimitToSubquery} calls this once per branch, so in
     * {@code FROM (FROM test | SORT last_name), (FROM languages | SORT language_name)} - where both branches carry an unbounded sort -
     * both are rewritten, independently and identically. Taking the first:
     * <pre>
     * Project
     *   Eval
     *     Subquery
     *       OrderBy[last_name ASC]
     *         EsRelation[test]
     * </pre>
     * becomes:
     * <pre>
     * Limit[10000]
     *   Project
     *     Eval
     *       Subquery
     *         OrderBy[last_name ASC]
     *           EsRelation[test]
     * </pre>
     * The limit goes at the branch root rather than directly on the sort so that the existing pushdown rules can walk it past
     * {@code Project}/{@code Eval} and under the {@code Subquery}, where {@code ReplaceLimitAndSortAsTopN} fuses the two. Both branches
     * end up bounded the same way, under the query's implicit default limit:
     * <pre>
     * Limit[1000]
     *   UnionAll
     *     Project
     *       Eval
     *         Subquery
     *           TopN[[Order[last_name, ASC]], 10000]
     *             EsRelation[test]
     *     Project
     *       Eval
     *         Subquery
     *           TopN[[Order[language_name, ASC]], 10000]
     *             EsRelation[languages]
     * </pre>
     *
     * <p>With nesting, each level is bounded by its own invocation. In
     * {@code FROM (FROM (FROM test | SORT last_name), (FROM test | SORT first_name) | SORT emp_no), (FROM languages | SORT
     * language_name)} there is an unbounded sort at all three levels, and the optimized plan carries three separate limits:
     * <pre>
     * Limit[1000]
     *   UnionAll                                              (outer)
     *     Project
     *       Eval
     *         Subquery
     *           TopN[[Order[emp_no, ASC]], 10000]             (the middle level's own sort)
     *             UnionAll                                    (inner)
     *               Project
     *                 Subquery
     *                   TopN[[Order[last_name, ASC]], 10000]
     *                     EsRelation[test]
     *               Project
     *                 Subquery
     *                   TopN[[Order[first_name, ASC]], 10000]
     *                     EsRelation[test]
     *     Project
     *       Eval
     *         Subquery
     *           TopN[[Order[language_name, ASC]], 10000]
     *             EsRelation[languages]
     * </pre>
     * Called on the outer union's first branch, the search reaches {@code OrderBy[emp_no]} before the inner {@code UnionAll} and bounds
     * that branch. It does not descend past the inner {@code UnionAll}, so at that point the two innermost sorts are still unbounded;
     * they get their own limits when the enclosing transformDown reaches the inner {@code UnionAll} and this is called once per inner
     * branch. Every one of the three limits is {@code resultTruncationMaxSize} - the value does not shrink with depth.
     *
     * <p>A branch that bounds its own sort - {@code (FROM test | SORT last_name | LIMIT 5)} - is returned unchanged, because the search
     * stops at that {@code Limit} before reaching the {@code OrderBy}.
     */
    private static LogicalPlan appendLimitIfNeededForOrderBy(LogicalPlan subquery, LogicalOptimizerContext context) {
        if (hasUnboundedSort(subquery)) {
            int maxImplicitLimit = context.configuration().resultTruncationMaxSize(false);
            return planWithLimit(subquery, maxImplicitLimit);
        }

        return subquery;
    }

    /**
     * Whether {@code plan} contains an {@code OrderBy} that is not already under a {@code Limit}, ignoring nested {@code UnionAll}s
     * (handled by a later transformDown) and the right side of an {@link IndependentSubqueryJoin} (see {@link #limitSearchChildren}).
     */
    private static boolean hasUnboundedSort(LogicalPlan plan) {
        if (plan instanceof Limit || plan instanceof UnionAll) {
            return false;
        }
        if (plan instanceof OrderBy) {
            return true;
        }
        for (LogicalPlan child : limitSearchChildren(plan)) {
            if (hasUnboundedSort(child)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Children of {@code plan} that this rule may search for a {@code Knn} or unbounded {@code SORT} to bound with a {@code Limit}
     * at the union-branch root. Skip the RHS of an {@link IndependentSubqueryJoin} because the RHS is an independently executed subquery.
     */
    private static List<LogicalPlan> limitSearchChildren(LogicalPlan plan) {
        return IndependentSubqueryJoin.mainScopeChildren(plan);
    }

    private static Limit planWithLimit(LogicalPlan plan, int limitValue) {
        Source source = plan.source();
        return new Limit(source, new Literal(source, limitValue, DataType.INTEGER), plan);
    }

    /**
     * {@code Subquery} does not create any new attributes, so {@code limit} can be pushed down safely.
     */
    private static LogicalPlan pushLimitPastSubquery(Limit limit) {
        LogicalPlan child = limit.child();
        if (child instanceof Subquery subquery) {
            // push limit below subquery
            Limit newLimit = limit.replaceChild(subquery.child());
            return subquery.replaceChild(newLimit);
        }
        return limit;
    }
}
