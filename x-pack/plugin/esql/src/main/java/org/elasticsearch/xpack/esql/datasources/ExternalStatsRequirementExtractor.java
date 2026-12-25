/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FilteredExpression;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Describe;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Detects which external relations are read by a query shape that needs <em>eager</em> global
 * statistics aggregated across <em>all</em> files of a multi-file glob during planning.
 *
 * <p>Eager global stats exist for exactly one optimization: the metadata-only fast path for an
 * <b>ungrouped</b> aggregate ({@code COUNT}/{@code MIN}/{@code MAX} with no {@code BY}) directly over
 * an external relation (see {@code ComputeService#canSkipSplitDiscovery}). Every other consumer
 * (filter/aggregate pushdown, split-filter classification) runs after split discovery and prefers
 * per-split stats over the global {@code sourceMetadata}. Therefore grouped {@code STATS ... BY} and
 * {@code INLINESTATS} never benefit from the eager global aggregation and must not pay its
 * per-file footer-read cost.
 *
 * <p>The result of {@link #specsRequiringEagerStats(LogicalPlan)} is used by
 * {@code ExternalSourceResolver} to gate the FIRST_FILE_WINS eager all-file stats aggregation: a
 * spec absent from the set defers the N footer reads (keeping {@code STATS_FILE_COUNT}, marking
 * stats partial), so wide globs no longer block planning on thousands of object-store GETs for
 * queries that do not consume the global stats (e.g. {@code LIMIT}, {@code SELECT *}, grouped
 * {@code STATS ... BY}, {@code INLINESTATS}).
 *
 * <h2>Blocking nodes between STATS and the relation</h2>
 * Eager harvest only helps when skip-discovery can fire: ungrouped {@code STATS} whose walk down
 * to the relation hits no {@link Filter}, {@link Limit}, or {@link Sample}. Those nodes already
 * make {@code canSkipSplitDiscovery} false, so harvesting every footer in Phase 1 is wasted
 * (hive/VPC {@code WHERE} especially). {@code KEEP}/{@code DROP}/{@code RENAME}/{@code Project}/
 * {@code Eval} stay non-blocking ({@code PruneColumns} strips unused KEEP for {@code COUNT(*)}).
 *
 * <p>A node <em>above</em> the aggregate (e.g. {@code STATS COUNT(*) | LIMIT}) does not sit on the
 * aggregate-to-relation path and does not block. Remaining risk is a false <em>negative</em>
 * (defer when skip-discovery could still have fired); over-reading every file for Filter/Limit
 * is no longer the bias.
 *
 * <h2>Per-spec conservatism for mixed branches</h2>
 * Keyed by {@link ExternalSourceSpec}, as resolution is. Within one spec the result is still a union — a spec under
 * an ungrouped aggregate in one branch (a {@code FORK} arm, say) and under {@code LIMIT} in another stays eager —
 * which never makes a spec less eager than its own branch needs.
 */
public final class ExternalStatsRequirementExtractor {

    private ExternalStatsRequirementExtractor() {}

    /**
     * Returns every {@link UnresolvedExternalRelation} that has an <b>ungrouped</b> {@link Aggregate}
     * ancestor with no {@link Filter}, {@link Limit}, or {@link Sample} on the walk from that aggregate
     * down to the relation, as the spec it denotes. The derivation is {@link ExternalSourceSpec#ofOrNull},
     * which is also what {@code EsqlSession#extractExternalSourceSpecs} uses, so every spec here is one
     * the session derives too -- a relation the two disagreed about would carry a demand nothing claims.
     *
     * @param unresolvedPlan the root of the unresolved logical plan
     * @return the specs whose resolution must eagerly aggregate global stats
     */
    public static Set<ExternalSourceSpec> specsRequiringEagerStats(LogicalPlan unresolvedPlan) {
        Set<ExternalSourceSpec> result = new HashSet<>();
        collect(unresolvedPlan, false, true, result);
        return result;
    }

    /**
     * Returns every {@link UnresolvedExternalRelation} under an <b>ungrouped</b> {@link Aggregate}
     * whose outputs may contain an aggregate function (or are empty for synthetic plan tests), with
     * no {@link Filter}, {@link Limit}, or {@link Sample} on the walk down to the relation,
     * regardless of whether the aggregate itself is servable from file statistics. This preserves
     * unbounded listing warming and cache reuse for unservable aggregates such as {@code SUM} and
     * {@code AVG} while {@link #specsRequiringEagerStats(LogicalPlan)} defers their eager footer
     * reads and literal-only {@code STATS} stays bounded.
     *
     * @param unresolvedPlan the root of the unresolved logical plan
     * @return the specs whose resolution should keep unbounded listing behavior
     */
    public static Set<ExternalSourceSpec> specsRequiringUnboundedListing(LogicalPlan unresolvedPlan) {
        Set<ExternalSourceSpec> result = new HashSet<>();
        collect(unresolvedPlan, false, false, result);
        return result;
    }

    private static void collect(Node<?> node, boolean ungroupedAggAbove, boolean requireServable, Set<ExternalSourceSpec> result) {
        if (node instanceof Describe
            || (node instanceof Limit limit && SchemaDiscoveryPathExtractor.isLiteralZero(limit.limit()))
            || (node instanceof LimitBy limitBy && SchemaDiscoveryPathExtractor.isLiteralZero(limitBy.limitPerGroup()))
            || (node instanceof Filter filter && SchemaDiscoveryPathExtractor.isConstantFalseOrNull(filter.condition()))) {
            return;
        }

        // INLINESTATS wraps its embedded Aggregate as its child (UnaryPlan child). That embedded
        // aggregate produces an InlineJoin, not the ungrouped-aggregate metadata fast path, so it
        // must not flip the flag — skip the Aggregate node and walk below it with the flag unchanged.
        if (node instanceof InlineStats inlineStats) {
            collect(inlineStats.aggregate().child(), ungroupedAggAbove, requireServable, result);
            return;
        }

        if (node instanceof Aggregate aggregate
            && aggregate.groupings().isEmpty()
            && (requireServable
                ? allAggregatesServableFromStats(aggregate.aggregates())
                : mayContainAggregateFunction(aggregate.aggregates()))) {
            // Covers Aggregate and its subclass TimeSeriesAggregate; a grouped/TS aggregate has
            // non-empty groupings, so it does not set the flag.
            ungroupedAggAbove = true;
        }

        // Filter/Limit/Sample between an ungrouped STATS and the relation already prevent
        // skip-discovery; do not harvest every footer for a path that will still run discovery.
        if (blocksEagerHarvest(node)) {
            ungroupedAggAbove = false;
        }

        if (node instanceof UnresolvedExternalRelation relation) {
            if (ungroupedAggAbove) {
                ExternalSourceSpec spec = ExternalSourceSpec.ofOrNull(relation);
                if (spec != null) {
                    result.add(spec);
                }
            }
            return; // leaf: no children below a relation
        }

        for (Node<?> child : node.children()) {
            collect(child, ungroupedAggAbove, requireServable, result);
        }
    }

    /**
     * Nodes that sit between an ungrouped aggregate and the relation and already make the
     * metadata-only skip-discovery path ineligible. {@code KEEP}/{@code DROP}/{@code RENAME}/
     * {@code Project}/{@code Eval} are deliberately not listed.
     */
    private static boolean blocksEagerHarvest(Node<?> node) {
        return node instanceof Filter || node instanceof Limit || node instanceof Sample;
    }

    /**
     * Checks whether an ungrouped {@link Aggregate} has at least one servable aggregate and every
     * expression can be split by {@code ReplaceAggregateAggExpressionWithEval} into aggregates that
     * {@code ExternalSourceAggregatePushdown#resolveFromStats} can answer from file statistics:
     * unfiltered {@code COUNT}/{@code COUNT(*)}/{@code COUNT(literal)}/{@code COUNT(col)}, or
     * unfiltered {@code MIN(col)}/{@code MAX(col)}. Scalar/arithmetic expressions wrapping only
     * servable aggregates and literals (e.g. {@code MAX(a) - MIN(a)}, {@code COUNT(*) + 1},
     * {@code ROUND(MAX(a))}) remain eager because the optimizer lifts the aggregates out into a
     * pure stats-servable node with a follow-up {@code Eval}. Any unservable aggregate (e.g.
     * {@code AVG}, {@code SUM}, filtered aggregates, conversions inside an aggregate) or bare
     * attribute outside a servable aggregate cannot use the global metadata fast path, so
     * harvesting every file's stats eagerly would be wasted work. False negatives only defer eager
     * stats (losing the skip-discovery opportunity) and never change results. Empty aggregate
     * lists remain allowed for synthetic plan tests.
     */
    private static boolean allAggregatesServableFromStats(List<? extends NamedExpression> aggregates) {
        if (aggregates.isEmpty()) {
            return true;
        }
        boolean[] sawServableAggregate = new boolean[1];
        for (NamedExpression agg : aggregates) {
            if (isExprServableFromStats(agg, sawServableAggregate) == false) {
                return false;
            }
        }
        return sawServableAggregate[0];
    }

    private static boolean isExprServableFromStats(Expression expr, boolean[] sawServableAggregate) {
        if (expr instanceof Alias alias) {
            return isExprServableFromStats(alias.child(), sawServableAggregate);
        }
        if (expr instanceof FilteredExpression) {
            return false;
        }
        if (expr instanceof Count count) {
            if (count.hasFilter() == false && isCountArgServable(count.field())) {
                sawServableAggregate[0] = true;
                return true;
            }
            return false;
        }
        if (expr instanceof Min min) {
            if (min.hasFilter() == false && min.field() instanceof Attribute) {
                sawServableAggregate[0] = true;
                return true;
            }
            return false;
        }
        if (expr instanceof Max max) {
            if (max.hasFilter() == false && max.field() instanceof Attribute) {
                sawServableAggregate[0] = true;
                return true;
            }
            return false;
        }
        if (expr instanceof AggregateFunction) {
            return false;
        }
        if (expr instanceof UnresolvedFunction fn) {
            String name = EsqlFunctionRegistry.normalizeName(fn.name());
            List<Expression> args = fn.children();
            if ("count".equals(name)) {
                if (args.isEmpty() || (args.size() == 1 && isCountArgServable(args.getFirst()))) {
                    sawServableAggregate[0] = true;
                    return true;
                }
                return false;
            }
            if ("min".equals(name) || "max".equals(name)) {
                if (args.size() == 1 && args.getFirst() instanceof Attribute) {
                    sawServableAggregate[0] = true;
                    return true;
                }
                return false;
            }
            if (EsqlFunctionRegistry.isAggregateFunction(name)) {
                return false;
            }
        }
        if (expr instanceof Attribute) {
            return false;
        }
        for (Node<?> child : expr.children()) {
            if (child instanceof Expression childExpr && isExprServableFromStats(childExpr, sawServableAggregate) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Checks whether an unresolved aggregate's output expressions may contain an aggregate function.
     * Pre-analysis runs before function resolution, so {@code COUNT(*)} appears as {@link UnresolvedFunction}.
     * Empty aggregate lists are allowed to preserve synthetic plan tests.
     */
    private static boolean mayContainAggregateFunction(List<? extends NamedExpression> aggregates) {
        if (aggregates.isEmpty()) {
            return true;
        }
        for (NamedExpression agg : aggregates) {
            if (agg.anyMatch(e -> e instanceof UnresolvedFunction || e instanceof AggregateFunction)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isCountArgServable(Expression arg) {
        return arg instanceof Attribute || (arg.resolved() && arg.foldable());
    }

}
