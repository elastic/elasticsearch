/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinctExact;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;

import java.util.List;

/**
 * Rewrites ungrouped single-aggregate {@code COUNT_DISTINCT_EXACT(x)} into a two-stage aggregation
 * that deduplicates {@code x} via the vectorized {@code BlockHash} and parallel partitioned FINAL
 * instead of the serial ungrouped {@code SingleState} merge:
 * <pre>
 *     STATS u = COUNT_DISTINCT_EXACT(x)
 *     →
 *     [Eval(key = x) if x is not an Attribute]
 *     | Filter(key IS NOT NULL)
 *     | Aggregate(groupings=[key], aggs=[key])
 *     | Aggregate(groupings=[], aggs=[u = COUNT(key)])
 * </pre>
 *
 * <p>Uses {@code COUNT(key)} (not {@code COUNT(*)}) and preserves {@code u}'s exact attribute ID,
 * name, {@code LONG} type, and {@code Nullability.FALSE}, returning {@code 0L} on empty or all-null input.
 *
 * <p><b>Guards / remaining shapes:</b>
 * <ul>
 *   <li>Only ungrouped, single-aggregate {@link Aggregate} nodes are rewritten; grouped queries and
 *       mixed aggregates (e.g. {@code STATS a = COUNT_DISTINCT_EXACT(x), b = SUM(y)}) stay on the
 *       existing {@code CountDistinctExact} aggregator (slice B).</li>
 *   <li>Filtered or windowed {@code COUNT_DISTINCT_EXACT} is skipped so {@code PushDownAndCombineFilters}
 *       cannot push a filter below a pre-aggregate {@code Eval} or alter warning semantics.</li>
 *   <li>Foldable {@code field()} is skipped so {@link CountDistinctExact#surrogate()} handles literals.</li>
 *   <li>{@code DOUBLE} and types outside {@link RewriteUngroupedMvCountValues#ALLOWED_TYPES} are skipped.</li>
 *   <li>{@code INLINE STATS} RHS aggregates ({@link StubRelation} descendants) are skipped.</li>
 *   <li>Because the rewrite eliminates {@link CountDistinctExact} before
 *       {@link org.elasticsearch.xpack.esql.optimizer.LogicalVerifier} runs, rewritten ungrouped queries
 *       contain only GA operators and succeed on mixed clusters, while unrewritten shapes remain rejected
 *       until every participating node supports {@link CountDistinctExact#ESQL_COUNT_DISTINCT_EXACT}.</li>
 * </ul>
 */
public final class RewriteUngroupedCountDistinctExact extends OptimizerRules.OptimizerRule<Aggregate> {

    public RewriteUngroupedCountDistinctExact() {
        super(OptimizerRules.TransformDirection.UP);
    }

    @Override
    protected LogicalPlan rule(Aggregate agg) {
        if (agg.getClass() != Aggregate.class || agg.groupings().isEmpty() == false || agg.aggregates().size() != 1) {
            return agg;
        }
        // Skip INLINE STATS RHS aggregates: PropagateInlineEvals treats ReferenceAttribute groupings
        // above StubRelation as join keys and would hoist a synthetic Eval into the InlineJoin output.
        if (agg.child().anyMatch(StubRelation.class::isInstance)) {
            return agg;
        }
        if (!(agg.aggregates().get(0) instanceof Alias cdeAlias)
            || !(cdeAlias.child() instanceof CountDistinctExact cde)
            || cde.hasWindow()
            || cde.hasFilter()
            || (cde.filter() != null && Literal.TRUE.equals(cde.filter()) == false)) {
            return agg;
        }
        Expression fieldExpr = cde.field();
        if (fieldExpr.foldable() || RewriteUngroupedMvCountValues.ALLOWED_TYPES.contains(fieldExpr.dataType()) == false) {
            return agg;
        }

        Source source = agg.source();
        LogicalPlan innerChild = agg.child();

        Attribute keyAttr;
        if (fieldExpr instanceof Attribute attr) {
            keyAttr = attr;
        } else {
            Alias keyAlias = new Alias(fieldExpr.source(), TemporaryNameGenerator.temporaryName(fieldExpr, cde, 0), fieldExpr, null, true);
            innerChild = new Eval(source, innerChild, List.of(keyAlias));
            keyAttr = keyAlias.toAttribute();
        }

        innerChild = new Filter(source, innerChild, new IsNotNull(source, keyAttr));
        LogicalPlan dedupAgg = new Aggregate(source, innerChild, List.of(keyAttr), List.of(keyAttr));

        Count countExpr = new Count(source, keyAttr);
        Alias countAlias = new Alias(cdeAlias.source(), cdeAlias.name(), countExpr, cdeAlias.toAttribute().id(), cdeAlias.synthetic());
        return new Aggregate(source, dedupAgg, List.of(), List.of(countAlias));
    }
}
