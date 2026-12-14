/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.ExistsQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.DateUtils;
import org.elasticsearch.xpack.esql.datasources.StatValueComparator;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountApproximate;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.planner.AbstractPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.querydsl.query.SingleValueQuery;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Pushes count aggregations on top of query and tags to source.
 * Will transform:
 * <pre>
 *  Aggregate (count(*) by x)
 *  └── Eval (x = round_to)
 *      └── Query [query + tags]
 *  </pre>
 *  into:
 *  <pre>
 *  Filter (count > 0)
 *  └── StatsQuery [count with query + tags]
 *  </pre>
 *  Where the filter is needed since the original Aggregate would not produce buckets with count = 0.
 *
 *  A count of the grouping key next to the count, as in {@code count(*), count(x) by x}, is pushed as well and derived from the bucket
 *  count afterwards. {@code INLINE STATS} adds such a count when it copies a filter into its aggregation.
 *
 *  If there's more than one query on the query builder, and both filters <b>are on the same field</b>, this rule will also attempt to merge
 *  them before pushing. This can happen due to an external ESFilter (i.e., outside the ES|QL query), or simply to a previously pushed down
 *  WHERE clause.
 *  If the queries cannot be merged, the rule will not be applied.
 *
 *  A merged query goes on matching only the documents with a single value for the field, if any of the queries it replaces did:
 *  a multivalued field has no bucket, and does not pass a comparison of the ES|QL query either.
 */
public class PushCountQueryAndTagsToSource extends PhysicalOptimizerRules.OptimizerRule<AggregateExec> {
    @Override
    protected PhysicalPlan rule(AggregateExec aggregateExec) {
        // The rule applies only when the aggregate has:
        // - exactly one grouping key
        // - exactly one aggregate (the COUNT itself), optionally next to counts of the grouping key
        // This rejects multi-grouping queries and other multi-aggregate queries (e.g. COUNT + MAX).
        // The COUNT must be Count(*) or CountApproximate(*), without a filter on the count itself.
        if (aggregateExec.groupings().size() == 1
            && aggregateExec.child() instanceof EvalExec evalExec
            && evalExec.child() instanceof EsQueryExec queryExec) {
            PhysicalPlan pushed = isPushableGroupedCount(aggregateExec.aggregates(), aggregateExec.groupings())
                ? pushCount(aggregateExec, queryExec)
                : pushCountWithKeyCounts(aggregateExec, queryExec);
            if (pushed != null) {
                return pushed;
            }
        }
        return aggregateExec;
    }

    /**
     * Pushes an aggregate accepted by {@link #isPushableGroupedCount}, or returns {@code null} if the queries cannot be pushed.
     */
    @Nullable
    static PhysicalPlan pushCount(AggregateExec aggregateExec, EsQueryExec queryExec) {
        List<EsQueryExec.QueryBuilderAndTags> withFilter = pushableCountQueries(queryExec.queryBuilderAndTags());
        if (withFilter == null) {
            return null;
        }
        Alias alias = (Alias) aggregateExec.aggregates().getFirst();
        AggregateFunction count = (AggregateFunction) alias.child();
        // Next lines expect the agg to have a partial-output layout.
        // This rule is currently used in the LocalPhysicalPlanOptimizer, so it's a safe assumption now.
        assert aggregateExec.getMode().isOutputPartial() : "expected partial-output agg, got " + aggregateExec.getMode();
        List<Attribute> statsOutput;
        if (count instanceof CountApproximate ca) {
            statsOutput = AbstractPhysicalOperationProviders.intermediateAttributes(
                List.of(alias.replaceChild(new Count(ca.source(), ca.field(), ca.filter(), ca.window()))),
                aggregateExec.groupings()
            );
        } else {
            statsOutput = aggregateExec.output();
        }
        EsStatsQueryExec statsQueryExec = new EsStatsQueryExec(
            queryExec.source(),
            queryExec.indexPattern(),
            null, // query
            queryExec.limit(),
            statsOutput,
            new EsStatsQueryExec.ByStat(withFilter)
        );
        // Wrap with FilterExec to remove empty buckets (keep buckets where count > 0). This was automatically handled by the
        // AggregateExec, but since we removed it, we need to do it manually.
        Attribute countAttr = statsQueryExec.output().get(1);
        PhysicalPlan plan = new FilterExec(Source.EMPTY, statsQueryExec, new GreaterThan(Source.EMPTY, countAttr, ZERO));

        if (count instanceof CountApproximate) {
            Attribute originalCount = aggregateExec.output().get(1);
            Attribute originalSeen = aggregateExec.output().get(2);
            Attribute longCount = statsOutput.get(1);
            Attribute longSeen = statsOutput.get(2);
            plan = new EvalExec(
                plan.source(),
                plan,
                List.of(
                    new Alias(longCount.source(), longCount.name(), new ToDouble(Source.EMPTY, longCount), originalCount.id()),
                    new Alias(longSeen.source(), longSeen.name(), longSeen, originalSeen.id())
                )
            );
            plan = new ProjectExec(aggregateExec.source(), plan, aggregateExec.output());
        }

        return plan;
    }

    /**
     * Pushes a count that also counts its grouping key, e.g., {@code count(*), count(x) by x}. Every row produced by query and tags
     * carries the tag of its query as the single value of {@code x}, so {@code count(x)} is the bucket count, or 0 for the null bucket.
     * The aggregate without the key counts is pushed, and the key counts are derived from its count. Returns {@code null} if the
     * aggregate has any other shape or cannot be pushed.
     */
    @Nullable
    private static PhysicalPlan pushCountWithKeyCounts(AggregateExec aggregateExec, EsQueryExec queryExec) {
        Expression grouping = aggregateExec.groupings().getFirst();
        List<NamedExpression> countAggregates = new ArrayList<>();
        List<NamedExpression> keyCounts = new ArrayList<>();
        for (NamedExpression aggregate : aggregateExec.aggregates()) {
            if (Alias.unwrap(aggregate) instanceof Count count
                && count.hasFilter() == false
                && Expressions.equalsAsAttribute(count.field(), grouping)) {
                keyCounts.add(aggregate);
            } else {
                countAggregates.add(aggregate);
            }
        }
        // The partial output is the grouping followed by the count and seen states of every count, in aggregate order.
        List<Attribute> output = aggregateExec.output();
        if (keyCounts.isEmpty()
            || isPushableGroupedCount(countAggregates, aggregateExec.groupings()) == false
            || Alias.unwrap(countAggregates.getFirst()) instanceof Count == false
            || output.size() != 1 + 2 * (keyCounts.size() + 1)) {
            return null;
        }
        List<Attribute> countOutput = new ArrayList<>(List.of(output.getFirst()));
        List<Attribute> keyCountOutput = new ArrayList<>();
        int position = 1;
        for (NamedExpression aggregate : aggregateExec.aggregates()) {
            if (Alias.unwrap(aggregate) instanceof AggregateFunction) {
                (keyCounts.contains(aggregate) ? keyCountOutput : countOutput).addAll(output.subList(position, position + 2));
                position += 2;
            }
        }
        AggregateExec countAggregate = new AggregateExec(
            aggregateExec.source(),
            aggregateExec.child(),
            aggregateExec.groupings(),
            countAggregates,
            aggregateExec.getMode(),
            countOutput,
            aggregateExec.estimatedRowSize()
        );
        PhysicalPlan pushed = pushCount(countAggregate, queryExec);
        if (pushed == null) {
            return null;
        }
        Attribute key = countOutput.get(0);
        Attribute count = countOutput.get(1);
        Attribute seen = countOutput.get(2);
        Expression keyCount = new Case(Source.EMPTY, new IsNull(Source.EMPTY, key), List.of(ZERO, count));
        List<Alias> keyCountStates = new ArrayList<>(keyCountOutput.size());
        for (int i = 0; i < keyCountOutput.size(); i += 2) {
            Attribute countState = keyCountOutput.get(i);
            Attribute seenState = keyCountOutput.get(i + 1);
            keyCountStates.add(new Alias(countState.source(), countState.name(), keyCount, countState.id()));
            keyCountStates.add(new Alias(seenState.source(), seenState.name(), seen, seenState.id()));
        }
        return new ProjectExec(aggregateExec.source(), new EvalExec(pushed.source(), pushed, keyCountStates), output);
    }

    public static boolean isPushableGroupedCount(List<? extends NamedExpression> aggregates, List<? extends Expression> groupings) {
        return (aggregates.size() == 1
            // The second "aggregate" must be the grouping itself.
            // Sometimes CombineProjections or other rules may remove it, so we check for both 1 and 2 aggs
            || aggregates.size() == 2 && Expressions.equalsAsAttribute(Alias.unwrap(aggregates.get(1)), groupings.getFirst()))
            && aggregates.getFirst() instanceof Alias alias
            && ((alias.child() instanceof Count count && count.hasFilter() == false && count.field() instanceof Literal)
                || (alias.child() instanceof CountApproximate ca && ca.hasFilter() == false && ca.field() instanceof Literal));
    }

    /**
     * Returns the merged, pushable query-and-tags list if a grouped {@code COUNT} over the given query-and-tags
     * can be collapsed into an {@link EsStatsQueryExec}, or {@code null} otherwise.
     */
    @Nullable
    static List<EsQueryExec.QueryBuilderAndTags> pushableCountQueries(List<EsQueryExec.QueryBuilderAndTags> queryBuilderAndTags) {
        if (queryBuilderAndTags == null || queryBuilderAndTags.size() <= 1) {
            return null;
        }
        List<EsQueryExec.QueryBuilderAndTags> merged = tryMerge(queryBuilderAndTags);
        return merged.isEmpty() == false && merged.stream().allMatch(PushCountQueryAndTagsToSource::shouldPush) ? merged : null;
    }

    /** We only push down single and simple queries, since otherwise we risk overloading Lucene with a complex query. */
    private static boolean shouldPush(EsQueryExec.QueryBuilderAndTags queryBuilderAndTags) {
        return switch (queryBuilderAndTags.query()) {
            case SingleValueQuery.Builder unused -> true;
            case RangeQueryBuilder unused -> true;
            case TermQueryBuilder unused -> true;
            case ExistsQueryBuilder unused -> true;
            case BoolQueryBuilder bq -> bq.filter().size() + bq.must().size() + bq.should().size() + bq.mustNot().size() <= 1;
            default -> false;
        };
    }

    private static List<EsQueryExec.QueryBuilderAndTags> tryMerge(List<EsQueryExec.QueryBuilderAndTags> queryBuilderAndTags) {
        return queryBuilderAndTags.stream().flatMap(e -> tryMergeBoolQuery(e).stream()).flatMap(e -> trySimplifyRange(e).stream()).toList();
    }

    /**
     * If the query specifies an impossible range (e.g., from > to), returns {@link Optional#empty()}; if from == to and both ends are
     * inclusive and the range has neither a format nor a time zone, returns a {@link TermQueryBuilder}; otherwise returns the original
     * range.
     */
    private static Optional<EsQueryExec.QueryBuilderAndTags> trySimplifyRange(EsQueryExec.QueryBuilderAndTags qbt) {
        if (qbt.query() instanceof SingleValueQuery.AbstractBuilder single) {
            // Simplify the range inside the check for a single value, and keep the check around the result
            Optional<EsQueryExec.QueryBuilderAndTags> simplified = trySimplifyRange(qbt.withQuery(single.next()));
            if (simplified.isEmpty()) {
                return simplified;
            }
            QueryBuilder next = simplified.get().query();
            return Optional.of(next == single.next() ? qbt : qbt.withQuery(single.withNext(next)));
        }
        if (qbt.query() instanceof RangeQueryBuilder rqb && rqb.from() != null && rqb.to() != null) {
            int comparison = StatValueComparator.compare(rqb.from(), rqb.to());
            if (comparison == StatValueComparator.INCOMPARABLE) {
                // Bounds aren't comparable (e.g. mismatched boxed types); leave the range untouched.
                return Optional.of(qbt);
            }
            if (comparison > 0) {
                // from > to, can remove the query entry.
                return Optional.empty();
            } else if (comparison == 0) {
                // from == to should be kept only if both ends are inclusive.
                if (rqb.includeLower() == false || rqb.includeUpper() == false) {
                    return Optional.empty();
                }
                // A term query has no format or time zone, so the value would be parsed with the format of the field instead of the
                // one of the range. Only replace the range with a term query when it does not depend on either.
                if (rqb.format() != null || rqb.timeZone() != null) {
                    return Optional.of(qbt);
                }
                return Optional.of(qbt.withQuery(new TermQueryBuilder(rqb.fieldName(), rqb.from())));
            }
            return Optional.of(qbt); // valid range, keep as is.

        }
        return Optional.of(qbt);
    }

    /**
     * Attempts to merge a {@link BoolQueryBuilder} filters. Returns {@link Optional#empty()} if the query can be dropped. If the filters
     * cannot be merged, returns the original query.
     */
    private static Optional<EsQueryExec.QueryBuilderAndTags> tryMergeBoolQuery(EsQueryExec.QueryBuilderAndTags qbt) {
        // Any other clause of the query would be lost with the two filters that are merged or dropped
        if (qbt.query() instanceof BoolQueryBuilder bqb && hasOnlyFilters(bqb, 2)) {
            QueryBuilder filter1 = bqb.filter().get(0);
            var range1 = tryExtractSingleRangeQuery(filter1);
            QueryBuilder filter2 = bqb.filter().get(1);
            // Whatever its other clauses, a query that excludes the values of the range never matches when combined with it
            if (range1 != null && filter2 instanceof BoolQueryBuilder internalQuery && internalQuery.mustNot().size() == 1) {
                QueryBuilder mustNot = internalQuery.mustNot().get(0);
                if (mustNot instanceof ExistsQueryBuilder exists && exists.fieldName().equals(range1.fieldName())) {
                    // Simple "must not exist" cases can be dropped since they never match anything when combined with a range
                    // on the same field.
                    return Optional.empty();
                }
                if (mustNot instanceof SingleValueQuery.AbstractBuilder single
                    && single.next() instanceof ExistsQueryBuilder
                    && single.field().equals(range1.fieldName())
                    && trySingleValueCheck(filter1) != null) {
                    // "must not have a single value", combined with a range that only matches single values, never matches either.
                    // A range that also matches multivalued fields, as the ones of the query DSL do, does: those have no bucket.
                    return Optional.empty();
                }
            }
            var range2 = tryExtractSingleRangeQuery(filter2);
            if (range1 == null || range2 == null) {
                return Optional.of(qbt);
            }
            Optional<QueryBuilder> merged = merge(range1, range2);
            if (merged.isEmpty()) {
                return Optional.of(qbt);
            }
            // The check of the query comes first: it is the one that warns when the query is not pushed down.
            SingleValueQuery.AbstractBuilder single = trySingleValueCheck(filter1);
            if (single == null) {
                single = trySingleValueCheck(filter2);
            }
            return Optional.of(qbt.withQuery(single == null ? merged.get() : single.withNext(merged.get())));
        }
        return Optional.of(qbt);
    }

    /** Returns {@link Optional#empty()} if the queries cannot be merged. */
    private static Optional<QueryBuilder> merge(RangeQueryBuilder range1, RangeQueryBuilder range2) {
        if (range1.fieldName().equals(range2.fieldName()) == false) {
            return Optional.empty();
        }
        if (Objects.equals(nonDefaultTimezone(range1.timeZone()), nonDefaultTimezone(range2.timeZone())) == false) {
            return Optional.empty();
        }

        RangeQueryBuilder merged = new RangeQueryBuilder(range1.fieldName());
        if (setTighterBound(merged, range1.from(), range2.from(), range1.includeLower(), range2.includeLower(), BoundType.FROM) == false
            || setTighterBound(merged, range1.to(), range2.to(), range1.includeUpper(), range2.includeUpper(), BoundType.TO) == false) {
            // A pair of bounds isn't comparable; don't risk producing a wrong merged range.
            return Optional.empty();
        }

        String timeZone = range1.timeZone();
        if (timeZone != null) {
            merged.timeZone(timeZone);
        }

        if (range1.format() != null && range2.format() != null && range1.format().equals(range2.format()) == false) {
            return Optional.empty();
        }
        var format = range1.format() != null ? range1.format() : range2.format();
        if (format != null) {
            merged.format(format);
        }

        merged.boost(Math.max(range1.boost(), range2.boost()));
        return Optional.of(merged);
    }

    private static String nonDefaultTimezone(String s) {
        return s == null || s.equals(DateUtils.UTC.getId()) ? null : s;
    }

    /** Returns {@code null} if no single range query could be extracted. */
    private static @Nullable RangeQueryBuilder tryExtractSingleRangeQuery(QueryBuilder qb) {
        return switch (qb) {
            case RangeQueryBuilder rqb -> rqb;
            case SingleValueQuery.Builder single -> tryExtractSingleRangeQuery(single.next());
            case BoolQueryBuilder bqb when hasOnlyFilters(bqb, 1) -> tryExtractSingleRangeQuery(bqb.filter().getFirst());
            default -> null;
        };
    }

    /**
     * The check for a single value around the range that {@link #tryExtractSingleRangeQuery} extracts, or {@code null} if the
     * range also matches multivalued fields.
     */
    private static @Nullable SingleValueQuery.AbstractBuilder trySingleValueCheck(QueryBuilder qb) {
        return switch (qb) {
            case SingleValueQuery.Builder single -> single;
            case BoolQueryBuilder bqb when hasOnlyFilters(bqb, 1) -> trySingleValueCheck(bqb.filter().getFirst());
            default -> null;
        };
    }

    /**
     * Whether the query is nothing but the given number of filters. A query with any other clause is not the same as
     * its filters, and can not be replaced by a query made from them.
     */
    private static boolean hasOnlyFilters(BoolQueryBuilder bool, int filters) {
        return bool.filter().size() == filters && bool.must().isEmpty() && bool.should().isEmpty() && bool.mustNot().isEmpty();
    }

    enum BoundType {
        FROM,
        TO
    }

    // Given two bounds, sets the tighter one on the range. Returns false when the two bounds cannot be
    // compared (e.g. mismatched boxed types), signalling that the merge must be abandoned.
    private static boolean setTighterBound(
        RangeQueryBuilder range,
        Object bound1,
        Object bound2,
        boolean include1,
        boolean include2,
        BoundType boundType
    ) {
        if (bound1 == null || bound2 == null) {
            if (bound1 != null) {
                setRange(range, bound1, include1, boundType);
            }
            if (bound2 != null) {
                setRange(range, bound2, include2, boundType);
            }
            return true;
        }

        int compare = StatValueComparator.compare(bound1, bound2);
        if (compare == StatValueComparator.INCOMPARABLE) {
            return false;
        }
        boolean useFirst = switch (boundType) {
            case FROM -> compare > 0;
            case TO -> compare < 0;
        };
        Object value = useFirst ? bound1 : bound2;
        boolean include = useFirst ? include1 : include2;
        if (compare == 0) {
            include = include1 && include2;
        }

        setRange(range, value, include, boundType);
        return true;
    }

    private static void setRange(RangeQueryBuilder range, Object val, boolean include, BoundType boundType) {
        switch (boundType) {
            case FROM -> range.from(val, include);
            case TO -> range.to(val, include);
        }
    }

    private static final Literal ZERO = new Literal(Source.EMPTY, 0L, DataType.LONG);
}
