/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.postoptimizer;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.fieldcaps.TimeSeriesStats;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.common.Rounding;
import org.elasticsearch.compute.lucene.query.TsidPrefixRange;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.codec.tsdb.PartitionedDocValues;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.util.Queries;
import org.elasticsearch.xpack.esql.expression.function.aggregate.TimeSeriesAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.TsidPrefixInRange;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamWrapperQueryBuilder;
import org.elasticsearch.xpack.esql.optimizer.LogicalPostOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.local.IgnoreNullMetrics;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.SampledAggregate;
import org.elasticsearch.xpack.esql.plan.logical.SampledTimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.querydsl.query.SingleValueQuery;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.timeseries.TsidPrefixHistogram;
import org.elasticsearch.xpack.esql.timeseries.TsidPrefixHistogramCollector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.esql.core.util.Queries.Clause.FILTER;
import static org.elasticsearch.xpack.esql.planner.TranslatorHandler.TRANSLATOR_HANDLER;

/**
 * Splits time-series aggregations into {@code _tsid} ranges to reduce estimated peak memory on the coordinator.
 */
public final class SplitTimeSeriesByTsid implements LogicalPlanPostOptimizerRule {
    // TODO: more accurate row size estimate
    static final long ESTIMATED_BYTES_PER_GROUP = 135;
    private static final long NO_BUCKET = 0;

    record Candidate(
        int maxSplits,
        long bytesPerSplit,
        int maxConcurrentBranches,
        List<String> metricFields,
        QueryBuilder histogramFilter,
        long minTimestamp,
        long maxTimestamp,
        long bucketMillis,
        TimeSeriesAggregate aggregate,
        EsRelation relation
    ) {}

    static Candidate precheck(LogicalPlan plan, LogicalPostOptimizerContext context) {
        if (context.minimumVersion().supports(TsidPrefixInRange.ESQL_TSID_PREFIX_IN_RANGE) == false) {
            return null;
        }
        QueryPragmas pragmas = context.configuration().pragmas();
        int maxConcurrentBranches = pragmas.branchParallelDegree();
        int maxSplits = Math.min(
            pragmas.timeSeriesMaxSplits(),
            Math.min(
                pragmas.maxBranchCount(context.flags().maxBranchCount()),
                pragmas.maxBranchCountPerMerge(context.flags().maxBranchCountPerMerge())
            )
        );
        if (canReducePeakMemory(maxSplits, maxConcurrentBranches) == false) {
            return null;
        }
        if (plan.anyMatch(p -> p instanceof MergePlan)) {
            return null;
        }
        List<TimeSeriesAggregate> aggregates = plan.collect(TimeSeriesAggregate.class);
        if (aggregates.size() != 1) {
            return null;
        }
        TimeSeriesAggregate aggregate = aggregates.getFirst();
        // A sampled aggregate from query approximation isn't split: sampling already reduces the number of groups, and the count
        // plan of query approximation doesn't handle the fork of the split.
        // TODO: if query approximation uses sample probability 1.0, the aggregate runs exactly but isn't split. Therefore peak
        // memory usage can exceed that of the same query without approximation. Fix this. Note it's bounded though, because the
        // probability is only 1.0 when few rows reach the aggregate.
        if (aggregate instanceof SampledTimeSeriesAggregate || plan.anyMatch(SampledAggregate.class::isInstance)) {
            return null;
        }
        if (aggregate.singlePass() || aggregate.aggregates().stream().noneMatch(SplitTimeSeriesByTsid::requiresTimeSeriesSource)) {
            return null;
        }
        List<String> metricFields = metricFields(aggregate);
        if (metricFields.isEmpty()) {
            return null;
        }
        List<EsRelation> relations = aggregate.collect(EsRelation.class);
        if (relations.size() != 1) {
            return null;
        }
        EsRelation relation = relations.getFirst();
        List<TimeSeriesStats> timeSeriesStats = new ArrayList<>(relation.indexProperties().size());
        for (IndexProperties idx : relation.indexProperties().values()) {
            if (hasTsidPrefixes(idx) == false) {
                return null;
            }
            TimeSeriesStats indexStats = idx.timeSeriesStats();
            if (indexStats == null) {
                return null;
            }
            if (indexStats.startMillis() <= indexStats.endMillis()) {
                timeSeriesStats.add(indexStats);
            }
        }
        final long bytesPerSplit = pragmas.timeSeriesSplitTargetMemory().getBytes();
        final long estimatedGroups = estimatedGroups(timeSeriesStats, aggregate.timeBucket());
        if (canReducePeakMemory(numSplits(estimatedGroups, bytesPerSplit, maxSplits), maxConcurrentBranches) == false) {
            return null;
        }
        // Reuse time bounds from field-caps time-series stats for histogram prefix
        long minTimestamp = timeSeriesStats.stream().mapToLong(TimeSeriesStats::startMillis).min().orElseThrow();
        long maxTimestamp = timeSeriesStats.stream().mapToLong(TimeSeriesStats::endMillis).max().orElseThrow();
        List<QueryBuilder> histogramFilters = new ArrayList<>();
        if (context.requestFilter() != null) {
            histogramFilters.add(context.requestFilter());
        }
        LucenePushdownPredicates predicates = LucenePushdownPredicates.forCanMatch(context.minimumVersion(), context.flags());
        if (histogramFilters(aggregate, context.configuration(), predicates, histogramFilters) == false) {
            return null;
        }
        return new Candidate(
            maxSplits,
            bytesPerSplit,
            maxConcurrentBranches,
            metricFields,
            Queries.combine(FILTER, histogramFilters),
            minTimestamp,
            maxTimestamp,
            bucketMillis(aggregate.timeBucket(), minTimestamp, maxTimestamp),
            aggregate,
            relation
        );
    }

    @Override
    public void apply(LogicalPlan plan, LogicalPostOptimizerContext context, ActionListener<LogicalPlan> listener) {
        Candidate candidate = precheck(plan, context);
        if (candidate == null) {
            listener.onResponse(plan);
            return;
        }
        Map<String, String[]> indices = new HashMap<>();
        Map<String, OriginalIndices> originalIndices = new HashMap<>();
        for (Map.Entry<String, List<String>> cluster : candidate.relation.concreteIndices().entrySet()) {
            indices.put(cluster.getKey(), cluster.getValue().toArray(String[]::new));
            originalIndices.put(
                cluster.getKey(),
                new OriginalIndices(
                    candidate.relation.originalIndices().getOrDefault(cluster.getKey(), List.of()).toArray(String[]::new),
                    SearchRequest.DEFAULT_INDICES_OPTIONS
                )
            );
        }
        TsidPrefixHistogramCollector.collect(
            context.transportService(),
            context.queryTask(),
            indices,
            originalIndices,
            candidate.metricFields,
            candidate.histogramFilter,
            candidate.minTimestamp,
            candidate.maxTimestamp,
            candidate.bucketMillis,
            listener.map(response -> {
                context.queryTask().ensureNotCancelled();
                // TODO: Account for missing shards or clusters
                TsidPrefixHistogram histogram = response.histogram();
                int numSplits = numSplits(histogram.estimatedGroups(candidate.bucketMillis), candidate.bytesPerSplit, candidate.maxSplits);
                if (canReducePeakMemory(numSplits, candidate.maxConcurrentBranches) == false) {
                    return plan;
                }
                List<TsidPrefixRange> ranges = histogram.splits(numSplits);
                if (canReducePeakMemory(ranges.size(), candidate.maxConcurrentBranches) == false) {
                    return plan;
                }
                return forkPlan(plan, candidate.aggregate, ranges);
            })
        );
    }

    /**
     * The coordinator runs up to {@code maxConcurrentBranches} branches at once, so splitting only if more splits than that.
     */
    private static boolean canReducePeakMemory(int numSplits, int maxConcurrentBranches) {
        return numSplits > maxConcurrentBranches;
    }

    static int numSplits(long groups, long memoryPerSplit, int maxSplits) {
        long bytes = groups > Long.MAX_VALUE / ESTIMATED_BYTES_PER_GROUP ? Long.MAX_VALUE : groups * ESTIMATED_BYTES_PER_GROUP;
        return (int) Math.min(maxSplits, Math.ceilDiv(bytes, memoryPerSplit));
    }

    static long estimatedGroups(List<TimeSeriesStats> timeSeriesStats, @Nullable Bucket timeBucket) {
        long groups = 0;
        for (TimeSeriesStats indexStats : timeSeriesStats) {
            long spanMillis = indexStats.endMillis() - indexStats.startMillis() + 1;
            long seriesMillis = (long) Math.ceil(indexStats.seriesMillis());
            if (seriesMillis == 0) {
                continue;
            }
            long estimatedSeries = Math.ceilDiv(seriesMillis, spanMillis);
            long bucketMillis = bucketMillis(timeBucket, indexStats.startMillis(), indexStats.endMillis());
            if (bucketMillis != NO_BUCKET) {
                // add one extra bucket per series because its time range can cross a bucket boundary.
                groups += Math.ceilDiv(seriesMillis, bucketMillis) + estimatedSeries;
            } else {
                groups += estimatedSeries;
            }
        }
        return groups;
    }

    private static long bucketMillis(@Nullable Bucket timeBucket, long minTimestamp, long maxTimestamp) {
        if (timeBucket == null) {
            return NO_BUCKET;
        }
        Rounding.Prepared rounding = timeBucket.getDateRounding(FoldContext.small(), minTimestamp, maxTimestamp);
        long bucketStart = rounding.round(minTimestamp);
        return rounding.nextRoundingValue(bucketStart) - bucketStart;
    }

    private static boolean hasTsidPrefixes(IndexProperties properties) {
        int createdVersion = properties.createdVersion();
        return properties.indexMode() == IndexMode.TIME_SERIES
            && createdVersion != 0
            && PartitionedDocValues.canPartitionByTsidPrefix(IndexVersion.fromId(createdVersion));
    }

    private static boolean requiresTimeSeriesSource(Expression aggregate) {
        return aggregate.anyMatch(e -> e instanceof TimeSeriesAggregateFunction ts && ts.requiredTimeSeriesSource());
    }

    private static List<String> metricFields(TimeSeriesAggregate aggregate) {
        return IgnoreNullMetrics.metrics(aggregate)
            .stream()
            .map(metric -> metric instanceof FieldAttribute field ? field.fieldName().string() : metric.name())
            .toList();
    }

    /**
     * Whether this rule made {@code fork}, rather than the query. Each of its branches reads one range of {@code _tsid}.
     */
    public static boolean isSplit(Fork fork) {
        return fork.children()
            .stream()
            .allMatch(branch -> branch.anyMatch(p -> p instanceof Filter filter && filter.condition() instanceof TsidPrefixInRange));
    }

    static LogicalPlan forkPlan(LogicalPlan plan, TimeSeriesAggregate aggregate, List<TsidPrefixRange> ranges) {
        List<LogicalPlan> branches = new ArrayList<>(ranges.size());
        for (TsidPrefixRange range : ranges) {
            branches.add(
                aggregate.transformUp(
                    EsRelation.class,
                    relation -> new Filter(relation.source(), relation, new TsidPrefixInRange(relation.source(), range))
                )
            );
        }
        return plan.transformUp(TimeSeriesAggregate.class, p -> p == aggregate ? new Fork(p.source(), branches, p.output()) : p);
    }

    /**
     * Adds the {@code WHERE} conditions that are the same for every doc of a series to {@code filters}.
     * Returns false when any of them can't be translated to a Lucene query, so the query isn't split:
     * such a condition can be selective and expensive, and CBE is better than spending a lot of CPU on the histogram.
     * We may support more conditions later.
     */
    static boolean histogramFilters(
        TimeSeriesAggregate aggregate,
        Configuration configuration,
        LucenePushdownPredicates predicates,
        List<QueryBuilder> filters
    ) {
        List<Expression> clauses = new ArrayList<>();
        aggregate.child().forEachDown(Filter.class, filter -> {
            for (Expression clause : Predicates.splitAnd(filter.condition())) {
                // full-text functions are left out: they can be expensive
                if (clause.anyMatch(e -> e instanceof FullTextFunction) == false
                    && clause.references().stream().allMatch(SplitTimeSeriesByTsid::constantPerSeries)) {
                    clauses.add(clause);
                }
            }
        });
        if (clauses.isEmpty()) {
            return true;
        }
        Expression condition = Predicates.combineAnd(clauses);
        if (TranslationAware.translatable(condition, predicates) == TranslationAware.Translatable.NO) {
            return false;
        }
        Query query = TRANSLATOR_HANDLER.asQuery(predicates, condition);
        QueryBuilder queryBuilder = withoutSingleValueChecks(query.toQueryBuilder());
        filters.add(query.containsPlan() ? new PlanStreamWrapperQueryBuilder(configuration, queryBuilder) : queryBuilder);
        return true;
    }

    private static boolean constantPerSeries(Attribute attribute) {
        return switch (attribute) {
            case FieldAttribute field -> field.isDimension() && field.isPotentiallyUnmapped() == false;
            case MetadataAttribute metadata -> metadata.name().equals(MetadataAttribute.TSID_FIELD)
                || metadata.name().equals(MetadataAttribute.INDEX);
            default -> false;
        };
    }

    private static QueryBuilder withoutSingleValueChecks(QueryBuilder query) {
        if (query instanceof SingleValueQuery.AbstractBuilder singleValue) {
            return withoutSingleValueChecks(singleValue.next());
        }
        if (query instanceof BoolQueryBuilder bool) {
            BoolQueryBuilder rewritten = new BoolQueryBuilder();
            bool.must().forEach(clause -> rewritten.must(withoutSingleValueChecks(clause)));
            bool.filter().forEach(clause -> rewritten.filter(withoutSingleValueChecks(clause)));
            bool.should().forEach(clause -> rewritten.should(withoutSingleValueChecks(clause)));
            bool.mustNot().stream().filter(clause -> hasSingleValueCheck(clause) == false).forEach(rewritten::mustNot);
            return rewritten.minimumShouldMatch(bool.minimumShouldMatch());
        }
        return query;
    }

    private static boolean hasSingleValueCheck(QueryBuilder query) {
        if (query instanceof SingleValueQuery.AbstractBuilder) {
            return true;
        }
        if (query instanceof BoolQueryBuilder bool) {
            return Stream.of(bool.must(), bool.filter(), bool.should(), bool.mustNot())
                .flatMap(List::stream)
                .anyMatch(SplitTimeSeriesByTsid::hasSingleValueCheck);
        }
        return false;
    }
}
