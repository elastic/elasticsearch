/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.common.Rounding;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.AnalyzerRules;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.function.Function;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.SurrogateExpression;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Avg;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DimensionValues;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FilteredExpression;
import org.elasticsearch.xpack.esql.expression.function.aggregate.LastOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PackDimsAgg;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SummationMode;
import org.elasticsearch.xpack.esql.expression.function.aggregate.TimeSeriesAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.expression.function.grouping.TBucket;
import org.elasticsearch.xpack.esql.expression.function.grouping.TStep;
import org.elasticsearch.xpack.esql.expression.function.scalar.date.DateTrunc;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BinaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.PackDims;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.UnpackDims;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Time-series aggregation is special because it must be computed per time series, regardless of the grouping keys.
 * The keys must be `_tsid` or a pair of `_tsid` and `time_bucket`. To support user-defined grouping keys,
 * we first execute the rate aggregation using the time-series keys, then perform another aggregation with
 * the resulting rate using the user-specific keys.
 * <p>
 * This class translates the aggregates in the time-series aggregations to standard aggregates.
 * This approach helps avoid introducing new plans and operators for time-series aggregations specially.
 * <p>
 * Examples:
 * <pre>
 * TS k8s | STATS max(rate(request))
 *
 * becomes
 *
 * TS k8s
 * | STATS rate_$1 = rate(request) BY _tsid
 * | STATS max(rate_$1)
 *
 * TS k8s | STATS max(rate(request)) BY host
 *
 * becomes
 *
 * TS k8s
 * | STATS rate_$1=rate(request), DIMENSION_VALUES(host) BY _tsid
 * | STATS max(rate_$1) BY host=`DIMENSION_VALUES(host)`
 *
 * TS k8s | STATS avg(rate(request)) BY host
 *
 * becomes
 *
 * TS k8s
 * | STATS rate_$1=rate(request), DIMENSION_VALUES(host) BY _tsid
 * | STATS sum(rate_$1), count(rate_$1) BY host=`DIMENSION_VALUES(host)`
 * | EVAL `avg(rate(request))` = `sum(rate_$1)` / `count(rate_$1)`
 * | KEEP `avg(rate(request))`, host
 *
 * TS k8s | STATS avg(rate(request)) BY host, bucket(@timestamp, 1minute)
 *
 * becomes
 *
 * TS k8s
 * | EVAL  `bucket(@timestamp, 1minute)`=datetrunc(@timestamp, 1minute)
 * | STATS rate_$1=rate(request), DIMENSION_VALUES(host) BY _tsid,`bucket(@timestamp, 1minute)`
 * | STATS sum=sum(rate_$1), count(rate_$1) BY host=`DIMENSION_VALUES(host)`, `bucket(@timestamp, 1minute)`
 * | EVAL `avg(rate(request))` = `sum(rate_$1)` / `count(rate_$1)`
 * | KEEP `avg(rate(request))`, host, `bucket(@timestamp, 1minute)`
 * </pre>
 *
 * Non time-series aggregates will be rewritten with last_over_time used in the first pass aggregation.
 * Here, we don't have the staleness interval, but allow any value within the bucket (_tsid and optionally time-bucket).
 *
 * <pre>
 * TS k8s | STATS max(rate(request)), max(memory_used) becomes:
 *
 * TS k8s
 * | STATS rate_$1=rate(request), $last_m1=last_over_time(memory_used) BY _tsid
 * | STATS max(rate_$1), `max(memory_used)` = max($last_m1)
 *
 * TS k8s | STATS max(rate(request)) avg(memory_used) BY host
 *
 * becomes
 *
 * TS k8s
 * | STATS rate_$1=rate(request), $p1=last_over_time(memory_used), VALUES(host) BY _tsid
 * | STATS max(rate_$1), $sum=sum($p1), $count=count($p1) BY host=`VALUES(host)`
 * | EVAL `avg(memory_used)` = $sum / $count
 * | KEEP `max(rate(request))`, `avg(memory_used)`, host
 *
 * TS k8s | STATS min(memory_used) sum(rate(request)) BY pod, bucket(@timestamp, 5m)
 *
 * becomes
 *
 * TS k8s
 * | EVAL `bucket(@timestamp, 5m)` = datetrunc(@timestamp, '5m')
 * | STATS rate_$1=rate(request), $p1=last_over_time(memory_used)), VALUES(pod) BY _tsid, `bucket(@timestamp, 5m)`
 * | STATS sum(rate_$1), `min(memory_used)` = min($p1) BY pod=`VALUES(pod)`, `bucket(@timestamp, 5m)`
 * | KEEP `min(memory_used)`, `sum(rate_$1)`, pod, `bucket(@timestamp, 5m)`
 *
 * {agg}_over_time time-series aggregation will be rewritten in the similar way
 *
 * TS k8s | STATS sum(max_over_time(memory_usage)) BY host, bucket(@timestamp, 1minute)
 *
 * becomes
 *
 * FROM k8s
 * | STATS max_over_time_$1 = max(memory_usage), host_values=VALUES(host) BY _tsid, time_bucket=bucket(@timestamp, 1minute)
 * | STATS sum(max_over_time_$1) BY host_values, time_bucket
 *
 *
 * TS k8s | STATS sum(avg_over_time(memory_usage)) BY host, bucket(@timestamp, 1minute)
 *
 * becomes
 *
 * FROM k8s
 * | STATS avg_over_time_$1 = avg(memory_usage), host_values=VALUES(host) BY _tsid, time_bucket=bucket(@timestamp, 1minute)
 * | STATS sum(avg_over_time_$1) BY host_values, time_bucket
 *
 * TS k8s | STATS max(rate(post_requests) + rate(get_requests)) BY host, bucket(@timestamp, 1minute)
 *
 * becomes
 *
 * FROM k8s
 * | STATS rate_$1=rate(post_requests), rate_$2=rate(post_requests) BY _tsid, time_bucket=bucket(@timestamp, 1minute)
 * | STATS max(rate_$1 + rate_$2) BY host_values, time_bucket
 * </pre>
 *
 * A {@code STATS} without aggregate functions that groups only by {@code _tsid} needs no per-time-series pass:
 *
 * <pre>
 * TS k8s METADATA _tsid | STATS BY _tsid
 *
 * becomes
 *
 * FROM k8s METADATA _tsid | STATS BY _tsid
 * </pre>
 */
public final class TranslateTimeSeriesAggregate extends AnalyzerRules.ParameterizedAnalyzerRule<TimeSeriesAggregate, AnalyzerContext> {

    @Override
    protected boolean skipResolved() {
        return false;
    }

    @Override
    protected LogicalPlan rule(TimeSeriesAggregate inputAggregate, AnalyzerContext context) {
        LogicalPlan translated = translate(inputAggregate, context);
        if (translated == inputAggregate) {
            return translated;
        }
        return usePackDimsAgg(translated, context);
    }

    LogicalPlan translate(TimeSeriesAggregate inputAggregate, AnalyzerContext context) {
        if (inputAggregate.resolved() == false) {
            return inputAggregate;
        }
        TimeSeriesAggregate aggregate = replaceSurrogateTimeseriesAggs(inputAggregate);
        Holder<Attribute> tsid = new Holder<>();
        // Only look at the time-series source feeding this aggregate. Do not cross into nested sub-plans
        // (the right-hand side of a join, e.g. an IN-subquery rewritten to a SemiJoin), which carry their
        // own time-series source and have their own _tsid - see findTimeSeriesSourceTsid.
        findTimeSeriesSourceTsid(aggregate, tsid);
        if (tsid.get() == null) {
            tsid.set(new MetadataAttribute(aggregate.source(), MetadataAttribute.TSID_FIELD, DataType.TSID_DATA_TYPE, false));
        } else if (onlyGroupsByTsid(aggregate, tsid.get())) {
            return new Aggregate(
                aggregate.source(),
                TranslateTimeSeriesUtils.transformTimeSeriesSource(aggregate.child(), r -> r.withIndexMode(IndexMode.STANDARD)),
                aggregate.groupings(),
                aggregate.aggregates()
            );
        }
        Map<AggregateFunction, Alias> timeSeriesAggs = new HashMap<>();
        List<NamedExpression> firstPassAggs = new ArrayList<>();
        List<NamedExpression> secondPassAggs = new ArrayList<>();
        Holder<Boolean> requiredTimeSeriesSource = new Holder<>(Boolean.FALSE);
        TemporaryNameGenerator internalNames = new TemporaryNameGenerator.Monotonic();
        for (NamedExpression agg : aggregate.aggregates()) {
            if (agg instanceof Alias alias && alias.child() instanceof Function function) {
                // due to InsertDefaultInnerTimeSeriesAggregate, we'll always have a TimeSeriesAggregateFunction here
                Expression outerAgg = function.transformDown(AggregateFunction.class, af -> {
                    if (af instanceof TimeSeriesAggregateFunction tsAgg) {
                        if (tsAgg.requiredTimeSeriesSource()) {
                            requiredTimeSeriesSource.set(Boolean.TRUE);
                        }
                        AggregateFunction firstStageFn = tsAgg.perTimeSeriesAggregation();
                        Alias newAgg = timeSeriesAggs.computeIfAbsent(firstStageFn, k -> {
                            Alias firstStageAlias = new Alias(tsAgg.source(), internalNames.next(tsAgg.functionName()), firstStageFn);
                            firstPassAggs.add(firstStageAlias);
                            return firstStageAlias;
                        });
                        return newAgg.toAttribute();
                    }
                    return withLossySummation(withoutInlineFilter(af));
                });
                secondPassAggs.add(new Alias(alias.source(), alias.name(), outerAgg, agg.id()));
            } else if (agg instanceof Alias alias && alias.child() instanceof Literal) {
                secondPassAggs.add(agg);
            }
        }
        // time-series aggregates must be grouped by _tsid (and time-bucket) first and re-group by users key
        List<Expression> firstPassGroupings = new ArrayList<>();
        firstPassGroupings.add(tsid.get());
        List<Attribute> packDimensions = new ArrayList<>();
        Map<NameId, Attribute> unpackDimensions = new LinkedHashMap<>();
        List<Expression> secondPassGroupings = new ArrayList<>();
        Holder<NamedExpression> timeBucketRef = new Holder<>();
        Holder<Bucket> timeBucketSpecRef = new Holder<>();
        Consumer<NamedExpression> extractTimeBucket = e -> {
            for (Expression child : e.children()) {
                if (child instanceof Bucket bucket && aggregate.timestamp().semanticEquals(bucket.field())) {
                    if (timeBucketRef.get() != null) {
                        throw new IllegalArgumentException("expected at most one time bucket");
                    }
                    timeBucketRef.set(e);
                    timeBucketSpecRef.set(bucket);
                } else if (child instanceof TBucket tbucket && aggregate.timestamp().semanticEquals(tbucket.timestamp())) {
                    if (timeBucketRef.get() != null) {
                        throw new IllegalArgumentException("expected at most one time tbucket");
                    }
                    Bucket bucket = (Bucket) tbucket.surrogate();
                    timeBucketRef.set(new Alias(e.source(), bucket.functionName(), bucket, e.id()));
                    timeBucketSpecRef.set(bucket);
                } else if (child instanceof TStep tstep && aggregate.timestamp().semanticEquals(tstep.timestamp())) {
                    if (timeBucketRef.get() != null) {
                        throw new IllegalArgumentException("expected at most one time tstep");
                    }
                    Bucket bucket = (Bucket) tstep.surrogate();
                    timeBucketRef.set(new Alias(e.source(), e.name(), bucket, e.id()));
                    timeBucketSpecRef.set(bucket);
                } else if (child instanceof DateTrunc dateTrunc && aggregate.timestamp().semanticEquals(dateTrunc.field())) {
                    if (timeBucketRef.get() != null) {
                        throw new IllegalArgumentException("expected at most one time bucket");
                    }
                    Bucket bucket = dateTrunc.timeBucketSpecRef();
                    timeBucketRef.set(new Alias(e.source(), bucket.functionName(), bucket, e.id()));
                    timeBucketSpecRef.set(bucket);
                }
            }
        };
        // extract time-bucket from nested expressions like evals, but only for expressions
        // actually referenced as grouping keys - avoids false positives when an EVAL defines
        // a date_trunc(@timestamp) that is later overridden by a non-grouping STATS aggregate
        Set<NameId> groupingIds = new HashSet<>();
        for (Expression g : aggregate.groupings()) {
            if (g instanceof NamedExpression ne) {
                groupingIds.add(ne.id());
            }
        }
        aggregate.child().forEachExpressionUp(NamedExpression.class, e -> {
            if (groupingIds.contains(e.id())) {
                extractTimeBucket.accept(e);
            }
        });
        // extract time-bucket directly from groupings
        aggregate.groupings()
            .stream()
            .filter(NamedExpression.class::isInstance)
            .map(NamedExpression.class::cast)
            .forEach(extractTimeBucket);
        NamedExpression timeBucket = timeBucketRef.get();
        for (int i = 0; i < aggregate.groupings().size(); i++) {
            var group = aggregate.groupings().get(i);
            if (group instanceof Attribute || group instanceof Alias) {
                NamedExpression g = (NamedExpression) group;
                if (timeBucket != null && g.id().equals(timeBucket.id())) {
                    var firstPassBucket = g instanceof Attribute ? timeBucket.toAttribute() : timeBucket;
                    // use different name for bucket in the first pass if conflict
                    if (firstPassBucket instanceof Alias alias
                        && aggregate.child().output().stream().anyMatch(a -> a.name().equals(alias.name()))) {
                        firstPassBucket = new Alias(
                            timeBucket.source(),
                            Attribute.rawTemporaryName(timeBucket.name(), "time_bucket"),
                            Alias.unwrap(firstPassBucket),
                            firstPassBucket.id()
                        );
                    }
                    firstPassGroupings.add(firstPassBucket);
                    secondPassGroupings.add(new Alias(group.source(), g.name(), firstPassBucket.toAttribute(), g.id()));
                } else if (Alias.unwrap(g).semanticEquals(tsid.get())) {
                    // The first pass already groups by _tsid, so regroup on it directly instead of wrapping it in VALUES
                    secondPassGroupings.add(new Alias(group.source(), g.name(), tsid.get(), g.id()));
                } else {
                    var unwrapped = Alias.unwrap(g);
                    if (unwrapped instanceof Attribute a) {
                        addAttribute(g, a, firstPassAggs, secondPassGroupings, context, packDimensions, unpackDimensions);
                    } else {
                        assert g instanceof Alias : "g must be an Alias at this point";
                        if (unwrapped instanceof Bucket bucket && bucket.field().dataType().isHistogram()) {
                            Bucket secondPassBucket = histogramBucketForSecondPass(bucket, firstPassAggs);
                            secondPassGroupings.add(new Alias(g.source(), g.name(), secondPassBucket, g.id()));
                        } else if (unwrapped instanceof Bucket && timeBucket == null) {
                            throw new IllegalArgumentException(
                                "Time-series aggregations require direct use of @timestamp which was not found. "
                                    + "If @timestamp was renamed in EVAL, use the original @timestamp field instead."
                            );
                        } else {
                            var valuesAgg = new Alias(g.source(), g.name(), new Values(g.source(), unwrapped));
                            firstPassAggs.add(valuesAgg);
                            secondPassGroupings.add(new Alias(g.source(), g.name(), valuesAgg.toAttribute(), g.id()));
                        }
                    }
                }
            } else {
                throw new EsqlIllegalArgumentException("expected named expression for grouping; got " + group);
            }
        }
        // Inject _tsid (and adjust the index mode) only into the time-series source of this aggregate, again
        // without descending into nested sub-plans on the right-hand side of a join - see addTsidToTimeSeriesSource.
        Bucket userBucket = timeBucketSpecRef.get();
        if (userBucket == null) {
            userBucket = (Bucket) Alias.unwrap(timeBucket);
        }
        LogicalPlan newChild = addTsidToTimeSeriesSource(
            aggregate.child(),
            tsid.get(),
            requiredTimeSeriesSource.get() || mayOnlyNeedNewestDocPerTsid(firstPassGroupings, firstPassAggs, userBucket)
        );
        final var firstPhase = new TimeSeriesAggregate(
            aggregate.source(),
            newChild,
            firstPassGroupings,
            mergeExpressions(firstPassAggs, firstPassGroupings),
            userBucket,
            aggregate.timestamp(),
            aggregate.origin(),
            false
        );
        checkWindow(firstPhase);
        if (packDimensions.isEmpty()) {
            return new Aggregate(
                firstPhase.source(),
                firstPhase,
                secondPassGroupings,
                mergeExpressions(secondPassAggs, secondPassGroupings)
            );
        } else {
            PackDims packDims = new PackDims(
                aggregate.source(),
                firstPhase,
                packDimensions,
                PackDims.newPackedAttribute(aggregate.source())
            );
            Alias packedGrouping = PackDims.newPackedGrouping(aggregate.source(), packDims.packed());
            secondPassGroupings.add(packedGrouping);

            // Drop second-pass aggs whose names collide with user groupings before building Aggregate/Project.
            // PackDims would otherwise emit Project[[alias, grouping]]; optimizer RemoveStatsOverride cannot fix that.
            shadowAggsOverriddenByGroupings(aggregate, context, secondPassAggs);

            var secondPhase = new Aggregate(
                aggregate.source(),
                packDims,
                secondPassGroupings,
                mergeExpressions(secondPassAggs, secondPassGroupings)
            );
            UnpackDims unpackDims = new UnpackDims(
                aggregate.source(),
                secondPhase,
                packedGrouping.toAttribute(),
                List.copyOf(unpackDimensions.values())
            );
            List<NamedExpression> projects = new ArrayList<>();
            for (NamedExpression agg : secondPassAggs) {
                projects.add(Expressions.attribute(agg));
            }
            int groupPos = 0;
            for (Expression group : aggregate.groupings()) {
                NamedExpression g = (NamedExpression) group;
                if (Alias.unwrap(g) instanceof Attribute a && unpackDimensions.get(a.id()) instanceof Attribute unpacked) {
                    projects.add(unpacked.id().equals(g.id()) ? unpacked : new Alias(g.source(), g.name(), unpacked, g.id()));
                } else {
                    projects.add(Expressions.attribute(secondPassGroupings.get(groupPos++)));
                }
            }
            return new Project(newChild.source(), unpackDims, projects);
        }
    }

    /**
     * Whether the first pass may only need the newest document of each time series, or of each time bucket of each series: it groups
     * by {@code _tsid} alone, or by {@code _tsid} and the time bucket, and computes nothing but {@code LAST_OVER_TIME} and per-series
     * constants, and its time buckets round down. Such a pass keeps the time-series source, because only that source can skip to the newest document of each series
     * or bucket. {@code NewestDocPerTsid} makes the final decision on the data node, once the filters are pushed down; if it
     * declines, the time-series source reads every document.
     */
    private static boolean mayOnlyNeedNewestDocPerTsid(
        List<Expression> firstPassGroupings,
        List<NamedExpression> firstPassAggs,
        @Nullable Bucket timeBucket
    ) {
        // The first pass groups by _tsid, and then by the time bucket if there is one
        if (firstPassGroupings.size() != (timeBucket == null ? 1 : 2)) {
            return false;
        }
        // The source tells the buckets of a series apart only if they round down, which TSTEP's buckets don't
        if (timeBucket != null && timeBucket.roundingConfiguration() != Rounding.RoundingConvention.DOWN) {
            return false;
        }
        boolean lastOverTime = false;
        for (NamedExpression agg : firstPassAggs) {
            if (agg instanceof Alias alias
                && alias.child() instanceof AggregateFunction af
                && af.hasFilter() == false
                && af.hasWindow() == false) {
                if (af instanceof LastOverTime lot && lot.field() instanceof FieldAttribute) {
                    lastOverTime = true;
                    continue;
                }
                if (Expressions.references(af.fields()).stream().allMatch(Attribute::isDimension)) {
                    // Dimensions are the same in every document of a series
                    continue;
                }
            }
            return false;
        }
        return lastOverTime;
    }

    /**
     * A {@code STATS} without aggregate functions that groups only by the source's {@code _tsid} already yields one row per time series.
     * Splitting it into a per-time-series pass and a regrouping pass adds nothing, so it runs as a single regular aggregation, as if the
     * query started with {@code FROM}. Any other grouping key keeps the two passes: for example, a non-dimension field that is null on
     * some documents of a series is wrapped in {@code VALUES} in the first pass, which drops those nulls.
     */
    private static boolean onlyGroupsByTsid(TimeSeriesAggregate aggregate, Attribute tsid) {
        if (aggregate.groupings().isEmpty()) {
            return false;
        }
        for (Expression grouping : aggregate.groupings()) {
            if (Alias.unwrap(grouping).semanticEquals(tsid) == false) {
                return false;
            }
        }
        for (NamedExpression agg : aggregate.aggregates()) {
            if (agg.anyMatch(AggregateFunction.class::isInstance)) {
                return false;
            }
        }
        return true;
    }

    /**
     * An inline filter is pushed onto every aggregate function of the expression it applies to, including those nested in
     * expressions such as {@code max(...) - min(...)}. It can only be evaluated per time-series, because the fields it references
     * are not available after the first pass. So drop it from the second-pass aggregate once the nested time-series aggregates
     * carry it.
     */
    private static AggregateFunction withoutInlineFilter(AggregateFunction secondPassAgg) {
        if (secondPassAgg.hasFilter() == false) {
            return secondPassAgg;
        }
        secondPassAgg.forEachDown(TimeSeriesAggregateFunction.class, tsAgg -> {
            if (tsAgg.hasFilter() == false) {
                throw new IllegalStateException("inline filter isn't propagated to time-series aggregation");
            }
        });
        return secondPassAgg.withFilter(Literal.TRUE);
    }

    /**
     * Use lossy summation for time-series aggregations
     */
    private static AggregateFunction withLossySummation(AggregateFunction secondPassAgg) {
        return switch (secondPassAgg) {
            case Sum sum when sum.field().dataType() == DataType.DOUBLE -> new Sum(
                sum.source(),
                sum.field(),
                sum.filter(),
                sum.window(),
                SummationMode.LOSSY_LITERAL,
                sum.longOverflowMode()
            );
            case Avg avg when avg.field().dataType() == DataType.DOUBLE -> new Avg(
                avg.source(),
                avg.field(),
                avg.filter(),
                avg.window(),
                SummationMode.LOSSY_LITERAL,
                avg.allowNonFinite()
            );
            default -> secondPassAgg;
        };
    }

    private static Bucket histogramBucketForSecondPass(Bucket bucket, List<NamedExpression> firstPassAggs) {
        Alias bucketInput = null;
        AggregateFunction bucketInputAggregation = null;
        for (NamedExpression candidate : firstPassAggs) {
            if (candidate instanceof Alias alias
                && Alias.unwrap(alias) instanceof TimeSeriesAggregateFunction aggregation
                && aggregation.field().semanticEquals(bucket.field())) {
                if (bucketInputAggregation != null && bucketInputAggregation.semanticEquals(aggregation) == false) {
                    throw new EsqlIllegalArgumentException(
                        "all uses of histogram field [{}] must have the same per-series aggregation",
                        bucket.field().sourceText()
                    );
                }
                bucketInput = alias;
                bucketInputAggregation = aggregation;
            }
        }
        if (bucketInput == null) {
            throw new EsqlIllegalArgumentException(
                "histogram field [{}] used in BUCKET must also be aggregated in the same STATS command",
                bucket.field().sourceText()
            );
        }
        List<Expression> children = new ArrayList<>(bucket.children());
        children.set(0, bucketInput.toAttribute());
        return (Bucket) bucket.replaceChildren(children);
    }

    private static void shadowAggsOverriddenByGroupings(
        TimeSeriesAggregate inputAggregate,
        AnalyzerContext context,
        List<NamedExpression> secondPassAggs
    ) {
        var aggsThenGroupings = new ArrayList<NamedExpression>(secondPassAggs.size() + inputAggregate.groupings().size());
        aggsThenGroupings.addAll(secondPassAggs);
        for (var g : inputAggregate.groupings()) {
            aggsThenGroupings.add(Expressions.attribute(g));
        }

        List<NamedExpression> unique = RemoveStatsOverride.keepLastNamedExpression(
            aggsThenGroupings,
            context.deferredHeaderWarnings()::add
        );

        Set<NameId> originalAggIds = secondPassAggs.stream().map(NamedExpression::id).collect(Collectors.toUnmodifiableSet());

        secondPassAggs.clear();
        secondPassAggs.addAll(unique.stream().filter(e -> originalAggIds.contains(e.id())).toList());
    }

    private TimeSeriesAggregate replaceSurrogateTimeseriesAggs(TimeSeriesAggregate aggregate) {
        return (TimeSeriesAggregate) aggregate.transformExpressionsOnly(TimeSeriesAggregateFunction.class, aggFunc -> {
            if (aggFunc instanceof SurrogateExpression) {
                Expression replacement = ((SurrogateExpression) aggFunc).surrogate();
                if (replacement != null) {
                    return replacement;
                }
            }
            return aggFunc;
        }).transformExpressionsUp(FilteredExpression.class, FilteredExpression::surrogate);
    }

    private void addAttribute(
        NamedExpression group,
        Attribute attribute,
        List<NamedExpression> firstPassAggs,
        List<Expression> secondPassGroupings,
        AnalyzerContext context,
        List<Attribute> packDimensions,
        Map<NameId, Attribute> unpackDimensions
    ) {
        if (attribute.isDimension() && unpackDimensions.containsKey(attribute.id())) {
            return;
        }
        var valuesAgg = new Alias(group.source(), group.name(), valuesAggregate(context, attribute));
        firstPassAggs.add(valuesAgg);
        if (attribute.isDimension()) {
            packDimensions.add(valuesAgg.toAttribute());
            unpackDimensions.put(
                attribute.id(),
                new ReferenceAttribute(group.source(), null, group.name(), attribute.dataType(), Nullability.TRUE, group.id(), false)
            );
        } else {
            // VALUES turns TEXT into KEYWORD. Keep the original type on the grouping so that the output type does not drift
            // from what parent plans (e.g. a Project created by DROP/KEEP) resolved against before this translation.
            Attribute values = valuesAgg.toAttribute();
            if (values.dataType() != attribute.dataType() && values.dataType() == attribute.dataType().noText()) {
                values = values.withDataType(attribute.dataType());
            }
            secondPassGroupings.add(new Alias(group.source(), group.name(), values, group.id()));
        }
    }

    private static List<? extends NamedExpression> mergeExpressions(
        List<? extends NamedExpression> aggregates,
        List<Expression> groupings
    ) {
        List<NamedExpression> merged = new ArrayList<>(aggregates.size() + groupings.size());
        merged.addAll(aggregates);
        groupings.forEach(g -> merged.add(Expressions.attribute(g)));
        return merged;
    }

    private AggregateFunction valuesAggregate(AnalyzerContext context, Attribute group) {
        if (group.isDimension() && context.minimumVersion().supports(DimensionValues.DIMENSION_VALUES_VERSION)) {
            return new DimensionValues(group.source(), group);
        } else {
            return new Values(group.source(), group);
        }
    }

    private void checkWindow(TimeSeriesAggregate agg) {
        boolean hasWindow = false;
        for (NamedExpression aggregate : agg.aggregates()) {
            if (Alias.unwrap(aggregate) instanceof AggregateFunction af && af.hasWindow()) {
                hasWindow = true;
                break;
            }
        }
        if (hasWindow == false) {
            return;
        }
        final long bucketInMillis = getTimeBucketInMillis(agg.timeBucket());
        if (bucketInMillis <= 0) {
            throw new IllegalArgumentException(
                "Using a window in aggregation [" + agg.sourceText() + "] requires a time bucket in groupings"
            );
        }
    }

    private long getTimeBucketInMillis(final Bucket bucket) {
        if (bucket == null) {
            return -1L;
        }
        if (bucket.buckets().foldable() && bucket.buckets().fold(FoldContext.small()) instanceof Duration d) {
            return d.toMillis();
        }
        Rounding.Prepared prepared = bucket.getDateRoundingOrNull(FoldContext.small());
        if (prepared != null) {
            // Use epoch 0 as a stable reference. This is exact for fixed-duration intervals
            // (minutes, hours) such as those produced by TBUCKET with a numeric target count.
            // Calendar-based roundings (months, years) have variable-length buckets, so this
            // would only be an approximation — but TBUCKET target-count never resolves to such
            // roundings, so epoch 0 is a safe anchor here.
            long ref = prepared.round(0L);
            return prepared.nextRoundingValue(ref) - ref;
        }
        return -1L;
    }

    /**
     * Finds the {@code _tsid} attribute of the time-series source feeding this aggregate, walking only the main input path. The right-hand
     * side of a {@code BinaryPlan} (a lookup index, or an {@code IN}-subquery rewritten to a {@code SemiJoin}) is skipped: those subtrees
     * are separate time-series sources with their own {@code _tsid} that this aggregate must not adopt. Crossing that boundary previously
     * caused the outer aggregate to inject its {@code _tsid} into a nested subquery relation that already had one, producing a relation
     * with two {@code _tsid} attributes.
     */
    private static void findTimeSeriesSourceTsid(LogicalPlan plan, Holder<Attribute> tsid) {
        if (plan instanceof EsRelation relation) {
            for (Attribute attr : relation.output()) {
                if (attr.name().equals(MetadataAttribute.TSID_FIELD)) {
                    tsid.set(attr);
                }
            }
            return;
        }
        if (plan instanceof BinaryPlan binary) {
            findTimeSeriesSourceTsid(binary.left(), tsid);
            return;
        }
        for (LogicalPlan child : plan.children()) {
            findTimeSeriesSourceTsid(child, tsid);
        }
    }

    /**
     * Injects {@code tsid} into the time-series source relation(s) of this aggregate and adjusts their index mode, mirroring the traversal
     * scope of {@code findTimeSeriesSourceTsid}: it never descends into the right-hand side of a {@code BinaryPlan}, so nested subqueries
     * keep their own {@code _tsid} untouched.
     */
    private static LogicalPlan addTsidToTimeSeriesSource(LogicalPlan plan, Attribute tsid, boolean requiredTimeSeriesSource) {
        return TranslateTimeSeriesUtils.transformTimeSeriesSource(plan, relation -> {
            IndexMode indexMode = requiredTimeSeriesSource ? relation.indexMode() : IndexMode.STANDARD;
            if (relation.output().contains(tsid) == false) {
                return relation.withIndexMode(indexMode).withAttributes(CollectionUtils.combine(relation.output(), tsid));
            }
            return relation.withIndexMode(indexMode);
        });
    }

    static LogicalPlan usePackDimsAgg(LogicalPlan plan, AnalyzerContext context) {
        if (context.minimumVersion().supports(PackDimsAgg.PACK_DIMS_AGG_VERSION) == false) {
            return plan;
        }
        return plan.transformDown(PackDims.class, packDims -> {
            if (packDims.child() instanceof TimeSeriesAggregate aggs) {
                List<NamedExpression> newAggregates = new ArrayList<>();
                List<Attribute> dims = new ArrayList<>();
                for (NamedExpression agg : aggs.aggregates()) {
                    if (agg instanceof Alias alias && alias.child() instanceof AggregateFunction fn) {
                        if (fn instanceof DimensionValues dv) {
                            dims.add((Attribute) dv.field());
                        } else {
                            newAggregates.add(agg);
                        }
                    }
                }
                Attribute packed = packDims.packed();
                newAggregates.add(new Alias(packDims.source(), packed.name(), PackDimsAgg.create(aggs.source(), dims), packed.id()));
                return aggs.with(aggs.child(), aggs.groupings(), mergeExpressions(newAggregates, aggs.groupings()));
            }
            return packDims;
        });
    }
}
