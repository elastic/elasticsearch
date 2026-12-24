/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.common.Rounding;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.AnalyzerRules;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.SurrogateExpression;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Avg;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DimensionValues;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FilteredExpression;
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
import org.elasticsearch.xpack.esql.plan.logical.Eval;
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
 * Dimensions are packed into a single grouping key for the second pass, and only exist again once they are unpacked. An expression
 * that reads one next to an aggregate function is evaluated after that:
 *
 * <pre>
 * TS k8s | STATS m = max(rate(request)) + length(host) BY host
 *
 * becomes
 *
 * TS k8s
 * | STATS rate_$1=rate(request), packed=PACK_DIMS(host) BY _tsid
 * | STATS max_$1=max(rate_$1) BY packed
 * | UNPACK_DIMS packed INTO host
 * | EVAL m = max_$1 + length(host)
 * | KEEP m, host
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
        TimeSeriesAggregate unshadowed = replaceSurrogateTimeseriesAggs(inputAggregate);
        TimeSeriesAggregate aggregate = removeShadowedExpressions(unshadowed, context);
        Holder<Attribute> tsid = new Holder<>();
        // Only look at the time-series source feeding this aggregate. Do not cross into nested sub-plans
        // (the right-hand side of a join, e.g. an IN-subquery rewritten to a SemiJoin), which carry their
        // own time-series source and have their own _tsid - see findTimeSeriesSourceTsid.
        findTimeSeriesSourceTsid(aggregate, tsid);
        if (tsid.get() == null) {
            tsid.set(new MetadataAttribute(aggregate.source(), MetadataAttribute.TSID_FIELD, DataType.TSID_DATA_TYPE, false));
        }
        Map<AggregateFunction, Alias> timeSeriesAggs = new HashMap<>();
        List<NamedExpression> firstPassAggs = new ArrayList<>();
        List<NamedExpression> secondPassAggs = new ArrayList<>();
        Holder<Boolean> requiredTimeSeriesSource = new Holder<>(Boolean.FALSE);
        TemporaryNameGenerator internalNames = new TemporaryNameGenerator.Monotonic();
        for (NamedExpression agg : aggregate.aggregates()) {
            if (agg instanceof Alias alias) {
                // due to InsertDefaultInnerTimeSeriesAggregate, every input column is read by a TimeSeriesAggregateFunction here.
                // What is left outside of them are literals and references to groupings.
                Expression outerAgg = alias.child().transformDown(AggregateFunction.class, af -> {
                    if (af instanceof TimeSeriesAggregateFunction tsAgg) {
                        return addToFirstPass(tsAgg, timeSeriesAggs, firstPassAggs, internalNames, requiredTimeSeriesSource);
                    }
                    return withLossySummation(withoutInlineFilter(af));
                });
                secondPassAggs.add(new Alias(alias.source(), alias.name(), outerAgg, agg.id()));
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
                } else {
                    var unwrapped = Alias.unwrap(g);
                    if (unwrapped instanceof Attribute a) {
                        addAttribute(g, a, firstPassAggs, secondPassGroupings, context, packDimensions, unpackDimensions);
                    } else {
                        assert g instanceof Alias : "g must be an Alias at this point";
                        if (unwrapped instanceof Bucket bucket && bucket.field().dataType().isHistogram()) {
                            // Search the aggregates before shadowing: the only one over the histogram may have a shadowed output,
                            // and the grouping still needs its per-series aggregation.
                            TimeSeriesAggregateFunction histogramAgg = histogramAggregation(bucket, unshadowed.aggregates());
                            Attribute bucketInput = addToFirstPass(
                                histogramAgg,
                                timeSeriesAggs,
                                firstPassAggs,
                                internalNames,
                                requiredTimeSeriesSource
                            );
                            Bucket secondPassBucket = histogramBucketForSecondPass(bucket, bucketInput);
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
        LogicalPlan newChild = addTsidToTimeSeriesSource(aggregate.child(), tsid.get(), requiredTimeSeriesSource.get());
        Bucket userBucket = timeBucketSpecRef.get();
        if (userBucket == null) {
            userBucket = (Bucket) Alias.unwrap(timeBucket);
        }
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

            Map<NameId, Attribute> unpackedGroupings = new HashMap<>();
            for (Expression group : aggregate.groupings()) {
                if (Alias.unwrap(group) instanceof Attribute a && unpackDimensions.get(a.id()) instanceof Attribute unpacked) {
                    unpackedGroupings.put(((NamedExpression) group).id(), unpacked);
                }
            }
            List<NamedExpression> aggsBeforeUnpack = new ArrayList<>();
            List<Alias> evalsAfterUnpack = new ArrayList<>();
            for (NamedExpression agg : secondPassAggs) {
                splitAtUnpack((Alias) agg, unpackedGroupings, internalNames, aggsBeforeUnpack, evalsAfterUnpack);
            }

            var secondPhase = new Aggregate(
                aggregate.source(),
                packDims,
                secondPassGroupings,
                mergeExpressions(aggsBeforeUnpack, secondPassGroupings)
            );
            LogicalPlan unpacked = new UnpackDims(
                aggregate.source(),
                secondPhase,
                packedGrouping.toAttribute(),
                List.copyOf(unpackDimensions.values())
            );
            if (evalsAfterUnpack.isEmpty() == false) {
                unpacked = new Eval(aggregate.source(), unpacked, evalsAfterUnpack);
            }
            List<NamedExpression> projects = new ArrayList<>();
            for (NamedExpression agg : secondPassAggs) {
                projects.add(Expressions.attribute(agg));
            }
            int groupPos = 0;
            for (Expression group : aggregate.groupings()) {
                NamedExpression g = (NamedExpression) group;
                Attribute dimension = unpackedGroupings.get(g.id());
                if (dimension != null) {
                    projects.add(dimension.id().equals(g.id()) ? dimension : new Alias(g.source(), g.name(), dimension, g.id()));
                } else {
                    projects.add(Expressions.attribute(secondPassGroupings.get(groupPos++)));
                }
            }
            return new Project(newChild.source(), unpacked, projects);
        }
    }

    /**
     * Adds {@code agg} to {@code aggsBeforeUnpack} as it is, unless it reads a dimension grouping outside its aggregate functions. The
     * second pass only has the packed dimensions, so then only the aggregate functions stay there, and the expression over them moves
     * to {@code evalsAfterUnpack}.
     *
     * @param unpackedGroupings the output of {@link UnpackDims} for each dimension grouping, by the id of the grouping
     */
    private static void splitAtUnpack(
        Alias agg,
        Map<NameId, Attribute> unpackedGroupings,
        TemporaryNameGenerator internalNames,
        List<NamedExpression> aggsBeforeUnpack,
        List<Alias> evalsAfterUnpack
    ) {
        if (readsOutsideAggregateFunctions(agg.child(), unpackedGroupings.keySet()) == false) {
            aggsBeforeUnpack.add(agg);
            return;
        }
        Expression overAggregates = agg.child().transformDown(AggregateFunction.class, af -> {
            Alias extracted = new Alias(af.source(), internalNames.next(af.functionName()), af, null, true);
            aggsBeforeUnpack.add(extracted);
            return extracted.toAttribute();
        });
        Expression overUnpacked = overAggregates.transformUp(Attribute.class, a -> unpackedGroupings.getOrDefault(a.id(), a));
        evalsAfterUnpack.add(agg.replaceChild(overUnpacked));
    }

    private static boolean readsOutsideAggregateFunctions(Expression expression, Set<NameId> ids) {
        return switch (expression) {
            case AggregateFunction af -> false;
            case Attribute attribute -> ids.contains(attribute.id());
            default -> expression.children().stream().anyMatch(child -> readsOutsideAggregateFunctions(child, ids));
        };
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

    /**
     * Adds the per-series aggregation of {@code tsAgg} to the first pass, unless an equal one is already there.
     *
     * @return the first-pass output that holds the result
     */
    private static Attribute addToFirstPass(
        TimeSeriesAggregateFunction tsAgg,
        Map<AggregateFunction, Alias> timeSeriesAggs,
        List<NamedExpression> firstPassAggs,
        TemporaryNameGenerator internalNames,
        Holder<Boolean> requiredTimeSeriesSource
    ) {
        if (tsAgg.requiredTimeSeriesSource()) {
            requiredTimeSeriesSource.set(Boolean.TRUE);
        }
        return timeSeriesAggs.computeIfAbsent(tsAgg.perTimeSeriesAggregation(), firstStageFn -> {
            Alias firstStageAlias = new Alias(tsAgg.source(), internalNames.next(tsAgg.functionName()), firstStageFn);
            firstPassAggs.add(firstStageAlias);
            return firstStageAlias;
        }).toAttribute();
    }

    /**
     * Finds the aggregate function that provides the per-series aggregation of the histogram that {@code bucket} groups by.
     */
    private static TimeSeriesAggregateFunction histogramAggregation(Bucket bucket, List<? extends NamedExpression> aggregates) {
        List<TimeSeriesAggregateFunction> candidates = new ArrayList<>();
        for (NamedExpression aggregate : aggregates) {
            aggregate.forEachDown(TimeSeriesAggregateFunction.class, tsAgg -> {
                if (tsAgg.perTimeSeriesAggregation() instanceof TimeSeriesAggregateFunction perSeries
                    && perSeries.field().semanticEquals(bucket.field())) {
                    candidates.add(tsAgg);
                }
            });
        }
        if (candidates.isEmpty()) {
            throw new EsqlIllegalArgumentException(
                "histogram field [{}] used in BUCKET must also be aggregated in the same STATS command",
                bucket.field().sourceText()
            );
        }
        TimeSeriesAggregateFunction first = candidates.getFirst();
        AggregateFunction expected = first.perTimeSeriesAggregation();
        if (candidates.stream().anyMatch(candidate -> expected.semanticEquals(candidate.perTimeSeriesAggregation()) == false)) {
            throw new EsqlIllegalArgumentException(
                "all uses of histogram field [{}] must have the same per-series aggregation",
                bucket.field().sourceText()
            );
        }
        return first;
    }

    private static Bucket histogramBucketForSecondPass(Bucket bucket, Attribute bucketInput) {
        List<Expression> children = new ArrayList<>(bucket.children());
        children.set(0, bucketInput);
        return (Bucket) bucket.replaceChildren(children);
    }

    /**
     * Applies the same "last one wins" shadowing as {@link RemoveStatsOverride} does for a regular {@code STATS}, with the same warnings.
     * It has to run here, before the rewrite: the optimizer rule runs too late. The rewrite gives every grouping a first-pass alias
     * named after it, and {@link Aggregate#output()} keeps only the last attribute of each name, so two groupings with the same name
     * leave the second pass with a missing reference. The rewrite also ends some plans with a {@link Project} over the groupings and
     * aggregates, which {@link RemoveStatsOverride} does not touch.
     * <p>
     * The grouping attributes are taken from the groupings and not from the aggregates, because the implicit {@code _timeseries}
     * grouping has no attribute in the aggregates. An aggregate alias with the name of any grouping gives way to the grouping.
     */
    private static TimeSeriesAggregate removeShadowedExpressions(TimeSeriesAggregate aggregate, AnalyzerContext context) {
        Consumer<String> warn = context.deferredHeaderWarnings()::add;
        List<Expression> groupings = RemoveStatsOverride.keepLastNamedExpression(aggregate.groupings(), warn);
        List<? extends NamedExpression> aliases = aggregate.aggregates().stream().filter(Alias.class::isInstance).toList();
        List<? extends NamedExpression> merged = mergeExpressions(aliases, groupings);
        List<? extends NamedExpression> aggregates = RemoveStatsOverride.keepLastNamedExpression(merged, warn);
        if (groupings == aggregate.groupings() && aggregates == merged) {
            return aggregate;
        }
        return aggregate.with(aggregate.child(), groupings, aggregates);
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
