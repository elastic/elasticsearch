/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.approximation;

import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.tree.Location;
import org.elasticsearch.xpack.esql.core.type.SupportedVersion;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Avg;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountApproximate;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Median;
import org.elasticsearch.xpack.esql.expression.function.aggregate.MedianAbsoluteDeviation;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Percentile;
import org.elasticsearch.xpack.esql.expression.function.aggregate.StdDev;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Variance;
import org.elasticsearch.xpack.esql.expression.function.aggregate.WeightedAvg;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.local.IgnoreNullMetrics;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.ChangePoint;
import org.elasticsearch.xpack.esql.plan.logical.Dissect;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Grok;
import org.elasticsearch.xpack.esql.plan.logical.InsertEmptyBuckets;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.IpLocation;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MMR;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.NamedSubquery;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.PackDims;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegexExtract;
import org.elasticsearch.xpack.esql.plan.logical.RegisteredDomain;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.SampledAggregate;
import org.elasticsearch.xpack.esql.plan.logical.SampledTimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnpackDims;
import org.elasticsearch.xpack.esql.plan.logical.UriParts;
import org.elasticsearch.xpack.esql.plan.logical.UserAgent;
import org.elasticsearch.xpack.esql.plan.logical.ViewSubquery;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * This class approximate results for certain classes of ES|QL queries.
 * Approximate results are usually much faster to compute than exact results.
 * <p>
 * A query is currently suitable for approximation if:
 * <ul>
 *   <li> it has a supported {@code STATS} layout: without {@code FORK}, exactly one
 *        {@code STATS}; with {@code FORK}, either {@code FROM | FORK (...) | STATS}
 *        (one {@code STATS} after the fork, none inside branches) or
 *        {@code FROM | STATS | FORK (...)} (exactly one {@code STATS} per branch)
 *   <li> for a time-series query ({@code TS ... | STATS ...}), the {@code STATS} is the one on top of
 *        the {@link TimeSeriesAggregate}, which aggregates per time series. This isn't verified here:
 *        the translation of the {@code STATS} of a time-series query always produces a single
 *        {@link TimeSeriesAggregate} with a {@code STATS} on top (see TranslateTimeSeriesAggregate),
 *        and a second one would be a chained {@code STATS}, which isn't supported
 *   <li> the other processing commands are from the supported set
 *        ({@link ApproximationVerifier#SUPPORTED_COMMANDS});
 *   <li> the aggregate functions are from the supported set
 *        ({@link ApproximationVerifier#SUPPORTED_SINGLE_VALUED_AGGS} and
 *         {@link ApproximationVerifier#SUPPORTED_MULTIVALUED_AGGS})
 * </ul>
 * Some of these restrictions may be lifted in the future.
 */
public class ApproximationVerifier {

    public record QueryProperties(Boolean hasGrouping, Boolean preservesRows, List<QueryProperties> forkBranchProperties) {}

    private static final TransportVersion TV_LOOKUP_JOIN = TransportVersion.fromName("esql_approximation_lookup_join");
    private static final TransportVersion TV_TIME_SERIES = TransportVersion.fromName("esql_approximation_time_series");

    /**
     * These processing commands are supported for query approximation.
     * The supported version indicates which version is needed for all
     * data nodes for the command to be supported.
     * <p>
     * When a command is not supported, it should be added to
     * ApproximationSupportTests.UNSUPPORTED_COMMANDS
     * to make sure all commands are captured.
     */
    static final Map<Class<? extends LogicalPlan>, SupportedVersion> SUPPORTED_COMMANDS = Map.ofEntries(
        new SimpleImmutableEntry<>(Aggregate.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(ChangePoint.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Completion.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(DenseVector.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Dissect.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Enrich.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(EsRelation.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Eval.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Filter.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Fork.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Grok.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(InlineJoin.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(InsertEmptyBuckets.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(IpLocation.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Join.class, SupportedVersion.supportedSince(TV_LOOKUP_JOIN, TV_LOOKUP_JOIN)),
        new SimpleImmutableEntry<>(Limit.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(LimitBy.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(LocalRelation.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(MMR.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(MvExpand.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(NamedSubquery.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(ViewSubquery.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(OrderBy.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(PackDims.class, SupportedVersion.underConstruction(TV_TIME_SERIES)),
        new SimpleImmutableEntry<>(Project.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(RegexExtract.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(RegisteredDomain.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Rerank.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Row.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Sample.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(SampledAggregate.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(SampledTimeSeriesAggregate.class, SupportedVersion.underConstruction(TV_TIME_SERIES)),
        new SimpleImmutableEntry<>(StubRelation.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(Subquery.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(TimeSeriesAggregate.class, SupportedVersion.underConstruction(TV_TIME_SERIES)),
        new SimpleImmutableEntry<>(TopN.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(TopNBy.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(UriParts.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(UnionAll.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(UnpackDims.class, SupportedVersion.underConstruction(TV_TIME_SERIES)),
        new SimpleImmutableEntry<>(UserAgent.class, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(BranchPlan.class, SupportedVersion.SUPPORTED_ON_ALL_NODES)
    );

    /**
     * These index modes of EsRelation are supported.
     * <p>
     * Note: LOOKUP is added to make query validation output nicer messages
     * ("query with [LOOKUP JOIN ...] ..." instead of "query with [test_lookup] ...").
     */
    private static final Map<IndexMode, SupportedVersion> SUPPORTED_INDEX_MODES = Map.ofEntries(
        new SimpleImmutableEntry<>(IndexMode.STANDARD, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(IndexMode.LOOKUP, SupportedVersion.SUPPORTED_ON_ALL_NODES),
        new SimpleImmutableEntry<>(IndexMode.TIME_SERIES, SupportedVersion.underConstruction(TV_TIME_SERIES))
    );

    /**
     * These LIMIT-like processing commands are only supported after the STATS.
     * These commands either limit the result set themselves (explicitly or
     * implicitly) or require a LIMIT before them.
     * It makes no sense to approximate stats on a limited result set, and
     * furthermore it breaks the estimation of the sample probability.
     */
    private static final Set<Class<? extends LogicalPlan>> LIMITING_COMMANDS = Set.of(
        ChangePoint.class,
        Limit.class,
        LimitBy.class,
        MMR.class,
        TopN.class,
        TopNBy.class
    );

    /**
     * These commands preserve all rows (may expand them, never drops any),
     * making it easier to predict the number of output rows.
     */
    private static final Set<Class<? extends LogicalPlan>> ROW_PRESERVING_COMMANDS = Set.of(
        Completion.class,
        DenseVector.class,
        Dissect.class,
        Enrich.class,
        Eval.class,
        Grok.class,
        MvExpand.class,
        OrderBy.class,
        Project.class,
        RegexExtract.class,
        Rerank.class,
        // In a time-series query, the rows are counted up to the time-series aggregate, so the
        // commands between it and the STATS don't change the number of counted rows. For the
        // time-series aggregate itself, see preservesRows.
        PackDims.class
    );

    /**
     * Whether the command preserves all rows, see {@link #ROW_PRESERVING_COMMANDS}.
     */
    private static boolean preservesRows(LogicalPlan plan) {
        if (plan instanceof TimeSeriesAggregate timeSeriesAggregate) {
            // In a time-series query, the rows are counted up to the time-series aggregate, so it doesn't
            // change the number of counted rows, unless the rows without any metric value are filtered out
            // before it (see IgnoreNullMetrics).
            return IgnoreNullMetrics.metrics(timeSeriesAggregate).isEmpty();
        }
        return ROW_PRESERVING_COMMANDS.contains(plan.getClass());
    }

    /**
     * These aggregate functions behave well with random sampling, in the sense
     * that they converge to the true value as the sample size increases.
     * <p>
     * Aggregation functions that depend on the value of many or all of the
     * individual rows (like AVG, COUNT, MEDIAN) will generally satisfy the CLT
     * and are suitable for approximation.
     * On the other hand, aggregation functions that depend on a small subset of
     * rows (like COUNT DISTINCT, MAX, PRESENT) are not.
     * Aggregation function that depend on all values, but are very sensitive to
     * some (outlier) values (like STDDEV, PERCENTILE for low/high percentiles)
     * are challenging to approximate. They are supported, but may require a
     * larger sample size to obtain good accuracy.
     * <p>
     * When an aggregation is not supported, it should be added to
     * ApproximationSupportTests.UNSUPPORTED_AGGS
     * to make sure all aggregations are captured.
     */
    static final Set<Class<? extends AggregateFunction>> SUPPORTED_SINGLE_VALUED_AGGS = Set.of(
        Avg.class,
        Count.class,
        CountApproximate.class,
        Median.class,
        MedianAbsoluteDeviation.class,
        Percentile.class,
        StdDev.class,
        Sum.class,
        Variance.class,
        WeightedAvg.class
    );

    /**
     * These multivalued aggregate functions work well with random sampling.
     * However, confidence intervals make no sense anymore and are dropped.
     */
    static final Set<Class<? extends AggregateFunction>> SUPPORTED_MULTIVALUED_AGGS = Set.of(
        org.elasticsearch.xpack.esql.expression.function.aggregate.Sample.class
    );

    private static class ChainedStatsVerificationException extends VerificationException {
        ChainedStatsVerificationException(LogicalPlan plan) {
            super(
                "line {}:{}: approximation not supported: query with chained [STATS] cannot be approximated",
                plan.source().source().getLineNumber(),
                plan.source().source().getColumnNumber()
            );
        }
    }

    /**
     * Whether the plan is a {@code STATS} command that can be approximated. The {@link TimeSeriesAggregate}
     * of a time-series query is not: it aggregates per time series, and the {@code STATS} after it, which
     * aggregates over the time series, is approximated.
     */
    private static boolean isStats(LogicalPlan plan) {
        return plan instanceof Aggregate && plan instanceof TimeSeriesAggregate == false;
    }

    /**
     * The part of a plan that approximation applies to: the query whose rows an {@code INTO} writes, and the whole plan when
     * there is none. An {@code INTO} only sends the rows of its query to an index instead of to the client, so it is neither
     * approximated itself nor part of the plans that calibrate the sample, which would otherwise write their rows too.
     */
    public static LogicalPlan approximated(LogicalPlan logicalPlan) {
        return logicalPlan instanceof Into into ? into.child() : logicalPlan;
    }

    /**
     * Verifies that a plan is suitable for approximation.
     * @return the query properties relevant for approximation if it's suitable, or null otherwise
     * Adds warning headers as a side effect when the plan is not suitable
     */
    public static QueryProperties verifyPlan(LogicalPlan logicalPlan, TransportVersion minimumVersion) {
        try {
            return verifyPlanOrThrow(logicalPlan, minimumVersion);
        } catch (VerificationException e) {
            HeaderWarning.addWarning(e.getMessage());
            return null;
        }
    }

    static QueryProperties verifyPlanOrThrow(LogicalPlan logicalPlan, TransportVersion minimumVersion) {
        // The plan must contain a STATS command.
        if (logicalPlan.anyMatch(ApproximationVerifier::isStats) == false) {
            Location location = logicalPlan.collectLeaves().getFirst().source().source();
            throw new VerificationException(
                "line {}:{}: approximation not supported: query must have [STATS] with aggregation function(s) that can be approximated",
                location.getLineNumber(),
                location.getColumnNumber()
            );
        }
        // Verify that all commands are supported.
        logicalPlan.forEachUp(plan -> {
            SupportedVersion commandVersion = SUPPORTED_COMMANDS.get(plan.getClass());
            SupportedVersion indexModeVersion = plan instanceof EsRelation er
                ? SUPPORTED_INDEX_MODES.get(er.indexMode())
                : SupportedVersion.SUPPORTED_ON_ALL_NODES;
            boolean isSupportedOnAllNodes = commandVersion != null
                && indexModeVersion != null
                && commandVersion.supportedOn(minimumVersion, Build.current().isSnapshot())
                && indexModeVersion.supportedOn(minimumVersion, Build.current().isSnapshot());
            if (isSupportedOnAllNodes == false) {
                boolean isSupportedOnCoordinator = commandVersion != null
                    && indexModeVersion != null
                    && commandVersion.supportedLocally()
                    && indexModeVersion.supportedLocally();
                // TODO: ideally just return the command from the source
                // this can give bad messages (e.g. for subqueries) or long ones (many irrelevant extras)
                String message = isSupportedOnCoordinator == false
                    ? "line {}:{}: approximation not supported: query with [{}] cannot be approximated"
                    : "line {}:{}: approximation not supported: query with [{}] cannot be approximated on all nodes";
                throw new VerificationException(
                    message,
                    plan.source().source().getLineNumber(),
                    plan.source().source().getColumnNumber(),
                    plan.sourceText()
                );
            }
        });

        // Check whether there's a MergePlan (FORK, UnionAll, BranchPlan).
        List<MergePlan> mergePlans = logicalPlan.collect(MergePlan.class);
        if (mergePlans.isEmpty()) {
            // When there's no merge, verify this logical plan.
            return verifyBranchOrThrow(logicalPlan);
        } else {
            // When there's a merge, find the structure.
            if (mergePlans.size() > 1) {
                // Often these queries will fail anyway, because multiple or nested forks or subqueries
                // are not supported. However, that check is postponed until after logical optimization,
                // because sometimes they can be flattened. See also: UnionAll::checkNestedUnionAlls.
                throw new VerificationException(
                    "line {}:{}: approximation not supported: query with multiple or nested forks or subqueries cannot be approximated",
                    mergePlans.get(1).source().source().getLineNumber(),
                    mergePlans.get(1).source().source().getColumnNumber()
                );
            }

            MergePlan mergePlan = mergePlans.getFirst();

            boolean statsInBranches = mergePlan.anyMatch(ApproximationVerifier::isStats);

            if (statsInBranches == false) {
                // When the merge is after the STATS, like
                // - FROM index | FORK (...) (...) | STATS ...
                // verify there's just one STATS, and verify as if there were no merge.
                List<Aggregate> aggregates = logicalPlan.collect(Aggregate.class).stream().filter(ApproximationVerifier::isStats).toList();
                if (aggregates.size() > 1) {
                    throw new ChainedStatsVerificationException(logicalPlan);
                }
                return new QueryProperties(aggregates.getFirst().groupings().isEmpty() == false, false, null);
            } else {
                // When the STATS is in a branch, like
                // - FROM index | STATS ... | FORK (...) (...)
                // - FROM index | FORK (STATS ...) (STATS ...) (...)
                // verify all branches.
                List<QueryProperties> branchProperties = new ArrayList<>();

                VerificationException firstVerificationException = null;
                for (int branchIndex = 0; branchIndex < mergePlan.children().size(); branchIndex++) {
                    int branchIndexFinal = branchIndex;
                    LogicalPlan branch = logicalPlan.transformDown(MergePlan.class, f -> f.children().get(branchIndexFinal));
                    try {
                        branchProperties.add(verifyBranchOrThrow(branch));
                    } catch (VerificationException e) {
                        // Chained STATS result in a non-approximable query.
                        if (e instanceof ChainedStatsVerificationException) {
                            throw e;
                        }
                        // Otherwise, we can still approximate the other branch(es).
                        // Keep track of the exception to throw if all branches are non-approximable.
                        branchProperties.add(null);
                        if (firstVerificationException == null) {
                            firstVerificationException = e;
                        }
                    }
                }

                if (branchProperties.stream().allMatch(Objects::isNull)) {
                    assert firstVerificationException != null;
                    throw firstVerificationException;
                } else {
                    return new QueryProperties(null, null, branchProperties);
                }
            }
        }
    }

    private static QueryProperties verifyBranchOrThrow(LogicalPlan logicalPlan) {
        Holder<Boolean> encounteredStats = new Holder<>(false);
        Holder<Boolean> hasGrouping = new Holder<>();
        Holder<Boolean> preservesRows = new Holder<>(true);

        // Holds the first encountered exception. If a `ChainedStatsVerificationException` is
        // encountered, that is thrown immediately, because it leads to a non-approximable query
        // regardless of the rest of the plan. Otherwise, the first exception is thrown, meaning
        // this branch cannot be approximated, but other branches possibly can.
        Holder<VerificationException> verificationException = new Holder<>();

        if (logicalPlan.anyMatch(ApproximationVerifier::isStats) == false) {
            return null;
        }

        logicalPlan.forEachUp(plan -> {
            if (encounteredStats.get() == false) {
                if (LIMITING_COMMANDS.contains(plan.getClass())) {
                    verificationException.setIfAbsent(
                        new VerificationException(
                            "line {}:{}: approximation not supported: query with [{}] before [STATS] cannot be approximated",
                            plan.source().source().getLineNumber(),
                            plan.source().source().getColumnNumber(),
                            plan.sourceText()
                        )
                    );
                }
                if (plan instanceof Aggregate aggregate && isStats(aggregate)) {
                    // Verify that the aggregate functions are supported.
                    encounteredStats.set(true);
                    hasGrouping.set(aggregate.groupings().isEmpty() == false);
                    boolean timeSeries = aggregate.child().anyMatch(TimeSeriesAggregate.class::isInstance);
                    plan.forEachExpression(AggregateFunction.class, aggFn -> {
                        if (SUPPORTED_SINGLE_VALUED_AGGS.contains(aggFn.getClass()) == false
                            && SUPPORTED_MULTIVALUED_AGGS.contains(aggFn.getClass()) == false) {
                            // A time-series aggregation function without an outer aggregation function is wrapped in VALUES,
                            // which has the source of the time-series aggregation function, so the hint explains what to do.
                            String hint = timeSeries && aggFn instanceof Values
                                ? "; in time-series queries, use an outer aggregation function that can be approximated, such as SUM or AVG"
                                : "";
                            // TODO: ideally just return aggregate function from the source
                            verificationException.setIfAbsent(
                                new VerificationException(
                                    "line {}:{}: approximation not supported: aggregation function [{}] cannot be approximated{}",
                                    aggFn.source().source().getLineNumber(),
                                    aggFn.source().source().getColumnNumber(),
                                    aggFn.sourceText(),
                                    hint
                                )
                            );
                        }
                        if (aggFn.dataType().isNumeric() == false) {
                            verificationException.setIfAbsent(
                                new VerificationException(
                                    "line {}:{}: approximation not supported: "
                                        + "aggregation function [{}] must return a numeric value; got [{}]",
                                    aggFn.source().source().getLineNumber(),
                                    aggFn.source().source().getColumnNumber(),
                                    aggFn.sourceText(),
                                    aggFn.dataType()
                                )
                            );

                        }
                    });
                } else if (plan instanceof LeafPlan == false) {
                    if (preservesRows(plan) == false) {
                        preservesRows.set(false);
                    }
                }
            } else {
                // Chained STATS commands are not supported.
                if (isStats(plan)) {
                    throw new ChainedStatsVerificationException(plan);
                }
            }
        });

        if (verificationException.get() != null) {
            throw verificationException.get();
        }

        return new QueryProperties(hasGrouping.get(), preservesRows.get(), null);
    }
}
