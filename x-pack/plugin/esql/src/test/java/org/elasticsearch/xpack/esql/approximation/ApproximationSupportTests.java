/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.approximation;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.capabilities.Unresolvable;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Absent;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AbsentOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AvgOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Changes;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinct;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinctExact;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinctOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DefaultTimeSeriesAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Delta;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DeltaOnlyHistogramMergeOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Deriv;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DimensionValues;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Earliest;
import org.elasticsearch.xpack.esql.expression.function.aggregate.First;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FirstDocId;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FirstOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FromPartial;
import org.elasticsearch.xpack.esql.expression.function.aggregate.HistogramMerge;
import org.elasticsearch.xpack.esql.expression.function.aggregate.HistogramMergeOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Idelta;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Increase;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Irate;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Last;
import org.elasticsearch.xpack.esql.expression.function.aggregate.LastDocId;
import org.elasticsearch.xpack.esql.expression.function.aggregate.LastOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Latest;
import org.elasticsearch.xpack.esql.expression.function.aggregate.LegacyIrate;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.MaxOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.function.aggregate.MinOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.NumericAggregate;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PackDimsAgg;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PercentileOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PredictLinear;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Present;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PresentOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PromqlHistogramFraction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PromqlHistogramQuantile;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Rate;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Scalar;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sparkline;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SpatialAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SpatialCentroid;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SpatialExtent;
import org.elasticsearch.xpack.esql.expression.function.aggregate.StddevOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SumOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.TimeSeriesAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.ToPartial;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Top;
import org.elasticsearch.xpack.esql.expression.function.aggregate.UnaryAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.expression.function.aggregate.VarianceOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.WindowFunnel;
import org.elasticsearch.xpack.esql.expression.function.aggregate.WindowFunnelLevel;
import org.elasticsearch.xpack.esql.into.IntoOptions;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.BinaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.CompoundOutputEval;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Describe;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.Explain;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Lookup;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.ParameterizedQuery;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.SparklineGenerateEmptyBuckets;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesCollapse;
import org.elasticsearch.xpack.esql.plan.logical.TopNPreFilter;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.fuse.Fuse;
import org.elasticsearch.xpack.esql.plan.logical.fuse.FuseScoreEval;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
import org.elasticsearch.xpack.esql.plan.logical.inference.InferencePlan;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.AntiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.MarkJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.PendingSubPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.SemiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanHolder;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.ResolvingProject;
import org.elasticsearch.xpack.esql.plan.logical.promql.AbsentFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.AcrossSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.AcrossSeriesReduction;
import org.elasticsearch.xpack.esql.plan.logical.promql.CountValuesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.HistogramFraction;
import org.elasticsearch.xpack.esql.plan.logical.promql.HistogramFunctionCall;
import org.elasticsearch.xpack.esql.plan.logical.promql.HistogramQuantile;
import org.elasticsearch.xpack.esql.plan.logical.promql.MetadataManipulationFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.PlaceholderRelation;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlFunctionCall;
import org.elasticsearch.xpack.esql.plan.logical.promql.ScalarConversionFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.ScalarFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.SortByLabelFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.SortFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.UnresolvedPromqlFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.ValueTransformationFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.VectorConversionFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.WithinSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryArithmetic;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryComparison;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryOperator;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinarySet;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.InstantSelector;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LiteralSelector;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.RangeSelector;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.Selector;
import org.elasticsearch.xpack.esql.plan.logical.show.ShowInfo;

import java.net.URL;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * These tests verify that each LogicalPlan and AggregateFunction is either explicitly
 * supported for approximation (by being on a whitelist in {@link ApproximationVerifier}) or
 * explicitly not supported (by being on a blacklist here).
 * This forces a conscious decision about whether LogicalPlans and AggregateFunctions
 * are supported for approximation or not.
 */
public class ApproximationSupportTests extends ESTestCase {

    private static final Set<Class<? extends LogicalPlan>> UNSUPPORTED_COMMANDS = Set.of(
        // HIGHLIGHT is not supported;
        Highlight.class,

        // DECISION is not supported;
        Decision.class,

        // PromQL plans are not supported yet.
        // They require chained stats commands.
        PromqlCommand.class,
        UnresolvedPromqlFunction.class,
        LiteralSelector.class,
        Selector.class,
        InstantSelector.class,
        RangeSelector.class,
        PromqlFunctionCall.class,
        AbsentFunction.class,
        WithinSeriesAggregate.class,
        AcrossSeriesAggregate.class,
        CountValuesAggregate.class,
        AcrossSeriesReduction.class,
        HistogramFunctionCall.class,
        HistogramFraction.class,
        HistogramQuantile.class,
        MetadataManipulationFunction.class,
        PlaceholderRelation.class,
        ScalarConversionFunction.class,
        ScalarFunction.class,
        SortFunction.class,
        SortByLabelFunction.class,
        TimeSeriesCollapse.class,
        ValueTransformationFunction.class,
        VectorBinarySet.class,
        VectorBinaryArithmetic.class,
        VectorBinaryComparison.class,
        VectorBinaryOperator.class,
        VectorConversionFunction.class,

        // Fuse is not supported, because it uses an aggregate internally,
        // leading to a chained stats.
        Fuse.class,
        FuseScoreEval.class,

        // NESTED_EXPAND is behind a feature flag and its expanded columns have no confidence-interval buckets yet.
        NestedExpand.class,
        DatasetNestedExpand.class,

        // These source commands makes no sense for approximation.
        Explain.class,
        ShowInfo.class,
        MetricsInfo.class,
        ExternalRelation.class,
        // EQL delegates to an exact _eql/search over its own bounded result set; there is no index scan to
        // sample, so a query with SET approximation over an EQL source runs exact (approximation is skipped).
        EqlRelation.class,
        TsInfo.class,

        // The plans are superclasses of other plans.
        LogicalPlan.class,
        LeafPlan.class,
        UnaryPlan.class,
        BinaryPlan.class,
        InferencePlan.class,
        CompoundOutputEval.class,
        AbstractInSubqueryJoin.class,
        MergePlan.class,
        AbstractNestedExpand.class,

        // INTO writes rows; approximating what it writes makes no sense.
        Into.class,

        // These plans don't occur in a correct analyzed/optimzed query.
        AntiJoin.class,
        Dedup.class,
        Describe.class,
        Drop.class,
        FillNull.class,
        HashJoin.class,
        InlineStats.class,
        Keep.class,
        MarkJoin.class,
        Lookup.class,
        LookupJoin.class,
        ParameterizedQuery.class,
        Rename.class,
        ResolvingProject.class,
        SemiJoin.class,
        SparklineGenerateEmptyBuckets.class,
        SubqueryJoin.class,

        // These stand for a sub-plan only while the session runs the query in phases, after the query was verified.
        PendingSubPlan.class,
        SubPlanHolder.class,

        // internals
        Fetch.class,
        TopNPreFilter.class
    );

    private static final Set<Class<? extends AggregateFunction>> UNSUPPORTED_AGGS = Set.of(
        // PromQL classic histogram functions (implemented as aggs) are not supported
        PromqlHistogramFraction.class,
        PromqlHistogramQuantile.class,

        // Counting distinct values is hard to approximate.
        // For more details, see:
        // - https://arxiv.org/pdf/2202.02800
        CountDistinct.class,
        CountDistinctExact.class,

        // Aggs that produce minimums or maximums, firsts or lasts, presence or absence
        // don't behave well under approximation (bad convergence under CLT).
        // For more details, see:
        // - https://en.wikipedia.org/wiki/Extreme_value_theory
        // - https://en.wikipedia.org/wiki/Generalized_extreme_value_distribution
        FirstDocId.class,
        LastDocId.class,
        First.class,
        Last.class,
        Earliest.class,
        Latest.class,
        Max.class,
        Min.class,
        Absent.class,
        Present.class,
        Top.class,
        Sparkline.class,

        // Spatial aggs are not supported for approximation.
        SpatialExtent.class,
        SpatialCentroid.class,

        // These multivalued aggs are not suitable for approximation.
        DimensionValues.class,
        Values.class,
        PackDimsAgg.class,

        // Histograms are not suitable for approximation.
        HistogramMerge.class,

        // Funnels depend on the order of individual events, which sampling drops.
        WindowFunnel.class,
        WindowFunnelLevel.class,

        // These aggs are superclasses of other aggs.
        AggregateFunction.class,
        NumericAggregate.class,
        TimeSeriesAggregateFunction.class,
        SpatialAggregateFunction.class,
        UnaryAggregateFunction.class,

        // These aggs don't occur in a correct query.
        ToPartial.class,
        FromPartial.class,

        // Time series aggregates are not supported yet.
        AbsentOverTime.class,
        AvgOverTime.class,
        Changes.class,
        CountDistinctOverTime.class,
        CountOverTime.class,
        DefaultTimeSeriesAggregateFunction.class,
        Delta.class,
        Deriv.class,
        FirstOverTime.class,
        Idelta.class,
        Increase.class,
        Irate.class,
        LegacyIrate.class,
        DeltaOnlyHistogramMergeOverTime.class,
        HistogramMergeOverTime.class,
        LastOverTime.class,
        MaxOverTime.class,
        MinOverTime.class,
        PercentileOverTime.class,
        PredictLinear.class,
        PresentOverTime.class,
        Rate.class,
        StddevOverTime.class,
        SumOverTime.class,
        VarianceOverTime.class,
        Scalar.class
    );

    private static List<Class<?>> getClassesInPackage(String packageName) throws Exception {
        List<Class<?>> classes = new ArrayList<>();
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        String path = packageName.replace('.', '/');

        // Get all directory paths for this package
        Enumeration<URL> resources = loader.getResources(path);
        while (resources.hasMoreElements()) {
            Path directory = PathUtils.get(resources.nextElement().toURI());
            if (Files.exists(directory) && Files.isDirectory(directory)) {
                scan(directory, packageName, classes);
            }
        }
        return classes;
    }

    private static void scan(Path directory, String pkg, List<Class<?>> classes) throws Exception {
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory)) {
            for (Path entry : stream) {
                if (Files.isDirectory(entry)) {
                    scan(entry, pkg + "." + entry.getFileName().toString(), classes);
                } else if (entry.getFileName().toString().endsWith(".class")) {
                    String className = pkg + "." + entry.getFileName().toString().replace(".class", "");
                    int dollarIdx = className.indexOf('$');
                    if (dollarIdx >= 0 && className.substring(0, dollarIdx).endsWith("Tests")) {
                        // Test-only nested stubs (e.g. *Tests$FakePlan) are not production plans/aggs.
                        continue;
                    }
                    classes.add(Class.forName(className));
                }
            }
        }
    }

    public void testIntoQueryIsRejectedByApproximationVerifier() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        Row row = new Row(Source.EMPTY, List.of());
        // Wrap with Aggregate so the "must have STATS" check passes, then Into triggers the INTO-specific rejection.
        org.elasticsearch.xpack.esql.plan.logical.Aggregate agg = new org.elasticsearch.xpack.esql.plan.logical.Aggregate(
            Source.EMPTY,
            row,
            List.of(),
            List.of()
        );
        Into into = new Into(Source.EMPTY, agg, "dst", IntoOptions.DEFAULT);
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> ApproximationVerifier.verifyPlanOrThrow(into, TransportVersion.current())
        );
        assertThat(e.getMessage(), containsString("cannot be approximated"));
    }

    public void testAllCommandsWhitelistedOrBlacklisted() throws Exception {
        testAllClassesListed(LogicalPlan.class, List.of(ApproximationVerifier.SUPPORTED_COMMANDS.keySet(), UNSUPPORTED_COMMANDS));
    }

    public void testAllAggregationsWhitelistedOrBlacklisted() throws Exception {
        testAllClassesListed(
            AggregateFunction.class,
            List.of(ApproximationVerifier.SUPPORTED_SINGLE_VALUED_AGGS, ApproximationVerifier.SUPPORTED_MULTIVALUED_AGGS, UNSUPPORTED_AGGS)
        );
    }

    /**
     * Extracts all classes that are subclasses of the given class from the classpath, and
     * verifies that all of them are included in exactly one of the given sets of classes.
     */
    private <T> void testAllClassesListed(Class<T> clazz, List<Set<Class<? extends T>>> listedClasses) throws Exception {
        Set<Class<? extends T>> allListedClasses = new HashSet<>();
        for (Set<Class<? extends T>> list : listedClasses) {
            assertThat(Sets.intersection(allListedClasses, list), empty());
            allListedClasses.addAll(list);
        }
        Set<Class<? extends T>> classesOnClassPath = getClassesInPackage(clazz.getPackageName()).stream()
            .filter(clazz::isAssignableFrom)
            // Unresolvable nodes are transient: they never survive analysis/verification and so can never reach the
            // execution-time approximation logic. They are out of scope here, rather than classified as (un)supported.
            .filter(c -> Unresolvable.class.isAssignableFrom(c) == false)
            .map(c -> (Class<? extends T>) c.asSubclass(clazz))
            .collect(Collectors.toSet());
        assertThat(
            "missing classes: " + Sets.difference(classesOnClassPath, allListedClasses),
            classesOnClassPath,
            equalTo(allListedClasses)
        );
    }
}
