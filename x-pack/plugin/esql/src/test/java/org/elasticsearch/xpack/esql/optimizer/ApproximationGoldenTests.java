/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.xpack.esql.action.EsqlCapabilities;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;

/**
 * Golden tests for query approximation.
 */
public class ApproximationGoldenTests extends GoldenTestCase {
    private static final String ESQL_APPROXIMATION_LOOKUP_JOIN = "esql_approximation_lookup_join";
    private static final String ESQL_SUM_LONG_AS_DOUBLE = "esql_sum_long_as_double";
    private static final String ESQL_APPROXIMATION_TIME_SERIES = "esql_approximation_time_series";

    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public ApproximationGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    private static final EnumSet<Stage> STAGES = EnumSet.of(
        Stage.LOGICAL_OPTIMIZATION,
        Stage.PHYSICAL_OPTIMIZATION,
        Stage.LOCAL_PHYSICAL_OPTIMIZATION
    );

    /**
     * Fixed sample probability of the sampled aggregates. Normally it would be determined
     * from subplan execution, but those are not supported in the golden tests.
     */
    private static final double SAMPLE_PROBABILITY = 0.0123456789;

    /**
     * Fixed sample probability of the sampled time-series aggregates, with which the points of the time series are sampled.
     */
    private static final double TIME_SERIES_SAMPLE_PROBABILITY = 0.0987654321;

    protected List<String> filteredWarnings() {
        List<String> warnings = new ArrayList<>(super.filteredWarnings());
        warnings.add("approximation not supported");
        return warnings;
    }

    public void testApproximationDisabled() {
        runGoldenTest("""
            SET approximation=false;
            FROM many_numbers
              | STATS COUNT(sv), MEDIAN(sv)
            """, STAGES);
    }

    public void testApproximationNotSupported() {
        runGoldenTest("""
            SET approximation=true;
            FROM many_numbers
            """, STAGES);
    }

    public void testPushdown() {
        builder("""
            SET approximation=true;
            FROM many_numbers
              | WHERE sv > 100
              | STATS COUNT()
            """).stages(STAGES).sampleProbability(SAMPLE_PROBABILITY).run();
    }

    public void testSimpleApproximation() {
        builder("""
            SET approximation={"rows": 10000};
            FROM many_numbers
              | STATS SUM(sv), MEDIAN(sv)
            """).stages(STAGES).sampleProbability(SAMPLE_PROBABILITY).run();
    }

    public void testCommandsBeforeAndAfterStats() {
        builder("""
            SET approximation={};
            FROM many_numbers
              | MV_EXPAND mv
              | EVAL plus_one = mv+1
              | STATS avg=AVG(plus_one)
              | EVAL avg_squared = avg*avg
            """).stages(STAGES).sampleProbability(SAMPLE_PROBABILITY).run();
    }

    /**
     * The sum of {@code AVG} of a {@code long} reads the long itself, see {@code Sum#sumsLongAsDouble}. Approximation has to
     * scale it up by the sample probability, like any other sum.
     */
    public void testAvgOfLong() {
        builder("""
            SET approximation={"rows": 10000};
            FROM many_numbers
              | EVAL l = sv::long
              | STATS AVG(l)
            """).stages(STAGES).since(ESQL_SUM_LONG_AS_DOUBLE).sampleProbability(SAMPLE_PROBABILITY).run();
    }

    public void testGroupedStats() {
        builder("""
            SET approximation={"rows": 99999};
            FROM many_numbers
              | STATS COUNT(mv) BY mv
            """).stages(STAGES).sampleProbability(SAMPLE_PROBABILITY).run();
    }

    public void testNoConfidenceInterval() {
        builder("""
            SET approximation={"rows": 10000, "confidence_level": null};
            FROM many_numbers
              | STATS SUM(mv), COUNT(mv)
            """).stages(STAGES).sampleProbability(SAMPLE_PROBABILITY).run();
    }

    public void testLookupJoin() {
        assumeTrue("needs approximation lookup join", EsqlCapabilities.Cap.APPROXIMATION_LOOKUP_JOIN_V2.isEnabled());
        builder("""
            SET approximation=true;
            FROM many_numbers
              | EVAL language_code = sv % 4 + 1
              | LOOKUP JOIN languages_lookup ON language_code
              | EVAL length = LENGTH(language_name)
              | STATS MEDIAN(length)
            """).stages(STAGES).expectationChangesAt(ESQL_APPROXIMATION_LOOKUP_JOIN).sampleProbability(SAMPLE_PROBABILITY).run();
    }

    public void testFork() {
        assumeTrue("needs approximation fork", EsqlCapabilities.Cap.APPROXIMATION_FORK.isEnabled());
        builder("""
            SET approximation=true;
            FROM many_numbers
              | FORK (WHERE sv <= 100 | STATS count = COUNT())
                     (WHERE sv >= 100 | STATS count = COUNT(), sum = SUM(sv))
            """).stages(STAGES).sampleProbability(SAMPLE_PROBABILITY).run();
    }

    public void testTimeSeries() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        builder("""
            SET approximation={"rows": 10000};
            TS many_series
              | STATS s = SUM(RATE(requests)), a = AVG(LAST_OVER_TIME(value)) BY group, TBUCKET(1 hour)
            """).stages(STAGES)
            .since(ESQL_APPROXIMATION_TIME_SERIES)
            .sampleProbability(SAMPLE_PROBABILITY)
            .timeseriesSampleProbability(1.0)
            .run();
    }

    /**
     * Like {@link #testTimeSeries}, on a single concrete index, where the time-series aggregate runs in a single pass. It's then
     * planned in a fragment on the data nodes as a whole, and the time series are sampled in that fragment.
     */
    public void testTimeSeriesSinglePass() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        builder("""
            SET approximation={"rows": 10000};
            TS many_series
              | STATS s = SUM(RATE(requests)), a = AVG(LAST_OVER_TIME(value)) BY group, TBUCKET(1 hour)
            """).stages(STAGES)
            .since(ESQL_APPROXIMATION_TIME_SERIES)
            .singleConcreteIndex()
            .sampleProbability(SAMPLE_PROBABILITY)
            .timeseriesSampleProbability(1.0)
            .run();
    }

    /**
     * Like {@link #testTimeSeries}, with the points of the sampled time series sampled too. The data nodes sample them
     * with {@code SAMPLE} at the source, and correct the intermediate state of the time-series aggregate for that. The
     * aggregate after it only corrects for the sampling of time series.
     */
    public void testTimeSeriesSamplesPoints() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        builder("""
            SET approximation={"rows": 10000};
            TS many_series
              | STATS c = SUM(COUNT_OVER_TIME(value)) BY group
            """).stages(STAGES)
            .since(ESQL_APPROXIMATION_TIME_SERIES)
            .sampleProbability(SAMPLE_PROBABILITY)
            .timeseriesSampleProbability(TIME_SERIES_SAMPLE_PROBABILITY)
            .run();
    }

    /**
     * Like {@link #testTimeSeriesSamplesPoints}, with a sample probability of 1.0: all time series are kept, without a
     * filter on them, and only their points are sampled.
     */
    public void testTimeSeriesSamplesOnlyPoints() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        builder("""
            SET approximation={"rows": 10000};
            TS many_series
              | STATS c = SUM(COUNT_OVER_TIME(value)) BY group
            """).stages(STAGES)
            .since(ESQL_APPROXIMATION_TIME_SERIES)
            .sampleProbability(1.0)
            .timeseriesSampleProbability(TIME_SERIES_SAMPLE_PROBABILITY)
            .run();
    }

    /**
     * The COUNT and the integer SUM of AVG_OVER_TIME are computed in double precision in the time-series aggregate, so
     * that they can be corrected for sampling the points of the time series without rounding. The division of
     * AVG_OVER_TIME uses those not rounded values.
     */
    public void testTimeSeriesAvgOverTimeOfInteger() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        builder("""
            SET approximation={"rows": 10000};
            TS k8s
              | STATS a = AVG(AVG_OVER_TIME(network.eth0.tx)) BY cluster
            """).stages(STAGES)
            .since(ESQL_APPROXIMATION_TIME_SERIES)
            .sampleProbability(SAMPLE_PROBABILITY)
            .timeseriesSampleProbability(TIME_SERIES_SAMPLE_PROBABILITY)
            .run();
    }

    /**
     * The AVG after the time-series aggregate sums the COUNT_OVER_TIME of the time series. Like a SUM of them, it reads
     * their not rounded values, so that the rounding errors of the time series don't add up.
     */
    public void testTimeSeriesAvgOfCountOverTime() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        builder("""
            SET approximation={"rows": 10000};
            TS many_series
              | STATS a = AVG(COUNT_OVER_TIME(value)) BY group
            """).stages(STAGES)
            .since(ESQL_APPROXIMATION_TIME_SERIES)
            .sampleProbability(SAMPLE_PROBABILITY)
            .timeseriesSampleProbability(TIME_SERIES_SAMPLE_PROBABILITY)
            .run();
    }

    // Regression for local-stage pruning of _fork sort key — see PruneConstantSortKeysFromOrderBy.
    public void testForkWithStatsInJustOneBranch() {
        assumeTrue("needs approximation fork", EsqlCapabilities.Cap.APPROXIMATION_FORK.isEnabled());
        builder("""
            SET approximation={"rows":10000};
            FROM many_numbers
              | FORK (STATS count = COUNT())
                     (KEEP sv)
              | SORT _fork, sv
              | LIMIT 5
            """).stages(STAGES).sampleProbability(SAMPLE_PROBABILITY).run();
    }
}
