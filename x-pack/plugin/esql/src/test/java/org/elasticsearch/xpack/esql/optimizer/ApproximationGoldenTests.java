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
        runGoldenTest("""
            SET approximation=true;
            FROM many_numbers
              | WHERE sv > 100
              | STATS COUNT()
            """, STAGES);
    }

    public void testSimpleApproximation() {
        runGoldenTest("""
            SET approximation={"rows": 10000};
            FROM many_numbers
              | STATS SUM(sv), MEDIAN(sv)
            """, STAGES);
    }

    public void testCommandsBeforeAndAfterStats() {
        runGoldenTest("""
            SET approximation={};
            FROM many_numbers
              | MV_EXPAND mv
              | EVAL plus_one = mv+1
              | STATS avg=AVG(plus_one)
              | EVAL avg_squared = avg*avg
            """, STAGES);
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
            """).stages(STAGES).since(ESQL_SUM_LONG_AS_DOUBLE).run();
    }

    public void testGroupedStats() {
        runGoldenTest("""
            SET approximation={"rows": 99999};
            FROM many_numbers
              | STATS COUNT(mv) BY mv
            """, STAGES);
    }

    public void testNoConfidenceInterval() {
        runGoldenTest("""
            SET approximation={"rows": 10000, "confidence_level": null};
            FROM many_numbers
              | STATS SUM(mv), COUNT(mv)
            """, STAGES);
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
            """).stages(STAGES).expectationChangesAt(ESQL_APPROXIMATION_LOOKUP_JOIN).run();
    }

    public void testFork() {
        assumeTrue("needs approximation fork", EsqlCapabilities.Cap.APPROXIMATION_FORK.isEnabled());
        runGoldenTest("""
            SET approximation=true;
            FROM many_numbers
              | FORK (WHERE sv <= 100 | STATS count = COUNT())
                     (WHERE sv >= 100 | STATS count = COUNT(), sum = SUM(sv))
            """, STAGES);
    }

    public void testTimeSeries() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        builder("""
            SET approximation={"rows": 10000};
            TS many_series
              | STATS s = SUM(RATE(requests)), a = AVG(LAST_OVER_TIME(value)) BY group, TBUCKET(1 hour)
            """).stages(STAGES).since(ESQL_APPROXIMATION_TIME_SERIES).run();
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
            """).stages(STAGES).since(ESQL_APPROXIMATION_TIME_SERIES).singleConcreteIndex().run();
    }

    // Regression for local-stage pruning of _fork sort key — see PruneConstantSortKeysFromOrderBy.
    public void testForkWithStatsInJustOneBranch() {
        assumeTrue("needs approximation fork", EsqlCapabilities.Cap.APPROXIMATION_FORK.isEnabled());
        runGoldenTest("""
            SET approximation={"rows":10000};
            FROM many_numbers
              | FORK (STATS count = COUNT())
                     (KEEP sv)
              | SORT _fork, sv
              | LIMIT 5
            """, STAGES);
    }
}
