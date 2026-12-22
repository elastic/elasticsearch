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

import java.util.EnumSet;

/**
 * Golden tests for the {@link LogicalPlanOptimizer}.
 */
public class LogicalPlanOptimizerGoldenTests extends UnmappedGoldenTestCase {
    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public LogicalPlanOptimizerGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    private static final EnumSet<Stage> STAGES = EnumSet.of(Stage.LOGICAL_OPTIMIZATION);

    public void testLookupJoinNullMatchField() throws Exception {
        runTestsNullifyOnly("""
            FROM employees
            | EVAL language_code = does_not_exist :: INTEGER
            | LOOKUP JOIN languages_lookup ON language_code
            """, STAGES);
    }

    /**
     * The runtime {@code MATCH} on a column of the lookup index stays above the join and adds to {@code _score} there, so the
     * {@code _score} filter stays above the join with it to see that score.
     */
    public void testScoreFilterStaysAboveLookupJoinWithSearch() {
        runGoldenTest("""
            FROM employees METADATA _score
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | WHERE MATCH(TO_TEXT(language_name), "French") AND _score > 0
            """, STAGES);
    }

    /**
     * Without a search above the join, nothing adds to {@code _score} there, so the {@code _score} filter is still pushed below it.
     */
    public void testScoreFilterIsPushedBelowLookupJoinWithoutSearch() {
        runGoldenTest("""
            FROM employees METADATA _score
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | WHERE language_name == "French" AND _score > 0
            """, STAGES);
    }

    /**
     * Only the {@code _score} filter stays above the join with the search: the other filters on the left side are still pushed below
     * the join, and the filter on the lookup index is still copied into its side.
     */
    public void testOnlyScoreFilterStaysAboveLookupJoinWithSearch() {
        runGoldenTest("""
            FROM employees METADATA _score
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | WHERE MATCH(TO_TEXT(language_name), "French") AND _score > 0
                AND emp_no > 10003 AND gender == "M" AND language_name != "German"
            """, STAGES);
    }

    /**
     * Filters on the INLINE STATS groupings can be pushed below the join, but the runtime {@code MATCH} stays above it, so the
     * {@code _score} filter stays above with it to see that score. The filter on the other grouping is still pushed below.
     */
    public void testScoreFilterOnInlineStatsGroupingStaysAboveWithSearch() {
        runGoldenTest("""
            FROM employees METADATA _score
            | INLINE STATS c = COUNT(*) BY _score, gender
            | WHERE MATCH(TO_TEXT(first_name), "Georgi") AND _score > 0 AND gender == "M"
            """, STAGES);
    }

    public void testEnrichNullMatchField() throws Exception {
        runTestsNullifyOnly("""
            FROM employees
            | ENRICH languages ON does_not_exist
            """, STAGES);
    }

    public void testInlineStatsGroupByNullField() throws Exception {
        assumeTrue("requires INLINE STATS", EsqlCapabilities.Cap.INLINESTATS.isEnabled());
        runTestsNullifyOnly("""
            FROM employees
            | INLINE STATS s = MAX(salary) BY does_not_exist
            """, STAGES);
    }

    public void testInlineStatsFilterCopyReusesKeyCount() throws Exception {
        assumeTrue("requires INLINE STATS", EsqlCapabilities.Cap.INLINESTATS.isEnabled());
        runGoldenTest("""
            FROM employees
            | INLINE STATS k = COUNT(languages), m = MAX(salary) BY languages
            | WHERE m > 70000
            """, STAGES);
    }

    public void testDedupRewritesToLimitByOverAllColumns() throws Exception {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        runGoldenTest("""
            FROM employees
            | KEEP first_name, last_name
            | DEDUP
            """, STAGES);
    }

    public void testDedupCombinedWithLimit() throws Exception {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        runGoldenTest("""
            FROM employees
            | KEEP first_name, last_name
            | DEDUP
            | LIMIT 10
            """, STAGES);
    }

    public void testHistogramBucketAfterPerSeriesAggregation() throws Exception {
        builder("""
            TS exp_histo_sample
            | STATS count = COUNT(responseTime, bucket) BY bucket = BUCKET(responseTime, 42)
            """).stages(STAGES).since("esql_count_histogram_bucket").run();
    }

    public void testHistogramBucketAfterExplicitLastOverTime() throws Exception {
        builder("""
            TS exp_histo_sample
            | STATS count = COUNT(LAST_OVER_TIME(responseTime), bucket) BY bucket = BUCKET(responseTime, 42)
            """).stages(STAGES).since("esql_count_histogram_bucket").run();
    }

    public void testTDigestCastHistogramBucketAfterPerSeriesAggregation() throws Exception {
        builder("""
            TS exp_histo_sample
            | STATS count = COUNT(responseTime::tdigest, bucket) BY bucket = BUCKET(responseTime::tdigest, 42)
            """).stages(STAGES).since("esql_count_histogram_bucket").run();
    }

    public void testTDigestCastHistogramBucketAfterExplicitLastOverTime() throws Exception {
        builder("""
            TS exp_histo_sample
            | STATS count = COUNT(LAST_OVER_TIME(responseTime::tdigest), bucket) BY bucket = BUCKET(responseTime::tdigest, 42)
            """).stages(STAGES).since("esql_count_histogram_bucket").run();
    }
}
