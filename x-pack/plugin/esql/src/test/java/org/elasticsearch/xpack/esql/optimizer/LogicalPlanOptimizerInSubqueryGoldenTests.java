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
import org.elasticsearch.xpack.esql.expression.function.aggregate.DimensionValues;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;

import java.util.EnumSet;
import java.util.Map;

/**
 * Captures the analyzed and logically-optimized plans for IN/NOT IN subquery scenarios.
 */
public class LogicalPlanOptimizerInSubqueryGoldenTests extends GoldenTestCase {

    private static final String PACK_DIMS_AGG = "pack_dims_agg";
    private static final String ESQL_SUM_LONG_OVERFLOW_FIX = "esql_sum_long_overflow_fix";

    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public LogicalPlanOptimizerInSubqueryGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    private static final EnumSet<Stage> STAGES = EnumSet.of(Stage.ANALYSIS, Stage.LOGICAL_OPTIMIZATION);

    public void testDisjunctiveInSubqueryAtTopLevel() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | KEEP emp_no) OR salary > 50000
            """, STAGES);
    }

    public void testDisjunctiveInSubqueryInsideFromSubquery() {
        runGoldenTest("""
            FROM employees,
                 (FROM employees | WHERE emp_no IN (FROM employees | KEEP emp_no) OR salary > 50000 | KEEP emp_no)
            """, STAGES);
    }

    public void testDisjunctiveNotInSubqueryInsideFromSubquery() {
        runGoldenTest("""
            FROM employees,
                 (FROM employees | WHERE emp_no NOT IN (FROM employees | KEEP emp_no) OR salary > 50000 | KEEP emp_no)
            """, STAGES);
    }

    public void testNestedDisjunctiveInSubqueries() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (
                FROM employees
                | WHERE salary IN (FROM employees | KEEP salary) OR languages > 2
                | KEEP emp_no
              ) OR salary > 50000
            """, STAGES);
    }

    public void testDisjunctiveInSubqueryWithFork() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | KEEP emp_no) OR salary > 50000
            | FORK (WHERE emp_no > 10000) (WHERE emp_no < 10050)
            """, STAGES);
    }

    public void testSortWithLimitInSubqueryIsAllowed() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | SORT emp_no | LIMIT 5 | KEEP emp_no)
            """, STAGES);
    }

    public void testStatsWithSortLimitInSubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | STATS m = MAX(emp_no) BY languages | SORT m | LIMIT 3 | KEEP m)
            """, STAGES);
    }

    public void testMultipleFiltersInSubqueryCombined() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | WHERE salary > 50000 | WHERE languages > 2 | KEEP emp_no)
            """, STAGES);
    }

    public void testCombineDisjunctionsInsideInSubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | WHERE salary == 50000 or salary == 10000 | KEEP emp_no)
            """, STAGES);
    }

    // The grouping key `cluster` is a time-series dimension, so TranslateTimeSeriesAggregate rewrites it to either
    // DIMENSIONVALUES (when the negotiated cluster version supports `dimension_values`) or VALUES (when it does not).
    // These tests characterize the DIMENSIONVALUES form, so their builder chains declare the corresponding lower bound.
    // At `pack_dims_agg` the PackDims node folds into the TimeSeriesAggregate as PACKDIMSAGG, so that older shape lives in
    // [before_pack_dims_agg].
    public void testTsRateWithInSubquery() {
        builder("""
            TS k8s
            | WHERE cluster IN (TS k8s
                               | STATS m = max(rate(network.total_bytes_in)) BY cluster
                               | KEEP cluster)
            | STATS max_rate = max(rate(network.total_bytes_in)) BY cluster
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testTsRateWithNotInSubquery() {
        builder("""
            TS k8s
            | WHERE cluster NOT IN (TS k8s
                                   | STATS m = max(rate(network.total_bytes_in)) BY cluster
                                   | KEEP cluster)
            | STATS max_rate = max(rate(network.total_bytes_in)) BY cluster
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    // The outer TS pipeline groups BY WITHOUT(...), so the WITHOUT-bearing TimeSeriesAggregate sits directly
    // above the SemiJoin produced by the IN subquery. Before the TranslateTimeSeriesWithout fix the rule lowered
    // WITHOUT into a _timeseries metadata attribute by descending into every EsRelation under the aggregate's
    // child, without excluding the right-hand side of the SemiJoin, injecting the lowered _timeseries attribute
    // into the subquery (RHS) relation as well. After the fix only the main (left) relation carries _timeseries;
    // the subquery relation keeps just its own _tsid. The SUM overflow fix is this query's floor; `pack_dims_agg` is its newer boundary.
    public void testTsWithoutAndRateWithInSubquery() {
        assumeTrue("Requires WITHOUT grouping support", EsqlCapabilities.Cap.ESQL_WITHOUT_GROUPING.isEnabled());
        builder("""
            TS k8s
            | WHERE cluster IN (TS k8s
                               | STATS m = max(rate(network.total_bytes_in)) BY cluster
                               | KEEP cluster)
            | STATS total_cost = sum(network.cost) BY WITHOUT(pod, region)
            """).stages(STAGES).since(Sum.ESQL_SUM_LONG_OVERFLOW_FIX).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testTsWithoutAndRateWithNotInSubquery() {
        assumeTrue("Requires WITHOUT grouping support", EsqlCapabilities.Cap.ESQL_WITHOUT_GROUPING.isEnabled());
        builder("""
            TS k8s
            | WHERE cluster NOT IN (TS k8s
                                   | STATS m = max(rate(network.total_bytes_in)) BY cluster
                                   | KEEP cluster)
            | STATS total_cost = sum(network.cost) BY WITHOUT(pod, region)
            """).stages(STAGES).since(Sum.ESQL_SUM_LONG_OVERFLOW_FIX).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testMultipleTsSubqueriesInsideInSubquery() {
        builder("""
            TS k8s
            | WHERE cluster IN (FROM
                                   (TS k8s
                                    | STATS max_bytes = max(to_long(network.total_bytes_in)) BY cluster
                                    | WHERE max_bytes > 10500
                                    | KEEP cluster),
                                   (TS k8s
                                    | STATS max_bytes = max(to_long(network.total_bytes_in)) BY cluster
                                    | WHERE max_bytes < 8000
                                    | KEEP cluster)
                               )
            | STATS max_bytes = max(to_long(network.total_bytes_in)) BY cluster
            | SORT cluster
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testMultipleTsSubqueriesInsideNotInSubquery() {
        builder("""
            TS k8s
            | WHERE cluster NOT IN (FROM
                                       (TS k8s
                                        | STATS max_bytes = max(to_long(network.total_bytes_in)) BY cluster
                                        | WHERE max_bytes > 10500
                                        | KEEP cluster),
                                       (TS k8s
                                        | STATS max_bytes = max(to_long(network.total_bytes_in)) BY cluster
                                        | WHERE max_bytes < 8000
                                        | KEEP cluster)
                                   )
            | STATS max_bytes = max(to_long(network.total_bytes_in)) BY cluster
            | SORT cluster
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    // -- PropagateEmptyRelation through SEMI / ANTI / MARK join tests --

    public void testPropagateEmptyRelationThroughSemiJoin() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | KEEP emp_no) AND false
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughAntiJoin() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no NOT IN (FROM employees | KEEP emp_no) AND false
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughMarkJoin() {
        runGoldenTest("""
            FROM employees
            | WHERE false
            | WHERE emp_no > 0 OR emp_no IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughSemiJoinWithEmptySubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | WHERE false | KEEP emp_no)
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughAntiJoinWithEmptySubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no NOT IN (FROM employees | WHERE false | KEEP emp_no)
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughMarkJoinWithEmptySubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no > 0 OR emp_no IN (FROM employees | WHERE false | KEEP emp_no)
            """, STAGES);
    }

    // Both sides empty: left becomes LocalRelation(EMPTY) via PruneFilters(WHERE false), right via WHERE false in subquery.

    public void testPropagateEmptyRelationThroughSemiJoinBothSidesEmpty() {
        runGoldenTest("""
            FROM employees
            | WHERE false
            | WHERE emp_no IN (FROM employees | WHERE false | KEEP emp_no)
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughAntiJoinBothSidesEmpty() {
        runGoldenTest("""
            FROM employees
            | WHERE false
            | WHERE emp_no NOT IN (FROM employees | WHERE false | KEEP emp_no)
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughMarkJoinBothSidesEmpty() {
        runGoldenTest("""
            FROM employees
            | WHERE false
            | WHERE emp_no > 0 OR emp_no NOT IN (FROM employees | WHERE false | KEEP emp_no)
            """, STAGES);
    }

    // Empty left side cascading through downstream operators

    public void testPropagateEmptyRelationThroughSemiJoinWithKeep() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | KEEP emp_no) AND false
            | KEEP emp_no, first_name
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughSemiJoinWithStats() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | KEEP emp_no) AND false
            | STATS cnt = COUNT(*)
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughAntiJoinWithKeep() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no NOT IN (FROM employees | KEEP emp_no) AND false
            | KEEP emp_no, first_name
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughAntiJoinWithStats() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no NOT IN (FROM employees | KEEP emp_no) AND false
            | STATS cnt = COUNT(*)
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughMarkJoinWithKeep() {
        runGoldenTest("""
            FROM employees
            | WHERE false
            | WHERE emp_no > 0 OR emp_no IN (FROM employees | KEEP emp_no)
            | KEEP emp_no
            """, STAGES);
    }

    public void testPropagateEmptyRelationThroughMarkJoinWithStats() {
        runGoldenTest("""
            FROM employees
            | WHERE false
            | WHERE emp_no > 0 OR emp_no IN (FROM employees | KEEP emp_no)
            | STATS cnt = COUNT(*)
            """, STAGES);
    }

    // -- IN subquery combined with LOOKUP JOIN --

    public void testInSubqueryWithLimitFollowedByLookupJoin() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | SORT emp_no | LIMIT 3 | KEEP emp_no)
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            """, STAGES);
    }

    /**
     * The {@code LOOKUP JOIN _coordinator:} stays in the subquery and the full-text filter stays on the main query, above the IN.
     */
    public void testFullTextFilterAboveInSubqueryWithCoordinatorLookupJoin() {
        runGoldenTest("""
            FROM books
            | WHERE book_no IN (
                FROM books
                | EVAL language_code = year % 4
                | LOOKUP JOIN _coordinator:languages_lookup ON language_code
                | WHERE language_name == "English"
                | KEEP book_no
              )
            | WHERE MATCH(author, "Faulkner")
            """, STAGES);
    }

    // -- IN / NOT IN subqueries referencing views --

    public void testInSubqueryReferencingView() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM emps_view)
            | KEEP emp_no, first_name
            """, STAGES, Map.of("emps_view", "FROM employees | KEEP emp_no"));
    }

    public void testNotInSubqueryReferencingView() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no NOT IN (FROM emps_view)
            | KEEP emp_no
            """, STAGES, Map.of("emps_view", "FROM employees | WHERE salary > 50000 | KEEP emp_no"));
    }

    public void testInSubqueryReferencingViewWithInSubqueryInDefinition() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM filtered_emps)
            | KEEP emp_no
            """, STAGES, Map.of("filtered_emps", "FROM employees | WHERE emp_no IN (FROM employees | KEEP emp_no) | KEEP emp_no"));
    }

    public void testInSubqueryReferencingViewWithSortLimit() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM sorted_emps)
            | KEEP emp_no
            """, STAGES, Map.of("sorted_emps", "FROM employees | SORT emp_no | LIMIT 5 | KEEP emp_no"));
    }

    public void testDisjunctiveInSubqueryReferencingView() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM emps_view) OR salary > 50000
            | KEEP emp_no
            """, STAGES, Map.of("emps_view", "FROM employees | KEEP emp_no"));
    }

    public void testMainFromAndNotInSubqueryEachReferenceMultipleViewSubqueries() {
        runGoldenTest(
            """
                FROM (FROM main_view_a | KEEP emp_no), (FROM main_view_b | KEEP emp_no)
                | WHERE emp_no NOT IN (FROM (FROM in_view_a | KEEP emp_no), (FROM in_view_b | KEEP emp_no) | KEEP emp_no)
                """,
            STAGES,
            Map.of(
                "main_view_a",
                "FROM employees | KEEP emp_no",
                "main_view_b",
                "FROM employees | WHERE salary > 50000 | KEEP emp_no",
                "in_view_a",
                "FROM employees | KEEP emp_no",
                "in_view_b",
                "FROM employees | WHERE salary > 60000 | KEEP emp_no"
            )
        );
    }

    // -- IN subquery inside CASE, COALESCE, IS [NOT] NULL in WHERE --

    public void testInSubqueryInCaseWhen() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no IN (FROM employees | KEEP emp_no), true, false)
            """, STAGES);
    }

    public void testNotInSubqueryInCaseWhen() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no NOT IN (FROM employees | KEEP emp_no), true, false)
            """, STAGES);
    }

    public void testInSubqueryInCoalesce() {
        runGoldenTest("""
            FROM employees
            | WHERE COALESCE(emp_no IN (FROM employees | KEEP emp_no), false)
            """, STAGES);
    }

    public void testInSubqueryInIsNotNull() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no IN (FROM employees | KEEP emp_no)) IS NOT NULL
            """, STAGES);
    }

    public void testInSubqueryInIsNull() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no IN (FROM employees | KEEP emp_no)) IS NULL
            """, STAGES);
    }

    public void testCaseWithConjunctiveInSubqueries() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no IN (FROM employees | KEEP emp_no) AND languages IN (FROM employees | KEEP languages), true, false)
            """, STAGES);
    }

    public void testCaseWithMixedConjunctiveDisjunctiveInSubqueries() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no IN (FROM employees | KEEP emp_no) AND (salary > 50000 OR languages IN (FROM employees | KEEP languages)),
                         true, false)
            """, STAGES);
    }

    public void testIsNotNullWithDisjunctiveInSubqueries() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no IN (FROM employees | KEEP emp_no) OR languages IN (FROM employees | KEEP languages)) IS NOT NULL
            """, STAGES);
    }

    public void testIsNullWithConjunctiveInSubqueries() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no IN (FROM employees | KEEP emp_no) AND languages IN (FROM employees | KEEP languages)) IS NULL
            """, STAGES);
    }

    public void testCoalesceWithDisjunctiveInSubqueries() {
        runGoldenTest("""
            FROM employees
            | WHERE COALESCE(emp_no IN (FROM employees | KEEP emp_no) OR languages IN (FROM employees | KEEP languages), false)
            """, STAGES);
    }

    public void testCoalesceWithConjunctiveInSubqueries() {
        runGoldenTest("""
            FROM employees
            | WHERE COALESCE(emp_no IN (FROM employees | KEEP emp_no), languages IN (FROM employees | KEEP languages), false)
            """, STAGES);
    }

    public void testCoalesceInSubqueryAsSecondArg() {
        runGoldenTest("""
            FROM employees
            | WHERE COALESCE(null, emp_no IN (FROM employees | KEEP emp_no))
            """, STAGES);
    }

    public void testCaseMixingCoalesceAndIsNotNull() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(COALESCE(emp_no IN (FROM employees | KEEP emp_no), false)
                         AND (languages IN (FROM employees | KEEP languages)) IS NOT NULL,
                         true, false)
            """, STAGES);
    }

    public void testDisjunctiveIsNotNullAndCoalesceCase() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no IN (FROM employees | KEEP emp_no) AND languages IN (FROM employees | KEEP languages)) IS NOT NULL
              OR COALESCE(CASE(salary IN (FROM employees | KEEP salary), true, false), false)
            """, STAGES);
    }

    public void testConjunctiveWithCoalesceDisjunctionAndIsNull() {
        runGoldenTest("""
            FROM employees
            | WHERE salary > 50000
              AND COALESCE(emp_no IN (FROM employees | KEEP emp_no) OR languages IN (FROM employees | KEEP languages), false)
              AND (salary IN (FROM employees | KEEP salary)) IS NULL
            """, STAGES);
    }

    public void testCaseInSubqueryAndBareInSubqueryWithAnd() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no IN (FROM employees | KEEP emp_no), true, false)
              AND salary > 50000
              AND languages IN (FROM employees | KEEP languages)
            """, STAGES);
    }

    public void testCaseInSubqueryAndBareInSubqueryWithOr() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no IN (FROM employees | KEEP emp_no), true, false)
              OR salary > 50000
              OR languages IN (FROM employees | KEEP languages)
            """, STAGES);
    }

    public void testCaseInSubqueryAndOrWithBareIn() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no IN (FROM employees | KEEP emp_no), true, false)
              AND (salary > 50000 OR languages IN (FROM employees | KEEP languages))
            """, STAGES);
    }

    public void testInSubqueryNestedInCaseAndEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no IN (FROM employees | KEEP emp_no), "yes", "no") == "yes"
            """, STAGES);
    }

    public void testInSubqueryNestedInCaseCoalesceAndNotEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE COALESCE(CASE(emp_no IN (FROM employees | KEEP emp_no), "yes", null), "no") != "yes"
            """, STAGES);
    }

    // IN subquery as input to == / != in WHERE.

    public void testInSubqueryInEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no IN (FROM employees | KEEP emp_no)) == true
            """, STAGES);
    }

    public void testInSubqueryInNotEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no IN (FROM employees | KEEP emp_no)) != false
            """, STAGES);
    }

    public void testNotInSubqueryInEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no NOT IN (FROM employees | KEEP emp_no)) == true
            """, STAGES);
    }

    public void testInSubqueryOnRightHandSideOfEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE true == (emp_no IN (FROM employees | KEEP emp_no))
            """, STAGES);
    }

    public void testInSubqueriesOnBothSidesOfEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no IN (FROM employees | KEEP emp_no)) == (languages IN (FROM employees | KEEP languages))
            """, STAGES);
    }

    public void testInSubqueryInEqualsWithBareInSubqueryConjunct() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no IN (FROM employees | KEEP emp_no)) == true
              AND languages IN (FROM employees | KEEP languages)
            """, STAGES);
    }

    public void testInSubqueryInEqualsInsideOr() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no IN (FROM employees | KEEP emp_no)) == true OR salary > 50000
            """, STAGES);
    }

    public void testInSubqueryInEqualsNestedInCase() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE((emp_no IN (FROM employees | KEEP emp_no)) == true, true, false)
            """, STAGES);
    }

    public void testInSubqueryDeeplyNestedInExpressionsWithKeyword() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no IN (FROM employees | KEEP emp_no), "A", "B") == "A"
              AND COALESCE(CASE(languages IN (FROM employees | KEEP languages), "X", null), "Y") != "Z"
              AND TO_STRING((salary IN (FROM employees | KEEP salary)) IS NULL) == "false"
            """, STAGES);
    }

    public void testInSubqueryDeeplyNestedInExpressionsWithBoolean() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no IN (FROM employees | KEEP emp_no), true, false) == true
              AND COALESCE(languages IN (FROM employees | KEEP languages), false) != true
              AND ((salary IN (FROM employees | KEEP salary)) IS NULL) == false
              AND ((languages IN (FROM employees | KEEP languages)) IS NOT NULL) != false
            """, STAGES);
    }

    // -- multi-column IN / NOT IN subqueries: WHERE (field1, field2) IN (subquery) --

    public void testMultiColumnInSubqueryAtTopLevel() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) IN (FROM employees | KEEP emp_no, languages)
            """, STAGES);
    }

    public void testMultiColumnNotInSubqueryAtTopLevel() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) NOT IN (FROM employees | KEEP emp_no, languages)
            """, STAGES);
    }

    public void testDisjunctiveMultiColumnInSubqueryAtTopLevel() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) IN (FROM employees | KEEP emp_no, languages) OR salary > 50000
            """, STAGES);
    }

    public void testDisjunctiveMultiColumnInSubqueryInsideFromSubquery() {
        runGoldenTest("""
            FROM employees,
                 (FROM employees | WHERE (emp_no, languages) IN (FROM employees | KEEP emp_no, languages) OR salary > 50000 | KEEP emp_no)
            """, STAGES);
    }

    public void testDisjunctiveMultiColumnNotInSubqueryInsideFromSubquery() {
        runGoldenTest("""
            FROM employees,
                 (FROM employees
                  | WHERE (emp_no, languages) NOT IN (FROM employees | KEEP emp_no, languages) OR salary > 50000
                  | KEEP emp_no)
            """, STAGES);
    }

    public void testNestedDisjunctiveMultiColumnInSubqueries() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) IN (
                FROM employees
                | WHERE (salary, languages) IN (FROM employees | KEEP salary, languages) OR languages > 2
                | KEEP emp_no, languages
              ) OR salary > 50000
            """, STAGES);
    }

    public void testDisjunctiveMultiColumnInSubqueryWithFork() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) IN (FROM employees | KEEP emp_no, languages) OR salary > 50000
            | FORK (WHERE emp_no > 10000) (WHERE emp_no < 10050)
            """, STAGES);
    }

    public void testSortWithLimitInMultiColumnInSubqueryIsAllowed() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) IN (FROM employees | SORT emp_no | LIMIT 5 | KEEP emp_no, languages)
            """, STAGES);
    }

    public void testStatsWithSortLimitInMultiColumnInSubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) IN (FROM employees | STATS m = MAX(emp_no) BY languages | SORT m | LIMIT 3 | KEEP m, languages)
            """, STAGES);
    }

    public void testMultipleFiltersInMultiColumnInSubqueryCombined() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) IN (FROM employees | WHERE salary > 50000 | WHERE languages > 2 | KEEP emp_no, languages)
            """, STAGES);
    }

    public void testCombineDisjunctionsInsideMultiColumnInSubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) IN (FROM employees | WHERE salary == 50000 or salary == 10000 | KEEP emp_no, languages)
            """, STAGES);
    }

    public void testMultiColumnInSubqueryReferencingView() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) IN (FROM emps_view)
            | KEEP emp_no, first_name
            """, STAGES, Map.of("emps_view", "FROM employees | KEEP emp_no, languages"));
    }

    public void testMultiColumnNotInSubqueryReferencingView() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, languages) NOT IN (FROM emps_view)
            | KEEP emp_no
            """, STAGES, Map.of("emps_view", "FROM employees | WHERE salary > 50000 | KEEP emp_no, languages"));
    }

    // -- multi-column IN subquery inside CASE, COALESCE, IS [NOT] NULL in WHERE --

    public void testMultiColumnInSubqueryInCase() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE((emp_no, languages) IN (FROM employees | KEEP emp_no, languages), true, false)
            """, STAGES);
    }

    public void testMultiColumnNotInSubqueryInCase() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE((emp_no, languages) NOT IN (FROM employees | KEEP emp_no, languages), true, false)
            """, STAGES);
    }

    public void testMultiColumnInSubqueryInCoalesce() {
        runGoldenTest("""
            FROM employees
            | WHERE COALESCE((emp_no, languages) IN (FROM employees | KEEP emp_no, languages), false)
            """, STAGES);
    }

    public void testMultiColumnInSubqueryInIsNotNull() {
        runGoldenTest("""
            FROM employees
            | WHERE ((emp_no, languages) IN (FROM employees | KEEP emp_no, languages)) IS NOT NULL
            """, STAGES);
    }

    public void testMultiColumnInSubqueryInIsNull() {
        runGoldenTest("""
            FROM employees
            | WHERE ((emp_no, languages) IN (FROM employees | KEEP emp_no, languages)) IS NULL
            """, STAGES);
    }

    public void testMultiColumnInSubqueryNestedInCaseAndEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE((emp_no, languages) IN (FROM employees | KEEP emp_no, languages), "yes", "no") == "yes"
            """, STAGES);
    }

    public void testMultiColumnInSubqueryNestedInCoalesceAndNotEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE COALESCE((emp_no, languages) IN (FROM employees | KEEP emp_no, languages), false) != false
            """, STAGES);
    }

    public void testComplexBooleanWithMultiColumnInSubqueryInExpressions() {
        runGoldenTest("""
            FROM employees
            | WHERE (salary > 50000 AND (((emp_no, languages) IN (FROM employees | KEEP emp_no, languages)) IS NULL))
              OR (((salary, languages) IN (FROM employees | KEEP salary, languages)) IS NOT NULL AND languages < 5)
            """, STAGES);
    }

    public void testMultiColumnInSubqueryInEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE ((emp_no, languages) IN (FROM employees | KEEP emp_no, languages)) == true
            """, STAGES);
    }

    public void testMultiColumnInSubqueryInNotEquals() {
        runGoldenTest("""
            FROM employees
            | WHERE ((emp_no, languages) IN (FROM employees | KEEP emp_no, languages)) != false
            """, STAGES);
    }

    public void testMultiColumnInSubqueryInEqualsInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = ((emp_no, languages) IN (FROM employees | KEEP emp_no, languages)) == true
            """, STAGES);
    }

    public void testMultiColumnInSubqueryInEqualsInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE ((emp_no, languages) IN (FROM employees | KEEP emp_no, languages)) == true
            """, STAGES);
    }

    public void testMultiColumnInSubqueryInEqualsInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE ((emp_no, languages) IN (FROM employees | KEEP emp_no, languages)) == true
            """, STAGES);
    }

    public void testCaseWithSingleColumnInSubqueryEqualsCoalesceWithMultiColumnInSubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE CASE(emp_no IN (FROM employees | KEEP emp_no), true, false)
                 == COALESCE((emp_no, languages) IN (FROM employees | KEEP emp_no, languages), false)
            """, STAGES);
    }

    // -- IN subquery inside EVAL --

    public void testInSubqueryInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = emp_no IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testNotInSubqueryInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = emp_no NOT IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testConstantInSubqueryInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = 10001 IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testInSubqueryWithMultipleFieldsInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL a = 1, m = emp_no IN (FROM employees | KEEP emp_no), b = salary
            """, STAGES);
    }

    public void testInSubqueryReferencingAnotherAttributeInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL a = emp_no + 1, m = a IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testInSubqueryInEvalAndReferencedInWhere() {
        runGoldenTest("""
            FROM employees
            | EVAL m = emp_no IN (FROM employees | KEEP emp_no)
            | WHERE m
            """, STAGES);
    }

    public void testInSubqueryEvalFieldRenamed() {
        runGoldenTest("""
            FROM employees
            | EVAL matches = emp_no IN (FROM employees | KEEP emp_no)
            | RENAME matches AS renamed_matches
            """, STAGES);
    }

    public void testInSubqueryEvalFieldDropped() {
        // validate pruneUnusedMarkJoin in PruneColumns
        runGoldenTest("""
            FROM employees
            | EVAL matches = emp_no IN (FROM employees | KEEP emp_no)
            | DROP matches
            """, STAGES);
    }

    public void testInSubqueryInEvalWithKeep() {
        runGoldenTest("""
            FROM employees
            | EVAL matches = emp_no IN (FROM employees | KEEP emp_no)
            | KEEP emp_no
            """, STAGES);
    }

    public void testCaseWithInSubqueryInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = CASE(emp_no IN (FROM employees | KEEP emp_no), "yes", "no")
            """, STAGES);
    }

    public void testCoalesceWithInSubqueryInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = COALESCE(emp_no IN (FROM employees | KEEP emp_no), false)
            """, STAGES);
    }

    public void testIsNullOfInSubqueryInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = (emp_no IN (FROM employees | KEEP emp_no)) IS NULL
            """, STAGES);
    }

    public void testInSubqueryInEqualsInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = (emp_no IN (FROM employees | KEEP emp_no)) == true
            """, STAGES);
    }

    public void testInSubqueryInNotEqualsInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = (emp_no IN (FROM employees | KEEP emp_no)) != false
            """, STAGES);
    }

    /**
     * The {@code ==} operand's left-hand side is an alias produced by an earlier field of the same EVAL, so the
     * resolver must split the EVAL to bring {@code a} into scope below the MarkJoin.
     */
    public void testInSubqueryInEqualsInEvalReferencingPrecedingField() {
        runGoldenTest("""
            FROM employees
            | EVAL a = emp_no + 1, m = (a IN (FROM employees | KEEP emp_no)) == true
            """, STAGES);
    }

    public void testDisjunctiveInSubqueriesInEvalOnOneField() {
        runGoldenTest("""
            FROM employees
            | EVAL m = emp_no IN (FROM employees | KEEP emp_no) OR emp_no IN (FROM employees | WHERE salary > 50000 | KEEP emp_no)
            """, STAGES);
    }

    public void testInSubqueryInEvalReferencingView() {
        runGoldenTest("""
            FROM employees
            | EVAL m = emp_no IN (FROM emps_view)
            """, STAGES, Map.of("emps_view", "FROM employees | KEEP emp_no"));
    }

    public void testInSubqueryInEvalInsideViewDefinition() {
        runGoldenTest("""
            FROM marked_emps
            | KEEP emp_no, m
            """, STAGES, Map.of("marked_emps", "FROM employees | EVAL m = emp_no IN (FROM employees | KEEP emp_no)"));
    }

    public void testInTsSubqueryInEval() {
        builder("""
            TS k8s
            | EVAL m = cluster IN (TS k8s | STATS m = max(rate(network.total_bytes_in)) BY cluster | KEEP cluster)
            | STATS max_bytes = max(to_long(network.total_bytes_in)) BY cluster, m
            | SORT cluster
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testMultiColumnInTsSubqueryInEval() {
        builder("""
            TS k8s
            | EVAL m = (pod, cluster) IN (TS k8s | STATS m = max(rate(network.total_bytes_in)) BY pod, cluster | KEEP pod, cluster)
            | STATS max_bytes = max(to_long(network.total_bytes_in)) BY pod, cluster, m
            | SORT pod, cluster
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testInRowSubqueryInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = emp_no IN (ROW emp_no = 1)
            """, STAGES);
    }

    public void testMultiColumnInRowSubqueryInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = (emp_no, languages) IN (ROW emp_no = 1, languages = 2)
            """, STAGES);
    }

    public void testMultiColumnInSubqueryNestedInCaseInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = CASE((emp_no, languages) IN (FROM employees | KEEP emp_no, languages), true, false)
            """, STAGES);
    }

    public void testMultiColumnInSubqueryNestedInCoalesceInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = COALESCE((emp_no, languages) IN (FROM employees | KEEP emp_no, languages), false)
            """, STAGES);
    }

    public void testMultiColumnInSubqueryNestedInIsNullInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = ((emp_no, languages) IN (FROM employees | KEEP emp_no, languages)) IS NULL
            """, STAGES);
    }

    public void testMultiColumnInSubqueryNestedInIsNotNullInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = ((emp_no, languages) IN (FROM employees | KEEP emp_no, languages)) IS NOT NULL
            """, STAGES);
    }

    public void testInSubqueryInEvalInsideNestedSubqueryPlan() {
        runGoldenTest("""
             FROM employees
             | WHERE emp_no IN (
                 FROM employees
                 | EVAL m = emp_no IN (FROM employees | KEEP emp_no)
                 | WHERE m
                 | KEEP emp_no
               )
            """, STAGES);
    }

    // -- EVAL IN subquery: name-collision --

    public void testInSubqueryInEvalNameCollisionInterveningAlias() {
        assumeTrue("Requires IN subquery in EVAL support", EsqlCapabilities.Cap.EVAL_IN_SUBQUERY.isEnabled());
        runGoldenTest("""
            FROM employees
            | EVAL a = emp_no + 10000, z = a * 2, a = salary IN (FROM employees | KEEP salary)
            """, STAGES);
    }

    public void testInSubqueryInEvalNameCollisionNoInterveningField() {
        assumeTrue("Requires IN subquery in EVAL support", EsqlCapabilities.Cap.EVAL_IN_SUBQUERY.isEnabled());
        runGoldenTest("""
            FROM employees
            | EVAL a = emp_no + 10000, a = salary IN (FROM employees | KEEP salary)
            """, STAGES);
    }

    public void testInSubqueryInEvalNameCollisionBothInSubquery() {
        assumeTrue("Requires IN subquery in EVAL support", EsqlCapabilities.Cap.EVAL_IN_SUBQUERY.isEnabled());
        runGoldenTest("""
            FROM employees
            | EVAL a = emp_no IN (FROM employees | KEEP emp_no), a = salary IN (FROM employees | KEEP salary)
            """, STAGES);
    }

    // -- IN subquery in STATS WHERE (per-aggregate) filters --

    public void testInSubqueryInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testNotInSubqueryInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE emp_no NOT IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testInSubqueryInStatsWhereWithGrouping() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no) BY languages
            """, STAGES);
    }

    public void testInSubqueryInStatsWhereMultipleAggs() {
        // AVG's surrogate builds a Sum, which swaps its long-overflow literal at esql_sum_long_overflow_fix, so the optimized plan
        // forks there.
        builder("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no),
                    avg_salary = AVG(salary) WHERE languages IN (FROM employees | KEEP languages)
              BY gender
            """).stages(STAGES).expectationChangesAt(ESQL_SUM_LONG_OVERFLOW_FIX).run();
    }

    /**
     * Two aggregates filtered by the textually identical IN subquery: each still gets its own MarkJoin and mark attribute — the marks
     * share a name but have distinct ids and each aggregate filter references its own.
     */
    public void testInSubqueryInStatsWhereTwoAggsSameSubquery() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no),
                    mx = MAX(salary) WHERE emp_no IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testConstantInSubqueryInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE 10001 IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testInSubqueryInStatsWhereAndPredicate() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no) AND salary > 50000
            """, STAGES);
    }

    public void testInSubqueryInStatsWhereOrPredicate() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no) OR salary > 50000
            """, STAGES);
    }

    public void testCaseInSubqueryInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE CASE(emp_no IN (FROM employees | KEEP emp_no), true, false)
            """, STAGES);
    }

    public void testCoalesceInSubqueryInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE COALESCE(emp_no IN (FROM employees | KEEP emp_no), false)
            """, STAGES);
    }

    public void testIsNullInSubqueryInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE (emp_no IN (FROM employees | KEEP emp_no)) IS NULL
            """, STAGES);
    }

    public void testIsNotNullInSubqueryInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE (emp_no IN (FROM employees | KEEP emp_no)) IS NOT NULL
            """, STAGES);
    }

    public void testInSubqueryInEqualsInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE (emp_no IN (FROM employees | KEEP emp_no)) == true
            """, STAGES);
    }

    public void testInSubqueryInNotEqualsInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE (emp_no IN (FROM employees | KEEP emp_no)) != false
            """, STAGES);
    }

    public void testInSubqueryInEqualsInStatsWhereWithGrouping() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE (emp_no IN (FROM employees | KEEP emp_no)) == true BY languages
            """, STAGES);
    }

    public void testStatsWhereInSubqueryInsideSubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE salary IN (FROM employees | STATS s = MAX(salary) WHERE languages IN (FROM employees | KEEP languages))
            """, STAGES);
    }

    public void testInSubqueryInWhereAndStatsWhere() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | KEEP emp_no)
            | STATS cnt = COUNT(*) WHERE languages IN (FROM employees | KEEP languages)
            """, STAGES);
    }

    public void testInSubqueryInStatsWhereWithLimitInSubquery() {
        // Test TimeSeriesAggregate.postAnalysisVerification: a LIMIT (or SORT etc.) inside an IN subquery Before A TimeSeriesAggregate
        // should not fail the commands-before-aggregation check.
        builder("""
            TS k8s
            | STATS mx = MAX(network.bytes_in)
              WHERE cluster IN (FROM employees | EVAL env = "qa" | KEEP env | LIMIT 1)
              BY cluster
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testInSubqueryInStatsWhereReferencingView() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE emp_no IN (FROM emps_view | KEEP emp_no)
            """, STAGES, Map.of("emps_view", "FROM employees | KEEP emp_no"));
    }

    public void testViewContainingInSubqueryInStatsWhere() {
        runGoldenTest(
            """
                FROM stats_view
                | WHERE cnt IN (FROM where_counts | KEEP cnt)
                | EVAL doubled_cnt = cnt * 2
                | STATS view_rows = COUNT(*) WHERE cnt IN (FROM stats_counts | KEEP cnt),
                        max_doubled = MAX(doubled_cnt)
                """,
            STAGES,
            Map.of(
                "emps_view",
                "FROM employees | KEEP emp_no",
                "stats_view",
                "FROM employees | STATS cnt = COUNT(*) WHERE emp_no IN (FROM emps_view | KEEP emp_no)",
                "where_counts",
                "FROM employees | STATS cnt = COUNT(*)",
                "stats_counts",
                "FROM employees | STATS cnt = COUNT(*)"
            )
        );
    }

    public void testStatsWhereRowInSubquery() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE emp_no IN (ROW a = 1 | KEEP a)
            """, STAGES);
    }

    public void testStatsWhereTsInSubquery() {
        builder("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE gender IN (TS k8s
                                                    | STATS max(rate(network.total_bytes_in)) BY cluster
                                                    | KEEP cluster)
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testStatsWhereMultiColumnRowInSubquery() {
        runGoldenTest("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE (emp_no, salary) IN (ROW a = 1, b = 2 | KEEP a, b)
            """, STAGES);
    }

    public void testStatsWhereMultiColumnTsInSubquery() {
        builder("""
            FROM employees
            | STATS cnt = COUNT(*) WHERE (emp_no, gender) IN (TS k8s
                                                              | STATS m = max(rate(network.total_bytes_in)) BY cluster
                                                              | EVAL m_int = TO_INTEGER(m)
                                                              | KEEP m_int, cluster)
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testStatsWhereInSubqueryInComplexNesting() {
        builder("""
            FROM employees
            | STATS count = COUNT(*) WHERE COALESCE(
                CASE(
                  emp_no IN (ROW a = 1 | KEEP a),
                  true,
                  (salary, gender) IN (TS k8s
                                       | STATS m = max(rate(network.total_bytes_in)) BY cluster
                                       | EVAL m_int = TO_INTEGER(m)
                                       | KEEP m_int, cluster)
                ),
                (emp_no IN (FROM employees | KEEP emp_no)) IS NULL,
                (salary IN (FROM employees | KEEP salary)) IS NOT NULL,
                false
              )
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    // -- IN subquery in INLINE STATS WHERE (per-aggregate) filters --

    public void testInSubqueryInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testNotInSubqueryInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE emp_no NOT IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testInSubqueryInInlineStatsWhereWithGrouping() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no) BY languages
            """, STAGES);
    }

    /** Keeping only {@code cnt} must also prune the MarkJoin used exclusively by {@code mx}. */
    public void testInSubqueryInInlineStatsWhereMultipleAggs() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no),
                           mx = MAX(salary) WHERE languages IN (FROM employees | KEEP languages)
            | KEEP cnt
            """, STAGES);
    }

    public void testInSubqueryWithLimitInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | SORT emp_no | LIMIT 3 | KEEP emp_no)
            """, STAGES);
    }

    public void testInSubqueryWithLimitBeforeInlineStats() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | SORT emp_no | LIMIT 3 | KEEP emp_no)
            | INLINE STATS cnt = COUNT(*)
            """, STAGES);
    }

    public void testInSubqueryWithTSSourceInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE salary IN (TS k8s | KEEP network.eth0.tx)
            """, STAGES);
    }

    public void testCaseInSubqueryInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE CASE(emp_no IN (FROM employees | KEEP emp_no), true, false)
            """, STAGES);
    }

    public void testInSubqueryInWhereAndInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | SORT emp_no | LIMIT 3 | KEEP emp_no)
            | INLINE STATS cnt = COUNT(*) WHERE languages IN (FROM employees | KEEP languages)
            """, STAGES);
    }

    /**
     * Two INLINE STATS aggregates filtered by the textually identical IN subquery: each still gets its own MarkJoin and mark
     * attribute — the marks share a name but have distinct ids and each aggregate filter references its own.
     */
    public void testInSubqueryInInlineStatsWhereTwoAggsSameSubquery() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no),
                           mx = MAX(salary) WHERE emp_no IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testConstantInSubqueryInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE 10001 IN (FROM employees | KEEP emp_no)
            """, STAGES);
    }

    public void testInSubqueryInInlineStatsWhereAndGreaterThan() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no) AND salary > 50000
            """, STAGES);
    }

    public void testDisjunctiveInSubqueriesInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no) OR languages IN (FROM employees | KEEP languages)
            """, STAGES);
    }

    public void testInSubqueryInCoalesceInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE COALESCE(emp_no IN (FROM employees | KEEP emp_no), false)
            """, STAGES);
    }

    public void testInSubqueryInIsNullInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE (emp_no IN (FROM employees | KEEP emp_no)) IS NULL
            """, STAGES);
    }

    public void testInSubqueryInIsNotNullInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE (emp_no IN (FROM employees | KEEP emp_no)) IS NOT NULL
            """, STAGES);
    }

    public void testInSubqueryInEqualsInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE (emp_no IN (FROM employees | KEEP emp_no)) == true
            """, STAGES);
    }

    public void testInSubqueryInNotEqualsInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE (emp_no IN (FROM employees | KEEP emp_no)) != false
            """, STAGES);
    }

    public void testInSubqueryInEqualsInInlineStatsWhereWithGrouping() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS cnt = COUNT(*) WHERE (emp_no IN (FROM employees | KEEP emp_no)) == true BY languages
            """, STAGES);
    }

    public void testInSubqueryInInlineStatsWhereNestedInsideInSubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE salary IN (FROM employees
                              | INLINE STATS s = MAX(salary) WHERE languages IN (FROM employees | KEEP languages)
                              | KEEP s)
            """, STAGES);
    }

    public void testInlineStatsWithInSubqueryFilterGetsPrunedEntirely() {
        // validate pruneUnusedMarkJoin in PruneColumns
        runGoldenTest("""
            FROM employees
            | INLINE STATS c = COUNT(*) WHERE emp_no IN (FROM employees | KEEP emp_no)
            | KEEP emp_no
            | LIMIT 1
            """, STAGES);
    }

    // -- IN subqueries in INLINE STATS WHERE filters with ROW and TS sources --

    public void testInSubqueryInInlineStatsWhereWithRow() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS c = COUNT(*) WHERE salary IN (ROW a = 1 | KEEP a)
            """, STAGES);
    }

    public void testMultiColumnInSubqueryInInlineStatsWhereWithRow() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS c = COUNT(*) WHERE (salary, languages) IN (ROW a = 1, b = 2 | KEEP a, b)
            """, STAGES);
    }

    public void testInSubqueryInInlineStatsWhereWithTsRate() {
        builder("""
            FROM employees
            | EVAL s = to_double(salary)
            | INLINE STATS c = COUNT(*) WHERE s IN (TS k8s | STATS r = max(rate(network.total_bytes_in)) BY cluster | KEEP r)
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testInSubqueryInCaseInInlineStatsWhereWithRow() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS c = COUNT(*) WHERE CASE(emp_no IN (ROW a = 1 | KEEP a), true, false)
            """, STAGES);
    }

    public void testInSubqueryInCoalesceInInlineStatsWhereWithTsAvgOverTime() {
        builder("""
            FROM employees
            | EVAL s = to_double(salary)
            | INLINE STATS c = COUNT(*) WHERE COALESCE(s IN (TS k8s
                                                             | STATS r = max(avg_over_time(to_double(network.total_bytes_in))) BY cluster
                                                             | KEEP r),
                                                       false)
            """).stages(STAGES).since(Sum.ESQL_SUM_LONG_OVERFLOW_FIX).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testInSubqueryInIsNullInInlineStatsWhereWithTs() {
        builder("""
            FROM employees
            | INLINE STATS c = COUNT(*) WHERE (first_name IN (TS k8s | KEEP cluster)) IS NULL
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testInSubqueryInIsNotNullInInlineStatsWhereWithRow() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS c = COUNT(*) WHERE (emp_no IN (ROW a = 1 | KEEP a)) IS NOT NULL
            """, STAGES);
    }

    public void testForkMarkJoinUnmappedEvalNullifyDoesNotLeakMark() {
        runGoldenTest("""
            SET unmapped_fields="nullify";
            FROM employees
            | FORK
                (WHERE emp_no IN (FROM employees | KEEP emp_no) OR false)
                (WHERE first_name IN (FROM employees | KEEP first_name) OR false)
            | EVAL y = does_not_exist_field
            """, STAGES);
    }

    public void testForkMarkJoinUnmappedEvalLoadDoesNotLeakMark() {
        runGoldenTest("""
            SET unmapped_fields="load";
            FROM employees
            | FORK
                (WHERE emp_no IN (FROM employees | KEEP emp_no) OR false)
                (WHERE first_name IN (FROM employees | KEEP first_name) OR false)
            | EVAL y = does_not_exist_field
            """, STAGES);
    }

    public void testUnionAllMarkJoinUnmappedEvalNullifyDoesNotLeakMark() {
        runGoldenTest("""
            SET unmapped_fields="nullify";
            FROM (FROM employees | WHERE emp_no IN (FROM employees | KEEP emp_no) OR false),
                 (FROM employees | WHERE first_name IN (FROM employees | KEEP first_name) OR false)
            | EVAL y = does_not_exist_field
            """, STAGES);
    }

    public void testUnionAllMarkJoinUnmappedEvalLoadDoesNotLeakMark() {
        runGoldenTest("""
            SET unmapped_fields="load";
            FROM (FROM employees | WHERE emp_no IN (FROM employees | KEEP emp_no) OR false),
                 (FROM employees | WHERE first_name IN (FROM employees | KEEP first_name) OR false)
            | EVAL y = does_not_exist_field
            """, STAGES);
    }

    public void testForkFoldableLhsUnmappedEvalNullifyDoesNotLeakConst() {
        runGoldenTest("""
            SET unmapped_fields="nullify";
            FROM employees
            | FORK
                (WHERE 10001 IN (ROW x = 10001) OR false)
                (WHERE "Georgi" IN (ROW x = "Georgi") OR false)
            | EVAL y = does_not_exist_field
            """, STAGES);
    }

    // -- FORK inside an IN subquery, with a FORK in the host query before or after it: separate FORK scopes --

    public void testForkInsideInSubqueryInWhere() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees
                               | FORK (WHERE salary > 70000) (WHERE salary <= 70000)
                               | KEEP emp_no)
            """, STAGES);
    }

    public void testForkBeforeInSubqueryWithForkInWhere() {
        runGoldenTest("""
            FROM employees
            | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)
            | WHERE emp_no IN (FROM employees
                               | FORK (WHERE salary > 70000) (WHERE salary <= 70000)
                               | KEEP emp_no)
            """, STAGES);
    }

    public void testForkAfterInSubqueryWithForkInWhere() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no)
            | FORK (WHERE emp_no > 0) (WHERE emp_no <= 0)
            """, STAGES);
    }

    public void testForkBranchWithInSubqueryWithForkInWhere() {
        runGoldenTest("""
            FROM employees
            | FORK (WHERE emp_no IN (FROM employees
                                     | FORK (WHERE salary > 70000) (WHERE salary <= 70000)
                                     | KEEP emp_no)) (WHERE true)
            """, STAGES);
    }

    public void testForkInsideInSubqueryNotInWhere() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no NOT IN (FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no)
            """, STAGES);
    }

    public void testForkBeforeInSubqueryWithForkNotInWhere() {
        runGoldenTest("""
            FROM employees
            | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)
            | WHERE emp_no NOT IN (FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no)
            """, STAGES);
    }

    public void testForkAfterInSubqueryWithForkNotInWhere() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no NOT IN (FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no)
            | FORK (WHERE emp_no > 0) (WHERE emp_no <= 0)
            """, STAGES);
    }

    public void testForkBranchWithInSubqueryWithForkNotInWhere() {
        runGoldenTest("""
            FROM employees
            | FORK (WHERE emp_no NOT IN (FROM employees
                                         | FORK (WHERE salary > 70000) (WHERE salary <= 70000)
                                         | KEEP emp_no))
                   (WHERE true)
            """, STAGES);
    }

    public void testForkInsideInSubqueryInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = emp_no IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no
            )
            """, STAGES);
    }

    public void testForkBeforeInSubqueryWithForkInEval() {
        runGoldenTest("""
            FROM employees
            | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)
            | EVAL m = emp_no IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no
            )
            """, STAGES);
    }

    public void testForkAfterInSubqueryWithForkInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = emp_no IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no
            )
            | FORK (WHERE emp_no > 0) (WHERE emp_no <= 0)
            """, STAGES);
    }

    public void testForkBranchWithInSubqueryWithForkInEval() {
        runGoldenTest("""
            FROM employees
            | FORK (EVAL m = emp_no IN (FROM employees
                                        | FORK (WHERE salary > 70000) (WHERE salary <= 70000)
                                        | KEEP emp_no))
                   (WHERE true)
            """, STAGES);
    }

    public void testForkInsideInSubqueryInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS c = COUNT(*) WHERE emp_no IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no
            )
            """, STAGES);
    }

    public void testForkBeforeInSubqueryWithForkInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)
            | STATS c = COUNT(*) WHERE emp_no IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no
            )
            """, STAGES);
    }

    public void testForkAfterInSubqueryWithForkInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS c = COUNT(*) WHERE emp_no IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no
            )
            | FORK (WHERE c > 0) (WHERE c <= 0)
            """, STAGES);
    }

    public void testForkBranchWithInSubqueryWithForkInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | FORK (STATS c = COUNT(*) WHERE emp_no IN (FROM employees
                                                        | FORK (WHERE salary > 70000) (WHERE salary <= 70000)
                                                        | KEEP emp_no))
                   (WHERE true)
            """, STAGES);
    }

    public void testForkInsideInSubqueryInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS c = COUNT(*) WHERE emp_no IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no
            )
            """, STAGES);
    }

    public void testForkBeforeInSubqueryWithForkInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)
            | INLINE STATS c = COUNT(*) WHERE emp_no IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no
            )
            """, STAGES);
    }

    public void testForkAfterInSubqueryWithForkInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS c = COUNT(*) WHERE emp_no IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no
            )
            | FORK (WHERE emp_no > 0) (WHERE emp_no <= 0)
            """, STAGES);
    }

    public void testForkBranchWithInSubqueryWithForkInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | FORK (INLINE STATS c = COUNT(*) WHERE emp_no IN (FROM employees
                                                               | FORK (WHERE salary > 70000) (WHERE salary <= 70000)
                                                               | KEEP emp_no))
                   (WHERE true)
            """, STAGES);
    }

    public void testForkInsideInSubqueryInMultiColumnWhere() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, salary) IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no, salary
            )
            """, STAGES);
    }

    public void testForkBeforeInSubqueryWithForkInMultiColumnWhere() {
        runGoldenTest("""
            FROM employees
            | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)
            | WHERE (emp_no, salary) IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no, salary
            )
            """, STAGES);
    }

    public void testForkAfterInSubqueryWithForkInMultiColumnWhere() {
        runGoldenTest("""
            FROM employees
            | WHERE (emp_no, salary) IN (
                FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no, salary
            )
            | FORK (WHERE emp_no > 0) (WHERE emp_no <= 0)
            """, STAGES);
    }

    public void testForkBranchWithInSubqueryWithForkInMultiColumnWhere() {
        runGoldenTest("""
            FROM employees
            | FORK (WHERE (emp_no, salary) IN (FROM employees
                                               | FORK (WHERE salary > 70000) (WHERE salary <= 70000)
                                               | KEEP emp_no, salary))
                   (WHERE true)
            """, STAGES);
    }

    // -- views and LET named subqueries that contain a FORK, read from or around an IN subquery --

    public void testForkAfterViewWithInSubqueryContainingFork() {
        runGoldenTest(
            "FROM in_fork_view | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)",
            STAGES,
            Map.of(
                "in_fork_view",
                "FROM employees | WHERE emp_no IN (FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no)"
            )
        );
    }

    public void testForkAfterInSubqueryOverViewWithFork() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM fork_view | KEEP emp_no)
            | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)
            """, STAGES, Map.of("fork_view", "FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000)"));
    }

    public void testForkOverViewWithForkInsideInSubquery() {
        runGoldenTest("""
            FROM employees
            | WHERE emp_no IN (FROM fork_view | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000) | KEEP emp_no)
            """, STAGES, Map.of("fork_view", "FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000)"));
    }

    public void testForkOverViewWithForkInsideInSubqueryInEval() {
        runGoldenTest("""
            FROM employees
            | EVAL m = emp_no IN (FROM fork_view | FORK (WHERE emp_no > 5) (WHERE emp_no <= 5) | KEEP emp_no)
            """, STAGES, Map.of("fork_view", "FROM employees | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)"));
    }

    public void testForkOverViewWithForkInsideInSubqueryInStatsWhere() {
        runGoldenTest("""
            FROM employees
            | STATS c = COUNT(*) WHERE emp_no IN (FROM fork_view | FORK (WHERE emp_no > 5) (WHERE emp_no <= 5) | KEEP emp_no)
            """, STAGES, Map.of("fork_view", "FROM employees | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)"));
    }

    public void testForkOverViewWithForkInsideInSubqueryInInlineStatsWhere() {
        runGoldenTest("""
            FROM employees
            | INLINE STATS c = COUNT(*) WHERE emp_no IN (FROM fork_view | FORK (WHERE emp_no > 5) (WHERE emp_no <= 5) | KEEP emp_no)
            """, STAGES, Map.of("fork_view", "FROM employees | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)"));
    }

    public void testForkViewReadingInSubqueryWithForkOverViewFork() {
        runGoldenTest("""
            FROM fork_view
            | WHERE emp_no IN (FROM fork_view | FORK (WHERE emp_no > 5) (WHERE emp_no <= 5) | KEEP emp_no)
            """, STAGES, Map.of("fork_view", "FROM employees | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)"));
    }

    public void testForkAfterLetWithInSubqueryContainingFork() {
        runGoldenTest("""
            LET q = (
                FROM employees
                | WHERE emp_no IN (FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000) | KEEP emp_no)
            );
            FROM q
            | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)
            """, STAGES);
    }

    public void testForkAfterInSubqueryOverLetWithFork() {
        runGoldenTest("""
            LET q = (FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000));
            FROM employees
            | WHERE emp_no IN (FROM q | KEEP emp_no)
            | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000)
            """, STAGES);
    }

    public void testForkOverLetWithForkInsideInSubquery() {
        runGoldenTest("""
            LET q = (FROM employees | FORK (WHERE salary > 70000) (WHERE salary <= 70000));
            FROM employees
            | WHERE emp_no IN (FROM q | FORK (WHERE emp_no > 10000) (WHERE emp_no <= 10000) | KEEP emp_no)
            """, STAGES);
    }

    // a time series subquery with a FORK, in an IN subquery

    public void testForkInsideTimeSeriesInSubqueryInWhere() {
        builder("""
            TS k8s
            | STATS m = MAX(network.bytes_in) BY cluster
            | WHERE cluster IN (TS k8s | STATS m = MAX(network.bytes_in) BY cluster | FORK (WHERE m > 0) (WHERE m <= 0) | KEEP cluster)
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testForkAfterTimeSeriesInSubqueryWithForkInWhere() {
        builder("""
            TS k8s
            | STATS m = MAX(network.bytes_in) BY cluster
            | WHERE cluster IN (TS k8s | STATS m = MAX(network.bytes_in) BY cluster | FORK (WHERE m > 0) (WHERE m <= 0) | KEEP cluster)
            | FORK (WHERE m > 5) (WHERE m <= 5)
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }

    public void testForkInsideTimeSeriesInSubqueryInStatsWhere() {
        builder("""
            TS k8s
            | STATS m = MAX(network.bytes_in) BY cluster
            | STATS c = COUNT(*) WHERE cluster IN (TS k8s
                                                   | STATS m = MAX(network.bytes_in) BY cluster
                                                   | FORK (WHERE m > 0) (WHERE m <= 0)
                                                   | KEEP cluster)
            """).stages(STAGES).since(DimensionValues.DIMENSION_VALUES_VERSION).expectationChangesAt(PACK_DIMS_AGG).run();
    }
}
