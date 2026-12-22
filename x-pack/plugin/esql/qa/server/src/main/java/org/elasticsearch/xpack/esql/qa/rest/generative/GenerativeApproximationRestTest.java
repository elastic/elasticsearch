/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.rest.generative;

import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.CsvSpecReader;
import org.elasticsearch.xpack.esql.CsvTestUtils;
import org.elasticsearch.xpack.esql.qa.rest.EsqlSpecTestCase;
import org.junit.AssumptionViolatedException;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.APPROXIMATION_INLINE_STATS_V2;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.APPROXIMATION_V7;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.FIX_SUM_AGG_LONG_OVERFLOW;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.NESTED_COLLECTION_VALUE;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND;
import static org.elasticsearch.xpack.esql.approximation.ApproximationColumns.CERTIFIED_COLUMN_PREFIX;
import static org.elasticsearch.xpack.esql.approximation.ApproximationColumns.CONFIDENCE_INTERVAL_COLUMN_PREFIX;
import static org.hamcrest.Matchers.equalTo;

/**
 * Tests for query approximation generated from existing CSV tests.
 * <p>
 * To be eligible for this test, a CSV test must contain STATS (since query
 * approximation is only supported for queries containing STATS).
 */
public abstract class GenerativeApproximationRestTest extends EsqlSpecTestCase {
    private static final Pattern DESCRIBE = Pattern.compile("\\|\\s*DESCRIBE\\b", Pattern.CASE_INSENSITIVE);

    public GenerativeApproximationRestTest(
        String fileName,
        String groupName,
        String testName,
        Integer lineNumber,
        CsvSpecReader.CsvTestCase testCase,
        String instructions
    ) {
        super(fileName, groupName, testName, lineNumber, testCase, instructions);
    }

    /**
     * Keeps the test cases that are eligible for query approximation. Hides {@link EsqlSpecTestCase#readScriptSpec(String)}.
     */
    protected static List<Object[]> readScriptSpec(String specFile) throws Exception {
        if (APPROXIMATION_V7.isEnabled() == false) {
            return List.of();
        }
        return readScriptSpec(specFile, GenerativeApproximationRestTest::isApproximationCandidate);
    }

    private static boolean isApproximationCandidate(CsvSpecReader.CsvTestCase testCase) {
        // Approximation is only supported for queries containing STATS.
        if (testCase.query.toLowerCase(Locale.ROOT).contains("stats") == false) {
            return false;
        }
        // Tests of approximation itself run as they are.
        if (testCase.requiredCapabilities.contains(APPROXIMATION_V7.capabilityName())
            || testCase.requiredCapabilitiesLocalCluster.contains(APPROXIMATION_V7.capabilityName())) {
            return false;
        }
        // Approximation casts integer SUM to double, preventing long overflow.
        if (testCase.requiredCapabilities.contains(FIX_SUM_AGG_LONG_OVERFLOW.capabilityName())) {
            return false;
        }
        // Subqueries in approximation require the inline stats capability.
        if (testCase.requiredCapabilities.contains(SUBQUERY_IN_FROM_COMMAND.capabilityName())
            && APPROXIMATION_INLINE_STATS_V2.isEnabled() == false) {
            return false;
        }
        // Approximation runs the query in FORK branches, below which a nested parent holds no value yet.
        if (testCase.requiredCapabilities.contains(NESTED_COLLECTION_VALUE.capabilityName())) {
            return false;
        }
        // DESCRIBE lists the approximation columns as rows, see approximation.csv-spec.
        if (DESCRIBE.matcher(testCase.query).find()) {
            return false;
        }
        // Dataset-backed specs need a registered dataset, which these clusters don't provision; the external-source suites cover them.
        return testCase.datasetSources.isEmpty();
    }

    @Override
    protected void doTest() throws Throwable {
        // The query from the test may not be supported for query approximation.
        // Therefore, there may be an "approximation is not supported" warning.
        // For simplicity, we just allow all warnings here.
        testCase.allowAllWarnings();

        String query = testCase.query;

        // Sample a huge number of rows, so that exact results are computed.
        executeQuery("""
            SET approximation={"rows":2000000000};
            {QUERY}
            """.replace("{QUERY}", query));

        try {
            ForkTestUtils.shouldSkipForkTest(testCase, adminClient());
            executeQuery("""
                SET approximation={"rows":2000000000};
                {QUERY}
                | FORK (WHERE true | LIMIT 300) (WHERE true) | LIMIT 300 | WHERE _fork == "fork1" | DROP _fork
                """.replace("{QUERY}", query));
        } catch (AssumptionViolatedException e) {
            // do nothing
        }

        try {
            // Subqueries use FORK under the hood, hence have the same restrictions as FORK tests.
            ForkTestUtils.shouldSkipForkTest(testCase, adminClient());
            assumeTrue("Subqueries in approximation require inline stats capability", APPROXIMATION_INLINE_STATS_V2.isEnabled());
            assumeTrue("Subquery must start with FROM", query.toUpperCase(Locale.ROOT).startsWith("FROM "));
            assumeTrue(
                "The subqueries repeat the query, so its anonymous ? markers would run out of parameters",
                testCase.params.isEmpty() || testCase.params.getFirst().name() != null
            );
            executeQuery("""
                SET approximation={"rows":2000000000};
                FROM ({QUERY} | EVAL _subquery=1), ({QUERY} | EVAL _subquery=2)
                | WHERE _subquery == 1
                | DROP _subquery
                """.replace("{QUERY}", query));
        } catch (AssumptionViolatedException e) {
            // do nothing
        }
    }

    private void executeQuery(String query) throws Throwable {
        logger.info("executing query:\n=========={}\n==========", query);
        doTest(query);
    }

    @Override
    protected void assertResults(
        CsvTestUtils.TestResults expected,
        List<Map<String, String>> actualColumns,
        List<List<Object>> actualValues,
        Logger logger
    ) {
        Map<String, Integer> columnIndex = new HashMap<>();

        // Query approximation may add additional columns starting with "_approximation_".
        // These columns are not present in the original CSV test, so they must be added.
        for (int col = 0; col < actualColumns.size(); col++) {
            String columnName = actualColumns.get(col).get("name");
            columnIndex.put(columnName, col);

            if (columnName.startsWith(CONFIDENCE_INTERVAL_COLUMN_PREFIX) && columnName.endsWith(")")) {
                String originalColumnName = columnName.substring(CONFIDENCE_INTERVAL_COLUMN_PREFIX.length(), columnName.length() - 1);
                int originalColumnIndex = columnIndex.get(originalColumnName);

                // Add confidence interval column and corresponding certified column.
                expected.columnNames().add(columnName);
                expected.columnTypes().add(expected.columnTypes().get(originalColumnIndex));
                String certifiedColumnName = columnName.replace(CONFIDENCE_INTERVAL_COLUMN_PREFIX, CERTIFIED_COLUMN_PREFIX);
                assertThat(
                    "approximation confidence interval column should be followed by a corresponding certified column",
                    actualColumns.get(col + 1).get("name"),
                    equalTo(certifiedColumnName)
                );
                expected.columnNames().add(certifiedColumnName);
                expected.columnTypes().add(CsvTestUtils.Type.BOOLEAN);

                for (int rowIndex = 0; rowIndex < expected.values().size(); rowIndex++) {
                    // The results are always exact, so add a zero-width confidence interval with certified=true.
                    // If the result is null or multivalued (which happens for INLINE STATS ... BY mv_field),
                    // the confidence interval and certified must be null instead.
                    Object originalValue = expected.values().get(rowIndex).get(originalColumnIndex);
                    boolean isSingleValued = originalValue != null && originalValue instanceof List == false;
                    expected.values().get(rowIndex).add(isSingleValued ? List.of(originalValue, originalValue) : null);
                    expected.values().get(rowIndex).add(isSingleValued ? true : null);
                }
            }
        }

        super.assertResults(expected, actualColumns, actualValues, logger);
    }
}
