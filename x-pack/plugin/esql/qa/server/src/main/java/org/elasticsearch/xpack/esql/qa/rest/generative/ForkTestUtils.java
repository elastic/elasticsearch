/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.rest.generative;

import org.elasticsearch.client.RestClient;
import org.elasticsearch.xpack.esql.CsvSpecReader;

import java.util.List;

import static org.elasticsearch.xpack.esql.CsvTestUtils.loadCsvSpecValues;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.APPROXIMATION_V7;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.ESQL_WITHOUT_GROUPING;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.EXEMPLARS_SETTING_RELEASE;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.FORK_V9;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.INTO_COMMAND;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.METRICS_GROUP_BY_ALL;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.NESTED_COLLECTION_VALUE;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.PROMQL_COMMAND_V0;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

/**
 * Shared skip-condition logic for tests that wrap csv-spec queries with FORK.
 */
public class ForkTestUtils {
    private ForkTestUtils() {}

    /**
     * Applies all assume conditions that rule out a csv-spec test case from being
     * run with an appended FORK suffix. Callers should invoke this from
     * {@code shouldSkipTest} (to skip before the test starts) or inside a
     * try/catch for {@link org.junit.AssumptionViolatedException} (to skip a
     * sub-variant silently without failing the whole test).
     */
    public static void shouldSkipForkTest(CsvSpecReader.CsvTestCase testCase, RestClient adminClient) {
        String skipReason = forkSkipReason(testCase);
        assumeTrue(skipReason, skipReason == null);
        assumeTrue("Cluster needs to support FORK", hasCapabilities(adminClient, List.of(FORK_V9.capabilityName())));
        // Parsed only here, after the base checks: the expected results of a disabled test needn't parse.
        assumeFalse(
            "Tests expecting a _fork column can't be tested as _fork will be dropped",
            loadCsvSpecValues(testCase.expectedResults).columnNames().contains("_fork")
        );
    }

    /**
     * Why the test case's required capabilities rule out an appended FORK suffix on any cluster, or {@code null} if they don't.
     */
    public static String forkSkipReason(CsvSpecReader.CsvTestCase testCase) {
        if (testCase.requiredCapabilities.contains(FORK_V9.capabilityName())) {
            return "Tests using FORK are skipped since we don't support multiple FORKs";
        }
        if (testCase.requiredCapabilities.contains(INTO_COMMAND.capabilityName())) {
            return "Tests using INTO are not supported in FORK tests";
        }
        if (testCase.requiredCapabilities.contains(PROMQL_COMMAND_V0.capabilityName())) {
            return "Tests using PROMQL are not supported for now";
        }
        if (testCase.requiredCapabilities.contains(EXEMPLARS_SETTING_RELEASE.capabilityName())) {
            return "Tests using the exemplars setting are skipped since FORK duplicates their TS ... | STATS command";
        }
        if (testCase.requiredCapabilities.contains(METRICS_GROUP_BY_ALL.capabilityName())) {
            return "Tests using GROUP_BY_ALL are skipped since we add a new _timeseries field";
        }
        if (testCase.requiredCapabilities.contains(ESQL_WITHOUT_GROUPING.capabilityName())) {
            return "FORK with ESQL WITHOUT grouping is not supported yet (plan consistency)";
        }
        if (testCase.requiredCapabilities.contains(APPROXIMATION_V7.capabilityName())
            || testCase.requiredCapabilitiesLocalCluster.contains(APPROXIMATION_V7.capabilityName())) {
            return "Tests using query approximation are skipped since they contain FORKs";
        }
        if (testCase.requiredCapabilities.contains(NESTED_COLLECTION_VALUE.capabilityName())) {
            return "Tests of the value of a nested parent are skipped since below a FORK it holds no value yet";
        }
        return null;
    }
}
