/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.single_node;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.xpack.esql.CsvSpecReader.CsvTestCase;
import org.elasticsearch.xpack.esql.CsvTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.qa.rest.generative.GenerativeApproximationRestTest;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Abstract base for the generated {@code EsqlSpecApproximation<Category>IT} classes. Runs all csv-spec tests with query
 * approximation, verifying that approximate results match the exact expected values when
 * a large sample size is used.
 * <p>
 * Shares {@link AbstractEsqlSpecIT#cluster} so all csv-spec variants run against a single
 * cluster in the JVM, with {@link org.elasticsearch.xpack.esql.qa.rest.EsqlSpecTestCase}
 * managing per-category data setup/teardown as execution moves between categories.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public abstract class AbstractEsqlSpecApproximationIT extends GenerativeApproximationRestTest {

    /**
     * Reuses the cluster from {@link AbstractEsqlSpecIT} so both abstract bases share a single
     * cluster in the csvSpecTests JVM.  The {@link ClassRule} annotation is required so JUnit
     * starts the cluster when an Approximation class happens to be the first one loaded.
     */
    @ClassRule
    public static ElasticsearchCluster cluster = AbstractEsqlSpecIT.cluster;

    protected AbstractEsqlSpecApproximationIT(
        String fileName,
        String groupName,
        String testName,
        Integer lineNumber,
        CsvTestCase testCase,
        String instructions
    ) {
        super(fileName, groupName, testName, lineNumber, testCase, instructions);
    }

    @Before
    public void checkCapability() {
        assumeTrue("query approximation should be enabled", EsqlCapabilities.Cap.APPROXIMATION_V7.isEnabled());
    }

    @Override
    protected Path getCsvDataPath() {
        return AbstractEsqlSpecIT.CSV_DATA_PATH;
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected boolean enableRoundingDoubleValuesOnAsserting() {
        return cluster.getNumNodes() > 1;
    }

    @Override
    protected boolean supportsSourceFieldMapping() {
        return cluster.getNumNodes() == 1;
    }

    @Override
    protected void shouldSkipTest(String testName) throws IOException {
        super.shouldSkipTest(testName);
        CsvTestUtils.assumeTrueLogging(
            "Single-node tests don't support remote cluster capability requirements",
            testCase.missingCapabilitiesRemoteCluster.isEmpty()
        );
    }
}
