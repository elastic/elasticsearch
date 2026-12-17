/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.single_node;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.client.Request;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.CsvSpecReader.CsvTestCase;
import org.elasticsearch.xpack.esql.CsvTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.qa.rest.EsqlSpecTestCase;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.doesntHaveCapabilities;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;

/**
 * Abstract base for the single-node csv-spec IT variants (generated per-category classes such as
 * {@code EsqlSpecCoreIT}, as well as the ForceStoredLoading and Fork variants).
 * The cluster is shared across all concrete subclasses via {@code shared(true)} in
 * {@link Clusters#testCluster}, so it starts once for the whole JVM. Data is loaded
 * per-category and swapped on category change (see {@link EsqlSpecTestCase#ensureCategoryLoaded}).
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public abstract class AbstractEsqlSpecIT extends EsqlSpecTestCase {

    static final Path CSV_DATA_PATH = CsvTestUtils.createCsvDataDirectory();

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.testCluster(CSV_DATA_PATH, spec -> {
        spec.plugin("inference-service-test")
            .setting("logger." + ComputeService.class.getName(), "DEBUG")
            .settings(nodeSpec -> LOGGING_CLUSTER_SETTINGS);
    }, true);

    protected AbstractEsqlSpecIT(
        String fileName,
        String groupName,
        String testName,
        Integer lineNumber,
        CsvTestCase testCase,
        String instructions
    ) {
        super(fileName, groupName, testName, lineNumber, testCase, instructions);
    }

    @Override
    protected Path getCsvDataPath() {
        return CSV_DATA_PATH;
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected boolean enableRoundingDoubleValuesOnAsserting() {
        // This suite runs with more than one node and three shards in serverless
        return cluster.getNumNodes() > 1;
    }

    @Override
    protected boolean supportsSourceFieldMapping() {
        return cluster.getNumNodes() == 1;
    }

    @Override
    protected String maybeRandomizeQuery(String query) {
        return randomlyNullify(query);
    }

    @Before
    public void configureChunks() throws IOException {
        assumeTrue("test clusters were broken", testClustersOk);
        boolean smallChunks = randomBoolean();
        Request request = new Request("PUT", "/_cluster/settings");
        XContentBuilder builder = JsonXContent.contentBuilder().startObject().startObject("persistent");
        builder.field(PlannerSettings.VALUES_LOADING_JUMBO_SIZE.getKey(), smallChunks ? "1kb" : null);
        request.setJsonEntity(Strings.toString(builder.endObject().endObject()));
        assertOK(client().performRequest(request));
    }

    @Override
    protected void shouldSkipTest(String testName) throws IOException {
        super.shouldSkipTest(testName);
        assumeTrue(
            "Local cluster must not support " + testCase.missingCapabilitiesLocalCluster + " for test " + testName,
            doesntHaveCapabilities(adminClient(), testCase.missingCapabilitiesLocalCluster)
        );
        CsvTestUtils.assumeTrueLogging(
            "Single-node tests don't support remote cluster capability requirements",
            testCase.missingCapabilitiesRemoteCluster.isEmpty()
        );
    }

    @Override
    protected void addRandomPragma(Settings.Builder pragma) {
        super.addRandomPragma(pragma);
        if (rarely() && hasCapabilities(client(), List.of(EsqlCapabilities.Cap.PARTITIONING_AGGREGATIONS.capabilityName()))) {
            pragma.put(PlannerSettings.AGG_PARTITIONING_COUNT_THRESHOLD.getKey(), between(512, 4096));
        }
    }
}
