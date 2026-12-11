/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.multi_node;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.esql.datasources.BackendFixture;
import org.elasticsearch.xpack.esql.datasources.S3BackendFixture;
import org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.DataSourcesS3HttpFixture;
import org.elasticsearch.xpack.esql.generator.GenerativeFeature;
import org.elasticsearch.xpack.esql.qa.rest.generative.GenerativeRestTest;
import org.elasticsearch.xpack.esql.qa.rest.generative.PerFeatureGenerativeRestTest;
import org.junit.BeforeClass;
import org.junit.ClassRule;

import java.util.List;

/**
 * This test generates random queries, runs them against the CSV test dataset and checks that they don't throw unexpected exceptions.
 *
 * If muted, please:
 * <ul>
 * <li>see the error message reported in the failure and the corresponding query (it's in the logs right before the error)</li>
 * <li>update the corresponding issue with the query (if there is no issue for that failure yet, create one)</li>
 * <li>add a pattern that matches the error message to {@link GenerativeRestTest#ALLOWED_ERRORS}; also link the issue</li>
 * <li>unmute (and possibly check that the test doesn't fail anymore)</li>
 * </ul>
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
@TestLogging(value = "org.elasticsearch.xpack.esql.plugin.ComputeService", reason = "see plans on failure")
public class GenerativeIT extends PerFeatureGenerativeRestTest {

    @ClassRule
    public static DataSourcesS3HttpFixture s3Fixture = new DataSourcesS3HttpFixture();

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.testCluster(spec -> {
        spec.plugin("inference-service-test");
        // PUT /_query/data_source stores access_key/secret_key as secure cluster-state settings;
        // encryption must be enabled or the registration returns 503.
        spec.keystore("cluster.state.encryption.password.test", "esql-generative-encryption-password");
        spec.keystore("cluster.state.encryption.active_password_id", "test");
        spec.setting("esql.query.settings.wildcards_match_datasets", randomFrom("false", "true"));
        spec.setting("esql.query.settings.wildcards_match_views", randomFrom("false", "true"));
        // PROMQL generation finds the metrics with METRICS_INFO and TS_INFO, which read the most recent day by default.
        // The test data is older than that, so they would find nothing.
        spec.setting("esql.query.metrics_info_max_time_range", "-1");
    });

    @BeforeClass
    public static void loadS3Fixtures() {
        s3Fixture.loadFixturesFromResources();
    }

    public GenerativeIT(GenerativeFeature feature) {
        super(feature);
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected boolean supportsSourceFieldMapping() {
        return false;
    }

    @Override
    protected BackendFixture externalDatasetStorageBackend() {
        return new S3BackendFixture(s3Fixture);
    }

    @Override
    protected List<String> externalParquetDatasets() {
        return List.of("employees", "books", "web_logs");
    }
}
