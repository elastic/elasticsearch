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
import org.elasticsearch.test.cluster.FeatureFlag;
import org.elasticsearch.xpack.esql.datasources.BackendFixture;
import org.elasticsearch.xpack.esql.datasources.S3BackendFixture;
import org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.DataSourcesS3HttpFixture;
import org.elasticsearch.xpack.esql.generator.GenerativeFeature;
import org.elasticsearch.xpack.esql.qa.rest.generative.IntoGenerativeRestRunner;
import org.junit.BeforeClass;
import org.junit.ClassRule;

import java.util.List;

/**
 * Single-node differential generative test for {@code INTO}, once per {@link GenerativeFeature}: random pipelines, starting from
 * every kind of source that feature generates, are written to a dynamically mapped index of a random mode and read back, and the
 * rows have to match what the plain query returned.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class IntoGenerativeIT extends IntoGenerativeRestRunner {

    @ClassRule
    public static DataSourcesS3HttpFixture s3Fixture = new DataSourcesS3HttpFixture();

    // Test clusters randomly start with indices.batch_indexing off, which INTO rejects. The flag has to be on for the setting to
    // be accepted at all, which a release build does not do on its own.
    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.testCluster(spec -> {
        spec.feature(FeatureFlag.BATCH_INDEXING).setting("indices.batch_indexing", "true");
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

    public IntoGenerativeIT(GenerativeFeature feature) {
        super(feature);
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected boolean supportsSourceFieldMapping() {
        return cluster.getNumNodes() == 1;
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
