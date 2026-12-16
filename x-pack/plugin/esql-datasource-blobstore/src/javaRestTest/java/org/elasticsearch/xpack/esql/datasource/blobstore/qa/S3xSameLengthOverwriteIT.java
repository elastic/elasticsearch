/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore.qa;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.xpack.esql.datasources.AbstractSameLengthOverwriteTestCase;
import org.elasticsearch.xpack.esql.datasources.BackendFixture;
import org.elasticsearch.xpack.esql.datasources.S3FixtureUtils;
import org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.DataSourcesS3HttpFixture;
import org.junit.ClassRule;
import org.junit.rules.TestRule;

/**
 * The shared same-length overwrite suite, run through {@code s3x://}: Parquet statistics and rows for a single file and
 * through a glob, before and after an overwrite with a file of the same length. Passing it shows reads, stats and listing
 * work through the blob store, and that nothing cached answers for the old file.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class S3xSameLengthOverwriteIT extends AbstractSameLengthOverwriteTestCase {

    static final DataSourcesS3HttpFixture fixture = new DataSourcesS3HttpFixture();
    private static final S3xBackendFixture backend = new S3xBackendFixture(fixture);
    // s3x reads with the node's own S3 credentials, which the operator has to allow.
    private static final ElasticsearchCluster cluster = externalDatasetCluster(SHORT_LISTING_TTL).setting(
        "esql.external.managed_identity.enabled",
        "true"
    )
        .keystore("s3.client.default.access_key", S3FixtureUtils.ACCESS_KEY)
        .keystore("s3.client.default.secret_key", S3FixtureUtils.SECRET_KEY)
        .build();

    @ClassRule
    public static TestRule ruleChain = externalDatasetRules("S3X", fixture, cluster);

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected BackendFixture backend() {
        return backend;
    }
}
