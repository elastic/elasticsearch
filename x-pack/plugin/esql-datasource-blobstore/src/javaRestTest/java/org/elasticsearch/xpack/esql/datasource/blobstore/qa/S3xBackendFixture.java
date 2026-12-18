/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore.qa;

import org.elasticsearch.xpack.esql.datasources.BackendFixture;
import org.elasticsearch.xpack.esql.datasources.S3FixtureUtils;
import org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.DataSourcesS3HttpFixture;

import java.util.Map;

import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.BUCKET;

/**
 * The S3 fixture reached through {@code s3x://}, i.e. through the {@code s3} snapshot repository's blob store. The data
 * source carries no credentials: they come from the node's {@code s3.client.default} keystore settings.
 */
final class S3xBackendFixture implements BackendFixture {

    private final DataSourcesS3HttpFixture fixture;

    S3xBackendFixture(DataSourcesS3HttpFixture fixture) {
        this.fixture = fixture;
    }

    @Override
    public String name() {
        return "s3x";
    }

    @Override
    public String dataSourceType() {
        return "s3x";
    }

    @Override
    public Map<String, Object> dataSourceSettings() {
        return Map.of("endpoint", fixture.getAddress(), "region", "us-east-1", "addressing_style", "path");
    }

    @Override
    public String resourceUri(String blobKey) {
        return "s3x://" + BUCKET + "/" + blobKey;
    }

    @Override
    public void uploadBlob(String key, byte[] content) {
        S3FixtureUtils.addBlobToFixture(fixture.getHandler(), key, content);
    }
}
