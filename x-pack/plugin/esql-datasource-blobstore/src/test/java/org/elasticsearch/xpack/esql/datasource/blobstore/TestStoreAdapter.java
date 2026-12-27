/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore;

import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfiguration;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.Map;
import java.util.Set;

/**
 * A minimal adapter for {@code fsx://store/key}: the host names the store, the rest is the key. Enough to drive the
 * generic provider over file-system blob stores; it has no settings, operator checks or failure typing.
 */
final class TestStoreAdapter implements StoreAdapter<TestStoreAdapter.NoSettings> {

    /** {@code fsx} has no settings. */
    static final class NoSettings extends DataSourceConfiguration {
        NoSettings() {
            super(Map.of(), Map.of());
        }

        @Override
        protected void validate(ValidationException errors) {}
    }

    @Override
    public String type() {
        return "fsx";
    }

    @Override
    public Set<String> schemes() {
        return Set.of("fsx");
    }

    @Override
    public String repositoryType() {
        return "fs";
    }

    @Override
    public OperationPurpose purpose() {
        return OperationPurpose.REPOSITORY_ANALYSIS;
    }

    @Override
    public BlobLocation locate(StoragePath path) {
        // Exactly one separator: a second would be an empty leading segment, which the provider refuses.
        String key = path.path();
        if (key.startsWith(StoragePath.PATH_SEPARATOR)) {
            key = key.substring(1);
        }
        int cut = key.lastIndexOf('/');
        BlobPath container = cut <= 0 ? BlobPath.EMPTY : BlobPath.EMPTY.add(key.substring(0, cut));
        return new BlobLocation(path.host(), container, cut < 0 ? key : key.substring(cut + 1), key);
    }

    @Override
    public StoragePath pathOf(StoragePath inStore, String key) {
        return StoragePath.of(inStore.scheme() + StoragePath.SCHEME_SEPARATOR + inStore.host() + StoragePath.PATH_SEPARATOR + key);
    }

    @Override
    public NoSettings defaultConfiguration() {
        return new NoSettings();
    }

    @Override
    public Configured<NoSettings> configure(Map<String, Object> config) {
        throw new UnsupportedOperationException();
    }

    @Override
    public RepositoryMetadata repositoryMetadata(NoSettings config, String storeKey, Settings nodeSettings) {
        return new RepositoryMetadata("fsx-" + storeKey, repositoryType(), Settings.builder().put("bucket", storeKey).build());
    }

    @Override
    public void checkConfig(NoSettings config, Settings nodeSettings) {}

    @Override
    public StorageIdentity identity(NoSettings config) {
        return new ConfigIdentity(type(), Map.of());
    }

    @Override
    public DataSourceValidator validator(Settings nodeSettings) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Set<String> secretSettingNames() {
        return Set.of();
    }

    @Override
    public Exception classify(Exception failure, StoragePath path) {
        return failure;
    }
}
