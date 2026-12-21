/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore;

import org.elasticsearch.cluster.metadata.RepositoryMetadata;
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
 * Everything that differs between object stores when ES|QL reads them through an Elasticsearch blob store.
 * The generic provider ({@link BlobStoreStorageProvider}) and object ({@link BlobStoreStorageObject}) are written
 * against {@code BlobContainer} only; an adapter supplies how a URI names a store and a key, how a data source's
 * settings become the settings of a (never registered) repository of the matching type, and how the store's
 * failures map onto the exceptions ES|QL's retry layer understands.
 *
 * <p>Every adapter reads with the node's own identity for its store type: a repository takes its credentials from
 * the node, not from the data source. The extension therefore gates every adapter on the operator's managed-identity
 * setting.
 *
 * @param <C> the data source configuration this adapter reads
 */
public interface StoreAdapter<C extends DataSourceConfiguration> {

    /** Data source type registered for validation, e.g. {@code s3x}. */
    String type();

    /** URI schemes served, e.g. {@code s3x}. */
    Set<String> schemes();

    /** Snapshot repository type whose blob store does the I/O, e.g. {@code s3}. */
    String repositoryType();

    /** Purpose passed to every blob-store call; it selects the store's inner retry behaviour. */
    OperationPurpose purpose();

    /** Splits a URI into the store it lives in (one {@code BlobStore}) and the container and blob name within it. */
    BlobLocation locate(StoragePath path);

    /** The URI of {@code key} in the same store as {@code inStore}, used to name listed entries. */
    StoragePath pathOf(StoragePath inStore, String key);

    /** The configuration of a data source that sets nothing; used when a query names no data source settings. */
    C defaultConfiguration();

    /** Parses a data source's settings; the value is {@code null} when none of them belong to this adapter. */
    Configured<C> configure(Map<String, Object> config);

    /** Settings for the repository that will serve {@code storeKey} under {@code config}. */
    RepositoryMetadata repositoryMetadata(C config, String storeKey, Settings nodeSettings);

    /** Operator controls that must hold before any I/O, e.g. the endpoint allowlist; throws on violation. */
    void checkConfig(C config, Settings nodeSettings);

    /** What makes two configurations the same storage identity, and so share what ES|QL caches per identity. */
    StorageIdentity identity(C config);

    /** Validates a data source of this type when it is saved. */
    DataSourceValidator validator(Settings nodeSettings);

    /** Data source settings that hold secrets, so they are stored and shown as such. */
    Set<String> secretSettingNames();

    /**
     * Maps a failure the store threw to what ES|QL should see: a retryable {@code ExternalUnavailableException} for
     * throttling or unavailability, an {@code IOException} for any other failure the store's client reported,
     * otherwise {@code failure} itself, so that a failure of ours keeps its own type.
     */
    Exception classify(Exception failure, StoragePath path);

    /**
     * @param storeKey   the bucket or container one {@code BlobStore} is bound to
     * @param container  path of the blob's directory inside the store
     * @param blobName   last path segment
     * @param key        full key inside the store, without a leading slash
     */
    record BlobLocation(String storeKey, BlobPath container, String blobName, String key) {}
}
