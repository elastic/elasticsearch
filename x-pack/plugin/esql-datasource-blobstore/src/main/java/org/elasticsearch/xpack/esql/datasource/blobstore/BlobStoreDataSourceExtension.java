/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.datasource.blobstore.s3.S3StoreAdapter;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.CredentialPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfiguration;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderServices;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Registers one URI scheme and data source type per {@link StoreAdapter}; every scheme is served by the same
 * {@link BlobStoreStorageProvider}. Only S3 ({@code s3x}) is registered; GCS and Azure
 * adapters are not written.
 */
public class BlobStoreDataSourceExtension implements DataSourcePlugin {

    static final List<StoreAdapter<?>> ADAPTERS = List.of(new S3StoreAdapter());

    private final BlobStoreDataSourcePlugin plugin;

    public BlobStoreDataSourceExtension(BlobStoreDataSourcePlugin plugin) {
        this.plugin = plugin;
    }

    @Override
    public Set<String> supportedSchemes() {
        Set<String> schemes = new HashSet<>();
        ADAPTERS.forEach(a -> schemes.addAll(a.schemes()));
        return Set.copyOf(schemes);
    }

    @Override
    public Map<String, StorageProviderFactory> storageProviders(StorageProviderServices services) {
        Map<String, StorageProviderFactory> factories = new HashMap<>();
        for (StoreAdapter<?> adapter : ADAPTERS) {
            StorageProviderFactory factory = factory(adapter, services.settings(), services.credentialPolicy());
            for (String scheme : adapter.schemes()) {
                factories.put(scheme, factory);
            }
        }
        return Map.copyOf(factories);
    }

    /**
     * Every adapter reads with the node's identity (see {@link StoreAdapter}), which is what the operator's
     * managed-identity setting governs; providers check the live policy on every use of a store, so turning the
     * setting off also stops a provider that was built while it was on.
     */
    <C extends DataSourceConfiguration> StorageProviderFactory factory(
        StoreAdapter<C> adapter,
        Settings nodeSettings,
        CredentialPolicy credentialPolicy
    ) {
        return new StorageProviderFactory() {
            @Override
            public StorageProvider create(Settings settings) {
                return provider(adapter.defaultConfiguration());
            }

            @Override
            public Configured<StorageProvider> createTrackingConsumedKeys(Settings settings, Map<String, Object> config) {
                if (config == null || config.isEmpty()) {
                    return Configured.empty(create(settings));
                }
                Configured<C> resolved = adapter.configure(config);
                C value = resolved.value() != null ? resolved.value() : adapter.defaultConfiguration();
                StorageProvider provider = provider(value);
                return new Configured<>(provider, resolved.consumedKeys(), resolved.identity(), resolved.secretIdentity());
            }

            private StorageProvider provider(C config) {
                adapter.checkConfig(config, nodeSettings);
                return new BlobStoreStorageProvider<>(
                    adapter,
                    config,
                    store -> plugin.registry().store(store),
                    nodeSettings,
                    credentialPolicy::managedIdentityEnabled
                );
            }
        };
    }

    @Override
    public Map<String, DataSourceValidator> datasourceValidators(Settings settings) {
        Map<String, DataSourceValidator> validators = new HashMap<>();
        for (StoreAdapter<?> adapter : ADAPTERS) {
            validators.put(adapter.type(), adapter.validator(settings));
        }
        return Map.copyOf(validators);
    }

    @Override
    public Set<String> datasourceSecretSettingNames() {
        Set<String> names = new HashSet<>();
        ADAPTERS.forEach(a -> names.addAll(a.secretSettingNames()));
        return Set.copyOf(names);
    }
}
