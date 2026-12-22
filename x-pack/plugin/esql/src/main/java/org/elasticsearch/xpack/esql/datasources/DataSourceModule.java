/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.watcher.ResourceWatcherService;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.Connector;
import org.elasticsearch.xpack.esql.datasources.spi.ConnectorFactory;
import org.elasticsearch.xpack.esql.datasources.spi.CredentialPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceUsageAccumulator;
import org.elasticsearch.xpack.esql.datasources.spi.DecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceFactory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorFactoryProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderServices;
import org.elasticsearch.xpack.esql.datasources.spi.TableCatalog;
import org.elasticsearch.xpack.esql.datasources.spi.TableCatalogFactory;
import org.elasticsearch.xpack.esql.datasources.spi.TestConnectionNotSupportedException;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Module that collects all data source implementations from plugins.
 *
 * <p>This module registers lazy delegating factories per-plugin so that heavy dependencies
 * (AWS SDK, Parquet, Arrow) are only loaded when a query targets that backend.
 * Capability declarations ({@link DataSourceCapabilities}) are used for cheap routing
 * and early validation without triggering classloading.
 */
public final class DataSourceModule implements Closeable {

    private static final Logger logger = LogManager.getLogger(DataSourceModule.class);

    private final StorageProviderRegistry storageProviderRegistry;
    private final FormatReaderRegistry formatReaderRegistry;
    private final Map<String, ExternalSourceFactory> sourceFactories;
    /**
     * Pre-built delegating probes for types whose PUT name differs from the URI scheme
     * (e.g. {@code "gcs"→gs factory}, {@code "azure"→wasbs factory}). Keyed by the user-facing PUT
     * type name. Built at construction from {@link DataSourcePlugin#testConnectionSchemes()}.
     */
    private final Map<String, StorageProviderFactory> testConnectionStorageProbes;
    private final DataSourceCredentials credentials;
    // TODO(#142815): backward-compat bridge — remove once table functions land.
    private final Map<String, SourceOperatorFactoryProvider> pluginFactories;
    private final List<Closeable> managedCloseables;
    private final DataSourceCapabilities capabilities;
    private final ExternalSourceMetrics externalSourceMetrics;
    private final DecompressionCodecRegistry codecRegistry;
    @Nullable
    private final AdmissionStallWatchdog admissionWatchdog;
    private final NodeByteBudget nodeByteBudget;
    @Nullable
    private final DatasetListingService listingService;
    @Nullable
    private final DiskSlabByteCache diskByteCache;

    public DataSourceModule(
        List<DataSourcePlugin> dataSourcePlugins,
        DataSourceCapabilities capabilities,
        Settings settings,
        BlockFactory blockFactory,
        ExecutorService executor,
        DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled
    ) {
        this(
            dataSourcePlugins,
            capabilities,
            settings,
            blockFactory,
            executor,
            credentials,
            managedIdentityEnabled,
            null,
            null,
            null,
            null,
            LocalFileAccess.UNRESTRICTED
        );
    }

    public DataSourceModule(
        List<DataSourcePlugin> dataSourcePlugins,
        DataSourceCapabilities capabilities,
        Settings settings,
        BlockFactory blockFactory,
        ExecutorService executor,
        DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        @Nullable ThreadPool threadPool,
        @Nullable Environment environment,
        @Nullable ResourceWatcherService resourceWatcherService,
        @Nullable MeterRegistry meterRegistry
    ) {
        this(
            dataSourcePlugins,
            capabilities,
            settings,
            blockFactory,
            executor,
            credentials,
            managedIdentityEnabled,
            threadPool,
            environment,
            resourceWatcherService,
            meterRegistry,
            LocalFileAccess.UNRESTRICTED,
            null
        );
    }

    public DataSourceModule(
        List<DataSourcePlugin> dataSourcePlugins,
        DataSourceCapabilities capabilities,
        Settings settings,
        BlockFactory blockFactory,
        ExecutorService executor,
        DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        @Nullable ThreadPool threadPool,
        @Nullable Environment environment,
        @Nullable ResourceWatcherService resourceWatcherService,
        @Nullable MeterRegistry meterRegistry,
        LocalFileAccess localFileAccess
    ) {
        this(
            dataSourcePlugins,
            capabilities,
            settings,
            blockFactory,
            executor,
            credentials,
            managedIdentityEnabled,
            threadPool,
            environment,
            resourceWatcherService,
            meterRegistry,
            localFileAccess,
            null
        );
    }

    /**
     * @param splitDiscoveryExecutor dedicated pool for Phase-2 split discovery (production:
     *                             {@code esql_external_io}). {@code null} falls back to {@code executor}
     *                             (the SPI/GENERIC pool, or {@code DIRECT} in short test constructors).
     */
    public DataSourceModule(
        List<DataSourcePlugin> dataSourcePlugins,
        DataSourceCapabilities capabilities,
        Settings settings,
        BlockFactory blockFactory,
        ExecutorService executor,
        DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        @Nullable ThreadPool threadPool,
        @Nullable Environment environment,
        @Nullable ResourceWatcherService resourceWatcherService,
        @Nullable MeterRegistry meterRegistry,
        LocalFileAccess localFileAccess,
        @Nullable ExecutorService splitDiscoveryExecutor
    ) {
        this(
            dataSourcePlugins,
            capabilities,
            settings,
            blockFactory,
            executor,
            credentials,
            managedIdentityEnabled,
            threadPool,
            environment,
            resourceWatcherService,
            meterRegistry,
            localFileAccess,
            splitDiscoveryExecutor,
            null
        );
    }

    /**
     * @param listingService how split discovery lists a dataset whose schema's listing was a prefix: production passes
     *                       the one over the node's watched listing caps and shared listing cache, so split discovery
     *                       is on the same caps and cache as resolution. {@code null} lists live under the node's own
     *                       settings, which is what the shorter constructors - tests - want.
     */
    public DataSourceModule(
        List<DataSourcePlugin> dataSourcePlugins,
        DataSourceCapabilities capabilities,
        Settings settings,
        BlockFactory blockFactory,
        ExecutorService executor,
        DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        @Nullable ThreadPool threadPool,
        @Nullable Environment environment,
        @Nullable ResourceWatcherService resourceWatcherService,
        @Nullable MeterRegistry meterRegistry,
        LocalFileAccess localFileAccess,
        @Nullable ExecutorService splitDiscoveryExecutor,
        @Nullable DatasetListingService listingService
    ) {
        this(
            dataSourcePlugins,
            capabilities,
            settings,
            blockFactory,
            executor,
            credentials,
            managedIdentityEnabled,
            // Test wiring: read the setting directly, as the managed-identity test constructors of
            // StorageProviderRegistry do. Production passes EsqlPlugin's dynamically updated supplier.
            () -> ExternalSourceSettings.FEDERATED_IDENTITY_ENABLED.get(settings != null ? settings : Settings.EMPTY),
            threadPool,
            environment,
            resourceWatcherService,
            meterRegistry,
            localFileAccess,
            splitDiscoveryExecutor,
            listingService,
            // Test wiring: read the setting directly, as the managed-identity test constructors of
            // StorageProviderRegistry do. Production passes the cache service's own live flag, which a
            // dynamic toggle moves.
            () -> ExternalSourceCacheSettings.CACHE_ENABLED.get(settings != null ? settings : Settings.EMPTY)
        );
    }

    /**
     * @param federatedIdentityEnabled whether providers may be built with federated (workload-identity) auth; applied,
     *                                 with {@code managedIdentityEnabled}, as the {@link CredentialPolicy} every plugin
     *                                 receives through {@link StorageProviderServices}
     */
    public DataSourceModule(
        List<DataSourcePlugin> dataSourcePlugins,
        DataSourceCapabilities capabilities,
        Settings settings,
        BlockFactory blockFactory,
        ExecutorService executor,
        DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        BooleanSupplier federatedIdentityEnabled,
        @Nullable ThreadPool threadPool,
        @Nullable Environment environment,
        @Nullable ResourceWatcherService resourceWatcherService,
        @Nullable MeterRegistry meterRegistry,
        LocalFileAccess localFileAccess,
        @Nullable ExecutorService splitDiscoveryExecutor,
        @Nullable DatasetListingService listingService,
        BooleanSupplier externalSourceCacheEnabled
    ) {
        this(
            dataSourcePlugins,
            capabilities,
            settings,
            blockFactory,
            executor,
            credentials,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            threadPool,
            environment,
            resourceWatcherService,
            meterRegistry,
            localFileAccess,
            splitDiscoveryExecutor,
            listingService,
            externalSourceCacheEnabled,
            (NodeEnvironment) null
        );
    }

    public DataSourceModule(
        List<DataSourcePlugin> dataSourcePlugins,
        DataSourceCapabilities capabilities,
        Settings settings,
        BlockFactory blockFactory,
        ExecutorService executor,
        DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        BooleanSupplier federatedIdentityEnabled,
        @Nullable ThreadPool threadPool,
        @Nullable Environment environment,
        @Nullable ResourceWatcherService resourceWatcherService,
        @Nullable MeterRegistry meterRegistry,
        LocalFileAccess localFileAccess,
        @Nullable ExecutorService splitDiscoveryExecutor,
        @Nullable DatasetListingService listingService,
        BooleanSupplier externalSourceCacheEnabled,
        @Nullable NodeEnvironment nodeEnvironment
    ) {
        this(
            dataSourcePlugins,
            capabilities,
            settings,
            blockFactory,
            executor,
            credentials,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            threadPool,
            environment,
            resourceWatcherService,
            meterRegistry,
            localFileAccess,
            splitDiscoveryExecutor,
            listingService,
            externalSourceCacheEnabled,
            nodeEnvironment,
            null
        );
    }

    public DataSourceModule(
        List<DataSourcePlugin> dataSourcePlugins,
        DataSourceCapabilities capabilities,
        Settings settings,
        BlockFactory blockFactory,
        ExecutorService executor,
        DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        BooleanSupplier federatedIdentityEnabled,
        @Nullable ThreadPool threadPool,
        @Nullable Environment environment,
        @Nullable ResourceWatcherService resourceWatcherService,
        @Nullable MeterRegistry meterRegistry,
        LocalFileAccess localFileAccess,
        @Nullable ExecutorService splitDiscoveryExecutor,
        @Nullable DatasetListingService listingService,
        BooleanSupplier externalSourceCacheEnabled,
        @Nullable NodeEnvironment nodeEnvironment,
        @Nullable ClusterSettings clusterSettings
    ) {
        this(
            dataSourcePlugins,
            capabilities,
            settings,
            blockFactory,
            executor,
            credentials,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            threadPool,
            environment,
            resourceWatcherService,
            meterRegistry,
            localFileAccess,
            splitDiscoveryExecutor,
            listingService,
            externalSourceCacheEnabled,
            nodeEnvironment != null && nodeEnvironment.hasNodeFile() && nodeEnvironment.dataPaths().length > 0
                ? nodeEnvironment.dataPaths()[0].path.resolve(DiskSlabByteCache.DIR_NAME)
                : null,
            nodeEnvironment != null && nodeEnvironment.hasNodeFile() && nodeEnvironment.dataPaths().length > 0
                ? nodeEnvironment.dataPaths()[0].fileStore
                : null,
            clusterSettings
        );
    }

    DataSourceModule(
        List<DataSourcePlugin> dataSourcePlugins,
        DataSourceCapabilities capabilities,
        Settings settings,
        BlockFactory blockFactory,
        ExecutorService executor,
        DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        BooleanSupplier federatedIdentityEnabled,
        @Nullable ThreadPool threadPool,
        @Nullable Environment environment,
        @Nullable ResourceWatcherService resourceWatcherService,
        @Nullable MeterRegistry meterRegistry,
        LocalFileAccess localFileAccess,
        @Nullable ExecutorService splitDiscoveryExecutor,
        @Nullable DatasetListingService listingService,
        BooleanSupplier externalSourceCacheEnabled,
        @Nullable Path diskCacheDir,
        @Nullable FileStore diskCacheFileStore
    ) {
        this(
            dataSourcePlugins,
            capabilities,
            settings,
            blockFactory,
            executor,
            credentials,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            threadPool,
            environment,
            resourceWatcherService,
            meterRegistry,
            localFileAccess,
            splitDiscoveryExecutor,
            listingService,
            externalSourceCacheEnabled,
            diskCacheDir,
            diskCacheFileStore,
            null
        );
    }

    DataSourceModule(
        List<DataSourcePlugin> dataSourcePlugins,
        DataSourceCapabilities capabilities,
        Settings settings,
        BlockFactory blockFactory,
        ExecutorService executor,
        DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        BooleanSupplier federatedIdentityEnabled,
        @Nullable ThreadPool threadPool,
        @Nullable Environment environment,
        @Nullable ResourceWatcherService resourceWatcherService,
        @Nullable MeterRegistry meterRegistry,
        LocalFileAccess localFileAccess,
        @Nullable ExecutorService splitDiscoveryExecutor,
        @Nullable DatasetListingService listingService,
        BooleanSupplier externalSourceCacheEnabled,
        @Nullable Path diskCacheDir,
        @Nullable FileStore diskCacheFileStore,
        @Nullable ClusterSettings clusterSettings
    ) {
        this.capabilities = capabilities;
        this.credentials = credentials;
        // Always create a live accumulator so phone-home counters work even when APM is disabled.
        DataSourceUsageAccumulator accumulator = new DataSourceUsageAccumulator();
        this.externalSourceMetrics = new ExternalSourceMetrics(meterRegistry != null ? meterRegistry : MeterRegistry.NOOP, accumulator);
        LocalFileAccess effectiveLocalFileAccess = localFileAccess != null ? localFileAccess : LocalFileAccess.UNRESTRICTED;
        // Off-timer scheduler for the async read-retry backoff, so a retry does not park a worker
        // thread on Thread.sleep while it waits; DIRECT (run promptly on the executor) when no
        // ThreadPool is supplied (tests). Retry *start* hops onto esql_external_io (split-discovery
        // executor), never GENERIC: that pool must not issue blob GETs. Prefetch passes
        // Runnable::run; scheduling onto that would run tryAcquire on [scheduler]. Preload parks
        // esql_external_io on timed actionGet; same-pool retry queues until that wait expires.
        RetryScheduler retryScheduler = retryStartScheduler(threadPool, splitDiscoveryExecutor);
        AdmissionStallWatchdog watchdog = null;
        AdmissionTracker admissionTracker = AdmissionTracker.NOOP;
        if (threadPool != null) {
            watchdog = new AdmissionStallWatchdog(threadPool, meterRegistry != null ? meterRegistry : MeterRegistry.NOOP);
            admissionTracker = watchdog;
        }
        this.admissionWatchdog = watchdog;

        Settings effectiveSettings = settings != null ? settings : Settings.EMPTY;
        boolean diskCacheEnabled = ExternalSourceCacheSettings.DISK_CACHE_ENABLED.get(effectiveSettings);
        long diskCacheMaxSize = ExternalSourceCacheSettings.DISK_CACHE_MAX_SIZE.get(effectiveSettings).getBytes();
        boolean diskCacheRangeReads = ExternalSourceCacheSettings.DISK_CACHE_RANGE_READS_ENABLED.get(effectiveSettings);
        DiskSlabByteCache.DataAdmission diskCacheAdmission = DiskSlabByteCache.DataAdmission.parse(
            ExternalSourceCacheSettings.DISK_CACHE_DATA_ADMISSION.get(effectiveSettings)
        );
        DiskSlabByteCache createdDiskCache = null;
        if (diskCacheEnabled && diskCacheMaxSize > 0 && diskCacheDir != null) {
            try {
                createdDiskCache = DiskSlabByteCache.openFromDataPath(
                    diskCacheDir,
                    diskCacheFileStore,
                    diskCacheMaxSize,
                    diskCacheRangeReads,
                    diskCacheAdmission,
                    effectiveSettings,
                    clusterSettings
                );
                if (createdDiskCache != null) {
                    logger.info(
                        "ES|QL disk byte cache enabled at [{}] (max_size=[{}], effective_max=[{}], range_reads=[{}], admission=[{}])",
                        diskCacheDir,
                        diskCacheMaxSize,
                        createdDiskCache.maxWeightBytes(),
                        diskCacheRangeReads,
                        diskCacheAdmission
                    );
                }
            } catch (IOException e) {
                logger.warn(() -> "failed to initialize ES|QL disk byte cache at [" + diskCacheDir + "]; continuing without disk cache", e);
            }
        }
        this.diskByteCache = createdDiskCache;

        this.storageProviderRegistry = new StorageProviderRegistry(
            settings,
            credentials,
            managedIdentityEnabled,
            retryScheduler,
            effectiveLocalFileAccess,
            admissionTracker,
            threadPool != null ? threadPool.getThreadContext() : null,
            this.diskByteCache,
            diskCacheRangeReads
        );

        this.codecRegistry = new DecompressionCodecRegistry();
        List<Closeable> closeables = new ArrayList<>();
        if (this.diskByteCache != null) {
            closeables.add(this.diskByteCache);
        }
        FormatReaderRegistry formatReaders = null;
        try {
            ExternalByteCache discoveredExternalByteCache = this.diskByteCache;
            String externalByteCacheOwner = this.diskByteCache != null ? DiskSlabByteCache.class.getName() : null;
            for (DataSourcePlugin plugin : dataSourcePlugins) {
                for (DecompressionCodec codec : plugin.decompressionCodecs(settings, executor)) {
                    this.codecRegistry.register(codec);
                }
                ExternalByteCache candidateByteCache = plugin.externalByteCache(settings);
                if (candidateByteCache != null) {
                    if (candidateByteCache instanceof Closeable closeableByteCache) {
                        closeables.add(closeableByteCache);
                    }
                    if (discoveredExternalByteCache != null) {
                        throw new IllegalStateException(
                            "Multiple ExternalByteCache implementations registered: ["
                                + externalByteCacheOwner
                                + "] and ["
                                + plugin.getClass().getName()
                                + "]"
                        );
                    }
                    discoveredExternalByteCache = candidateByteCache;
                    externalByteCacheOwner = plugin.getClass().getName();
                }
            }
            this.nodeByteBudget = NodeByteBudgetService.forHeap();
            formatReaders = new FormatReaderRegistry(this.codecRegistry, this.nodeByteBudget, discoveredExternalByteCache);
            this.formatReaderRegistry = formatReaders;
            this.listingService = listingService;
            formatReaders.setAdmissionTracker(admissionTracker);

            Map<String, ExternalSourceFactory> sourceFactoryMap = new LinkedHashMap<>();
            Map<String, SourceOperatorFactoryProvider> operatorFactoryProviders = new HashMap<>();
            Map<String, String> registeredSchemes = new HashMap<>();
            Map<String, String> tcTypeToScheme = new HashMap<>();

            for (DataSourcePlugin plugin : dataSourcePlugins) {
                plugin.testConnectionSchemes().forEach((type, scheme) -> {
                    if (tcTypeToScheme.putIfAbsent(type, scheme) != null) {
                        throw new IllegalStateException("duplicate testConnectionSchemes entry for type [" + type + "]");
                    }
                });

                LazyPluginState state = new LazyPluginState(
                    plugin,
                    settings,
                    executor,
                    environment,
                    resourceWatcherService,
                    CredentialPolicy.of(managedIdentityEnabled, federatedIdentityEnabled)
                );

                // A DataSourcePlugin's storageProviders(StorageProviderServices) may allocate node-level
                // resources (e.g. token-file watchers). This SPI-discovery instance never receives the
                // node Plugin#close(), so close it here when the module shuts down. Anonymous test plugins
                // that only implement DataSourcePlugin (not Plugin) are not Closeable and are skipped.
                if (plugin instanceof Closeable closeablePlugin) {
                    closeables.add(closeablePlugin);
                }

                // Storage providers: register a delegating factory per declared scheme
                for (String scheme : plugin.supportedSchemes()) {
                    String existing = registeredSchemes.put(scheme, plugin.getClass().getName());
                    if (existing != null) {
                        throw new IllegalArgumentException("Storage provider for scheme [" + scheme + "] is already registered");
                    }
                    StorageProviderFactory delegating = new StorageProviderFactory() {
                        @Override
                        public StorageProvider create(Settings s) {
                            return real(scheme).create(s);
                        }

                        @Override
                        public Configured<StorageProvider> createTrackingConsumedKeys(Settings s, Map<String, Object> config) {
                            return real(scheme).createTrackingConsumedKeys(s, config);
                        }

                        @Override
                        public void testConnection(Map<String, Object> config) throws IOException {
                            real(scheme).testConnection(config);
                        }

                        @Override
                        @Nullable
                        public Set<String> configKeys() {
                            return real(scheme).configKeys();
                        }

                        private StorageProviderFactory real(String scheme) {
                            Map<String, StorageProviderFactory> factories = state.storageFactories();
                            StorageProviderFactory real = factories.get(scheme);
                            if (real == null) {
                                throw new IllegalArgumentException(
                                    "Plugin "
                                        + plugin.getClass().getName()
                                        + " declared scheme ["
                                        + scheme
                                        + "] but storageProviders() did not return it"
                                );
                            }
                            return real;
                        }
                    };
                    storageProviderRegistry.registerFactory(scheme, delegating);
                }

                // Format readers: register a delegating factory per declared format,
                // and pre-register extensions so hasExtension() works without triggering lazy init.
                for (FormatSpec spec : plugin.formatSpecs()) {
                    String format = spec.format();
                    FormatReaderFactory delegating = new FormatReaderFactory() {
                        @Override
                        public org.elasticsearch.xpack.esql.datasources.spi.FormatReader create(Settings s, BlockFactory bf) {
                            return real(format).create(s, bf);
                        }

                        @Override
                        public org.elasticsearch.xpack.esql.datasources.spi.FormatReader create(
                            Settings s,
                            BlockFactory bf,
                            @Nullable NodeByteBudget budget
                        ) {
                            return real(format).create(s, bf, budget);
                        }

                        @Override
                        public org.elasticsearch.xpack.esql.datasources.spi.FormatReader create(
                            Settings s,
                            BlockFactory bf,
                            @Nullable NodeByteBudget budget,
                            @Nullable ExternalByteCache byteCache
                        ) {
                            return real(format).create(s, bf, budget, byteCache);
                        }

                        private FormatReaderFactory real(String fmt) {
                            Map<String, FormatReaderFactory> factories = state.formatFactories();
                            FormatReaderFactory real = factories.get(fmt);
                            if (real == null) {
                                throw new IllegalArgumentException(
                                    "Plugin "
                                        + plugin.getClass().getName()
                                        + " declared format ["
                                        + fmt
                                        + "] but formatReaders() did not return it"
                                );
                            }
                            return real;
                        }
                    };
                    formatReaderRegistry.registerLazy(format, delegating, settings, blockFactory);
                    storageProviderRegistry.registerNonStorageKeys(spec.configKeys());
                    for (String ext : spec.extensions()) {
                        formatReaderRegistry.registerExtension(ext, format);
                    }
                }

                // Connectors: register lazy wrappers only for explicitly declared connector schemes
                Set<String> connectorSchemes = plugin.supportedConnectorSchemes();
                if (connectorSchemes.isEmpty() == false) {
                    LazyConnectorFactory lazyConnector = new LazyConnectorFactory(
                        state,
                        connectorSchemes,
                        plugin.getClass().getName(),
                        credentials
                    );
                    for (String scheme : connectorSchemes) {
                        sourceFactoryMap.putIfAbsent(scheme, lazyConnector);
                    }
                }

                // Table catalogs: register lazy wrappers
                for (String catalogType : plugin.supportedCatalogs()) {
                    LazyTableCatalogWrapper lazyCatalog = new LazyTableCatalogWrapper(
                        state,
                        catalogType,
                        closeables,
                        settings,
                        credentials,
                        formatReaderRegistry
                    );
                    if (sourceFactoryMap.put(catalogType, lazyCatalog) != null) {
                        throw new IllegalArgumentException("Source factory for type [" + catalogType + "] is already registered");
                    }
                }

                // TODO(#142815): operatorFactories() is a backward-compat bridge for plugins that haven't
                // migrated to ExternalSourceFactory.operatorFactory(). Remove once table functions land.
                Map<String, SourceOperatorFactoryProvider> newOperatorFactories = plugin.operatorFactories(settings);
                if (newOperatorFactories.isEmpty() == false) {
                    for (Map.Entry<String, SourceOperatorFactoryProvider> entry : newOperatorFactories.entrySet()) {
                        String sourceType = entry.getKey();
                        if (operatorFactoryProviders.put(sourceType, entry.getValue()) != null) {
                            throw new IllegalArgumentException(
                                "Operator factory for source type [" + sourceType + "] is already registered"
                            );
                        }
                    }
                }

            }

            // Register the framework-internal FileSourceFactory as a catch-all fallback.
            // It must be last so that plugin-provided factories (Iceberg, Flight) get priority.
            // Producer-thread allocations use each operator's ProducerMemory factory, built in
            // AsyncExternalSourceOperatorFactory.get(DriverContext); this factory no longer threads one in.
            FileSourceFactory fileFallback = new FileSourceFactory(
                storageProviderRegistry,
                formatReaderRegistry,
                codecRegistry,
                settings,
                splitDiscoveryExecutor != null ? splitDiscoveryExecutor : executor,
                effectiveLocalFileAccess,
                externalSourceMetrics,
                listingService,
                admissionTracker,
                externalSourceCacheEnabled
            );
            sourceFactoryMap.put("file", fileFallback);
            // Also register under each format name so OperatorFactoryRegistry can look up
            // by the sourceType returned from FormatReader.formatName() (e.g. "parquet", "csv").
            for (String formatName : capabilities.formats()) {
                sourceFactoryMap.putIfAbsent(formatName, fileFallback);
            }

            // Insertion order is load-bearing, so this cannot be Map.copyOf: that returns a map whose iteration order the
            // JDK documents as unspecified, silently discarding the "file factory last" ordering established above.
            // ExternalSourceResolver picks the FIRST factory whose canHandle claims a path, and the claims genuinely
            // overlap: the Iceberg catalog wrapper claims an extensionless s3 object (a table directory), and the file
            // factory's config-aware canHandle claims that same object whenever an explicit `format` is configured. With
            // an undefined order, which one resolves such a path would vary between nodes and restarts.
            this.sourceFactories = Collections.unmodifiableMap(new LinkedHashMap<>(sourceFactoryMap));
            // Pre-build the test-connection probe map keyed by user-facing PUT type names.
            // Each entry is a delegating StorageProviderFactory that resolves the scheme-registered
            // factory lazily (the registry is fully populated by the time testConnection() is called).
            Map<String, StorageProviderFactory> tcProbes = new LinkedHashMap<>();
            tcTypeToScheme.forEach((type, scheme) -> tcProbes.put(type, new StorageProviderFactory() {
                @Override
                public StorageProvider create(Settings s) {
                    return storageProviderRegistry.getFactory(scheme).create(s);
                }

                @Override
                public Configured<StorageProvider> createTrackingConsumedKeys(Settings s, Map<String, Object> config) {
                    return storageProviderRegistry.getFactory(scheme).createTrackingConsumedKeys(s, config);
                }

                @Override
                public void testConnection(Map<String, Object> config) throws IOException {
                    storageProviderRegistry.getFactory(scheme).testConnection(config);
                }
            }));
            this.testConnectionStorageProbes = Map.copyOf(tcProbes);
            this.pluginFactories = Map.copyOf(operatorFactoryProviders);
            this.managedCloseables = closeables;
        } catch (Throwable t) {
            List<Closeable> toClose = new ArrayList<>(closeables.size() + 3);
            if (admissionWatchdog != null) {
                toClose.add(admissionWatchdog);
            }
            if (formatReaders != null) {
                toClose.add(formatReaders);
            }
            toClose.add(storageProviderRegistry);
            toClose.addAll(closeables);
            for (Closeable closeable : toClose) {
                try {
                    closeable.close();
                } catch (Throwable closeEx) {
                    if (closeEx != t) {
                        t.addSuppressed(closeEx);
                    }
                }
            }
            throw t;
        }
    }

    /**
     * Retry start hops onto {@code esql_external_io} ({@code retryStart}), ignoring the caller
     * executor passed to {@link RetryScheduler#schedule}. Prefetch uses {@code Runnable::run};
     * scheduling onto that would run {@link ConcurrencyLimiter#tryAcquire} on {@code [scheduler]}.
     * GENERIC must not issue blob GETs. Preload may park {@code esql_external_io} on timed
     * {@code actionGet}; a same-pool retry waits until that bound expires.
     * Completion still uses the caller executor.
     */
    static RetryScheduler retryStartScheduler(@Nullable ThreadPool threadPool, @Nullable Executor retryStart) {
        if (threadPool == null || retryStart == null) {
            return RetryScheduler.DIRECT;
        }
        return (command, delayMillis, ignoredCallerExecutor) -> threadPool.schedule(
            command,
            TimeValue.timeValueMillis(Math.max(0L, delayMillis)),
            retryStart
        );
    }

    @Override
    public void close() throws IOException {
        List<Closeable> all = new ArrayList<>();
        if (admissionWatchdog != null) {
            all.add(admissionWatchdog);
        }
        all.add(formatReaderRegistry);
        all.add(storageProviderRegistry);
        all.addAll(managedCloseables);
        IOUtils.close(all);
    }

    public DataSourceCapabilities capabilities() {
        return capabilities;
    }

    public StorageProviderRegistry storageProviderRegistry() {
        return storageProviderRegistry;
    }

    public FormatReaderRegistry formatReaderRegistry() {
        return formatReaderRegistry;
    }

    public Map<String, ExternalSourceFactory> sourceFactories() {
        return sourceFactories;
    }

    /** The node-level external-source telemetry holder. Always a live instance backed by a real {@link DataSourceUsageAccumulator}. */
    public ExternalSourceMetrics externalSourceMetrics() {
        return externalSourceMetrics;
    }

    /** Shared I/O byte tickets for this node. */
    public NodeByteBudget nodeByteBudget() {
        return nodeByteBudget;
    }

    /** Node-local SSD byte cache when enabled, or {@code null} otherwise. */
    @Nullable
    public DiskSlabByteCache diskByteCache() {
        return diskByteCache;
    }

    /** Shared listing service when wired at module creation, or {@code null} in minimal test setups. */
    @Nullable
    public DatasetListingService datasetListingService() {
        return listingService;
    }

    /** Null when this module was built without a {@link ThreadPool} (unit-test constructors). */
    @Nullable
    public AdmissionStallWatchdog admissionWatchdog() {
        return admissionWatchdog;
    }

    /**
     * Writes live admission gauges (used, limit, untracked, waiters, rescues, permits) into
     * {@code counters} under {@code datasources.admission.*}.
     */
    public void populateAdmissionStats(org.elasticsearch.xpack.core.watcher.common.stats.Counters counters) {
        DataSourceCounters.populateAdmission(counters, nodeByteBudget, admissionWatchdog, permitSnapshots());
    }

    /** Live {@code [available, max]} per scheme that has a permit limiter. */
    public Map<String, int[]> permitSnapshots() {
        return storageProviderRegistry == null ? Map.of() : storageProviderRegistry.permitSnapshots();
    }

    /**
     * Toggles byte-budget rescue. Production wires this to
     * {@link ExternalSourceSettings#ADMISSION_RESCUE_ENABLED}.
     */
    public void setAdmissionRescueEnabled(boolean enabled) {
        if (admissionWatchdog != null) {
            admissionWatchdog.setRescueEnabled(enabled);
        }
    }

    public DecompressionCodecRegistry codecRegistry() {
        return codecRegistry;
    }

    /**
     * Tests the live connection for the given data source type and raw settings. The settings are passed
     * as-is to the factory: plaintext values (from a not-yet-saved data source) and
     * {@link org.elasticsearch.xpack.encryption.spi.EncryptedData} values (from a saved data source) are
     * both handled correctly — the {@link LazyConnectorFactory} calls
     * {@link org.elasticsearch.xpack.esql.datasources.DataSourceCredentials#decryptInPlace} before delegating,
     * which is a no-op for non-{@code EncryptedData} values.
     *
     * @param type the data source type identifier (e.g. {@code "s3"}, {@code "flight"})
     * @param rawSettings raw settings map; may be empty but must not be {@code null}
     * @return {@link TestConnectionResult#SUCCESS} if the probe passed,
     *         {@link TestConnectionResult#UNTESTABLE} if the type is valid but has no probe,
     *         or {@link TestConnectionResult.Failure} if the probe ran but failed
     * @throws IllegalArgumentException if no factory is registered for the data source type (HTTP 400)
     */
    public TestConnectionResult testConnection(String type, Map<String, Object> rawSettings) {
        // Resolve the factory before entering the try block so that "unknown type" IAE is thrown
        // unconditionally and always maps to HTTP 400 — not caught as a soft failure.
        ExternalSourceFactory extFactory = sourceFactories.get(type);
        StorageProviderFactory spFactory = null;
        if (extFactory == null) {
            // Direct scheme lookup: works when the PUT type name matches the URI scheme (e.g. "s3").
            spFactory = storageProviderRegistry.getFactory(type);
            if (spFactory == null) {
                // Pre-built probe map: handles types whose PUT name differs from the URI scheme
                // (e.g. "gcs" → gs factory, "azure" → wasbs factory, "local" → file factory).
                spFactory = testConnectionStorageProbes.get(type);
            }
        }
        if (extFactory == null && spFactory == null) {
            throw new IllegalArgumentException("No factory registered for data source type [" + type + "]");
        }
        try {
            if (extFactory != null) {
                extFactory.testConnection(rawSettings);
            } else {
                spFactory.testConnection(credentials.decryptInPlace(rawSettings));
            }
            return TestConnectionResult.SUCCESS;
        } catch (TestConnectionNotSupportedException e) {
            return new TestConnectionResult.Untestable(e.userReason());
        } catch (IOException | RuntimeException e) {
            // Surface the raw SDK message as the failure reason: probe failures carry user-relevant
            // diagnostic info (e.g. "The AWS Access Key Id you provided does not exist in our records").
            // Transport-level failures are intentionally NOT included here; they are mapped to
            // untestable by the coordinator because they contain internal strings (action names, node
            // addresses) that must not appear in a public response.
            String msg = e.getMessage() != null ? e.getMessage() : e.getClass().getName();
            return TestConnectionResult.failure(msg);
        }
    }

    /**
     * Convenience overload that backs BOTH registry roles with a single executor. This collapses the
     * page-consumer/coordination role and the read/parse role onto one pool, which is the exact wiring that
     * deadlocks multi-file text reads in production (a full pool of blocked parser workers with no free thread
     * left to run the drain that consumes them). It is safe only for synchronous / single-threaded callers
     * (e.g. {@code Runnable::run} in tests). Production wiring must use
     * {@link #createOperatorFactoryRegistry(Executor, Executor)} with two distinct pools —
     * see {@code TransportEsqlQueryAction}.
     */
    public OperatorFactoryRegistry createOperatorFactoryRegistry(Executor executor) {
        return createOperatorFactoryRegistry(executor, executor);
    }

    public OperatorFactoryRegistry createOperatorFactoryRegistry(Executor executor, Executor fileReadExecutor) {
        return new OperatorFactoryRegistry(sourceFactories, pluginFactories, executor, fileReadExecutor);
    }

    /**
     * Per-plugin lazy state that caches the results of each factory method.
     * Factory methods are only called when first needed, deferring heavy classloading.
     */
    static class LazyPluginState {
        private final DataSourcePlugin plugin;
        private final Settings settings;
        private final ExecutorService executor;
        @Nullable
        private final Environment environment;
        @Nullable
        private final ResourceWatcherService resourceWatcherService;
        private final CredentialPolicy credentialPolicy;
        private volatile Map<String, StorageProviderFactory> storageFactoriesCache;
        private volatile Map<String, FormatReaderFactory> formatFactoriesCache;
        private volatile Map<String, ConnectorFactory> connectorFactoriesCache;
        private volatile Map<String, TableCatalogFactory> catalogFactoriesCache;

        LazyPluginState(
            DataSourcePlugin plugin,
            Settings settings,
            ExecutorService executor,
            @Nullable Environment environment,
            @Nullable ResourceWatcherService resourceWatcherService,
            CredentialPolicy credentialPolicy
        ) {
            this.plugin = plugin;
            this.settings = settings;
            this.executor = executor;
            this.environment = environment;
            this.resourceWatcherService = resourceWatcherService;
            this.credentialPolicy = credentialPolicy;
        }

        Map<String, StorageProviderFactory> storageFactories() {
            if (storageFactoriesCache == null) {
                synchronized (this) {
                    if (storageFactoriesCache == null) {
                        storageFactoriesCache = plugin.storageProviders(
                            new StorageProviderServices(settings, executor, environment, resourceWatcherService, credentialPolicy)
                        );
                    }
                }
            }
            return storageFactoriesCache;
        }

        Map<String, FormatReaderFactory> formatFactories() {
            if (formatFactoriesCache == null) {
                synchronized (this) {
                    if (formatFactoriesCache == null) {
                        formatFactoriesCache = plugin.formatReaders(settings);
                    }
                }
            }
            return formatFactoriesCache;
        }

        Map<String, ConnectorFactory> connectorFactories() {
            if (connectorFactoriesCache == null) {
                synchronized (this) {
                    if (connectorFactoriesCache == null) {
                        connectorFactoriesCache = plugin.connectors(settings);
                    }
                }
            }
            return connectorFactoriesCache;
        }

        Map<String, TableCatalogFactory> catalogFactories() {
            if (catalogFactoriesCache == null) {
                synchronized (this) {
                    if (catalogFactoriesCache == null) {
                        catalogFactoriesCache = plugin.tableCatalogs(settings);
                    }
                }
            }
            return catalogFactoriesCache;
        }
    }

    /**
     * Lazy connector wrapper whose canHandle() checks declared schemes without loading the plugin.
     */
    static class LazyConnectorFactory implements ConnectorFactory {
        private final LazyPluginState state;
        private final Set<String> declaredSchemes;
        private final String pluginName;
        private final DataSourceCredentials credentials;
        private volatile ConnectorFactory delegate;

        LazyConnectorFactory(LazyPluginState state, Set<String> declaredSchemes, String pluginName, DataSourceCredentials credentials) {
            this.state = state;
            this.declaredSchemes = declaredSchemes;
            this.pluginName = pluginName;
            this.credentials = credentials;
        }

        @Override
        public String type() {
            return resolveDelegate().type();
        }

        @Override
        public boolean canHandle(String location) {
            if (location == null) {
                return false;
            }
            try {
                String scheme = extractScheme(location);
                return declaredSchemes.contains(scheme);
            } catch (IllegalArgumentException e) {
                return false;
            }
        }

        @Override
        public SourceMetadata resolveMetadata(String location, Map<String, Object> config) {
            return resolveDelegate().resolveMetadata(location, credentials.decryptInPlace(config));
        }

        @Override
        public void validateConfig(String location, Map<String, Object> config) {
            resolveDelegate().validateConfig(location, credentials.decryptInPlace(config));
        }

        @Override
        public void validateConfig(String location, Map<String, Object> config, Consumer<String> warningSink) {
            // Forward the sink rather than inheriting the interface default, which would drop it and
            // fall back to the two-argument form -- losing the resolver's buffered warning routing.
            resolveDelegate().validateConfig(location, credentials.decryptInPlace(config), warningSink);
        }

        @Override
        public Connector open(Map<String, Object> config) {
            return resolveDelegate().open(credentials.decryptInPlace(config));
        }

        @Override
        public void testConnection(Map<String, Object> config) throws IOException {
            resolveDelegate().testConnection(credentials.decryptInPlace(config));
        }

        @Override
        public SourceOperatorFactoryProvider operatorFactory() {
            return resolveDelegate().operatorFactory();
        }

        private ConnectorFactory resolveDelegate() {
            if (delegate == null) {
                synchronized (this) {
                    if (delegate == null) {
                        Map<String, ConnectorFactory> connectors = state.connectorFactories();
                        if (connectors.isEmpty()) {
                            throw new IllegalStateException("Plugin " + pluginName + " declared schemes but connectors() returned empty");
                        }
                        if (connectors.size() > 1) {
                            throw new IllegalStateException(
                                "Plugin "
                                    + pluginName
                                    + " returned multiple connectors "
                                    + connectors.keySet()
                                    + "; lazy mode supports a single connector per plugin"
                            );
                        }
                        delegate = connectors.values().iterator().next();
                    }
                }
            }
            return delegate;
        }

        private static String extractScheme(String location) {
            int colonIdx = location.indexOf("://");
            if (colonIdx <= 0) {
                throw new IllegalArgumentException("No scheme in location: " + location);
            }
            return location.substring(0, colonIdx).toLowerCase(Locale.ROOT);
        }
    }

    /**
     * Lazy table catalog wrapper whose canHandle() uses heuristics (S3 scheme + no file extension)
     * without loading Iceberg classes.
     *
     * <p>Decryption step: every config-map entry exposed by this wrapper passes through the wrapper's
     * {@link DataSourceCredentials#decryptInPlace(java.util.Map)} before delegation. The wrapper
     * deliberately exposes only the {@link ExternalSourceFactory} surface — direct callers of the
     * underlying {@link org.elasticsearch.xpack.esql.datasources.spi.TableCatalog#planScan(String, java.util.Map, java.util.List)}
     * (no in-tree callers today; Iceberg is the only implementor) must route their config through
     * {@code decryptInPlace} before invocation, or widen this wrapper to forward {@code planScan} the same way.
     */
    static class LazyTableCatalogWrapper implements ExternalSourceFactory {
        private final LazyPluginState state;
        private final String catalogType;
        private final List<Closeable> managedCloseables;
        private final Settings settings;
        private final DataSourceCredentials credentials;
        private final FormatReaderRegistry formatReaderRegistry;
        private volatile TableCatalog delegate;

        LazyTableCatalogWrapper(
            LazyPluginState state,
            String catalogType,
            List<Closeable> managedCloseables,
            Settings settings,
            DataSourceCredentials credentials,
            FormatReaderRegistry formatReaderRegistry
        ) {
            this.state = state;
            this.catalogType = catalogType;
            this.managedCloseables = managedCloseables;
            this.settings = settings;
            this.credentials = credentials;
            this.formatReaderRegistry = formatReaderRegistry;
        }

        @Override
        public String type() {
            return catalogType;
        }

        @Override
        public boolean canHandle(String path) {
            if (path == null) {
                return false;
            }
            try {
                StoragePath sp = StoragePath.of(path);
                String scheme = sp.scheme();
                if (Set.of("s3", "s3a", "s3n").contains(scheme) == false) {
                    return false;
                }
                String obj = sp.objectName();
                if (obj != null) {
                    int dot = obj.lastIndexOf('.');
                    if (dot >= 0 && dot < obj.length() - 1) {
                        return false;
                    }
                }
                return true;
            } catch (IllegalArgumentException e) {
                return false;
            }
        }

        /**
         * Declines when the config names an explicit registered file format (mirrors the complementary claim in
         * {@link FileSourceFactory#canHandle(String, Map)}). Without this override the path-only form would win
         * the factory race for every extensionless S3 object, even when the config carries an authoritative
         * {@code format} setting — causing the catalog's {@code validateConfig} to reject the setting as unknown
         * on the synchronous anchor-footer read path that strict mappings trigger.
         */
        @Override
        public boolean canHandle(String path, Map<String, Object> config) {
            if (config != null && config.isEmpty() == false) {
                String format = FormatNameResolver.resolve(config, "");
                if (format != null && formatReaderRegistry.hasFormat(format)) {
                    return false;
                }
            }
            return canHandle(path);
        }

        @Override
        public SourceMetadata resolveMetadata(String location, Map<String, Object> config) {
            return resolveDelegate().resolveMetadata(location, credentials.decryptInPlace(config));
        }

        @Override
        public void validateConfig(String location, Map<String, Object> config) {
            resolveDelegate().validateConfig(location, credentials.decryptInPlace(config));
        }

        @Override
        public void validateConfig(String location, Map<String, Object> config, Consumer<String> warningSink) {
            // Forward the sink rather than inheriting the interface default, which would drop it and
            // fall back to the two-argument form -- losing the resolver's buffered warning routing.
            resolveDelegate().validateConfig(location, credentials.decryptInPlace(config), warningSink);
        }

        @Override
        public SourceOperatorFactoryProvider operatorFactory() {
            return resolveDelegate().operatorFactory();
        }

        private TableCatalog resolveDelegate() {
            if (delegate == null) {
                synchronized (this) {
                    if (delegate == null) {
                        Map<String, TableCatalogFactory> factories = state.catalogFactories();
                        TableCatalogFactory factory = factories.get(catalogType);
                        if (factory == null) {
                            throw new IllegalStateException(
                                "Plugin declared catalog [" + catalogType + "] but tableCatalogs() did not return it"
                            );
                        }
                        TableCatalog catalog = factory.create(settings);
                        synchronized (managedCloseables) {
                            managedCloseables.add(catalog);
                        }
                        delegate = catalog;
                    }
                }
            }
            return delegate;
        }
    }
}
