/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalByteCache;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;

/**
 * Extension point for data source implementations.
 * Plugins implementing this interface will be discovered by ESQL at startup
 * via Elasticsearch's plugin discovery mechanism.
 *
 * <p>This interface allows plugins to provide:
 * <ul>
 *   <li>Storage providers (S3, GCS, Azure, HTTP) for accessing data - keyed by URI scheme</li>
 *   <li>Format readers (Parquet, CSV, ORC) for parsing data files - keyed by format name</li>
 *   <li>Table catalog connectors (Iceberg, Delta Lake) for table metadata - keyed by catalog type</li>
 *   <li>Custom operator factories for complex datasources - keyed by source type</li>
 *   <li>Decompression codecs for compound extensions (e.g. .csv.gz) - via {@link #decompressionCodecs(Settings)} or
 *       {@link #decompressionCodecs(Settings, ExecutorService)}</li>
 * </ul>
 *
 * <p>All methods have default implementations returning empty maps/lists, allowing
 * plugins to implement only the capabilities they provide.
 *
 * <p>Note: Method names follow the project convention of omitting the "get" prefix
 * since there are no corresponding setters.
 */
public interface DataSourcePlugin {

    /**
     * URI schemes whose storage providers this plugin supplies (e.g. "s3", "gs", "http").
     * Called once at registration time; must be cheap (no I/O, no heavy deps).
     * Connector plugins should use {@link #supportedConnectorSchemes()} instead.
     */
    default Set<String> supportedSchemes() {
        return Set.of();
    }

    /**
     * Maps logical data-source type names (as accepted by PUT /_query/data_source) to the primary URI
     * scheme used to look up this plugin's storage provider factory for test-connection purposes.
     *
     * <p>Override when the PUT type name differs from the URI scheme. For example, the GCS plugin
     * uses type {@code "gcs"} for PUT but registers its factory under scheme {@code "gs"}; the Azure
     * plugin uses type {@code "azure"} but registers under {@code "wasbs"}; the HTTP plugin uses type
     * {@code "local"} but registers under {@code "file"}.
     *
     * <p>Plugins whose type name already matches a URI scheme (e.g. S3 type {@code "s3"} → scheme
     * {@code "s3"}, or HTTP type {@code "http"} → scheme {@code "http"}) do not need to override —
     * the direct lookup in {@code DataSourceModule.testConnection} already finds the correct factory.
     */
    default Map<String, String> testConnectionSchemes() {
        return Map.of();
    }

    /**
     * URI schemes handled by this plugin's connectors (e.g. "flight", "grpc").
     * Separate from {@link #supportedSchemes()} which is for storage providers.
     */
    default Set<String> supportedConnectorSchemes() {
        return Set.of();
    }

    /**
     * Format descriptors this plugin provides. Each {@link FormatSpec} pairs a logical
     * format name with the file extensions that select it. Format names must match
     * the keys returned by {@link #formatReaders(Settings)}.
     */
    default Set<FormatSpec> formatSpecs() {
        return Set.of();
    }

    /**
     * Catalog types this plugin provides (e.g. "iceberg").
     * Keys must match {@link #tableCatalogs(Settings)} keys.
     */
    default Set<String> supportedCatalogs() {
        return Set.of();
    }

    default Map<String, StorageProviderFactory> storageProviders(Settings settings) {
        return Map.of();
    }

    default Map<String, StorageProviderFactory> storageProviders(Settings settings, ExecutorService executor) {
        return storageProviders(settings);
    }

    /**
     * Storage providers with access to node-level services ({@link StorageProviderServices}).
     * Plugins that need the node {@link org.elasticsearch.env.Environment} or
     * {@link org.elasticsearch.watcher.ResourceWatcherService} — e.g. to resolve or watch
     * operator-managed token symlinks under {@code ${ES_PATH_CONF}} — should override this method.
     *
     * <p>The default delegates to {@link #storageProviders(Settings, ExecutorService)}, so plugins
     * with no node-context needs can keep overriding the simpler signatures unchanged.
     *
     * <p>Lifecycle: this method may allocate node-level resources (file watchers, clients). The
     * {@code DataSourceModule} closes every {@link java.io.Closeable} {@code DataSourcePlugin} when it
     * shuts down, so implementations must release those resources in {@code close()} and tolerate a
     * {@code close()} that runs without any prior {@code storageProviders} call.
     */
    default Map<String, StorageProviderFactory> storageProviders(StorageProviderServices services) {
        return storageProviders(services.settings(), services.executor());
    }

    default Map<String, FormatReaderFactory> formatReaders(Settings settings) {
        return Map.of();
    }

    /**
     * Decompression codecs this plugin provides (e.g. gzip for .gz, .gzip).
     * Used for compound extensions like .csv.gz or .ndjson.gz.
     */
    default List<DecompressionCodec> decompressionCodecs(Settings settings) {
        return List.of();
    }

    /**
     * Decompression codecs with access to the datasource module's Elasticsearch-managed
     * {@link ExecutorService} (typically the {@code generic} thread pool).
     * Codecs that parallelize work (e.g. scanning compressed block boundaries) should use this executor
     * instead of creating ad-hoc thread pools.
     */
    default List<DecompressionCodec> decompressionCodecs(Settings settings, ExecutorService executor) {
        return decompressionCodecs(settings);
    }

    // Complete external source factories
    default Map<String, ExternalSourceFactory> sourceFactories(Settings settings) {
        return Map.of();
    }

    // FIXME: the methods below are superseded by sourceFactories() and ExternalSourceFactory capabilities.
    // Migrate plugins from connectors()/tableCatalogs() to sourceFactories(),
    // and from operatorFactories() to ExternalSourceFactory methods.
    default Map<String, TableCatalogFactory> tableCatalogs(Settings settings) {
        return Map.of();
    }

    default Map<String, SourceOperatorFactoryProvider> operatorFactories(Settings settings) {
        return Map.of();
    }

    default Map<String, ConnectorFactory> connectors(Settings settings) {
        return Map.of();
    }

    default List<NamedWriteableRegistry.Entry> namedWriteables() {
        return List.of();
    }

    /**
     * Profile schemas for the format-reader statuses contributed by this plugin.
     *
     * <p>The same variants should supply the plugin's named-writeable registrations, keeping the
     * transport discriminator and public profile discriminator in sync.
     */
    default List<ProfileSchema.Variant<FormatReaderStatus>> formatReaderProfileVariants() {
        return List.of();
    }

    /**
     * CRUD-time validators for datasource and dataset settings, keyed by type name.
     * Receives node {@link Settings} so implementations can read cluster admin overrides
     * (e.g. limits, allowed auth modes, default field values) when constructing validators.
     */
    default Map<String, DataSourceValidator> datasourceValidators(Settings settings) {
        return Map.of();
    }

    /**
     * Names of credential (secret) settings this plugin's data source type accepts on a PUT request.
     * Used by the REST layer to filter these values from the security audit log body.
     * <p>
     * This method is called unconditionally at startup — do not gate it on feature flags. A plugin that
     * is disabled at runtime may still have its type submitted in a request body, and SecurityRestFilter
     * wraps the request (filtering the body) before the handler can reject an unknown type. Omitting names
     * here when the plugin is disabled would leave those credential fields unfiltered.
     */
    default Set<String> datasourceSecretSettingNames() {
        return Set.of();
    }

    /**
     * Optional node-wide raw-byte cache (e.g. disk/SSD cache) replacing the default JVM-heap
     * {@link org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache} across columnar format
     * readers. At most one plugin on a node may return a non-null instance.
     */
    @Nullable
    default ExternalByteCache externalByteCache(Settings settings) {
        return null;
    }
}
