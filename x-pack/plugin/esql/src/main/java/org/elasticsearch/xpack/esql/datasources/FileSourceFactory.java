/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.datasources.cache.DatasetIdentity;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.cache.ReadConfigFingerprint;
import org.elasticsearch.xpack.esql.datasources.cache.StorageProviderCache;
import org.elasticsearch.xpack.esql.datasources.glob.ExclusionConfig;
import org.elasticsearch.xpack.esql.datasources.glob.FileOrderConfig;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownPredicates;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorAware;
import org.elasticsearch.xpack.esql.datasources.spi.ConfigKeyValidator;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceFactory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.ListingHint;
import org.elasticsearch.xpack.esql.datasources.spi.QueryAdmission;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorFactoryProvider;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.SplitProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;

import java.io.Closeable;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * Framework-internal factory that bridges the building-block registries
 * ({@link StorageProviderRegistry} + {@link FormatReaderRegistry}) into the
 * unified {@link ExternalSourceFactory} contract.
 *
 * <p>This is NOT an SPI extension — it is never returned by any DataSourcePlugin.
 * It is created by {@link DataSourceModule} itself and registered as a catch-all
 * fallback entry (key {@code "file"}) in the sourceFactories map.
 */
final class FileSourceFactory implements ExternalSourceFactory {

    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(FileSourceFactory.class);

    static final String CONFIG_FORMAT = "format";

    /**
     * Aggregated set of keys the coordinator-side path claims from a per-query configuration map.
     * Built from each component's own {@code CONFIG_KEYS} set so adding a new coordinator-level
     * configuration consumer requires updating only the consumer's own constant — the union here
     * picks it up automatically. Components contributing today: {@link ErrorPolicy},
     * {@link FileSplitProvider}, {@link PartitionConfig}, {@link PartitionSpec}, {@link FileOrderConfig}, the {@link #CONFIG_FORMAT}
     * override read by this class, and the {@link FormatNameResolver#CONFIG_READER} override read by the
     * format-name resolver.
     */
    static final Set<String> COORDINATOR_KEYS;

    /**
     * Coordinator keys deliberately NOT exposed as dataset settings: the
     * {@link FormatNameResolver#CONFIG_READER} override is intentionally not a dataset setting
     * (a reader alias selects between interchangeable readers for one format). {@link #CONFIG_FORMAT}
     * is a first-class dataset setting and is therefore part of the dataset vocabulary, not listed
     * here. Pinned against {@link #COORDINATOR_KEYS} and the dataset key set by
     * {@code FileSourceFactoryValidationTests} so neither can drift: any new coordinator key must
     * either be added to the dataset vocabulary or explicitly listed here.
     */
    static final Set<String> EXTERNAL_ONLY_KEYS = Set.of(FormatNameResolver.CONFIG_READER);

    /**
     * Handles existing problematic dataset configurations: before {@code schema_sample_size} became
     * format-scoped at PUT time, it could be registered on any dataset (e.g. Parquet) and is still stored
     * in cluster state. When such a stored key reaches a reader that does not consume it, it is ignored
     * with a warning instead of failing the query as an "unknown option". Applied to every query, because
     * nothing reliably marks a config as dataset-originated (the {@code _datasource} envelope is absent
     * when the parent data source has no settings).
     */
    static final Set<String> LEGACY_VOCABULARY_KEYS = Set.of(FileDataSourceValidator.SCHEMA_SAMPLE_SIZE);

    /**
     * Coordinator keys that do not identify what a cached record holds. Naming a key here is a claim that it
     * cannot change a single row or value a read produces, so each carries the reason it holds.
     * <p>
     * Getting one of these wrong lets two different reads share a record, which is a wrong answer rather
     * than a slow query — so the list is short and nothing joins it without a reason written beside it.
     */
    static final Set<String> COORDINATOR_IDENTITY_INERT_KEYS;

    static {
        Set<String> inert = new HashSet<>();
        // Split geometry partitions a file's bytes into ranges to read in parallel. It changes how the work is
        // divided, never which rows the file has or what they hold.
        inert.addAll(FileSplitProvider.CONFIG_KEYS);
        // A deprecated no-op: PartitionConfig.CONFIG_KEYS documents that fromConfig does not read it, and
        // FileSourceFactoryValidationTests pins that two configs differing only in it address one entry.
        inert.add(PartitionConfig.CONFIG_PARTITIONING_HIVE);
        // Bounds how much of a listing schema discovery samples. Nothing cached is derived under it: the
        // resolver only caches a listing it expanded without a bound.
        inert.add(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE);
        // Changes which files a set contains, which the file-set fingerprint already identifies. It cannot
        // change what any one file holds, and a per-file record is about one file.
        inert.addAll(ExclusionConfig.CONFIG_KEYS);
        // Selects between interchangeable readers for one format, which by definition read the same bytes the
        // same way.
        inert.add(FormatNameResolver.CONFIG_READER);
        // The envelope carrying the data source's settings rather than a setting. Its contents reach an
        // identity through the storage participant, and its credentials the secret identity that participant derives.
        inert.add(ExternalSourceResolver.DATASOURCE_CONFIG_KEY);
        COORDINATOR_IDENTITY_INERT_KEYS = Set.copyOf(inert);
    }

    /**
     * Whether a headered text file binds as a node before {@code esql_external_text_header_every_split} does, because
     * such a node may be in the cluster and read part of the query.
     */
    static boolean bindsHeaderByProvenance(TransportVersion minTransportVersion) {
        return minTransportVersion.supports(FileSplitProvider.ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT) == false;
    }

    /**
     * The identity of the coordinator's contribution to how a cached record was produced: the error policy, the
     * partitioning, the schema-resolution strategy, the listing order.
     * <p>
     * These belong to no reader and no storage provider — the coordinator consumes them itself — so it is the
     * participant that says what they identify, the same way a reader and a storage configuration do.
     */
    static String coordinatorIdentity(Map<String, Object> config) {
        return Configured.identityOf(config, COORDINATOR_KEYS, COORDINATOR_IDENTITY_INERT_KEYS);
    }

    static {
        Set<String> keys = new HashSet<>();
        keys.add(CONFIG_FORMAT);
        keys.add(FormatNameResolver.CONFIG_READER);
        keys.addAll(ErrorPolicy.CONFIG_KEYS);
        keys.addAll(FileSplitProvider.CONFIG_KEYS);
        keys.addAll(ExternalSourceResolver.CONFIG_KEYS);
        keys.addAll(PartitionConfig.CONFIG_KEYS);
        keys.addAll(PartitionSpec.CONFIG_KEYS);
        keys.addAll(ExclusionConfig.CONFIG_KEYS);
        keys.addAll(FileOrderConfig.CONFIG_KEYS);
        COORDINATOR_KEYS = Set.copyOf(keys);
    }

    private final StorageProviderRegistry storageRegistry;
    private final FormatReaderRegistry formatRegistry;
    private final DecompressionCodecRegistry codecRegistry;
    private final Settings settings;
    /**
     * Executor for Phase-2 split discovery (Parquet/ORC footer fan-out and record-boundary probes).
     * Production wires {@code esql_external_io}; tests may pass {@code null} and fall back to serial
     * discovery on the calling thread. Must not be {@code SEARCH} or {@code GENERIC}: those pools must
     * not issue object-store GETs, and {@code esql_external_io} must not join its own work.
     */
    @Nullable
    private final ExecutorService splitDiscoveryExecutor;
    /**
     * Gate for {@code file://} local-disk reads. Defaults to {@link LocalFileAccess#UNRESTRICTED} in
     * test-only constructors; production always goes through the full-arg constructor via {@link DataSourceModule}.
     */
    private final LocalFileAccess localFileAccess;
    // Node telemetry sink, threaded into the operator factory so opened storage objects publish read metrics.
    private final ExternalSourceMetrics externalSourceMetrics;
    /**
     * Per-node gate bounding concurrent stream-only-compressed segmentators on the shared {@code esql_external_io}
     * pool so their per-chunk parser tasks always have a free thread. This
     * factory is a per-node singleton (built once in {@link DataSourceModule}) and every read resolves to the same
     * node-level pool, so one controller here is shared across all queries/operators — no external registry needed.
     */
    private final StreamingSegmentatorAdmission segmentatorAdmission;
    /**
     * Handed to every split provider this factory makes, so a query whose schema's listing was a prefix lists the
     * rest under the cluster's live caps and through the listing cache resolution uses. {@code null} gives each
     * provider one over this factory's own settings with no cache, which is what the test-only constructors want.
     */
    @Nullable
    private final DatasetListingService listingService;
    /**
     * Whether the node's external-source cache is accepting writes. Statistics are harvested to populate that
     * cache, and {@link ExternalSourceCacheService#reconcileSourceStatsFromContributions} drops them when it is
     * off. A supplier rather than a flag: the setting is dynamic and this factory is a per-node singleton.
     */
    private final BooleanSupplier externalSourceCacheEnabled;
    /** One per node, so a dataset-layout warning is throttled across every query this factory serves. */
    private final NodeWarningThrottle warnings = new NodeWarningThrottle();

    FileSourceFactory(
        StorageProviderRegistry storageRegistry,
        FormatReaderRegistry formatRegistry,
        DecompressionCodecRegistry codecRegistry,
        Settings settings
    ) {
        this(storageRegistry, formatRegistry, codecRegistry, settings, null, LocalFileAccess.UNRESTRICTED, ExternalSourceMetrics.NOOP);
    }

    FileSourceFactory(
        StorageProviderRegistry storageRegistry,
        FormatReaderRegistry formatRegistry,
        DecompressionCodecRegistry codecRegistry,
        Settings settings,
        @Nullable ExecutorService splitDiscoveryExecutor
    ) {
        this(
            storageRegistry,
            formatRegistry,
            codecRegistry,
            settings,
            splitDiscoveryExecutor,
            LocalFileAccess.UNRESTRICTED,
            ExternalSourceMetrics.NOOP
        );
    }

    FileSourceFactory(
        StorageProviderRegistry storageRegistry,
        FormatReaderRegistry formatRegistry,
        DecompressionCodecRegistry codecRegistry,
        Settings settings,
        @Nullable ExecutorService splitDiscoveryExecutor,
        LocalFileAccess localFileAccess,
        ExternalSourceMetrics externalSourceMetrics
    ) {
        this(
            storageRegistry,
            formatRegistry,
            codecRegistry,
            settings,
            splitDiscoveryExecutor,
            localFileAccess,
            externalSourceMetrics,
            null
        );
    }

    FileSourceFactory(
        StorageProviderRegistry storageRegistry,
        FormatReaderRegistry formatRegistry,
        DecompressionCodecRegistry codecRegistry,
        Settings settings,
        @Nullable ExecutorService splitDiscoveryExecutor,
        LocalFileAccess localFileAccess,
        ExternalSourceMetrics externalSourceMetrics,
        @Nullable DatasetListingService listingService
    ) {
        this(
            storageRegistry,
            formatRegistry,
            codecRegistry,
            settings,
            splitDiscoveryExecutor,
            localFileAccess,
            externalSourceMetrics,
            listingService,
            AdmissionTracker.NOOP,
            // Test wiring: the setting, not the cache's live flag, so a dynamic toggle is not observed here.
            () -> ExternalSourceCacheSettings.CACHE_ENABLED.get(settings != null ? settings : Settings.EMPTY)
        );
    }

    FileSourceFactory(
        StorageProviderRegistry storageRegistry,
        FormatReaderRegistry formatRegistry,
        DecompressionCodecRegistry codecRegistry,
        Settings settings,
        @Nullable ExecutorService splitDiscoveryExecutor,
        LocalFileAccess localFileAccess,
        ExternalSourceMetrics externalSourceMetrics,
        @Nullable DatasetListingService listingService,
        AdmissionTracker admissionTracker,
        BooleanSupplier externalSourceCacheEnabled
    ) {
        Check.notNull(storageRegistry, "storageRegistry cannot be null");
        Check.notNull(formatRegistry, "formatRegistry cannot be null");
        this.storageRegistry = storageRegistry;
        this.formatRegistry = formatRegistry;
        this.codecRegistry = codecRegistry != null ? codecRegistry : new DecompressionCodecRegistry();
        this.settings = settings != null ? settings : Settings.EMPTY;
        this.splitDiscoveryExecutor = splitDiscoveryExecutor;
        this.localFileAccess = localFileAccess != null ? localFileAccess : LocalFileAccess.UNRESTRICTED;
        this.externalSourceMetrics = externalSourceMetrics != null ? externalSourceMetrics : ExternalSourceMetrics.NOOP;
        this.segmentatorAdmission = new StreamingSegmentatorAdmission(
            ExternalSourceSettings.maxConcurrentSegmentators(this.settings),
            admissionTracker
        );
        this.listingService = listingService;
        Check.notNull(externalSourceCacheEnabled, "externalSourceCacheEnabled cannot be null");
        this.externalSourceCacheEnabled = externalSourceCacheEnabled;
    }

    @Override
    public String type() {
        return "file";
    }

    @Override
    public boolean canHandle(String location) {
        if (location == null) {
            return false;
        }
        try {
            StoragePath path = StoragePath.of(location);
            if (storageRegistry.hasProvider(path.scheme()) == false) {
                return false;
            }
            String format = FormatNameResolver.datasetFormat(null, location, formatRegistry);
            return formatRegistry.hasFormat(format);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    @Override
    public boolean canHandle(String location, Map<String, Object> config) {
        // The path-only form already claims any resource whose extension maps to a known format.
        if (canHandle(location)) {
            return true;
        }
        // Otherwise the resource carries no extension to infer a format from (an extensionless object, a
        // bare prefix, or an authority). An explicit `format` (or `reader` alias) in the config is
        // authoritative: it names the reader directly, so detection is moot and we claim the resource
        // regardless of its object name — matching resolveReader, which honors an explicit format
        // unconditionally. `auto`/absent leave `format` null here and stay on the extension-based
        // path-only form above.
        if (location == null || config == null || config.isEmpty()) {
            return false;
        }
        try {
            StoragePath path = StoragePath.of(location);
            if (storageRegistry.hasProvider(path.scheme()) == false) {
                return false;
            }
            // Reject a location that names nothing to read — neither an authority nor a path (e.g. "s3://").
            // A file:// URI has an empty authority but a real absolute path, so it is not rejected here.
            boolean noHost = path.host() == null || path.host().isEmpty();
            boolean noPath = path.path() == null || path.path().isEmpty();
            if (noHost && noPath) {
                return false;
            }
            String format = FormatNameResolver.resolve(config, "");
            return format != null && formatRegistry.hasFormat(format);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    @Override
    public void validateConfig(String location, Map<String, Object> config) {
        // Direct callers run on a request thread, where HeaderWarning targets the caller's own
        // ThreadContext. The resolver calls the sink variant instead — it validates on the
        // metadata-read executor, where a direct HeaderWarning call would never reach the client.
        validateConfig(location, config, HeaderWarning::addWarning);
    }

    @Override
    public void validateConfig(String location, Map<String, Object> config, Consumer<String> warningSink) {
        // Gate file:// reads at planning time so the failure is clean and pre-execution.
        // This check runs before the empty-config early-return so bare file:// reads (no config)
        // are also validated — resolveMetadata calls validateConfig first, covering both paths.
        localFileAccess.check(location);
        if (config != null) {
            Object hivePartitioningValue = config.get(PartitionConfig.CONFIG_PARTITIONING_HIVE);
            if (hivePartitioningValue != null) {
                if ("false".equalsIgnoreCase(hivePartitioningValue.toString())) {
                    deprecationLogger.warn(
                        DeprecationCategory.API,
                        FileDataSourceValidator.HIVE_PARTITIONING_FALSE_DEPRECATION_KEY,
                        FileDataSourceValidator.HIVE_PARTITIONING_FALSE_DEPRECATION_MESSAGE
                    );
                } else {
                    deprecationLogger.warn(
                        DeprecationCategory.API,
                        FileDataSourceValidator.HIVE_PARTITIONING_NOOP_DEPRECATION_KEY,
                        FileDataSourceValidator.HIVE_PARTITIONING_NOOP_DEPRECATION_MESSAGE
                    );
                }
            }
        }
        if (config == null || config.isEmpty()) {
            return;
        }
        // Warn when a budget is present without an explicit mode: the query path infers skip_row, which
        // may surprise the caller. Routes through the sink so the message reaches the client response
        // regardless of which thread validateConfig runs on (request or metadata-read executor).
        boolean hasMaxErrors = config.get(ErrorPolicy.CONFIG_MAX_ERRORS) != null;
        boolean hasMaxErrorRatio = config.get(ErrorPolicy.CONFIG_MAX_ERROR_RATIO) != null;
        if (config.get(ErrorPolicy.CONFIG_ERROR_MODE) == null && (hasMaxErrors || hasMaxErrorRatio)) {
            String keys = hasMaxErrors && hasMaxErrorRatio
                ? "[" + ErrorPolicy.CONFIG_MAX_ERRORS + "] and [" + ErrorPolicy.CONFIG_MAX_ERROR_RATIO + "]"
                : "[" + (hasMaxErrors ? ErrorPolicy.CONFIG_MAX_ERRORS : ErrorPolicy.CONFIG_MAX_ERROR_RATIO) + "]";
            warningSink.accept(keys + " set without [" + ErrorPolicy.CONFIG_ERROR_MODE + "]; skipping rows with errors");
        }
        StoragePath storagePath = StoragePath.of(location);
        Configured<StorageProvider> resolvedStorage = storageRegistry.createProviderTrackingConsumedKeys(
            storagePath.scheme(),
            settings,
            ExternalSourceResolver.storageConfig(config)
        );
        FormatReader prototype = null;
        Configured<FormatReader> resolvedReader = null;
        try {
            prototype = unwrappedDatasetReader(location, config);
            resolvedReader = prototype.withConfigTrackingConsumedKeys(config);
            ConfigKeyValidator.check(
                config,
                List.of(resolvedStorage.consumedKeys(), resolvedReader.consumedKeys(), COORDINATOR_KEYS, LEGACY_VOCABULARY_KEYS)
            );
            // Consume-and-warn: a legacy key the reader does not consume does nothing, and the user must be
            // told. The message goes through the sink, not HeaderWarning directly — the resolver runs this
            // on its metadata-read executor and flushes the sink under the restored request context.
            // Identical warnings from per-file re-validation dedupe in the thread context at flush time.
            for (String key : LEGACY_VOCABULARY_KEYS) {
                if (config.containsKey(key) && resolvedReader.consumedKeys().contains(key) == false) {
                    warningSink.accept(
                        FileDataSourceValidator.notSupportedByFormatError(key, resolvedReader.value().formatName()) + "; ignored"
                    );
                }
            }
            FileOrderConfig.validate(config);
        } finally {
            if (resolvedReader != null) {
                FormatReaders.closeDistinctFrom(resolvedReader.value(), prototype);
            }
            StorageProviderCache.closeLease(resolvedStorage.value());
        }
    }

    @Override
    public SourceMetadata resolveMetadata(String location, Map<String, Object> config) {
        StorageProvider provider = null;
        FormatReader prototype = null;
        FormatReader reader = null;
        boolean hasConfig = config != null && config.isEmpty() == false;
        try {
            StoragePath storagePath = StoragePath.of(location);
            String scheme = storagePath.scheme();

            prototype = unwrappedDatasetReader(location, config);
            reader = readerForListedObject(location, storagePath.objectName(), config);
            if (hasConfig) {
                provider = storageRegistry.createProvider(scheme, settings, ExternalSourceResolver.storageConfig(config));
            } else {
                provider = storageRegistry.provider(storagePath);
            }
            provider = BudgetedStorageProvider.wrap(provider, BudgetedStorageProvider.currentGate());

            StorageObject storageObject = provider.newObject(storagePath);
            if (storageObject.exists() == false) {
                throw new IOException("External data file not found");
            }
            return reader.metadata(storageObject);
        } catch (IOException e) {
            // The wrapper exists to type a storage/reader I/O failure as client-caused (400). It keeps the cause's
            // own diagnosis and never names the path.
            throw new IllegalArgumentException(ExternalFailures.rootDetail(e), e);
        } finally {
            FormatReaders.closeDistinctFrom(reader, prototype);
            StorageProviderCache.closeLease(provider);
        }
    }

    /**
     * Async metadata resolution. When {@code hint} is non-null the length/mtime came from a directory
     * listing: the storage object is built with those values (so {@code length()} serves the cached
     * value without I/O) and the existence probe is skipped, so no synchronous HEAD/range round-trip
     * runs on the executor before the async footer read. When {@code hint} is null the object is
     * created bare and its existence is verified up front, matching the synchronous path. The hint's
     * {@link ListingHint#schemaSampleShare()} is handed to the reader (see {@link FormatReader#withSchemaSampleShare}).
     */
    @Override
    public void resolveMetadataAsync(
        String location,
        @Nullable ListingHint hint,
        Map<String, Object> config,
        Executor executor,
        Consumer<String> warningSink,
        ActionListener<SourceMetadata> listener
    ) {
        StorageObject storageObject;
        FormatReader prototype = null;
        FormatReader reader = null;
        StorageProvider provider = null;
        boolean hasConfig = config != null && config.isEmpty() == false;
        boolean setupComplete = false;
        try {
            // Reject unknown configuration keys before any provider/reader work — same single source
            // of truth as the synchronous resolveMetadata path.
            validateConfig(location, config, warningSink);
            StoragePath storagePath = StoragePath.of(location);
            String scheme = storagePath.scheme();

            if (hasConfig) {
                provider = storageRegistry.createProviderTrackingConsumedKeys(
                    scheme,
                    settings,
                    ExternalSourceResolver.storageConfig(config)
                ).value();
            } else {
                provider = storageRegistry.provider(storagePath);
            }
            provider = BudgetedStorageProvider.wrap(provider, BudgetedStorageProvider.currentGate());
            int schemaSampleShare = hint != null ? hint.schemaSampleShare() : 1;
            prototype = unwrappedDatasetReader(location, config);
            reader = readerForListedObject(location, storagePath.objectName(), config).withSchemaSampleShare(schemaSampleShare);

            if (hint != null) {
                storageObject = provider.newObject(
                    storagePath,
                    hint.length(),
                    Instant.ofEpochMilli(hint.lastModifiedMillis()),
                    hint.version()
                );
            } else {
                storageObject = provider.newObject(storagePath);
                if (storageObject.exists() == false) {
                    IOException missing = new IOException("External data file not found");
                    listener.onFailure(new IllegalArgumentException(ExternalFailures.rootDetail(missing), missing));
                    return;
                }
            }
            setupComplete = true;
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        } finally {
            if (setupComplete == false) {
                FormatReaders.closeDistinctFrom(reader, prototype);
                StorageProviderCache.closeLease(provider);
            }
        }
        ActionListener<SourceMetadata> completion = listener.delegateResponse((l, e) -> {
            if (e instanceof IOException) {
                l.onFailure(new IllegalArgumentException(ExternalFailures.rootDetail(e), e));
            } else {
                l.onFailure(e);
            }
        });
        FormatReader minted = reader;
        FormatReader mintedFrom = prototype;
        completion = ActionListener.runAfter(completion, () -> FormatReaders.closeDistinctFrom(minted, mintedFrom));
        if (StorageProviderCache.isPooledLease(provider)) {
            StorageProvider leased = provider;
            completion = ActionListener.runAfter(completion, () -> StorageProviderCache.closeLease(leased));
        }
        // Map an I/O failure from the async metadata read to the same IllegalArgumentException shape
        // the synchronous path produces, so callers see identical exceptions regardless of path.
        boolean started = false;
        try {
            reader.metadataAsync(storageObject, executor, completion);
            started = true;
        } finally {
            // metadataAsync may throw Error; runAfter already closed if the listener ran. closeLease is idempotent.
            if (started == false) {
                FormatReaders.closeDistinctFrom(reader, prototype);
                StorageProviderCache.closeLease(provider);
            }
        }
    }

    @Override
    public SplitProvider splitProvider() {
        return new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            codecRegistry,
            storageRegistry,
            formatRegistry,
            settings,
            splitDiscoveryExecutor,
            listingService,
            warnings,
            null
        );
    }

    @Override
    public SourceOperatorFactoryProvider operatorFactory() {
        return context -> {
            StoragePath path = context.path();
            Map<String, Object> config = context.config();

            // Check the source path against the file:// allowlist before either branch. The bare-read branch (provider(path))
            // checks it internally, but the config-bearing branch goes through createProvider, which only enforces the
            // scheme-level on/off gate; checking here keeps both paths uniform. The splits' own paths are not checked: this
            // node runs the read as the coordinator planned it, after the coordinator checked this same source path, and only
            // a sender holding this cluster's transport certificate can send other splits (see ReceivedExternalPlans).
            localFileAccess.check(path);

            StorageProvider storage;
            Closeable onClose = null;
            boolean transferred = false;
            // The storage identity the resolver folded into this source's cache records: set when the lease is
            // borrowed, which precedes any read and so any statistics contribution.
            SetOnce<String> storageIdentity = new SetOnce<>();
            try {
                if (config != null && config.isEmpty() == false) {
                    // Borrow on first storage use (operator get()), not at factory build, so a
                    // planned-but-never-started driver does not pin an SDK client forever.
                    storage = new DeferredPoolLease(() -> {
                        Configured<StorageProvider> configured = storageRegistry.createProviderTrackingConsumedKeys(
                            path.scheme(),
                            settings,
                            ExternalSourceResolver.storageConfig(config)
                        );
                        storageIdentity.trySet(configured.identity());
                        return configured.value();
                    });
                    onClose = storage;
                } else {
                    storage = storageRegistry.provider(path);
                    storageIdentity.set("");
                }
                // Same inputs, same derivation as ExternalSourceResolver#datasetIdentity, so the coordinator can match it.
                String coordinatorIdentity = coordinatorIdentity(ExternalSourceResolver.storageConfig(config));
                Supplier<String> statsProducer = () -> storageIdentity.get() == null
                    ? null
                    : DatasetIdentity.producerOf(storageIdentity.get(), coordinatorIdentity);

                FormatReader prototype = formatRegistry.byName(
                    FormatNameResolver.datasetFormat(config, datasetResource(context), formatRegistry)
                );
                FormatReader format = prototype.withConfig(config)
                    .withPushedFilter(context.pushedFilter())
                    .withSchema(ExternalSchema.fieldsOf(context.attributes()))
                    // Declared per-column date formats: the spec keys them by logical name, but the reader sees physical
                    // (file) column names, so physicalize the keys through the same `path` renames here at the last mile.
                    .withDeclaredDateFormats(physicalDateFormats(context.declaredReadSpec()))
                    // Declared-type columns (licensed to narrow toward their target): same logical->physical last-mile
                    // translation, so the by-name columnar readers can key their null-fill escape on the physical names.
                    .withDeclaredTypeColumns(physicalDeclaredTypeColumns(context.declaredReadSpec()))
                    // Keyed on provenance, not renames: a DECLARED schema binds by name even with no `path`, and an
                    // INFERRED (dynamic) schema must never re-bind at the reader (its positions already came from the file).
                    .withDeclaredProvenanceBinding(context.declaredReadSpec().provenance() == SchemaProvenance.DECLARED)
                    // A node that predates header binding on every split may read a sibling split of this query (the
                    // coordinator keeps such files whole, but an older coordinator does not): bind a headered file as it
                    // does, so one result never mixes rows bound by name with rows bound by position.
                    .withHeaderBindingByProvenance(bindsHeaderByProvenance(context.minTransportVersion()));
                boolean expands = context.expandedColumns().isEmpty() == false;
                List<Expression> pruningConditions = physicalPruningConditions(context);
                if (pruningConditions.isEmpty() == false) {
                    format = format.withPruningConditions(pruningConditions);
                }
                // Set on the base reader, so every per-file reader the operator factory derives from it keeps the expansion.
                if (expands) {
                    format = format.withExpansion(context.expandedColumns());
                }
                ErrorPolicy errorPolicy = resolveErrorPolicy(config, format);

                Map<String, Object> partitionValues = Map.of();
                if (context.split() instanceof FileSplit fileSplit) {
                    partitionValues = fileSplit.partitionValues();
                }

                // Whether this read drops whole rows on a coercion failure. The plan already accounted for it:
                // PushFiltersToSource withheld the pushdown for readers that cannot drop rows once filtered, and
                // InsertExternalFieldExtraction skipped the extract exec. Recomputed here (rather than trusted from
                // the plan) so the factory's own deferred-extraction decision cannot drift from the rule's — both
                // resolve the policy against the same reader default via ErrorPolicy.forReader.
                boolean dropsRowsOnCoercionFailure = context.declaredReadSpec().dropsRowsOnCoercionFailure(errorPolicy);

                List<Expression> pushedExpressions = context.pushedExpressions();
                // Note: this only controls the per-file re-mint in AsyncExternalSourceOperatorFactory#readerForFile
                // (schema-drifted files whose ColumnMapping needs the predicate adapted). It does NOT control whether
                // the reader sees a pushed filter at all — that rides withPushedFilter above, straight off the plan.
                // Suppressing it here would strand a drifted file with an un-adapted predicate, so it stays keyed on
                // the pushed expressions alone.
                FilterPushdownSupport pushdownSupport = null;
                if (pushedExpressions != null && pushedExpressions.isEmpty() == false) {
                    FilterPushdownSupport baseSupport = format.filterPushdownSupport();
                    if (baseSupport != null) {
                        Set<String> physicalMv = PhysicalNames.translateColumnNames(
                            SourceStatisticsSerializer.multivaluedColumnNames(context.sourceMetadata()),
                            context.declaredReadSpec().renames()
                        );
                        pushdownSupport = baseSupport.withMultivaluedColumns(physicalMv);
                    }
                }

                // Per-query fairness: draw a dynamic slice of the per-scheme permit budget so one query cannot starve the
                // rest on the same backend. Storage also carries reactive retry/backoff (per-store 503 backoff) from the
                // registry (see StorageProviderRegistry#wrapProvider), and in-flight reads are additionally bounded by
                // the per-scheme permit semaphore. Blocking reads run on the dedicated esql_external_io pool.
                // Config-bearing storage is a deferred pool lease: first operator get() borrows, onClose returns it.
                // QueryBudgetedStorageProvider.wrap pushes the query budget beneath CachingStorageProvider, so onClose
                // closes the budget directly alongside any pooled storage lease.
                ConcurrencyBudgetAllocator allocator = storageRegistry.allocatorForScheme(path.scheme().toLowerCase(Locale.ROOT));
                TaskId queryId = context.queryId();
                QueryConcurrencyBudget budget;
                if (allocator != null) {
                    budget = allocator.register(queryId);
                } else if (queryId != null && queryId.isSet()) {
                    budget = new QueryConcurrencyBudget(0, QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS, null, AdmissionTracker.NOOP, queryId);
                } else {
                    budget = null;
                }
                if (budget != null) {
                    storage = QueryBudgetedStorageProvider.wrap(storage, budget);
                    Closeable lease = storage instanceof DeferredPoolLease ? storage : onClose;
                    onClose = lease == null ? budget : () -> IOUtils.close(budget, lease);
                }

                // Read/parse pool: the dedicated esql_external_io pool (blocking opens + parser workers), falling back to
                // the compute pool when no distinct file-read pool is wired. The producer/drain loop runs on the compute
                // pool (context.executor(), esql_worker) instead — see AsyncExternalSourceOperatorFactory — so a full
                // read/parse pool of blocked parser workers cannot starve the drain that consumes their pages.
                Executor readExecutor = context.fileReadExecutor() != null ? context.fileReadExecutor() : context.executor();
                Executor producerExecutor = context.executor();
                // Deferred extraction fires when both signals are present: the reader is
                // ColumnExtractorAware AND the plan paired this source with an ExternalFieldExtractExec
                // (the context flag InsertExternalFieldExtraction sets). _rowPosition presence in the
                // projection is NOT a valid signal on its own — InjectRowPositionForRecordRef also
                // injects it for plain _file.record_ref composition, where enabling deferred mode would create a
                // SourceExtractors registry no extract operator ever closes.
                // Additionally, deferred extraction is disabled when skip_row is active with declared-type
                // coercion columns: the extractor runs after the page shape is fixed and cannot drop rows
                // that fail coercion; the columnar iterator must do the filtering at emit time instead.
                // A read that expands defers no column either: every column is read together with the elements.
                boolean deferredExtraction = format instanceof ColumnExtractorAware
                    && context.deferredExtraction()
                    && dropsRowsOnCoercionFailure == false
                    && expands == false;

                // Once per read, so the two stats arguments below cannot straddle a toggle. A read that expands harvests
                // nothing. Its rows are elements, so their count recorded as the file's row count would break a later COUNT(*).
                boolean harvestStatistics = externalSourceCacheEnabled.getAsBoolean() && expands == false;

                wirePagedRefill(context);

                AsyncExternalSourceOperatorFactory built = AsyncExternalSourceOperatorFactory.builder(
                    storage,
                    format,
                    path,
                    context.attributes(),
                    context.batchSize(),
                    context.maxBufferSize(),
                    readExecutor
                )
                    .producerExecutor(producerExecutor)
                    .externalSourceMetrics(externalSourceMetrics)
                    .rowLimit(context.rowLimit())
                    .limitBehindPushedFilter(context.pushedFilter() != null)
                    .filteredLimitRampStart(context.filteredLimitRampStart())
                    .fileList(context.fileList())
                    .schemaMap(context.schemaMap())
                    .partitionColumnNames(context.partitionColumnNames())
                    .partitionValues(partitionValues)
                    .sliceQueue(context.sliceQueue())
                    .errorPolicy(errorPolicy)
                    .parsingParallelism(context.parsingParallelism())
                    .maxConcurrentOpenSegments(context.maxConcurrentOpenSegments())
                    .maxRecordBytes(context.maxRecordBytes())
                    .statsStripeSize(harvestStatistics ? ExternalSourceCacheSettings.STRIPE_SIZE.get(settings).getBytes() : -1L)
                    .statsColumnScope(harvestStatistics ? ExternalSourceCacheSettings.STRIPE_COLUMNS.get(settings) : StripeColumnScope.NONE)
                    .statsMaxExtremumBytes(Math.toIntExact(ExternalSourceCacheSettings.STATS_MAX_EXTREMUM_SIZE.get(settings).getBytes()))
                    .streamingSegmentatorAdmission(segmentatorAdmission)
                    .formatReaderRegistry(formatRegistry)
                    .registryPrototype(prototype)
                    .parallelism(context.parallelism())
                    .pushedExpressions(pushedExpressions)
                    .pushdownSupport(pushdownSupport)
                    .onClose(onClose)
                    .deferredExtraction(deferredExtraction)
                    // Declared `path` renames, applied to reader-facing names (projection + read schema) at the last mile.
                    .renames(context.declaredReadSpec().renames())
                    .expandedColumns(context.expandedColumns())
                    // How a file's bytes get interpreted, bound to this query's declaration and applied per file by
                    // the operator factory. Computed here because the declared spec lives here; derived rather than
                    // shipped, so both sides reach the same value from what the coordinator already minted.
                    .readConfigFingerprinter(schema -> ReadConfigFingerprint.of(schema, context.declaredReadSpec()))
                    // For the split-less rails, which read one whole file and so have no per-split schema.
                    .unifiedReadSchema(context.unifiedSchema() == null ? null : context.unifiedSchema().attributes())
                    .statsProducer(statsProducer)
                    .build();
                transferred = true;
                return built;
            } finally {
                if (transferred == false) {
                    IOUtils.closeWhileHandlingException(onClose);
                }
            }
        };
    }

    static ActionListener<SplitDiscoveryResult> coalescingRefillListener(
        ListingContinuation cont,
        ExternalSliceQueue queue,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        return new ActionListener<>() {
            @Override
            public void onResponse(SplitDiscoveryResult result) {
                final SplitDiscoveryResult coalesced;
                try {
                    coalesced = queue.hasPagedStatsFold()
                        ? result
                        : coalesceRefillPage(result, queue.coalesceFloor(), queue.affinityNodeIds());
                } catch (Throwable t) {
                    try {
                        Releasables.close(result.planningReservation());
                    } catch (Throwable closeErr) {
                        if (t != closeErr) {
                            t.addSuppressed(closeErr);
                        }
                    } finally {
                        listener.onFailure(
                            SplitDiscoveryPhase.wrapDiscoveryFailure(cont, t instanceof Exception e ? e : new RuntimeException(t))
                        );
                    }
                    if (t instanceof Error err) {
                        throw err;
                    }
                    return;
                }
                listener.onResponse(coalesced);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(SplitDiscoveryPhase.wrapDiscoveryFailure(cont, e));
            }
        };
    }

    /**
     * Wires single-flight paged refill onto a coordinator slice queue that still has a listing
     * continuation. Live cancel and listing-memory are rebound on each page; failures go through
     * {@link SplitDiscoveryPhase#wrapDiscoveryFailure(ListingContinuation, Exception)}.
     * Page warnings ride {@link SplitDiscoveryResult#warnings()} to the producer thread.
     */
    private void wirePagedRefill(SourceOperatorContext context) {
        Executor fileIo = context.fileReadExecutor() != null ? context.fileReadExecutor() : context.executor();
        wirePagedRefill(context.sliceQueue(), fileIo);
    }

    /**
     * Wires paged refill, prefetch, and page planning onto a slice queue that still holds a
     * listing continuation. Used both by {@link #wirePagedRefill(SourceOperatorContext)} on a
     * single-node scan and by the coordinator split broker on a multi-node paged reducing scan.
     */
    void wirePagedRefill(@Nullable ExternalSliceQueue queue, @Nullable Executor ioExecutor) {
        if (queue == null || queue.hasContinuation() == false) {
            return;
        }
        SplitProvider provider = splitProvider();
        Executor io = ioExecutor != null ? ioExecutor : Runnable::run;
        ThreadContext threadContext = storageRegistry.threadContext();
        Supplier<ThreadContext.StoredContext> restorable = threadContext == null ? null : threadContext.newRestorableContext(true);
        queue.setRefill((cont, cancelled, listener) -> {
            if (cont.resume().hasFanOut() && provider instanceof FileSplitProvider files) {
                SplitDiscoveryContext ctx = cont.refillContext(cancelled, cont.seed().listingMemory());
                files.listListingPageAsync(
                    ctx,
                    queue.strictResidency() ? 0 : discoveredCapPrior(queue),
                    io,
                    restorable,
                    cont.planningIo(),
                    ActionListener.wrap(listed -> {
                        ActionListener<SplitDiscoveryResult> wrapped = coalescingRefillListener(cont, queue, listener);
                        FileSplitProvider.runWithListingLease(
                            io,
                            restorable,
                            cancelled,
                            cont.planningIo(),
                            listed.listingReservation(),
                            wrapped,
                            claimLease -> {
                                if (queue.deferListedPageIfCapExceeded(cont, listed)) {
                                    claimLease.run();
                                    listener.onResponse(null);
                                    return;
                                }
                                files.enforceResidentDiscoveredCap(discoveredCapPrior(queue), listed.files().fileCount());
                                claimLease.run();
                                files.planListedPageAsync(ctx, listed, io, wrapped);
                            }
                        );
                    }, e -> listener.onFailure(SplitDiscoveryPhase.wrapDiscoveryFailure(cont, e)))
                );
                return;
            }
            runPagedIo(io, restorable, cancelled, cont, listener, () -> {
                SplitDiscoveryContext ctx = cont.refillContext(cancelled, cont.seed().listingMemory());
                if (provider instanceof FileSplitProvider files) {
                    int listPrior = queue.strictResidency() ? 0 : discoveredCapPrior(queue);
                    FileSplitProvider.ListedPage listed = files.listListingPage(ctx, listPrior, cancelled);
                    if (queue.deferListedPageIfCapExceeded(cont, listed)) {
                        listener.onResponse(null);
                        return;
                    }
                    if (queue.strictResidency()) {
                        try {
                            files.enforceResidentDiscoveredCap(discoveredCapPrior(queue), listed.files().fileCount());
                        } catch (Throwable t) {
                            Releasables.close(listed.listingReservation());
                            throw t;
                        }
                    }
                    files.planListedPageAsync(ctx, listed, io, coalescingRefillListener(cont, queue, listener));
                } else {
                    listener.onResponse(provider.discoverSplits(ctx));
                }
            });
        });
        if (provider instanceof FileSplitProvider files) {
            queue.setPrefetch((cont, abortBeforeList, listener) -> {
                if (cont.resume().hasFanOut()) {
                    if (abortBeforeList.getAsBoolean()) {
                        listener.onFailure(new TaskCancelledException("cancelled"));
                        return;
                    }
                    SplitDiscoveryContext ctx = cont.refillContext(abortBeforeList, cont.seed().listingMemory());
                    files.listListingPageAsync(
                        ctx,
                        prefetchCapPrior(queue),
                        io,
                        restorable,
                        cont.planningIo(),
                        ActionListener.wrap(
                            listed -> listener.onResponse(listed.toPrefetch(cont.resume())),
                            e -> listener.onFailure(SplitDiscoveryPhase.wrapDiscoveryFailure(cont, e))
                        )
                    );
                    return;
                }
                List<Releasable> hooks = new CopyOnWriteArrayList<>();
                Releasable registration = queue.registerPrefetchCancel(() -> hooks.forEach(StorageRetryCancellation::closeAbortBestEffort));
                ActionListener<ExternalSliceQueue.PrefetchedPage> cleanupListener = ActionListener.runAfter(listener, registration::close);
                runPagedIo(
                    io,
                    restorable,
                    abortBeforeList,
                    cont,
                    cleanupListener,
                    () -> StorageRetryCancellation.callWithCancelHooks(hooks, () -> {
                        // LIMIT keeps cumulative keptSoFar. Streamed reducers LIST with prior 0 (files are
                        // not resident until planned); planPage checks remainder plus this page.
                        FileSplitProvider.ListedPage listed = files.listListingPage(
                            cont.refillContext(abortBeforeList, cont.seed().listingMemory()),
                            prefetchCapPrior(queue),
                            abortBeforeList
                        );
                        cleanupListener.onResponse(listed.toPrefetch(cont.resume()));
                        return null;
                    })
                );
            });
            queue.setPlanPage((page, cont, cancelled, listener) -> {
                ActionListener<SplitDiscoveryResult> wrapped = coalescingRefillListener(cont, queue, listener);
                FileSplitProvider.runWithListingLease(
                    io,
                    restorable,
                    cancelled,
                    cont.planningIo(),
                    page.listingReservation(),
                    wrapped,
                    claimLease -> {
                        files.enforceResidentDiscoveredCap(discoveredCapPrior(queue), page.files().fileCount());
                        SplitDiscoveryContext refillCtx = cont.refillContext(cancelled, cont.seed().listingMemory());
                        claimLease.run();
                        files.planListedPageAsync(refillCtx, page, io, wrapped);
                    }
                );
            });
            queue.setPrefetchPublisher(files::publishPrefetchedPage);
            if (queue.strictResidency()) {
                queue.setMaxDiscoveredFiles(files::maxDiscoveredFiles);
            }
        }
    }

    /**
     * Streamed reducers ({@code lowWater > 0}) normally count resident unclaimed files. When paged
     * footer-stats folding is active, they use cumulative {@link ExternalSliceQueue#admittedFiles()}
     * so {@code max_discovered_files} matches eager discovery even after unservable splits are
     * claimed and their page leases released. Paged LIMIT keeps the cumulative
     * {@code keptSoFar} counter.
     */
    private static int discoveredCapPrior(ExternalSliceQueue queue) {
        if (queue.lowWater() > 0) {
            return queue.hasPagedStatsFold() ? queue.admittedFiles() : queue.residentFiles();
        }
        return FileSplitProvider.CUMULATIVE_DISCOVERED_CAP;
    }

    /**
     * Prefetch LIST for LIMIT uses the cumulative cap. Reducers LIST with prior 0 (or cumulative
     * {@link ExternalSliceQueue#admittedFiles()} when paged footer-stats folding is active) so
     * normal page N's remainder does not trip before the page is planned while folded queries still
     * enforce total discovered files across mixed pages.
     */
    static int prefetchCapPrior(ExternalSliceQueue queue) {
        if (queue.lowWater() > 0) {
            return queue.hasPagedStatsFold() ? queue.admittedFiles() : 0;
        }
        return FileSplitProvider.CUMULATIVE_DISCOVERED_CAP;
    }

    /**
     * Per-page coalescing for a reducing scan. Floor is {@code task_concurrency}. Paged LIMIT
     * keeps {@code floor = 0} so listing order is preserved.
     */
    static SplitDiscoveryResult coalesceRefillPage(SplitDiscoveryResult result, int floor) {
        return coalesceRefillPage(result, floor, List.of());
    }

    /**
     * Per-page coalescing for a reducing scan, bucketing splits by HRW owner from
     * {@code affinityNodeIds} when non-empty so every child of a {@link CoalescedSplit} shares
     * one preferred owner.
     */
    static SplitDiscoveryResult coalesceRefillPage(SplitDiscoveryResult result, int floor, List<String> affinityNodeIds) {
        if (floor < 1 || SplitCoalescer.shouldCoalesce(result.splits().size()) == false) {
            return result;
        }
        return result.withSplits(SplitCoalescer.coalesce(result.splits(), floor, affinityNodeIds));
    }

    private static <T> void runPagedIo(
        Executor io,
        Supplier<ThreadContext.StoredContext> restorable,
        BooleanSupplier cancelled,
        ListingContinuation cont,
        ActionListener<T> listener,
        CheckedRunnable<Exception> body
    ) {
        FileSplitProvider.runWithListingLease(
            io,
            restorable,
            cancelled,
            cont.planningIo(),
            null,
            listener.delegateResponse((l, e) -> l.onFailure(SplitDiscoveryPhase.wrapDiscoveryFailure(cont, e))),
            claimLease -> body.run()
        );
    }

    /**
     * Re-keys the spec's declared date formats from logical to physical (file) column names, applying the declared
     * {@code path} renames — a column read as physical name {@code p} carries the format declared on its logical name.
     * The text readers key their per-column formatters by the physical names they actually see. Empty in, empty out.
     */
    private static Map<String, String> physicalDateFormats(DeclaredReadSpec spec) {
        Map<String, String> logical = spec.dateFormats();
        if (logical.isEmpty()) {
            return Map.of();
        }
        Map<String, String> renames = spec.renames();
        Map<String, String> physical = new HashMap<>(logical.size());
        for (Map.Entry<String, String> e : logical.entrySet()) {
            // Route through the PhysicalNames chokepoint (the single source of truth for logical->physical) rather than
            // hand-rolling the lookup, so this reader-facing name surface stays consistent with the others.
            physical.put(PhysicalNames.translate(e.getKey(), renames), e.getValue());
        }
        return physical;
    }

    /**
     * The declared-type columns as the physical (file) names the by-name columnar readers see. The spec keys them by
     * logical name; physicalize through the same {@code path} renames as {@link #physicalDateFormats}. Empty in, empty
     * out. A declared-type column is licensed to coerce (including narrow) toward its target; an inferred column may only
     * widen, so the reader keys its whole-column incompatibility null-fill on membership in this set.
     */
    private static Set<String> physicalDeclaredTypeColumns(DeclaredReadSpec spec) {
        Set<String> logical = spec.declaredTypeColumns();
        if (logical.isEmpty()) {
            return Set.of();
        }
        Map<String, String> renames = spec.renames();
        Set<String> physical = new HashSet<>(logical.size());
        for (String col : logical) {
            physical.add(PhysicalNames.translate(col, renames));
        }
        return physical;
    }

    private static List<Expression> physicalPruningConditions(SourceOperatorContext context) {
        List<Expression> conditions = context.pruningConditions();
        List<Attribute> attrs = context.attributes();
        if (conditions.isEmpty() || attrs == null || attrs.isEmpty()) {
            return List.of();
        }
        Set<String> partitionCols = context.partitionColumnNames();
        Map<String, String> renames = context.declaredReadSpec().renames();
        Map<NameId, Attribute> bindings = new HashMap<>(attrs.size());
        for (Attribute attr : attrs) {
            // A column below a column to expand, such as items.qty, binds no condition. The reader matches conditions
            // against the file's own columns and statistics, and those do not include it.
            if (isDataFieldBinding(attr)
                && (partitionCols == null || partitionCols.contains(attr.name()) == false)
                && ExpandedColumns.isBelow(context.expandedColumns(), attr.name(), renames) == false) {
                bindings.put(attr.id(), attr);
            }
        }
        if (bindings.isEmpty()) {
            return List.of();
        }
        List<Expression> bound = new ArrayList<>(conditions.size());
        for (Expression expr : conditions) {
            Set<Attribute> refs = expr.references();
            if (refs.isEmpty()) {
                continue;
            }
            boolean valid = true;
            for (Attribute ref : refs) {
                Attribute current = ref.id() == null ? null : bindings.get(ref.id());
                if (current == null || current.dataType().equals(ref.dataType()) == false || isDataFieldBinding(ref) == false) {
                    valid = false;
                    break;
                }
            }
            if (valid) {
                bound.add(expr.transformDown(Attribute.class, a -> bindings.get(a.id())));
            }
        }
        return bound.isEmpty() ? List.of() : PhysicalNames.translateExpressionNames(bound, renames);
    }

    private static boolean isDataFieldBinding(Attribute attr) {
        return attr.id() != null
            && attr.synthetic() == false
            && PushdownPredicates.isVirtualColumn(attr) == false
            && (attr instanceof ReferenceAttribute || (attr instanceof FieldAttribute && attr instanceof UnsupportedAttribute == false));
    }

    /** Delegates to {@link ErrorPolicy#forReader(Map, FormatReader)}, the one resolution the plan-time rules use too.
     *  Kept here so existing call sites and tests do not have to change. */
    static ErrorPolicy resolveErrorPolicy(Map<String, Object> config, FormatReader format) {
        return ErrorPolicy.forReader(config, format);
    }

    /**
     * Dataset-level unwrapped reader: {@code format} in config when already stamped, otherwise
     * inferred from {@code location}. Per-object compression wrapping is {@link #readerForListedObject}.
     */
    private FormatReader unwrappedDatasetReader(String location, Map<String, Object> config) {
        return formatRegistry.byName(FormatNameResolver.datasetFormat(config, location, formatRegistry));
    }

    /** Metadata/config for one listed object: dataset reader plus this object's wrap. */
    private FormatReader readerForListedObject(String location, String objectName, Map<String, Object> config) {
        return formatRegistry.readerForListedObject(location, objectName, config);
    }

    private static String datasetResource(SourceOperatorContext context) {
        FileList files = context.fileList();
        if (files != null) {
            String pattern = files.originalPattern();
            if (pattern != null && pattern.isEmpty() == false) {
                return pattern;
            }
        }
        return context.path().toString();
    }

    /**
     * Config-bearing pool borrow that does not call {@code createProvider} until the first storage
     * operation. {@link #close()} is a no-op if the factory never ran {@code get()}.
     */
    static final class DeferredPoolLease extends DelegatingStorageProvider {
        private final Supplier<StorageProvider> supplier;
        private final UnaryOperator<StorageProvider> wrapper;
        private StorageProvider inner;
        private StorageProvider wrapped;
        private boolean closed;

        DeferredPoolLease(Supplier<StorageProvider> supplier) {
            this(supplier, UnaryOperator.identity());
        }

        private DeferredPoolLease(Supplier<StorageProvider> supplier, UnaryOperator<StorageProvider> wrapper) {
            this.supplier = supplier;
            this.wrapper = wrapper;
        }

        /**
         * Returns a lazy lease that applies {@code extra} to the borrowed provider upon first use,
         * keeping {@link #close()} scoped to the raw pooled lease.
         */
        StorageProvider wrappingDelegate(UnaryOperator<StorageProvider> extra) {
            synchronized (this) {
                if (closed) {
                    throw new IllegalStateException("storage lease already returned");
                }
                if (inner != null) {
                    throw new IllegalStateException("cannot wrap an already-borrowed storage lease");
                }
            }
            return new DeferredPoolLease(supplier, borrowed -> extra.apply(wrapper.apply(borrowed)));
        }

        /**
         * Borrowed on first use rather than when the factory is built, so a driver that is planned and never
         * started does not pin an SDK client. Every forwarded call resolves through here.
         */
        @Override
        protected StorageProvider delegate() {
            synchronized (this) {
                if (closed) {
                    throw new IllegalStateException("storage lease already returned");
                }
                if (inner == null) {
                    inner = supplier.get();
                    wrapped = wrapper.apply(inner);
                }
                return wrapped;
            }
        }

        /** Returns the lease to the pool. Never borrows one to close: an unused lease has nothing to return. */
        @Override
        public void close() {
            StorageProvider current;
            synchronized (this) {
                closed = true;
                current = inner;
                wrapped = null;
            }
            if (current != null) {
                StorageProviderCache.closeLease(current);
            }
        }
    }
}
