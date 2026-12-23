/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.cache.CachingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.StorageProviderCache;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceConfiguration;
import org.elasticsearch.xpack.esql.datasources.spi.QueryAdmission;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;

/**
 * Registry for StorageProvider implementations, keyed by URI scheme.
 * Allows pluggable discovery of storage providers based on the scheme
 * portion of a StoragePath (e.g., "http", "https", "s3", "file").
 *
 * <p>Providers are created lazily on first access rather than eagerly at startup,
 * so heavy dependencies (S3 client, HTTP client, etc.) are only loaded when
 * an EXTERNAL query actually targets that backend.
 *
 * <p>All non-file providers are automatically wrapped with per-scheme concurrency limiting and retry logic for
 * transient storage failures (503, 429, connection resets, timeouts). Wrap order:
 * {@code caller → Retryable(with adaptive backoff) → ConcurrencyLimited → raw provider}.
 * Non-empty WITH-config providers are additionally pooled: {@code createProvider} returns a
 * lease wrapper whose {@code close()} returns the client to {@link StorageProviderCache}.
 *
 * <p>Concurrency limiters are shared per-scheme and adaptive backoff state is shared per-throttle-scope across all
 * providers (including per-query config providers), because cloud API rate limits are per account/IP, not per client
 * instance.
 *
 * <p>Registration methods are intended for single-threaded initialization only
 * (called from the {@link DataSourceModule} constructor).
 *
 * <p>This registry implements Closeable to properly close all created providers
 * when the registry is no longer needed.
 */
public class StorageProviderRegistry implements Closeable {
    private final Map<String, StorageProviderFactory> factories = new ConcurrentHashMap<>();
    private final Map<String, StorageProvider> providers = new ConcurrentHashMap<>();
    private final List<StorageProvider> createdProviders = new ArrayList<>();

    private final Map<String, RetryPolicy> scopedPolicies = new ConcurrentHashMap<>();
    // Per-scheme in-flight-read permit semaphores and their per-query budget allocators. Shared per-scheme across
    // all providers (including per-query config providers): cloud API rate limits are per account/IP, not per client.
    private final Map<String, ConcurrencyLimiter> limiters = new ConcurrentHashMap<>();
    private final Map<String, ConcurrencyBudgetAllocator> allocators = new ConcurrentHashMap<>();

    // Cache for providers created with a non-empty per-query configuration map.
    // Returns a pool lease per call; overlapping queries share one SDK client, idle clients
    // expire after 5 minutes from the last return, and in-use clients are never true-closed.
    private final StorageProviderCache configuredProviderCache = new StorageProviderCache();

    private final Settings settings;
    private final BooleanSupplier managedIdentityEnabled;
    /** Decrypts data-source secrets at the single provider-build chokepoint; {@code null} in tests with no encryption. */
    @Nullable
    private final DataSourceCredentials credentials;
    private final int throttleMaxRetryDurationSeconds;
    /**
     * Per-node blob-store concurrency (permit count and whether the setting can raise it). Shared across
     * schemes; 0 permits disables limiting.
     */
    private final ExternalSourceSettings.BlobStoreConcurrency concurrency;
    /** Schedules async read-retry continuations off a timer; {@code DIRECT} (no ThreadPool) in tests. */
    private final RetryScheduler retryScheduler;
    @Nullable
    private final ThreadContext threadContext;

    @Nullable
    ThreadContext threadContext() {
        return threadContext;
    }

    /**
     * Gate for {@code file://} local-disk reads. Defaults to {@link LocalFileAccess#UNRESTRICTED} in
     * test-only constructors; production always goes through the seven-argument constructor via {@code DataSourceModule}.
     */
    private final LocalFileAccess localFileAccess;
    private final AdmissionTracker admissionTracker;
    @Nullable
    private final DiskSlabByteCache diskCache;
    private final boolean diskCacheRangeReadsEnabled;

    public StorageProviderRegistry(Settings settings) {
        this(settings, null);
    }

    /**
     * Test-only convenience constructor. The default {@code managedIdentityEnabled} supplier reads the cluster
     * setting directly and does <b>not</b> apply the stateless gate that production wiring enforces in
     * {@code EsqlPlugin} (where the boolean is forced to {@code false} when {@code DiscoveryNode.isStateless}).
     * Similarly, {@code localFileAccess} defaults to {@link LocalFileAccess#UNRESTRICTED} and does <b>not</b>
     * apply the stateless gate or the allowlist from {@code ExternalSourceSettings#LOCAL_ALLOWED_PATHS}.
     * Production always goes through the seven-argument constructor via {@code DataSourceModule}.
     */
    public StorageProviderRegistry(Settings settings, @Nullable DataSourceCredentials credentials) {
        this(
            settings,
            credentials,
            () -> ExternalSourceSettings.MANAGED_IDENTITY_ENABLED.get(settings != null ? settings : Settings.EMPTY),
            RetryScheduler.DIRECT,
            LocalFileAccess.UNRESTRICTED
        );
    }

    public StorageProviderRegistry(
        Settings settings,
        @Nullable DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        RetryScheduler retryScheduler
    ) {
        this(settings, credentials, managedIdentityEnabled, retryScheduler, LocalFileAccess.UNRESTRICTED);
    }

    public StorageProviderRegistry(
        Settings settings,
        @Nullable DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        RetryScheduler retryScheduler,
        LocalFileAccess localFileAccess
    ) {
        this(settings, credentials, managedIdentityEnabled, retryScheduler, localFileAccess, AdmissionTracker.NOOP);
    }

    public StorageProviderRegistry(
        Settings settings,
        @Nullable DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        RetryScheduler retryScheduler,
        LocalFileAccess localFileAccess,
        AdmissionTracker admissionTracker
    ) {
        this(settings, credentials, managedIdentityEnabled, retryScheduler, localFileAccess, admissionTracker, null);
    }

    /**
     * @param threadContext the node's thread context, which async storage reads use to complete their listeners under the context of
     *                      the thread that issued them; {@code null} (tests only) completes them on the completing thread's context
     */
    public StorageProviderRegistry(
        Settings settings,
        @Nullable DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        RetryScheduler retryScheduler,
        LocalFileAccess localFileAccess,
        AdmissionTracker admissionTracker,
        @Nullable ThreadContext threadContext
    ) {
        this(settings, credentials, managedIdentityEnabled, retryScheduler, localFileAccess, admissionTracker, threadContext, null, false);
    }

    StorageProviderRegistry(
        Settings settings,
        @Nullable DataSourceCredentials credentials,
        BooleanSupplier managedIdentityEnabled,
        RetryScheduler retryScheduler,
        LocalFileAccess localFileAccess,
        AdmissionTracker admissionTracker,
        @Nullable ThreadContext threadContext,
        @Nullable DiskSlabByteCache diskCache,
        boolean diskCacheRangeReadsEnabled
    ) {
        this.threadContext = threadContext;
        this.settings = settings != null ? settings : Settings.EMPTY;
        this.credentials = credentials;
        this.managedIdentityEnabled = managedIdentityEnabled;
        this.retryScheduler = retryScheduler != null ? retryScheduler : RetryScheduler.DIRECT;
        this.throttleMaxRetryDurationSeconds = ExternalSourceSettings.THROTTLE_MAX_RETRY_DURATION.get(this.settings);
        this.localFileAccess = localFileAccess != null ? localFileAccess : LocalFileAccess.UNRESTRICTED;
        this.concurrency = ExternalSourceSettings.blobStoreConcurrencyInfo(this.settings);
        this.admissionTracker = admissionTracker == null ? AdmissionTracker.NOOP : admissionTracker;
        this.diskCache = diskCache;
        this.diskCacheRangeReadsEnabled = diskCache != null && diskCacheRangeReadsEnabled;
    }

    public void registerFactory(String scheme, StorageProviderFactory factory) {
        if (Strings.isNullOrEmpty(scheme)) {
            throw new IllegalArgumentException("Scheme cannot be null or empty");
        }
        if (factory == null) {
            throw new IllegalArgumentException("Factory cannot be null");
        }
        factories.put(scheme.toLowerCase(Locale.ROOT), factory);
    }

    public StorageProvider provider(StoragePath path) {
        if (path == null) {
            throw new IllegalArgumentException("Path cannot be null");
        }

        // Defense-in-depth: validate file:// access (disabled gate or path outside allowlist) before
        // returning the provider. This covers the bare-read data-node path and coordinator resolveMetadata
        // with an empty config map, both of which bypass createProviderTrackingConsumedKeys.
        localFileAccess.check(path);

        String scheme = path.scheme().toLowerCase(Locale.ROOT);
        StorageProvider provider = providers.get(scheme);
        if (provider == null) {
            provider = createDefaultProvider(scheme);
        }
        return provider;
    }

    /**
     * One message for "nothing here reads that scheme", raised wherever the lookup fails. The bare forms this
     * replaced named neither the schemes that ARE registered nor anything the caller could do, and one spoke of
     * an "SPI storage factory" -- a noun with no meaning outside this code. Follows the wording of
     * {@code ExternalSourceResolver}'s {@code UnsupportedSchemeException}, which states the same condition to
     * the same audience. {@code StorageManager} has a third wording for it, still divergent; collapsing all
     * three onto one builder remains a follow-up.
     */
    private IllegalArgumentException unsupportedScheme(String scheme) {
        Set<String> known = new TreeSet<>(factories.keySet());
        known.addAll(providers.keySet());
        return new IllegalArgumentException(
            "Unsupported storage scheme [" + scheme + "]. No data source plugin on this node reads it. Supported schemes: " + known + "."
        );
    }

    public boolean hasProvider(String scheme) {
        if (Strings.isNullOrEmpty(scheme)) {
            return false;
        }
        String normalized = scheme.toLowerCase(Locale.ROOT);
        return factories.containsKey(normalized) || providers.containsKey(normalized);
    }

    /**
     * Returns the {@link StorageProviderFactory} registered for {@code scheme}, or {@code null} if none is registered.
     * Intended for use by {@code DataSourceModule.testConnection}.
     */
    @Nullable
    public StorageProviderFactory getFactory(String scheme) {
        if (Strings.isNullOrEmpty(scheme)) {
            return null;
        }
        return factories.get(scheme.toLowerCase(Locale.ROOT));
    }

    /**
     * Framework-level WITH keys that are consumed by {@link FileSourceFactory} / format readers
     * and must not be forwarded to storage provider configurations. References the canonical
     * constants so adding/renaming a framework option in one place updates the filter here too.
     * <p>
     * {@link DefinitionVersion#CONFIG_KEY} is here because the provider cache keys on the whole
     * config map: left in, it would fragment the client pool per dataset, since the version differs
     * whenever any part of a dataset's definition does while the credentials the provider is built
     * from may be identical.
     */
    static final Set<String> FRAMEWORK_KEYS = Set.of(
        FormatNameResolver.CONFIG_FORMAT,
        FormatNameResolver.CONFIG_READER,
        ErrorPolicy.CONFIG_MAX_ERRORS,
        ErrorPolicy.CONFIG_MAX_ERROR_RATIO,
        ErrorPolicy.CONFIG_ERROR_MODE,
        DefinitionVersion.CONFIG_KEY
    );

    /**
     * Non-storage dataset, planning, and format options stripped before building {@link StorageProviderCache.CacheKey}
     * so datasets sharing a {@code DataSource} reuse one client pool while security/transport keys remain intact.
     */
    private static final Set<String> STATIC_NON_STORAGE_KEYS;

    static {
        Set<String> keys = new HashSet<>();
        keys.addAll(FRAMEWORK_KEYS);
        keys.addAll(FileSourceFactory.COORDINATOR_KEYS);
        keys.addAll(FileSourceFactory.LEGACY_VOCABULARY_KEYS);
        keys.add(ExternalSourceResolver.DATASET_CONTEXT_KEY);
        keys.add("compression");
        keys.add("schema_max_fields");
        keys.addAll(
            Set.of(
                "delimiter",
                "mode",
                "quote",
                "escape",
                "comment",
                "null_value",
                "encoding",
                "datetime_format",
                "max_field_size",
                "multi_value_syntax",
                "header_row",
                "column_prefix",
                "trim_spaces",
                "skip_rows",
                "multiline_fields",
                "pad_short_rows",
                "segment_size"
            )
        );
        STATIC_NON_STORAGE_KEYS = Set.copyOf(keys);
    }

    private final Set<String> pluginNonStorageKeys = ConcurrentHashMap.newKeySet();

    void registerNonStorageKeys(Collection<String> keys) {
        if (keys != null && keys.isEmpty() == false) {
            pluginNonStorageKeys.addAll(keys);
        }
    }

    /**
     * Convenience: returns the StorageProvider only.
     * Use {@link #createProviderTrackingConsumedKeys(String, Settings, Map)} when the consumed-keys set is needed.
     */
    public StorageProvider createProvider(String scheme, Settings settings, Map<String, Object> config) {
        return createProviderTrackingConsumedKeys(scheme, settings, config).value();
    }

    public Configured<StorageProvider> createProviderTrackingConsumedKeys(String scheme, Settings settings, Map<String, Object> config) {
        String normalizedScheme = scheme.toLowerCase(Locale.ROOT);

        // Gate file:// on the local-disk allowlist before any config work. This covers the inline-WITH path
        // on data nodes where no coordinator-side validateConfig runs. The path-aware check already fired at
        // planning time in FileSourceFactory.validateConfig; this is defense-in-depth for the scheme.
        if (normalizedScheme.equals("file") && localFileAccess.enabled() == false) {
            throw new IllegalArgumentException(LocalFileAccess.LOCAL_DISK_DISABLED_MESSAGE);
        }

        // Flatten the _datasource sub-map and decrypt any encrypted secrets here, so every provider
        // construction path gets plaintext credentials regardless of how it assembled its config.
        config = ExternalSourceResolver.storageConfig(config);
        if (credentials != null) {
            config = credentials.decryptInPlace(config);
        }
        Map<String, Object> storageConfig = stripFrameworkKeys(config);
        if (storageConfig == null || storageConfig.isEmpty()) {
            StorageProvider provider = providers.get(normalizedScheme);
            if (provider == null) {
                provider = createDefaultProvider(normalizedScheme);
            }
            return Configured.empty(provider);
        }

        StorageProviderFactory factory = factories.get(normalizedScheme);
        if (factory == null) {
            throw unsupportedScheme(scheme);
        }

        // Gate auth=managed_identity on the cluster setting before constructing the provider. This covers the
        // inline-WITH path where no PUT-datasource validation runs.
        if (FileDataSourceConfiguration.isManagedIdentityAuth(storageConfig.get("auth"))
            && managedIdentityEnabled.getAsBoolean() == false) {
            throw new IllegalArgumentException(FileDataSourceConfiguration.MANAGED_IDENTITY_DISABLED_MESSAGE);
        }

        // Cache providers by (scheme, effectiveConfig) so queries/datasets sharing a DataSource reuse the
        // same cloud client and connection pool instead of fragmenting on planning/format options.
        // When factory.configKeys() is undeclared (null), use the full storageConfig for BOTH CacheKey
        // and factory construction (zero stripping, zero key/input mismatch) so a colliding FormatSpec
        // option can never coalesce distinct provider inputs. When declared (including Set.of() for
        // explicitly config-free factories), strip non-storage/format keys outside providerOwnedKeys and
        // pass that exact stripped map to BOTH CacheKey and factory construction.
        Set<String> providerOwnedKeys = factory.configKeys();
        Map<String, Object> effectiveConfig = providerOwnedKeys == null
            ? storageConfig
            : stripNonStorageKeys(storageConfig, providerOwnedKeys);
        if (effectiveConfig.isEmpty()) {
            StorageProvider provider = providers.get(normalizedScheme);
            if (provider == null) {
                provider = createDefaultProvider(normalizedScheme);
            }
            return Configured.empty(provider);
        }
        StorageProviderCache.CacheKey cacheKey = new StorageProviderCache.CacheKey(normalizedScheme, effectiveConfig);
        try {
            return configuredProviderCache.getOrCreate(cacheKey, () -> {
                Configured<StorageProvider> raw = factory.createTrackingConsumedKeys(settings, effectiveConfig);
                return new Configured<>(
                    wrapProvider(raw.value(), normalizedScheme),
                    raw.consumedKeys(),
                    raw.identity(),
                    raw.secretIdentity()
                );
            });
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            // The factory does not declare checked exceptions, so this path is unreachable.
            throw new RuntimeException("Unexpected checked exception from StorageProviderFactory", e);
        }
    }

    private static Map<String, Object> stripFrameworkKeys(Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return config;
        }
        boolean hasFrameworkKeys = config.keySet().stream().anyMatch(FRAMEWORK_KEYS::contains);
        if (hasFrameworkKeys == false) {
            return config;
        }
        Map<String, Object> filtered = new HashMap<>(config);
        FRAMEWORK_KEYS.forEach(filtered::remove);
        return filtered;
    }

    private Map<String, Object> stripNonStorageKeys(Map<String, Object> config, Set<String> providerOwnedKeys) {
        if (config == null || config.isEmpty()) {
            return config;
        }
        boolean hasStrippable = false;
        for (String key : config.keySet()) {
            if (isStrippableNonStorageKey(key, providerOwnedKeys)) {
                hasStrippable = true;
                break;
            }
        }
        if (hasStrippable == false) {
            return config;
        }
        Map<String, Object> filtered = new HashMap<>(config);
        filtered.keySet().removeIf(key -> isStrippableNonStorageKey(key, providerOwnedKeys));
        return filtered;
    }

    private boolean isStrippableNonStorageKey(String key, Set<String> providerOwnedKeys) {
        return isNonStorageKey(key) && (providerOwnedKeys == null || providerOwnedKeys.contains(key) == false);
    }

    private boolean isNonStorageKey(String key) {
        return STATIC_NON_STORAGE_KEYS.contains(key) || pluginNonStorageKeys.contains(key);
    }

    private synchronized StorageProvider createDefaultProvider(String normalizedScheme) {
        StorageProvider provider = providers.get(normalizedScheme);
        if (provider != null) {
            return provider;
        }
        StorageProviderFactory factory = factories.get(normalizedScheme);
        if (factory == null) {
            throw unsupportedScheme(normalizedScheme);
        }
        provider = wrapProvider(factory.create(settings), normalizedScheme);
        providers.put(normalizedScheme, provider);
        createdProviders.add(provider);
        return provider;
    }

    private StorageProvider wrapProvider(StorageProvider provider, String scheme) {
        // Wrap order: caller -> [Caching] -> Retryable(per-scope adaptive backoff) -> ConcurrencyLimited(per-scheme permits) -> raw.
        // Caching sits outside retries and concurrency limiting so SSD hits bypass permits and retries.
        // The permit semaphore bounds in-flight reads per scheme; file:// is exempt (local reads are not rate-limited
        // and raise plain IOExceptions, never the throttling-typed ExternalUnavailableException the retry layer acts
        // on). The adaptive backoff is selected per throttle scope (per-bucket/account) at read time, so a hot bucket
        // backs off only its own traffic, not every read on the same store.
        StorageProvider bounded = "file".equals(scheme)
            ? provider
            : new ConcurrencyLimitedStorageProvider(provider, limiterForScheme(scheme));
        StorageProvider retryable = new RetryableStorageProvider(bounded, retryScheduler, this::retryPolicyForScope, threadContext);
        if (diskCache != null && diskCacheRangeReadsEnabled && "file".equals(scheme) == false) {
            return new CachingStorageProvider(retryable, diskCache, threadContext);
        }
        return retryable;
    }

    /**
     * Per-query concurrency budget allocator for the given scheme, or {@code null} when per-query budgeting does not
     * apply (file scheme, or permit limiting disabled via {@code max_concurrent_requests=0}). Shared per-scheme so a
     * single query cannot starve others on the same backend.
     */
    public ConcurrencyBudgetAllocator allocatorForScheme(String scheme) {
        if ("file".equals(scheme) || concurrency.permits() <= 0) {
            return null;
        }
        return allocators.computeIfAbsent(
            scheme,
            k -> new ConcurrencyBudgetAllocator(concurrency.permits(), QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS, admissionTracker, k)
        );
    }

    /**
     * Live permit use per scheme that has created a limiter. Unlimited schemes are omitted.
     * Values are {@code [available, max]}.
     */
    Map<String, int[]> permitSnapshots() {
        Map<String, int[]> out = new java.util.TreeMap<>();
        for (Map.Entry<String, ConcurrencyLimiter> entry : limiters.entrySet()) {
            ConcurrencyLimiter limiter = entry.getValue();
            if (limiter.isEnabled() == false) {
                continue;
            }
            out.put(entry.getKey(), new int[] { limiter.availablePermits(), limiter.maxPermits() });
        }
        return out;
    }

    /** Test-only: total number of active pooled provider leases held on this registry. */
    public int leasedProviderCountForTests() {
        return configuredProviderCache.leasedCountForTests();
    }

    ConcurrencyLimiter limiterForScheme(String scheme) {
        return limiters.computeIfAbsent(
            scheme,
            k -> concurrency.permits() <= 0
                ? ConcurrencyLimiter.UNLIMITED
                : new ConcurrencyLimiter(k, concurrency, QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS, admissionTracker)
        );
    }

    private RetryPolicy retryPolicyForScope(StoragePath path) {
        // One RetryPolicy per distinct throttle scope (bucket/account), computed once and reused across every read
        // in that scope. Each carries its own AdaptiveBackoff, so a hot scope backs off only its own traffic. The
        // map is bounded by the number of distinct buckets the node ever reads; each entry is small and left
        // unpruned.
        return scopedPolicies.computeIfAbsent(throttleScope(path), k -> buildRetryPolicy().withAdaptiveBackoff(new AdaptiveBackoff()));
    }

    /**
     * The throttle-scope key for adaptive backoff: the store's own hot unit, derived generically from the path as
     * {@code scheme://host[:port]} — per-bucket for S3/GCS, per-account for Azure (the host carries the bucket or
     * the {@code account.blob.core.windows.net}; Azure throttles per account, not per container). A hot scope backs
     * off only its own traffic. The host is lowercased (DNS is case-insensitive) so the same bucket maps to one
     * scope; the port is included so two custom endpoints on the same host but different ports stay isolated.
     * {@code userInfo} is deliberately excluded: it can carry credentials (which must never be retained in this
     * long-lived map) and is not a throttle axis. Finer per-prefix granularity for S3 is the deferred per-store SPI
     * refinement.
     */
    static String throttleScope(StoragePath path) {
        StringBuilder sb = new StringBuilder(path.scheme()).append("://");
        if (path.host() != null) {
            sb.append(path.host().toLowerCase(Locale.ROOT));
        }
        if (path.port() >= 0) {
            sb.append(':').append(path.port());
        }
        return sb.toString();
    }

    private RetryPolicy buildRetryPolicy() {
        RetryPolicy policy = RetryPolicy.DEFAULT;
        if (throttleMaxRetryDurationSeconds > 0) {
            policy = policy.withTotalDurationBudget(throttleMaxRetryDurationSeconds * 1000L);
        } else {
            // No time budget: cap throttle retries to a small count so a stalled read does not
            // block for hours. With budget=0 the sanity cap is the only bound; 10 retries matches
            // pre-cap behaviour and limits worst-case delay to ~5 min.
            policy = policy.withThrottleConfig(
                10,
                RetryPolicy.DEFAULT_THROTTLE_INITIAL_DELAY_MS,
                RetryPolicy.DEFAULT_THROTTLE_MAX_DELAY_MS
            );
        }
        return policy;
    }

    @Override
    public void close() throws IOException {
        List<StorageProvider> toClose = new ArrayList<>(createdProviders);
        createdProviders.clear();
        providers.clear();
        // Close default (zero-config) providers first, then the config-keyed cache.
        IOUtils.close(toClose);
        configuredProviderCache.close();
    }
}
