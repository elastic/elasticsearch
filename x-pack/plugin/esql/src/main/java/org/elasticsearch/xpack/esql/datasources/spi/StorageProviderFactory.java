/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Factory for creating {@link StorageProvider} instances.
 * <p>
 * Two abstract methods: {@link #create(Settings)} for cluster-settings-only construction, and
 * {@link #createTrackingConsumedKeys(Settings, Map)} for per-query construction paired with the
 * keys this factory claims from the configuration map. Both must be implemented explicitly so a
 * factory cannot silently drop per-query configuration keys.
 * <p>
 * Two static helpers cover the common shapes:
 * <ul>
 *   <li>{@link #noConfigKeys(Supplier)} — for factories that recognise no per-query keys today.
 *       Forwards to the supplier in both methods; any non-empty config map is rejected by the
 *       generic validator at planning time as "unknown options".
 *   <li>{@link #of(Supplier, Function, Function)} — for factories that resolve a typed
 *       {@code Configuration} from the map and construct a provider from it.
 * </ul>
 */
public interface StorageProviderFactory {

    StorageProvider create(Settings settings);

    /**
     * Tests whether the storage backend described by {@code config} is reachable. The default implementation
     * does nothing (the type has no probe, so the test succeeds); storage backends that support a lightweight
     * probe (e.g. a caller-identity call or a service-account ping) should override this. Configurations the
     * probe cannot meaningfully verify (anonymous access, credentials scoped narrower than the probe) must return
     * normally rather than throw.
     *
     * <p>Called from {@code DataSourceModule.testConnection} on a GENERIC thread — blocking I/O is allowed.
     *
     * @param config raw settings map for the data source (same keys as the PUT body {@code settings} object);
     *               secrets arrive as plaintext strings because the data source has not been saved yet
     * @throws IOException if the probe fails due to a network or I/O error
     * @throws RuntimeException if the probe fails due to authentication or permission errors
     */
    default void testConnection(Map<String, Object> config) throws IOException {}

    /**
     * Per-query overload that takes a configuration map.
     * Default delegates to {@link #createTrackingConsumedKeys(Settings, Map)} and discards the consumed-keys set;
     * use this overload when the caller does not need to validate against the consumed keys.
     */
    default StorageProvider create(Settings settings, Map<String, Object> config) {
        return createTrackingConsumedKeys(settings, config).value();
    }

    /**
     * Per-query overload paired with the keys consumed from {@code config}.
     * <p>
     * <b>Required override.</b> Every factory must explicitly declare which per-query keys it
     * claims, even if the answer is "none" (use {@link #noConfigKeys(Supplier)} for that case).
     * The consumed-keys set is required by {@link ConfigKeyValidator} for unknown-key rejection
     * at planning time; a silent default would let typo'd configurations slip through.
     */
    Configured<StorageProvider> createTrackingConsumedKeys(Settings settings, Map<String, Object> config);

    /**
     * Configuration keys owned by this storage provider factory, or {@code null} when undeclared.
     * <ul>
     *   <li>{@code null} (the default for unmigrated/undeclared configurable factories): the registry
     *       must use the full effective config for both {@code StorageProviderCache.CacheKey} and
     *       factory construction without stripping any format or non-storage keys.
     *   <li>{@link Set#of()} (used by {@link #noConfigKeys(Supplier)}): explicitly config-free; all
     *       non-storage/format keys are stripped for both cache key and factory construction.
     *   <li>Non-empty {@link Set}: declared owned keys; any key in this set is authoritative for
     *       provider identity and never stripped even if a {@link FormatSpec} declares the same key,
     *       while non-storage/format keys outside this set are stripped from both cache key and
     *       factory input.
     * </ul>
     */
    @Nullable
    default Set<String> configKeys() {
        return null;
    }

    /**
     * Builds a {@link StorageProviderFactory} for providers that have no per-query configuration
     * keys. Both {@link #create(Settings)} and {@link #createTrackingConsumedKeys(Settings, Map)}
     * delegate to {@code provider}; the tracking variant returns {@link Configured#empty} so
     * {@link ConfigKeyValidator} rejects any non-empty config map at planning time.
     */
    static <P extends StorageProvider> StorageProviderFactory noConfigKeys(Supplier<P> provider) {
        return new StorageProviderFactory() {
            @Override
            public StorageProvider create(Settings settings) {
                return provider.get();
            }

            @Override
            public Configured<StorageProvider> createTrackingConsumedKeys(Settings settings, Map<String, Object> config) {
                return Configured.empty(provider.get());
            }

            @Override
            public Set<String> configKeys() {
                return Set.of();
            }
        };
    }

    /**
     * Builds a {@link StorageProviderFactory} for the common pattern: the no-config path constructs a
     * provider from a supplier (e.g. {@code () -> new S3StorageProvider(null)}); the per-query path
     * resolves a configuration via {@code configFactory}, threads its consumed-keys set through, and
     * constructs a provider from the resolved configuration via {@code providerCtor}. Replaces the
     * anonymous-class boilerplate that otherwise repeats per scheme.
     * <p>
     * Factories built with this overload leave {@link #configKeys()} undeclared ({@code null}) so no
     * non-framework keys are stripped from {@code StorageProviderCache.CacheKey}. Prefer
     * {@link #of(Supplier, Function, Function, Set)} when the provider's config keys are known.
     */
    static <C, P extends StorageProvider> StorageProviderFactory of(
        Supplier<P> defaultProvider,
        Function<Map<String, Object>, Configured<C>> configFactory,
        Function<C, P> providerCtor
    ) {
        return ofInternal(defaultProvider, configFactory, providerCtor, null);
    }

    static <C, P extends StorageProvider> StorageProviderFactory of(
        Supplier<P> defaultProvider,
        Function<Map<String, Object>, Configured<C>> configFactory,
        Function<C, P> providerCtor,
        Set<String> configKeys
    ) {
        return ofInternal(defaultProvider, configFactory, providerCtor, Set.copyOf(Objects.requireNonNull(configKeys, "configKeys")));
    }

    private static <C, P extends StorageProvider> StorageProviderFactory ofInternal(
        Supplier<P> defaultProvider,
        Function<Map<String, Object>, Configured<C>> configFactory,
        Function<C, P> providerCtor,
        @Nullable Set<String> ownedKeys
    ) {
        return new StorageProviderFactory() {
            @Override
            public StorageProvider create(Settings settings) {
                return defaultProvider.get();
            }

            @Override
            public Configured<StorageProvider> createTrackingConsumedKeys(Settings settings, Map<String, Object> config) {
                if (config == null || config.isEmpty()) {
                    return Configured.empty(defaultProvider.get());
                }
                Configured<C> resolved = configFactory.apply(config);
                StorageProvider provider = resolved.value() != null ? providerCtor.apply(resolved.value()) : defaultProvider.get();
                return new Configured<>(provider, resolved.consumedKeys(), resolved.identity(), resolved.secretIdentity());
            }

            @Override
            @Nullable
            public Set<String> configKeys() {
                return ownedKeys;
            }
        };
    }

    /**
     * {@link #of(Supplier, Function, Function)} for file-type stores, with the node's {@link CredentialPolicy} applied
     * to the resolved configuration before {@code providerCtor} runs. The check sits here rather than in the registry
     * because only the typed configuration knows which of its fields select a credential mechanism, and here rather
     * than in the provider so a refused mode never allocates a client. Plugins take the policy from
     * {@link StorageProviderServices#credentialPolicy()}.
     */
    static <C extends FileDataSourceConfiguration, P extends StorageProvider> StorageProviderFactory of(
        Supplier<P> defaultProvider,
        Function<Map<String, Object>, Configured<C>> configFactory,
        Function<C, P> providerCtor,
        CredentialPolicy credentialPolicy
    ) {
        return ofInternal(defaultProvider, configFactory, cfg -> {
            credentialPolicy.check(cfg);
            return providerCtor.apply(cfg);
        }, null);
    }

    static <C extends FileDataSourceConfiguration, P extends StorageProvider> StorageProviderFactory of(
        Supplier<P> defaultProvider,
        Function<Map<String, Object>, Configured<C>> configFactory,
        Function<C, P> providerCtor,
        CredentialPolicy credentialPolicy,
        Set<String> configKeys
    ) {
        return of(defaultProvider, configFactory, cfg -> {
            credentialPolicy.check(cfg);
            return providerCtor.apply(cfg);
        }, configKeys);
    }

    /**
     * Callable that probes a storage backend for connectivity. May throw a checked {@link IOException}.
     */
    @FunctionalInterface
    interface TestProbe {
        void test(Map<String, Object> config) throws IOException;
    }

    /**
     * Returns a factory that delegates all methods to {@code base} but overrides
     * {@link #testConnection(Map)} to call {@code probe}.
     */
    static StorageProviderFactory withTestConnection(StorageProviderFactory base, TestProbe probe) {
        return new StorageProviderFactory() {
            @Override
            public StorageProvider create(Settings settings) {
                return base.create(settings);
            }

            @Override
            public Configured<StorageProvider> createTrackingConsumedKeys(Settings settings, Map<String, Object> config) {
                return base.createTrackingConsumedKeys(settings, config);
            }

            @Override
            public void testConnection(Map<String, Object> config) throws IOException {
                probe.test(config);
            }

            @Override
            @Nullable
            public Set<String> configKeys() {
                return base.configKeys();
            }
        };
    }
}
