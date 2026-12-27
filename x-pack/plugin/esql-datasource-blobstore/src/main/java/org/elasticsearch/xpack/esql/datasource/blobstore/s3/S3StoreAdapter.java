/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore.s3;

import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.CharacterRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.hash.MessageDigests;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasource.blobstore.ConfigIdentity;
import org.elasticsearch.xpack.esql.datasource.blobstore.StoreAdapter;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceConfiguration;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.lang.reflect.Method;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * {@code s3x://bucket/key} served by the {@code s3} snapshot repository type.
 *
 * <p>Each bucket gets an unregistered repository whose settings make the comparison with our own S3 provider fair:
 * the connection pool is sized like ours, the SDK's retries are off ({@code max_retries: 0}) and the purpose is one
 * for which the blob store's stream does not retry either, so ES|QL's own retry layer is the only one.
 */
public final class S3StoreAdapter implements StoreAdapter<S3xConfiguration> {

    public static final String TYPE = "s3x";

    /**
     * The global S3 host, and regional hosts in the {@code s3.<region>} and {@code s3-<region>} forms, where a region
     * has the {@code us-east-1} or {@code us-gov-west-1} shape. Accelerate, legacy external and dual-stack hosts are
     * not matched and need the operator allowlist; our S3 module derives its list from the SDK instead.
     */
    private static final Pattern AWS_S3_HOST = Pattern.compile(
        "^s3\\.amazonaws\\.com$|^s3[.-][a-z]{2}(-gov|-iso[a-z]?)?-[a-z]+-[0-9]+\\.amazonaws\\.com(\\.cn)?$"
    );

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public Set<String> schemes() {
        return Set.of(TYPE);
    }

    @Override
    public String repositoryType() {
        return "s3";
    }

    @Override
    public OperationPurpose purpose() {
        // The only purpose for which RetryingInputStream does not retry. It also tags requests and metrics with the
        // analysis purpose; a dedicated purpose belongs in the blob-store layer if this goes further.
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
        String blobName = cut < 0 ? key : key.substring(cut + 1);
        return new BlobLocation(path.host(), container, blobName, key);
    }

    @Override
    public StoragePath pathOf(StoragePath inStore, String key) {
        return StoragePath.of(inStore.scheme() + StoragePath.SCHEME_SEPARATOR + inStore.host() + StoragePath.PATH_SEPARATOR + key);
    }

    @Override
    public S3xConfiguration defaultConfiguration() {
        return S3xConfiguration.defaults();
    }

    @Override
    public Configured<S3xConfiguration> configure(Map<String, Object> config) {
        return S3xConfiguration.fromQueryConfig(config);
    }

    @Override
    public RepositoryMetadata repositoryMetadata(S3xConfiguration config, String bucket, Settings nodeSettings) {
        Settings settings = Settings.builder()
            .put("bucket", bucket)
            .put("readonly", true)
            .put("max_retries", 0)
            .put("max_connections", ExternalSourceSettings.sdkConnectionPoolSize(nodeSettings))
            .loadFromMap(clientSettings(config))
            .build();
        String digest = MessageDigests.toHexString(MessageDigests.sha256().digest(settings.toString().getBytes(StandardCharsets.UTF_8)));
        return new RepositoryMetadata("esql-s3x-" + bucket + "-" + digest.substring(0, 16), repositoryType(), settings);
    }

    /** The settings that choose an S3 client; repository settings override the named client's in the default project. */
    private static Map<String, String> clientSettings(S3xConfiguration cfg) {
        Map<String, String> out = new TreeMap<>();
        out.put("client", cfg.client());
        if (cfg.endpoint() != null) {
            out.put("endpoint", cfg.endpoint());
        }
        if (cfg.region() != null) {
            out.put("region", cfg.region());
        }
        // auto leaves the node client's own choice in place.
        switch (cfg.addressingStyle() == null ? "auto" : cfg.addressingStyle()) {
            case "path" -> out.put("path_style_access", "true");
            case "virtual_hosted" -> out.put("path_style_access", "false");
            case "auto" -> {
            }
            default -> throw new IllegalArgumentException("unsupported addressing_style [" + cfg.addressingStyle() + "]");
        }
        return out;
    }

    @Override
    public StorageIdentity identity(S3xConfiguration config) {
        return new ConfigIdentity(TYPE, clientSettings(config));
    }

    @Override
    public void checkConfig(S3xConfiguration config, Settings nodeSettings) {
        ValidationException errors = new ValidationException();
        checkEndpoint(config, allowlist(nodeSettings), errors);
        errors.throwIfValidationErrorsExist();
    }

    @Override
    public DataSourceValidator validator(Settings nodeSettings) {
        CharacterRunAutomaton allowed = allowlist(nodeSettings);
        return new FileDataSourceValidator(TYPE, S3xConfiguration::fromMap, schemes()).withFixedAuthMode(
            FileDataSourceConfiguration.AuthMode.MANAGED_IDENTITY
        ).withDatasourceCheck((config, errors) -> checkEndpoint((S3xConfiguration) config, allowed, errors));
    }

    @Override
    public Set<String> secretSettingNames() {
        return Set.of();
    }

    /**
     * The endpoint a data source names must be one the operator allowed, or an https AWS S3 host. Our S3 module
     * applies the same control; {@code repository-s3} does not, so without this {@code s3x} would bypass it.
     */
    static void checkEndpoint(S3xConfiguration cfg, CharacterRunAutomaton allowed, ValidationException errors) {
        if (cfg.endpoint() == null || cfg.endpoint().isBlank()) {
            return;
        }
        URI uri;
        try {
            uri = URI.create(cfg.endpoint());
        } catch (IllegalArgumentException e) {
            errors.addValidationError("endpoint [" + cfg.endpoint() + "] is not a valid URL");
            return;
        }
        if (uri.getHost() == null) {
            errors.addValidationError("endpoint [" + cfg.endpoint() + "] names no host");
            return;
        }
        boolean https = "https".equalsIgnoreCase(uri.getScheme());
        int port = uri.getPort() != -1 ? uri.getPort() : (https ? 443 : 80);
        if (allowed.run(uri.getHost().toLowerCase(Locale.ROOT) + ":" + port)) {
            return;
        }
        if (https == false) {
            errors.addValidationError("endpoint must use https; plain http does not authenticate the endpoint");
            return;
        }
        if (AWS_S3_HOST.matcher(uri.getHost().toLowerCase(Locale.ROOT)).matches() == false) {
            errors.addValidationError(
                "endpoint ["
                    + cfg.endpoint()
                    + "] names a host that is not an AWS S3 endpoint; add it to ["
                    + ExternalSourceSettings.ALLOWED_ENDPOINT_HOSTS_KEY
                    + "] to allow it"
            );
        }
    }

    static CharacterRunAutomaton allowlist(Settings settings) {
        List<String> allowed = ExternalSourceSettings.ALLOWED_ENDPOINT_HOSTS.get(settings);
        return new CharacterRunAutomaton(
            allowed.isEmpty()
                ? Automata.makeEmpty()
                : Operations.determinize(
                    Regex.simpleMatchToAutomaton(allowed.stream().map(e -> e.toLowerCase(Locale.ROOT)).toArray(String[]::new)),
                    Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
                )
        );
    }

    /**
     * The AWS SDK's exceptions are loaded by {@code repository-s3}'s classloader, which this plugin cannot see, so the
     * HTTP status is read by reflection from the first SDK exception in the cause chain. A retryable status, or an SDK
     * timeout, which carries no status, is ES|QL's retryable error; any other SDK failure is an I/O failure of the store.
     * A failure with no SDK exception in its chain is returned as is: transport failures are already recognised by
     * ES|QL's retry policy, and anything else is ours.
     */
    @Override
    public Exception classify(Exception failure, StoragePath path) {
        if (failure instanceof ExternalUnavailableException) {
            return failure;
        }
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t.getClass().getName().startsWith("software.amazon.awssdk.")) {
                Integer status = statusCode(t);
                boolean timeout = status == null && t.getClass().getSimpleName().contains("Timeout");
                if (timeout || (status != null && ExternalUnavailableException.isRetryableStatus(status))) {
                    boolean throttling = status != null && ExternalUnavailableException.isThrottlingStatus(status);
                    return new ExternalUnavailableException(
                        throttling ? Condition.STORE_THROTTLED : Condition.STORE_UNAVAILABLE,
                        path,
                        timeout ? "timed out" : "HTTP " + status,
                        "",
                        throttling,
                        0L,
                        failure
                    );
                }
                return failure instanceof IOException
                    ? failure
                    : new IOException(status == null ? "S3 request failed" : "HTTP " + status, failure);
            }
        }
        return failure;
    }

    @Nullable
    private static Integer statusCode(Throwable t) {
        try {
            Method m = t.getClass().getMethod("statusCode");
            Object value = m.invoke(t);
            return value instanceof Integer i ? i : null;
        } catch (ReflectiveOperationException | RuntimeException e) {
            return null;
        }
    }
}
