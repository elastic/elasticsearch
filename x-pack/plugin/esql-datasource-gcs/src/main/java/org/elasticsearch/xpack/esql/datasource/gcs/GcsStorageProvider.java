/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.gcs;

import com.google.auth.Credentials;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.ExternalAccountCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.IdentityPoolCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.workloadidentity.spi.WorkloadIdentityIssuerClient;
import org.elasticsearch.workloadidentity.spi.WorkloadIdentityRegistry;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.StorageRequestGate;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.InvalidListingContinuationException;
import org.elasticsearch.xpack.esql.datasources.spi.KeyRangeUnsupportedException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.TestConnectionNotSupportedException;
import org.elasticsearch.xpack.esql.datasources.spi.Utf8KeyOrder;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;

/**
 * StorageProvider implementation for Google Cloud Storage.
 * <p>
 * Supports the {@code gs://} URI scheme. The {@code auth} mode selects the credential; {@code auto} (the default)
 * infers it from the fields present:
 * <ul>
 *   <li>{@code auth=static_credentials} — a service account JSON key or a short-lived OAuth2 access token</li>
 *   <li>{@code auth=federated_identity} — workload identity federation via {@code jwt_audience}, {@code sts_audience},
 *       and {@code service_account_impersonation_url}</li>
 *   <li>{@code auth=anonymous} — anonymous access to public buckets</li>
 *   <li>{@code auth=managed_identity} — the node's GCE/GKE metadata-server credentials
 *       ({@link ComputeEngineCredentials}); requires the {@code esql.external.managed_identity.enabled}
 *       cluster setting</li>
 * </ul>
 * File-based ADC sources ({@code GOOGLE_APPLICATION_CREDENTIALS}, the well-known gcloud credential
 * file) are excluded because file reads are blocked by entitlements. GKE Workload Identity
 * Federation is handled separately via {@code auth=federated_identity}.
 * <p>
 * {@link GcsStorageObject} provides optimized I/O via GCS {@link com.google.cloud.ReadChannel}:
 * <ul>
 *   <li>{@code readBytes} reads directly into {@link java.nio.ByteBuffer} without intermediate copies</li>
 *   <li>{@code readBytesAsync} uses executor-based async with efficient ReadChannel reads</li>
 * </ul>
 * The async path blocks a worker thread (not truly non-blocking like HTTP sendAsync or S3AsyncClient)
 * but avoids the byte[] allocation overhead of the default InputStream-based wrappers.
 */
public class GcsStorageProvider implements StorageProvider {
    private volatile Storage storage;
    private final GcsConfiguration config;
    private final StorageIdentity storageIdentity;

    @SuppressWarnings("this-escape")
    public GcsStorageProvider(GcsConfiguration config) {
        this.config = config;
        this.storageIdentity = identityOf(config);
        // With a configuration present, build the client eagerly so misconfigurations are caught early (every
        // validated config resolves to a mode). When there is no configuration (config is null), defer client
        // creation to first use so the plugin can load; the missing-config error then surfaces only when a gs://
        // query is actually executed.
        if (config != null) {
            this.storage = buildStorageClient(config);
        }
    }

    /**
     * Constructor for testing with a pre-built Storage client.
     * Allows tests to inject a client configured with custom endpoints (e.g., fixture token URI).
     */
    public GcsStorageProvider(Storage storage) {
        this.config = null;
        this.storageIdentity = identityOf(null);
        this.storage = storage;
    }

    /**
     * Test-only: accepts a configuration and pre-built Storage client.
     * Use when the test needs a non-null config (e.g. to exercise auth-mode short-circuits in
     * {@code testConnection()}) but wants to supply a mock or null client to avoid network calls.
     */
    GcsStorageProvider(GcsConfiguration config, Storage storage) {
        this.config = config;
        this.storageIdentity = identityOf(config);
        this.storage = storage;
    }

    private static StorageIdentity identityOf(GcsConfiguration config) {
        return config == null ? StorageIdentity.unique() : GcsCredentialIdentity.of(config);
    }

    /**
     * Returns the Storage client, building it lazily on first access if needed.
     * This allows the plugin to load successfully even when no GCS credentials are configured;
     * the error is deferred to when a gs:// query is actually executed.
     */
    private Storage storage() {
        if (storage == null) {
            synchronized (this) {
                if (storage == null) {
                    storage = buildStorageClient(config);
                }
            }
        }
        return storage;
    }

    private Storage buildStorageClient(GcsConfiguration config) {
        // Connection pooling: unlike S3 (Netty maxConcurrency) and Azure (reactor-netty ConnectionProvider), the
        // google-cloud-storage client's default NetHttpTransport is backed by HttpURLConnection, whose
        // http.maxConnections (default 5) bounds only the idle keep-alive cache — NOT the number of concurrent
        // connections, which HttpURLConnection opens on demand. So GCS has no SDK-side pool cap. It does not need
        // one: GCS reads are blocking, so their concurrency is bounded by the per-scheme permit semaphore in
        // StorageProviderRegistry (sized by esql.external.max_concurrent_requests). Sizing an SDK pool would mean
        // swapping in ApacheHttpTransport + a PoolingHttpClientConnectionManager — a production dependency that
        // neither this plugin nor repository-gcs carries (apache-httpclient is test-scope only there).
        if (config == null) {
            // No settings: default provider, or a data source stored empty.
            throw new IllegalArgumentException(GcsConfiguration.UNRESOLVED_AUTH_MESSAGE);
        }
        try {
            // Select the client credential from the resolved auth mode. Anonymous uses the unauthenticated
            // StorageOptions; every other mode sets a Credentials on the standard builder.
            StorageOptions.Builder builder = switch (config.resolveAuthMode()) {
                case ANONYMOUS -> StorageOptions.getUnauthenticatedInstance().toBuilder();
                case STATIC_CREDENTIALS -> StorageOptions.newBuilder().setCredentials(buildStaticCredentials(config));
                case FEDERATED_IDENTITY -> StorageOptions.newBuilder().setCredentials(buildIdentityPoolCredentials(config));
                case MANAGED_IDENTITY -> StorageOptions.newBuilder().setCredentials(buildManagedIdentityCredentials());
            };
            if (config.projectId() != null) {
                builder.setProjectId(config.projectId());
            }
            if (config.endpoint() != null) {
                builder.setHost(config.endpoint());
            }
            return builder.build().getService();
        } catch (IOException e) {
            throw new IllegalStateException(
                "Failed to build Google Cloud Storage client. "
                    + "If no explicit credentials are configured, ensure Application Default Credentials (ADC) are available "
                    + "(e.g., GOOGLE_APPLICATION_CREDENTIALS environment variable or GCE metadata server): "
                    + e.getMessage(),
                e
            );
        }
    }

    /**
     * Tests connectivity by listing at most one bucket with the configured credentials.
     * Requires {@code storage.buckets.list} at the project level. A bucket-scoped probe
     * (e.g. {@code storage().get(bucketName)}) is not possible here because the data source
     * settings carry only credentials and project metadata — the bucket name lives in the
     * data source URI, not in {@link GcsConfiguration}.
     * Called from the factory's {@code testConnection} on a GENERIC thread — blocking I/O is expected.
     */
    public void testConnection() {
        if (config != null && config.isAnonymous()) {
            throw new TestConnectionNotSupportedException(
                "GCS anonymous access cannot be verified at the data source level",
                "Anonymous access targets public buckets; create a dataset to validate read access."
            );
        }
        try {
            storage().list(Storage.BucketListOption.pageSize(1));
        } catch (StorageException e) {
            if (e.getCode() == 403) {
                // A 403 on list-buckets means the credentials are valid but have bucket-scoped
                // IAM policies that deny the account-wide listing call. This is not a connectivity
                // failure — the credentials work, they just lack the list-all-buckets privilege.
                // Under the false-negative avoidance principle, report UNTESTABLE with guidance
                // rather than FAILURE, which would prompt the user to "fix" working credentials.
                throw new TestConnectionNotSupportedException(
                    "GCS returned 403 Forbidden on list-buckets; credentials may be bucket-scoped",
                    "Bucket-scoped service accounts cannot be verified at the data source level; create a dataset to validate access."
                );
            }
            throw e;
        }
    }

    /**
     * Builds the static Google credential for {@code STATIC_CREDENTIALS}: a service-account JSON key
     * ({@link ServiceAccountCredentials}) when present, otherwise a short-lived {@code access_token}. Validation
     * guarantees one of the two static forms is set for this mode, so this always yields a credential.
     */
    static GoogleCredentials buildStaticCredentials(GcsConfiguration config) throws IOException {
        if (Strings.hasText(config.serviceAccountCredentials())) {
            ServiceAccountCredentials credentials = ServiceAccountCredentials.fromStream(
                new ByteArrayInputStream(config.serviceAccountCredentials().getBytes(StandardCharsets.UTF_8))
            );
            // Override the token server URI if provided (used for testing with mock GCS fixtures)
            if (config.tokenUri() != null) {
                credentials = credentials.toBuilder().setTokenServerUri(URI.create(config.tokenUri())).build();
            }
            return credentials;
        }
        return GoogleCredentials.create(new AccessToken(config.accessToken(), null));
    }

    /**
     * Builds the credential used when {@code auth=managed_identity} is configured. Default returns
     * {@link ComputeEngineCredentials#create()}, which contacts the GCE/GKE metadata server.
     * <p>
     * {@code GoogleCredentials.getApplicationDefault()} is deliberately not used: it reads
     * {@code GOOGLE_APPLICATION_CREDENTIALS} and the well-known gcloud credential file, both
     * blocked by the entitlement system. {@code ComputeEngineCredentials} contacts only the
     * metadata server over the network (covered by the {@code outbound_network} entitlement).
     * GKE Workload Identity Federation is handled separately via {@code auth=federated_identity}.
     * <p>
     * Tests may override this method (anonymous subclass) to inject a credential built with a
     * mock {@link com.google.api.client.http.HttpTransport} — the same pattern used by
     * {@code GoogleCloudStorageAdcTests} in {@code repository-gcs}.
     */
    protected Credentials buildManagedIdentityCredentials() {
        return ComputeEngineCredentials.create();
    }

    private static GoogleCredentials buildIdentityPoolCredentials(GcsConfiguration config) throws IOException {
        WorkloadIdentityIssuerClient issuerClient = WorkloadIdentityRegistry.getSharedIssuerClient();
        if (issuerClient.isEnabled() == false) {
            // Operator misconfiguration, not a broken invariant: the data source asked for federated
            // identity on a node where the feature is off.
            throw new IllegalArgumentException(
                "GCS federated authentication requires the workload-identity feature to be enabled on this node"
            );
        }

        String jwtAudience = Strings.hasText(config.jwtAudience()) ? config.jwtAudience() : config.stsAudience();
        IdentityPoolCredentials.Builder credentialsBuilder = IdentityPoolCredentials.newBuilder()
            .setAudience(config.stsAudience())
            .setSubjectTokenType(ExternalAccountCredentials.SubjectTokenTypes.JWT)
            .setSubjectTokenSupplier(new GcsWorkloadIdentitySubjectTokenSupplier(issuerClient, jwtAudience));

        // Optional: when absent, the federated identity maps directly to a principal without impersonation.
        if (config.serviceAccountImpersonationUrl() != null) {
            credentialsBuilder.setServiceAccountImpersonationUrl(config.serviceAccountImpersonationUrl());
        }

        if (config.tokenUri() != null) {
            credentialsBuilder.setTokenUrl(config.tokenUri());
        }

        return credentialsBuilder.build();
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        validateGcsScheme(path);
        String bucket = path.host();
        String objectName = extractObjectName(path);
        return new GcsStorageObject(storageIdentity, storage(), bucket, objectName, path);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        validateGcsScheme(path);
        String bucket = path.host();
        String objectName = extractObjectName(path);
        return new GcsStorageObject(storageIdentity, storage(), bucket, objectName, path, length);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
        validateGcsScheme(path);
        String bucket = path.host();
        String objectName = extractObjectName(path);
        GcsStorageObject object = new GcsStorageObject(storageIdentity, storage(), bucket, objectName, path, length, lastModified);
        object.seedVersion(version);
        return object;
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        validateGcsScheme(path);
        String bucket = path.host();
        String objectName = extractObjectName(path);
        return new GcsStorageObject(storageIdentity, storage(), bucket, objectName, path, length, lastModified);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
        return listObjects(prefix, "", recursive);
    }

    /**
     * GCS lists by object-name prefix natively, so {@code namePrefix} is appended to the directory's
     * prefix and the store performs the narrowing server-side.
     */
    @Override
    public StorageIterator listObjects(StoragePath directory, String namePrefix, boolean recursive) throws IOException {
        validateGcsScheme(directory);
        String bucket = directory.host();
        String objectPrefix = listingObjectPrefix(directory, namePrefix);
        return new GcsStorageIterator(storage(), bucket, objectPrefix, directory, recursive);
    }

    private static String listingObjectPrefix(StoragePath dir, String namePrefix) {
        String objectPrefix = extractObjectName(dir);
        if (objectPrefix.isEmpty() == false && objectPrefix.endsWith(StoragePath.PATH_SEPARATOR) == false) {
            objectPrefix += StoragePath.PATH_SEPARATOR;
        }
        return objectPrefix + namePrefix;
    }

    /**
     * One GCS objects.list call using {@link Storage.BlobListOption#pageToken} when continuing.
     * Directory pseudo-objects ending in {@code "/"} are skipped, matching {@link GcsStorageIterator}.
     */
    @Override
    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token) throws IOException {
        validateGcsScheme(dir);
        String bucket = dir.host();
        String objectPrefix = listingObjectPrefix(dir, namePrefix);
        String pathPrefix = bucketPathPrefix(dir.scheme(), bucket);
        List<Storage.BlobListOption> options = new ArrayList<>(3);
        options.add(Storage.BlobListOption.prefix(objectPrefix));
        if (recursive == false) {
            options.add(Storage.BlobListOption.currentDirectory());
        }
        if (token != null) {
            options.add(Storage.BlobListOption.pageToken(token));
        }
        try {
            throwIfListCancelled();
            com.google.api.gax.paging.Page<Blob> page = listPage(bucket, options);
            throwIfListCancelled();
            if (page == null) {
                return new ListingPage(List.of(), null);
            }
            List<StorageEntry> entries = new ArrayList<>();
            for (Blob blob : page.getValues()) {
                if (blob.getName().endsWith(StoragePath.PATH_SEPARATOR)) {
                    continue;
                }
                entries.add(toStorageEntry(blob, pathPrefix));
            }
            return new ListingPage(entries, nextPageTokenOf(page));
        } catch (Exception e) {
            throw mapListFailure(dir, e, token != null, false);
        }
    }

    @Override
    public boolean supportsKeyRangeListing() {
        return true;
    }

    /**
     * Lists one page strictly after {@code startAfter} and at most {@code endInclusive} in UTF-8
     * byte order using {@link Storage.BlobListOption#startOffset} on every page (required by GCS
     * with {@code pageToken}). Does not send {@code endOffset}; upper-bound trimming is performed
     * client-side.
     */
    @Override
    public ListingPage listObjectsRangePage(
        StoragePath dir,
        String namePrefix,
        boolean recursive,
        String startAfter,
        @Nullable String endInclusive,
        int maxKeys,
        @Nullable String token
    ) throws IOException {
        validateGcsScheme(dir);
        if (endInclusive != null && Utf8KeyOrder.compare(endInclusive, startAfter) <= 0) {
            return new ListingPage(List.of(), null);
        }
        String bucket = dir.host();
        String objectPrefix = listingObjectPrefix(dir, namePrefix);
        String pathPrefix = bucketPathPrefix(dir.scheme(), bucket);
        List<Storage.BlobListOption> options = new ArrayList<>(5);
        options.add(Storage.BlobListOption.prefix(objectPrefix));
        if (recursive == false) {
            options.add(Storage.BlobListOption.currentDirectory());
        }
        options.add(Storage.BlobListOption.startOffset(startAfter));
        if (maxKeys > 0) {
            options.add(Storage.BlobListOption.pageSize(maxKeys));
        }
        if (token != null) {
            options.add(Storage.BlobListOption.pageToken(token));
        }
        try {
            throwIfListCancelled();
            com.google.api.gax.paging.Page<Blob> page = listPage(bucket, options);
            throwIfListCancelled();
            if (page == null) {
                return new ListingPage(List.of(), null);
            }
            List<StorageEntry> entries = new ArrayList<>();
            boolean pastEnd = false;
            for (Blob blob : page.getValues()) {
                String rawKey = blob.getName();
                int cmpStart = Utf8KeyOrder.compare(rawKey, startAfter);
                if (cmpStart < 0) {
                    if (token == null) {
                        throw new KeyRangeUnsupportedException(
                            "Object store ignored startOffset [" + startAfter + "] and returned key [" + rawKey + "]"
                        );
                    }
                    continue;
                }
                if (cmpStart == 0) {
                    // GCS startOffset is inclusive: drop entries strictly equal to startAfter.
                    continue;
                }
                if (endInclusive != null && Utf8KeyOrder.compare(rawKey, endInclusive) > 0) {
                    pastEnd = true;
                    break;
                }
                if (rawKey.endsWith(StoragePath.PATH_SEPARATOR)) {
                    continue;
                }
                entries.add(toStorageEntry(blob, pathPrefix));
            }
            return new ListingPage(entries, pastEnd ? null : nextPageTokenOf(page));
        } catch (Exception e) {
            throw mapListFailure(dir, e, token != null, true);
        }
    }

    private static void throwIfListCancelled() {
        if (StorageRetryCancellation.isCancelled()) {
            throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
        }
    }

    private RuntimeException mapListFailure(StoragePath dir, Exception e, boolean hasToken, boolean isRangeRequest) throws IOException {
        if (e instanceof TaskCancelledException cancelled) {
            throw cancelled;
        }
        if (e instanceof InvalidListingContinuationException badToken) {
            throw badToken;
        }
        if (e instanceof KeyRangeUnsupportedException unsupported) {
            throw unsupported;
        }
        if (e instanceof ExternalException runtime) {
            throw runtime;
        }
        if (e instanceof IOException io) {
            throw io;
        }
        throwIfListCancelled();
        if (e instanceof StorageException se) {
            int code = se.getCode();
            if (ExternalUnavailableException.isRetryableStatus(code)) {
                boolean throttling = ExternalUnavailableException.isThrottlingStatus(code);
                long retryAfterMs = throttling ? GcsStorageObject.retryAfterMsFromChain(se) : 0L;
                Condition condition = throttling ? Condition.STORE_THROTTLED : Condition.STORE_UNAVAILABLE;
                throw new ExternalUnavailableException(condition, dir, "HTTP " + code, "", throttling, retryAfterMs);
            }
            if (code == 400 && hasToken) {
                throw new InvalidListingContinuationException("GCS rejected continuation token: " + GcsFailureDetail.of(e), e);
            }
            if (isRangeRequest && hasToken == false && (code == 400 || code == 501)) {
                throw new KeyRangeUnsupportedException("Object store rejected key-range listing: " + GcsFailureDetail.of(e), e);
            }
            if (code == 403) {
                throw new IOException(
                    "Access denied listing objects in the configured path. "
                        + "Verify that the configured credentials have storage.objects.list permission, "
                        + "or use exact file paths instead of glob patterns.",
                    e
                );
            }
        }
        throw new IOException("Failed to list objects in the configured path: " + GcsFailureDetail.of(e), e);
    }

    private com.google.api.gax.paging.Page<Blob> listPage(String bucket, List<Storage.BlobListOption> options) {
        Storage.BlobListOption[] optArray = options.toArray(Storage.BlobListOption[]::new);
        try (StorageRequestGate.PhysicalRequest ignored = StorageRequestGate.enterPhysicalRequest()) {
            ExternalPlanningIo.addMetadataGet(0);
            return storage().list(bucket, optArray);
        }
    }

    @Nullable
    private static String nextPageTokenOf(com.google.api.gax.paging.Page<Blob> page) {
        if (page.hasNextPage() == false) {
            return null;
        }
        String nextToken = page.getNextPageToken();
        return Strings.hasText(nextToken) ? nextToken : null;
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
        validateGcsScheme(prefix);
        String bucket = prefix.host();
        String objectPrefix = extractObjectName(prefix);
        if (objectPrefix.isEmpty() == false && objectPrefix.endsWith(StoragePath.PATH_SEPARATOR) == false) {
            objectPrefix += StoragePath.PATH_SEPARATOR;
        }

        List<StorageEntry> files = new ArrayList<>();
        List<StoragePath> directories = new ArrayList<>();
        String pathPrefix = bucketPathPrefix(prefix.scheme(), bucket);
        try {
            com.google.api.gax.paging.Page<Blob> page;
            try (StorageRequestGate.PhysicalRequest ignored = StorageRequestGate.enterPhysicalRequest()) {
                ExternalPlanningIo.addMetadataGet(0);
                page = storage().list(bucket, Storage.BlobListOption.prefix(objectPrefix), Storage.BlobListOption.currentDirectory());
            }
            while (page != null) {
                for (Blob blob : page.getValues()) {
                    if (files.size() + directories.size() >= limit) {
                        return null; // too wide to buffer; the caller falls back to listObjects, which pages lazily
                    }
                    String name = blob.getName();
                    if (name.endsWith(StoragePath.PATH_SEPARATOR)) {
                        // With currentDirectory(), a "/"-terminated name is a subdirectory pseudo-object; the listing
                        // prefix's own marker is not a child and is skipped.
                        if (name.equals(objectPrefix) == false) {
                            directories.add(StoragePath.of(pathPrefix + name.substring(0, name.length() - 1)));
                        }
                        continue;
                    }
                    files.add(toStorageEntry(blob, pathPrefix));
                }
                if (page.hasNextPage() == false) {
                    break;
                }
                try (StorageRequestGate.PhysicalRequest ignored = StorageRequestGate.enterPhysicalRequest()) {
                    ExternalPlanningIo.addMetadataGet(0);
                    page = page.getNextPage();
                }
            }
        } catch (TaskCancelledException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("Failed to list children in the configured path: " + GcsFailureDetail.of(e), e);
        }
        return new StorageChildren(files, directories);
    }

    /** The {@code scheme://bucket/} prefix full object paths are built from, shared with {@link GcsStorageIterator}. */
    private static String bucketPathPrefix(String scheme, String bucket) {
        return scheme + StoragePath.SCHEME_SEPARATOR + bucket + StoragePath.PATH_SEPARATOR;
    }

    /** One conversion from an SDK blob to a {@link StorageEntry}, shared by both listing shapes. */
    private static StorageEntry toStorageEntry(Blob blob, String pathPrefix) {
        Instant lastModified = blob.getUpdateTimeOffsetDateTime() != null ? blob.getUpdateTimeOffsetDateTime().toInstant() : null;
        String generation = blob.getGeneration() != null ? Long.toString(blob.getGeneration()) : null;
        return new StorageEntry(StoragePath.of(pathPrefix + blob.getName()), blob.getSize(), lastModified, generation);
    }

    @Override
    public boolean listsInKeyOrder() {
        return true;
    }

    @Override
    public boolean exists(StoragePath path) throws IOException {
        validateGcsScheme(path);
        String bucket = path.host();
        String objectName = extractObjectName(path);

        try {
            Blob blob = storage().get(BlobId.of(bucket, objectName));
            return blob != null;
        } catch (StorageException e) {
            if (e.getCode() == 404) {
                return false;
            }
            if (e.getCode() == 403) {
                return existsViaRead(bucket, objectName, path);
            }
            throw new IOException("Failed to check existence of external data: " + GcsFailureDetail.of(e) + credentialHint(), e);
        }
    }

    private boolean existsViaRead(String bucket, String objectName, StoragePath path) throws IOException {
        try (ReadChannel reader = storage().reader(BlobId.of(bucket, objectName))) {
            return true;
        } catch (StorageException e) {
            if (e.getCode() == 404) {
                return false;
            }
            throw new IOException(
                "Failed to check existence of external data (metadata denied, read also failed): "
                    + GcsFailureDetail.of(e)
                    + credentialHint(),
                e
            );
        }
    }

    private String credentialHint() {
        if (config == null || config.resolveAuthModeOrNull() == null) {
            return ". If accessing a public bucket, set auth=anonymous. "
                + "Otherwise, provide credentials via credentials or access_token, "
                + "or configure federated authentication with sts_audience";
        }
        return "";
    }

    @Override
    public List<String> supportedSchemes() {
        return List.of("gs");
    }

    @Override
    public void close() throws IOException {
        if (storage != null) {
            try {
                storage.close();
            } catch (Exception e) {
                throw new IOException("Failed to close GCS storage client", e);
            }
        }
    }

    private static void validateGcsScheme(StoragePath path) {
        String scheme = path.scheme().toLowerCase(Locale.ROOT);
        if (scheme.equals("gs") == false) {
            throw new IllegalArgumentException("GcsStorageProvider only supports gs:// scheme, got: " + scheme);
        }
    }

    private static String extractObjectName(StoragePath path) {
        String name = path.path();
        if (name.startsWith(StoragePath.PATH_SEPARATOR)) {
            name = name.substring(1);
        }
        return name;
    }

    GcsConfiguration config() {
        return config;
    }

    @Override
    public String toString() {
        return "GcsStorageProvider{config=" + config + "}";
    }

    /**
     * Iterator for GCS object listing with lazy pagination support.
     * Fetches pages explicitly via {@link com.google.api.gax.paging.Page#getValues()} and
     * {@link com.google.api.gax.paging.Page#getNextPage()} so each page fetch passes through the request gate.
     */
    private static final class GcsStorageIterator implements StorageIterator {
        private final Storage storage;
        private final String bucket;
        private final String prefix;
        private final StoragePath baseDirectory;
        private final boolean recursive;

        private com.google.api.gax.paging.Page<Blob> currentPage;
        private Iterator<Blob> currentIterator;
        private StorageEntry nextEntry;
        private boolean initialized;

        GcsStorageIterator(Storage storage, String bucket, String prefix, StoragePath baseDirectory, boolean recursive) {
            this.storage = storage;
            this.bucket = bucket;
            this.prefix = prefix;
            this.baseDirectory = baseDirectory;
            this.recursive = recursive;
            this.initialized = false;
        }

        @Override
        public boolean hasPendingLazyRequest() {
            if (initialized == false) {
                return true;
            }
            if (nextEntry != null) {
                return false;
            }
            return (currentIterator == null || currentIterator.hasNext() == false) && currentPage != null && currentPage.hasNextPage();
        }

        @Override
        public boolean hasNext() {
            if (initialized == false) {
                fetchObjects();
                initialized = true;
            }
            if (nextEntry != null) {
                return true;
            }
            nextEntry = advance();
            return nextEntry != null;
        }

        @Override
        public StorageEntry next() {
            if (hasNext() == false) {
                throw new NoSuchElementException();
            }

            StorageEntry entry = nextEntry;
            nextEntry = null;
            return entry;
        }

        @Override
        public void close() throws IOException {
            // No resources to close
        }

        private StorageEntry advance() {
            while (true) {
                while (currentIterator != null && currentIterator.hasNext()) {
                    Blob blob = currentIterator.next();
                    // Filter out directory pseudo-objects (names ending with "/") that GCS returns
                    // when using currentDirectory() option for non-recursive listings
                    if (blob.getName().endsWith(StoragePath.PATH_SEPARATOR)) {
                        continue;
                    }
                    return toStorageEntry(blob, bucketPathPrefix(baseDirectory.scheme(), bucket));
                }
                if (currentPage == null || currentPage.hasNextPage() == false) {
                    return null;
                }
                try (StorageRequestGate.PhysicalRequest ignored = StorageRequestGate.enterPhysicalRequest()) {
                    ExternalPlanningIo.addMetadataGet(0);
                    currentPage = currentPage.getNextPage();
                } catch (TaskCancelledException e) {
                    throw e;
                } catch (Exception e) {
                    throw new UncheckedIOException(new IOException("Failed to list objects in the configured path", e));
                }
                currentIterator = currentPage != null ? currentPage.getValues().iterator() : null;
            }
        }

        private void fetchObjects() {
            try {
                Storage.BlobListOption[] options;
                if (recursive) {
                    options = new Storage.BlobListOption[] { Storage.BlobListOption.prefix(prefix) };
                } else {
                    options = new Storage.BlobListOption[] {
                        Storage.BlobListOption.prefix(prefix),
                        Storage.BlobListOption.currentDirectory() };
                }

                try (StorageRequestGate.PhysicalRequest ignored = StorageRequestGate.enterPhysicalRequest()) {
                    ExternalPlanningIo.addMetadataGet(0);
                    currentPage = storage.list(bucket, options);
                }
                currentIterator = currentPage != null ? currentPage.getValues().iterator() : null;
            } catch (TaskCancelledException e) {
                throw e;
            } catch (Exception e) {
                String msg = (e instanceof StorageException se && se.getCode() == 403)
                    ? "Access denied listing objects in the configured path. "
                        + "Verify that the configured credentials have storage.objects.list permission, "
                        + "or use exact file paths instead of glob patterns."
                    : "Failed to list objects in the configured path";
                throw new UncheckedIOException(new IOException(msg, e));
            }
        }
    }
}
