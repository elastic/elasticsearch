/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.s3;

import io.netty.channel.ChannelException;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.http.Abortable;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.retries.StandardRetryStrategy;
import software.amazon.awssdk.retries.api.AcquireInitialTokenRequest;
import software.amazon.awssdk.retries.api.RecordSuccessRequest;
import software.amazon.awssdk.retries.api.RefreshRetryTokenRequest;
import software.amazon.awssdk.retries.api.RefreshRetryTokenResponse;
import software.amazon.awssdk.retries.api.RetryStrategy;
import software.amazon.awssdk.retries.api.RetryToken;
import software.amazon.awssdk.retries.api.TokenAcquisitionFailedException;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.util.concurrent.FutureUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageRequestGate;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractMeteredStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalCredentialsExpiredException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalObjectChangedException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.utils.ContentRangeParser;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import javax.net.ssl.SSLException;

/**
 * StorageObject implementation for S3 using AWS SDK v2.
 * Supports full and range reads, metadata retrieval, and optional native async via S3AsyncClient.
 */
public final class S3StorageObject extends AbstractMeteredStorageObject {
    private static final Logger logger = LogManager.getLogger(S3StorageObject.class);

    // Real SDK chains here are 2-4 deep; this only stops a pathological one.
    private static final int MAX_CAUSE_DEPTH = 12;

    /** Scope key for the async-read retry token bucket; one bucket per {@link RetryStrategy} instance. */
    private static final String ASYNC_READ_RETRY_SCOPE = "s3-async-read";
    /**
     * Token-bucket scope for blocking {@code newStream} GETs. The sync {@link S3Client} still
     * has Standard retries (list/head share that client). This loop retries after the SDK
     * gives up and polls {@link #closed} between attempts. {@link AbortRegisteringHttpClient}
     * refuses new executes once closed so a nested SDK retry cannot hang after abort.
     */
    private static final String STREAMING_GET_RETRY_SCOPE = "s3-streaming-get";

    private volatile S3Client s3Client;
    private volatile S3AsyncClient s3AsyncClient;
    /** Non-null when this object is owned by a provider that resolves per-bucket region. */
    private S3StorageProvider owner;
    private final RetryStrategy asyncRetryStrategy;
    private final StorageIdentity storageIdentity;
    private final String bucket;
    private final String key;
    private final StoragePath path;

    private volatile Long cachedLength;
    private volatile Instant cachedLastModified;
    private volatile Boolean cachedExists;
    /** First strong ETag returned by a GET; sent as If-Match on later GETs and reported as {@link #contentGeneration()}. */
    private final AtomicReference<String> pinnedEtag = new AtomicReference<>();
    /** Strong ETag of the HEAD that a probe fell back to. It is the version the probe saw, and it does not pin. */
    private volatile String probedEtag;
    /** Some S3-compatible stores do not implement If-Match on GET; validate each response ETag instead. */
    private volatile boolean ifMatchUnsupported;
    /** Set by {@link #close()}; in-flight {@link #newStream} must not start or continue a GET. */
    private final AtomicBoolean closed = new AtomicBoolean();
    /**
     * Apache executes and live GET streams. {@link #close()} aborts every handle so a hung
     * {@code getObject} or a truncated body drops the socket instead of draining.
     */
    private final Set<Abortable> inFlightAborts = ConcurrentHashMap.newKeySet();
    /**
     * Threads blocked in {@code S3Client.getObject} register Apache executes here via
     * {@link AbortRegisteringHttpClient}. {@code null} outside a tracked GET.
     */
    static final ThreadLocal<Set<Abortable>> HTTP_ABORT_SINK = new ThreadLocal<>();
    static final ThreadLocal<AtomicBoolean> HTTP_ABORT_CLOSED = new ThreadLocal<>();
    /**
     * Executes registered by this thread's {@code getObject}. {@link #trackedSyncGet} removes them
     * after the SDK returns so they cover error-body reads without leaking past {@link #wrapLiveGet}.
     */
    static final ThreadLocal<Set<Abortable>> HTTP_ABORT_EXECUTES = new ThreadLocal<>();

    static Set<Abortable> httpAbortSink() {
        return HTTP_ABORT_SINK.get();
    }

    static Set<Abortable> httpAbortExecutes() {
        return HTTP_ABORT_EXECUTES.get();
    }

    static boolean httpAbortClosed() {
        AtomicBoolean flag = HTTP_ABORT_CLOSED.get();
        return flag != null && flag.get();
    }

    // Retries: blocking newStream uses the sync Apache S3Client (Standard retries, shared with
    // list/head — SDK 2.31 has no per-GetObject retry off switch). awaitGetObject is a second
    // Standard loop that polls closed. Abort-if-closed fails SDK retries after close() without a
    // new socket. The async client is doNotRetry; readBytesAsync drives asyncRetryStrategy itself
    // so every attempt gets a fresh CrossRegionAwareResponseTransformer. See
    // KnownLengthAsyncResponseTransformer's javadoc. RetryableStorageObject adds cross-provider
    // resume on top.

    S3StorageObject(S3Client s3Client, String bucket, String key, StoragePath path) {
        this(s3Client, null, null, bucket, key, path);
    }

    /**
     * Creates an object whose identity is equal only to itself, so it never shares footer-cache entries.
     * Package-private so callers outside this package cannot build an object that never shares a cache
     * scope. {@link S3StorageProvider} uses the {@link StorageIdentity}-taking constructors.
     */
    S3StorageObject(
        S3Client s3Client,
        S3AsyncClient s3AsyncClient,
        RetryStrategy asyncRetryStrategy,
        String bucket,
        String key,
        StoragePath path
    ) {
        this(s3Client, s3AsyncClient, asyncRetryStrategy, StorageIdentity.unique(), bucket, key, path);
    }

    public S3StorageObject(
        S3Client s3Client,
        S3AsyncClient s3AsyncClient,
        RetryStrategy asyncRetryStrategy,
        StorageIdentity storageIdentity,
        String bucket,
        String key,
        StoragePath path
    ) {
        if (storageIdentity == null) {
            throw new IllegalArgumentException("storageIdentity cannot be null");
        }
        if (s3Client == null) {
            throw new IllegalArgumentException("s3Client cannot be null");
        }
        if (s3AsyncClient != null && asyncRetryStrategy == null) {
            throw new IllegalArgumentException("asyncRetryStrategy is required when an async client is provided");
        }
        if (bucket == null || bucket.isEmpty()) {
            throw new IllegalArgumentException("bucket cannot be null or empty");
        }
        if (key == null) {
            throw new IllegalArgumentException("key cannot be null");
        }
        if (path == null) {
            throw new IllegalArgumentException("path cannot be null");
        }
        this.s3Client = s3Client;
        this.s3AsyncClient = s3AsyncClient;
        this.asyncRetryStrategy = asyncRetryStrategy;
        this.storageIdentity = storageIdentity;
        this.bucket = bucket;
        this.key = key;
        this.path = path;
    }

    void ownedBy(S3StorageProvider owner) {
        this.owner = owner;
    }

    private void ensureClients() throws IOException {
        if (owner == null) {
            return;
        }
        BucketRegionResolver.ClientPair pair = owner.clientsFor(bucket);
        s3Client = pair.sync();
        s3AsyncClient = pair.async();
    }

    private static boolean isActionableWrongRegion(Throwable cause) {
        if (BucketRegionResolver.isWrongRegion(cause) == false) {
            return false;
        }
        S3Exception s3 = BucketRegionResolver.s3Exception(cause);
        return s3 != null && (s3.statusCode() == 301 || BucketRegionResolver.observedRegion(cause) != null);
    }

    private boolean canHealWrongRegion(Throwable cause) {
        return owner != null && owner.discoversRegion() && BucketRegionResolver.isWrongRegion(cause);
    }

    private boolean canHealWrongRegion(Throwable cause, AsyncReadHandle handle) {
        return canHealWrongRegion(cause) && handle.markWrongRegionHealed();
    }

    private void applyWrongRegionHeal(Throwable cause) throws IOException {
        String observed = BucketRegionResolver.observedRegion(cause);
        owner.invalidateBucketRegion(bucket, observed);
        if (observed != null && observed.isEmpty() == false) {
            owner.rememberBucketRegion(bucket, observed);
        }
        ensureClients();
    }

    S3StorageObject(S3Client s3Client, String bucket, String key, StoragePath path, long length) {
        this(s3Client, bucket, key, path);
        this.cachedLength = length;
    }

    S3StorageObject(
        S3Client s3Client,
        S3AsyncClient s3AsyncClient,
        RetryStrategy asyncRetryStrategy,
        String bucket,
        String key,
        StoragePath path,
        long length
    ) {
        this(s3Client, s3AsyncClient, asyncRetryStrategy, bucket, key, path);
        this.cachedLength = length;
    }

    public S3StorageObject(
        S3Client s3Client,
        S3AsyncClient s3AsyncClient,
        RetryStrategy asyncRetryStrategy,
        StorageIdentity storageIdentity,
        String bucket,
        String key,
        StoragePath path,
        long length
    ) {
        this(s3Client, s3AsyncClient, asyncRetryStrategy, storageIdentity, bucket, key, path);
        this.cachedLength = length;
    }

    S3StorageObject(S3Client s3Client, String bucket, String key, StoragePath path, long length, Instant lastModified) {
        this(s3Client, bucket, key, path, length);
        this.cachedLastModified = lastModified;
    }

    S3StorageObject(
        S3Client s3Client,
        S3AsyncClient s3AsyncClient,
        RetryStrategy asyncRetryStrategy,
        String bucket,
        String key,
        StoragePath path,
        long length,
        Instant lastModified
    ) {
        this(s3Client, s3AsyncClient, asyncRetryStrategy, bucket, key, path, length);
        this.cachedLastModified = lastModified;
    }

    public S3StorageObject(
        S3Client s3Client,
        S3AsyncClient s3AsyncClient,
        RetryStrategy asyncRetryStrategy,
        StorageIdentity storageIdentity,
        String bucket,
        String key,
        StoragePath path,
        long length,
        Instant lastModified
    ) {
        this(s3Client, s3AsyncClient, asyncRetryStrategy, storageIdentity, bucket, key, path, length);
        this.cachedLastModified = lastModified;
    }

    @Override
    public InputStream newStream() throws IOException {
        long startNanos = System.nanoTime();
        try {
            ensureClients();
            GetObjectRequest.Builder request = GetObjectRequest.builder().bucket(bucket).key(key);
            ResponseInputStream<GetObjectResponse> response = getObjectHealed(request);
            GetObjectResponse metadata = response.response();
            observeResponse(metadata, 0L, false);
            // Wrap so a transient fault DURING the read surfaces as a typed ExternalUnavailableException the
            // resume loop can act on; the SDK throws a raw (unchecked) S3Exception/SdkException mid-body.
            // contentLength of this response body (or -1 if unknown) so close() can abort a large leftover.
            // Metered publishes delivered-to-caller. Apache close() of a small leftover drains and
            // credits those bytes; abort skips leftover.
            long expectedLength = contentLengthOrUnknown(metadata);
            return metered(typingStream(response, expectedLength));
        } catch (Exception e) {
            throw throwReadFailure("Failed to read object from", e);
        } finally {
            counters.addRequest(System.nanoTime() - startNanos, 0L);
        }
    }

    /**
     * Maps a failure from the S3 client into the exception to surface to ES|QL. An already-typed
     * {@link ExternalUnavailableException} found anywhere in the cause chain is returned unchanged so its retry
     * and status signal is preserved. A retryable transport status (5xx/429) becomes an
     * {@link ExternalUnavailableException} (503 — the read may
     * succeed on retry). A closed HTTP client ({@code Connection pool shut down} / client-closed
     * {@link IllegalStateException}) is the same 503: the client is gone, not the object. An
     * {@link SdkClientException} whose <em>direct</em> cause is an {@link IOException},
     * {@link TimeoutException}, or Netty {@link ChannelException} is the same 503: the SDK never
     * got a response (Apache drop / Netty read timeout). Nested {@code SdkClientException}
     * (IMDS/STS), {@link UnknownHostException}, and {@link SSLException} stay client-class. Other
     * {@link IllegalStateException}s are returned as-is (HTTP 500 via classify) so a programming
     * error is not retried and is not disguised as a client 400. A circuit-breaker rejection is
     * returned as a {@link CircuitBreakingException} naming the path, wherever it sits in the cause
     * chain: the destination buffer for a native-async read is allocated inside the SDK's response
     * pipeline, so the SDK's retry stage wraps the trip in a status-neutral {@code SdkClientException} —
     * unwrapping it preserves the breaker's 429 so load shedding is not reported as a permanent
     * query error. Expired session tokens become {@link ExternalCredentialsExpiredException} (400)
     * so sibling GETs and prefetch fallback can fail fast. An archived object and a 403 become an
     * {@link ExternalClientException} whose remedy follows S3's error code and, for a 403 an IAM policy
     * refused, the action its message names; a missing object becomes one too. Any other failure becomes an
     * {@link IOException}, which the external source operator classifies as a client-class 400.
     * Returns the exception (never throws) so both the synchronous and async read paths can route it.
     */
    private Exception mapReadFailure(String context, Throwable cause) {
        if (cause instanceof ExternalObjectChangedException changed) {
            return changed;
        }
        if (cause instanceof CancellationException || cause instanceof TaskCancelledException) {
            return new TaskCancelledException("read cancelled");
        }
        if (ExceptionsHelper.unwrap(cause, TaskCancelledException.class) instanceof TaskCancelledException cancelled) {
            return cancelled;
        }
        CircuitBreakingException breakerTrip = unwrapBreakerTrip(cause, context, path.objectName());
        if (breakerTrip != null) {
            return breakerTrip;
        }
        ExternalUnavailableException unavailable = findUnavailable(cause);
        if (unavailable != null) {
            return unavailable;
        }
        if (cause instanceof S3Exception s3 && ExternalUnavailableException.isRetryableStatus(s3.statusCode())) {
            boolean throttling = ExternalUnavailableException.isThrottlingStatus(s3.statusCode());
            long retryAfterMs = 0L;
            if (throttling && s3.awsErrorDetails() != null && s3.awsErrorDetails().sdkHttpResponse() != null) {
                retryAfterMs = ExternalUnavailableException.parseRetryAfterMs(
                    s3.awsErrorDetails().sdkHttpResponse().firstMatchingHeader("Retry-After").orElse(null)
                );
            }
            return new ExternalUnavailableException(
                throttling
                    ? ExternalUnavailableException.Condition.STORE_THROTTLED
                    : ExternalUnavailableException.Condition.STORE_UNAVAILABLE,
                path,
                "HTTP " + s3.statusCode(),
                "",
                throttling,
                retryAfterMs,
                cause
            );
        }
        if (cause instanceof S3Exception precondition && precondition.statusCode() == 412) {
            return new ExternalObjectChangedException(path, cause);
        }
        if (cause instanceof S3Exception clockSkew
            && clockSkew.awsErrorDetails() != null
            && "RequestTimeTooSkewed".equals(clockSkew.awsErrorDetails().errorCode())) {
            return new ExternalClientException(ExternalClientException.Condition.CLOCK_SKEW, path, "", "");
        }
        ExternalCredentialsExpiredException expired = S3FailureDetail.expired(cause, "reading object");
        if (expired != null) {
            return expired;
        }
        if (cause instanceof S3Exception archived && S3FailureDetail.isArchived(archived)) {
            String tier = S3FailureDetail.archivedTier(archived);
            return new ExternalClientException(
                ExternalClientException.Condition.OBJECT_ARCHIVED,
                path,
                S3FailureDetail.of(archived),
                S3FailureDetail.archivedRemedy(tier),
                cause
            );
        }
        if (isActionableWrongRegion(cause)) {
            String region = BucketRegionResolver.observedRegion(cause);
            String detail = cause instanceof S3Exception s3 && s3.statusCode() == 301
                ? "HTTP 301 PermanentRedirect"
                : S3FailureDetail.of(cause);
            return new ExternalClientException(
                ExternalClientException.Condition.ACCESS_DENIED,
                path,
                detail,
                BucketRegionResolver.wrongRegionRemedy(bucket, region),
                cause
            );
        }
        if (cause instanceof S3Exception denied && denied.statusCode() == 403) {
            // Follows the listing-403 wording in S3StorageProvider: name what was refused, then what to change.
            // The storage object does not know the data source's auth mode, so no remedy names a setting.
            return new ExternalClientException(
                ExternalClientException.Condition.ACCESS_DENIED,
                path,
                S3FailureDetail.of(denied),
                accessDeniedRemedy(denied),
                cause
            );
        }
        if (isMissingObject(cause)) {
            return new ExternalClientException(ExternalClientException.Condition.OBJECT_NOT_FOUND, path, "", "", cause);
        }
        if (isClosedClient(cause)) {
            logger.debug("S3 client closed during read for [{}]", path.objectName(), cause);
            return new ExternalUnavailableException(
                ExternalUnavailableException.Condition.STORE_UNAVAILABLE,
                path,
                S3FailureDetail.of(cause),
                "",
                false,
                0L
            );
        }
        if (isSdkClientTransportFailure(cause)) {
            logger.debug("S3 transport failure reading [{}]", path.objectName(), cause);
            return new ExternalUnavailableException(
                ExternalUnavailableException.Condition.STORE_UNAVAILABLE,
                path,
                S3FailureDetail.of(cause),
                "",
                false,
                0L
            );
        }
        if (cause instanceof IllegalStateException ise) {
            return ise;
        }
        logger.debug("Unrecognized read failure for [{}]", path.objectName(), cause);
        return new IOException(context + ": " + S3FailureDetail.of(cause), cause);
    }

    /**
     * A missing object, not a missing bucket. {@link NoSuchKeyException}, a 404 whose error code is
     * {@code NoSuchKey}, or a bodyless 404 (fixtures and gateways that omit the XML error) are a gone key.
     * {@code NoSuchBucket} is a different 404 and must not start stale-listing recovery.
     */
    private static boolean isMissingObject(Throwable cause) {
        if (cause instanceof NoSuchKeyException) {
            return true;
        }
        if (cause instanceof S3Exception missing && missing.statusCode() == 404) {
            if (missing.awsErrorDetails() == null) {
                return true;
            }
            String code = missing.awsErrorDetails().errorCode();
            return code == null || code.isEmpty() || "NoSuchKey".equals(code);
        }
        return false;
    }

    /**
     * What to change for a 403, from what S3 said: the action an IAM denial names (a {@code kms:} one meaning the object
     * is encrypted with a key the principal cannot use), credentials S3 did not accept, or neither -- the fallback for
     * every auth mode, {@code anonymous} included. Never repeats the principal or resource ARNs from the store's message.
     */
    private static String accessDeniedRemedy(S3Exception denied) {
        String action = S3FailureDetail.deniedAction(denied);
        if (action != null) {
            String refused = "The data source's principal is not authorized to perform [" + action + "]";
            return action.startsWith("kms:")
                ? refused
                    + ": the object is encrypted with a KMS key that principal cannot use. Allow it on that key for that principal, "
                    + "and check that no policy explicitly denies it."
                : refused + ". Allow it for that principal, and check that no policy explicitly denies it.";
        }
        if (S3FailureDetail.isCredentialsRejected(denied)) {
            return "The store did not accept the credentials the data source is configured with. Verify them.";
        }
        return "Verify that the data source is allowed to read this object with the credentials it is configured with, "
            + "or anonymously if it has none.";
    }

    /**
     * The first {@link ExternalUnavailableException} in {@code cause}'s chain, or {@code null} if there is none.
     * The whole chain is walked rather than only the top type inspected because a failure our own code typed — the
     * body length mismatches raised by {@link KnownLengthAsyncResponseTransformer} — can come back from the SDK
     * wrapped in one or more of its own exceptions. A top-only check would miss those and let them fall through to
     * the client-class 400 arm, which is the give-up-without-retrying this mapping exists to prevent.
     */
    private static ExternalUnavailableException findUnavailable(Throwable cause) {
        Throwable current = cause;
        for (int depth = 0; depth < MAX_CAUSE_DEPTH && current != null; depth++) {
            if (current instanceof ExternalUnavailableException eue) {
                return eue;
            }
            Throwable next = current.getCause();
            if (next == null || next == current) {
                break;
            }
            current = next;
        }
        return null;
    }

    private static boolean isClosedClient(Throwable cause) {
        Throwable current = cause;
        for (int depth = 0; depth < MAX_CAUSE_DEPTH && current != null; depth++) {
            if (current instanceof IllegalStateException) {
                String message = current.getMessage();
                if (message != null) {
                    String lower = message.toLowerCase(Locale.ROOT);
                    if (lower.contains("pool shut down") || lower.contains("client is closed")) {
                        return true;
                    }
                }
            }
            Throwable next = current.getCause();
            if (next == null || next == current) {
                break;
            }
            current = next;
        }
        return false;
    }

    /**
     * Direct cause of the first {@link SdkClientException} is an {@link IOException},
     * {@link TimeoutException}, or Netty {@link ChannelException} (Apache no-response, Netty
     * {@code ReadTimeoutException}). Nested {@code SdkClientException} is the IMDS/STS credential
     * chain, not a dropped GET. {@link UnknownHostException} and {@link SSLException} stay
     * client-class.
     */
    static boolean isSdkClientTransportFailure(Throwable cause) {
        Throwable sdk = ExceptionsHelper.unwrap(cause, SdkClientException.class);
        if (sdk == null) {
            return false;
        }
        Throwable below = sdk.getCause();
        if (below == null) {
            return false;
        }
        if (ExceptionsHelper.unwrap(below, UnknownHostException.class) != null
            || ExceptionsHelper.unwrap(below, SSLException.class) != null) {
            return false;
        }
        return below instanceof IOException || below instanceof TimeoutException || below instanceof ChannelException;
    }

    /**
     * Synchronous-path bridge for {@link #mapReadFailure}: rethrows the mapped exception. The return
     * type lets callers write {@code throw throwReadFailure(...)} so the compiler sees an exit.
     */
    private RuntimeException throwReadFailure(String context, Throwable cause) throws IOException {
        Exception mapped = mapReadFailure(context, cause);
        if (mapped instanceof RuntimeException re) {
            throw re;
        }
        throw (IOException) mapped;
    }

    @Override
    public long knownLength() {
        return cachedLength != null ? cachedLength : READ_TO_END;
    }

    @Override
    public String contentGeneration() {
        return pinnedEtag.get();
    }

    /**
     * The pin. A HEAD's ETag is not used here: it is the current version when the HEAD ran, and reads of this object
     * are not conditional on it, so an overwrite before the first GET would pair the old footer with the new bytes.
     * A metadata call reports its HEAD's ETag on its {@link StorageEntry} instead, and that seeds the pin when used.
     */
    @Override
    @Nullable
    public String version() {
        return pinnedEtag.get();
    }

    /** The version the existence probe saw: the HEAD's ETag when the probe fell back to a HEAD, otherwise the pin. */
    @Override
    @Nullable
    public String probedVersion() {
        String etag = probedEtag;
        return etag != null ? etag : super.probedVersion();
    }

    /**
     * Issues GET, sending If-Match of the first strong ETag on later opens. A store that answers
     * {@code NotImplemented} does not support If-Match on GET: one unconditioned retry is allowed,
     * but its response and every later response must carry the pinned ETag.
     */
    private ResponseInputStream<GetObjectResponse> getObjectHealed(GetObjectRequest.Builder builder) {
        try {
            return getObject(builder);
        } catch (RuntimeException e) {
            if (canHealWrongRegion(e) == false) {
                throw e;
            }
            try {
                applyWrongRegionHeal(e);
            } catch (IOException ioe) {
                throw new UncheckedIOException(ioe);
            }
            return getObject(builder);
        }
    }

    private HeadObjectResponse headObjectHealed() {
        HeadObjectRequest request = HeadObjectRequest.builder().bucket(bucket).key(key).build();
        try {
            try (StorageRequestGate.PhysicalRequest ignoredGate = StorageRequestGate.enterPhysicalRequest()) {
                return s3Client.headObject(request);
            }
        } catch (RuntimeException e) {
            if (canHealWrongRegion(e) == false) {
                throw e;
            }
            try {
                applyWrongRegionHeal(e);
            } catch (IOException ioe) {
                throw new UncheckedIOException(ioe);
            }
            try (StorageRequestGate.PhysicalRequest ignoredGate = StorageRequestGate.enterPhysicalRequest()) {
                return s3Client.headObject(request);
            }
        }
    }

    private ResponseInputStream<GetObjectResponse> getObject(GetObjectRequest.Builder builder) {
        boolean sentIfMatch = applyIfMatch(builder);
        GetObjectRequest request = builder.build();
        try {
            return validateGeneration(awaitGetObject(request));
        } catch (S3Exception e) {
            if (sentIfMatch && isIfMatchUnsupported(e)) {
                ifMatchUnsupported = true;
                logger.debug("S3 If-Match not implemented for [{}]; validating response ETags instead", path);
                return validateGeneration(awaitGetObject(unpinned(request)));
            }
            throw e;
        }
    }

    /**
     * Issues GET on the sync Apache client. {@link #close()} aborts the in-flight Apache request
     * (headers) or the live stream (body).
     */
    private ResponseInputStream<GetObjectResponse> awaitGetObject(GetObjectRequest request) {
        if (isOpenCancelled()) {
            throw new CancellationException("read cancelled");
        }
        if (asyncRetryStrategy == null) {
            return trackedSyncGet(request);
        }
        RetryToken token;
        try {
            token = asyncRetryStrategy.acquireInitialToken(AcquireInitialTokenRequest.create(STREAMING_GET_RETRY_SCOPE)).token();
        } catch (Exception e) {
            return trackedSyncGet(request);
        }
        for (;;) {
            if (isOpenCancelled()) {
                throw new CancellationException("read cancelled");
            }
            ResponseInputStream<GetObjectResponse> stream;
            try {
                stream = trackedSyncGet(request);
            } catch (RuntimeException e) {
                Throwable unwrapped = unwrapCompletionWrappers(e);
                if (unwrapped instanceof CancellationException cancelled) {
                    throw cancelled;
                }
                if (ExceptionsHelper.unwrap(e, TaskCancelledException.class) instanceof TaskCancelledException taskCancelled) {
                    throw taskCancelled;
                }
                if (isOpenCancelled()) {
                    throw new CancellationException("read cancelled");
                }
                RefreshRetryTokenResponse refresh;
                try {
                    refresh = asyncRetryStrategy.refreshRetryToken(
                        RefreshRetryTokenRequest.builder()
                            .token(token)
                            .failure(asSdkException(e))
                            .suggestedDelay(retryAfterDelay(e))
                            .build()
                    );
                } catch (Exception giveUp) {
                    if (unwrapped instanceof RuntimeException runtime) {
                        throw runtime;
                    }
                    throw e;
                }
                token = refresh.token();
                Duration delay = refresh.delay();
                if (delay.isPositive()) {
                    sleepUntilClosedOrDelay(delay);
                }
                continue;
            }
            try {
                asyncRetryStrategy.recordSuccess(RecordSuccessRequest.create(token));
            } catch (RuntimeException e) {
                stream.abort();
                throw e;
            }
            return stream;
        }
    }

    /** Parks for {@code delay} but returns as soon as {@link #close()} or query cancel. */
    private void sleepUntilClosedOrDelay(Duration delay) {
        long deadlineNanos = System.nanoTime() + delay.toNanos();
        while (isOpenCancelled() == false && System.nanoTime() < deadlineNanos) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMs <= 0) {
                return;
            }
            try {
                Thread.sleep(Math.min(50L, remainingMs));
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new CancellationException("read cancelled");
            }
        }
        if (isOpenCancelled()) {
            throw new CancellationException("read cancelled");
        }
    }

    private boolean isOpenCancelled() {
        return closed.get() || StorageRetryCancellation.isCancelled();
    }

    /**
     * One Apache GET. Registers an unpark handle (unit tests) and the HTTP execute
     * ({@link AbortRegisteringHttpClient}) so {@link #close()} unblocks a hung open, then wraps
     * the returned stream so abort/close drops the socket.
     */
    private ResponseInputStream<GetObjectResponse> trackedSyncGet(GetObjectRequest request) {
        Thread waiter = Thread.currentThread();
        Abortable unpark = () -> LockSupport.unpark(waiter);
        inFlightAborts.add(unpark);
        Set<Abortable> executes = ConcurrentHashMap.newKeySet();
        HTTP_ABORT_SINK.set(inFlightAborts);
        HTTP_ABORT_CLOSED.set(closed);
        HTTP_ABORT_EXECUTES.set(executes);
        try {
            if (isOpenCancelled()) {
                throw new CancellationException("read cancelled");
            }
            ResponseInputStream<GetObjectResponse> in;
            try (StorageRequestGate.PhysicalRequest ignoredGate = StorageRequestGate.enterPhysicalRequest()) {
                in = s3Client.getObject(request);
            }
            if (isOpenCancelled()) {
                abortQuietly(in);
                throw new CancellationException("read cancelled");
            }
            return wrapLiveGet(in);
        } finally {
            inFlightAborts.removeAll(executes);
            inFlightAborts.remove(unpark);
            HTTP_ABORT_SINK.remove();
            HTTP_ABORT_CLOSED.remove();
            HTTP_ABORT_EXECUTES.remove();
        }
    }

    private ResponseInputStream<GetObjectResponse> wrapLiveGet(ResponseInputStream<GetObjectResponse> in) {
        AtomicBoolean dropped = new AtomicBoolean();
        Abortable drop = new Abortable() {
            @Override
            public void abort() {
                if (dropped.compareAndSet(false, true) == false) {
                    return;
                }
                inFlightAborts.remove(this);
                abortQuietly(in);
            }
        };
        inFlightAborts.add(drop);
        if (closed.get()) {
            drop.abort();
            throw new CancellationException("read cancelled");
        }
        FilterInputStream tracking = new FilterInputStream(in) {
            @Override
            public void close() throws IOException {
                if (dropped.get()) {
                    return;
                }
                try {
                    in.close();
                } finally {
                    if (dropped.compareAndSet(false, true)) {
                        inFlightAborts.remove(drop);
                    }
                }
            }
        };
        return new ResponseInputStream<>(in.response(), AbortableInputStream.create(tracking, drop));
    }

    private static void abortQuietly(ResponseInputStream<GetObjectResponse> in) {
        try {
            in.abort();
        } catch (RuntimeException ignored) {
            // Best-effort drop of a GET the reader already abandoned.
        }
    }

    private boolean applyIfMatch(GetObjectRequest.Builder builder) {
        String etag = pinnedEtag.get();
        if (ifMatchUnsupported || etag == null) {
            return false;
        }
        builder.ifMatch(etag);
        return true;
    }

    private static GetObjectRequest unpinned(GetObjectRequest pinned) {
        GetObjectRequest.Builder builder = GetObjectRequest.builder().bucket(pinned.bucket()).key(pinned.key());
        if (pinned.range() != null) {
            builder.range(pinned.range());
        }
        return builder.build();
    }

    /**
     * True only for the store-does-not-implement-If-Match answer. Deliberately not "any 400": a
     * malformed range, a bad request signature, or an invalid argument are also 400s, and unpinning
     * on those would silently drop the generation pin for the rest of the query and retry the same
     * request unpinned. {@code NotImplemented} is the S3 API's own "this server lacks the feature"
     * code; AWS itself answers a genuine If-Match mismatch with 412, handled in {@link #mapReadFailure}.
     */
    private static boolean isIfMatchUnsupported(Throwable cause) {
        if (cause instanceof S3Exception s3 && s3.awsErrorDetails() != null) {
            return "NotImplemented".equals(s3.awsErrorDetails().errorCode());
        }
        return false;
    }

    private void observeResponse(GetObjectResponse metadata, long position, boolean closedRange) {
        Long total = ContentRangeParser.parseTotalLength(metadata.contentRange());
        if (total != null) {
            cachedLength = total;
        } else if (closedRange == false && position == 0 && metadata.contentLength() != null) {
            cachedLength = metadata.contentLength();
        }
        if (cachedLastModified == null && metadata.lastModified() != null) {
            cachedLastModified = metadata.lastModified();
        }
    }

    private void observeEtag(String etag) {
        String current = pinnedEtag.get();
        if (etag == null || etag.isBlank() || isStrongEtag(etag) == false) {
            if (current != null) {
                throw new ExternalObjectChangedException(path);
            }
            return;
        }
        if (current == null) {
            if (pinnedEtag.compareAndSet(null, etag)) {
                return;
            }
            current = pinnedEtag.get();
        }
        if (current.equals(etag) == false) {
            throw new ExternalObjectChangedException(path);
        }
    }

    /**
     * Validates the response generation before exposing its body. This also closes the race between
     * concurrent first reads: exactly one ETag wins the pin and a response from another generation is aborted.
     */
    private ResponseInputStream<GetObjectResponse> validateGeneration(ResponseInputStream<GetObjectResponse> response) {
        try {
            observeEtag(response.response().eTag());
            return response;
        } catch (RuntimeException e) {
            response.abort();
            throw e;
        }
    }

    /** Weak ETags ({@code W/"..."}) are not byte-for-byte identifiers, so they are never used as a pin. */
    private static boolean isStrongEtag(String etag) {
        return etag.regionMatches(true, 0, "W/", 0, 2) == false;
    }

    /** Response body length, or -1 if Content-Length is missing (close() then aborts). */
    private static long contentLengthOrUnknown(GetObjectResponse metadata) {
        return metadata.contentLength() != null ? metadata.contentLength() : -1L;
    }

    private TransientTypingInputStream typingStream(InputStream response, long expectedLength) {
        return new TransientTypingInputStream(response, path, expectedLength, leftover -> {
            if (leftover > 0) {
                counters.publishDrainedBytes(leftover);
            }
        });
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        if (position < 0) {
            throw new IllegalArgumentException("position must be non-negative, got: " + position);
        }
        boolean toEnd = length == READ_TO_END;
        if (toEnd == false && length <= 0) {
            throw new IllegalArgumentException("length must be positive or READ_TO_END, got: " + length);
        }

        // READ_TO_END -> open-ended "bytes=position-" (no up-front length() lookup); otherwise a closed range.
        String rangeHeader = toEnd ? Strings.format("bytes=%d-", position) : Strings.format("bytes=%d-%d", position, position + length - 1);

        long startNanos = System.nanoTime();
        try {
            ensureClients();
            GetObjectRequest.Builder request = GetObjectRequest.builder().bucket(bucket).key(key).range(rangeHeader);
            ResponseInputStream<GetObjectResponse> response = getObjectHealed(request);
            GetObjectResponse metadata = response.response();
            observeResponse(metadata, position, toEnd == false);
            // contentLength of this response body (the range size), or -1 if unknown.
            // Metered publishes delivered-to-caller. Apache close() of a small leftover drains
            // and credits those bytes; abort skips leftover.
            long expectedLength = contentLengthOrUnknown(metadata);
            return metered(typingStream(response, expectedLength));
        } catch (Exception e) {
            if ((toEnd || position == 0L) && e instanceof S3Exception s3e && s3e.statusCode() == 416) {
                // Open-ended read past the end, or a closed range that starts at byte 0 of an empty object.
                // A closed range that starts later and is refused is still a failure.
                if (position == 0L) {
                    recordEmptyObject();
                }
                return InputStream.nullInputStream();
            }
            throw throwReadFailure("Range request failed for", e);
        } finally {
            counters.addRequest(System.nanoTime() - startNanos, 0L);
        }
    }

    @Override
    public long length() throws IOException {
        if (cachedLength == null) {
            probeObject();
        }
        if (cachedExists != null && cachedExists == false) {
            throw new ExternalClientException(ExternalClientException.Condition.OBJECT_NOT_FOUND, path, "", "");
        }
        return cachedLength;
    }

    @Override
    public Instant lastModified() throws IOException {
        if (cachedLastModified == null && cachedExists == null) {
            probeObject();
        }
        if (cachedExists != null && cachedExists == false) {
            throw new ExternalClientException(ExternalClientException.Condition.OBJECT_NOT_FOUND, path, "", "");
        }
        return cachedLastModified;
    }

    @Override
    public boolean exists() throws IOException {
        if (cachedExists == null) {
            probeObject();
        }
        return cachedExists;
    }

    @Override
    public void close() {
        closed.set(true);
        for (Abortable abortable : inFlightAborts) {
            try {
                abortable.abort();
            } catch (RuntimeException ignored) {
                // Best-effort: a failed abort must not hide the rest.
            }
        }
        inFlightAborts.clear();
    }

    @Override
    public StoragePath path() {
        return path;
    }

    /**
     * Fills the cached existence, length and modification time from one request, and latches the generation
     * into {@code pinnedEtag} for later ranged reads to validate against. A range GET rather than
     * {@code HeadObject} because only the GET can establish that pin.
     */
    private void probeObject() throws IOException {
        try {
            ensureClients();
            // Size discovery for the read path: folding it into a GET lets exists() and length() on one object
            // cost a single request. bytes=0-0 rather than a suffix range: the Content-Range total is the same.
            GetObjectRequest.Builder request = GetObjectRequest.builder().bucket(bucket).key(key).range("bytes=0-0");
            try (var response = getObjectHealed(request)) {
                // Drain the 1-byte body so the HTTP connection returns to the pool
                // instead of being aborted on close.
                byte[] drained = response.readAllBytes();
                ExternalPlanningIo.addMetadataGet(drained.length);
                GetObjectResponse metadata = response.response();
                cachedExists = true;
                observeResponse(metadata, 0L, true);
                if (cachedLength != null) {
                    return;
                }
            }
            // Content-Range missing (unexpected for S3) — fall back to HEAD for length
            probeObjectViaHead();
        } catch (NoSuchKeyException e) {
            ExternalPlanningIo.addMetadataGet(0);
            setNotFound();
        } catch (S3Exception e) {
            ExternalPlanningIo.addMetadataGet(0);
            Exception mapped = mapReadFailure("Failed to read object metadata for", e);
            if (mapped instanceof ExternalCredentialsExpiredException expired) {
                throw expired;
            }
            if (mapped instanceof ExternalClientException archived
                && archived.condition() == ExternalClientException.Condition.OBJECT_ARCHIVED) {
                // S3 refuses every GET shape on an archived object, so no other GET shape would answer either.
                throw archived;
            }
            if (e.statusCode() == 416) {
                recordEmptyObject();
            } else if (e.statusCode() == 403 || e.statusCode() == 429 || e.statusCode() == 503) {
                // Denied or throttled: do not issue a second request (HeadObject) against a store that refused
                // or asked us to back off.
                throw throwReadFailure("Failed to read object metadata for", e);
            } else {
                probeObjectViaHead();
            }
        } catch (TaskCancelledException e) {
            throw e;
        } catch (Exception e) {
            if (ExceptionsHelper.unwrap(e, TaskCancelledException.class) instanceof TaskCancelledException cancelled) {
                throw cancelled;
            }
            ExternalPlanningIo.addMetadataGet(0);
            throw throwReadFailure("Failed to read object metadata for", e);
        }
    }

    /**
     * The object's length and modification time from a single {@code HeadObject}, for a caller that will not read
     * the object — {@link org.elasticsearch.xpack.esql.datasources.spi.StorageProvider#objectMetadata}.
     * <p>
     * Deliberately not {@link #probeObject}, which this leaves untouched: that path serves callers who go on to
     * read, so it uses a range GET and latches the generation in {@code pinnedEtag} for later ranged reads to
     * validate against. This one issues no range GET when the HEAD answers, so it latches nothing; on the
     * recovery path below it does, because the GET that recovers the error body latches the pin as any GET
     * does.
     */
    StorageEntry headObjectMetadata() throws IOException {
        ensureClients();
        HeadObjectResponse response;
        try {
            response = headObjectHealed();
        } catch (TaskCancelledException e) {
            throw e;
        } catch (Exception e) {
            if (ExceptionsHelper.unwrap(e, TaskCancelledException.class) instanceof TaskCancelledException cancelled) {
                throw cancelled;
            }
            ExternalPlanningIo.addMetadataGet(0);
            if (e instanceof S3Exception s3e
                && s3e.statusCode() >= 400
                && s3e.statusCode() < 500
                && s3e.statusCode() != 404
                && ExternalUnavailableException.isRetryableStatus(s3e.statusCode()) == false
                && S3FailureDetail.lacksErrorCode(s3e)) {
                // A HEAD carries no body, so no error code, and the conditions this layer distinguishes are read
                // from one. A range GET recovers it. 404 is excluded as a cost choice rather than for want of
                // anything to learn -- a GET can distinguish a missing key from a missing bucket, which a bodyless
                // HEAD cannot -- because not-found is already the whole answer the resolve needs. A retryable
                // status is excluded because the retry layer is about to ask again, and a second request per
                // attempt against a store that answered 429 is the opposite of what it asked for.
                probeObjectViaRangeGet();
                if (Boolean.FALSE.equals(cachedExists)) {
                    // The GET answered NoSuchKey, which probeObjectViaRangeGet records rather than throws. Without
                    // this the method returns length 0 and an EPOCH timestamp for an object that is not there, and
                    // the resolve path caches that as the file's metadata.
                    throw new ExternalClientException(ExternalClientException.Condition.OBJECT_NOT_FOUND, path, "", "");
                }
                return new StorageEntry(path, cachedLength, cachedLastModified, pinnedEtag.get());
            }
            throw throwReadFailure("Failed to read object metadata for", e);
        }

        // Reading the response happens outside the try: these throws are this method's own conclusions about a
        // successful HEAD, and a catch that re-mapped them would turn them into a read failure.
        ExternalPlanningIo.addMetadataGet(0);
        if (S3FailureDetail.isArchivedHeadResponse(response.storageClass(), response.archiveStatus(), response.restore())) {
            // A HEAD on an archived object succeeds and reports the state in headers, where a GET is refused with
            // InvalidObjectState. Without this the resolve accepts the object and the read fails later, with a
            // message that no longer says to restore it.
            throw new ExternalClientException(
                ExternalClientException.Condition.OBJECT_ARCHIVED,
                path,
                "",
                S3FailureDetail.archivedRemedy(S3FailureDetail.archivedTier(response.storageClass(), response.archiveStatus()))
            );
        }
        Long length = response.contentLength();
        if (length == null) {
            throw new IOException("Failed to determine external object size: HeadObject response carried no Content-Length");
        }
        return new StorageEntry(path, length, response.lastModified(), strongEtag(response.eTag()));
    }

    /**
     * Seeds the pin with the version a listing reported, before any request, so that the first GET is sent with
     * {@code If-Match} and an overwrite since the listing fails with {@link ExternalObjectChangedException} rather than
     * serving the new bytes under the old footer. Ignored for a null or weak ETag, and never replaces a pin already set.
     */
    void seedVersion(@Nullable String version) {
        String strong = strongEtag(version);
        if (strong != null) {
            pinnedEtag.compareAndSet(null, strong);
        }
    }

    /** The ETag as a version, or {@code null} when it is absent or weak: a weak ETag is not a byte-for-byte identifier. */
    @Nullable
    static String strongEtag(@Nullable String etag) {
        return etag != null && etag.isBlank() == false && isStrongEtag(etag) ? etag : null;
    }

    private void probeObjectViaHead() throws IOException {
        try {
            HeadObjectRequest request = HeadObjectRequest.builder().bucket(bucket).key(key).build();
            HeadObjectResponse response;
            try (StorageRequestGate.PhysicalRequest ignoredGate = StorageRequestGate.enterPhysicalRequest()) {
                response = s3Client.headObject(request);
            }
            ExternalPlanningIo.addMetadataGet(0);

            cachedExists = true;
            probedEtag = strongEtag(response.eTag());
            // HEAD is not a GET: it reports whatever generation is current, which is not necessarily the
            // one reads are pinned to. It must neither establish the pin nor overwrite the pinned
            // generation's size (already set by the GET that pinned it).
            String etag = pinnedEtag.get();
            if (etag == null || etag.equals(response.eTag())) {
                cachedLength = response.contentLength();
            }
            cachedLastModified = response.lastModified();
        } catch (NoSuchKeyException e) {
            setNotFound();
        } catch (TaskCancelledException e) {
            throw e;
        } catch (Exception e) {
            if (ExceptionsHelper.unwrap(e, TaskCancelledException.class) instanceof TaskCancelledException cancelled) {
                throw cancelled;
            }
            Exception mapped = mapReadFailure("HeadObject request failed for", e);
            if (mapped instanceof ExternalCredentialsExpiredException expired) {
                throw expired;
            }
            if (mapped instanceof ExternalClientException archived
                && archived.condition() == ExternalClientException.Condition.OBJECT_ARCHIVED) {
                // S3 refuses every GET shape on an archived object, so the 403 range-GET fallback below cannot succeed.
                throw archived;
            }
            if (e instanceof S3Exception s3e && s3e.statusCode() == 403) {
                // Not a retry of a denial: probeObject throws on its own 403, so only an unrelated GET failure
                // or a missing Content-Range reaches here.
                probeObjectViaRangeGet();
            } else {
                throw throwReadFailure("HeadObject request failed for", e);
            }
        }
    }

    private void probeObjectViaRangeGet() throws IOException {
        try {
            GetObjectRequest.Builder request = GetObjectRequest.builder().bucket(bucket).key(key).range("bytes=0-0");
            try (var response = getObjectHealed(request)) {
                byte[] drained = response.readAllBytes();
                GetObjectResponse metadata = response.response();
                ExternalPlanningIo.addMetadataGet(drained.length);
                cachedExists = true;
                observeResponse(metadata, 0L, true);
                if (cachedLength == null) {
                    throw new IOException("Failed to determine external object size: Content-Range header missing from range GET response");
                }
            }
        } catch (IOException | TaskCancelledException e) {
            throw e;
        } catch (Exception e) {
            if (ExceptionsHelper.unwrap(e, TaskCancelledException.class) instanceof TaskCancelledException cancelled) {
                throw cancelled;
            }
            if (e instanceof NoSuchKeyException) {
                setNotFound();
            } else if (e instanceof S3Exception s3e && s3e.statusCode() == 416) {
                recordEmptyObject();
            } else {
                throw throwReadFailure("Failed to get metadata for", e);
            }
        }
    }

    /**
     * What a 416 on a {@code bytes=0-0} range means: the object exists and is empty. A 416 is S3's answer, not a
     * failure to reach it, so either probe that sees one has finished successfully.
     * <p>
     * The response carries no timestamp, and {@code lastModified()} would otherwise return null for an object that
     * exists. EPOCH is sound for an empty one: the timestamp is a version token for content, and there is none.
     */
    private void recordEmptyObject() {
        cachedExists = true;
        cachedLength = 0L;
        cachedLastModified = Instant.EPOCH;
    }

    private void setNotFound() {
        cachedExists = false;
        cachedLength = 0L;
        cachedLastModified = null;
    }

    @Override
    public StorageIdentity storageIdentity() {
        return storageIdentity;
    }

    public String bucket() {
        return bucket;
    }

    public String key() {
        return key;
    }

    @Override
    public void readBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        startReadBytesAsync(position, length, factory, executor, listener);
    }

    @Override
    public Releasable startReadBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        counters.bindPlanningIo();
        if (position < 0) {
            listener.onFailure(new IllegalArgumentException("position must be non-negative, got: " + position));
            return () -> {};
        }
        if (length <= 0) {
            listener.onFailure(new IllegalArgumentException("length must be positive, got: " + length));
            return () -> {};
        }
        if (length > Integer.MAX_VALUE) {
            listener.onFailure(new IllegalArgumentException("length must fit in an int for async reads, got: " + length));
            return () -> {};
        }
        StorageRequestGate.AsyncGate asyncGate = StorageRequestGate.currentAsyncGate();
        if (owner != null && owner.discoversRegion() && owner.hasResolvedRegion(bucket) == false) {
            AsyncReadHandle handle = new AsyncReadHandle();
            // Complete this read on cancel without aborting the shared HeadBucket probe.
            handle.completeOnCancel(() -> listener.onFailure(new TaskCancelledException("read cancelled")));
            try {
                executor.execute(() -> {
                    if (handle.isCancelled()) {
                        return;
                    }
                    try (Releasable ignoredScope = asyncGate == null ? () -> {} : asyncGate.enterProbeScope()) {
                        ensureClients();
                    } catch (Exception e) {
                        if (handle.tryCompleteListener()) {
                            listener.onFailure(mapReadFailure("Failed to read object from", e));
                        }
                        return;
                    }
                    if (handle.isCancelled()) {
                        return;
                    }
                    handle.leaveBackoff();
                    startReadBytesAsyncWithClients(position, length, factory, executor, listener, handle, asyncGate);
                });
            } catch (RejectedExecutionException rejected) {
                listener.onFailure(mapReadFailure("Failed to read object from", rejected));
                return () -> {};
            }
            return handle::cancel;
        }
        try {
            ensureClients();
        } catch (Exception e) {
            listener.onFailure(mapReadFailure("Failed to read object from", e));
            return () -> {};
        }
        return startReadBytesAsyncWithClients(position, length, factory, executor, listener, null, asyncGate);
    }

    private Releasable startReadBytesAsyncWithClients(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        AsyncReadHandle existingHandle,
        @Nullable StorageRequestGate.AsyncGate asyncGate
    ) {
        if (s3AsyncClient == null) {
            // Must call super.readBytesAsync (the StorageObject default via AbstractMeteredStorageObject),
            // not super.startReadBytesAsync: this class's readBytesAsync delegates here, so the default
            // start would recurse until the stack overflows. StorageObject.super is illegal here because
            // this class does not implement StorageObject directly.
            super.readBytesAsync(position, length, factory, executor, listener);
            return () -> {};
        }

        long endPosition = position + length - 1;
        String rangeHeader = Strings.format("bytes=%d-%d", position, endPosition);

        GetObjectRequest.Builder requestBuilder = GetObjectRequest.builder().bucket(bucket).key(key).range(rangeHeader);
        boolean sentIfMatch = applyIfMatch(requestBuilder);
        GetObjectRequest request = requestBuilder.build();

        long startNanos = System.nanoTime();
        final RetryToken initialToken;
        final Duration initialDelay;
        try {
            var acquired = asyncRetryStrategy.acquireInitialToken(AcquireInitialTokenRequest.create(ASYNC_READ_RETRY_SCOPE));
            initialToken = acquired.token();
            initialDelay = acquired.delay();
        } catch (Exception e) {
            if (existingHandle == null || existingHandle.tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(mapReadFailure("Failed to read object from", e));
            }
            return existingHandle == null ? () -> {} : existingHandle::cancel;
        }
        AsyncReadHandle handle = existingHandle == null ? new AsyncReadHandle() : existingHandle;
        scheduleReadAttempt(initialDelay, request, (int) length, factory, executor, listener, initialToken, startNanos, handle, asyncGate);
        return handle::cancel;
    }

    /**
     * Cancellation handle for one logical async read spanning retry attempts: the {@link Releasable}
     * returned by {@link #startReadBytesAsync} aborts the in-flight SDK future, and an attempt that
     * would start after cancellation (a retry waiting out its backoff) completes the listener
     * without issuing another request or consuming retry budget.
     *
     * <p>During backoff, the delay future is stored in {@code inFlight} and a cancel callback is
     * armed. If {@link #cancel} fires before the timer expires, the callback completes the listener
     * immediately instead of waiting for the delay. A CAS on {@code listenerDone} ensures the
     * callback and the timer-fired path never both call the listener.
     */
    private static final class AsyncReadHandle {
        private final boolean speculative = StorageRetryCancellation.isSpeculativeRead();
        private volatile boolean cancelled;
        /** Guards exclusive delivery of the final listener callback. */
        private final AtomicBoolean listenerDone = new AtomicBoolean();
        /** The in-flight SDK future (during an active attempt) or the delay future (during backoff). */
        private final AtomicReference<CompletableFuture<?>> inFlight = new AtomicReference<>();
        /** Set while waiting in backoff; cleared before the next attempt starts. */
        private volatile Runnable cancelCallback;
        private final AtomicBoolean wrongRegionHealed = new AtomicBoolean();

        boolean markWrongRegionHealed() {
            return wrongRegionHealed.compareAndSet(false, true);
        }

        /**
         * Transitions into the backoff phase: stores the delay future so {@link #cancel} can
         * observe it, and arms the callback that completes the listener immediately if
         * {@link #cancel} fires before the timer expires.
         */
        void enterBackoff(CompletableFuture<?> delayFuture, Runnable onCancelled) {
            inFlight.set(delayFuture);
            completeOnCancel(onCancelled);
        }

        /**
         * Completes the listener on {@link #cancel} without aborting a future. Used while waiting
         * for the shared HeadBucket probe: other reads may need that probe, so cancel must not
         * interrupt it.
         */
        void completeOnCancel(Runnable onCancelled) {
            cancelCallback = onCancelled;
            if (cancelled) {
                fireCancelCallback();
            }
        }

        /** Called when the backoff timer has fired and the next attempt is about to start. */
        void leaveBackoff() {
            cancelCallback = null;
        }

        /**
         * Registers the in-flight SDK future for the current attempt. If {@link #cancel} was already
         * called, cancels the future immediately so the SDK layer sees the cancellation.
         */
        void register(CompletableFuture<?> future) {
            inFlight.set(future);
            if (cancelled) {
                FutureUtils.cancel(future);
            }
        }

        /**
         * Claims the right to complete the listener. Returns {@code true} iff this call is the
         * first; callers that receive {@code false} must not touch the listener.
         */
        boolean tryCompleteListener() {
            return listenerDone.compareAndSet(false, true);
        }

        void cancel() {
            cancelled = true;
            fireCancelCallback();
            FutureUtils.cancel(inFlight.get());
        }

        private void fireCancelCallback() {
            Runnable cb = cancelCallback;
            if (cb != null && tryCompleteListener()) {
                cancelCallback = null;
                cb.run();
            }
        }

        boolean isCancelled() {
            return cancelled;
        }
    }

    /**
     * Runs one {@code getObject} attempt. Retries are driven here — with AWS Standard semantics via
     * {@link #asyncRetryStrategy} — instead of inside the SDK, so that every attempt gets its own
     * {@link CrossRegionAwareResponseTransformer} (which in turn owns a fresh
     * {@link KnownLengthAsyncResponseTransformer}). The SDK reuses a single transformer across its
     * internal retry attempts, and a stale {@code exceptionOccurred} from a finished attempt (netty
     * notifies the response handler after the subscriber's terminal signal, and again on channel
     * teardown) cannot be attributed to an attempt, so a shared transformer could spuriously fail a
     * healthy retry and free its buffer mid-write. One wrapper per attempt removes that class of
     * race by construction; the async client is pinned to {@code doNotRetry} in
     * {@code S3StorageProvider}. Cross-region redirects ({@code S3CrossRegionAsyncClient}) are
     * handled inside the wrapper — see {@link CrossRegionAwareResponseTransformer}'s javadoc.
     * Trade-off vs SDK-internal retries: no clock-skew adjustment on retry, and the
     * {@code amz-sdk-request} attempt header always reads {@code attempt=1}.
     */
    private void readAttempt(
        GetObjectRequest request,
        int length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        RetryToken retryToken,
        long startNanos,
        AsyncReadHandle handle,
        @Nullable StorageRequestGate.AsyncGate asyncGate
    ) {
        if (handle.isCancelled()) {
            // The timer fired after cancel() was already called. If the cancel callback fired
            // (backoff case), the listener was already notified and tryCompleteListener returns false.
            // Otherwise (cancel between leaveBackoff and here), we notify now.
            if (handle.tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(new TaskCancelledException("read cancelled"));
            }
            return;
        }
        StorageRequestGate.AsyncAttempt attemptGate = asyncGate == null
            ? StorageRequestGate.AsyncAttempt.NOOP
            : asyncGate.tryEnterAttempt();
        if (attemptGate == null) {
            if (handle.tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(new TaskCancelledException("Warming budget exhausted"));
            }
            return;
        }
        try {
            // Use a custom transformer instead of AsyncResponseTransformer.toBytes() so each chunk is
            // copied straight into a pre-sized destination ByteBuffer (single chunk-to-destination copy),
            // rather than the SDK's default BAOS-based pipeline which materializes the body 3+ times.
            // See KnownLengthAsyncResponseTransformer for the full rationale. The wrapper handles
            // cross-region redirects from S3CrossRegionAsyncClient — see CrossRegionAwareResponseTransformer.
            CrossRegionAwareResponseTransformer<GetObjectResponse> transformer = new CrossRegionAwareResponseTransformer<>(
                length,
                factory,
                path
            );
            CompletableFuture<DirectReadBuffer> readFuture = s3AsyncClient.getObject(request, transformer);
            handle.register(readFuture);
            onReadComplete(readFuture, (buffer, throwable) -> {
                if (throwable != null) {
                    // Every undelivered attempt, not only cancel. The SDK future and the transformer's
                    // result future are different futures: failing this one does not release a buffer
                    // the transformer already holds. A retryable failure that already went through
                    // onError is a no-op; a buffer the SDK never forwarded gets closed.
                    long receivedBytes = transformer.bytesReceived();
                    transformer.discard();
                    attemptGate.reconcile(receivedBytes, 1L, isThrottlingFailure(throwable));
                    onReadAttemptFailure(
                        throwable,
                        request,
                        length,
                        factory,
                        executor,
                        listener,
                        retryToken,
                        startNanos,
                        handle,
                        asyncGate
                    );
                    return;
                }
                long actualBytes = buffer == null || buffer.buffer() == null ? 0L : buffer.buffer().remaining();
                attemptGate.reconcile(actualBytes, 1L, false);

                try {
                    asyncRetryStrategy.recordSuccess(RecordSuccessRequest.create(retryToken));
                } catch (RuntimeException e) {
                    // recordSuccess() failing is not expected in practice, but close the buffer now to
                    // avoid a breaker-charge leak — deliverRead would have transferred ownership.
                    buffer.close();
                    if (handle.tryCompleteListener()) {
                        counters.addRequest(System.nanoTime() - startNanos, 0L);
                        listener.onFailure(mapReadFailure("Failed to read object from", e));
                    }
                    return;
                }

                GetObjectResponse response = transformer.response();
                if (response != null) {
                    try {
                        observeEtag(response.eTag());
                    } catch (ExternalObjectChangedException e) {
                        counters.addRequest(System.nanoTime() - startNanos, 0L);
                        buffer.close();
                        if (handle.tryCompleteListener()) {
                            listener.onFailure(e);
                        }
                        return;
                    }
                    if (cachedLastModified == null) {
                        cachedLastModified = response.lastModified();
                    }
                    if (cachedLength == null) {
                        Long total = ContentRangeParser.parseTotalLength(response.contentRange());
                        if (total != null) {
                            cachedLength = total;
                        }
                    }
                }

                if (handle.tryCompleteListener()) {
                    deliverRead(listener, buffer, startNanos);
                } else {
                    buffer.close();
                }
            });
        } catch (Throwable t) {
            if (t instanceof Error err) {
                attemptGate.reconcile(0L, 0L, false);
                if (handle.tryCompleteListener()) {
                    counters.addRequest(System.nanoTime() - startNanos, 0L);
                    listener.onFailure(new RuntimeException("Async read failed", err));
                }
                throw err;
            }
            Exception e = (Exception) t;
            attemptGate.reconcile(0L, 1L, isThrottlingFailure(e));
            // A synchronous throw (e.g. request signing/validation) is an attempt failure like any other:
            // route it through the shared retry decision instead of letting it escape the retry loop.
            onReadAttemptFailure(e, request, length, factory, executor, listener, retryToken, startNanos, handle, asyncGate);
        }
    }

    /**
     * Shared failure decision point for {@link #readAttempt}: asks the retry strategy whether to try
     * again (which also classifies retryability and computes the jittered backoff), and either
     * schedules the next attempt or surfaces the mapped failure. The async completion path calls
     * {@link CrossRegionAwareResponseTransformer#discard()} before entering here, so that attempt's
     * buffer is released and a retry allocates a fresh one. A synchronous {@code getObject} throw
     * enters here without {@code discard()}: signing and validation fail before a body is allocated.
     */
    private void onReadAttemptFailure(
        Throwable throwable,
        GetObjectRequest request,
        int length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        RetryToken retryToken,
        long startNanos,
        AsyncReadHandle handle,
        @Nullable StorageRequestGate.AsyncGate asyncGate
    ) {
        if (handle.isCancelled()) {
            // Deliberate cancellation (the in-flight SDK future was aborted): terminal — do not
            // consume retry budget or schedule another attempt.
            if (handle.tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(new TaskCancelledException("read cancelled"));
            }
            return;
        }
        Throwable unwrapped = unwrapCompletionWrappers(throwable);
        if (asyncGate != null && (asyncGate.isThrottled() || isThrottlingFailure(unwrapped))) {
            asyncGate.markThrottled();
            if (handle.tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(mapReadFailure("Failed to read object from", unwrapped));
            }
            return;
        }
        if (canHealWrongRegion(unwrapped, handle)) {
            try {
                executor.execute(() -> {
                    try {
                        applyWrongRegionHeal(unwrapped);
                        readAttempt(request, length, factory, executor, listener, retryToken, startNanos, handle, asyncGate);
                    } catch (Exception e) {
                        if (handle.tryCompleteListener()) {
                            counters.addRequest(System.nanoTime() - startNanos, 0L);
                            listener.onFailure(mapReadFailure("Failed to read object from", e));
                        }
                    }
                });
            } catch (RejectedExecutionException rejected) {
                if (handle.tryCompleteListener()) {
                    counters.addRequest(System.nanoTime() - startNanos, 0L);
                    listener.onFailure(mapReadFailure("Failed to read object from", rejected));
                }
            }
            return;
        }
        if (BucketRegionResolver.isWrongRegion(unwrapped)) {
            if (handle.tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(mapReadFailure("Failed to read object from", unwrapped));
            }
            return;
        }
        // If the request sent If-Match and the store does not support it, retry once without the
        // header. This matches the sync path's fallback and does not consume retry budget.
        if (request.ifMatch() != null && isIfMatchUnsupported(unwrapped)) {
            ifMatchUnsupported = true;
            logger.debug("S3 If-Match not implemented for [{}]; retrying without it", path);
            scheduleReadAttempt(
                Duration.ZERO,
                unpinned(request),
                length,
                factory,
                executor,
                listener,
                retryToken,
                startNanos,
                handle,
                asyncGate
            );
            return;
        }
        // RequestTimeTooSkewed: retrying without clock adjustment cannot succeed; give up immediately
        // with a diagnostic message rather than burning the retry budget and then misreporting it as
        // access denied (a 403 otherwise falls into the access-denied branch of mapReadFailure).
        if (unwrapped instanceof S3Exception clockSkew
            && clockSkew.awsErrorDetails() != null
            && "RequestTimeTooSkewed".equals(clockSkew.awsErrorDetails().errorCode())) {
            if (handle.tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(mapReadFailure("Failed to read object from", clockSkew));
            }
            return;
        }
        // Expired/invalid session tokens cannot be retried with the same SigV4 signature.
        // Skip asyncRetryStrategy.refreshRetryToken (the Standard retry-quota token, not STS /
        // IMDS credential refresh): Standard already refuses these 400s, and a second GET with the
        // same cached identity cannot succeed. Same shape as RequestTimeTooSkewed above.
        if (S3FailureDetail.findCredentialsExpired(unwrapped) != null) {
            if (handle.tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(mapReadFailure("Failed to read object from", unwrapped));
            }
            return;
        }
        RefreshRetryTokenResponse refresh;
        try {
            RetryStrategy strategy = asyncRetryStrategy;
            RetryToken token = retryToken;
            if (handle.speculative && strategy instanceof StandardRetryStrategy standard) {
                // Classify the failure and compute backoff without charging the shared quota for a retry we won't issue.
                strategy = standard.toBuilder().circuitBreakerEnabled(false).build();
                token = strategy.acquireInitialToken(AcquireInitialTokenRequest.create(ASYNC_READ_RETRY_SCOPE)).token();
            }
            refresh = strategy.refreshRetryToken(
                RefreshRetryTokenRequest.builder()
                    .token(token)
                    .failure(asSdkException(throwable))
                    .suggestedDelay(retryAfterDelay(throwable))
                    .build()
            );
        } catch (Exception giveUp) {
            // TokenAcquisitionFailedException: non-retryable failure, attempts exhausted, or the retry
            // token bucket circuit-broke. Anything else is unexpected but equally terminal — surface
            // the read failure either way so the listener is always completed.
            Exception mapped = mapReadFailure("Failed to read object from", unwrapped);
            if (giveUp instanceof TokenAcquisitionFailedException == false) {
                mapped.addSuppressed(giveUp);
            }
            if (handle.tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(mapped);
            }
            return;
        }
        logger.debug("retrying async read for [{}] after [{}]ms: [{}]", path, refresh.delay().toMillis(), throwable.getMessage());
        if (handle.speculative) {
            if (handle.tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(
                    new StorageRetryCancellation.DeferredRetryException(
                        mapReadFailure("Failed to read object from", unwrapped),
                        refresh.delay().toMillis()
                    )
                );
            }
            return;
        }
        scheduleReadAttempt(refresh.delay(), request, length, factory, executor, listener, refresh.token(), startNanos, handle, asyncGate);
    }

    /**
     * Runs {@link #readAttempt} after {@code delay}. A zero delay (always the case for the first
     * attempt under the Standard strategy) runs inline to keep the hot path free of executor hops;
     * a backoff delay is honored on the JDK's shared delay timer, which then hops to {@code executor}
     * for the attempt itself so the timer thread is never used for request work.
     */
    private void scheduleReadAttempt(
        Duration delay,
        GetObjectRequest request,
        int length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        RetryToken retryToken,
        long startNanos,
        AsyncReadHandle handle,
        @Nullable StorageRequestGate.AsyncGate asyncGate
    ) {
        if (delay.isZero()) {
            readAttempt(request, length, factory, executor, listener, retryToken, startNanos, handle, asyncGate);
            return;
        }
        // Guard the executor hand-off: CompletableFuture's delayed executor swallows a rejection thrown
        // when the timer fires (it surfaces only in an ignored ScheduledFuture), which would strand the
        // listener. Wrapping the executor turns a rejection into a terminal failure instead.
        // tryCompleteListener() prevents a double-notification if the cancel callback fires concurrently.
        Executor rejectionSafeExecutor = command -> {
            try {
                executor.execute(command);
            } catch (RejectedExecutionException rejected) {
                if (handle.tryCompleteListener()) {
                    counters.addRequest(System.nanoTime() - startNanos, 0L);
                    listener.onFailure(mapReadFailure("Failed to read object from", rejected));
                }
            }
        };
        // runAsync returns a future we can store in the handle so cancel() can observe the backoff
        // phase. When cancel() fires before the timer, the cancel callback completes the listener
        // immediately; leaveBackoff() then clears the callback so the timer-fired path (readAttempt's
        // isCancelled check) sees tryCompleteListener() return false and skips the listener call.
        CompletableFuture<Void> delayFuture = CompletableFuture.runAsync(() -> {
            try {
                handle.leaveBackoff();
                readAttempt(request, length, factory, executor, listener, retryToken, startNanos, handle, asyncGate);
            } catch (Throwable t) {
                if (handle.tryCompleteListener()) {
                    counters.addRequest(System.nanoTime() - startNanos, 0L);
                    listener.onFailure(t instanceof Exception e ? e : new RuntimeException("Async read failed", t));
                }
                ExceptionsHelper.maybeDieOnAnotherThread(t);
                if (t instanceof Error err) {
                    throw err;
                }
            }
        }, CompletableFuture.delayedExecutor(delay.toMillis(), TimeUnit.MILLISECONDS, rejectionSafeExecutor));
        handle.enterBackoff(delayFuture, () -> {
            counters.addRequest(System.nanoTime() - startNanos, 0L);
            listener.onFailure(new TaskCancelledException("read cancelled"));
        });
    }

    private static boolean isThrottlingFailure(Throwable throwable) {
        Throwable current = throwable;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (current instanceof S3Exception s3 && ExternalUnavailableException.isThrottlingStatus(s3.statusCode())) {
                return true;
            }
            if (current instanceof ExternalUnavailableException eue && eue.throttling()) {
                return true;
            }
            Throwable next = current.getCause();
            if (next == null || next == current) {
                break;
            }
            current = next;
        }
        return false;
    }

    /**
     * Extracts the Retry-After hint from a throttling S3 response, if present, so the retry
     * strategy can respect server-side rate-limit hints rather than using only its own jitter.
     */
    private static Duration retryAfterDelay(Throwable throwable) {
        Throwable raw = unwrapCompletionWrappers(throwable);
        if (raw instanceof S3Exception s3 && ExternalUnavailableException.isThrottlingStatus(s3.statusCode())) {
            if (s3.awsErrorDetails() != null && s3.awsErrorDetails().sdkHttpResponse() != null) {
                long ms = ExternalUnavailableException.parseRetryAfterMs(
                    s3.awsErrorDetails().sdkHttpResponse().firstMatchingHeader("Retry-After").orElse(null)
                );
                if (ms > 0) {
                    return Duration.ofMillis(ms);
                }
            }
        }
        return Duration.ZERO;
    }

    /**
     * Normalizes an attempt failure into the {@link SdkException} shape the AWS retry predicates
     * classify, mirroring the SDK's own {@code RetryableStageHelper#setLastException}: unwrap
     * {@link CompletionException} layers, pass {@link SdkException}s through, and wrap anything else
     * in an {@link SdkClientException} so cause-based conditions (e.g. retry-on-IOException) still
     * apply.
     */
    private static SdkException asSdkException(Throwable throwable) {
        if (throwable instanceof CompletionException && throwable.getCause() != null) {
            return asSdkException(throwable.getCause());
        }
        if (throwable instanceof SdkException sdkException) {
            return sdkException;
        }
        return SdkClientException.create("Unable to execute HTTP request: " + throwable.getMessage(), throwable);
    }

    /**
     * Peels the {@code CompletionException} / {@code ExecutionException} wrappers a {@code CompletableFuture} adds
     * around a failure, and only those. Peeling one level unconditionally instead would step past a failure that
     * carries a cause of its own — an {@link ExternalUnavailableException} wrapping a transport error, say — and hand
     * {@link #mapReadFailure} the inner exception, losing the type it was about to key on.
     */
    private static Throwable unwrapCompletionWrappers(Throwable throwable) {
        Throwable current = throwable;
        for (int depth = 0; depth < MAX_CAUSE_DEPTH; depth++) {
            if (current instanceof CompletionException == false && current instanceof ExecutionException == false) {
                break;
            }
            Throwable next = current.getCause();
            if (next == null || next == current) {
                break;
            }
            current = next;
        }
        return current;
    }

    @Override
    public boolean supportsNativeAsync() {
        return s3AsyncClient != null;
    }

    @Override
    public boolean readBytesAsyncReleasesExecutor() {
        return s3AsyncClient != null;
    }

    @Override
    public String toString() {
        return "S3StorageObject[" + path.objectName() + "]";
    }
}
