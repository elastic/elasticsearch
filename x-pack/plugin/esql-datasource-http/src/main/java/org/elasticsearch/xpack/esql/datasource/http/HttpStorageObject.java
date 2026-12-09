/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.http;

import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.util.concurrent.FutureUtils;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractMeteredStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalObjectChangedException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.LogThrottle;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.utils.ContentRangeParser;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * StorageObject implementation using HTTP Range requests for efficient partial reads.
 * Uses standard Java HttpClient and InputStream - no custom stream classes needed.
 * <p>
 * Supports:
 * <ul>
 *   <li>Full object reads via GET</li>
 *   <li>Range reads via HTTP Range header for columnar formats</li>
 *   <li>Metadata retrieval via HEAD requests</li>
 * </ul>
 */
public final class HttpStorageObject extends AbstractMeteredStorageObject {

    private static final Logger logger = LogManager.getLogger(HttpStorageObject.class);

    /**
     * Bounds WARN lines for HTTP error-response bodies: the body is withheld from the user-facing message (it often
     * names the bucket or object), so the node log is the only place it survives. Shared across every HTTP object on
     * the node — anyone who can query a failing dataset can repeat the failure.
     */
    static final LogThrottle ERROR_BODY_WARN = new LogThrottle(TimeValue.timeValueMinutes(1));

    private final HttpClient client;
    private final StoragePath path;
    private final URI uri;  // Cached URI to avoid repeated parsing
    private final HttpConfiguration config;
    private final StorageIdentity storageIdentity;
    /** Null in unit tests that construct this object directly; production wires the provider's idle scheduler. */
    private final ScheduledExecutorService idleScheduler;

    // Cached metadata to avoid repeated HEAD requests
    private Long cachedLength;
    private Instant cachedLastModified;
    private Boolean cachedExists;
    /** The strong ETag of the last HEAD, which is a version but never a pin; see {@link #version()}. */
    private volatile String headVersion;
    /** First strong ETag returned by a GET; sent as If-Match on later GETs and reported as {@link #contentGeneration()}. */
    private final AtomicReference<String> pinnedEtag = new AtomicReference<>();

    /**
     * Creates an HttpStorageObject without pre-known metadata.
     */
    public HttpStorageObject(HttpClient client, StoragePath path, HttpConfiguration config) {
        this(HttpConfigIdentity.of(config), client, path, config, null);
    }

    /**
     * Provider constructor: {@code storageIdentity} is computed once per provider rather than per object.
     */
    HttpStorageObject(
        StorageIdentity storageIdentity,
        HttpClient client,
        StoragePath path,
        HttpConfiguration config,
        ScheduledExecutorService idleScheduler
    ) {
        if (storageIdentity == null) {
            throw new IllegalArgumentException("storageIdentity cannot be null");
        }
        if (client == null) {
            throw new IllegalArgumentException("client cannot be null");
        }
        if (path == null) {
            throw new IllegalArgumentException("path cannot be null");
        }
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }
        this.client = client;
        this.path = path;
        this.uri = URI.create(path.toString());
        this.config = config;
        this.storageIdentity = storageIdentity;
        this.idleScheduler = idleScheduler;
    }

    /**
     * Creates an HttpStorageObject with pre-known length.
     */
    public HttpStorageObject(HttpClient client, StoragePath path, HttpConfiguration config, long length) {
        this(HttpConfigIdentity.of(config), client, path, config, length, null);
    }

    HttpStorageObject(
        StorageIdentity storageIdentity,
        HttpClient client,
        StoragePath path,
        HttpConfiguration config,
        long length,
        ScheduledExecutorService idleScheduler
    ) {
        this(storageIdentity, client, path, config, idleScheduler);
        this.cachedLength = length;
    }

    /**
     * Creates an HttpStorageObject with pre-known length and last modified time.
     */
    public HttpStorageObject(HttpClient client, StoragePath path, HttpConfiguration config, long length, Instant lastModified) {
        this(HttpConfigIdentity.of(config), client, path, config, length, lastModified, null);
    }

    HttpStorageObject(
        StorageIdentity storageIdentity,
        HttpClient client,
        StoragePath path,
        HttpConfiguration config,
        long length,
        Instant lastModified,
        ScheduledExecutorService idleScheduler
    ) {
        this(storageIdentity, client, path, config, length, idleScheduler);
        this.cachedLastModified = lastModified;
    }

    @Override
    public InputStream newStream() throws IOException {
        long startNanos = System.nanoTime();
        try {
            return sendRequest(this::buildGetRequest, HttpResponse.BodyHandlers.ofInputStream(), response -> {
                int statusCode = response.statusCode();
                if (statusCode != HttpStatus.SC_OK) {
                    long retryAfterMs = ExternalUnavailableException.parseRetryAfterMs(
                        response.headers().firstValue("retry-after").orElse(null)
                    );
                    throw throwReadFailure("Failed to read object from", statusCode, readErrorBody(response.body()), retryAfterMs);
                }
                InputStream body = validateHeaders(response.headers(), 0L, false, response.body());
                return wrapBody(body);
            });
        } finally {
            counters.addRequest(System.nanoTime() - startNanos, 0L);
        }
    }

    /** Cap on the error-response body snippet folded into a failure message, in bytes. */
    private static final int MAX_ERROR_BODY_BYTES = 512;

    /**
     * Maps a non-success HTTP status into the exception to surface to ES|QL. A retryable status
     * (5xx/429) becomes an {@link ExternalUnavailableException} (503 — the read may succeed on retry);
     * any other status becomes an {@link IOException}, which the external source operator classifies as
     * a client-class 400. {@code detail} is an optional truncated error-response body: a store's error body
     * routinely names the bucket or object in plain text (e.g. a GCS {@code {"error":{"message":"No such object:
     * bucket/key"}}}), so it is never forwarded and is logged here for the admin — at WARN at most once a minute
     * per node ({@link #ERROR_BODY_WARN}), otherwise at DEBUG. {@code retryAfterMs} is the parsed {@code Retry-After}
     * hint (0 when absent). Returns (never throws) so both the synchronous and async read paths can route it.
     */
    private Exception mapReadFailure(String context, int statusCode, String detail, long retryAfterMs) {
        if (detail != null && detail.isEmpty() == false) {
            if (ERROR_BODY_WARN.tryAcquire()) {
                logger.warn("HTTP {} error body reading [{}]: {}", statusCode, path.objectName(), detail);
            } else {
                logger.debug("HTTP {} error body reading [{}]: {}", statusCode, path.objectName(), detail);
            }
        }
        if (ExternalUnavailableException.isRetryableStatus(statusCode)) {
            boolean throttling = ExternalUnavailableException.isThrottlingStatus(statusCode);
            return new ExternalUnavailableException(
                throttling ? Condition.STORE_THROTTLED : Condition.STORE_UNAVAILABLE,
                path,
                "HTTP " + statusCode,
                "",
                throttling,
                throttling ? retryAfterMs : 0L
            );
        }
        if (statusCode == HttpStatus.SC_PRECONDITION_FAILED) {
            ExternalObjectChangedException ex = new ExternalObjectChangedException(path);
            ex.setDetail("HTTP " + statusCode);
            return ex;
        }
        return new IOException(context + " [" + path.objectName() + "] (HTTP " + statusCode + ")");
    }

    /**
     * Synchronous-path bridge for {@link #mapReadFailure}: rethrows the mapped exception. The return
     * type lets callers write {@code throw throwReadFailure(...)} so the compiler sees an exit.
     */
    private RuntimeException throwReadFailure(String context, int statusCode, String detail, long retryAfterMs) throws IOException {
        Exception mapped = mapReadFailure(context, statusCode, detail, retryAfterMs);
        if (mapped instanceof RuntimeException re) {
            throw re;
        }
        throw (IOException) mapped;
    }

    /** Releases an error-response body the caller will not read. Never throws. */
    private static void closeUnusedBody(InputStream body) {
        if (body == null) {
            return;
        }
        try {
            body.close();
        } catch (Exception e) {
            // Closing the unused body must not turn an empty object into a read failure.
            logger.debug("failed to close unused http body", e);
        }
    }

    /**
     * Best-effort read of a truncated, UTF-8 error-response body for inclusion in a failure message.
     * Reads at most {@link #MAX_ERROR_BODY_BYTES} and closes the stream. Never throws: error-body
     * extraction must never mask or replace the real failure, so any problem yields {@code null}.
     */
    private static String readErrorBody(InputStream body) {
        if (body == null) {
            return null;
        }
        try (body) {
            byte[] bytes = body.readNBytes(MAX_ERROR_BODY_BYTES);
            if (bytes.length == 0) {
                return null;
            }
            String text = new String(bytes, StandardCharsets.UTF_8).strip();
            return text.isEmpty() ? null : text;
        } catch (Exception e) {
            return null;
        }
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

        long startNanos = System.nanoTime();
        try {
            return sendRequest(() -> buildRangeRequest(position, length), HttpResponse.BodyHandlers.ofInputStream(), response -> {
                int statusCode = response.statusCode();
                // 206 = Partial Content (successful range request)
                // 200 = OK (server doesn't support ranges but returned full content)
                if (statusCode == HttpStatus.SC_PARTIAL_CONTENT) {
                    InputStream body = validateHeaders(response.headers(), position, toEnd == false, response.body());
                    return wrapBody(body);
                } else if (statusCode == HttpStatus.SC_OK) {
                    // Server doesn't support Range requests, skip to position manually. The skip runs on the
                    // idle-wrapped body (open-phase setup, retried by the open loop on failure); typing wraps
                    // the delivered tail so a mid-read drop after the skip resumes byte-exactly. Idle wrap
                    // is applied before skip so a stall while seeking is bounded the same way as a stall
                    // while reading.
                    InputStream stream = wrapIdle(response.body());
                    long skipped = stream.skip(position);
                    if (skipped != position) {
                        stream.close();
                        throw new IOException("Failed to skip to position " + position + ", only skipped " + skipped + " bytes");
                    }
                    // Prefix skip is drain-to-discard on a server that ignored Range. Count it on this
                    // GET without a second MeteredInputStream (that would double-count later reads).
                    counters.addBytes(skipped);
                    counters.publishStreamBytes(skipped);
                    stream = validateHeaders(response.headers(), 0L, false, stream);
                    InputStream typed = new HttpTransientTypingInputStream(stream, path);
                    // READ_TO_END: read to the end (no bound); otherwise cap at the requested length.
                    InputStream bounded = toEnd ? typed : new BoundedInputStream(typed, length);
                    return metered(bounded);
                } else if ((toEnd || position == 0L) && statusCode == HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE) {
                    // Open-ended read past the end, or a closed range that starts at byte 0 of an empty object.
                    // Pin the length so a retry layer does not treat the empty body as a premature end.
                    // The error-response body is not the object. Close it; the empty stream below does not.
                    if (position == 0L) {
                        cachedLength = 0L;
                    }
                    closeUnusedBody(response.body());
                    return InputStream.nullInputStream();
                } else {
                    long retryAfterMs = ExternalUnavailableException.parseRetryAfterMs(
                        response.headers().firstValue("retry-after").orElse(null)
                    );
                    throw throwReadFailure("Range request failed for", statusCode, readErrorBody(response.body()), retryAfterMs);
                }
            });
        } finally {
            counters.addRequest(System.nanoTime() - startNanos, 0L);
        }
    }

    @Override
    public long length() throws IOException {
        if (cachedLength == null) {
            fetchMetadata();
        }
        if (cachedExists != null && cachedExists == false) {
            throw new IOException("Object not found: " + path.objectName());
        }
        return cachedLength;
    }

    @Override
    public Instant lastModified() throws IOException {
        if (cachedLastModified == null) {
            fetchMetadata();
        }
        if (cachedExists != null && cachedExists == false) {
            throw new IOException("Object not found: " + path.objectName());
        }
        return cachedLastModified;
    }

    @Override
    public boolean exists() throws IOException {
        if (cachedExists == null) {
            fetchMetadata();
        }
        return cachedExists;
    }

    @Override
    public StoragePath path() {
        return path;
    }

    @Override
    public StorageIdentity storageIdentity() {
        return storageIdentity;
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
     * The pin. The ETag of a HEAD is not used here: reads are not conditional on it, so an overwrite before the first GET
     * would pair an old footer with the new bytes. {@link #probedVersion()} is what a metadata call reports, and it seeds
     * the pin when used.
     */
    @Override
    @Nullable
    public String version() {
        return pinnedEtag.get();
    }

    /** The strong ETag of the HEAD that existence was probed with. It is not the pin; see {@link #version()}. */
    @Override
    @Nullable
    public String probedVersion() {
        return headVersion;
    }

    /** Seeds the pin with a version a listing or probe reported, so the first GET is conditional on it. */
    void seedVersion(String version) {
        String strong = strongEtag(version);
        if (strong != null) {
            pinnedEtag.compareAndSet(null, strong);
        }
    }

    /** The ETag as a version, or {@code null} when it is absent, blank or weak: a weak ETag is not a byte-for-byte identifier. */
    @Nullable
    static String strongEtag(@Nullable String etag) {
        return etag != null && etag.isBlank() == false && etag.regionMatches(true, 0, "W/", 0, 2) == false ? etag : null;
    }

    // === ASYNC API (native implementation using HttpClient.sendAsync) ===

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

    /**
     * Native {@code HttpClient.sendAsync} range GET. The returned handle cancels that future so a
     * sibling abort drops the in-flight request instead of waiting for {@code requestTimeout}.
     * The executor is unused: {@code HttpClient} uses the pool configured at construction.
     */
    @Override
    public Releasable startReadBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        if (position < 0) {
            listener.onFailure(new IllegalArgumentException("position must be non-negative, got: " + position));
            return () -> {};
        }
        if (length < 0) {
            listener.onFailure(new IllegalArgumentException("length must be non-negative, got: " + length));
            return () -> {};
        }
        if (length > Integer.MAX_VALUE) {
            listener.onFailure(new IllegalArgumentException("length must fit in an int for async reads, got: " + length));
            return () -> {};
        }

        HttpRequest request = buildRangeRequest(position, length);
        long startNanos = System.nanoTime();
        AsyncReadHandle handle = new AsyncReadHandle(listener, startNanos);
        HttpResponse.BodyHandler<DirectReadBuffer> bodyHandler = capturingBody(
            DirectByteBufferBodyHandlers.ofRangeRead(position, (int) length, factory, path),
            handle
        );
        CompletableFuture<HttpResponse<DirectReadBuffer>> future = client.sendAsync(request, bodyHandler);
        handle.register(future);
        onReadComplete(future, (response, throwable) -> {
            if (handle.isCancelled()) {
                if (response != null) {
                    handle.discardBody(response.body());
                }
                handle.notifyCancelled();
                return;
            }
            if (throwable != null) {
                if (handle.tryCompleteListener()) {
                    counters.addRequest(System.nanoTime() - startNanos, 0L);
                    listener.onFailure(mapAsyncSendFailure(throwable));
                }
                return;
            }

            int statusCode = response.statusCode();
            // The DirectByteBufferBodyHandlers.ofRangeRead handler already performs the range
            // slicing internally for both 206 (server-side range) and 200 (full body) responses,
            // returning a DirectReadBuffer scoped to the requested window.
            if (statusCode == HttpStatus.SC_PARTIAL_CONTENT || statusCode == HttpStatus.SC_OK) {
                try {
                    observeHeaders(response.headers(), position, true);
                } catch (ExternalObjectChangedException e) {
                    counters.addRequest(System.nanoTime() - startNanos, 0L);
                    handle.discardBody(response.body());
                    if (handle.tryCompleteListener()) {
                        listener.onFailure(e);
                    }
                    return;
                }
                if (handle.tryCompleteListener()) {
                    handle.markListenerOwnsBody();
                    deliverRead(listener, response.body(), startNanos);
                } else {
                    handle.discardBody(response.body());
                }
            } else {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                handle.discardBody(response.body());
                if (handle.tryCompleteListener()) {
                    long retryAfterMs = ExternalUnavailableException.parseRetryAfterMs(
                        response.headers().firstValue("retry-after").orElse(null)
                    );
                    listener.onFailure(mapReadFailure("Range request failed for", statusCode, null, retryAfterMs));
                }
            }
        });
        return handle::cancel;
    }

    private static HttpResponse.BodyHandler<DirectReadBuffer> capturingBody(
        HttpResponse.BodyHandler<DirectReadBuffer> inner,
        AsyncReadHandle handle
    ) {
        return responseInfo -> {
            HttpResponse.BodySubscriber<DirectReadBuffer> subscriber = inner.apply(responseInfo);
            handle.registerBody(subscriber.getBody().toCompletableFuture());
            return subscriber;
        };
    }

    /**
     * Cancellation handle for one {@code sendAsync} GET. {@link #cancel} claims the listener
     * immediately and cancels both the response future and the subscriber body future (including
     * a body that only exists once headers arrive). Buffer ownership is not "whoever wins
     * {@link #tryCompleteListener()}": the 200/206 success path marks {@link BodyOwner#LISTENER}
     * and {@link #deliverRead} hands the buffer off; cancel that wins the listener CAS marks
     * {@link BodyOwner#HANDLE} and {@link #discardBody} closes it exactly once. A completed body
     * whose cancel returns false is discarded only for {@code HANDLE}.
     */
    private final class AsyncReadHandle {
        private enum BodyOwner {
            NONE,
            HANDLE,
            LISTENER
        }

        private volatile boolean cancelled;
        private final AtomicBoolean listenerDone = new AtomicBoolean();
        private final AtomicReference<BodyOwner> bodyOwner = new AtomicReference<>(BodyOwner.NONE);
        private final AtomicBoolean bodyDiscarded = new AtomicBoolean();
        private final AtomicReference<CompletableFuture<?>> inFlight = new AtomicReference<>();
        private final AtomicReference<CompletableFuture<DirectReadBuffer>> body = new AtomicReference<>();
        private final ActionListener<DirectReadBuffer> listener;
        private final long startNanos;

        AsyncReadHandle(ActionListener<DirectReadBuffer> listener, long startNanos) {
            this.listener = listener;
            this.startNanos = startNanos;
        }

        void register(CompletableFuture<?> future) {
            inFlight.set(future);
            if (cancelled) {
                FutureUtils.cancel(future);
            }
        }

        void registerBody(CompletableFuture<DirectReadBuffer> bodyFuture) {
            body.set(bodyFuture);
            if (cancelled) {
                abortBody(bodyFuture);
            }
        }

        boolean tryCompleteListener() {
            return listenerDone.compareAndSet(false, true);
        }

        void markListenerOwnsBody() {
            bodyOwner.set(BodyOwner.LISTENER);
            bodyDiscarded.compareAndSet(false, true);
        }

        boolean notifyCancelled() {
            if (tryCompleteListener()) {
                bodyOwner.set(BodyOwner.HANDLE);
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(new TaskCancelledException("read cancelled"));
                return true;
            }
            return false;
        }

        void cancel() {
            cancelled = true;
            FutureUtils.cancel(inFlight.get());
            notifyCancelled();
            abortBody(body.get());
        }

        boolean isCancelled() {
            return cancelled;
        }

        private void abortBody(CompletableFuture<DirectReadBuffer> bodyFuture) {
            if (bodyFuture == null) {
                return;
            }
            if (FutureUtils.cancel(bodyFuture) == false
                && bodyOwner.get() == BodyOwner.HANDLE
                && bodyFuture.isCompletedExceptionally() == false) {
                discardBody(bodyFuture.getNow(null));
            }
        }

        void discardBody(DirectReadBuffer buffer) {
            if (buffer == null) {
                return;
            }
            if (bodyDiscarded.compareAndSet(false, true) == false) {
                return;
            }
            try {
                buffer.close();
            } catch (RuntimeException ignored) {
                // Listener outcome is already chosen; a close fault must not replace it.
            }
        }
    }

    /**
     * Returns true - HttpStorageObject has native async support via HttpClient.sendAsync().
     */
    @Override
    public boolean supportsNativeAsync() {
        return true;
    }

    @Override
    public boolean readBytesAsyncReleasesExecutor() {
        return true;
    }

    // === Private helper methods ===

    /**
     * Builds a simple GET request without Range header.
     */
    private HttpRequest buildGetRequest() {
        HttpRequest.Builder builder = HttpRequest.newBuilder().uri(uri).GET().timeout(config.requestTimeout());
        addCustomHeaders(builder);
        addIfMatch(builder);
        return builder.build();
    }

    /**
     * Builds a GET request with Range header for partial content.
     */
    private HttpRequest buildRangeRequest(long position, long length) {
        // HTTP Range uses inclusive end: "bytes=start-end". READ_TO_END is the open-ended form "bytes=start-".
        String rangeValue = length == READ_TO_END ? "bytes=" + position + "-" : "bytes=" + position + "-" + (position + length - 1);

        HttpRequest.Builder builder = HttpRequest.newBuilder()
            .uri(uri)
            .header(HttpHeaders.RANGE, rangeValue)
            .GET()
            .timeout(config.requestTimeout());
        addCustomHeaders(builder);
        addIfMatch(builder);
        return builder.build();
    }

    /**
     * Builds a HEAD request for metadata retrieval.
     */
    private HttpRequest buildHeadRequest() {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
            .uri(uri)
            .method("HEAD", HttpRequest.BodyPublishers.noBody())
            .timeout(config.requestTimeout());
        addCustomHeaders(builder);
        return builder.build();
    }

    /**
     * Adds custom headers from configuration to the request builder.
     */
    private void addCustomHeaders(HttpRequest.Builder builder) {
        Map<String, String> headers = config.customHeaders();
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            builder.header(entry.getKey(), entry.getValue());
        }
    }

    private void addIfMatch(HttpRequest.Builder builder) {
        String etag = pinnedEtag.get();
        if (etag != null) {
            builder.header(HttpHeaders.IF_MATCH, etag);
        }
    }

    private void observeHeaders(java.net.http.HttpHeaders headers, long position, boolean closedRange) {
        if (headers == null) {
            observeEtag(null);
            return;
        }
        observeEtag(headers.firstValue(HttpHeaders.ETAG).orElse(null));
        Long total = headers.firstValue(HttpHeaders.CONTENT_RANGE).map(ContentRangeParser::parseTotalLength).orElse(null);
        if (total != null) {
            cachedLength = total;
        } else if (closedRange == false && position == 0) {
            headers.firstValueAsLong(HttpHeaders.CONTENT_LENGTH).ifPresent(len -> cachedLength = len);
        }
    }

    /** Weak ETags ({@code W/"..."}) are not byte-for-byte identifiers, so they are never used as a pin. */
    private void observeEtag(String etag) {
        String current = pinnedEtag.get();
        if (strongEtag(etag) == null) {
            if (current != null) {
                ExternalObjectChangedException ex = new ExternalObjectChangedException(path);
                ex.setDetail("generation could not be verified");
                throw ex;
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
     * Idle-timeout the body (S3 socket-timeout parity) then type mid-read faults as transient.
     */
    private InputStream wrapBody(InputStream body) {
        return metered(new HttpTransientTypingInputStream(wrapIdle(body), path));
    }

    private InputStream wrapIdle(InputStream body) {
        return IdleTimeoutInputStream.wrap(body, config.idleTimeout(), path, idleScheduler);
    }

    private InputStream validateHeaders(java.net.http.HttpHeaders headers, long position, boolean closedRange, InputStream body)
        throws IOException {
        try {
            observeHeaders(headers, position, closedRange);
            return body;
        } catch (RuntimeException e) {
            try {
                body.close();
            } catch (Exception closeException) {
                e.addSuppressed(closeException);
            }
            throw e;
        }
    }

    /**
     * Sends a synchronous HTTP request with proper interrupt handling.
     * <p>
     * This method centralizes the try/catch for InterruptedException, ensuring:
     * <ul>
     *   <li>The interrupt flag is restored via Thread.currentThread().interrupt()</li>
     *   <li>The exception is wrapped in IOException to match the interface contract</li>
     * </ul>
     *
     * @param requestSupplier supplies the HTTP request to send
     * @param bodyHandler handles the response body
     * @param responseHandler processes the response and returns the result
     * @return the result from responseHandler
     * @throws IOException on I/O errors or if interrupted
     */
    private <T, R> R sendRequest(
        CheckedFunction<Void, HttpRequest, IOException> requestSupplier,
        HttpResponse.BodyHandler<T> bodyHandler,
        CheckedFunction<HttpResponse<T>, R, IOException> responseHandler
    ) throws IOException {
        return responseHandler.apply(sendChecked(requestSupplier.apply(null), bodyHandler));
    }

    /**
     * Overload for request suppliers that don't throw.
     */
    @FunctionalInterface
    private interface RequestSupplier {
        HttpRequest get();
    }

    private <T, R> R sendRequest(
        RequestSupplier requestSupplier,
        HttpResponse.BodyHandler<T> bodyHandler,
        CheckedFunction<HttpResponse<T>, R, IOException> responseHandler
    ) throws IOException {
        return responseHandler.apply(sendChecked(requestSupplier.get(), bodyHandler));
    }

    /**
     * Sends {@code request} and types a transport fault the same way
     * {@link HttpTransientTypingInputStream} types a mid-body drop. The JDK {@code HttpClient}
     * reuses HTTP/1.1 keep-alive connections; when the peer has already closed one, {@code send()}
     * throws a plain {@link IOException} or {@link IllegalStateException} with message {@code closed}
     * before any response body exists. Those are retryable transport drops (a fresh connection
     * succeeds), not client errors, so they become {@link ExternalUnavailableException}.
     * Interrupt stays an {@link IOException} so it is not retried. Status-bearing failures are
     * handled by the caller after a successful send.
     */
    private <T> HttpResponse<T> sendChecked(HttpRequest request, HttpResponse.BodyHandler<T> bodyHandler) throws IOException {
        try {
            return client.send(request, bodyHandler);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("HTTP request interrupted for " + path.objectName(), e);
        } catch (IOException e) {
            throw typeTransportFailure(e);
        } catch (IllegalStateException e) {
            throw typeTransportFailure(e);
        }
    }

    /**
     * Types an async {@code sendAsync} failure. A circuit-breaker trip anywhere in the chain is
     * returned first. An already-typed {@link ExternalUnavailableException} anywhere in the chain is
     * returned unchanged so its retry and status signal is preserved — including the JDK
     * {@code CompletionException(IOException("HTTP body processing failed: …", eue))} wrap of a 206
     * length mismatch. One-level unwrap of {@link CompletionException} and {@link ExecutionException}
     * then types a closed-keep-alive {@link IOException} / {@link IllegalStateException} the same way
     * {@link #sendChecked} does. Cause is not peeled unconditionally: that would drop an
     * {@link ExternalUnavailableException} that already has a transport cause. Other faults keep the
     * path-prefixed {@link IOException} wrapper.
     */
    private Exception mapAsyncSendFailure(Throwable throwable) {
        // unwrapBreakerTrip renders the path it is handed into its message, so it gets the object name.
        CircuitBreakingException breakerTrip = unwrapBreakerTrip(throwable, "HTTP read failed for", path.objectName());
        if (breakerTrip != null) {
            return breakerTrip;
        }
        if (ExceptionsHelper.unwrap(throwable, ExternalUnavailableException.class) instanceof ExternalUnavailableException eue) {
            return eue;
        }
        Throwable cause = (throwable instanceof CompletionException || throwable instanceof ExecutionException)
            && throwable.getCause() != null ? throwable.getCause() : throwable;
        if (cause instanceof IOException || cause instanceof IllegalStateException) {
            return typeTransportFailure((Exception) cause);
        }
        return new IOException("HTTP read failed for " + path.objectName(), throwable);
    }

    private ExternalUnavailableException typeTransportFailure(Exception e) {
        return new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, path, "", "", false, 0L, e);
    }

    /**
     * Fetches metadata via HEAD request and caches the results.
     */
    private void fetchMetadata() throws IOException {
        try {
            sendRequest(this::buildHeadRequest, HttpResponse.BodyHandlers.discarding(), response -> {
                int statusCode = response.statusCode();
                if (statusCode == HttpStatus.SC_OK) {
                    cachedExists = true;

                    // Extract Content-Length
                    OptionalLong contentLength = response.headers().firstValueAsLong(HttpHeaders.CONTENT_LENGTH);
                    if (contentLength.isPresent() == false) {
                        throw new IOException("Server did not return " + HttpHeaders.CONTENT_LENGTH + " for " + path.objectName());
                    }
                    // HEAD is not a GET: it reports whatever representation is current, which is not necessarily
                    // the one reads are pinned to. It must neither establish the pin nor overwrite the pinned
                    // representation's size (already set by the GET that pinned it).
                    String etag = pinnedEtag.get();
                    String observedEtag = response.headers().firstValue(HttpHeaders.ETAG).orElse(null);
                    if (etag == null || etag.equals(observedEtag)) {
                        cachedLength = contentLength.getAsLong();
                    }
                    // The HEAD's representation is the version a listing or probe would report. It is never a pin.
                    headVersion = strongEtag(observedEtag);

                    // Extract Last-Modified (optional)
                    java.util.Optional<String> lastModified = response.headers().firstValue(HttpHeaders.LAST_MODIFIED);
                    cachedLastModified = lastModified.isPresent() ? parseHttpDate(lastModified.get()) : null;
                } else if (statusCode == HttpStatus.SC_NOT_FOUND) {
                    cachedExists = false;
                    cachedLength = 0L;
                    cachedLastModified = null;
                } else {
                    throw new IOException("HEAD request failed for " + path.objectName() + ", HTTP status: " + statusCode);
                }
                return null;  // Void return
            });
            ExternalPlanningIo.addMetadataGet(0);
        } catch (IOException e) {
            ExternalPlanningIo.addMetadataGet(0);
            throw e;
        }
    }

    /**
     * Parses HTTP date format (RFC 1123).
     * Example: "Wed, 21 Oct 2015 07:28:00 GMT"
     */
    private Instant parseHttpDate(String dateString) {
        try {
            return ZonedDateTime.parse(dateString, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
        } catch (DateTimeParseException e) {
            // If parsing fails, return null rather than throwing
            return null;
        }
    }

    /**
     * InputStream wrapper that limits the number of bytes that can be read.
     * Used when server doesn't support Range requests.
     */
    private static final class BoundedInputStream extends InputStream {
        private final InputStream delegate;
        private long remaining;

        BoundedInputStream(InputStream delegate, long limit) {
            this.delegate = delegate;
            this.remaining = limit;
        }

        @Override
        public int read() throws IOException {
            if (remaining <= 0) {
                return -1;
            }
            int b = delegate.read();
            if (b >= 0) {
                remaining--;
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (remaining <= 0) {
                return -1;
            }
            int toRead = (int) Math.min(len, remaining);
            int bytesRead = delegate.read(b, off, toRead);
            if (bytesRead > 0) {
                remaining -= bytesRead;
            }
            return bytesRead;
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
