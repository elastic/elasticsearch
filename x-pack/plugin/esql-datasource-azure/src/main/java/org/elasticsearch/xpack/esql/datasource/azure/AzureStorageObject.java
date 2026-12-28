/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.azure;

import com.azure.storage.blob.BlobAsyncClient;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.models.BlobDownloadAsyncResponse;
import com.azure.storage.blob.models.BlobDownloadHeaders;
import com.azure.storage.blob.models.BlobProperties;
import com.azure.storage.blob.models.BlobRange;
import com.azure.storage.blob.models.BlobRequestConditions;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.specialized.BlobInputStream;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.util.concurrent.FutureUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.StorageRequestGate;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractMeteredStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalObjectChangedException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.utils.ContentRangeParser;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * StorageObject implementation for Azure Blob Storage.
 * Supports full and range reads, and metadata retrieval with caching.
 */
public final class AzureStorageObject extends AbstractMeteredStorageObject {
    private static final Logger logger = LogManager.getLogger(AzureStorageObject.class);

    private final BlobClient blobClient;
    private final BlobAsyncClient blobAsyncClient;
    private final String container;
    private final String blobName;
    private final StoragePath path;
    private final StorageIdentity storageIdentity;

    private volatile Long cachedLength;
    private volatile Instant cachedLastModified;
    private volatile Boolean cachedExists;
    /** First strong ETag returned by a download; sent as If-Match on later ones and reported as {@link #contentGeneration()}. */
    private final AtomicReference<String> pinnedEtag = new AtomicReference<>();
    /** Quoted ETag the last metadata probe saw, reported by {@link #probedVersion()}. It never becomes the pin by itself. */
    private volatile String probedEtag;

    public AzureStorageObject(BlobClient blobClient, String container, String blobName, StoragePath path) {
        this(blobClient, null, container, blobName, path);
    }

    /**
     * Creates an object whose identity is equal only to itself, so it never shares footer-cache entries.
     * Providers must use the {@link StorageIdentity}-taking constructors so same-credential objects share.
     */
    public AzureStorageObject(BlobClient blobClient, BlobAsyncClient blobAsyncClient, String container, String blobName, StoragePath path) {
        this(StorageIdentity.unique(), blobClient, blobAsyncClient, container, blobName, path);
    }

    AzureStorageObject(
        StorageIdentity storageIdentity,
        BlobClient blobClient,
        BlobAsyncClient blobAsyncClient,
        String container,
        String blobName,
        StoragePath path
    ) {
        if (storageIdentity == null) {
            throw new IllegalArgumentException("storageIdentity cannot be null");
        }
        if (blobClient == null) {
            throw new IllegalArgumentException("blobClient cannot be null");
        }
        if (container == null || container.isEmpty()) {
            throw new IllegalArgumentException("container cannot be null or empty");
        }
        if (blobName == null) {
            throw new IllegalArgumentException("blobName cannot be null");
        }
        if (path == null) {
            throw new IllegalArgumentException("path cannot be null");
        }
        this.blobClient = blobClient;
        this.blobAsyncClient = blobAsyncClient;
        this.container = container;
        this.blobName = blobName;
        this.path = path;
        this.storageIdentity = storageIdentity;
    }

    public AzureStorageObject(BlobClient blobClient, String container, String blobName, StoragePath path, long length) {
        this(blobClient, null, container, blobName, path, length);
    }

    public AzureStorageObject(
        BlobClient blobClient,
        BlobAsyncClient blobAsyncClient,
        String container,
        String blobName,
        StoragePath path,
        long length
    ) {
        this(StorageIdentity.unique(), blobClient, blobAsyncClient, container, blobName, path, length);
    }

    AzureStorageObject(
        StorageIdentity storageIdentity,
        BlobClient blobClient,
        BlobAsyncClient blobAsyncClient,
        String container,
        String blobName,
        StoragePath path,
        long length
    ) {
        this(storageIdentity, blobClient, blobAsyncClient, container, blobName, path);
        this.cachedLength = length;
    }

    public AzureStorageObject(
        BlobClient blobClient,
        String container,
        String blobName,
        StoragePath path,
        long length,
        Instant lastModified
    ) {
        this(blobClient, null, container, blobName, path, length, lastModified);
    }

    public AzureStorageObject(
        BlobClient blobClient,
        BlobAsyncClient blobAsyncClient,
        String container,
        String blobName,
        StoragePath path,
        long length,
        Instant lastModified
    ) {
        this(StorageIdentity.unique(), blobClient, blobAsyncClient, container, blobName, path, length, lastModified);
    }

    AzureStorageObject(
        StorageIdentity storageIdentity,
        BlobClient blobClient,
        BlobAsyncClient blobAsyncClient,
        String container,
        String blobName,
        StoragePath path,
        long length,
        Instant lastModified
    ) {
        this(storageIdentity, blobClient, blobAsyncClient, container, blobName, path, length);
        this.cachedLastModified = lastModified;
    }

    @Override
    public InputStream newStream() throws IOException {
        long startNanos = System.nanoTime();
        try {
            BlobInputStream blobStream = validateOpenedBlob(blobClient.openInputStream(null, requestConditions()));
            return metered(new AzureTransientTypingInputStream(blobStream, path));
        } catch (Exception e) {
            throw throwReadFailure("Failed to read object from", e);
        } finally {
            counters.addRequest(System.nanoTime() - startNanos, 0L);
        }
    }

    /**
     * Maps a failure from the Azure blob client into the exception to surface to ES|QL. A retryable
     * transport status (5xx/429) becomes an {@link ExternalUnavailableException} (503 — the read may
     * succeed on retry); any other failure becomes an {@link IOException}, which the external source
     * operator classifies as a client-class 400. Returns (never throws) so both the synchronous and
     * async read paths can route it.
     */
    private Exception mapReadFailure(String context, Throwable cause) {
        if (cause instanceof CancellationException || cause instanceof TaskCancelledException) {
            return new TaskCancelledException("read cancelled");
        }
        if (ExceptionsHelper.unwrap(cause, ExternalObjectChangedException.class) instanceof ExternalObjectChangedException changed) {
            return changed;
        }
        if (cause instanceof BlobStorageException bse && ExternalUnavailableException.isRetryableStatus(bse.getStatusCode())) {
            boolean throttling = ExternalUnavailableException.isThrottlingStatus(bse.getStatusCode());
            long retryAfterMs = 0L;
            if (throttling && bse.getResponse() != null) {
                retryAfterMs = ExternalUnavailableException.parseRetryAfterMs(bse.getResponse().getHeaderValue("Retry-After"));
            }
            Condition condition = throttling ? Condition.STORE_THROTTLED : Condition.STORE_UNAVAILABLE;
            logger.debug("Azure {} for [{}]", condition, path.objectName(), cause);
            return new ExternalUnavailableException(condition, path, "HTTP " + bse.getStatusCode(), "", throttling, retryAfterMs);
        }
        if (cause instanceof BlobStorageException precondition && precondition.getStatusCode() == 412) {
            logger.debug("Azure precondition failed for [{}]", path.objectName(), cause);
            return new ExternalObjectChangedException(path);
        }
        logger.debug("Unrecognized read failure for [{}]", path.objectName(), cause);
        return new IOException(context + " [" + path.objectName() + "]", cause);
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
            // READ_TO_END: the offset-only BlobRange reads from position to the end of the blob — no length() lookup.
            BlobRange range = toEnd ? new BlobRange(position) : new BlobRange(position, length);
            BlobInputStream blobStream = validateOpenedBlob(blobClient.openInputStream(range, requestConditions()));
            return metered(new AzureTransientTypingInputStream(blobStream, path));
        } catch (Exception e) {
            if ((toEnd || position == 0L) && e instanceof BlobStorageException bse && bse.getStatusCode() == 416) {
                // Open-ended read past the end, or a closed range that starts at byte 0 of an empty object.
                if (position == 0L) {
                    cachedLength = 0L;
                    cachedExists = true;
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
            fetchMetadata();
        }
        if (cachedExists != null && cachedExists == false) {
            throw new ExternalClientException(Condition.OBJECT_NOT_FOUND, path, "", "");
        }
        return cachedLength;
    }

    @Override
    public Instant lastModified() throws IOException {
        if (cachedLastModified == null) {
            fetchMetadata();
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

    /** The ETag the metadata probe saw. Reads are not conditional on it until a pin is seeded from it. */
    @Override
    public String probedVersion() {
        return probedEtag;
    }

    /**
     * Seeds the pin with the ETag a listing reported, so the first download is conditional on it. A weak ETag is not a
     * byte-for-byte identifier, so it is ignored, and so is any ETag when a pin is already set.
     */
    void seedVersion(String version) {
        String quoted = quotedEtag(version);
        if (quoted != null) {
            pinnedEtag.compareAndSet(null, quoted);
        }
    }

    /**
     * The ETag as the conditional headers spell it, in quotes. List Blobs returns it without the quotes that Get Blob and
     * Get Properties use, so a listed ETag is quoted here before it is compared with a download's. Weak and absent ETags
     * are not versions, so they give {@code null}.
     */
    @Nullable
    static String quotedEtag(@Nullable String etag) {
        if (etag == null || etag.isBlank() || etag.regionMatches(true, 0, "W/", 0, 2)) {
            return null;
        }
        return etag.startsWith("\"") ? etag : "\"" + etag + "\"";
    }

    private BlobRequestConditions requestConditions() {
        BlobRequestConditions conditions = new BlobRequestConditions();
        String etag = pinnedEtag.get();
        if (etag != null) {
            conditions.setIfMatch(etag);
        }
        return conditions;
    }

    /** Weak ETags ({@code W/"..."}) are not byte-for-byte identifiers, so they are never used as a pin. */
    private void observeEtag(String etag) {
        // Compared in the quoted form the conditional headers use. List Blobs reports an ETag unquoted, while Get Properties
        // and downloads quote it, so a seeded version and an observed one can differ in quoting for the same blob.
        String observed = quotedEtag(etag);
        String current = pinnedEtag.get();
        if (observed == null) {
            if (current != null) {
                throw new ExternalObjectChangedException(path);
            }
            return;
        }
        if (current == null) {
            if (pinnedEtag.compareAndSet(null, observed)) {
                return;
            }
            current = pinnedEtag.get();
        }
        if (current.equals(observed) == false) {
            throw new ExternalObjectChangedException(path);
        }
    }

    private BlobInputStream validateOpenedBlob(BlobInputStream blobStream) {
        try {
            BlobProperties properties = blobStream.getProperties();
            observeEtag(properties == null ? null : properties.getETag());
            if (properties != null) {
                cachedLength = properties.getBlobSize();
            }
            return blobStream;
        } catch (RuntimeException e) {
            try {
                blobStream.close();
            } catch (Exception closeException) {
                e.addSuppressed(closeException);
            }
            throw e;
        }
    }

    private void observeDownloadResponse(BlobDownloadAsyncResponse response) {
        if (response == null) {
            return;
        }
        observeDownloadHeaders(response.getDeserializedHeaders());
    }

    private void observeDownloadHeaders(BlobDownloadHeaders headers) {
        observeEtag(headers == null ? null : headers.getETag());
        if (headers == null) {
            return;
        }
        Long total = ContentRangeParser.parseTotalLength(headers.getContentRange());
        if (total != null) {
            cachedLength = total;
        }
    }

    private void fetchMetadata() throws IOException {
        try {
            BlobProperties properties;
            try (StorageRequestGate.PhysicalRequest ignored = StorageRequestGate.enterPhysicalRequest()) {
                properties = blobClient.getProperties();
            }
            ExternalPlanningIo.addMetadataGet(0);
            cachedExists = true;
            probedEtag = quotedEtag(properties.getETag());
            // getProperties() transfers no blob bytes: it reports whatever version is current, which is
            // not necessarily the one reads are pinned to. It must neither establish the pin nor
            // overwrite the pinned version's size (already set by the download that pinned it).
            String etag = pinnedEtag.get();
            if (etag == null || etag.equals(properties.getETag())) {
                cachedLength = properties.getBlobSize();
            }
            cachedLastModified = properties.getLastModified() != null ? properties.getLastModified().toInstant() : null;
        } catch (TaskCancelledException e) {
            throw e;
        } catch (Exception e) {
            ExternalPlanningIo.addMetadataGet(0);
            if (e instanceof BlobStorageException bse && bse.getStatusCode() == 404) {
                setNotFound();
            } else if (e instanceof BlobStorageException bse && bse.getStatusCode() == 403) {
                fetchMetadataViaRangeGet();
            } else {
                throw new IOException("Failed to get metadata for [" + path.objectName() + "]", e);
            }
        }
    }

    private void fetchMetadataViaRangeGet() throws IOException {
        try {
            var output = new ByteArrayOutputStream();
            // Unlike getProperties(), this transfers blob bytes under the same If-Match as the reads, so
            // it may establish the pin and its Content-Range total is the pinned version's size.
            BlobDownloadHeaders headers;
            try (StorageRequestGate.PhysicalRequest ignored = StorageRequestGate.enterPhysicalRequest()) {
                var response = blobClient.downloadStreamWithResponse(
                    output,
                    new BlobRange(0, 1L),
                    null,
                    requestConditions(),
                    false,
                    null,
                    null
                );
                headers = response.getDeserializedHeaders();
            }
            ExternalPlanningIo.addMetadataGet(output.size());
            cachedExists = true;
            probedEtag = quotedEtag(headers.getETag());
            observeEtag(headers.getETag());
            Long total = ContentRangeParser.parseTotalLength(headers.getContentRange());
            if (total == null) {
                throw new IOException(
                    "Failed to determine size for [" + path.objectName() + "]: Content-Range header missing from range GET response"
                );
            }
            cachedLength = total;
            cachedLastModified = headers.getLastModified() != null ? headers.getLastModified().toInstant() : null;
        } catch (TaskCancelledException | IOException e) {
            throw e;
        } catch (Exception e) {
            ExternalPlanningIo.addMetadataGet(0);
            if (e instanceof BlobStorageException bse && bse.getStatusCode() == 404) {
                setNotFound();
            } else if (e instanceof BlobStorageException bse && bse.getStatusCode() == 412) {
                // This download carried the read pin, so a 412 here is the same mid-query rewrite the read
                // path reports; keep the typing rather than flattening it to a client-class 400.
                throw throwReadFailure("Failed to get metadata for", e);
            } else {
                throw new IOException(
                    "Failed to get metadata for [" + path.objectName() + "] (properties denied, range GET also failed)",
                    e
                );
            }
        }
    }

    private void setNotFound() {
        cachedExists = false;
        cachedLength = 0L;
        cachedLastModified = null;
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
        if (blobAsyncClient == null) {
            // Must call super.readBytesAsync, not super.startReadBytesAsync: this class's
            // readBytesAsync delegates here, so the default start would recurse.
            super.readBytesAsync(position, length, factory, executor, listener);
            return () -> {};
        }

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

        int len = Math.toIntExact(length);
        final DirectReadBuffer drb;
        try {
            drb = factory.allocateWritableWindow(len);
        } catch (Exception e) {
            listener.onFailure(e);
            return () -> {};
        }

        BlobRange range = new BlobRange(position, length);
        long startNanos = System.nanoTime();
        AsyncReadHandle handle = new AsyncReadHandle(listener, startNanos, drb);
        final CompletableFuture<Void> future;
        try {
            future = blobAsyncClient.downloadWithResponse(range, null, requestConditions(), false)
                .doOnNext(this::observeDownloadResponse)
                .flatMapMany(response -> response.getValue())
                .reduce(drb.buffer(), (acc, chunk) -> {
                    if (handle.isCancelled()) {
                        throw new CancellationException("read cancelled");
                    }
                    if (chunk.remaining() > acc.remaining()) {
                        throw new IllegalStateException("Server returned more bytes than requested (" + length + ")");
                    }
                    acc.put(chunk);
                    return acc;
                })
                .doOnNext(ByteBuffer::flip)
                // Do not complete the SDK-retained future with an alias of drb's payload.
                .then()
                .toFuture();
        } catch (RuntimeException e) {
            // Assembly-time throw from Reactor operator construction. No request was issued,
            // so counters are not updated.
            drb.close();
            listener.onFailure(mapReadFailure("Failed to read bytes from", e));
            return () -> {};
        }
        handle.register(future);
        onReadComplete(future, (ignored, error) -> {
            if (handle.isCancelled()) {
                // Do not close here: MonoToCompletableFuture.cancel runs whenComplete before
                // disposing the reduce. cancel() closes after FutureUtils.cancel returns.
                handle.notifyCancelled();
                return;
            }
            if (error != null) {
                handle.closeBuffer();
                if (handle.tryFail()) {
                    counters.addRequest(System.nanoTime() - startNanos, 0L);
                    Throwable cause = error.getCause() != null ? error.getCause() : error;
                    listener.onFailure(mapReadFailure("Failed to read bytes from", cause));
                }
            } else if (handle.tryDeliver()) {
                deliverRead(listener, drb, startNanos);
            } else {
                handle.closeBuffer();
            }
        });
        return handle::cancel;
    }

    /**
     * Cancellation handle for one Reactor download. {@link #cancel} claims the listener immediately,
     * then disposes the {@code toFuture()} CF, then closes the pre-allocated buffer so close happens
     * after upstream dispose — not from the nested {@code whenComplete} that Reactor runs first.
     */
    private final class AsyncReadHandle {
        private enum Completion {
            OPEN,
            DELIVERED,
            FAILED
        }

        private volatile boolean cancelled;
        private final AtomicReference<Completion> completion = new AtomicReference<>(Completion.OPEN);
        private final AtomicBoolean bufferClosed = new AtomicBoolean();
        private final AtomicReference<CompletableFuture<?>> inFlight = new AtomicReference<>();
        private final ActionListener<DirectReadBuffer> listener;
        private final long startNanos;
        private final DirectReadBuffer buffer;

        AsyncReadHandle(ActionListener<DirectReadBuffer> listener, long startNanos, DirectReadBuffer buffer) {
            this.listener = listener;
            this.startNanos = startNanos;
            this.buffer = buffer;
        }

        void register(CompletableFuture<?> future) {
            inFlight.set(future);
            if (cancelled) {
                FutureUtils.cancel(future);
            }
        }

        boolean tryDeliver() {
            return completion.compareAndSet(Completion.OPEN, Completion.DELIVERED);
        }

        boolean tryFail() {
            return completion.compareAndSet(Completion.OPEN, Completion.FAILED);
        }

        void closeBuffer() {
            if (bufferClosed.compareAndSet(false, true)) {
                try {
                    buffer.close();
                } catch (RuntimeException ignored) {
                    // Listener already completed; a close fault must not hide the delivered failure.
                }
            }
        }

        void notifyCancelled() {
            if (tryFail()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(new TaskCancelledException("read cancelled"));
            }
        }

        void cancel() {
            cancelled = true;
            try {
                notifyCancelled();
            } finally {
                FutureUtils.cancel(inFlight.get());
                if (completion.get() == Completion.FAILED) {
                    closeBuffer();
                }
            }
        }

        boolean isCancelled() {
            return cancelled;
        }
    }

    @Override
    public boolean supportsNativeAsync() {
        return blobAsyncClient != null;
    }

    @Override
    public boolean readBytesAsyncReleasesExecutor() {
        return blobAsyncClient != null;
    }

    // TODO: wire retry counts via an Azure SDK HttpPipelinePolicy interceptor; SDK-internal
    // retries are not yet visible to counters.addRetry().

    @Override
    public String toString() {
        return "AzureStorageObject[" + path.objectName() + "]";
    }
}
