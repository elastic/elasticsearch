/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.gcs;

import com.google.api.client.http.HttpHeaders;
import com.google.api.client.http.HttpResponseException;
import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.StorageRequestGate;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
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

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.time.Instant;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * StorageObject implementation for Google Cloud Storage.
 * Supports full and range reads, metadata retrieval with caching, and efficient positional
 * byte reads via {@link ReadChannel#read(ByteBuffer)}.
 * <p>
 * In addition to the required stream-based API, this class overrides:
 * <ul>
 *   <li>{@link #readBytes(long, ByteBuffer)} — uses {@code ReadChannel.read(ByteBuffer)} for
 *       direct buffer reads without intermediate byte[] allocation.</li>
 *   <li>{@link #readBytesAsync(long, long, DirectBufferFactory, Executor, ActionListener)} — executor-wrapped
 *       ReadChannel reads for the async API.</li>
 *   <li>{@link #supportsNativeAsync()} — returns {@code true} because this class provides custom
 *       async and byte-read implementations that are more efficient than the default InputStream
 *       wrappers. Note: the async path is executor-based (blocking a worker thread), not truly
 *       non-blocking like {@code HttpClient.sendAsync()} or {@code S3AsyncClient}. Cancel claims the
 *       listener immediately. Closing the {@code ReadChannel} takes the same lock as {@code read()}
 *       on the production channel, so {@code Releasable.close()} joins the in-flight GET rather than
 *       aborting it. The worker re-checks cancelled after the read loop so cancel cannot lose to
 *       {@code onResponse}.</li>
 *   <li>{@link #readBytesAsyncReleasesExecutor()} — returns {@code false} for the same reason;
 *       Phase-2 split discovery must not uncap fan-out on GCS.</li>
 * </ul>
 */
public final class GcsStorageObject extends AbstractMeteredStorageObject {
    private static final Logger logger = LogManager.getLogger(GcsStorageObject.class);

    private final Storage storage;
    private final String bucket;
    private final String objectName;
    private final StoragePath path;
    private final StorageIdentity storageIdentity;

    private volatile Long cachedLength;
    private volatile Instant cachedLastModified;
    private volatile Boolean cachedExists;
    /** Generation the readers are pinned to via {@code generationMatch}; {@link #contentGeneration()}. */
    private final AtomicReference<Long> cachedGeneration = new AtomicReference<>();
    /** Generation the last metadata probe saw, reported by {@link #probedVersion()}. It never becomes the pin. */
    private volatile String probedGeneration;

    // TODO: GCS retries are managed inside RetryHelper at the Storage client layer; intercepting
    // them here would require wrapping the Storage instance. Not counted in this PR.

    /**
     * Creates an object whose identity is equal only to itself, so it never shares footer-cache entries.
     * Providers must use the {@link StorageIdentity}-taking constructors so same-credential objects share.
     */
    public GcsStorageObject(Storage storage, String bucket, String objectName, StoragePath path) {
        this(StorageIdentity.unique(), storage, bucket, objectName, path);
    }

    public GcsStorageObject(Storage storage, String bucket, String objectName, StoragePath path, long length) {
        this(StorageIdentity.unique(), storage, bucket, objectName, path, length);
    }

    public GcsStorageObject(Storage storage, String bucket, String objectName, StoragePath path, long length, Instant lastModified) {
        this(StorageIdentity.unique(), storage, bucket, objectName, path, length, lastModified);
    }

    GcsStorageObject(StorageIdentity storageIdentity, Storage storage, String bucket, String objectName, StoragePath path) {
        if (storageIdentity == null) {
            throw new IllegalArgumentException("storageIdentity cannot be null");
        }
        if (storage == null) {
            throw new IllegalArgumentException("storage cannot be null");
        }
        if (bucket == null || bucket.isEmpty()) {
            throw new IllegalArgumentException("bucket cannot be null or empty");
        }
        if (objectName == null) {
            throw new IllegalArgumentException("objectName cannot be null");
        }
        if (path == null) {
            throw new IllegalArgumentException("path cannot be null");
        }
        this.storage = storage;
        this.bucket = bucket;
        this.objectName = objectName;
        this.path = path;
        this.storageIdentity = storageIdentity;
    }

    GcsStorageObject(StorageIdentity storageIdentity, Storage storage, String bucket, String objectName, StoragePath path, long length) {
        this(storageIdentity, storage, bucket, objectName, path);
        this.cachedLength = length;
    }

    GcsStorageObject(
        StorageIdentity storageIdentity,
        Storage storage,
        String bucket,
        String objectName,
        StoragePath path,
        long length,
        Instant lastModified
    ) {
        this(storageIdentity, storage, bucket, objectName, path, length);
        this.cachedLastModified = lastModified;
    }

    @Override
    public InputStream newStream() throws IOException {
        long startNanos = System.nanoTime();
        try {
            ReadChannel reader = openReader();
            return metered(new GcsTransientTypingInputStream(Channels.newInputStream(reader), path));
        } catch (StorageException e) {
            throw throwReadFailure("Failed to read object from", e);
        } finally {
            counters.addRequest(System.nanoTime() - startNanos, 0L);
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
            ReadChannel reader = openReader();
            reader.seek(position);
            // READ_TO_END: seek to position and read to the end of the object (no limit) — no length() lookup.
            if (toEnd == false) {
                reader.limit(position + length);
            }
            // The client turns a 416 into -1 on the first read (BaseStorageReadChannel), after newStream
            // has returned. RangeStartStream is where that shows up.
            return metered(new GcsTransientTypingInputStream(new RangeStartStream(Channels.newInputStream(reader), position, toEnd), path));
        } catch (StorageException e) {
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
    public int readBytes(long position, ByteBuffer target) throws IOException {
        if (target.hasRemaining() == false) {
            return 0;
        }
        long startNanos = System.nanoTime();
        int totalRead = 0;
        try {
            try (ReadChannel reader = openReader()) {
                reader.seek(position);
                reader.limit(position + target.remaining());
                while (target.hasRemaining()) {
                    int n = readFromChannel(reader, target);
                    if (n < 0) {
                        break;
                    }
                    totalRead += n;
                }
                return totalRead == 0 ? -1 : totalRead;
            }
        } catch (StorageException e) {
            throw throwReadFailure("Failed to read bytes from", e);
        } finally {
            counters.addRequest(System.nanoTime() - startNanos, totalRead);
        }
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

        // Allocate up front so the breaker decision and any OOM are surfaced synchronously via
        // the listener instead of escaping the executor's Runnable as an Error.
        int len = Math.toIntExact(length);
        final DirectReadBuffer drb;
        try {
            drb = factory.allocateWritableWindow(len);
        } catch (Exception e) {
            listener.onFailure(e);
            return () -> {};
        }
        ByteBuffer buffer = drb.buffer();
        long startNanos = System.nanoTime();
        AsyncReadHandle handle = new AsyncReadHandle(listener, drb, startNanos);

        try {
            executor.execute(() -> {
                if (handle.started.compareAndSet(false, true) == false || handle.failIfCancelled()) {
                    return;
                }
                int payloadBytes = 0;
                try {
                    ReadChannel reader = openReader();
                    handle.register(reader);
                    try {
                        handle.ensureNotCancelled();
                        reader.seek(position);
                        reader.limit(position + length);
                        while (buffer.hasRemaining()) {
                            handle.ensureNotCancelled();
                            int n = readFromChannel(reader, buffer);
                            if (n < 0) {
                                break;
                            }
                        }
                        buffer.flip();
                        payloadBytes = buffer.remaining();
                    } finally {
                        IOUtils.closeWhileHandlingException(reader);
                    }
                } catch (StorageException e) {
                    if (handle.failIfCancelled()) {
                        return;
                    }
                    handle.closeBuffer();
                    if (handle.tryCompleteListener()) {
                        counters.addRequest(System.nanoTime() - startNanos, 0L);
                        listener.onFailure(mapReadFailure("Failed to read bytes from", e));
                    }
                    return;
                } catch (Exception e) {
                    if (handle.failIfCancelled()) {
                        return;
                    }
                    handle.closeBuffer();
                    if (handle.tryCompleteListener()) {
                        counters.addRequest(System.nanoTime() - startNanos, 0L);
                        listener.onFailure(e);
                    }
                    return;
                }
                if (handle.failIfCancelled()) {
                    return;
                }
                if (handle.tryCompleteListener()) {
                    counters.addRequest(System.nanoTime() - startNanos, payloadBytes);
                    try {
                        listener.onResponse(drb);
                    } catch (Exception e) {
                        handle.closeBuffer();
                        throw e;
                    }
                } else {
                    handle.closeBuffer();
                }
            });
        } catch (RuntimeException e) {
            // Executor rejection (saturated queue, shutdown) — release the buffer eagerly so the
            // charge does not stay against the allocator for the lifetime of the JVM.
            handle.closeBuffer();
            if (handle.tryCompleteListener()) {
                listener.onFailure(e);
            }
            return () -> {};
        }
        return handle::cancel;
    }

    /**
     * Cancellation handle for one executor-blocking {@code ReadChannel} read. Queued reads release
     * their buffers on the cancelling thread. A speculative read already running leaves completion
     * to the worker so the next anchor cannot start until the channel and buffer are released.
     */
    private final class AsyncReadHandle {
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicBoolean started = new AtomicBoolean();
        private final boolean speculative = StorageRetryCancellation.isSpeculativeRead();
        private final AtomicBoolean listenerDone = new AtomicBoolean();
        private final AtomicBoolean bufferClosed = new AtomicBoolean();
        private final AtomicReference<ReadChannel> channel = new AtomicReference<>();
        private final ActionListener<DirectReadBuffer> listener;
        private final DirectReadBuffer buffer;
        private final long startNanos;

        AsyncReadHandle(ActionListener<DirectReadBuffer> listener, DirectReadBuffer buffer, long startNanos) {
            this.listener = listener;
            this.buffer = buffer;
            this.startNanos = startNanos;
        }

        void register(ReadChannel reader) {
            channel.set(reader);
            if (cancelled.get()) {
                IOUtils.closeWhileHandlingException(reader);
            }
        }

        boolean tryCompleteListener() {
            return listenerDone.compareAndSet(false, true);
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

        boolean failIfCancelled() {
            if (cancelled.get() == false) {
                return false;
            }
            closeBuffer();
            notifyCancelled();
            return true;
        }

        void notifyCancelled() {
            if (tryCompleteListener()) {
                counters.addRequest(System.nanoTime() - startNanos, 0L);
                listener.onFailure(new TaskCancelledException("read cancelled"));
            }
        }

        void cancel() {
            if (cancelled.compareAndSet(false, true) == false) {
                return;
            }
            if (started.compareAndSet(false, true)) {
                closeBuffer();
                notifyCancelled();
            } else {
                try {
                    if (speculative == false) {
                        notifyCancelled();
                    }
                } finally {
                    IOUtils.closeWhileHandlingException(channel.get());
                }
            }
        }

        void ensureNotCancelled() {
            if (cancelled.get()) {
                throw new TaskCancelledException("read cancelled");
            }
        }
    }

    @Override
    public boolean supportsNativeAsync() {
        return true;
    }

    @Override
    public boolean readBytesAsyncReleasesExecutor() {
        return false;
    }

    @SuppressForbidden(reason = "GCS ReadChannel is not a FileChannel; Channels.* helpers do not apply")
    private static int readFromChannel(ReadChannel reader, ByteBuffer target) throws IOException {
        return reader.read(target);
    }

    /**
     * Best-effort extraction of a {@code Retry-After} hint from the GCS exception cause chain.
     * Works for HTTP JSON transport (cause chain contains {@link HttpResponseException}); returns 0
     * for gRPC transport or when the header is absent.
     * <p>
     * Walks the full chain rather than stopping on the first {@link HttpResponseException} that lacks the
     * header, so a nested exception carrying the header is still found even if an outer wrapper has none.
     */
    static long retryAfterMsFromChain(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof HttpResponseException hre) {
                HttpHeaders headers = hre.getHeaders();
                if (headers != null) {
                    String retryAfter = headers.getRetryAfter();
                    if (retryAfter != null) {
                        return ExternalUnavailableException.parseRetryAfterMs(retryAfter);
                    }
                }
                // No header on this HRE — keep walking in case a deeper exception carries one.
            }
        }
        return 0L;
    }

    /**
     * Maps a failure from the GCS client into the exception to surface to ES|QL. A retryable transport
     * status (5xx/429) becomes an {@link ExternalUnavailableException} (503 — the read may succeed on
     * retry, with the throttle flag set for 429/503); a missing object or any other failure becomes an
     * {@link IOException}, which the external source operator classifies as a client-class 400. Returns
     * (never throws) so both the synchronous and async read paths can route it.
     */
    private Exception mapReadFailure(String context, Throwable cause) {
        if (cause instanceof StorageException se) {
            if (ExternalUnavailableException.isRetryableStatus(se.getCode())) {
                boolean throttling = ExternalUnavailableException.isThrottlingStatus(se.getCode());
                long retryAfterMs = throttling ? retryAfterMsFromChain(se) : 0L;
                Condition condition = throttling ? Condition.STORE_THROTTLED : Condition.STORE_UNAVAILABLE;
                logger.debug("GCS {} for [{}]", condition, path.objectName(), cause);
                return new ExternalUnavailableException(condition, path, "HTTP " + se.getCode(), "", throttling, retryAfterMs);
            }
            if (se.getCode() == 412) {
                logger.debug("GCS precondition failed for [{}]", path.objectName(), cause);
                return new ExternalObjectChangedException(path);
            }
            if (se.getCode() == 404) {
                logger.debug("GCS object not found for [{}]", path.objectName(), cause);
                return new ExternalClientException(Condition.OBJECT_NOT_FOUND, path, "", "");
            }
        }
        logger.debug("Unrecognized read failure for [{}]", path.objectName(), cause);
        return new IOException(context + " [" + path.objectName() + "]: " + GcsFailureDetail.of(cause));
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
        Long pinned = cachedGeneration.get();
        return pinned == null ? null : Long.toString(pinned);
    }

    /** The generation the metadata probe saw. Reads are not conditional on it until a pin is seeded from it. */
    @Override
    public String probedVersion() {
        return probedGeneration;
    }

    private ReadChannel openReader() {
        pinGenerationIfNeeded();
        BlobId id = BlobId.of(bucket, objectName);
        Long generation = cachedGeneration.get();
        if (generation != null) {
            return storage.reader(id, Storage.BlobSourceOption.generationMatch(generation));
        }
        return storage.reader(id);
    }

    /**
     * Acquires the generation pin for the reader about to be opened. GCS {@code ReadChannel} does not
     * expose a generation, so the only source is a metadata GET.
     * <p>
     * A {@code 403} means metadata access is denied while object reads may still be permitted — the
     * case {@link #fetchMetadataViaRangeRead} exists for. Failing the open there would make every read
     * on such a bucket fail, so the reader is opened unpinned instead: {@link #contentGeneration()}
     * stays {@code null} and the resume layer falls back to its size check plus its refusal to adopt a
     * generation that only appears after bytes were delivered. Other statuses (5xx, throttling)
     * propagate so the whole open is retried rather than silently downgraded to an unpinned read.
     * <p>
     * Mockito tests that do not stub {@code storage.get} also keep the unpinned path ({@code get}
     * returns {@code null}).
     */
    private void pinGenerationIfNeeded() {
        // A seeded generation can arrive without a size. Still read the blob so knownLength() is set
        // before this open returns; a short body is then the tail of the object, not a premature end.
        if (cachedGeneration.get() != null && cachedLength != null) {
            return;
        }
        try (StorageRequestGate.PhysicalRequest ignored = StorageRequestGate.enterPhysicalRequest()) {
            observeBlobGeneration(storage.get(BlobId.of(bucket, objectName)));
        } catch (TaskCancelledException e) {
            throw e;
        } catch (StorageException e) {
            if (e.getCode() != 403) {
                throw e;
            }
            logger.debug("GCS metadata access denied for [{}]; opening the reader without a generation pin", path);
        }
    }

    /**
     * Seeds the generation pin with the generation a listing reported, so the reader opens with {@code generationMatch}
     * from its first request. A version that is not a generation number leaves the object unpinned.
     */
    void seedVersion(String version) {
        if (version == null) {
            return;
        }
        try {
            cachedGeneration.compareAndSet(null, Long.parseLong(version));
        } catch (NumberFormatException e) {
            // Not a generation number: the object stays unpinned, and so unversioned for the footer cache.
        }
    }

    /**
     * Adopts the generation of a metadata GET issued on the read path as the pin, and refreshes the
     * cached size from it. Never overwrites an existing pin, and refreshes the size only from the
     * pinned generation — a newer generation's size is not what the pinned readers will deliver.
     */
    private void observeBlobGeneration(Blob blob) {
        if (blob == null || blob.getGeneration() == null) {
            return;
        }
        Long generation = blob.getGeneration();
        Long pinned = cachedGeneration.get();
        if (pinned == null) {
            if (cachedGeneration.compareAndSet(null, generation)) {
                pinned = generation;
            } else {
                pinned = cachedGeneration.get();
            }
        }
        if (pinned.equals(generation) == false) {
            throw new ExternalObjectChangedException(path);
        }
        if (blob.getSize() != null) {
            cachedLength = blob.getSize();
        }
    }

    private void fetchMetadata() throws IOException {
        try {
            Blob blob;
            try (StorageRequestGate.PhysicalRequest ignored = StorageRequestGate.enterPhysicalRequest()) {
                blob = storage.get(BlobId.of(bucket, objectName));
            }
            ExternalPlanningIo.addMetadataGet(0);
            if (blob != null) {
                cachedExists = true;
                probedGeneration = blob.getGeneration() == null ? null : Long.toString(blob.getGeneration());
                // exists()/length()/lastModified() must not establish or move the read pin, and must not
                // report a newer generation's size as the size the pinned readers will deliver.
                Long pinned = cachedGeneration.get();
                boolean pinnedElsewhere = pinned != null && pinned.equals(blob.getGeneration()) == false;
                if (pinnedElsewhere == false && blob.getSize() != null) {
                    cachedLength = blob.getSize();
                }
                if (blob.getUpdateTimeOffsetDateTime() != null) {
                    cachedLastModified = blob.getUpdateTimeOffsetDateTime().toInstant();
                }
            } else {
                setNotFound();
            }
        } catch (TaskCancelledException e) {
            throw e;
        } catch (StorageException e) {
            ExternalPlanningIo.addMetadataGet(0);
            if (e.getCode() == 404) {
                setNotFound();
            } else if (e.getCode() == 403) {
                fetchMetadataViaRangeRead();
            } else {
                logger.debug("GCS metadata unavailable for [{}]", path.objectName(), e);
                throw new ExternalClientException(Condition.METADATA_UNAVAILABLE, path, GcsFailureDetail.of(e), "");
            }
        }
    }

    private void fetchMetadataViaRangeRead() throws IOException {
        boolean objectExists;
        // Unpinned by construction: this path is already the 403-metadata fallback, so going through
        // openReader() would only spend another storage.get() that answers the same 403.
        try (
            StorageRequestGate.PhysicalRequest ignored = StorageRequestGate.enterPhysicalRequest();
            ReadChannel reader = storage.reader(BlobId.of(bucket, objectName))
        ) {
            reader.limit(1);
            try (InputStream is = Channels.newInputStream(reader)) {
                objectExists = is.read() >= 0;
            }
            ExternalPlanningIo.addMetadataGet(objectExists ? 1 : 0);
        } catch (TaskCancelledException e) {
            throw e;
        } catch (Exception e) {
            ExternalPlanningIo.addMetadataGet(0);
            if (e instanceof StorageException se && se.getCode() == 404) {
                setNotFound();
                return;
            }
            logger.debug("GCS metadata unavailable (range read also failed) for [{}]", path.objectName(), e);
            ExternalClientException metadataEx = new ExternalClientException(
                Condition.METADATA_UNAVAILABLE,
                path,
                GcsFailureDetail.of(e),
                ""
            );
            metadataEx.setDetail("metadata access denied and range read also failed");
            throw metadataEx;
        }

        if (objectExists) {
            cachedExists = true;
            // GCS ReadChannel does not expose Content-Range; length cannot be determined
            // from a range read. The caller must know the length from listing (glob expansion).
            if (cachedLength == null) {
                throw new IOException(
                    "Failed to determine external object size: "
                        + "GCS metadata access denied and object size cannot be determined from a range read. "
                        + "Use glob patterns (which include size from listing) instead of direct file paths."
                );
            }
        } else {
            setNotFound();
        }
    }

    private void setNotFound() {
        cachedExists = false;
        cachedLength = 0L;
        cachedLastModified = null;
    }

    String bucket() {
        return bucket;
    }

    String objectName() {
        return objectName;
    }

    @Override
    public String toString() {
        return "GcsStorageObject[" + path.objectName() + "]";
    }

    /**
     * A GCS range read reports "range not satisfiable" as a clean end of stream on the first read, not as a
     * status on {@code newStream}. An empty start at byte 0 is an empty object: pin the length before
     * returning so a retry layer, which still has no size, does not call the empty body a premature end.
     * An empty start of a closed range that begins later is the same refusal S3 and Azure surface as a 416,
     * and it must not be retried.
     */
    private final class RangeStartStream extends FilterInputStream {
        private final long position;
        private final boolean toEnd;
        private boolean delivered;

        RangeStartStream(InputStream in, long position, boolean toEnd) {
            super(in);
            this.position = position;
            this.toEnd = toEnd;
        }

        @Override
        public int read() throws IOException {
            int n = in.read();
            if (n >= 0) {
                delivered = true;
                return n;
            }
            return empty();
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = in.read(b, off, len);
            if (n > 0) {
                delivered = true;
                return n;
            }
            return n < 0 ? empty() : n;
        }

        private int empty() {
            if (delivered || position == 0L || toEnd) {
                if (delivered == false && position == 0L && cachedLength == null) {
                    cachedLength = 0L;
                    cachedExists = true;
                }
                return -1;
            }
            throw new ExternalClientException(Condition.MALFORMED_DATA, path, "HTTP 416", "");
        }
    }
}
