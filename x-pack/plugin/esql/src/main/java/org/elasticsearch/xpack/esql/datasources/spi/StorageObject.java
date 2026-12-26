/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

/**
 * Unified interface for storage object access.
 * <p>
 * Simple providers: implement sync methods - async wrapping is automatic.
 * Async-capable providers (HTTP, S3): override async methods for native non-blocking I/O.
 * <p>
 * Provides metadata access and methods to open streams for reading.
 * Uses standard Java InputStream for compatibility with existing Elasticsearch code.
 * Random access is handled via range-based reads (like BlobContainer pattern).
 * <p>
 * {@link #close()} cancels an in-flight {@link #newStream} GET on providers that override it
 * (S3). The default is a no-op; HTTP does not currently cancel a hung open. Decorators must
 * forward it. Streams returned by {@link #newStream()} and {@link #newStream(long, long)} are
 * still closed by callers; {@link #close()} is the hung-open path when no stream exists yet.
 */
public interface StorageObject {

    /**
     * Transfer buffer size used by the default {@link #readBytes(long, ByteBuffer)} when
     * reading into a direct ByteBuffer via an InputStream. Kept small to avoid large
     * stack allocations while still being efficient for typical I/O page sizes.
     */
    int TRANSFER_BUFFER_SIZE = 8192;

    /**
     * Identifies the storage configuration (endpoint, credential identity) this object was obtained
     * from. Two objects with the same identity, path, and length may share a footer cache entry;
     * objects with different identities must not.
     * <p>
     * Credential-scoped providers (S3, GCS, Azure, HTTP) must return an identity derived from their
     * endpoint and credential settings. Providers with no per-data-source configuration (local files,
     * Arrow Flight) declare their own private singleton, never one shared with another provider type.
     * Objects whose content is not addressable by path (in-memory chunks, single-use streams) return an
     * identity equal only to itself.
     * <p>
     * <b>Decorator implementations must explicitly override this and return
     * {@code delegate.storageIdentity()}</b>; there is deliberately no default, so a new decorator
     * cannot silently fall back to an identity that bypasses its delegate's credential scope.
     */
    StorageIdentity storageIdentity();

    // === SYNC API (required) ===

    /**
     * Sentinel {@code length} for {@link #newStream(long, long)} meaning "read from {@code position} to the end
     * of the object" — the open-ended form. It exists because the total length is not always knowable up front
     * (e.g. a compressed object has no addressable length), so the open-ended read must signal "to the end" with
     * this marker rather than by computing {@code length() - position}.
     */
    long READ_TO_END = -1L;

    /**
     * Opens an input stream for sequential reading of the whole object, from the beginning to the end.
     * <p>
     * The default is {@code newStream(0, READ_TO_END)}, so the whole-object read shares the open-ended code path
     * (and, through the decorator chain, its resilience). A provider may override this for a plain whole-object GET.
     * Heap-backed objects may return {@link ByteRegionInputStream}; format readers that parse in place must
     * test {@code instanceof} on that stream before wrapping it.
     */
    default InputStream newStream() throws IOException {
        return newStream(0, READ_TO_END);
    }

    /**
     * Opens an input stream for reading a byte range. A {@code length} of {@link #READ_TO_END} reads from
     * {@code position} to the end of the object (the open-ended form) — essential for streams whose total length
     * is not available. Providers MUST translate {@code READ_TO_END} into a native open-ended read (e.g. HTTP
     * {@code Range: bytes=position-}) and MUST NOT require {@link #length()} to serve it; an empty object (or
     * {@code position} at/after the end) yields an empty stream.
     * <p>
     * Critical for columnar formats like Parquet that read specific column chunks. For reading object footers,
     * use a bounded length: {@code newStream(length() - footerSize, footerSize)}.
     */
    InputStream newStream(long position, long length) throws IOException;

    /** Returns the object size in bytes. */
    long length() throws IOException;

    /**
     * Object size in bytes if already known without performing I/O (a listing hint, a prior GET's
     * {@code Content-Length} / {@code Content-Range} total, or a constructor-supplied size).
     * Returns {@link #READ_TO_END} when the size is not known. Implementations must not issue a
     * HEAD or GET to serve this; use {@link #length()} when a definitive size is required.
     * <p>
     * A successful GET should refresh this to the size of the generation that was actually opened,
     * so a listing size that has gone stale after a rewrite is not treated as the expected byte count.
     */
    default long knownLength() {
        return READ_TO_END;
    }

    /**
     * Opaque identifier of the object generation this instance's reads are <em>pinned</em> to
     * (S3/HTTP/Azure ETag, GCS generation number, ...). Implementations normally send this as
     * {@code If-Match} / {@code generationMatch}; a compatibility store that does not implement the
     * conditional header must instead validate the generation returned by every successful response.
     * {@code null} when no pin has been acquired: before the first read, or when the store cannot
     * supply one (metadata access denied, weak ETag only).
     * <p>
     * This is deliberately <em>not</em> "the last generation seen anywhere". A metadata-only request
     * (HEAD, {@code getProperties}, {@code objects.get}) may well see a newer generation than the one
     * the open readers are pinned to, and reporting that here would make a perfectly valid resume
     * look like a mid-read rewrite. Implementations must therefore acquire the pin only from a
     * request that transfers object bytes (or, for GCS, the metadata GET issued specifically to
     * acquire the pin), never from a metadata-only request, and must not move it once set. Pin
     * acquisition must be atomic: concurrent first reads from different generations cannot both succeed.
     * <p>
     * The one exception is a pin seeded from a listing version (see {@link #version()}), set before the first request
     * so that the first read is already conditional on the version the listing reported. Such a pin has not been
     * observed on a response from this object.
     */
    default String contentGeneration() {
        return null;
    }

    /**
     * Version of this object for addressing the footer caches: the ETag, generation or modification time that the
     * listing or a probe reported when this instance was created, or else the pin its own reads acquired. Unlike
     * {@link #contentGeneration()} it is available before any read, because the listing supplies it. {@code null}
     * when no version is known, and such an object is not footer-cached, so an overwrite can never be answered from
     * a footer that was read for an earlier version.
     * <p>
     * Decorators must return {@code delegate.version()}, as they do for {@link #contentGeneration()}.
     */
    @Nullable
    default String version() {
        return contentGeneration();
    }

    /**
     * The version that this object's existence or metadata probe saw, for a caller that found the object by probing
     * and then records that version in a listing entry. Unlike {@link #version()} it never comes from a pin, and a probe
     * does not acquire the read pin: the object a later read opens is seeded with this version, so its first read is
     * conditional on it. {@code null} when the probe saw no version. Defaults to {@link #version()}, which is right for a
     * store whose probe already establishes the pin.
     * <p>
     * Decorators must return {@code delegate.probedVersion()}.
     */
    @Nullable
    default String probedVersion() {
        return version();
    }

    /**
     * File length for {@link org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache} and
     * {@link org.elasticsearch.xpack.esql.datasources.cache.ParsedFooterCache} keys. Range views
     * ({@code offset}/{@code length} splits) must return the underlying object's full size, not
     * the view span, so split discovery and execution share one {@code (path, fileLength)} entry.
     */
    default long lengthForFooterCacheKey() throws IOException {
        return length();
    }

    /**
     * Maps a read position in this object's coordinate space to an offset in the object identified
     * by {@link #lengthForFooterCacheKey()}. Identity by default. Range views add their start so a
     * {@code FooterByteCache} suffix check uses file-absolute coordinates, matching
     * {@link #startReadBytesAsync} which also translates before the backend GET.
     */
    default long offsetForFooterCache(long position) {
        return position;
    }

    /** Returns the last modification time, or null if not available. */
    Instant lastModified() throws IOException;

    /** Checks if the object exists. */
    boolean exists() throws IOException;

    /** Returns the path of this object. */
    StoragePath path();

    /**
     * Ends this object's current read. Cancels an in-flight {@link #newStream} GET and closes any
     * stream this object still holds. Drain-to-reuse vs drop-socket vs cancel-request is decided
     * by the leaf from that GET's state; callers do not pick a cleanup policy.
     * <p>
     * Default is a no-op (nothing in flight). Decorators must forward to the delegate.
     */
    default void close() throws IOException {}

    /**
     * Closes {@code stream}. Alias of {@link InputStream#close()}: the stream (or its leaf) already
     * decides drain vs drop. Prefer {@link #close()} when no stream has been returned yet (hung
     * {@link #newStream}).
     */
    default void abortStream(InputStream stream) throws IOException {
        stream.close();
    }

    // === ASYNC API (optional - default wraps sync) ===

    /**
     * Async byte read with ActionListener callback.
     * <p>
     * Default implementation wraps the sync {@link #readBytes(long, ByteBuffer)} method in an executor.
     * Override this method for native async I/O (e.g., HTTP sendAsync, S3AsyncClient).
     * <p>
     * Columnar formats (Parquet) can use this for parallel chunk reads when
     * {@link #supportsNativeAsync()} returns true.
     * <p>
     * <b>Returned buffer contract:</b> the {@link DirectReadBuffer#buffer()} delivered to the
     * listener has {@code remaining()} equal to the number of bytes actually read, and
     * {@code capacity()} of at least {@code length}. Callers must not assume exact capacity —
     * consumers must use {@code remaining()} (or {@code limit() - position()}) to size their
     * work. Implementations call {@link DirectBufferFactory#allocateWritableWindow(int)} so an
     * over-sized factory buffer cannot be filled past the request. The buffer is not required
     * to be direct; production factories return a heap {@code byte[]} view.
     * <p>
     * On end-of-content at {@code position} the buffer is delivered with {@code remaining() == 0}.
     *
     * <p>
     * <b>Buffer ownership:</b> the storage object obtains exactly one {@link DirectReadBuffer} of
     * {@code length} bytes from {@code factory}. The caller must invoke {@link DirectReadBuffer#close()}
     * once the bytes have been consumed; closing releases the buffer (breaker charge for heap,
     * native memory for Arrow-backed factories). See {@link DirectReadBuffer} for the contract.
     *
     * <p>
     * <b>Implementation contract:</b> if the read fails, implementations must close the
     * {@link DirectReadBuffer} before calling {@code listener.onFailure()}. Callers that fan out
     * reads across multiple merged ranges rely on this invariant to avoid double-releasing buffers
     * from the successfully-completed sibling ranges on the failure path. Ownership transfers to
     * the caller only when {@code listener.onResponse()} returns normally; the default
     * {@code readBytesAsync} and providers implementing their own async reads are responsible for
     * closing the {@link DirectReadBuffer} on a failed handoff before propagating the failure
     * (wrappers such as {@code RangeStorageObject}'s short-circuit EOF path do not cover failed
     * handoffs). An {@link Error} is treated as fatal
     * ({@code ElasticsearchUncaughtExceptionHandler}), so buffer cleanup is not guaranteed.
     *
     * @param position the starting byte position
     * @param length the number of bytes to read
     * @param factory produces the {@link DirectReadBuffer} the bytes are read into; the storage
     *            object allocates from it exactly once, through
     *            {@link DirectBufferFactory#allocateWritableWindow(int)} with {@code length}
     * @param executor executor for running the async operation
     * @param listener callback for the result or failure
     */
    default void readBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        if (length < 0) {
            listener.onFailure(new IllegalArgumentException("length must be non-negative, got: " + length));
            return;
        }
        if (length > Integer.MAX_VALUE) {
            listener.onFailure(new IllegalArgumentException("length must fit in an int for async reads, got: " + length));
            return;
        }
        // Allocate on the calling thread so a breaker trip or OOM surfaces synchronously via
        // the listener instead of escaping the executor's Runnable as an Error and leaving the
        // listener permanently uncompleted.
        final DirectReadBuffer drb;
        boolean submitted = false;
        // Safe without volatile: execute() throws only before task start or after running inline here.
        boolean[] started = { false };
        try {
            drb = factory.allocateWritableWindow((int) length);
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        try {
            executor.execute(() -> {
                started[0] = true;
                boolean handedOff = false;
                try {
                    try {
                        int read = Math.max(0, readBytes(position, drb.buffer()));
                        drb.buffer().position(0).limit(read);
                    } catch (Exception e) {
                        handedOff = true;
                        drb.close();
                        listener.onFailure(e);
                        return;
                    }
                    // Deliver outside the I/O catch so a throw from onResponse does not
                    // invoke listener.onFailure after listener.onResponse.
                    listener.onResponse(drb);
                    handedOff = true;
                } catch (Exception e) {
                    if (handedOff == false) {
                        try {
                            drb.close();
                        } catch (Exception closeEx) {
                            if (closeEx != e) {
                                e.addSuppressed(closeEx);
                            }
                        }
                    }
                    throw e;
                }
            });
            submitted = true;
        } finally {
            if (submitted == false && started[0] == false) {
                // Executor rejected (saturated queue, shutdown) — release the buffer eagerly so it
                // does not stay charged against the breaker for the lifetime of the JVM.
                drb.close();
            }
        }
    }

    /**
     * Starts {@link #readBytesAsync} and returns a handle that cancels the in-flight GET if still
     * running. The default handle is a no-op; providers whose native client exposes a cancellable
     * future (S3 SDK {@code getObject}) must override this so prefetch cancel aborts the HTTP
     * request instead of leaving it running.
     * <p>
     * A leaf may override {@link #readBytesAsync} <em>or</em> this method with mutual delegation,
     * not both. If {@code readBytesAsync} forwards here, a missing-native-client fallback must
     * call {@code super.readBytesAsync} (the default I/O implementation) and return a no-op handle.
     * {@code super.startReadBytesAsync} re-enters the virtual {@code readBytesAsync} and overflows
     * the stack. {@code StorageObject.super.readBytesAsync} is only legal on a class that implements
     * this interface directly.
     */
    default Releasable startReadBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        readBytesAsync(position, length, factory, executor, listener);
        return () -> {};
    }

    /**
     * Async start with optional permit barge. Default ignores {@code barge} and delegates to
     * {@link #startReadBytesAsync(long, long, DirectBufferFactory, Executor, ActionListener)}.
     * Limiters honor {@code barge}: untimed try-acquire so a retry continuation never parks.
     * Wrappers that sit between retry and the limiter must forward {@code barge}.
     */
    default Releasable startReadBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        return startReadBytesAsync(position, length, factory, executor, listener);
    }

    /**
     * Async byte read into a caller-provided ByteBuffer.
     * <p>
     * Avoids per-call allocation by reading directly into the target buffer.
     * For heap-backed buffers, reads directly into the backing array.
     * For direct buffers, falls back to allocating a temporary array.
     * <p>
     * The buffer's position is advanced by the number of bytes read.
     * The listener receives the number of bytes actually read.
     *
     * @param position the starting byte position in the storage object
     * @param target the ByteBuffer to read into; bytes are written starting at {@code target.position()}
     * @param executor executor for running the async operation
     * @param listener callback with the number of bytes read, or failure
     */
    default void readBytesAsync(long position, ByteBuffer target, Executor executor, ActionListener<Integer> listener) {
        try {
            executor.execute(() -> {
                int toRead = target.remaining();
                try (InputStream stream = newStream(position, toRead)) {
                    if (target.hasArray()) {
                        int totalRead = 0;
                        int off = target.arrayOffset() + target.position();
                        while (totalRead < toRead) {
                            int n = stream.read(target.array(), off + totalRead, toRead - totalRead);
                            if (n < 0) {
                                break;
                            }
                            totalRead += n;
                        }
                        target.position(target.position() + totalRead);
                        listener.onResponse(totalRead);
                    } else {
                        byte[] bytes = stream.readAllBytes();
                        target.put(bytes);
                        listener.onResponse(bytes.length);
                    }
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            });
        } catch (RejectedExecutionException e) {
            listener.onFailure(e);
        }
    }

    // === POSITIONAL BYTE-BUFFER API (optional - enables zero-copy for columnar formats) ===

    /**
     * Reads bytes from a specific position directly into a {@link ByteBuffer}.
     * <p>
     * This is a positional, stateless read: each call specifies the position explicitly,
     * so no mutable cursor state is needed. Providers override this to enable zero-copy I/O:
     * <ul>
     *   <li>Local files: {@code FileChannel.read(target, position)} reads from OS page cache
     *       directly into both heap and direct buffers with no intermediate copies.</li>
     *   <li>GCS: {@code ReadChannel.read(target)} reads natively into the ByteBuffer.</li>
     *   <li>S3/HTTP/Azure: The default stream-based implementation is used; for heap-backed
     *       buffers it reads directly into the backing array, for direct buffers it uses
     *       a small chunked transfer buffer (8 KB) instead of allocating a full-size temporary array.</li>
     * </ul>
     * <p>
     * The buffer's position is advanced by the number of bytes read.
     *
     * @param position the starting byte position in the storage object
     * @param target the ByteBuffer to read into; bytes are written starting at {@code target.position()}
     * @return the number of bytes actually read, or -1 if the position is at or past end of content
     * @throws IOException if an I/O error occurs
     */
    default int readBytes(long position, ByteBuffer target) throws IOException {
        if (target.hasRemaining() == false) {
            return 0;
        }
        try (InputStream stream = newStream(position, target.remaining())) {
            if (target.hasArray()) {
                int totalRead = 0;
                int off = target.arrayOffset() + target.position();
                int toRead = target.remaining();
                while (totalRead < toRead) {
                    int n = stream.read(target.array(), off + totalRead, toRead - totalRead);
                    if (n < 0) {
                        break;
                    }
                    totalRead += n;
                }
                if (totalRead == 0) {
                    return -1;
                }
                target.position(target.position() + totalRead);
                return totalRead;
            } else {
                byte[] buf = new byte[Math.min(target.remaining(), TRANSFER_BUFFER_SIZE)];
                int totalRead = 0;
                while (target.hasRemaining()) {
                    int toRead = Math.min(buf.length, target.remaining());
                    int n = stream.read(buf, 0, toRead);
                    if (n < 0) {
                        break;
                    }
                    target.put(buf, 0, n);
                    totalRead += n;
                }
                return totalRead == 0 ? -1 : totalRead;
            }
        }
    }

    /**
     * Returns true if this object has native async support.
     * <p>
     * Columnar formats (Parquet) can use this to determine whether to use
     * {@link #readBytesAsync} for parallel chunk reads instead of sequential
     * stream-based reads.
     *
     * @return true if {@link #readBytesAsync} has a native implementation, false if it uses the default sync wrapper
     */
    default boolean supportsNativeAsync() {
        return false;
    }

    /**
     * Whether {@link #readBytesAsync} returns the {@code executor} thread before the GET completes.
     * The default implementation submits blocking I/O on {@code executor} and returns {@code false}.
     * Native clients that complete on their own I/O pool (S3, Azure, HTTP) return {@code true}.
     * GCS overrides {@code readBytesAsync} but still blocks {@code executor}, so it returns
     * {@code false} even though {@link #supportsNativeAsync()} is {@code true} for read-path
     * parallel chunks.
     */
    default boolean readBytesAsyncReleasesExecutor() {
        return false;
    }

    // === METRICS API (optional - default returns the zero-valued snapshot) ===

    /**
     * Returns cumulative I/O counters for reads against this object.
     * <p>
     * Implementations that don't track I/O return {@link StorageObjectMetrics#ZERO}.
     * Decorator wrappers must delegate to the wrapped object so counters are
     * attributed to the underlying store, not the wrapper layer.
     */
    default StorageObjectMetrics metrics() {
        return StorageObjectMetrics.ZERO;
    }

    /**
     * Snapshot of per-object disk-cache activity accumulated on this storage object.
     * Implementations that do not sit in front of a disk cache return {@link DiskCacheStats#ZERO}.
     * Decorator wrappers must forward to the wrapped object so counters propagate through the
     * decorator chain.
     */
    default DiskCacheStats diskCacheStats() {
        return DiskCacheStats.ZERO;
    }

    /**
     * Attaches a query/operator-owned disk-cache collector so asynchronous cache events
     * (including writes, drops, and evictions completing after this object closes) attribute
     * directly to {@code target}. Returns {@code true} if a collector was attached.
     */
    default boolean attachDiskCacheStats(DiskCacheStatsCounters target) {
        return false;
    }

    /**
     * Attaches the node telemetry sink and the storage {@code scheme} dimension so that this object's
     * read/retry events are published to {@link ExternalSourceMetrics} (in addition to the profile
     * counters surfaced by {@link #metrics()}). Called once by the operator wiring when it opens the
     * object. Decorator wrappers must forward to the wrapped object so the metrics attach to the underlying
     * store, not the wrapper layer. Implementations with no I/O counters implement it as an explicit no-op.
     * There is no default: a silent default let decorators drop the attach without any failure.
     */
    void attachMetrics(ExternalSourceMetrics metrics, String scheme);

    /**
     * Binds {@code io} to the query-budget scheduler that will grant this object's GETs.
     * The default is a no-op for objects with no query budget.
     */
    default void bindRowGroup(RowGroupIo io) {}

    /**
     * Timeout in milliseconds exposed by query-budget decorators for permit-acquire waits.
     * Parquet coalesced PER_GET byte admission no longer reads this; that path uses tickets.
     * Decorators that wrap a query budget still return {@link QueryAdmission#DEFAULT_ACQUIRE_TIMEOUT_MS}
     * (or the budget acquire timeout) so tests and any remaining permit-wait callers can observe it.
     */
    default long admissionWaitTimeoutMs() {
        return QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS;
    }
}
