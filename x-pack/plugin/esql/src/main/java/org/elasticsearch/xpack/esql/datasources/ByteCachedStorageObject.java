/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.common.BufferFillScope;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIoAffinity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;

/**
 * A {@link StorageObject} that serves its reads from the {@link DatasetByteCache} when the object has a version and a known length,
 * and passes them to its delegate otherwise. The wrapper decides per read from the version, the length and the entry point; it never
 * looks at the file type.
 *
 * <p>Async reads are filled by the cache's fill pool through a second delegate object, because a fill may outlive the read that
 * started it; closing this object closes that one, which ends the fills it started. Blocking reads ({@link #readBytes} and
 * streams) fill their own gaps on the reading thread through this object's delegate, so closing the stream or this object ends
 * the fill as it would end an uncached read.
 *
 * <p>The executor an async read is given runs only reads that go around the cache. A hit completes on the calling thread and a miss
 * on the thread that filled it: the fill pool, or the thread of a blocking read that was filling the same bytes. A native async read
 * likewise completes on its client's threads rather than on the executor.
 *
 * <p>A failure that came from the fetch itself is passed to the caller. Any other failure means the cache could not serve the read,
 * and the read is re-issued on the delegate.
 */
final class ByteCachedStorageObject implements StorageObject, ResumeBypassingStorageObject {

    private static final Logger logger = LogManager.getLogger(ByteCachedStorageObject.class);

    /** Size of a stream's refill buffer. */
    static final int STREAM_BUFFER_SIZE = 256 * 1024;

    private final StorageObject delegate;
    private final ByteCachedStorageProvider provider;
    private final DatasetByteCache cache;
    private final Waits waits = new Waits();
    private volatile StorageObject fillObject;
    private volatile ExternalSourceMetrics attachedMetrics;
    private volatile String attachedScheme;

    ByteCachedStorageObject(StorageObject delegate, ByteCachedStorageProvider provider, DatasetByteCache cache) {
        this.delegate = delegate;
        this.provider = provider;
        this.cache = cache;
    }

    StorageObject delegate() {
        return delegate;
    }

    // === async reads ===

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
        return startReadBytesAsync(position, length, factory, executor, listener, false);
    }

    @Override
    public Releasable startReadBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        ByteCacheKey key = ByteCacheKey.keyFor(delegate);
        if (key == null || length <= 0 || length > Integer.MAX_VALUE || position < 0 || position + length > key.fileLength()) {
            cache.counters().notCacheable.increment();
            return delegate.startReadBytesAsync(position, length, factory, executor, listener, barge);
        }
        final DirectReadBuffer result;
        try {
            result = factory.allocateWritableWindow((int) length);
        } catch (Exception e) {
            listener.onFailure(e);
            return () -> {};
        }
        final ByteBuffer target = result.buffer();
        final ByteRange rangeToRead = ByteRange.of(position, position + length);
        final ByteRange rangeToWrite = pageAligned(rangeToRead, key.fileLength());
        final SharedBlobCacheService<ByteCacheKey>.CacheFile cacheFile = cacheFile(key);
        // A fallback can start on another reader's fill thread, so it starts with the caller's storage affinity and cancellation, as
        // the caller's own read would have, and the handle returned here cancels it.
        final StorageIoAffinity.Scope affinity = StorageIoAffinity.current();
        final BooleanSupplier cancellation = StorageRetryCancellation.current();
        final AtomicBoolean released = new AtomicBoolean();
        final AtomicReference<Releasable> fallbackRead = new AtomicReference<>();
        final ActionListener<Integer> completion = new ActionListener<>() {
            // Once the result is handed over it belongs to the caller: a throw from the caller's listener must not release it or
            // complete the listener a second time through the failure path.
            private final AtomicBoolean handedOver = new AtomicBoolean();

            @Override
            public void onResponse(Integer read) {
                if (handedOver.compareAndSet(false, true) == false) {
                    return;
                }
                try {
                    target.position(0).limit(read);
                    cache.counters().readBytes.add(read);
                } catch (Exception e) {
                    result.close();
                    listener.onFailure(e);
                    return;
                }
                try {
                    listener.onResponse(result);
                } catch (Exception e) {
                    // The blob cache requires its listeners not to throw; the result is the caller's now, so it is not released here.
                    logger.warn(() -> "listener of a cached read of [" + delegate.path() + "] failed on its response", e);
                }
            }

            @Override
            public void onFailure(Exception e) {
                if (handedOver.compareAndSet(false, true) == false) {
                    return;
                }
                result.close();
                FetchException fetch = fetchFailure(e);
                // Only this read's own fetch failure is its caller's; another reader's (a cancelled query's, say) is read around.
                if (fetch != null && fetch.origin == waits) {
                    listener.onFailure(fetch.getCause() instanceof Exception cause ? cause : fetch);
                    return;
                }
                cache.counters().fallbacks.increment();
                Releasable handle = startFallback(position, length, factory, executor, listener, barge, affinity, cancellation);
                fallbackRead.set(handle);
                if (released.get()) {
                    handle.close();
                }
            }
        };
        // A miss can complete on another reader's fill; the caller's context is restored, as the retry layer below does.
        final ActionListener<Integer> done = cache.threadContext() == null
            ? completion
            : ContextPreservingActionListener.wrapPreservingContext(completion, cache.threadContext());
        long absent;
        try {
            absent = cacheFile.populate(rangeToWrite, rangeToRead, (channel, channelPos, relativePos, len) -> {
                ByteBuffer slice = target.duplicate();
                slice.limit(relativePos + len).position(relativePos);
                return readFully(channel, channelPos, slice);
            }, asyncFill(key, rangeToWrite.start()), delegate.path().toString(), done);
        } catch (Exception e) {
            done.onFailure(e);
            return () -> {};
        }
        (absent == 0 ? cache.counters().asyncHits : cache.counters().asyncMisses).increment();
        // Cancelling the read does not abort the fill: other reads may be waiting on it, and its bytes are worth keeping. It does
        // cancel a read that went around the cache. Closing this object ends the fill.
        return () -> {
            if (released.compareAndSet(false, true)) {
                Releasable handle = fallbackRead.get();
                if (handle != null) {
                    handle.close();
                }
            }
        };
    }

    /** Starts the read of a failed cached read on the delegate, with the storage affinity and cancellation the caller had. */
    private Releasable startFallback(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge,
        StorageIoAffinity.Scope affinity,
        BooleanSupplier cancellation
    ) {
        try (StorageIoAffinity.Scope ignored = affinity == null ? null : StorageIoAffinity.open(affinity.lease(), affinity.countGets)) {
            if (cancellation == null) {
                return delegate.startReadBytesAsync(position, length, factory, executor, listener, barge);
            }
            AtomicReference<Releasable> handle = new AtomicReference<>();
            StorageRetryCancellation.runWithCancellation(
                cancellation,
                () -> handle.set(delegate.startReadBytesAsync(position, length, factory, executor, listener, barge))
            );
            return handle.get();
        }
    }

    /**
     * Fills a gap an async read claimed: starts one async read of the gap on the fill object, and copies the bytes to the cache file on
     * the fill pool when they arrive.
     */
    private SharedBlobCacheService.RangeMissingHandler asyncFill(ByteCacheKey key, long writeStart) {
        return (channel, channelPos, streamFactory, relativePos, len, progressUpdater, completion) -> {
            cache.counters().fillRequests.increment();
            Executor fillExecutor = cache.fillExecutor();
            // The fetched range is a second copy of the bytes on the heap, so the bytes of fills in flight are capped; a fill refused
            // here fails with a failure that is not a fetch failure, and its readers read around the cache.
            DirectBufferFactory fillBuffers = size -> {
                if (cache.tryReserveFillHeap(size) == false) {
                    throw new FillHeapExhaustedException(size);
                }
                return new DirectReadBuffer(ByteBuffer.allocate(size), () -> cache.releaseFillHeap(size));
            };
            ActionListener<DirectReadBuffer> onFetched = ActionListener.wrap(fetched -> {
                try {
                    fillExecutor.execute(() -> ActionListener.completeWith(completion, () -> {
                        try (fetched) {
                            ByteBuffer bytes = fetched.buffer();
                            if (bytes.remaining() != len) {
                                throw new FetchException(
                                    new EOFException("expected [" + len + "] bytes, got [" + bytes.remaining() + "]"),
                                    waits
                                );
                            }
                            InputStream in = new ByteArrayInputStream(bytes.array(), bytes.arrayOffset() + bytes.position(), len);
                            copyToCache(channel, in, channelPos, relativePos, len, progressUpdater);
                        }
                        return null;
                    }));
                } catch (Exception e) {
                    fetched.close();
                    completion.onFailure(e);
                }
            }, e -> {
                Throwable refused = ExceptionsHelper.unwrap(e, FillHeapExhaustedException.class);
                completion.onFailure(refused instanceof FillHeapExhaustedException r ? r : new FetchException(e, waits));
            });
            // The blob cache does not fail the gap when its writer throws, so a throw starting the fetch fails it here, or the readers
            // of the gap would wait for it forever.
            try {
                fillObject(key).startReadBytesAsync(writeStart + relativePos, len, fillBuffers, fillExecutor, onFetched);
            } catch (Exception e) {
                onFetched.onFailure(e);
            }
        };
    }

    private StorageObject fillObject(ByteCacheKey key) {
        StorageObject object = fillObject;
        if (object == null) {
            synchronized (this) {
                object = fillObject;
                if (object == null) {
                    object = provider.openFillObject(delegate.path(), key);
                    if (attachedMetrics != null) {
                        object.attachMetrics(attachedMetrics, attachedScheme);
                    }
                    fillObject = object;
                }
            }
        }
        return object;
    }

    // === blocking reads ===

    @Override
    public int readBytes(long position, ByteBuffer target) throws IOException {
        ByteCacheKey key = ByteCacheKey.keyFor(delegate);
        if (key == null || position < 0 || cache.onFillThread()) {
            countPassThrough(key);
            return delegate.readBytes(position, target);
        }
        if (target.hasRemaining() == false) {
            return 0;
        }
        if (position >= key.fileLength()) {
            return -1;
        }
        int length = (int) Math.min(target.remaining(), key.fileLength() - position);
        ByteRange rangeToRead = ByteRange.of(position, position + length);
        try {
            return readThroughCache(key, rangeToRead, pageAligned(rangeToRead, key.fileLength()), target, waits);
        } catch (CacheUnavailableException e) {
            cache.counters().fallbacks.increment();
            return delegate.readBytes(position, target);
        }
    }

    @Override
    public InputStream newStream() throws IOException {
        return newStream(0, READ_TO_END);
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        ByteCacheKey key = ByteCacheKey.keyFor(delegate);
        if (key == null || position < 0 || cache.onFillThread()) {
            countPassThrough(key);
            return delegate.newStream(position, length);
        }
        long end = length == READ_TO_END ? key.fileLength() : Math.min(key.fileLength(), Math.addExact(position, length));
        // A span longer than the cache cannot be resident at once, so a read through it would evict its own regions. A split of a
        // larger object is compared by its own span.
        if (Math.max(position, end) - position > cache.usableCapacity()) {
            cache.counters().streamsTooLarge.increment();
            return delegate.newStream(position, length);
        }
        cache.counters().streamsOpened.increment();
        CachedStream stream = new CachedStream(key, position, Math.max(position, end));
        waits.register(stream);
        return stream;
    }

    private void countPassThrough(ByteCacheKey key) {
        if (key == null) {
            cache.counters().notCacheable.increment();
        } else {
            cache.counters().passedThroughOnFillThread.increment();
        }
    }

    /**
     * Reads {@code rangeToRead} into {@code target}, filling what is missing of {@code rangeToWrite} on this thread first.
     *
     * @throws CacheUnavailableException when the cache could not serve the read and the caller should read from the delegate
     * @throws IOException when the fetch failed, or the read was abandoned because its stream or object was closed
     */
    private int readThroughCache(ByteCacheKey key, ByteRange rangeToRead, ByteRange rangeToWrite, ByteBuffer target, Waits owner)
        throws IOException {
        boolean filled = fillOnThisThread(key, rangeToWrite, owner);
        (filled ? cache.counters().blockingMisses : cache.counters().blockingHits).increment();

        int length = Math.toIntExact(rangeToRead.length());
        ByteBuffer window = target.duplicate();
        window.limit(window.position() + length);
        BufferFillScope scope = BufferFillScope.of(window);
        CompletableFuture<Integer> read = new CompletableFuture<>();
        int n = 0;
        try {
            owner.track(read);
            cacheFile(key).populate(
                rangeToWrite,
                rangeToRead,
                (channel, channelPos, relativePos, len) -> SharedBytes.readCacheFile(channel, channelPos, relativePos, len, scope),
                NO_FILL_AFTER_FILL,
                delegate.path().toString(),
                ActionListener.wrap(read::complete, read::completeExceptionally)
            );
            n = await(read, owner);
            cache.counters().readBytes.add(n);
            return n;
        } finally {
            owner.untrack(read);
            // On the thread that created the scope, so that nothing writes into the caller's buffer once this returns.
            scope.complete(n);
            target.position(target.position() + n);
        }
    }

    /**
     * The writer of the read that follows {@link #fillOnThisThread}. A gap there means the bytes left the cache in between: their region
     * was evicted, or the reader that was filling them failed. The blob cache would run the writer on the fill pool, holding one of its
     * threads on this reader's request; failing it instead sends this reader around the cache on its own thread.
     */
    private static final SharedBlobCacheService.RangeMissingHandler NO_FILL_AFTER_FILL = (
        channel,
        channelPos,
        streamFactory,
        relativePos,
        len,
        progressUpdater,
        completion) -> completion.onFailure(new IllegalStateException("range left the cache between its fill and its read"));

    /**
     * Claims and fills the missing parts of {@code rangeToWrite} on this thread, through the blob cache's {@code fetchRange} with a
     * direct executor. Parts another read is filling are left to it; the read that follows waits for them.
     *
     * @return whether this thread fetched anything
     */
    private boolean fillOnThisThread(ByteCacheKey key, ByteRange rangeToWrite, Waits owner) throws IOException {
        SharedBlobCacheService<ByteCacheKey> service = cache.service();
        long regionSize = service.getRegionSize();
        boolean fetched = false;
        for (long start = rangeToWrite.start(); start < rangeToWrite.end();) {
            int region = Math.toIntExact(start / regionSize);
            long end = Math.min(rangeToWrite.end(), (region + 1) * regionSize);
            ByteRange sub = ByteRange.of(start, end);
            CompletableFuture<Boolean> done = new CompletableFuture<>();
            owner.track(done);
            try {
                service.fetchRange(
                    key,
                    region,
                    sub,
                    key.fileLength(),
                    blockingFill(sub.start(), owner),
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    true,
                    SharedBlobCacheService.UNKNOWN_TIMESTAMP,
                    false,
                    ActionListener.wrap(done::complete, done::completeExceptionally)
                );
                fetched |= await(done, owner);
            } finally {
                owner.untrack(done);
            }
            start = end;
        }
        return fetched;
    }

    /**
     * Fills a gap a blocking read claimed: streams it from this object's delegate into the cache file on the current thread. The
     * provider stream is registered with {@code owner}, so closing the reader's stream or object aborts the fetch.
     */
    private SharedBlobCacheService.RangeMissingHandler blockingFill(long writeStart, Waits owner) {
        return (channel, channelPos, streamFactory, relativePos, len, progressUpdater, completion) -> ActionListener.completeWith(
            completion,
            () -> {
                cache.counters().fillRequests.increment();
                // A failure to open or read the store's stream, the storage layer's runtime exceptions included, is the fetch's and
                // goes to the reader. A failure to write the cache file is not: the read goes around the cache, as for an async fill.
                InputStream in;
                try {
                    in = delegate.newStream(writeStart + relativePos, len);
                } catch (Exception e) {
                    throw new FetchException(e, owner);
                }
                owner.register(in);
                try (in) {
                    copyToCache(channel, new FetchingStream(in, owner), channelPos, relativePos, len, progressUpdater);
                } finally {
                    owner.unregister(in);
                }
                return null;
            }
        );
    }

    private void copyToCache(SharedBytes.IO channel, InputStream in, int channelPos, int relativePos, int len, IntConsumer progress)
        throws IOException {
        ByteBuffer buffer = cache.acquireCopyBuffer();
        try {
            SharedBytes.copyToCacheFileAligned(channel, in, channelPos, relativePos, len, progress, buffer);
        } finally {
            cache.releaseCopyBuffer(buffer);
        }
        cache.counters().fillBytes.add(len);
    }

    // === streams ===

    /**
     * A stream over a span of the object that refills a heap buffer from the cache. The first refill in a region claims the rest of the
     * region inside the span as one gap, so a cold stream issues one request per region.
     */
    private final class CachedStream extends InputStream {
        private final ByteCacheKey key;
        private final long end;
        private final ByteBuffer buffer = ByteBuffer.allocate(STREAM_BUFFER_SIZE).limit(0);
        private final Waits waitsOfThisStream = new Waits();
        private long position;
        private volatile InputStream fallback;
        private volatile boolean closed;

        CachedStream(ByteCacheKey key, long position, long end) {
            this.key = key;
            this.position = position;
            this.end = end;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int n = read(one, 0, 1);
            return n <= 0 ? -1 : one[0] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (closed) {
                throw new IOException("stream closed");
            }
            if (len == 0) {
                return 0;
            }
            if (fallback != null) {
                return fallback.read(b, off, len);
            }
            if (buffer.hasRemaining() == false) {
                if (position >= end) {
                    return -1;
                }
                if (refill() == false) {
                    return fallback.read(b, off, len);
                }
            }
            int n = Math.min(len, buffer.remaining());
            buffer.get(b, off, n);
            return n;
        }

        /** The bytes this stream has read from the cache and not yet returned, as a stream that never reaches storage. */
        InputStream buffered() {
            return new InputStream() {
                @Override
                public int read() {
                    return buffer.hasRemaining() ? buffer.get() & 0xFF : -1;
                }

                @Override
                public int read(byte[] b, int off, int len) {
                    if (len == 0) {
                        return 0;
                    }
                    if (buffer.hasRemaining() == false) {
                        return -1;
                    }
                    int n = Math.min(len, buffer.remaining());
                    buffer.get(b, off, n);
                    return n;
                }
            };
        }

        /** @return false when the cache could not serve the refill and the stream has switched to the delegate */
        private boolean refill() throws IOException {
            long regionSize = cache.service().getRegionSize();
            long regionEnd = (position / regionSize + 1) * regionSize;
            long readEnd = Math.min(Math.min(position + buffer.capacity(), regionEnd), end);
            long writeStart = BlobCacheUtils.roundDownToAlignedSize(position, SharedBytes.PAGE_SIZE);
            long writeEnd = Math.min(
                Math.min(regionEnd, BlobCacheUtils.roundUpToAlignedSize(end, SharedBytes.PAGE_SIZE)),
                key.fileLength()
            );
            buffer.clear();
            boolean refilled = false;
            try {
                int n = readThroughCache(
                    key,
                    ByteRange.of(position, readEnd),
                    ByteRange.of(writeStart, writeEnd),
                    buffer,
                    waitsOfThisStream
                );
                buffer.flip();
                position += n;
                refilled = true;
                return true;
            } catch (CacheUnavailableException e) {
                cache.counters().fallbacks.increment();
                buffer.limit(0);
                InputStream opened = delegate.newStream(position, end - position);
                fallback = opened;
                if (closed) {
                    // Closed while it was being opened: close() may have read the field before it was set.
                    delegate.abortStream(opened);
                    throw new IOException("stream closed");
                }
                return false;
            } finally {
                if (refilled == false) {
                    // The buffer was cleared for the refill; a read after a failed one must not see the bytes of the refill before.
                    buffer.limit(0);
                }
            }
        }

        @Override
        public int available() {
            return buffer.remaining();
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            waits.unregister(this);
            waitsOfThisStream.close();
            InputStream opened = fallback;
            if (opened != null) {
                delegate.abortStream(opened);
            }
        }
    }

    @Override
    public void abortStream(InputStream stream) throws IOException {
        if (stream instanceof CachedStream) {
            stream.close();
        } else {
            delegate.abortStream(stream);
        }
    }

    /**
     * A cached stream holds no connection to pool, and reading on would fill its gaps through the retrying delegate, so the bypass
     * reads only what the stream already holds. Once it has switched to the delegate, the bypass is the delegate's.
     */
    @Override
    public InputStream withoutResume(InputStream stream) {
        if (stream instanceof CachedStream cached) {
            InputStream fallback = cached.fallback;
            return fallback == null ? cached.buffered() : ResumeBypassingStorageObject.withoutResume(delegate, fallback);
        }
        return ResumeBypassingStorageObject.withoutResume(delegate, stream);
    }

    // === shared helpers ===

    private SharedBlobCacheService<ByteCacheKey>.CacheFile cacheFile(ByteCacheKey key) {
        return cache.service()
            .getCacheFile(key, key.fileLength(), SharedBlobCacheService.CacheMissHandler.NOOP, SharedBlobCacheService.UNKNOWN_TIMESTAMP);
    }

    /** The cache file takes page-aligned writes only, so the range to fetch is the range to read widened to whole pages. */
    private static ByteRange pageAligned(ByteRange range, long fileLength) {
        return ByteRange.of(
            BlobCacheUtils.roundDownToAlignedSize(range.start(), SharedBytes.PAGE_SIZE),
            Math.min(BlobCacheUtils.roundUpToAlignedSize(range.end(), SharedBytes.PAGE_SIZE), fileLength)
        );
    }

    private static int readFully(SharedBytes.IO channel, int channelPos, ByteBuffer slice) throws IOException {
        int total = 0;
        while (slice.hasRemaining()) {
            int n = channel.read(slice, channelPos + total);
            if (n < 0) {
                throw new EOFException("cache region ended at [" + (channelPos + total) + "]");
            }
            total += n;
        }
        return total;
    }

    /** Waits for {@code future}, which this read's stream or object fails when it is closed. */
    private static <T> T await(CompletableFuture<T> future, Waits owner) throws IOException {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while reading through the cache", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            FetchException fetch = fetchFailure(cause);
            // Only the reader that started a fetch sees its failure; a reader that waited on another's fill reads around the cache.
            if (fetch != null && fetch.origin == owner) {
                if (fetch.getCause() instanceof IOException io) {
                    throw io;
                }
                if (fetch.getCause() instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw fetch;
            }
            if (cause instanceof ReadAbandonedException abandoned) {
                throw abandoned;
            }
            throw new CacheUnavailableException(cause);
        }
    }

    private static FetchException fetchFailure(Throwable e) {
        Throwable fetch = ExceptionsHelper.unwrap(e, FetchException.class);
        return fetch instanceof FetchException f ? f : null;
    }

    /** A failure of the request that fetched a gap. The reader that started the fetch gets it; readers waiting on the gap read around. */
    /** The store's stream of a blocking fill, whose read failures are the fetch's rather than the cache file's. */
    private static final class FetchingStream extends FilterInputStream {
        private final Waits owner;

        FetchingStream(InputStream in, Waits owner) {
            super(in);
            this.owner = owner;
        }

        @Override
        public int read() throws IOException {
            try {
                return super.read();
            } catch (Exception e) {
                throw new FetchException(e, owner);
            }
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            try {
                return super.read(b, off, len);
            } catch (Exception e) {
                throw new FetchException(e, owner);
            }
        }

        @Override
        public long skip(long n) throws IOException {
            try {
                return super.skip(n);
            } catch (Exception e) {
                throw new FetchException(e, owner);
            }
        }
    }

    static final class FetchException extends IOException {
        /** The {@link Waits} of the reader that started the fetch. */
        final Object origin;

        FetchException(Throwable cause, Object origin) {
            super(cause.getMessage(), cause);
            this.origin = origin;
        }
    }

    /** An async fill refused because the fills in flight already hold their share of the heap. */
    static final class FillHeapExhaustedException extends RuntimeException {
        FillHeapExhaustedException(int size) {
            super("async fills in flight hold their heap share; not filling [" + size + "] bytes");
        }
    }

    /** The cache could not serve a blocking read; the caller reads from the delegate. */
    static final class CacheUnavailableException extends IOException {
        CacheUnavailableException(Throwable cause) {
            super(cause);
        }
    }

    /** The read's stream or object was closed while it waited. */
    static final class ReadAbandonedException extends IOException {
        ReadAbandonedException() {
            super("read abandoned: its stream or storage object was closed");
        }
    }

    /**
     * The waits of one stream, or of this object: closing it fails every future a reader is parked on and closes the streams registered
     * with it, which is how a blocked reader is woken from another thread.
     */
    private static final class Waits implements Closeable {
        private final Set<Object> live = ConcurrentHashMap.newKeySet();
        private volatile boolean closed;

        void track(CompletableFuture<?> future) {
            live.add(future);
            if (closed) {
                future.completeExceptionally(new ReadAbandonedException());
            }
        }

        void untrack(CompletableFuture<?> future) {
            live.remove(future);
        }

        void register(Closeable stream) {
            live.add(stream);
            if (closed) {
                IOUtils.closeWhileHandlingException(stream);
            }
        }

        void unregister(Closeable stream) {
            live.remove(stream);
        }

        @Override
        public void close() throws IOException {
            closed = true;
            for (Object o : live) {
                if (o instanceof CompletableFuture<?> f) {
                    f.completeExceptionally(new ReadAbandonedException());
                } else if (o instanceof Closeable c) {
                    IOUtils.closeWhileHandlingException(c);
                }
            }
        }
    }

    // === forwarded ===

    @Override
    public void close() throws IOException {
        try {
            waits.close();
        } finally {
            StorageObject fill;
            synchronized (this) {
                fill = fillObject;
            }
            try {
                if (fill != null) {
                    fill.close();
                }
            } finally {
                delegate.close();
            }
        }
    }

    @Override
    public long length() throws IOException {
        return delegate.length();
    }

    @Override
    public long knownLength() {
        return delegate.knownLength();
    }

    @Override
    public long lengthForFooterCacheKey() throws IOException {
        return delegate.lengthForFooterCacheKey();
    }

    @Override
    public long offsetForFooterCache(long position) {
        return delegate.offsetForFooterCache(position);
    }

    @Override
    public String contentGeneration() {
        return delegate.contentGeneration();
    }

    @Override
    public String version() {
        return delegate.version();
    }

    @Override
    public String probedVersion() {
        return delegate.probedVersion();
    }

    @Override
    public Instant lastModified() throws IOException {
        return delegate.lastModified();
    }

    @Override
    public boolean exists() throws IOException {
        return delegate.exists();
    }

    @Override
    public StoragePath path() {
        return delegate.path();
    }

    @Override
    public StorageIdentity storageIdentity() {
        return delegate.storageIdentity();
    }

    @Override
    public boolean supportsNativeAsync() {
        return delegate.supportsNativeAsync();
    }

    @Override
    public boolean readBytesAsyncReleasesExecutor() {
        return delegate.readBytesAsyncReleasesExecutor();
    }

    @Override
    public StorageObjectMetrics metrics() {
        // The requests async fills make on this read's behalf go through the fill object; they are this read's storage requests too.
        StorageObject fill = fillObject;
        return fill == null ? delegate.metrics() : delegate.metrics().add(fill.metrics());
    }

    @Override
    public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
        synchronized (this) {
            attachedMetrics = metrics;
            attachedScheme = scheme;
            if (fillObject != null) {
                fillObject.attachMetrics(metrics, scheme);
            }
        }
        delegate.attachMetrics(metrics, scheme);
    }

    @Override
    public void bindRowGroup(RowGroupIo io) {
        delegate.bindRowGroup(io);
    }

    @Override
    public long admissionWaitTimeoutMs() {
        return delegate.admissionWaitTimeoutMs();
    }
}
