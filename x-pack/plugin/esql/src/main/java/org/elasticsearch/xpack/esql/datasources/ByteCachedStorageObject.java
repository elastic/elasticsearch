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
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.common.BufferFillScope;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.AbstractRefCounted;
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
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;

/**
 * A {@link StorageObject} that serves its reads from the {@link DatasetByteCache} when the object has a version and a known length,
 * and passes them to its delegate otherwise. The wrapper decides per read from the version, the length and the entry point; it never
 * looks at the file type.
 *
 * <p>Async reads are filled by the cache's fill pool through a second delegate object, because a fill may outlive the read that
 * started it; closing this object closes that one, which ends the fills it started. {@link #readBytes} fills its own gaps on the
 * reading thread through this object's delegate, so closing this object ends the fill as it would end an uncached read. A stream
 * reads what the cache does not hold with the one request an uncached stream makes, through this object's delegate, and leaves the
 * writing of those bytes to the fill pool, so the cache never holds its reader back.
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

    /** Size of a stream's chunk: the most a warm stream reads from the cache at once, and the most a write behind a cold one holds. */
    static final int STREAM_BUFFER_SIZE = DatasetByteCache.STREAM_CHUNK_SIZE;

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
        // A miss makes the one request this read would have made without the cache, whatever regions it spans; the read holds a
        // reference to it until it completes.
        final SharedFetch shared = new SharedFetch(key, rangeToWrite);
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
                FetchException fetch = fetchFailure(e);
                // Only this read's own fetch failure is its caller's; another reader's (a cancelled query's, say) is read around.
                if (fetch != null && fetch.origin == waits) {
                    result.close();
                    listener.onFailure(fetch.getCause() instanceof Exception cause ? cause : fetch);
                    return;
                }
                // This read's own request already brought the bytes, for one: they are served from it rather than fetched again.
                boolean served;
                try {
                    served = shared.copyTo(target, position, (int) length);
                } catch (Exception copyFailure) {
                    served = false;
                }
                if (served) {
                    cache.counters().readBytes.add(length);
                    try {
                        listener.onResponse(result);
                    } catch (Exception listenerFailure) {
                        logger.warn(() -> "listener of a cached read of [" + delegate.path() + "] failed on its response", listenerFailure);
                    }
                    return;
                }
                result.close();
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
        final ActionListener<Integer> doneAndRelease = ActionListener.runAfter(done, shared::decRef);
        long absent;
        try {
            absent = cacheFile.populate(rangeToWrite, rangeToRead, (channel, channelPos, relativePos, len) -> {
                ByteBuffer slice = target.duplicate();
                slice.limit(relativePos + len).position(relativePos);
                return readFully(channel, channelPos, slice);
            }, asyncFill(shared), delegate.path().toString(), doneAndRelease);
        } catch (Exception e) {
            doneAndRelease.onFailure(e);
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
     * Fills a gap an async read claimed from the read's {@link SharedFetch}: the first gap starts the fetch, and each gap copies its
     * part of the fetched range to the cache file on the fill pool when the bytes arrive.
     */
    private SharedBlobCacheService.RangeMissingHandler asyncFill(SharedFetch shared) {
        return (channel, channelPos, streamFactory, relativePos, len, progressUpdater, completion) -> {
            if (shared.tryIncRef() == false) {
                completion.onFailure(new IllegalStateException("read completed before its fill"));
                return;
            }
            ActionListener<Void> release = ActionListener.runAfter(completion, shared::decRef);
            Executor fillExecutor = cache.fillExecutor();
            shared.subscribe(ActionListener.wrap(fetched -> {
                try {
                    fillExecutor.execute(() -> ActionListener.completeWith(release, () -> {
                        ByteBuffer bytes = fetched.buffer();
                        int from = bytes.arrayOffset() + bytes.position() + relativePos;
                        copyHeldBytesToCache(channel, bytes.array(), from, channelPos, relativePos, len, progressUpdater);
                        return null;
                    }));
                } catch (Exception e) {
                    release.onFailure(e);
                }
            }, release::onFailure));
        };
    }

    /**
     * The one request an async read makes when it misses: the read's whole page-aligned range, fetched once on the fill object when
     * the first of its gaps asks for it, so a cold read makes the request it would have made without the cache however many regions
     * it spans. The fetched bytes are a second copy on the heap, so their size counts against the fill heap cap; a fetch refused for
     * heap fails with a failure that is not a fetch failure, and its readers read around the cache.
     */
    private final class SharedFetch extends AbstractRefCounted {
        private final ByteCacheKey key;
        private final ByteRange range;
        private final SubscribableListener<DirectReadBuffer> fetched = new SubscribableListener<>();
        private final AtomicBoolean started = new AtomicBoolean();

        SharedFetch(ByteCacheKey key, ByteRange range) {
            this.key = key;
            this.range = range;
        }

        void subscribe(ActionListener<DirectReadBuffer> listener) {
            if (started.compareAndSet(false, true)) {
                start();
            }
            fetched.addListener(listener);
        }

        private void start() {
            final int size;
            try {
                size = Math.toIntExact(range.length());
            } catch (ArithmeticException e) {
                fetched.onFailure(e);
                return;
            }
            // Reserved before the request is sent, so a fill refused for heap costs no request: its readers read around the cache.
            if (cache.tryReserveFillHeap(size) == false) {
                fetched.onFailure(new FillHeapExhaustedException(size));
                return;
            }
            // One reservation for the fetch, whatever attempts the retry layer below makes: each attempt allocates against it, and it
            // is released once the fetch is over and none of its buffers is open.
            AtomicInteger openBuffers = new AtomicInteger();
            AtomicBoolean fetchOver = new AtomicBoolean();
            AtomicBoolean reservationReleased = new AtomicBoolean();
            Runnable releaseWhenDone = () -> {
                if (fetchOver.get() && openBuffers.get() == 0 && reservationReleased.compareAndSet(false, true)) {
                    cache.releaseFillHeap(size);
                }
            };
            DirectBufferFactory fillBuffers = n -> {
                if (n > size) {
                    throw new IllegalStateException("fill buffer of [" + n + "] bytes for a reservation of [" + size + "]");
                }
                openBuffers.incrementAndGet();
                AtomicBoolean closed = new AtomicBoolean();
                return new DirectReadBuffer(ByteBuffer.allocate(n), () -> {
                    if (closed.compareAndSet(false, true)) {
                        openBuffers.decrementAndGet();
                        releaseWhenDone.run();
                    }
                });
            };
            cache.counters().fillRequests.increment();
            ActionListener<DirectReadBuffer> onFetched = ActionListener.runAfter(ActionListener.wrap(buffer -> {
                int got = buffer.buffer().remaining();
                if (got != size) {
                    buffer.close();
                    fetched.onFailure(new FetchException(new EOFException("expected [" + size + "] bytes, got [" + got + "]"), waits));
                    return;
                }
                fetched.onResponse(buffer);
            }, e -> {
                Throwable refused = ExceptionsHelper.unwrap(e, FillHeapExhaustedException.class);
                fetched.onFailure(refused instanceof FillHeapExhaustedException r ? r : new FetchException(e, waits));
            }), () -> {
                fetchOver.set(true);
                releaseWhenDone.run();
            });
            // The blob cache does not fail the gap when its writer throws, so a throw starting the fetch fails it here, or the readers
            // of the gap would wait for it forever.
            try {
                fillObject(key).startReadBytesAsync(range.start(), size, fillBuffers, cache.fillExecutor(), onFetched);
            } catch (Exception e) {
                onFetched.onFailure(e);
            }
        }

        /**
         * Copies {@code [position, position + length)} into {@code target} from the fetched range, if this read's request completed;
         * a read whose cache read failed after its own request succeeded is served from it rather than fetched again.
         */
        boolean copyTo(ByteBuffer target, long position, int length) {
            if (fetched.isSuccess() == false || tryIncRef() == false) {
                return false;
            }
            try {
                // Complete already, so the listener runs here.
                AtomicReference<DirectReadBuffer> result = new AtomicReference<>();
                fetched.addListener(ActionListener.wrap(result::set, e -> {}));
                DirectReadBuffer buffer = result.get();
                if (buffer == null) {
                    return false;
                }
                ByteBuffer bytes = buffer.buffer().duplicate();
                int from = bytes.position() + Math.toIntExact(position - range.start());
                bytes.limit(from + length).position(from);
                target.clear().put(bytes).flip();
                return true;
            } catch (Exception e) {
                return false;
            } finally {
                decRef();
            }
        }

        @Override
        protected void closeInternal() {
            if (started.get()) {
                fetched.addListener(ActionListener.wrap(DirectReadBuffer::close, e -> {}));
            }
        }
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
        ByteRange rangeToWrite = pageAligned(rangeToRead, key.fileLength());
        try (FillSource source = new FillSource(rangeToWrite.end(), waits)) {
            return readThroughCache(key, rangeToRead, rangeToWrite, target, waits, source);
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
     * Reads {@code rangeToRead} into {@code target} for a blocking range read, filling what is missing of {@code rangeToWrite} on this
     * thread first. Streams do not come here: they read the cache without claiming anything, and leave their writes to the fill pool.
     *
     * @throws CacheUnavailableException when the cache could not serve the read and the caller should read from the delegate
     * @throws IOException when the fetch failed, or the read was abandoned because this object was closed
     */
    private int readThroughCache(
        ByteCacheKey key,
        ByteRange rangeToRead,
        ByteRange rangeToWrite,
        ByteBuffer target,
        Waits owner,
        FillSource source
    ) throws IOException {
        boolean filled = fillOnThisThread(key, rangeToWrite, owner, source);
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
            // A read whose bytes were all there has completed by now. One that has not is waiting for another reader's fill, and has
            // filled its own gaps already, so it does not hold its request, or a storage permit, while it waits.
            if (read.isDone() == false) {
                source.release();
            }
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
    private boolean fillOnThisThread(ByteCacheKey key, ByteRange rangeToWrite, Waits owner, FillSource source) throws IOException {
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
                    blockingFill(sub.start(), source),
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
     * Fills a gap a blocking read claimed from the read's {@link FillSource} on the current thread. The source's stream is registered
     * with the read's {@link Waits}, so closing this object aborts the fetch.
     */
    private SharedBlobCacheService.RangeMissingHandler blockingFill(long writeStart, FillSource source) {
        return (channel, channelPos, streamFactory, relativePos, len, progressUpdater, completion) -> ActionListener.completeWith(
            completion,
            () -> {
                // A failure to open or read the store's stream, the storage layer's runtime exceptions included, is the fetch's and
                // goes to the reader. A failure to write the cache file is not: the read goes around the cache, as for an async fill.
                InputStream in = source.at(writeStart + relativePos);
                try {
                    copyToCache(channel, new FetchingStream(in, source.owner), channelPos, relativePos, len, progressUpdater);
                } catch (Exception e) {
                    source.close();
                    throw e;
                }
                source.advanced(len);
                return null;
            }
        );
    }

    /**
     * The one storage request a blocking range read fills its gaps from: opened at the first gap and read forward to the end of the
     * read, so a cold read makes the request it would have made without the cache however many regions it spans. Bytes between two
     * gaps, which another read had already cached, are read through and dropped, as the uncached read would have read them.
     */
    private final class FillSource implements Closeable {
        private final long end;
        private final Waits owner;
        private InputStream in;
        private long at;
        private boolean opened;

        /**
         * The request is opened at most once. When it cannot go on (its stream failed, it was closed, or a gap lies behind it after an
         * eviction), the read goes around the cache with one request of its own, so a read makes at most one more request than it
         * would without the cache, and only after such a failure.
         */
        FillSource(long end, Waits owner) {
            this.end = end;
            this.owner = owner;
        }

        /** The request's stream positioned at {@code position}, opened there if it is not open yet or has gone past it. */
        InputStream at(long position) throws IOException {
            if (in != null && at > position) {
                close();
            }
            if (in == null) {
                if (opened) {
                    throw new IllegalStateException("the fill request of this read cannot be opened again");
                }
                opened = true;
                cache.counters().fillRequests.increment();
                try {
                    in = delegate.newStream(position, end - position);
                } catch (Exception e) {
                    throw new FetchException(e, owner);
                }
                owner.register(in);
                at = position;
            }
            if (at < position) {
                try {
                    in.skipNBytes(position - at);
                } catch (Exception e) {
                    close();
                    throw new FetchException(e, owner);
                }
                at = position;
            }
            return in;
        }

        void advanced(long bytes) {
            at += bytes;
        }

        /** Closes the request, if it is open, so that it holds nothing while its read waits. */
        void release() {
            close();
        }

        @Override
        public void close() {
            InputStream open = in;
            in = null;
            if (open != null) {
                owner.unregister(open);
                try {
                    delegate.abortStream(open);
                } catch (Exception e) {
                    logger.debug(() -> "failed to abort the fill stream of [" + delegate.path() + "]", e);
                }
            }
        }
    }

    /**
     * Copies bytes the fill pool holds in memory to the cache file, counted in {@link DatasetByteCache#writesInFlight} for as long as
     * the copy runs, so streams know a read of the cache file may now queue behind it.
     */
    private void copyHeldBytesToCache(
        SharedBytes.IO channel,
        byte[] bytes,
        int offset,
        int channelPos,
        int relativePos,
        int len,
        IntConsumer progress
    ) throws IOException {
        cache.startWrite();
        try {
            assert cache.runCacheWriteHook();
            copyToCache(channel, new ByteArrayInputStream(bytes, offset, len), channelPos, relativePos, len, progress);
        } finally {
            cache.endWrite();
        }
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
     * A stream over a span of the object. It serves what the cache holds and, from the first byte the cache cannot serve, reads the rest
     * of the span with the one storage request an uncached stream would make: the bytes go to the reader as they arrive, and a copy of
     * them goes into a chunk the fill pool writes to the cache behind the reader. The reading thread never writes the cache file, never
     * reads back what it fetched and never waits for cache work or for another reader's fill; a write that cannot be done is dropped,
     * and the reader carries on with its request.
     *
     * <p>The stream starts in cache mode and switches to store mode once, when not even the page holding the next byte is cached, or the
     * next chunk is not cached whole while the cache file is being written ({@link #readFromCache}), and never back: after the switch the
     * cache is not consulted again, so an eviction or a failed fill cannot make it open a second request. The cache file takes whole pages
     * only, so the request starts at the page holding the first byte it serves and ends at the page holding the end of the span: the
     * partial page before the reader's first byte is read before it, and the partial page after the last byte the reader takes is read when
     * the reader reaches the end of the span or the stream is closed between reads, on whichever thread, at most
     * {@code 2 * (PAGE_SIZE - 1)} bytes more than an uncached stream reads and never another request. A stream that is aborted
     * ({@link #abortStream}, or this object closed), closed while its reader is inside a read, or whose request failed reads no page after
     * its last byte. Two readers cold on the same bytes at once each make their request, as they would without the cache.
     *
     * <p>{@link #chunk} belongs to the thread that reads; a full chunk passes to its write task, which returns it to the pool. The last
     * chunk is written by whichever of the reader and a closing thread finds the other outside a read: {@link #busy} and
     * {@link #closed} are written before they read each other's flag, so at least one of them sees the other's, and the
     * {@link #cleanedUp} flag lets only one of them write it. A close from another thread therefore never touches a chunk the reader is
     * filling, and still caches what the reader has read. Whether a close is a cancel is said by the caller, never inferred from the
     * thread it runs on: a reader handed from one thread to another between reads closes its stream as it would on one thread.
     */
    private final class CachedStream extends InputStream {
        private final ByteCacheKey key;
        private final long end;
        /** Where this stream's request ends: the end of the span, widened to a whole page. */
        private final long requestEnd;
        private final long regionSize;
        /** Used on the reading thread only: a cache file remembers its last region in a plain field. */
        private final SharedBlobCacheService<ByteCacheKey>.CacheFile cacheFile;
        /** The next byte of the span not yet read from the cache or the request. */
        private long position;
        /** Cache mode: the bytes read from the cache and not yet returned, a view of {@link #chunk}. */
        private ByteBuffer held = NOTHING_HELD;
        /** The chunk the cache is read into in cache mode and the request's bytes are copied into in store mode; null until needed. */
        private byte[] chunk;
        /** Store mode: the object position of {@code chunk[0]}, always page-aligned, and the bytes the chunk holds from it. */
        private long teeStart;
        private int teeLength;
        private boolean finished;
        private boolean servedFromCache;
        /** Whether this stream opened its one request; a stream whose request failed does not open another. */
        private boolean requestOpened;
        /**
         * Set when a read of the request failed: the request is not read again for a page pad, as touching a connection that just
         * failed can wait out another socket timeout on the reading thread.
         */
        private boolean requestFailed;
        /** The storage request, opened at the switch to store mode; null in cache mode. */
        private volatile InputStream in;
        /** Whether the reading thread is inside a read, where it may write the chunk. */
        private volatile boolean busy;
        /** Set once, by the one close that runs; a compare-and-set, so two closers cannot both close the request. */
        private final AtomicBoolean closed = new AtomicBoolean();
        /**
         * Set by an abort before it tries to close the stream, and {@link #padding} by a page pad before it reads: each writes its flag
         * before it reads the other's, so an abort that finds another close already running either stops the pad before it reads or
         * sees it reading and aborts the request under it, and a cancel is never left waiting on a pad.
         */
        private volatile boolean aborting;
        private volatile boolean padding;
        /** Set by whichever thread writes the last chunk and returns it to the pool. */
        private final AtomicBoolean cleanedUp = new AtomicBoolean();

        CachedStream(ByteCacheKey key, long position, long end) {
            this.key = key;
            this.position = position;
            this.end = end;
            this.requestEnd = Math.min(BlobCacheUtils.roundUpToAlignedSize(end, SharedBytes.PAGE_SIZE), key.fileLength());
            this.regionSize = cache.service().getRegionSize();
            this.cacheFile = cacheFile(key);
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int n = read(one, 0, 1);
            return n <= 0 ? -1 : one[0] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            Objects.checkFromIndexSize(off, len, b.length);
            enter();
            try {
                if (len == 0) {
                    return 0;
                }
                if (in != null) {
                    return readFromStore(in, b, off, len);
                }
                if (held.hasRemaining() == false) {
                    if (position >= end) {
                        return -1;
                    }
                    if (readFromCache() == false) {
                        switchToStore();
                        return readFromStore(in, b, off, len);
                    }
                }
                int n = Math.min(len, held.remaining());
                assert cache.streamChunkIsOut(held.array()) : "reading a chunk returned to the pool";
                held.get(b, off, n);
                cache.counters().streamBytesFromCache.add(n);
                return n;
            } finally {
                exit();
            }
        }

        /**
         * Marks the reading thread inside a read, then checks for a close: {@link #busy} is set before the check, and a closer sets
         * {@link #closed} before it reads {@link #busy}, so a closing thread either sees the reader inside or the reader sees the close.
         */
        private void enter() throws IOException {
            busy = true;
            assert cache.runStreamHandshakeHook();
            if (closed.get()) {
                exit();
                throw new IOException("stream closed");
            }
        }

        /** Leaves a read; if the stream was closed from another thread meanwhile, the reader writes its last chunk itself. */
        private void exit() {
            busy = false;
            assert cache.runStreamHandshakeHook();
            if (closed.get()) {
                cleanUp(false);
            }
        }

        private byte[] chunk() {
            if (chunk == null) {
                chunk = cache.acquireStreamChunk();
            }
            return chunk;
        }

        /**
         * Reads the next chunk from the cache: the whole chunk if every byte of it is there, or else the longest run of whole pages from
         * {@link #position} that is, found by halving the read, so a span whose cached bytes end inside a chunk (a reader that stopped
         * early last time, say) is served up to where they end. Nothing is claimed, allocated or waited for: bytes that are absent, or
         * that another reader is filling, are a miss.
         *
         * <p>While the fill pool is copying bytes into the cache file ({@link DatasetByteCache#writesInFlight}) only a whole chunk is
         * read. A read of the cache file can queue behind those writes: on XFS a buffered read and a buffered write of the file both
         * take its inode lock, and reads were measured waiting there. A whole chunk is worth that wait, as it may save the
         * stream its request; a shorter run is followed by a gap the stream reads from storage anyway, unless its reader stops inside
         * the run. A cold split is the common case: its first pages were cached by the probe that found its start moments before, and
         * serving them made the splits of a cold query wait on the cache's writes. The stream reads those pages in its request instead,
         * which an uncached stream reads too.
         *
         * @return false when not even the page holding {@link #position} is there, or the cache file is being written and the chunk
         *         is not there whole, and the stream switches to store mode at it
         */
        private boolean readFromCache() {
            long regionEnd = (position / regionSize + 1) * regionSize;
            long pageEnd = BlobCacheUtils.roundDownToAlignedSize(position + STREAM_BUFFER_SIZE, SharedBytes.PAGE_SIZE);
            long chunkEnd = Math.min(Math.min(pageEnd, regionEnd), end);
            long pageStart = BlobCacheUtils.roundDownToAlignedSize(position, SharedBytes.PAGE_SIZE);
            long firstPageEnd = Math.min(pageStart + SharedBytes.PAGE_SIZE, chunkEnd);
            byte[] into = chunk();
            assert cache.streamChunkIsOut(into) : "reading the cache into a chunk returned to the pool";
            boolean partialReads = chunkEnd <= firstPageEnd || cache.writesInFlight() == false;
            for (long readEnd = chunkEnd;;) {
                int length = Math.toIntExact(readEnd - position);
                if (readCache(ByteBuffer.wrap(into, 0, length))) {
                    held = ByteBuffer.wrap(into, 0, length);
                    position = readEnd;
                    servedFromCache = true;
                    cache.counters().readBytes.add(length);
                    return true;
                }
                if (readEnd <= firstPageEnd) {
                    return false;
                }
                if (partialReads == false) {
                    cache.counters().streamPartialReadsSkipped.increment();
                    return false;
                }
                long half = BlobCacheUtils.roundDownToAlignedSize(position + (readEnd - position) / 2, SharedBytes.PAGE_SIZE);
                readEnd = Math.max(half, firstPageEnd);
            }
        }

        /**
         * Reads {@code target} from the cache at {@link #position} if every byte of it is there, wherever it sits in its region. A
         * split of a text file starts inside a region whose start may never have been read on this node, by a query that stopped the
         * split before early, say; a read that needed its region present from the region's first byte would miss those bytes although
         * they are cached, and read them from storage on every run.
         */
        private boolean readCache(ByteBuffer target) {
            try {
                return cacheFile.tryReadIfPresent(target, position);
            } catch (Exception e) {
                // A cache file that cannot be read is a miss: the stream reads on from storage, as it would without the cache.
                logger.debug(() -> "failed to read [" + delegate.path() + "] from the cache; reading it from storage", e);
                return false;
            }
        }

        /**
         * Opens the stream's one request, from the page holding {@link #position} to {@link #requestEnd}, and reads the partial page
         * before {@code position} into the chunk, so the first chunk written starts on a page. A failure to open goes to the reader as
         * an uncached stream's would, and leaves the stream as it was; a failure once the request is open leaves the stream with no
         * request and none to open, so a reader that reads on gets a failure rather than a second request.
         */
        private void switchToStore() throws IOException {
            if (requestOpened) {
                throw new IOException("the storage request of a stream over [" + delegate.path().objectName() + "] failed");
            }
            long requestStart = BlobCacheUtils.roundDownToAlignedSize(position, SharedBytes.PAGE_SIZE);
            InputStream opened = delegate.newStream(requestStart, requestEnd - requestStart);
            requestOpened = true;
            cache.counters().streamRequests.increment();
            if (servedFromCache) {
                cache.counters().streamSwitchesToStore.increment();
            }
            in = opened;
            if (closed.get()) {
                // Closed while the request was being opened: close() may have looked for it before it was set.
                in = null;
                abortQuietly(opened);
                throw new IOException("stream closed");
            }
            int head = Math.toIntExact(position - requestStart);
            try {
                if (opened.readNBytes(chunk(), 0, head) != head) {
                    throw new EOFException("the request of [" + delegate.path().objectName() + "] ended before [" + position + "]");
                }
            } catch (Exception e) {
                requestFailed = true;
                in = null;
                abortQuietly(opened);
                throw e;
            }
            teeStart = requestStart;
            teeLength = head;
            cache.counters().streamPadBytes.add(head);
        }

        /** Hands the reader the next bytes of {@code source}, the request or a bypass of it, and copies them into the chunk. */
        private int readFromStore(InputStream source, byte[] b, int off, int len) throws IOException {
            if (position >= end) {
                finish();
                return -1;
            }
            int n;
            try {
                n = source.read(b, off, (int) Math.min(len, end - position));
            } catch (IOException | RuntimeException e) {
                requestFailed = true;
                throw e;
            }
            if (n <= 0) {
                return n;
            }
            tee(b, off, n);
            position += n;
            cache.counters().streamBytesFromStore.add(n);
            if (position == end) {
                finish();
            }
            return n;
        }

        /**
         * Copies bytes the request delivered into the chunk, handing the chunk to the fill pool each time it fills. A chunk ends at the
         * end of its region or {@link #STREAM_BUFFER_SIZE} bytes after its start, whichever comes first; both are page boundaries, as
         * the chunk starts on one, so a full chunk is written whole.
         */
        private void tee(byte[] b, int off, int n) {
            while (n > 0) {
                int capacity = (int) Math.min(STREAM_BUFFER_SIZE, (teeStart / regionSize + 1) * regionSize - teeStart);
                int copied = Math.min(n, capacity - teeLength);
                byte[] into = chunk();
                assert cache.streamChunkIsOut(into) : "copying into a chunk returned to the pool";
                System.arraycopy(b, off, into, teeLength, copied);
                teeLength += copied;
                off += copied;
                n -= copied;
                if (teeLength == capacity) {
                    seal();
                }
            }
        }

        /** At the end of the span: reads the rest of the last page, so that page is cached whole, and writes the last chunk. */
        private void finish() {
            if (finished) {
                return;
            }
            finished = true;
            padToPage();
            cleanUp(false);
        }

        /**
         * Reads the rest of the page the reader stopped in, at most {@code PAGE_SIZE - 1} bytes and never past {@link #requestEnd}, so
         * that page is cached whole. The read goes around the retry layer, so a fault there costs no backoff and no new request; it only
         * leaves that page uncached. A request whose read failed is not read again.
         */
        private void padToPage() {
            if (requestFailed || in == null) {
                return;
            }
            long at = teeStart + teeLength;
            int pad = Math.toIntExact(Math.min(BlobCacheUtils.roundUpToAlignedSize(at, SharedBytes.PAGE_SIZE), requestEnd) - at);
            if (pad <= 0) {
                return;
            }
            padding = true;
            try {
                if (aborting) {
                    return;
                }
                byte[] bytes = new byte[pad];
                if (ResumeBypassingStorageObject.withoutResume(delegate, in).readNBytes(bytes, 0, pad) == pad) {
                    tee(bytes, 0, pad);
                    cache.counters().streamPadBytes.add(pad);
                }
            } catch (Exception e) {
                logger.debug(() -> "failed to read the rest of a page of [" + delegate.path() + "]; it is not cached", e);
            } finally {
                padding = false;
            }
        }

        /**
         * Hands the whole pages of the chunk to the fill pool and drops a trailing partial page, which only the last chunk of a stream
         * can hold. A chunk at the end of the object is written whole, its last page included.
         */
        private void seal() {
            if (teeLength == 0) {
                return;
            }
            long sealEnd = teeStart + teeLength;
            long writeEnd = sealEnd == key.fileLength() ? sealEnd : BlobCacheUtils.roundDownToAlignedSize(sealEnd, SharedBytes.PAGE_SIZE);
            int writeLength = Math.toIntExact(writeEnd - teeStart);
            cache.counters().teeDroppedPartialPage.add(teeLength - writeLength);
            if (writeLength > 0) {
                if (cache.tryReserveStreamHeap(STREAM_BUFFER_SIZE)) {
                    byte[] full = chunk;
                    chunk = null;
                    writeBehind(full, teeStart, writeLength);
                } else {
                    cache.counters().teeDroppedForHeap.add(writeLength);
                }
            }
            teeStart = sealEnd;
            teeLength = 0;
        }

        /**
         * Writes the last chunk and returns the chunk to the pool, once: on the reading thread at the end of the span, or when the
         * stream is closed, by whichever of the closing thread and the reader finds the other outside a read. The rest of the page the
         * reader stopped in is read first only when {@code pad} is set, which a close that is not an abort and finds the reader outside a
         * read does. Whether the stream was served from the cache alone is decided here too, by the one thread that sees its final state.
         */
        private void cleanUp(boolean pad) {
            if (cleanedUp.compareAndSet(false, true) == false) {
                return;
            }
            try {
                if (pad) {
                    padToPage();
                }
                seal();
                if (servedFromCache && requestOpened == false) {
                    cache.counters().streamsFullyCached.increment();
                }
            } finally {
                releaseChunk();
            }
        }

        /**
         * Writes {@code [start, start + length)} of the object, held in {@code bytes}, to the cache on the fill pool. The task owns the
         * chunk and its heap reservation and releases both once, whatever happens. The range is claimed only there, with the bytes in
         * hand, so a claim lasts one copy; a part another reader is filling, or that is cached already, is skipped, and a failure drops
         * the chunk and fails only the gap, so readers waiting on it read around it.
         */
        private void writeBehind(byte[] bytes, long start, int length) {
            AtomicBoolean released = new AtomicBoolean();
            Runnable release = () -> {
                if (released.compareAndSet(false, true)) {
                    cache.releaseStreamHeap(STREAM_BUFFER_SIZE);
                    cache.releaseStreamChunk(bytes);
                }
            };
            SharedBlobCacheService<ByteCacheKey> service = cache.service();
            int region = Math.toIntExact(start / regionSize);
            AtomicInteger copied = new AtomicInteger();
            SharedBlobCacheService.RangeMissingHandler writer = (channel, channelPos, streamFactory, relativePos, len, progress, done) -> {
                ActionListener.completeWith(done, () -> {
                    assert cache.streamChunkIsOut(bytes) : "writing a chunk returned to the pool";
                    copyHeldBytesToCache(channel, bytes, relativePos, channelPos, relativePos, len, progress);
                    copied.addAndGet(len);
                    return null;
                });
            };
            try {
                cache.fillExecutor().execute(() -> {
                    // What this chunk did not write was cached already or being filled by another reader: a stream that read it from
                    // storage although it was cached says how often the cache read missed what was there. Completed once: the blob
                    // cache can fail a fetch after its gaps completed, and the bytes are counted under one outcome only.
                    ActionListener<Boolean> written = ActionListener.notifyOnce(ActionListener.runAfter(ActionListener.wrap(fetched -> {
                        cache.counters().teeBytesAlreadyCached.add(length - copied.get());
                    }, e -> {
                        cache.counters().teeDroppedWriteFailed.add(length);
                        logger.debug(() -> "failed to cache [" + start + ", " + (start + length) + ") of [" + delegate.path() + "]", e);
                    }), release));
                    try {
                        service.fetchRange(
                            key,
                            region,
                            ByteRange.of(start, start + length),
                            key.fileLength(),
                            writer,
                            EsExecutors.DIRECT_EXECUTOR_SERVICE,
                            true,
                            SharedBlobCacheService.UNKNOWN_TIMESTAMP,
                            false,
                            written
                        );
                    } catch (Exception e) {
                        written.onFailure(e);
                    }
                });
            } catch (Exception e) {
                // Rejected, or the pool is shut down: the bytes are not cached.
                cache.counters().teeDroppedRejected.add(length);
                release.run();
            }
        }

        /** The chunk back to the pool, by the one thread that cleans up: no task holds it, and nothing reads into it after this. */
        private void releaseChunk() {
            byte[] own = chunk;
            chunk = null;
            held = NOTHING_HELD;
            if (own != null) {
                cache.releaseStreamChunk(own);
            }
        }

        /** The bytes this stream has read from the cache and not yet returned, as a stream that never reaches storage. */
        private InputStream held() {
            return new InputStream() {
                @Override
                public int read() throws IOException {
                    byte[] one = new byte[1];
                    int n = read(one, 0, 1);
                    return n <= 0 ? -1 : one[0] & 0xFF;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    Objects.checkFromIndexSize(off, len, b.length);
                    // The held bytes are a view of the chunk, which a close from another thread returns to the pool.
                    enter();
                    try {
                        if (len == 0) {
                            return 0;
                        }
                        if (held.hasRemaining() == false) {
                            return -1;
                        }
                        int n = Math.min(len, held.remaining());
                        assert cache.streamChunkIsOut(held.array()) : "reading a chunk returned to the pool";
                        held.get(b, off, n);
                        return n;
                    } finally {
                        exit();
                    }
                }
            };
        }

        /**
         * The rest of the span without the retry layer's resume. In store mode it reads the request around the retry layer, as the
         * uncached stream's bypass would, and still copies what it reads into the chunk. In cache mode there is no connection to drain,
         * so it reads only what the stream holds.
         */
        InputStream withoutResume() {
            InputStream request = in;
            if (request == null) {
                return held();
            }
            InputStream bypass = ResumeBypassingStorageObject.withoutResume(delegate, request);
            return new InputStream() {
                @Override
                public int read() throws IOException {
                    byte[] one = new byte[1];
                    int n = read(one, 0, 1);
                    return n <= 0 ? -1 : one[0] & 0xFF;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    Objects.checkFromIndexSize(off, len, b.length);
                    enter();
                    try {
                        if (len == 0) {
                            return 0;
                        }
                        return readFromStore(bypass, b, off, len);
                    } finally {
                        exit();
                    }
                }
            };
        }

        @Override
        public int available() throws IOException {
            InputStream request = in;
            return request == null ? held.remaining() : (int) Math.min(request.available(), end - position);
        }

        @Override
        public void close() throws IOException {
            close(false);
        }

        /**
         * Closes the stream from any thread, once. With the reader outside a read, the closing thread writes the last chunk, after
         * reading the rest of the page the reader stopped in unless {@code abort} is set: a reader handed between threads closes its
         * stream on whichever thread holds it, and that close is the same as on one thread. With the reader inside a read, the reader
         * writes the chunk as it leaves, and the request is aborted, which wakes a reader blocked on it as cancelling an uncached stream
         * does; an abort aborts it too. Otherwise the request is closed. A second close returns at once, save that an abort arriving while
         * the first close reads a page pad aborts the request under that read.
         *
         * @param abort whether this close is a cancel: {@link #abortStream}, or this object being closed
         */
        private void close(boolean abort) throws IOException {
            if (abort) {
                aborting = true;
            }
            if (closed.compareAndSet(false, true) == false) {
                // Another close runs the close. An abort still wakes a page pad that close may be reading, as it would wake a reader.
                InputStream request = in;
                if (abort && padding && request != null) {
                    abortQuietly(request);
                }
                return;
            }
            waits.unregister(this);
            assert cache.runStreamHandshakeHook();
            boolean readerInside = busy;
            try {
                if (readerInside == false) {
                    cleanUp(abort == false);
                }
            } finally {
                InputStream request = in;
                if (request != null) {
                    if (abort || readerInside || aborting) {
                        delegate.abortStream(request);
                    } else {
                        request.close();
                    }
                }
            }
        }

        private void abortQuietly(InputStream opened) {
            try {
                delegate.abortStream(opened);
            } catch (Exception e) {
                logger.debug(() -> "failed to abort the request of [" + delegate.path() + "]", e);
            }
        }
    }

    /** An empty view: what a stream holds before its first cache read. */
    private static final ByteBuffer NOTHING_HELD = ByteBuffer.allocate(0);

    @Override
    public void abortStream(InputStream stream) throws IOException {
        if (stream instanceof CachedStream cached) {
            cached.close(true);
        } else {
            delegate.abortStream(stream);
        }
    }

    /**
     * In cache mode the bypass of a cached stream reads only the bytes the stream holds, as there is no connection to drain; in store
     * mode it reads the stream's request around the retry layer, as the bypass of an uncached stream does.
     */
    @Override
    public InputStream withoutResume(InputStream stream) {
        if (stream instanceof CachedStream cached) {
            return cached.withoutResume();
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

    /** Waits for {@code future}, which this object fails when it is closed. */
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

    /** A failure of the request that fetched a gap. The reader that started the fetch gets it; readers waiting on the gap read around. */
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

    /** The read's storage object was closed while it waited. */
    static final class ReadAbandonedException extends IOException {
        ReadAbandonedException() {
            super("read abandoned: its stream or storage object was closed");
        }
    }

    /**
     * The waits of this object's blocking reads, and its open streams: closing it fails every future a blocking read is parked on and
     * closes every registered stream, a stream's own and a blocking read's fill request alike, which is how a blocked reader is woken
     * from another thread when the object is closed.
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
                abort(stream);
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
                    abort(c);
                }
            }
        }

        /** Closing the object cancels its streams: a stream of this object's is aborted, so it reads nothing more for a page pad. */
        private static void abort(Closeable stream) {
            if (stream instanceof CachedStream cached) {
                try {
                    cached.close(true);
                } catch (Exception e) {
                    logger.debug("failed to abort a stream of a closed object", e);
                }
            } else {
                IOUtils.closeWhileHandlingException(stream);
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
