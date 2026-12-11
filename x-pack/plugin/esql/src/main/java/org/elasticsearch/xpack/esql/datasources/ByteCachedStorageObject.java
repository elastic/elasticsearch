/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.IntConsumer;
import java.util.function.UnaryOperator;

/**
 * A {@link StorageObject} that serves its reads from the {@link DatasetByteCache} when the object has a version and a known length,
 * and passes them to its delegate otherwise. The wrapper decides per read from the version, the length and the entry point; it never
 * looks at the file type.
 *
 * <p>The cache never holds a reader back. A range read is served from the cache file only when every byte of it is there; reading it
 * claims nothing and waits for nothing. Any other read is a miss, and makes the one request through this object's delegate that the
 * read would make without the cache, on the caller's thread or executor: it does not wait for another reader that is fetching the
 * same bytes, it does not write the cache file and it does not read back what it fetched. The fetched bytes are held on the heap, and
 * the fill pool writes them to the cache behind the reader. When the heap the fills may hold is spent, or the fill pool refuses the
 * write, the bytes are not cached and the reader carries on. A stream reads what the cache does not hold with the one request an
 * uncached stream makes, through this object's delegate, and leaves the writing of those bytes to the fill pool in the same way.
 *
 * <p>So that the cache file takes the bytes, a miss fetches its range widened to whole pages: at most {@code 2 * (PAGE_SIZE - 1)}
 * bytes more than the uncached read, and never another request. A miss whose heap is refused reads its exact range, uncached.
 *
 * <p>The cache is the outermost read layer of a query's objects: the per-query storage budget is placed under it ({@link #belowCache}),
 * so a hit takes no per-query permit, and a miss takes one through its delegate and is retried below it like any read.
 */
final class ByteCachedStorageObject implements StorageObject, ResumeBypassingStorageObject {

    private static final Logger logger = LogManager.getLogger(ByteCachedStorageObject.class);

    /** The longest read the cache serves or fills: the read widened to whole pages must still fit the int-sized buffer of a fill. */
    private static final int MAX_CACHED_READ = Integer.MAX_VALUE - 2 * SharedBytes.PAGE_SIZE;

    /** Size of a stream's chunk: the most a warm stream reads from the cache at once, and the most a write behind a cold one holds. */
    static final int STREAM_BUFFER_SIZE = DatasetByteCache.STREAM_CHUNK_SIZE;

    private final StorageObject delegate;
    private final DatasetByteCache cache;
    private final OpenStreams openStreams = new OpenStreams();
    /** {@code delegate.path().toString()}, computed on first use; a race computes the same string twice. */
    private String pathString;

    ByteCachedStorageObject(StorageObject delegate, DatasetByteCache cache) {
        this.delegate = delegate;
        this.cache = cache;
    }

    StorageObject delegate() {
        return delegate;
    }

    /**
     * Puts {@code layer} under the cache when {@code object} reads through it, and over {@code object} otherwise. The cache is the
     * outermost read layer: a layer that prices a storage request, such as the per-query budget, goes under it, so that a hit does not
     * pay for a request it does not make.
     */
    static StorageObject belowCache(StorageObject object, UnaryOperator<StorageObject> layer) {
        if (object instanceof ByteCachedStorageObject cached) {
            return new ByteCachedStorageObject(layer.apply(cached.delegate), cached.cache);
        }
        return layer.apply(object);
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
        ByteCacheKey key = key();
        if (key == null || length <= 0 || length > MAX_CACHED_READ || position < 0 || position + length > key.fileLength()) {
            cache.counters().notCacheable.increment();
            return delegate.startReadBytesAsync(position, length, factory, executor, listener, barge);
        }
        final int readLength = (int) length;
        // The reader's buffer is allocated only once its bytes are known to be there, here or when the fetch delivers them, so a miss
        // does not hold it for the length of its request.
        if (isCached(key, position, readLength)) {
            final DirectReadBuffer result;
            try {
                result = factory.allocateWritableWindow(readLength);
            } catch (Exception e) {
                listener.onFailure(e);
                return () -> {};
            }
            final ByteBuffer target = result.buffer();
            if (readIfCached(key, position, target.duplicate().limit(target.position() + readLength))) {
                cache.counters().asyncHits.increment();
                cache.counters().readBytes.add(readLength);
                target.position(0).limit(readLength);
                // A hit completes the listener on the calling thread and does not use the executor.
                respond(listener, result);
                return () -> {};
            }
            // Evicted between the check and the read: a miss.
            result.close();
        }
        cache.counters().asyncMisses.increment();
        final ByteRange rangeToWrite = pageAligned(ByteRange.of(position, position + length), key.fileLength());
        final int size = Math.toIntExact(rangeToWrite.length());
        // Reserved before the request is sent: a miss refused for heap makes the uncached read, of its exact range, and caches nothing.
        if (cache.tryReserveFillHeap(size) == false) {
            return delegate.startReadBytesAsync(position, length, factory, executor, listener, barge);
        }
        // One reservation for the request, whatever attempts the retry layer below makes: each attempt allocates against it, and it is
        // released once the request is over, none of its buffers is open and its cache write, if any, is done.
        final AtomicInteger openBuffers = new AtomicInteger();
        final AtomicBoolean requestOver = new AtomicBoolean();
        final AtomicBoolean reservationReleased = new AtomicBoolean();
        final Runnable releaseWhenDone = () -> {
            if (requestOver.get() && openBuffers.get() == 0 && reservationReleased.compareAndSet(false, true)) {
                cache.releaseFillHeap(size);
            }
        };
        final DirectBufferFactory heapBuffers = n -> {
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
        final AtomicBoolean completed = new AtomicBoolean();
        final Runnable requestDone = () -> {
            requestOver.set(true);
            releaseWhenDone.run();
        };
        // Not wrapped by ActionListener.runAfter, which asserts that a listener does not throw: a throw from the reader's listener on a
        // miss goes to the thread that completed the fetch, as it does through the layers below, and they release the fetched buffer.
        final ActionListener<DirectReadBuffer> onFetched = new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer fetched) {
                try {
                    deliver(fetched);
                } finally {
                    requestDone.run();
                }
            }

            private void deliver(DirectReadBuffer fetched) {
                if (completed.compareAndSet(false, true) == false) {
                    fetched.close();
                    return;
                }
                // The copy into the reader's buffer runs on the thread that completes the fetch: moving it would add a thread hop to
                // every miss.
                final ByteBuffer bytes = fetched.buffer();
                final int skip = Math.toIntExact(position - rangeToWrite.start());
                DirectReadBuffer result = null;
                try {
                    if (bytes.remaining() < skip + readLength) {
                        throw new EOFException(
                            "expected [" + length + "] bytes at [" + position + "], got [" + Math.max(0, bytes.remaining() - skip) + "]"
                        );
                    }
                    result = factory.allocateWritableWindow(readLength);
                    ByteBuffer slice = bytes.duplicate();
                    int from = slice.position() + skip;
                    slice.limit(from + readLength).position(from);
                    result.buffer().clear().put(slice).flip();
                } catch (Exception e) {
                    fetched.close();
                    if (result != null) {
                        result.close();
                    }
                    listener.onFailure(e);
                    return;
                }
                // Only a whole range is cached: a fetch short in its page padding answers the reader and caches nothing. The write is
                // handed to the fill pool before the reader is answered, so that it does not wait for the reader's work. The write
                // holds the reservation as one more open buffer rather than holding the fetched buffer: the fetched buffer is closed
                // here once the reader has its bytes, or, if the reader's listener throws, by the layer below, which closes the buffer
                // it delivered when its listener throws.
                if (bytes.remaining() == size) {
                    openBuffers.incrementAndGet();
                    final Runnable writeDone = () -> {
                        openBuffers.decrementAndGet();
                        releaseWhenDone.run();
                    };
                    ActionListener<Integer> written = ActionListener.runAfter(logFailedWrite(rangeToWrite), writeDone);
                    int offset = bytes.arrayOffset() + bytes.position();
                    if (writeBehind(key, bytes.array(), offset, rangeToWrite.start(), size, written) == false) {
                        cache.counters().fillsRejected.increment();
                        writeDone.run();
                    }
                }
                respond(listener, result);
                fetched.close();
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    if (completed.compareAndSet(false, true)) {
                        listener.onFailure(e);
                    }
                } finally {
                    requestDone.run();
                }
            }
        };
        cache.counters().fillRequests.increment();
        try {
            return delegate.startReadBytesAsync(rangeToWrite.start(), size, heapBuffers, executor, onFetched, barge);
        } catch (Exception e) {
            if (completed.get()) {
                // The read completed on this thread and its listener threw: the exception is the caller's.
                throw ExceptionsHelper.convertToRuntime(e);
            }
            onFetched.onFailure(e);
            return () -> {};
        }
    }

    /**
     * Hands {@code result} to the caller. A throw from the caller's listener releases {@code result} and is rethrown, to the caller on
     * a hit and to the thread that completed the fetch on a miss, as the layers below do. On a miss the bytes were handed to the cache
     * write before, so a listener that throws does not lose them for the cache.
     */
    private static void respond(ActionListener<DirectReadBuffer> listener, DirectReadBuffer result) {
        try {
            listener.onResponse(result);
        } catch (Exception e) {
            try {
                result.close();
            } catch (Exception closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw ExceptionsHelper.convertToRuntime(e);
        }
    }

    /**
     * The one storage request a cold read of a {@link ByteBuffer} makes is the delegate's own, uncached and with nothing filled, so it
     * keeps whatever the layers below do for this entry point; a read whose bytes are all cached is served with no request.
     */
    @Override
    public void readBytesAsync(long position, ByteBuffer target, Executor executor, ActionListener<Integer> listener) {
        ByteCacheKey key = key();
        if (key != null && position >= 0 && position < key.fileLength() && target.hasRemaining()) {
            int length = (int) Math.min(target.remaining(), key.fileLength() - position);
            ByteBuffer window = target.duplicate();
            window.limit(window.position() + length);
            if (readIfCached(key, position, window)) {
                cache.counters().asyncHits.increment();
                cache.counters().readBytes.add(length);
                target.position(target.position() + length);
                listener.onResponse(length);
                return;
            }
            cache.counters().asyncMisses.increment();
        } else {
            cache.counters().notCacheable.increment();
        }
        delegate.readBytesAsync(position, target, executor, listener);
    }

    // === blocking reads ===

    @Override
    public int readBytes(long position, ByteBuffer target) throws IOException {
        ByteCacheKey key = key();
        if (key == null || position < 0) {
            cache.counters().notCacheable.increment();
            return delegate.readBytes(position, target);
        }
        if (target.hasRemaining() == false) {
            return 0;
        }
        if (position >= key.fileLength()) {
            return -1;
        }
        int length = (int) Math.min(target.remaining(), key.fileLength() - position);
        if (length > MAX_CACHED_READ) {
            cache.counters().notCacheable.increment();
            return delegate.readBytes(position, target);
        }
        ByteBuffer window = target.duplicate();
        window.limit(window.position() + length);
        if (readIfCached(key, position, window)) {
            cache.counters().blockingHits.increment();
            cache.counters().readBytes.add(length);
            target.position(target.position() + length);
            return length;
        }
        cache.counters().blockingMisses.increment();
        ByteRange rangeToWrite = pageAligned(ByteRange.of(position, position + length), key.fileLength());
        int size = Math.toIntExact(rangeToWrite.length());
        // Reserved before the request is sent: a miss refused for heap makes the uncached read, of its exact range, and caches nothing.
        if (cache.tryReserveFillHeap(size) == false) {
            return delegate.readBytes(position, target);
        }
        boolean handedToWrite = false;
        try {
            byte[] bytes = new byte[size];
            ByteBuffer into = ByteBuffer.wrap(bytes);
            cache.counters().fillRequests.increment();
            // One request, as the uncached read makes: readBytes returns short only at the end of the content (the interface default
            // reads until its buffer is full), so a second call could only be a request an uncached read does not make.
            delegate.readBytes(rangeToWrite.start(), into);
            int skip = Math.toIntExact(position - rangeToWrite.start());
            int n = Math.min(length, into.position() - skip);
            if (n <= 0) {
                return -1;
            }
            target.put(bytes, skip, n);
            // Only a whole range is cached: a store that ended early holds bytes this object's key does not describe.
            if (into.hasRemaining() == false) {
                ActionListener<Integer> written = ActionListener.runAfter(logFailedWrite(rangeToWrite), () -> cache.releaseFillHeap(size));
                handedToWrite = writeBehind(key, bytes, 0, rangeToWrite.start(), size, written);
                if (handedToWrite == false) {
                    cache.counters().fillsRejected.increment();
                }
            }
            return n;
        } finally {
            if (handedToWrite == false) {
                cache.releaseFillHeap(size);
            }
        }
    }

    @Override
    public InputStream newStream() throws IOException {
        return openStream(0, READ_TO_END, true);
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        return openStream(position, length, false);
    }

    private InputStream openStream(long position, long length, boolean wholeObject) throws IOException {
        ByteCacheKey key = key();
        if (key == null || position < 0) {
            cache.counters().notCacheable.increment();
            return wholeObject ? delegate.newStream() : delegate.newStream(position, length);
        }
        // A length past the end of the object is clamped to it, as a huge length asks for the rest of the object.
        long end = length == READ_TO_END || length > key.fileLength() - position ? key.fileLength() : position + length;
        // A span longer than the cache cannot be resident at once, so a read through it would evict its own regions. A split of a
        // larger object is compared by its own span.
        if (Math.max(position, end) - position > cache.usableCapacity()) {
            cache.counters().streamsTooLarge.increment();
            return wholeObject ? delegate.newStream() : delegate.newStream(position, length);
        }
        cache.counters().streamsOpened.increment();
        CachedStream stream = new CachedStream(key, position, Math.max(position, end), wholeObject);
        openStreams.register(stream);
        return stream;
    }

    /** The cache key of the delegate, or null when it cannot be cached. */
    private ByteCacheKey key() {
        String path = pathString;
        if (path == null) {
            path = delegate.path().toString();
            pathString = path;
        }
        return ByteCacheKey.keyFor(delegate, path);
    }

    /**
     * Whether every byte of {@code [position, position + length)} is in the cache now, region by region, from the regions' trackers
     * alone: no byte is read and no buffer is needed. A true answer can still be followed by a miss, if a region is evicted in between.
     */
    private boolean isCached(ByteCacheKey key, long position, int length) {
        SharedBlobCacheService<ByteCacheKey>.CacheFile cacheFile = cacheFile(key);
        long regionSize = cache.service().getRegionSize();
        try {
            for (int done = 0; done < length;) {
                long at = position + done;
                long regionEnd = (at / regionSize + 1) * regionSize;
                int part = (int) Math.min(length - done, regionEnd - at);
                if (cacheFile.isPresent(at, part) == false) {
                    return false;
                }
                done += part;
            }
        } catch (Exception e) {
            logger.debug(() -> "failed to look up [" + delegate.path() + "] in the cache; reading it from storage", e);
            return false;
        }
        return true;
    }

    /**
     * Reads {@code window.remaining()} bytes at {@code position} from the cache file into {@code window} if every one of them is there
     * now, region by region. Nothing is claimed, allocated or waited for: bytes that are absent, or that another reader is filling,
     * make the read a miss. A cache file that cannot be read is a miss too: the reader reads from storage, as it would without the
     * cache.
     *
     * @return true with the bytes in {@code window}; false with {@code window}'s position unchanged
     */
    private boolean readIfCached(ByteCacheKey key, long position, ByteBuffer window) {
        SharedBlobCacheService<ByteCacheKey>.CacheFile cacheFile = cacheFile(key);
        long regionSize = cache.service().getRegionSize();
        int start = window.position();
        int length = window.remaining();
        try {
            for (int done = 0; done < length;) {
                long at = position + done;
                long regionEnd = (at / regionSize + 1) * regionSize;
                int part = (int) Math.min(length - done, regionEnd - at);
                ByteBuffer slice = window.duplicate();
                slice.position(start + done).limit(start + done + part);
                if (cacheFile.tryReadIfPresent(slice, at) == false) {
                    return false;
                }
                done += part;
            }
        } catch (Exception e) {
            logger.debug(() -> "failed to read [" + delegate.path() + "] from the cache; reading it from storage", e);
            return false;
        }
        window.position(start + length);
        return true;
    }

    /** A listener for a range read's cache write that only logs its failure: the reader has its bytes already. */
    private ActionListener<Integer> logFailedWrite(ByteRange range) {
        return ActionListener.wrap(
            copied -> {},
            e -> logger.debug(() -> "failed to cache [" + range.start() + ", " + range.end() + ") of [" + delegate.path() + "]", e)
        );
    }

    /**
     * Writes {@code [start, start + length)} of the object, held in {@code bytes} from {@code offset}, to the cache on the fill pool.
     * Parts that are cached already, or that another reader is filling, are skipped.
     *
     * @return false, with nothing done and {@code written} not completed, when the fill pool refused the write: the caller counts the
     *         refusal and releases what it holds. Otherwise {@code written} is completed exactly once, with the number of bytes this
     *         write copied into the cache file, or with the first failure of a region.
     */
    boolean writeBehind(ByteCacheKey key, byte[] bytes, int offset, long start, int length, ActionListener<Integer> written) {
        try {
            cache.fillExecutor().execute(() -> writeHeldBytes(key, bytes, offset, start, length, written));
            return true;
        } catch (Exception e) {
            // Rejected, or the pool is shut down.
            return false;
        }
    }

    /**
     * Copies held bytes into the cache file on the current thread, a fill pool thread, region by region. Each region's gaps are claimed
     * with the bytes in hand, so a claim lasts one copy, and the write never waits for a part another reader is filling. Completes
     * {@code written} once every region is done.
     */
    private void writeHeldBytes(ByteCacheKey key, byte[] bytes, int offset, long start, int length, ActionListener<Integer> written) {
        AtomicInteger copied = new AtomicInteger();
        try (RefCountingListener regions = new RefCountingListener(written.<Void>map(ignored -> copied.get()))) {
            try {
                SharedBlobCacheService<ByteCacheKey> service = cache.service();
                long regionSize = service.getRegionSize();
                long end = start + length;
                for (long at = start; at < end;) {
                    int region = Math.toIntExact(at / regionSize);
                    long regionEnd = Math.min(end, (region + 1) * regionSize);
                    int from = offset + Math.toIntExact(at - start);
                    ActionListener<Boolean> regionDone = ActionListener.notifyOnce(regions.<Boolean>acquire(fetched -> {}));
                    try {
                        service.fetchRange(
                            key,
                            region,
                            ByteRange.of(at, regionEnd),
                            key.fileLength(),
                            (channel, channelPos, streamFactory, relativePos, len, progress, done) -> ActionListener.completeWith(
                                done,
                                () -> {
                                    copyToCache(channel, bytes, from + relativePos, channelPos, relativePos, len, progress);
                                    copied.addAndGet(len);
                                    return null;
                                }
                            ),
                            EsExecutors.DIRECT_EXECUTOR_SERVICE,
                            true,
                            SharedBlobCacheService.UNKNOWN_TIMESTAMP,
                            false,
                            regionDone
                        );
                    } catch (Exception e) {
                        // fetchRange fails its listener itself, except for what it throws before it gets there.
                        regionDone.onFailure(e);
                        break;
                    }
                    at = regionEnd;
                }
            } catch (Exception e) {
                regions.acquire().onFailure(e);
            }
        }
    }

    /**
     * Copies bytes the fill pool holds in memory to the cache file, through the fill pool thread's copy buffer. Both writers, range
     * reads and streams, copy here, counted in {@link DatasetByteCache#writesInFlight} for as long as the copy runs, so streams know a
     * read of the cache file may now queue behind it.
     */
    private void copyToCache(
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
            SharedBytes.copyToCacheFileAligned(
                channel,
                new ByteArrayInputStream(bytes, offset, len),
                channelPos,
                relativePos,
                len,
                progress,
                DatasetByteCache.copyBuffer()
            );
        } finally {
            cache.endWrite();
        }
        cache.counters().fillBytes.add(len);
    }

    // === streams ===

    /**
     * A stream over a span of the object. It serves what the cache holds and, from the first byte the cache cannot serve, reads the rest
     * of the span with the one storage request an uncached stream would make: the bytes go to the reader as they arrive, and a copy of
     * them goes into a chunk the fill pool writes to the cache behind the reader. The reading thread never writes the cache file, never
     * reads back what it fetched, and never waits for a cache write, the heap budget, the fill pool or another reader; a write that
     * cannot be done is dropped, and the reader carries on with its request. The one cache-only read it does is the rest of the last
     * page, at most {@code PAGE_SIZE - 1} bytes from its own open request and bounded by the provider's read timeout, at the end of the
     * span or on a plain close between reads. When caching has stopped for the span that pad is skipped, and the request, widened to
     * the page end, is closed with up to {@code PAGE_SIZE - 1} bytes unread.
     *
     * <p>The stream starts in cache mode and switches to store mode once, when not even the page holding the next byte is cached, or
     * the next chunk is not cached whole while the cache file is being written ({@link #readFromCache}), and never back: after the
     * switch the cache is not consulted again, so an eviction or a failed fill cannot make it open a second request. The request, its
     * admission wait and its errors therefore come from the first read the cache cannot serve, not from opening the stream; a stream
     * served from the cache alone makes no request at all. The cache file takes whole pages only, so the
     * request starts at the page holding the first byte it serves and ends at the page holding the end of the span: the partial page
     * before the reader's first byte is read before it, and the partial page after the last byte the reader takes is read when the
     * reader reaches the end of the span or the stream is closed between reads, on whichever thread, at most
     * {@code 2 * (PAGE_SIZE - 1)} bytes more than an uncached stream reads and never another request. A stream that is aborted
     * ({@link #abortStream}, or this object closed), closed while its reader is inside a read, or whose request failed reads no page
     * after its last byte. Two readers cold on the same bytes at once each make their request, as they would without the cache.
     *
     * <p>A stream caches nothing more of its span after a chunk it knows was dropped, or whose write failed. A hole can still appear:
     * from an eviction (regions are evicted one at a time), from a chunk queued before a failure was seen, or from another reader's
     * fill that failed. A later stream over the span then serves the cached prefix and makes its one request for everything after the
     * first hole, as a stream never returns to the cache once it has switched to store mode; that holds while no cache write is in
     * flight, and during one it may re-request up to a chunk of that prefix.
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
        /** Opened by {@link #newStream()}: a cold stream from the object's start makes the uncached whole-object request. */
        private final boolean wholeObject;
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
        /**
         * Set when a chunk is dropped, or when the fill pool fails to write one; the bytes read after it are not cached, and count
         * under the reason. Written by the fill pool on a failed write, so volatile.
         */
        private volatile LongAdder teeStopped;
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
        /** Set by the one site that closes or aborts the request, so it is ended once. */
        private final AtomicBoolean requestEnded = new AtomicBoolean();
        /** The array {@link #read()} reads one byte into; used by the reading thread only. */
        private final byte[] single = new byte[1];

        CachedStream(ByteCacheKey key, long position, long end, boolean wholeObject) {
            this.key = key;
            this.position = position;
            this.end = end;
            this.wholeObject = wholeObject;
            this.requestEnd = Math.min(BlobCacheUtils.roundUpToAlignedSize(end, SharedBytes.PAGE_SIZE), key.fileLength());
            this.regionSize = cache.service().getRegionSize();
            this.cacheFile = cacheFile(key);
        }

        /** One byte, through the same handshake as a read of many: a reader that reads byte by byte pays it per byte. */
        @Override
        public int read() throws IOException {
            int n = read(single, 0, 1);
            return n <= 0 ? -1 : single[0] & 0xFF;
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
                        // The end of a span served from the cache: the chunk goes back to the pool now, as in store mode.
                        cleanUp(false);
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
                cache.counters().readBytes.add(n);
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
            boolean partialReads = cache.writesInFlight() == false;
            for (long readEnd = chunkEnd;;) {
                int length = Math.toIntExact(readEnd - position);
                if (readCache(ByteBuffer.wrap(into, 0, length))) {
                    held = ByteBuffer.wrap(into, 0, length);
                    position = readEnd;
                    servedFromCache = true;
                    return true;
                }
                if (readEnd <= firstPageEnd) {
                    return false;
                }
                if (partialReads == false) {
                    // Counted only for a chunk that was partly cached, which the tracker tells without reading the file.
                    if (firstPageCached(firstPageEnd)) {
                        cache.counters().streamPartialReadsSkipped.increment();
                    }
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
        private boolean firstPageCached(long firstPageEnd) {
            try {
                return cacheFile.isPresent(position, firstPageEnd - position);
            } catch (Exception e) {
                logger.debug(() -> "failed to look up [" + delegate.path() + "] in the cache", e);
                return false;
            }
        }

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
            // Nothing served from the cache yet on a stream of the whole object: the request is the one an uncached stream makes, and
            // requestEnd is the object's length, so the tee is the same either way.
            InputStream opened = wholeObject && requestStart == 0
                ? delegate.newStream()
                : delegate.newStream(requestStart, requestEnd - requestStart);
            requestOpened = true;
            cache.counters().streamRequests.increment();
            if (servedFromCache) {
                cache.counters().streamSwitchesToStore.increment();
            }
            in = opened;
            assert cache.runStreamHandshakeHook();
            if (closed.get()) {
                // Closed while the request was being opened: close() may have looked for it before it was set, or found it and
                // ended it, which endRequest tells apart.
                in = null;
                endRequestQuietly(opened);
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
                endRequestQuietly(opened);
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
                if (teeStopped != null) {
                    teeStopped.add(n);
                    return;
                }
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
            if (requestFailed || in == null || teeStopped != null) {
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
         * can hold. A chunk at the end of the object is written whole, its last page included. Once caching has stopped for the span
         * the chunk's bytes are counted under the reason and dropped.
         */
        private void seal() {
            if (teeLength == 0) {
                return;
            }
            long sealEnd = teeStart + teeLength;
            LongAdder stopped = teeStopped;
            if (stopped != null) {
                stopped.add(teeLength);
                teeStart = sealEnd;
                teeLength = 0;
                return;
            }
            long writeEnd = sealEnd == key.fileLength() ? sealEnd : BlobCacheUtils.roundDownToAlignedSize(sealEnd, SharedBytes.PAGE_SIZE);
            int writeLength = Math.toIntExact(writeEnd - teeStart);
            cache.counters().teeDroppedPartialPage.add(teeLength - writeLength);
            if (writeLength > 0) {
                if (cache.tryReserveStreamHeap(STREAM_BUFFER_SIZE)) {
                    byte[] full = chunk;
                    chunk = null;
                    assert cache.streamChunkIsOut(full) : "handing a chunk returned to the pool to a write";
                    Runnable release = releaseOnce(full);
                    if (writeBehind(key, full, 0, teeStart, writeLength, chunkWritten(writeLength, teeStart, release)) == false) {
                        cache.counters().teeDroppedRejected.add(writeLength);
                        release.run();
                        teeStopped = cache.counters().teeDroppedRejected;
                    }
                } else {
                    cache.counters().teeDroppedForHeap.add(writeLength);
                    teeStopped = cache.counters().teeDroppedForHeap;
                }
            }
            teeStart = sealEnd;
            teeLength = 0;
        }

        /** Returns a written chunk and its heap to their pools, once, whichever of the write and a refusal gets there. */
        private Runnable releaseOnce(byte[] full) {
            AtomicBoolean released = new AtomicBoolean();
            return () -> {
                if (released.compareAndSet(false, true)) {
                    assert cache.streamChunkIsOut(full) : "releasing a chunk returned to the pool";
                    cache.releaseStreamHeap(STREAM_BUFFER_SIZE);
                    cache.releaseStreamChunk(full);
                }
            };
        }

        /**
         * The outcome of a chunk's write, counted once. What the write did not copy was cached already or being filled by another
         * reader: a stream that read it from storage although it was cached says how often the cache read missed what was there. It
         * also counts the cached bytes a stream re-read on purpose while a cache write was in flight ({@link #readFromCache}). A failed
         * write stops caching for the rest of the span.
         */
        private ActionListener<Integer> chunkWritten(int length, long start, Runnable release) {
            return ActionListener.runAfter(ActionListener.wrap(copied -> cache.counters().teeBytesAlreadyCached.add(length - copied), e -> {
                cache.counters().teeDroppedWriteFailed.add(length);
                if (teeStopped == null) {
                    teeStopped = cache.counters().teeDroppedWriteFailed;
                }
                logger.debug(() -> "failed to cache [" + start + ", " + (start + length) + ") of [" + delegate.path() + "]", e);
            }), release);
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
                    cache.counters().streamsWithoutRequest.increment();
                }
            } finally {
                releaseChunk();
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
                // Another close runs the close. An abort still wakes a page pad that close may be reading, as it would wake a reader:
                // a direct abort, not endRequest, as the close that claimed the request ends it only after its pad returns.
                InputStream request = in;
                if (abort && padding && request != null) {
                    abortQuietly(request);
                }
                return;
            }
            openStreams.unregister(this);
            assert cache.runStreamHandshakeHook();
            boolean readerInside = busy;
            try {
                if (readerInside == false) {
                    cleanUp(abort == false);
                }
            } finally {
                InputStream request = in;
                if (request != null) {
                    endRequest(request, abort || readerInside || aborting);
                }
            }
        }

        /** Closes or aborts the request, once, whichever of the closing thread and the opening reader gets there first. */
        private void endRequest(InputStream request, boolean abort) throws IOException {
            if (requestEnded.compareAndSet(false, true)) {
                if (abort) {
                    delegate.abortStream(request);
                } else {
                    request.close();
                }
            }
        }

        private void endRequestQuietly(InputStream request) {
            try {
                endRequest(request, true);
            } catch (Exception e) {
                logger.debug(() -> "failed to abort the request of [" + delegate.path() + "]", e);
            }
        }

        private void abortQuietly(InputStream request) {
            try {
                delegate.abortStream(request);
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

    /**
     * Range reads take a {@code CacheFile} per read: it remembers its last region in a plain field, and one object serves concurrent
     * reads.
     */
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

    /**
     * This object's open streams: closing the object aborts every one of them, which is how a reader blocked on a stream's request
     * is woken from another thread when the object is closed.
     */
    private static final class OpenStreams implements Closeable {
        private final Set<CachedStream> live = ConcurrentHashMap.newKeySet();
        private volatile boolean closed;

        void register(CachedStream stream) {
            live.add(stream);
            if (closed) {
                abort(stream);
            }
        }

        void unregister(CachedStream stream) {
            live.remove(stream);
        }

        @Override
        public void close() {
            closed = true;
            for (CachedStream stream : live) {
                abort(stream);
            }
        }

        /** Closing the object cancels its streams: a stream of this object's is aborted, so it reads nothing more for a page pad. */
        private static void abort(CachedStream stream) {
            try {
                stream.close(true);
            } catch (Exception e) {
                logger.debug("failed to abort a stream of a closed object", e);
            }
        }
    }

    // === forwarded ===

    @Override
    public void close() throws IOException {
        try {
            openStreams.close();
        } finally {
            delegate.close();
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
        return delegate.metrics();
    }

    @Override
    public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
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
