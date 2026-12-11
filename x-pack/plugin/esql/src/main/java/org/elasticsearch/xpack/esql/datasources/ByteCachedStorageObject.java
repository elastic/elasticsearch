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
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
 * write, the bytes are not cached and the reader carries on. Streams are the delegate's, uncached.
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

    private final StorageObject delegate;
    private final DatasetByteCache cache;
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
        return newStream(0, READ_TO_END);
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        return delegate.newStream(position, length);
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

    /** Copies bytes the fill pool holds in memory to the cache file, through the fill pool thread's copy buffer. */
    private void copyToCache(
        SharedBytes.IO channel,
        byte[] bytes,
        int offset,
        int channelPos,
        int relativePos,
        int len,
        IntConsumer progress
    ) throws IOException {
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
        cache.counters().fillBytes.add(len);
    }

    @Override
    public void abortStream(InputStream stream) throws IOException {
        delegate.abortStream(stream);
    }

    /** Streams are the delegate's, so their bypass is the delegate's too. */
    @Override
    public InputStream withoutResume(InputStream stream) {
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

    // === forwarded ===

    @Override
    public void close() throws IOException {
        delegate.close();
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
