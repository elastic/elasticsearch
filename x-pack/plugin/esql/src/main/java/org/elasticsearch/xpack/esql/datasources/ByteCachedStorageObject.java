/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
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
 */
final class ByteCachedStorageObject implements StorageObject, ResumeBypassingStorageObject {

    private static final Logger logger = LogManager.getLogger(ByteCachedStorageObject.class);

    private final StorageObject delegate;
    private final DatasetByteCache cache;

    ByteCachedStorageObject(StorageObject delegate, DatasetByteCache cache) {
        this.delegate = delegate;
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
        if (readIfCached(key, position, target.duplicate().limit(target.position() + (int) length))) {
            cache.counters().asyncHits.increment();
            cache.counters().readBytes.add(length);
            target.position(0).limit((int) length);
            respond(listener, result);
            return () -> {};
        }
        cache.counters().asyncMisses.increment();
        final ByteRange rangeToWrite = pageAligned(ByteRange.of(position, position + length), key.fileLength());
        final int size = Math.toIntExact(rangeToWrite.length());
        // Reserved before the request is sent: a miss refused for heap makes the uncached read, of its exact range, and caches nothing.
        if (cache.tryReserveFillHeap(size) == false) {
            result.close();
            cache.counters().fallbacks.increment();
            return delegate.startReadBytesAsync(position, length, factory, executor, listener, barge);
        }
        // One reservation for the request, whatever attempts the retry layer below makes: each attempt allocates against it, and it is
        // released once the request is over and none of its buffers is open, the one passed to the cache write included.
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
        final ActionListener<DirectReadBuffer> onFetched = ActionListener.runAfter(new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer fetched) {
                if (completed.compareAndSet(false, true) == false) {
                    fetched.close();
                    return;
                }
                try {
                    ByteBuffer bytes = fetched.buffer();
                    if (bytes.remaining() != size) {
                        throw new EOFException("expected [" + size + "] bytes, got [" + bytes.remaining() + "]");
                    }
                    ByteBuffer slice = bytes.duplicate();
                    int from = slice.position() + Math.toIntExact(position - rangeToWrite.start());
                    slice.limit(from + (int) length).position(from);
                    target.clear().put(slice).flip();
                    cache.counters().readBytes.add(length);
                } catch (Exception e) {
                    fetched.close();
                    result.close();
                    listener.onFailure(e);
                    return;
                }
                // The write is handed to the fill pool before the reader is answered, so that it does not wait for the reader's work.
                ByteBuffer bytes = fetched.buffer();
                writeBehind(key, bytes.array(), bytes.arrayOffset() + bytes.position(), rangeToWrite.start(), size, fetched::close);
                respond(listener, result);
            }

            @Override
            public void onFailure(Exception e) {
                if (completed.compareAndSet(false, true) == false) {
                    return;
                }
                result.close();
                listener.onFailure(e);
            }
        }, () -> {
            requestOver.set(true);
            releaseWhenDone.run();
        });
        cache.counters().fillRequests.increment();
        try {
            return delegate.startReadBytesAsync(rangeToWrite.start(), size, heapBuffers, executor, onFetched, barge);
        } catch (Exception e) {
            onFetched.onFailure(e);
            return () -> {};
        }
    }

    /** Hands {@code result} to the caller; a throw from the caller's listener is the caller's, and the result is not released here. */
    private void respond(ActionListener<DirectReadBuffer> listener, DirectReadBuffer result) {
        try {
            listener.onResponse(result);
        } catch (Exception e) {
            logger.warn(() -> "listener of a cached read of [" + delegate.path() + "] failed on its response", e);
        }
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
            cache.counters().fallbacks.increment();
            return delegate.readBytes(position, target);
        }
        boolean handedToWrite = false;
        try {
            byte[] bytes = new byte[size];
            ByteBuffer into = ByteBuffer.wrap(bytes);
            cache.counters().fillRequests.increment();
            // The request's reads, as the caller would make them without the cache: a short read is read on from where it stopped.
            while (into.hasRemaining()) {
                if (delegate.readBytes(rangeToWrite.start() + into.position(), into) <= 0) {
                    break;
                }
            }
            int skip = Math.toIntExact(position - rangeToWrite.start());
            int n = Math.min(length, into.position() - skip);
            if (n <= 0) {
                return -1;
            }
            target.put(bytes, skip, n);
            cache.counters().readBytes.add(n);
            // Only a whole range is cached: a store that ended early holds bytes this object's key does not describe.
            if (into.hasRemaining() == false) {
                handedToWrite = true;
                writeBehind(key, bytes, 0, rangeToWrite.start(), size, () -> cache.releaseFillHeap(size));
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

    private void countPassThrough(ByteCacheKey key) {
        if (key == null) {
            cache.counters().notCacheable.increment();
        } else {
            cache.counters().passedThroughOnFillThread.increment();
        }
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

    /**
     * Writes {@code [start, start + length)} of the object, held in {@code bytes} from {@code offset}, to the cache on the fill pool,
     * and closes {@code release} once it is done, whatever happens. Parts that are cached already, or that another reader is filling,
     * are skipped. A write the pool refuses is dropped: the bytes are not cached, and the reader is not held back.
     */
    private void writeBehind(ByteCacheKey key, byte[] bytes, int offset, long start, int length, Releasable release) {
        try {
            cache.fillExecutor().execute(() -> {
                try {
                    writeHeldBytes(key, bytes, offset, start, length);
                } catch (Exception e) {
                    logger.debug(() -> "failed to cache [" + start + ", " + (start + length) + ") of [" + delegate.path() + "]", e);
                } finally {
                    release.close();
                }
            });
        } catch (Exception e) {
            // Rejected, or the pool is shut down.
            cache.counters().fillsRejected.increment();
            release.close();
        }
    }

    /**
     * Copies held bytes into the cache file on the current thread, a fill pool thread, region by region. Each region's gaps are claimed
     * with the bytes in hand, so a claim lasts one copy, and the write never waits for a part another reader is filling.
     */
    private void writeHeldBytes(ByteCacheKey key, byte[] bytes, int offset, long start, int length) {
        SharedBlobCacheService<ByteCacheKey> service = cache.service();
        long regionSize = service.getRegionSize();
        long end = start + length;
        for (long at = start; at < end;) {
            int region = Math.toIntExact(at / regionSize);
            long regionEnd = Math.min(end, (region + 1) * regionSize);
            int from = offset + Math.toIntExact(at - start);
            service.fetchRange(
                key,
                region,
                ByteRange.of(at, regionEnd),
                key.fileLength(),
                (channel, channelPos, streamFactory, relativePos, len, progress, done) -> ActionListener.completeWith(done, () -> {
                    copyHeldBytesToCache(channel, bytes, from + relativePos, channelPos, relativePos, len, progress);
                    return null;
                }),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                true,
                SharedBlobCacheService.UNKNOWN_TIMESTAMP,
                false,
                ActionListener.wrap(
                    fetched -> {},
                    e -> logger.debug(() -> "failed to cache region [" + region + "] of [" + delegate.path() + "]", e)
                )
            );
            at = regionEnd;
        }
    }

    /** Copies bytes the fill pool holds in memory to the cache file. */
    private void copyHeldBytesToCache(
        SharedBytes.IO channel,
        byte[] bytes,
        int offset,
        int channelPos,
        int relativePos,
        int len,
        IntConsumer progress
    ) throws IOException {
        copyToCache(channel, new ByteArrayInputStream(bytes, offset, len), channelPos, relativePos, len, progress);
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
