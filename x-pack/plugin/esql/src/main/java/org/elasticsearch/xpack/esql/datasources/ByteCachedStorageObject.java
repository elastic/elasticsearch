/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.common.BufferFillScope;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Releasable;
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
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.function.IntConsumer;

/**
 * A {@link StorageObject} that serves its reads from the {@link DatasetByteCache} when the object has a version and a known length,
 * and passes them to its delegate otherwise. The wrapper decides per read from the version, the length and the entry point; it never
 * looks at the file type.
 *
 * <p>Async reads are filled by the cache's fill pool through a second delegate object, because a fill may outlive the read that
 * started it. Blocking reads ({@link #readBytes} and streams) fill their own gaps on the reading thread through this object's
 * delegate, so closing the stream or this object ends the fill as it would end an uncached read.
 *
 * <p>A failure that came from the fetch itself is passed to the caller. Any other failure means the cache could not serve the read,
 * and the read is re-issued on the delegate.
 */
final class ByteCachedStorageObject implements StorageObject, ResumeBypassingStorageObject {

    /** Size of a stream's refill buffer. */
    static final int STREAM_BUFFER_SIZE = 256 * 1024;

    /** Allocates the fill buffers of async fills; they are copied to the cache file and released at once. */
    private static final DirectBufferFactory FILL_BUFFERS = length -> new DirectReadBuffer(ByteBuffer.allocate(length), () -> {});

    private final StorageObject delegate;
    private final ByteCachedStorageProvider provider;
    private final DatasetByteCache cache;
    private final Waits waits = new Waits();
    private volatile StorageObject fillObject;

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
        final ActionListener<Integer> done = ActionListener.wrap(read -> {
            target.position(0).limit(read);
            listener.onResponse(result);
        }, e -> {
            result.close();
            FetchException fetch = fetchFailure(e);
            if (fetch != null) {
                listener.onFailure(fetch.getCause() instanceof Exception cause ? cause : fetch);
                return;
            }
            cache.counters().fallbacks.increment();
            delegate.startReadBytesAsync(position, length, factory, executor, listener, barge);
        });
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
        // Cancelling does not abort the fill: other reads may be waiting on it, and its bytes are worth keeping.
        return () -> {};
    }

    /**
     * Fills a gap an async read claimed: starts one async read of the gap on the fill object, and copies the bytes to the cache file on
     * the fill pool when they arrive.
     */
    private SharedBlobCacheService.RangeMissingHandler asyncFill(ByteCacheKey key, long writeStart) {
        return (channel, channelPos, streamFactory, relativePos, len, progressUpdater, completion) -> {
            cache.counters().fillRequests.increment();
            Executor fillExecutor = cache.fillExecutor();
            fillObject(key).startReadBytesAsync(writeStart + relativePos, len, FILL_BUFFERS, fillExecutor, ActionListener.wrap(fetched -> {
                try {
                    fillExecutor.execute(() -> ActionListener.completeWith(completion, () -> {
                        try (fetched) {
                            ByteBuffer bytes = fetched.buffer();
                            if (bytes.remaining() != len) {
                                throw new FetchException(new EOFException("expected [" + len + "] bytes, got [" + bytes.remaining() + "]"));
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
            }, e -> completion.onFailure(new FetchException(e))));
        };
    }

    private StorageObject fillObject(ByteCacheKey key) {
        StorageObject object = fillObject;
        if (object == null) {
            synchronized (this) {
                object = fillObject;
                if (object == null) {
                    object = provider.openFillObject(delegate.path(), key);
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
        // An object longer than the cache cannot be resident at once, so a read through it would evict its own regions.
        if (key.fileLength() > cache.usableCapacity()) {
            cache.counters().streamsTooLarge.increment();
            return delegate.newStream(position, length);
        }
        long end = length == READ_TO_END ? key.fileLength() : Math.min(key.fileLength(), Math.addExact(position, length));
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
                blockingFill(rangeToWrite.start()),
                delegate.path().toString(),
                ActionListener.wrap(read::complete, read::completeExceptionally)
            );
            n = await(read, owner);
            return n;
        } finally {
            owner.untrack(read);
            // On the thread that created the scope, so that nothing writes into the caller's buffer once this returns.
            scope.complete(n);
            target.position(target.position() + n);
        }
    }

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
                    blockingFill(sub.start()),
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

    /** Fills a gap a blocking read claimed: streams it from this object's delegate into the cache file on the current thread. */
    private SharedBlobCacheService.RangeMissingHandler blockingFill(long writeStart) {
        return (channel, channelPos, streamFactory, relativePos, len, progressUpdater, completion) -> ActionListener.completeWith(
            completion,
            () -> {
                cache.counters().fillRequests.increment();
                InputStream in;
                try {
                    in = delegate.newStream(writeStart + relativePos, len);
                } catch (IOException e) {
                    throw new FetchException(e);
                }
                try (in) {
                    copyToCache(channel, in, channelPos, relativePos, len, progressUpdater);
                } catch (IOException e) {
                    throw e instanceof FetchException ? e : new FetchException(e);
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
        private InputStream fallback;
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
                return true;
            } catch (CacheUnavailableException e) {
                cache.counters().fallbacks.increment();
                buffer.limit(0);
                fallback = delegate.newStream(position, end - position);
                return false;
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
            if (fallback != null) {
                delegate.abortStream(fallback);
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

    @Override
    public InputStream withoutResume(InputStream stream) {
        if (stream instanceof CachedStream cached) {
            return cached.fallback == null ? cached : ResumeBypassingStorageObject.withoutResume(delegate, cached.fallback);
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
            if (fetch != null) {
                throw fetch.getCause() instanceof IOException io ? io : fetch;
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

    /** A failure of the request that fetched a gap; it is passed to the caller rather than read around. */
    static final class FetchException extends IOException {
        FetchException(Throwable cause) {
            super(cause.getMessage(), cause);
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
