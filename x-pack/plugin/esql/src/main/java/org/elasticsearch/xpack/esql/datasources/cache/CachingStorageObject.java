/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.ResumeBypassingStorageObject;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * Decorates a {@link StorageObject} to serve immutable, versioned async range reads from
 * {@link DiskSlabByteCache} and asynchronously write back misses.
 *
 * <p><b>Fail-open bypass:</b> skips the cache when {@code version() == null}, the scheme is
 * {@code file}, {@code fileLength <= 0}, {@code length <= 0}, or {@code length > maxEntryBytes}.
 */
public final class CachingStorageObject implements StorageObject, ResumeBypassingStorageObject {

    private static final Logger logger = LogManager.getLogger(CachingStorageObject.class);

    private final StorageObject delegate;
    private final DiskSlabByteCache cache;
    @Nullable
    private final ThreadContext threadContext;
    private final DiskCacheStatsCounters diskCacheStats;

    public CachingStorageObject(StorageObject delegate, DiskSlabByteCache cache) {
        this(delegate, cache, null);
    }

    public CachingStorageObject(StorageObject delegate, DiskSlabByteCache cache, @Nullable ThreadContext threadContext) {
        this(delegate, cache, threadContext, new DiskCacheStatsCounters());
    }

    private CachingStorageObject(
        StorageObject delegate,
        DiskSlabByteCache cache,
        @Nullable ThreadContext threadContext,
        DiskCacheStatsCounters diskCacheStats
    ) {
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        this.cache = Objects.requireNonNull(cache, "cache must not be null");
        this.threadContext = threadContext;
        this.diskCacheStats = diskCacheStats;
    }

    /** Returns a copy wrapping {@code wrapper.apply(delegate)} so inner decorators stay below this cache layer. */
    public CachingStorageObject wrappingDelegate(UnaryOperator<StorageObject> wrapper) {
        return new CachingStorageObject(wrapper.apply(delegate), cache, threadContext, diskCacheStats);
    }

    @Override
    public StorageIdentity storageIdentity() {
        return delegate.storageIdentity();
    }

    @Override
    public InputStream newStream() throws IOException {
        recordBypassStream(0L);
        return delegate.newStream();
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        recordBypassStream(length);
        return delegate.newStream(position, length);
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
    public String contentGeneration() {
        return delegate.contentGeneration();
    }

    @Override
    @Nullable
    public String version() {
        return delegate.version();
    }

    @Override
    @Nullable
    public String probedVersion() {
        return delegate.probedVersion();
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
    public void close() throws IOException {
        delegate.close();
    }

    @Override
    public void abortStream(InputStream stream) throws IOException {
        delegate.abortStream(stream);
    }

    @Override
    public InputStream withoutResume(InputStream stream) {
        return ResumeBypassingStorageObject.withoutResume(delegate, stream);
    }

    @Override
    public int readBytes(long position, ByteBuffer target) throws IOException {
        recordBypassSync(target != null ? target.remaining() : 0L);
        return delegate.readBytes(position, target);
    }

    @Override
    public void readBytesAsync(long position, ByteBuffer target, Executor executor, ActionListener<Integer> listener) {
        recordBypassSync(target != null ? target.remaining() : 0L);
        delegate.readBytesAsync(position, target, executor, listener);
    }

    @Override
    public void readBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        startReadBytesAsync(position, length, factory, executor, listener, false);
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
        DiskSlabByteCache.RangeKey key = tryBuildRangeKey(position, length);
        if (key == null) {
            return delegate.startReadBytesAsync(position, length, factory, executor, listener, barge);
        }
        if (cache.hasEntry(key)) {
            return serveFromCache(key, position, length, factory, executor, listener, barge);
        }
        cache.recordMiss();
        diskCacheStats.recordDataMiss();
        ActionListener<DirectReadBuffer> writeBackListener = new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer buf) {
                try {
                    ByteBuffer bb = buf.buffer();
                    int remaining = bb.remaining();
                    diskCacheStats.recordDataBytesFromSource(remaining);
                    cache.recordDataBytesFromSource(remaining);
                    if (remaining == key.length()) {
                        cache.offerAsync(key, bb, diskCacheStats);
                    }
                } catch (RuntimeException e) {
                    logger.debug("disk cache offerAsync failed for key [{}]", key, e);
                }
                listener.onResponse(buf);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        };
        return delegate.startReadBytesAsync(position, length, factory, executor, writeBackListener, barge);
    }

    private Releasable serveFromCache(
        DiskSlabByteCache.RangeKey key,
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicBoolean startedOrAborted = new AtomicBoolean();
        AtomicReference<Releasable> fallbackHandle = new AtomicReference<>(() -> {});
        Supplier<ThreadContext.StoredContext> storedContext = threadContext == null ? null : threadContext.newRestorableContext(false);
        StorageRetryCancellation.ContextSnapshot callerContext = StorageRetryCancellation.captureContext();
        CacheInsertionObserver callerObserver = CacheInsertionObserver.current();
        DiskSlabByteCache.ReadTask task = new DiskSlabByteCache.ReadTask() {
            @Override
            public void run() {
                if (startedOrAborted.compareAndSet(false, true) == false) {
                    return;
                }
                runUnder(storedContext, callerContext, callerObserver, () -> {
                    if (cancelled.get()) {
                        listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                        return;
                    }
                    DiskSlabByteCache.ReadLease lease = cache.tryAcquireRead(key, diskCacheStats);
                    if (lease == null) {
                        startFallback();
                        return;
                    }
                    final DirectReadBuffer drb;
                    try {
                        drb = factory.allocateWritableWindow(key.length());
                    } catch (Exception e) {
                        lease.close();
                        listener.onFailure(e);
                        return;
                    } catch (Error err) {
                        lease.close();
                        throw err;
                    }
                    boolean ok = false;
                    boolean drbClosed = false;
                    try {
                        ok = cache.readInto(lease, drb.buffer(), diskCacheStats);
                    } catch (Exception e) {
                        logger.debug("disk cache readInto threw for key [{}]; failing open", key, e);
                    } catch (Error err) {
                        try {
                            drb.close();
                            drbClosed = true;
                        } catch (Throwable closeEx) {
                            if (closeEx != err) {
                                err.addSuppressed(closeEx);
                            }
                        }
                        throw err;
                    } finally {
                        lease.close();
                    }
                    if (ok == false) {
                        if (drbClosed == false) {
                            drb.close();
                        }
                        if (cancelled.get()) {
                            listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                            return;
                        }
                        diskCacheStats.recordDataMiss();
                        startFallback();
                        return;
                    }
                    boolean handedOff = false;
                    try {
                        drb.buffer().position(0).limit(key.length());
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
            }

            @Override
            public void abort() {
                if (startedOrAborted.compareAndSet(false, true) == false) {
                    return;
                }
                runUnder(storedContext, callerContext, callerObserver, () -> {
                    if (cancelled.get()) {
                        listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                    } else {
                        listener.onFailure(new IOException("disk cache closed"));
                    }
                });
            }

            private void startFallback() {
                if (cancelled.get()) {
                    listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                    return;
                }
                try {
                    Releasable fallback = delegate.startReadBytesAsync(
                        position,
                        length,
                        factory,
                        executor,
                        bytesFromSourceListener(listener),
                        barge
                    );
                    fallbackHandle.set(fallback);
                    if (cancelled.get()) {
                        fallback.close();
                    }
                } catch (Exception e) {
                    listener.onFailure(e);
                } catch (Error err) {
                    listener.onFailure(new RuntimeException(err));
                    throw err;
                }
            }
        };
        try {
            cache.submitRead(task);
        } catch (RejectedExecutionException rejected) {
            cache.recordMiss();
            diskCacheStats.recordDataMiss();
            return delegate.startReadBytesAsync(position, length, factory, executor, bytesFromSourceListener(listener), barge);
        }
        return () -> {
            cancelled.set(true);
            fallbackHandle.get().close();
        };
    }

    private ActionListener<DirectReadBuffer> bytesFromSourceListener(ActionListener<DirectReadBuffer> listener) {
        return new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer buf) {
                try {
                    int remaining = buf.buffer().remaining();
                    diskCacheStats.recordDataBytesFromSource(remaining);
                    cache.recordDataBytesFromSource(remaining);
                } catch (RuntimeException ignored) {
                    // Best-effort telemetry must never break the response callback.
                }
                listener.onResponse(buf);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        };
    }

    private static void runUnder(
        @Nullable Supplier<ThreadContext.StoredContext> storedContext,
        StorageRetryCancellation.ContextSnapshot callerContext,
        @Nullable CacheInsertionObserver callerObserver,
        Runnable action
    ) {
        if (storedContext == null) {
            try (Releasable ignoredObserver = CacheInsertionObserver.activate(callerObserver)) {
                callerContext.run(action);
            }
            return;
        }
        try (
            ThreadContext.StoredContext ignored = storedContext.get();
            Releasable ignoredObserver = CacheInsertionObserver.activate(callerObserver)
        ) {
            callerContext.run(action);
        }
    }

    private void recordBypassStream(long bytes) {
        diskCacheStats.recordDataBypassStream();
        cache.recordDataBypass(ExternalSourceMetrics.CACHE_BYPASS_STREAM, bytes);
    }

    private void recordBypassSync(long bytes) {
        diskCacheStats.recordDataBypassSync();
        cache.recordDataBypass(ExternalSourceMetrics.CACHE_BYPASS_SYNC, bytes);
    }

    private void recordBypassOversized(long length) {
        diskCacheStats.recordDataBypassOversized(length);
        cache.recordDataBypass(ExternalSourceMetrics.CACHE_BYPASS_OVERSIZED, length);
    }

    private void recordBypassOther(long bytes) {
        diskCacheStats.recordDataBypassOther();
        cache.recordDataBypass(ExternalSourceMetrics.CACHE_BYPASS_OTHER, bytes);
    }

    @Nullable
    private DiskSlabByteCache.RangeKey tryBuildRangeKey(long position, long length) {
        if (position < 0 || length <= 0) {
            recordBypassOther(0L);
            return null;
        }
        if (length > cache.maxEntryBytes()) {
            recordBypassOversized(length);
            return null;
        }
        StoragePath path = delegate.path();
        if (path == null || "file".equalsIgnoreCase(path.scheme())) {
            recordBypassOther(length);
            return null;
        }
        String version = delegate.version();
        if (version == null) {
            recordBypassOther(length);
            return null;
        }
        StorageIdentity identity = delegate.storageIdentity();
        if (identity == null) {
            recordBypassOther(length);
            return null;
        }
        if (delegate.knownLength() <= 0) {
            recordBypassOther(length);
            return null;
        }
        final long fileLength;
        try {
            fileLength = delegate.lengthForFooterCacheKey();
        } catch (IOException e) {
            recordBypassOther(length);
            return null;
        }
        if (fileLength <= 0) {
            recordBypassOther(length);
            return null;
        }
        final long absOffset;
        try {
            absOffset = delegate.offsetForFooterCache(position);
        } catch (ArithmeticException e) {
            recordBypassOther(length);
            return null;
        }
        if (absOffset < 0) {
            recordBypassOther(length);
            return null;
        }
        return new DiskSlabByteCache.RangeKey(identity, path.toString(), version, fileLength, absOffset, (int) length);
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
    public DiskCacheStats diskCacheStats() {
        DiskCacheStats own = diskCacheStats.snapshot();
        DiskCacheStats inner = delegate.diskCacheStats();
        return inner.isZero() ? own : own.add(inner);
    }

    @Override
    public boolean attachDiskCacheStats(DiskCacheStatsCounters target) {
        diskCacheStats.attachSink(target);
        delegate.attachDiskCacheStats(target);
        return true;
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
