/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIoAffinity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Decorates a {@link StorageObject} with concurrency limiting. Each I/O operation
 * acquires a permit before executing and releases it when the operation completes.
 * For stream-returning methods, the permit is released when the stream is closed.
 */
class ConcurrencyLimitedStorageObject implements StorageObject, ResumeBypassingStorageObject {

    private final StorageObject delegate;
    private final ConcurrencyLimiter limiter;

    ConcurrencyLimitedStorageObject(StorageObject delegate, ConcurrencyLimiter limiter) {
        this.delegate = delegate;
        this.limiter = limiter;
    }

    @Override
    public InputStream newStream() throws IOException {
        acquireForStream();
        try {
            InputStream stream = delegate.newStream();
            return new PermitReleasingInputStream(stream, limiter);
        } catch (Exception e) {
            limiter.release();
            throw e;
        }
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        acquireForStream();
        try {
            InputStream stream = delegate.newStream(position, length);
            return new PermitReleasingInputStream(stream, limiter);
        } catch (Exception e) {
            limiter.release();
            throw e;
        }
    }

    /**
     * First GET parks on {@link ConcurrencyLimiter#acquireChecked()}. A text resume
     * ({@link StoragePermitBarge}) barges ({@link ConcurrencyLimiter#tryAcquire()}) so the
     * segmentator never joins the fair semaphore queue. A miss is
     * {@link ConcurrencyLimiter.PermitMissException}; {@link RetryableStorageObject} polls
     * on the reader rather than {@code acquireAsync().join()}, which would deadlock
     * {@code esql_external_io}.
     */
    private void acquireForStream() {
        if (StoragePermitBarge.active() && StorageRetryCancellation.isSpeculativeRead() == false) {
            limiter.acquireBargeChecked();
        } else {
            limiter.acquireChecked();
        }
    }

    // Metadata ops (length/lastModified/exists) are deliberately exempt from permit acquisition.
    // The permit is pure throughput control with no correctness role; these are cheap, short-lived
    // HEAD/stat calls whose fan-out is already bounded by the caller thread pool and
    // ExternalSourceResolver.MAX_PARALLEL_METADATA_READS. Parking them behind long-lived stream
    // permits (streams hold their permit for their whole minutes-long lifetime) starved SEARCH
    // threads — see #1151. Byte-transfer ops (newStream/readBytes) stay permit-governed.
    @Override
    public long length() throws IOException {
        return delegate.length();
    }

    @Override
    public long lengthForFooterCacheKey() throws IOException {
        return delegate.lengthForFooterCacheKey();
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
    public void close() throws IOException {
        delegate.close();
    }

    @Override
    public InputStream withoutResume(InputStream stream) {
        return ResumeBypassingStorageObject.withoutResumeThrough(
            delegate,
            stream,
            PermitReleasingInputStream.class,
            PermitReleasingInputStream::inner
        );
    }

    @Override
    public long admissionWaitTimeoutMs() {
        return limiter.acquireTimeoutMs();
    }

    @Override
    public int readBytes(long position, ByteBuffer target) throws IOException {
        limiter.acquireChecked();
        try {
            return delegate.readBytes(position, target);
        } finally {
            limiter.release();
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
        return startReadBytesAsync(position, length, factory, executor, listener, false);
    }

    /**
     * {@code barge}: untimed {@link ConcurrencyLimiter#tryAcquire()} so a retry continuation never
     * parks. A miss is {@link ConcurrencyLimiter.PermitMissException}; the retry layer waits on
     * {@link #admissionWaitTimeoutMs()} without burning a storage attempt. Permit is not held
     * across attempts; the next hop acquires again. First-attempt async uses a permit ticket.
     */
    @Override
    public Releasable startReadBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        if (barge && StorageRetryCancellation.isSpeculativeRead() == false) {
            return startReadBytesAsyncBarge(position, length, factory, executor, listener);
        }
        StorageIoAffinity.Scope scope = StorageIoAffinity.current();
        RowGroupIo lease = scope == null ? null : scope.lease();
        boolean countGets = scope != null && scope.countGets;
        BooleanSupplier cancel = StorageRetryCancellation.current() == null ? () -> false : StorageRetryCancellation.current();
        StorageRequestGate.AsyncGate asyncGate = StorageRequestGate.currentAsyncGate();
        AtomicBoolean cancelled = new AtomicBoolean();
        PermitGuard guard = new PermitGuard(limiter::release);
        AtomicReference<Releasable> getHandle = new AtomicReference<>();
        Releasable cancelHandle = () -> {
            cancelled.set(true);
            if (limiter.isAsyncLockHeldByCurrentThread() == false) {
                limiter.wakeAsyncWaiters();
            }
            Releasable handle = getHandle.get();
            if (handle != null) {
                handle.close();
            }
        };
        Releasable hookReg = StorageRetryCancellation.registerCancel(cancelHandle);
        ActionListener<DirectReadBuffer> unhookedListener = PermitGuard.runAfter(listener, hookReg::close);
        SubscribableListener<Void> ticket = limiter.acquireAsync(() -> cancelled.get() || cancel.getAsBoolean(), executor);
        ticket.addListener(new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {
                if (cancelled.get()) {
                    guard.fail(unhookedListener, new TaskCancelledException("Cancelled while waiting for a concurrency permit"));
                    return;
                }
                try {
                    try (Releasable ignoredAsync = StorageRequestGate.activateAsync(asyncGate)) {
                        StorageRetryCancellation.runWithCancellation(cancel, () -> {
                            if (scope != null) {
                                try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, countGets)) {
                                    startDelegate(position, length, factory, executor, unhookedListener, guard, getHandle, cancelled);
                                }
                            } else {
                                startDelegate(position, length, factory, executor, unhookedListener, guard, getHandle, cancelled);
                            }
                        });
                    }
                } catch (Throwable t) {
                    if (guard.isTerminal() == false) {
                        guard.finishSubscriberStartFailure(
                            unhookedListener,
                            t instanceof Exception e ? e : new ElasticsearchException("async read failed", t)
                        );
                    } else {
                        guard.releaseOnce();
                    }
                    if (t instanceof Error err) {
                        throw err;
                    }
                }
            }

            @Override
            public void onFailure(Exception e) {
                guard.failWithoutPermit(unhookedListener, e);
            }
        });
        return () -> {
            hookReg.close();
            cancelHandle.close();
        };
    }

    private Releasable startReadBytesAsyncBarge(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        try {
            limiter.acquireBargeChecked();
        } catch (Exception e) {
            listener.onFailure(e);
            return () -> {};
        }
        PermitGuard guard = new PermitGuard(limiter::release);
        try {
            return delegate.startReadBytesAsync(position, length, factory, executor, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer result) {
                    guard.complete(listener, result);
                }

                @Override
                public void onFailure(Exception e) {
                    guard.fail(listener, e);
                }
            });
        } catch (Throwable t) {
            guard.finishSyncStartFailure(listener, t instanceof Exception e ? e : new ElasticsearchException("async read failed", t));
            if (t instanceof Error err) {
                throw err;
            }
            return () -> {};
        }
    }

    /**
     * Starts the delegated GET on the grant releaser (SDK completion thread or
     * {@code esql_worker}). Native-async storage (S3, HTTP, Azure with
     * {@code blobAsyncClient}) queues SDK I/O and returns without blocking.
     * Executor-wrapped storage (GCS; Azure/S3 without an async client;
     * {@link StorageObject} default) submits a blocking read on {@code executor}.
     * Prefetch passes {@code Runnable::run}, so those reads run on this thread;
     * forking them onto {@code esql_external_io} would queue a grant with no GET in flight. That
     * occupancy is a later fix.
     */
    private void startDelegate(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        PermitGuard guard,
        AtomicReference<Releasable> getHandle,
        AtomicBoolean cancelled
    ) {
        try {
            Releasable handle = delegate.startReadBytesAsync(position, length, factory, executor, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer result) {
                    guard.complete(listener, result);
                }

                @Override
                public void onFailure(Exception e) {
                    guard.fail(listener, e);
                }
            });
            getHandle.set(handle);
            if (cancelled.get()) {
                handle.close();
            }
        } catch (Throwable t) {
            guard.finishSubscriberStartFailure(listener, t instanceof Exception e ? e : new ElasticsearchException("async read failed", t));
            if (t instanceof Error err) {
                throw err;
            }
        }
    }

    @Override
    public void readBytesAsync(long position, ByteBuffer target, Executor executor, ActionListener<Integer> listener) {
        try {
            limiter.acquireChecked();
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        try {
            // Raw ActionListener (see overload above) so a throw from listener.onResponse does
            // not get auto-routed and double-release the permit / double-fire the listener.
            delegate.readBytesAsync(position, target, executor, new ActionListener<>() {
                @Override
                public void onResponse(Integer result) {
                    limiter.release();
                    try {
                        listener.onResponse(result);
                    } catch (Exception e) {
                        throw ExceptionsHelper.convertToRuntime(e);
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    limiter.release();
                    listener.onFailure(e);
                }
            });
        } catch (Exception e) {
            limiter.release();
            listener.onFailure(e);
        }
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
        return delegate.diskCacheStats();
    }

    @Override
    public boolean attachDiskCacheStats(DiskCacheStatsCounters target) {
        return delegate.attachDiskCacheStats(target);
    }

    @Override
    public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
        delegate.attachMetrics(metrics, scheme);
    }

    /**
     * InputStream wrapper that releases the concurrency permit when closed.
     */
    private static class PermitReleasingInputStream extends FilterInputStream {
        private final ConcurrencyLimiter limiter;
        private final AtomicBoolean released = new AtomicBoolean();

        PermitReleasingInputStream(InputStream in, ConcurrencyLimiter limiter) {
            super(in);
            this.limiter = limiter;
        }

        InputStream inner() {
            return in;
        }

        @Override
        public void close() throws IOException {
            try {
                super.close();
            } finally {
                if (released.getAndSet(true) == false) {
                    limiter.release();
                }
            }
        }
    }
}
