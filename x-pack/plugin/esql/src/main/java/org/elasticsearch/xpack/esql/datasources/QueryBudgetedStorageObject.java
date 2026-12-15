/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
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
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Decorates a {@link StorageObject} with per-query concurrency budget enforcement. Each I/O
 * operation acquires a permit from the query's {@link QueryConcurrencyBudget} before delegating
 * and releases it when the operation completes. For stream-returning methods, the permit is
 * held until the stream is closed.
 * <p>
 * This wrapper is applied on top of the global {@link ConcurrencyLimitedStorageObject} to provide
 * two-level concurrency control: per-query fairness (this layer) + global hard cap (inner layer).
 */
class QueryBudgetedStorageObject implements StorageObject, ResumeBypassingStorageObject {

    private static final Logger logger = LogManager.getLogger(QueryBudgetedStorageObject.class);

    private final StorageObject delegate;
    private final QueryConcurrencyBudget budget;

    QueryBudgetedStorageObject(StorageObject delegate, QueryConcurrencyBudget budget) {
        this.delegate = delegate;
        this.budget = budget;
    }

    @Override
    public InputStream newStream() throws IOException {
        PermitToken token = acquirePermit();
        try {
            InputStream stream = delegate.newStream();
            return new PermitReleasingInputStream(stream, budget, token);
        } catch (Exception e) {
            releasePermit(token);
            throw e;
        }
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        PermitToken token = acquirePermit();
        try {
            InputStream stream = delegate.newStream(position, length);
            return new PermitReleasingInputStream(stream, budget, token);
        } catch (Exception e) {
            releasePermit(token);
            throw e;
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
    public void bindRowGroup(RowGroupIo io) {
        budget.bind(io);
    }

    @Override
    public long admissionWaitTimeoutMs() {
        return budget.acquireTimeoutMs();
    }

    @Override
    public int readBytes(long position, ByteBuffer target) throws IOException {
        PermitToken token = acquirePermit();
        try {
            return delegate.readBytes(position, target);
        } finally {
            releasePermit(token);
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

    @Override
    public Releasable startReadBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        if (barge) {
            return startReadBytesAsyncBarge(position, length, factory, executor, listener);
        }
        StorageIoAffinity.Scope scope = StorageIoAffinity.current();
        RowGroupIo lease = scope == null ? null : scope.lease();
        boolean countGets = scope != null && scope.countGets;
        BooleanSupplier cancel = StorageRetryCancellation.current() == null ? () -> false : StorageRetryCancellation.current();
        AtomicBoolean cancelled = new AtomicBoolean();
        QueryPermitGuard guard = new QueryPermitGuard(() -> budget.releaseAsync(lease, countGets));
        AtomicReference<Releasable> getHandle = new AtomicReference<>();
        SubscribableListener<Void> ticket = budget.acquireAsync(lease, countGets, () -> cancelled.get() || cancel.getAsBoolean(), executor);
        ticket.addListener(new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {
                if (cancelled.get()) {
                    guard.fail(listener, new TaskCancelledException("Cancelled while waiting for query concurrency budget permit"));
                    return;
                }
                try {
                    StorageRetryCancellation.runWithCancellation(cancel, () -> {
                        if (scope != null) {
                            try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, countGets)) {
                                startDelegate(position, length, factory, executor, listener, guard, getHandle, cancelled);
                            }
                        } else {
                            startDelegate(position, length, factory, executor, listener, guard, getHandle, cancelled);
                        }
                    });
                } catch (Exception e) {
                    guard.finishSubscriberStartFailure(listener, e);
                }
            }

            @Override
            public void onFailure(Exception e) {
                guard.failWithoutPermit(listener, e);
            }
        });
        return () -> {
            cancelled.set(true);
            budget.wakeAsyncWaiters();
            Releasable handle = getHandle.get();
            if (handle != null) {
                handle.close();
            }
        };
    }

    private Releasable startReadBytesAsyncBarge(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        final PermitToken token;
        try {
            token = acquirePermit();
        } catch (Exception e) {
            listener.onFailure(e);
            return () -> {};
        }
        QueryPermitGuard guard = new QueryPermitGuard(() -> releasePermit(token));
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
            }, true);
        } catch (Exception e) {
            guard.finishSyncStartFailure(listener, e);
            return () -> {};
        }
    }

    @Override
    public void readBytesAsync(long position, ByteBuffer target, Executor executor, ActionListener<Integer> listener) {
        final PermitToken token;
        try {
            token = acquirePermit();
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        QueryPermitGuard guard = new QueryPermitGuard(() -> releasePermit(token));
        try {
            // Raw ActionListener (see overload above) so a throw from listener.onResponse does
            // not get auto-routed and double-release the budget / double-fire the listener.
            delegate.readBytesAsync(position, target, executor, new ActionListener<>() {
                @Override
                public void onResponse(Integer result) {
                    guard.complete(listener, result);
                }

                @Override
                public void onFailure(Exception e) {
                    guard.fail(listener, e);
                }
            });
        } catch (Exception e) {
            guard.finishSyncStartFailure(listener, e);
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
    public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
        delegate.attachMetrics(metrics, scheme);
    }

    /**
     * Reads {@link StorageIoAffinity#current()} on the calling thread. SDK completion callbacks
     * must use the returned token instead of the ThreadLocal.
     */
    private PermitToken acquirePermit() {
        StorageIoAffinity.Scope scope = StorageIoAffinity.current();
        RowGroupIo lease = scope == null ? null : scope.lease();
        boolean countGets = scope != null && scope.countGets;
        try {
            budget.acquire(lease, countGets);
        } catch (TimeoutException e) {
            throw new EsRejectedExecutionException("Failed to acquire query concurrency budget permit: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EsRejectedExecutionException("Interrupted while waiting for query concurrency budget permit: " + e);
        }
        return new PermitToken(lease, countGets);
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
        QueryPermitGuard guard,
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
            }, false);
            getHandle.set(handle);
            if (cancelled.get()) {
                handle.close();
            }
        } catch (Exception e) {
            guard.finishSubscriberStartFailure(listener, e);
        }
    }

    private void releasePermit(PermitToken token) {
        budget.release(token.lease, token.countGets);
    }

    /**
     * Enforces once-only permit release and once-only terminal listener delivery per async read,
     * releasing the permit first so callback throws or inline retries cannot leak or double-release,
     * and closing any late {@link Releasable} arriving after a terminal signal.
     */
    static final class QueryPermitGuard {
        private final Runnable releaser;
        private final AtomicBoolean permitReleased = new AtomicBoolean();
        private final AtomicBoolean terminal = new AtomicBoolean();

        QueryPermitGuard(Runnable releaser) {
            this.releaser = releaser;
        }

        void releaseOnce() {
            if (permitReleased.compareAndSet(false, true)) {
                releaser.run();
            }
        }

        <T> void complete(ActionListener<T> listener, T result) {
            releaseOnce();
            if (terminal.compareAndSet(false, true) == false) {
                if (result instanceof Releasable releasable) {
                    try {
                        releasable.close();
                    } catch (Exception e) {
                        logger.warn("failed to close late async read buffer after terminal completion", e);
                    }
                }
                return;
            }
            // Do not catch/close result here: the leaf owns closing on a failed handoff.
            listener.onResponse(result);
        }

        void fail(ActionListener<?> listener, Exception e) {
            releaseOnce();
            if (terminal.compareAndSet(false, true)) {
                listener.onFailure(e);
                return;
            }
            logger.warn("async read failed after terminal completion", e);
        }

        void failWithoutPermit(ActionListener<?> listener, Exception e) {
            if (terminal.compareAndSet(false, true)) {
                listener.onFailure(e);
            }
        }

        void finishSyncStartFailure(ActionListener<?> listener, Exception e) {
            releaseOnce();
            if (terminal.compareAndSet(false, true)) {
                listener.onFailure(e);
                return;
            }
            throw ExceptionsHelper.convertToRuntime(e);
        }

        void finishSubscriberStartFailure(ActionListener<?> listener, Exception e) {
            releaseOnce();
            if (terminal.compareAndSet(false, true)) {
                listener.onFailure(e);
                return;
            }
            logger.warn("async read callback threw after terminal completion", e);
        }
    }

    private record PermitToken(RowGroupIo lease, boolean countGets) {}

    private static class PermitReleasingInputStream extends FilterInputStream {
        private final QueryConcurrencyBudget budget;
        private final PermitToken token;
        private final AtomicBoolean released = new AtomicBoolean();

        PermitReleasingInputStream(InputStream in, QueryConcurrencyBudget budget, PermitToken token) {
            super(in);
            this.budget = budget;
            this.token = token;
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
                    budget.release(token.lease, token.countGets);
                }
            }
        }
    }
}
