/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Storage-level decorator that enforces pre-dispatch {@link FileSplitProvider.WarmingGate} admission on
 * every individual storage read attempt (sync, async, and stream open/resume) before dispatch.
 * <p>
 * Placed below {@link RetryableStorageObject} (via {@link RetryableStorageObject#wrappingDelegate}) so
 * retries and multi-GET footer reads each pass pre-dispatch request/byte admission independently, while
 * {@code PermitMissException} from {@link ConcurrencyLimitedStorageObject} reconciles 0 storage requests.
 */
final class BudgetedStorageObject implements StorageObject, ResumeBypassingStorageObject {

    private static final ExternalPlanningIo NOOP_PLANNING_IO = new ExternalPlanningIo();

    private final StorageObject delegate;
    private final FileSplitProvider.WarmingGate gate;
    private volatile boolean probed;

    BudgetedStorageObject(StorageObject delegate, FileSplitProvider.WarmingGate gate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate cannot be null");
        this.gate = Objects.requireNonNull(gate, "gate cannot be null");
        // BudgetedStorageObject accounts all read/stream bytes & requests into WarmingGate directly;
        // detach StorageObjectMetricsCounters' planningIo binding so reads are never double-counted
        // into the Phase-1 ExternalPlanningIo holder.
        this.delegate.attachMetrics(ExternalSourceMetrics.NOOP, this.delegate.path().scheme());
    }

    @Override
    public StorageIdentity storageIdentity() {
        return delegate.storageIdentity();
    }

    @Override
    public InputStream newStream() throws IOException {
        long known = delegate.knownLength();
        long requestedBytes = known > 0L ? known : 1L;
        FileSplitProvider.WarmingGate.IoReservation reservation = gate.tryReserveIo(requestedBytes);
        if (reservation == null) {
            throw new TaskCancelledException("Warming budget exhausted");
        }
        try (
            StorageRequestGate.AttemptScope ignoredScope = StorageRequestGate.activate(gate, reservation, false);
            Releasable ignored = ExternalPlanningIo.activate(NOOP_PLANNING_IO)
        ) {
            return new BudgetedInputStream(delegate.newStream(), gate, reservation);
        } catch (Throwable t) {
            if (RetryPolicy.isThrottlingError(t)) {
                gate.onThrottled();
            }
            long reqs = t instanceof ConcurrencyLimiter.PermitMissException ? 0L : 1L;
            reservation.reconcile(0L, reqs);
            throw t;
        }
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        long requestedBytes;
        if (length >= 0L) {
            requestedBytes = Math.max(1L, length);
        } else {
            long known = delegate.knownLength();
            requestedBytes = known > position ? known - position : 1L;
        }
        FileSplitProvider.WarmingGate.IoReservation reservation = gate.tryReserveIo(requestedBytes);
        if (reservation == null) {
            throw new TaskCancelledException("Warming budget exhausted");
        }
        try (
            StorageRequestGate.AttemptScope ignoredScope = StorageRequestGate.activate(gate, reservation, false);
            Releasable ignored = ExternalPlanningIo.activate(NOOP_PLANNING_IO)
        ) {
            return new BudgetedInputStream(delegate.newStream(position, length), gate, reservation);
        } catch (Throwable t) {
            if (RetryPolicy.isThrottlingError(t)) {
                gate.onThrottled();
            }
            long reqs = t instanceof ConcurrencyLimiter.PermitMissException ? 0L : 1L;
            reservation.reconcile(0L, reqs);
            throw t;
        }
    }

    @Override
    public int readBytes(long position, ByteBuffer target) throws IOException {
        long requestedBytes = Math.max(1L, target.remaining());
        FileSplitProvider.WarmingGate.IoReservation reservation = gate.tryReserveIo(requestedBytes);
        if (reservation == null) {
            throw new TaskCancelledException("Warming budget exhausted");
        }
        int startPos = target.position();
        long actualBytes = 0L;
        try (
            StorageRequestGate.AttemptScope ignoredScope = StorageRequestGate.activate(gate, reservation, false);
            Releasable ignored = ExternalPlanningIo.activate(NOOP_PLANNING_IO)
        ) {
            int n = delegate.readBytes(position, target);
            actualBytes = Math.max(0L, n);
            return n;
        } catch (Throwable t) {
            if (RetryPolicy.isThrottlingError(t)) {
                gate.onThrottled();
            }
            throw t;
        } finally {
            actualBytes = Math.max(actualBytes, Math.max(0L, target.position() - startPos));
            reservation.reconcile(actualBytes, 1L);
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
        long requestedBytes = Math.max(1L, length);
        FileSplitProvider.WarmingGate.IoReservation reservation = gate.tryReserveIo(requestedBytes);
        if (reservation == null) {
            listener.onFailure(new TaskCancelledException("Warming budget exhausted"));
            return () -> {};
        }
        StorageRequestGate.AsyncGate asyncGate = new StorageRequestGate.AsyncGate(gate, reservation, requestedBytes);
        ExternalPlanningIo callerIo = ExternalPlanningIo.current();
        Executor isolatedExecutor = isolatedPlanningExecutor(executor, null);
        AtomicBoolean delivered = new AtomicBoolean();
        ActionListener<DirectReadBuffer> wrappedListener = new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer buf) {
                long actualBytes = buf == null || buf.buffer() == null ? 0L : buf.buffer().remaining();
                asyncGate.reconcileFallback(actualBytes, 1L);
                delivered.set(true);
                try (
                    Releasable ignored = ExternalPlanningIo.activate(callerIo);
                    Releasable ignoredGate = BudgetedStorageProvider.activateGate(gate)
                ) {
                    listener.onResponse(buf);
                }
            }

            @Override
            public void onFailure(Exception e) {
                long reqs = e instanceof ConcurrencyLimiter.PermitMissException ? 0L : 1L;
                if (RetryPolicy.isThrottlingError(e)) {
                    gate.onThrottled();
                }
                asyncGate.reconcileFallback(0L, reqs);
                delivered.set(true);
                try (
                    Releasable ignored = ExternalPlanningIo.activate(callerIo);
                    Releasable ignoredGate = BudgetedStorageProvider.activateGate(gate)
                ) {
                    listener.onFailure(e);
                }
            }
        };
        try (
            Releasable ignoredAsync = StorageRequestGate.activateAsync(asyncGate);
            Releasable ignored = ExternalPlanningIo.activate(NOOP_PLANNING_IO)
        ) {
            return delegate.startReadBytesAsync(position, length, factory, isolatedExecutor, wrappedListener, barge);
        } catch (Throwable t) {
            if (delivered.compareAndSet(false, true) == false) {
                throw t;
            }
            if (RetryPolicy.isThrottlingError(t)) {
                gate.onThrottled();
            }
            long reqs = t instanceof ConcurrencyLimiter.PermitMissException ? 0L : 1L;
            asyncGate.reconcileFallback(0L, reqs);
            if (t instanceof Error err) {
                throw err;
            }
            listener.onFailure(t instanceof Exception e ? e : new RuntimeException(t));
            return () -> {};
        }
    }

    @Override
    public void readBytesAsync(long position, ByteBuffer target, Executor executor, ActionListener<Integer> listener) {
        long requestedBytes = Math.max(1L, target.remaining());
        FileSplitProvider.WarmingGate.IoReservation reservation = gate.tryReserveIo(requestedBytes);
        if (reservation == null) {
            listener.onFailure(new TaskCancelledException("Warming budget exhausted"));
            return;
        }
        int startPos = target.position();
        StorageRequestGate.AsyncGate asyncGate = new StorageRequestGate.AsyncGate(gate, reservation, requestedBytes);
        ExternalPlanningIo callerIo = ExternalPlanningIo.current();
        Executor isolatedExecutor = isolatedPlanningExecutor(executor, asyncGate);
        AtomicBoolean delivered = new AtomicBoolean();
        ActionListener<Integer> wrappedListener = new ActionListener<>() {
            @Override
            public void onResponse(Integer read) {
                long actualBytes = read == null ? 0L : Math.max(0L, read);
                asyncGate.reconcileFallback(actualBytes, 1L);
                delivered.set(true);
                try (
                    Releasable ignored = ExternalPlanningIo.activate(callerIo);
                    Releasable ignoredGate = BudgetedStorageProvider.activateGate(gate)
                ) {
                    listener.onResponse(read);
                }
            }

            @Override
            public void onFailure(Exception e) {
                if (RetryPolicy.isThrottlingError(e)) {
                    gate.onThrottled();
                }
                long reqs = e instanceof ConcurrencyLimiter.PermitMissException ? 0L : 1L;
                long partialBytes = Math.max(0L, target.position() - startPos);
                asyncGate.reconcileFallback(partialBytes, reqs);
                delivered.set(true);
                try (
                    Releasable ignored = ExternalPlanningIo.activate(callerIo);
                    Releasable ignoredGate = BudgetedStorageProvider.activateGate(gate)
                ) {
                    listener.onFailure(e);
                }
            }
        };
        try (
            Releasable ignoredAsync = StorageRequestGate.activateAsync(asyncGate);
            Releasable ignored = ExternalPlanningIo.activate(NOOP_PLANNING_IO)
        ) {
            delegate.readBytesAsync(position, target, isolatedExecutor, wrappedListener);
        } catch (Throwable t) {
            if (delivered.compareAndSet(false, true) == false) {
                throw t;
            }
            if (RetryPolicy.isThrottlingError(t)) {
                gate.onThrottled();
            }
            long reqs = t instanceof ConcurrencyLimiter.PermitMissException ? 0L : 1L;
            long partialBytes = Math.max(0L, target.position() - startPos);
            asyncGate.reconcileFallback(partialBytes, reqs);
            if (t instanceof Error err) {
                throw err;
            }
            listener.onFailure(t instanceof Exception e ? e : new RuntimeException(t));
        }
    }

    private static Executor isolatedPlanningExecutor(Executor executor, StorageRequestGate.AsyncGate syncGate) {
        return ExternalIoExecutors.preserving(executor, command -> {
            try (
                Releasable ignored = ExternalPlanningIo.activate(NOOP_PLANNING_IO);
                Releasable ignoredScope = syncGate == null ? () -> {} : syncGate.enterSyncScope(false)
            ) {
                command.run();
            }
        });
    }

    @Override
    public long length() throws IOException {
        return runMetadataProbe(delegate::length, false);
    }

    @Override
    public long lengthForFooterCacheKey() throws IOException {
        return runMetadataProbe(delegate::lengthForFooterCacheKey, false);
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
    public long offsetForFooterCache(long position) {
        return delegate.offsetForFooterCache(position);
    }

    @Override
    public Instant lastModified() throws IOException {
        return runMetadataProbe(delegate::lastModified, false);
    }

    @Override
    public boolean exists() throws IOException {
        boolean exists = runMetadataProbe(delegate::exists, true);
        probed = true;
        return exists;
    }

    private <T> T runMetadataProbe(RetryPolicy.IOSupplier<T> op, boolean forceReserve) throws IOException {
        boolean reserve = forceReserve || (probed == false && delegate.knownLength() < 0L);
        // Reserve 1 request for the initial probe; any internal physical fallback requests (such as S3
        // GET -> HEAD -> GET) reserve and reconcile 1 request each via StorageRequestGate.
        FileSplitProvider.WarmingGate.IoReservation reservation = reserve ? gate.tryReserveIo(1, 1L) : null;
        if (reserve && reservation == null) {
            throw new TaskCancelledException("Warming budget exhausted");
        }
        ExternalPlanningIo attemptIo = new ExternalPlanningIo();
        StorageRequestGate.AttemptScope scope = StorageRequestGate.activate(gate, reservation, true);
        try (scope; Releasable ignored = ExternalPlanningIo.activate(attemptIo)) {
            return op.get();
        } catch (Throwable t) {
            if (RetryPolicy.isThrottlingError(t)) {
                gate.onThrottled();
            }
            throw t;
        } finally {
            long[] io = attemptIo.snapshotAndReset();
            if (scope.consumedInitialReservation()) {
                if (io[0] > 0L) {
                    gate.recordUnreservedIo(io[0], 0L);
                }
            } else if (reservation != null) {
                reservation.reconcile(io[0], Math.max(1L, io[1]));
            } else if (io[0] > 0L || io[1] > 0L) {
                gate.recordUnreservedIo(io[0], io[1]);
            }
        }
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
        if (stream instanceof BudgetedInputStream budgeted) {
            try {
                delegate.abortStream(budgeted.inner());
            } finally {
                budgeted.reconcileOnce();
            }
        } else {
            delegate.abortStream(stream);
        }
    }

    @Override
    public InputStream withoutResume(InputStream stream) {
        return ResumeBypassingStorageObject.withoutResumeThrough(delegate, stream, BudgetedInputStream.class, BudgetedInputStream::inner);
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

    @Override
    public void bindRowGroup(RowGroupIo io) {
        delegate.bindRowGroup(io);
    }

    @Override
    public long admissionWaitTimeoutMs() {
        return delegate.admissionWaitTimeoutMs();
    }

    private static final class BudgetedInputStream extends FilterInputStream {
        private final FileSplitProvider.WarmingGate gate;
        private final FileSplitProvider.WarmingGate.IoReservation reservation;
        private final AtomicLong bytesRead = new AtomicLong();
        private final AtomicBoolean settled = new AtomicBoolean();

        BudgetedInputStream(InputStream in, FileSplitProvider.WarmingGate gate, FileSplitProvider.WarmingGate.IoReservation reservation) {
            super(in);
            this.gate = gate;
            this.reservation = reservation;
        }

        InputStream inner() {
            return in;
        }

        void reconcileOnce() {
            if (settled.compareAndSet(false, true)) {
                reservation.reconcile(bytesRead.get(), 1L);
            }
        }

        @Override
        public int read() throws IOException {
            try {
                int b = in.read();
                if (b >= 0) {
                    bytesRead.incrementAndGet();
                }
                return b;
            } catch (Throwable t) {
                if (RetryPolicy.isThrottlingError(t)) {
                    gate.onThrottled();
                }
                throw t;
            }
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            try {
                int n = in.read(b, off, len);
                if (n > 0) {
                    bytesRead.addAndGet(n);
                }
                return n;
            } catch (Throwable t) {
                if (RetryPolicy.isThrottlingError(t)) {
                    gate.onThrottled();
                }
                throw t;
            }
        }

        @Override
        public long skip(long n) throws IOException {
            long skipped = in.skip(n);
            if (skipped > 0) {
                bytesRead.addAndGet(skipped);
            }
            return skipped;
        }

        @Override
        public void close() throws IOException {
            try {
                super.close();
            } finally {
                reconcileOnce();
            }
        }
    }
}
