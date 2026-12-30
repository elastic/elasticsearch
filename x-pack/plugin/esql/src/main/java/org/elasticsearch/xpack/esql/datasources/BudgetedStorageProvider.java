/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.cache.CachingStorageObject;
import org.elasticsearch.xpack.esql.datasources.cache.CachingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.cache.StorageProviderCache;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.time.Instant;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * Decorates a {@link StorageProvider} so Phase-1 listing/probe attempts ({@code listObjects},
 * {@code listObjectsPage}, {@code listChildren}, {@code exists}, {@code objectMetadata}) and object
 * reads/opens pass pre-dispatch {@link FileSplitProvider.WarmingGate} budget admission while
 * enforcing {@code stopOnThrottle} through {@link RetryableStorageProvider} / {@link RetryableStorageObject}.
 */
public final class BudgetedStorageProvider extends DelegatingStorageProvider {

    private static final ThreadLocal<FileSplitProvider.WarmingGate> CURRENT_GATE = new ThreadLocal<>();

    private final StorageProvider delegate;
    private final FileSplitProvider.WarmingGate gate;

    private BudgetedStorageProvider(StorageProvider delegate, FileSplitProvider.WarmingGate gate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate cannot be null");
        this.gate = Objects.requireNonNull(gate, "gate cannot be null");
    }

    static Releasable activateGate(@Nullable FileSplitProvider.WarmingGate gate) {
        FileSplitProvider.WarmingGate previous = CURRENT_GATE.get();
        if (gate == null) {
            CURRENT_GATE.remove();
        } else {
            CURRENT_GATE.set(gate);
        }
        return () -> {
            if (previous == null) {
                CURRENT_GATE.remove();
            } else {
                CURRENT_GATE.set(previous);
            }
        };
    }

    @Nullable
    static FileSplitProvider.WarmingGate currentGate() {
        return CURRENT_GATE.get();
    }

    public static <T> ActionListener<T> inheritGate(ActionListener<T> listener) {
        FileSplitProvider.WarmingGate callerGate = CURRENT_GATE.get();
        return new ActionListener<>() {
            @Override
            public void onResponse(T response) {
                try (Releasable ignored = activateGate(callerGate)) {
                    listener.onResponse(response);
                }
            }

            @Override
            public void onFailure(Exception e) {
                try (Releasable ignored = activateGate(callerGate)) {
                    listener.onFailure(e);
                }
            }
        };
    }

    /** Wraps {@code provider} with pre-dispatch warming budget enforcement when {@code gate} is non-null. */
    public static StorageProvider wrap(StorageProvider provider, @Nullable FileSplitProvider.WarmingGate gate) {
        if (provider == null || gate == null) {
            return provider;
        }
        return StorageProviderCache.wrapLeased(provider, inner -> wrapDirect(inner, gate));
    }

    private static StorageProvider wrapDirect(StorageProvider provider, FileSplitProvider.WarmingGate gate) {
        if (provider instanceof BudgetedStorageProvider) {
            return provider;
        }
        if (provider instanceof CachingStorageProvider caching) {
            return caching.wrappingDelegate(inner -> wrapDirect(inner, gate));
        }
        if (provider instanceof RetryableStorageProvider retryable) {
            return retryable.wrappingDelegate(inner -> wrapDirect(inner, gate), true);
        }
        return new BudgetedStorageProvider(provider, gate);
    }

    static StorageObject wrapObject(StorageObject object, @Nullable FileSplitProvider.WarmingGate gate) {
        if (object == null || gate == null || object instanceof BudgetedStorageObject) {
            return object;
        }
        if (object instanceof CachingStorageObject caching) {
            return caching.wrappingDelegate(inner -> wrapObject(inner, gate));
        }
        if (object instanceof RetryableStorageObject retryable) {
            return retryable.wrappingDelegate(inner -> wrapObject(inner, gate), true);
        }
        return new BudgetedStorageObject(object, gate);
    }

    @Override
    protected StorageProvider delegate() {
        return delegate;
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return wrapObject(delegate.newObject(path), gate);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return wrapObject(delegate.newObject(path, length), gate);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return wrapObject(delegate.newObject(path, length, lastModified), gate);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
        return wrapObject(delegate.newObject(path, length, lastModified, version), gate);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
        return listObjectsAttempt(() -> delegate.listObjects(prefix, recursive));
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, String namePrefix, boolean recursive) throws IOException {
        return listObjectsAttempt(() -> delegate.listObjects(prefix, namePrefix, recursive));
    }

    @Override
    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token) throws IOException {
        return runAttempt(1, () -> delegate.listObjectsPage(dir, namePrefix, recursive, token), true);
    }

    @Override
    @Nullable
    public ListingPage listObjectsRangePage(
        StoragePath dir,
        String namePrefix,
        boolean recursive,
        String startAfter,
        @Nullable String endInclusive,
        int maxKeys,
        @Nullable String token
    ) throws IOException {
        return runAttempt(
            1,
            () -> delegate.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token),
            true
        );
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
        return runAttempt(1, () -> delegate.listChildren(prefix, limit), false);
    }

    @Override
    public boolean exists(StoragePath path) throws IOException {
        return runAttempt(1, () -> delegate.exists(path), false);
    }

    @Override
    public StorageEntry objectMetadata(StoragePath path) throws IOException {
        return runAttempt(1, () -> delegate.objectMetadata(path), false);
    }

    private <T> T runAttempt(int requestedRequests, RetryPolicy.IOSupplier<T> op, boolean refundIfNull) throws IOException {
        FileSplitProvider.WarmingGate.IoReservation reservation = gate.tryReserveIo(requestedRequests, 1L);
        if (reservation == null) {
            throw new TaskCancelledException("Warming budget exhausted");
        }
        ExternalPlanningIo attemptIo = new ExternalPlanningIo();
        StorageRequestGate.AttemptScope scope = StorageRequestGate.activate(gate, reservation, true);
        boolean nullResult = false;
        try (scope; Releasable ignored = ExternalPlanningIo.activate(attemptIo)) {
            T result = op.get();
            nullResult = result == null;
            return result;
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
            } else if (refundIfNull && nullResult && io[1] == 0L) {
                // Provider returned null without issuing I/O (e.g. listObjectsPage unsupported fallback).
                reservation.reconcile(0L, 0L);
            } else {
                reservation.reconcile(io[0], Math.max(1L, io[1]));
            }
        }
    }

    private StorageIterator listObjectsAttempt(RetryPolicy.IOSupplier<StorageIterator> op) throws IOException {
        FileSplitProvider.WarmingGate.IoReservation reservation = gate.tryReserveIo(1L);
        if (reservation == null) {
            throw new TaskCancelledException("Warming budget exhausted");
        }
        ExternalPlanningIo attemptIo = new ExternalPlanningIo();
        StorageRequestGate.AttemptScope scope = StorageRequestGate.activate(gate, reservation, true);
        StorageIterator inner;
        try (scope; Releasable ignored = ExternalPlanningIo.activate(attemptIo)) {
            inner = op.get();
        } catch (Throwable t) {
            if (RetryPolicy.isThrottlingError(t)) {
                gate.onThrottled();
            }
            long[] io = attemptIo.snapshotAndReset();
            if (scope.consumedInitialReservation()) {
                if (io[0] > 0L) {
                    gate.recordUnreservedIo(io[0], 0L);
                }
            } else {
                reservation.reconcile(io[0], Math.max(1L, io[1]));
            }
            throw t;
        }
        long[] io = attemptIo.snapshotAndReset();
        if (scope.consumedInitialReservation()) {
            if (io[0] > 0L) {
                gate.recordUnreservedIo(io[0], 0L);
            }
            reservation = null;
        } else if (io[1] > 0L) {
            reservation.reconcile(io[0], io[1]);
            reservation = null;
        }
        return new BudgetedStorageIterator(inner, gate, reservation);
    }

    private static final class BudgetedStorageIterator implements StorageIterator {
        private final StorageIterator delegate;
        private final FileSplitProvider.WarmingGate gate;
        @Nullable
        private FileSplitProvider.WarmingGate.IoReservation pendingReservation;
        private boolean previousAttemptFailed;

        BudgetedStorageIterator(
            StorageIterator delegate,
            FileSplitProvider.WarmingGate gate,
            @Nullable FileSplitProvider.WarmingGate.IoReservation pendingReservation
        ) {
            this.delegate = delegate;
            this.gate = gate;
            this.pendingReservation = pendingReservation;
        }

        @Override
        public boolean hasPendingLazyRequest() {
            return delegate.hasPendingLazyRequest();
        }

        @Override
        public boolean hasNext() {
            FileSplitProvider.WarmingGate.IoReservation reservation = pendingReservation;
            if (reservation == null && (previousAttemptFailed || delegate.hasPendingLazyRequest())) {
                reservation = gate.tryReserveIo(1L);
                if (reservation == null) {
                    throw new TaskCancelledException("Warming budget exhausted");
                }
            }
            ExternalPlanningIo attemptIo = new ExternalPlanningIo();
            StorageRequestGate.AttemptScope scope = StorageRequestGate.activate(gate, reservation, true);
            try (scope; Releasable ignored = ExternalPlanningIo.activate(attemptIo)) {
                boolean hasNext = delegate.hasNext();
                previousAttemptFailed = false;
                return hasNext;
            } catch (Throwable t) {
                if (RetryPolicy.isThrottlingError(t)) {
                    gate.onThrottled();
                }
                previousAttemptFailed = true;
                throw t;
            } finally {
                long[] io = attemptIo.snapshotAndReset();
                if (reservation != null) {
                    pendingReservation = null;
                }
                if (scope.consumedInitialReservation()) {
                    if (io[0] > 0L) {
                        gate.recordUnreservedIo(io[0], 0L);
                    }
                } else if (reservation != null) {
                    long actualReqs = previousAttemptFailed ? Math.max(1L, io[1]) : io[1];
                    reservation.reconcile(io[0], actualReqs);
                } else if (io[0] > 0L || io[1] > 0L) {
                    gate.recordUnreservedIo(io[0], io[1]);
                }
            }
        }

        @Override
        public StorageEntry next() {
            if (hasNext() == false) {
                throw new NoSuchElementException();
            }
            return delegate.next();
        }

        @Override
        public void close() throws IOException {
            try {
                delegate.close();
            } finally {
                FileSplitProvider.WarmingGate.IoReservation reservation = pendingReservation;
                if (reservation != null) {
                    pendingReservation = null;
                    reservation.reconcile(0L, 0L);
                }
            }
        }
    }
}
