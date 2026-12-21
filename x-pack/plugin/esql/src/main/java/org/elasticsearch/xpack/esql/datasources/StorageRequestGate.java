/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.TaskCancelledException;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Thread-scoped physical-dispatch gate for background cache warming.
 * <p>
 * {@link BudgetedStorageProvider} and {@link BudgetedStorageObject} install an {@link AttemptScope}
 * around each storage call so storage providers that execute multiple physical HTTP requests inside one
 * logical method or SDK retry loop (such as empty-page skipping in S3 lazy listing, multi-page
 * {@code listChildren}, S3 {@code GET -> HEAD -> GET} metadata probes, region-heal retries, or AWS SDK
 * internal HTTP retries) acquire and reconcile an independent
 * {@link FileSplitProvider.WarmingGate.IoReservation} right before every physical HTTP wire attempt and
 * trip {@code stopOnThrottle} immediately on HTTP 429/503.
 */
public final class StorageRequestGate {

    private static final ThreadLocal<AttemptScope> CURRENT = new ThreadLocal<>();
    private static final ThreadLocal<AsyncGate> CURRENT_ASYNC = new ThreadLocal<>();

    private StorageRequestGate() {}

    static Releasable activateAsync(@Nullable AsyncGate gate) {
        AsyncGate previous = CURRENT_ASYNC.get();
        if (gate == null) {
            CURRENT_ASYNC.remove();
        } else {
            CURRENT_ASYNC.set(gate);
        }
        return () -> {
            if (previous == null) {
                CURRENT_ASYNC.remove();
            } else {
                CURRENT_ASYNC.set(previous);
            }
        };
    }

    /** Returns the active native-async warming attempt gate for the current dispatch, or {@code null}. */
    @Nullable
    public static AsyncGate currentAsyncGate() {
        return CURRENT_ASYNC.get();
    }

    static AttemptScope activate(
        FileSplitProvider.WarmingGate gate,
        @Nullable FileSplitProvider.WarmingGate.IoReservation initialReservation,
        boolean releaseInitialOnPhysicalRequest
    ) {
        AttemptScope previous = CURRENT.get();
        AttemptScope next = new AttemptScope(gate, initialReservation, releaseInitialOnPhysicalRequest, previous);
        CURRENT.set(next);
        return next;
    }

    /**
     * Enters a storage SDK request boundary under the active warming {@link AttemptScope}, if any.
     * Consumes the outer initial reservation on the first dispatch (when present) and acquires a
     * fresh 1-request reservation before every subsequent SDK dispatch. Returns {@link PhysicalRequest#NOOP}
     * when no warming gate is active.
     */
    public static PhysicalRequest enterPhysicalRequest() {
        AttemptScope scope = CURRENT.get();
        if (scope == null) {
            return PhysicalRequest.NOOP;
        }
        return scope.enterSdkCall();
    }

    /**
     * Enters a physical HTTP wire attempt inside the active warming {@link AttemptScope}, if any.
     * The first wire attempt inside an enclosing {@link #enterPhysicalRequest()} reuses that SDK call's
     * reservation; every subsequent retry attempt acquires a fresh 1-request reservation before hitting the
     * wire.
     */
    public static PhysicalRequest enterHttpAttempt() {
        AttemptScope scope = CURRENT.get();
        if (scope == null) {
            return PhysicalRequest.NOOP;
        }
        return scope.enterHttpAttempt();
    }

    /**
     * Pre-checks whether an internal SDK HTTP retry should be rejected before building/transmitting a retry
     * request when the warming gate has already tripped throttle.
     */
    public static void checkBeforeHttpTransmission() {
        AttemptScope scope = CURRENT.get();
        if (scope != null && scope.activeSdkCalls > 0 && scope.httpAttemptsInSdkCall >= 1 && scope.throttled) {
            throw new TaskCancelledException("Warming budget exhausted");
        }
    }

    /** Observes an HTTP status code at the transport/interceptor boundary to trip {@code onThrottled} on 429/503. */
    public static void onHttpStatus(int statusCode) {
        if (statusCode == 429 || statusCode == 503) {
            AttemptScope scope = CURRENT.get();
            if (scope != null) {
                scope.markThrottled();
            }
        }
    }

    public static final class AttemptScope implements Releasable {
        private final FileSplitProvider.WarmingGate gate;
        @Nullable
        private FileSplitProvider.WarmingGate.IoReservation initialReservation;
        private final boolean releaseInitialOnPhysicalRequest;
        @Nullable
        private final AttemptScope previous;
        private boolean physicalDispatchOccurred;
        private int activeSdkCalls;
        private int httpAttemptsInSdkCall;
        private boolean throttled;

        private AttemptScope(
            FileSplitProvider.WarmingGate gate,
            @Nullable FileSplitProvider.WarmingGate.IoReservation initialReservation,
            boolean releaseInitialOnPhysicalRequest,
            @Nullable AttemptScope previous
        ) {
            this.gate = gate;
            this.initialReservation = initialReservation;
            this.releaseInitialOnPhysicalRequest = releaseInitialOnPhysicalRequest;
            this.previous = previous;
        }

        private PhysicalRequest enterSdkCall() {
            PhysicalRequest reservation = acquireReservation();
            int prevHttpAttempts = httpAttemptsInSdkCall;
            activeSdkCalls++;
            httpAttemptsInSdkCall = 0;
            return new PhysicalRequest() {
                @Override
                public void onFailure(Throwable t) {
                    reservation.onFailure(t);
                }

                @Override
                public void onThrottled() {
                    reservation.onThrottled();
                }

                @Override
                public void close() {
                    activeSdkCalls--;
                    httpAttemptsInSdkCall = prevHttpAttempts;
                    reservation.close();
                }
            };
        }

        private PhysicalRequest enterHttpAttempt() {
            if (activeSdkCalls > 0 && httpAttemptsInSdkCall == 0) {
                httpAttemptsInSdkCall = 1;
                return new PhysicalRequest() {
                    @Override
                    public void onFailure(Throwable t) {
                        if (RetryPolicy.isThrottlingError(t)) {
                            markThrottled();
                        }
                    }

                    @Override
                    public void onThrottled() {
                        markThrottled();
                    }

                    @Override
                    public void close() {}
                };
            }
            httpAttemptsInSdkCall++;
            return acquireReservation();
        }

        private PhysicalRequest acquireReservation() {
            physicalDispatchOccurred = true;
            if (initialReservation != null) {
                FileSplitProvider.WarmingGate.IoReservation reserved = initialReservation;
                initialReservation = null;
                if (releaseInitialOnPhysicalRequest) {
                    return new ActivePhysicalRequest(this, reserved);
                }
                return new UnsettledPhysicalRequest(this);
            }
            FileSplitProvider.WarmingGate.IoReservation extra = gate.tryReserveIo(1, 1L);
            if (extra == null) {
                throw new TaskCancelledException("Warming budget exhausted");
            }
            return new ActivePhysicalRequest(this, extra);
        }

        private void markThrottled() {
            throttled = true;
            gate.onThrottled();
        }

        boolean consumedInitialReservation() {
            return physicalDispatchOccurred && initialReservation == null;
        }

        @Override
        public void close() {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        }
    }

    public interface PhysicalRequest extends Releasable {
        PhysicalRequest NOOP = new PhysicalRequest() {
            @Override
            public void onFailure(Throwable t) {}

            @Override
            public void onThrottled() {}

            @Override
            public void close() {}
        };

        void onFailure(Throwable t);

        void onThrottled();
    }

    private static final class UnsettledPhysicalRequest implements PhysicalRequest {
        private final AttemptScope scope;

        private UnsettledPhysicalRequest(AttemptScope scope) {
            this.scope = scope;
        }

        @Override
        public void onFailure(Throwable t) {
            if (RetryPolicy.isThrottlingError(t)) {
                scope.markThrottled();
            }
        }

        @Override
        public void onThrottled() {
            scope.markThrottled();
        }

        @Override
        public void close() {}
    }

    private static final class ActivePhysicalRequest implements PhysicalRequest {
        private final AttemptScope scope;
        private final FileSplitProvider.WarmingGate.IoReservation reservation;
        private boolean settled;

        private ActivePhysicalRequest(AttemptScope scope, FileSplitProvider.WarmingGate.IoReservation reservation) {
            this.scope = scope;
            this.reservation = reservation;
        }

        @Override
        public void onFailure(Throwable t) {
            if (RetryPolicy.isThrottlingError(t)) {
                scope.markThrottled();
            }
        }

        @Override
        public void onThrottled() {
            scope.markThrottled();
        }

        @Override
        public void close() {
            if (settled == false) {
                settled = true;
                reservation.reconcile(0L, 1L);
            }
        }
    }

    /**
     * Native-async per-attempt admission and throttle gate carried across executor/Netty hops.
     * The first physical dispatch consumes {@link BudgetedStorageObject}'s pre-reserved token
     * without double-reserving; every subsequent async retry reserves a fresh 1-request token
     * right before dispatching on the wire and reconciles actual bytes per attempt.
     */
    public static final class AsyncGate {
        private final FileSplitProvider.WarmingGate gate;
        private final long requestedBytes;
        @Nullable
        private FileSplitProvider.WarmingGate.IoReservation initialReservation;
        private FileSplitProvider.WarmingGate.IoReservation unsettledSyncReservation;
        private boolean attemptManaged;
        private volatile boolean throttled;

        AsyncGate(FileSplitProvider.WarmingGate gate, FileSplitProvider.WarmingGate.IoReservation initialReservation, long requestedBytes) {
            this.gate = gate;
            this.initialReservation = initialReservation;
            this.requestedBytes = Math.max(1L, requestedBytes);
        }

        /**
         * Admits one physical async wire attempt. Consumes the outer initial reservation on attempt 1
         * and acquires a fresh reservation on every retry attempt, returning {@code null} when
         * throttled or out of budget.
         */
        @Nullable
        public synchronized AsyncAttempt tryEnterAttempt() {
            attemptManaged = true;
            if (throttled) {
                return null;
            }
            FileSplitProvider.WarmingGate.IoReservation reservation = initialReservation;
            if (reservation != null) {
                initialReservation = null;
                return new AsyncAttempt(this, reservation);
            }
            FileSplitProvider.WarmingGate.IoReservation extra = gate.tryReserveIo(1, requestedBytes);
            if (extra == null) {
                return null;
            }
            return new AsyncAttempt(this, extra);
        }

        /**
         * Installs a synchronous {@link AttemptScope} backed by this gate's underlying {@link FileSplitProvider.WarmingGate}
         * for auxiliary probes (such as cold-bucket {@code HeadBucket} region discovery) so each probe acquires its
         * own 1-request reservation rather than consuming the read's initial reservation.
         */
        public Releasable enterProbeScope() {
            return activate(gate, null, true);
        }

        /**
         * Installs a synchronous {@link AttemptScope} around an executor-backed storage call using this gate's
         * initial reservation on the first physical dispatch and fresh reservations on any retries.
         */
        public Releasable enterSyncScope(boolean releaseInitialOnPhysicalRequest) {
            FileSplitProvider.WarmingGate.IoReservation reserved;
            synchronized (this) {
                attemptManaged = true;
                reserved = initialReservation;
                initialReservation = null;
                if (releaseInitialOnPhysicalRequest == false && reserved != null) {
                    unsettledSyncReservation = reserved;
                }
            }
            return activate(gate, reserved, releaseInitialOnPhysicalRequest);
        }

        /** Marks the warming gate throttled so no further async retries are scheduled or admitted. */
        public void markThrottled() {
            throttled = true;
            gate.onThrottled();
        }

        /** Returns {@code true} once HTTP 429/503 throttling has been observed on this read. */
        public boolean isThrottled() {
            return throttled;
        }

        void reconcileFallback(long actualBytes, long actualRequests) {
            FileSplitProvider.WarmingGate.IoReservation remaining;
            synchronized (this) {
                if (unsettledSyncReservation != null) {
                    remaining = unsettledSyncReservation;
                    unsettledSyncReservation = null;
                } else if (attemptManaged == false && initialReservation != null) {
                    remaining = initialReservation;
                    initialReservation = null;
                } else {
                    return;
                }
            }
            remaining.reconcile(actualBytes, actualRequests);
        }
    }

    /** Per-attempt reservation handle for native async storage reads. */
    public static final class AsyncAttempt {
        public static final AsyncAttempt NOOP = new AsyncAttempt(null, null);

        @Nullable
        private final AsyncGate asyncGate;
        @Nullable
        private final FileSplitProvider.WarmingGate.IoReservation reservation;
        private final AtomicBoolean settled = new AtomicBoolean();

        private AsyncAttempt(@Nullable AsyncGate asyncGate, @Nullable FileSplitProvider.WarmingGate.IoReservation reservation) {
            this.asyncGate = asyncGate;
            this.reservation = reservation;
        }

        /** Reconciles this single attempt's bytes/request and propagates 429/503 throttling to the gate. */
        public void reconcile(long actualBytes, long actualRequests, boolean throttled) {
            if (throttled && asyncGate != null) {
                asyncGate.markThrottled();
            }
            if (reservation != null && settled.compareAndSet(false, true)) {
                reservation.reconcile(actualBytes, actualRequests);
            }
        }
    }
}
