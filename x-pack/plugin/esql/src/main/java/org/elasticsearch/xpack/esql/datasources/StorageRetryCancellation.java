/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.util.concurrent.FutureUtils;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIoAffinity;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * Ambient, thread-local cancellation signal consulted by the synchronous storage-retry backoff sites
 * ({@link RetryPolicy#execute} and {@code RetryableStorageObject.ResumingInputStream.reopenOrThrow})
 * so that a single in-flight footer read parked in retry/throttle backoff aborts promptly when the
 * originating query is cancelled.
 *
 * <p>Providers and their {@link RetryPolicy} are cached per scheme in {@code StorageProviderRegistry},
 * so the per-query cancellation signal cannot be bound at provider construction (it would leak across
 * queries). Instead, the synchronous footer reads run on the same worker thread that runs the split
 * discovery / resolution per-file lambda, so the signal is carried as thread-local state established
 * around that read via {@link #runWithCancellation}. Nested scopes restore the enclosing supplier on
 * exit; when no scope is active {@link #isCancelled()} returns {@code false}.
 *
 * <p><b>Scope.</b> Scopes are installed around coordinator-side split-discovery and source-resolution footer
 * reads (see {@code ExternalSourceResolver}), around the data-node runtime producer read (see
 * {@code AsyncExternalSourceOperatorFactory} and {@code ExternalSourceDrainUtils}), and around deferred
 * column materialization (see {@code ExternalFieldExtractOperator}). The runtime producer scope is keyed
 * to {@code AsyncExternalSourceBuffer.readCancelled()} — a hard cut of a still-running producer (task cancel /
 * async DELETE / LIMIT teardown), but <em>not</em> async STOP, which keeps buffered pages for a partial
 * response and must therefore let an in-flight read complete cooperatively rather than abort it mid-backoff.
 * This means a STOP arriving while a read is parked in backoff can lag by up to that read's remaining retry
 * budget before the producer observes {@code noMoreInputs} between pages and exits — sub-second for a transient
 * backoff, up to the per-attempt throttle ceiling (tens of seconds) for a throttled read. That bounded lag is
 * an accepted cost of the STOP contract: arming {@code readCancelled} on STOP would abort the read and degrade
 * a graceful partial-result stop into a hard failure, so STOP deliberately waits the backoff out.
 * Between pages the runtime producer already exits on {@code noMoreInputs}; the runtime scope adds the missing
 * in-read coverage so a page pull parked in retry/throttle backoff aborts promptly on a hard cancel instead of
 * sleeping out its budget (the cause of long-lived post-cancel reads on slow/throttling object stores).
 *
 * <p><b>Thread affinity.</b> The signal only reaches a backoff sleep that runs on the same thread the scope
 * was installed on. This holds for every synchronous {@code StorageObject} footer read driven from the
 * discovery / resolution worker, and for the runtime open / drain steps that pull pages on the same thread the
 * scope wraps. It does NOT reach reads outside that synchronous Java retry layer: the bzip2 parallel
 * block-boundary scan and other parallel-parse workers run chunk reads on separate executor threads (the
 * thread-local does not propagate to those threads). These fall back to their own, non-cancellable
 * backoff.
 *
 * <p><b>Degenerate-query cancellation (what the scope does NOT fix).</b> The scope only shortcuts the Java
 * retry/throttle <em>backoff sleep</em> — it never interrupts an in-progress socket read or a native read, and
 * it never reaches a read running on a thread it does not wrap (a parallel-parse worker, a native reader). For a
 * degenerate query blocked in one of those — e.g. a single stalled object-store connection with no data flowing,
 * or a native row-group read — a hard cancel behaves as follows: the driver observes the cancel between loop
 * iterations and throws {@link TaskCancelledException}, and the task is marked cancelled at the task layer, but
 * the driver's <em>completion</em> (via {@code DriverContext.waitForAsyncActions}) — and therefore the final
 * response delivery and full resource release (the held storage connection, buffered blocks) — still waits for
 * that background read to unwind on its own: its socket/read timeout, a native stall timeout, or natural EOF.
 * In other words, arming {@code readCancelled} converts the common multi-hour case (a producer sleeping out an
 * object-store retry/throttle backoff) into a prompt abort, but it does not bound a read wedged in a genuinely
 * uncancellable operation off the scoped thread; that residual case is bounded only by the underlying layer's
 * own timeout, not by cancellation. Closing that gap needs interrupt-/stream-abort-based cancellation and is a
 * separate change.
 *
 * <p><b>Parked, not blocked.</b> Everything above concerns a producer <em>blocked</em> inside a page pull. A
 * producer that instead <em>parks</em> on the iterator's {@code waitForReady()} (async Parquet: a byte-budget
 * ticket or an in-flight GET) never enters this scope's sleep; it is woken by
 * {@code AsyncExternalSourceBuffer#waitForReadyOrFinished} on any finish — STOP included — and exits between
 * pages, closing the iterator and with it the pending ticket / GET. Neither the STOP lag nor the degenerate case
 * described above applies to that park.
 */
public final class StorageRetryCancellation {

    private static final Logger logger = LogManager.getLogger(StorageRetryCancellation.class);
    private static final ThreadLocal<BooleanSupplier> CURRENT = new ThreadLocal<>();
    private static final ThreadLocal<Speculation> SPECULATION = new ThreadLocal<>();
    private static final ThreadLocal<List<Releasable>> CANCEL_HOOKS = new ThreadLocal<>();

    /** Message used for the {@link TaskCancelledException} thrown when a backoff sleep is cut short by cancellation. */
    public static final String CANCELLED_MESSAGE = "ES|QL storage retry cancelled";

    /**
     * Granularity of the cancellation-aware sleep: the requested delay is consumed in chunks no larger
     * than this so a cancel that arrives <em>after</em> the sleep has started is observed within roughly
     * this bound instead of after the full (up to 30s throttle) delay.
     */
    static final long POLL_INTERVAL_MS = 50;

    private StorageRetryCancellation() {}

    /**
     * Captures the issuing thread's ES|QL storage context (cancellation, speculation, cancel hooks,
     * warming gates, planning I/O accounting, and row-group affinity) so worker threads can restore
     * it around callbacks, allocations, and fallback initiation.
     */
    public static ContextSnapshot captureContext() {
        return new ContextSnapshot(
            CURRENT.get(),
            SPECULATION.get(),
            CANCEL_HOOKS.get(),
            StorageRequestGate.currentAsyncGate(),
            BudgetedStorageProvider.currentGate(),
            StorageIoAffinity.current(),
            ExternalPlanningIo.current()
        );
    }

    /** Immutable snapshot of ambient ES|QL storage thread-locals captured on an issuing thread. */
    public static final class ContextSnapshot {
        @Nullable
        private final BooleanSupplier cancelled;
        @Nullable
        private final Speculation speculation;
        @Nullable
        private final List<Releasable> cancelHooks;
        @Nullable
        private final StorageRequestGate.AsyncGate asyncGate;
        @Nullable
        private final FileSplitProvider.WarmingGate warmingGate;
        @Nullable
        private final StorageIoAffinity.Scope affinity;
        @Nullable
        private final ExternalPlanningIo planningIo;

        private ContextSnapshot(
            @Nullable BooleanSupplier cancelled,
            @Nullable Speculation speculation,
            @Nullable List<Releasable> cancelHooks,
            @Nullable StorageRequestGate.AsyncGate asyncGate,
            @Nullable FileSplitProvider.WarmingGate warmingGate,
            @Nullable StorageIoAffinity.Scope affinity,
            @Nullable ExternalPlanningIo planningIo
        ) {
            this.cancelled = cancelled;
            this.speculation = speculation;
            this.cancelHooks = cancelHooks;
            this.asyncGate = asyncGate;
            this.warmingGate = warmingGate;
            this.affinity = affinity;
            this.planningIo = planningIo;
        }

        /** Runs {@code action} with every captured thread-local installed, restoring prior values on exit. */
        public void run(Runnable action) {
            Speculation prevSpeculation = SPECULATION.get();
            if (speculation == null) {
                SPECULATION.remove();
            } else {
                SPECULATION.set(speculation);
            }
            try (
                Releasable ignoredAsync = StorageRequestGate.activateAsync(asyncGate);
                Releasable ignoredGate = BudgetedStorageProvider.activateGate(warmingGate);
                Releasable ignoredAffinity = StorageIoAffinity.activate(affinity);
                Releasable ignoredIo = ExternalPlanningIo.activate(planningIo)
            ) {
                runWithCancellation(cancelled, () -> callWithCancelHooks(cancelHooks, () -> {
                    action.run();
                    return null;
                }));
            } finally {
                if (prevSpeculation == null) {
                    SPECULATION.remove();
                } else {
                    SPECULATION.set(prevSpeculation);
                }
            }
        }
    }

    /**
     * Runs {@code body} with {@code isCancelled} installed as the ambient cancellation signal for the
     * current thread, restoring any previously installed supplier on exit (so nested scopes compose).
     */
    public static <E extends Exception> void runWithCancellation(BooleanSupplier isCancelled, CheckedRunnable<E> body) throws E {
        BooleanSupplier previous = CURRENT.get();
        CURRENT.set(isCancelled);
        try {
            body.run();
        } finally {
            restore(previous);
        }
    }

    /**
     * As {@link #runWithCancellation(BooleanSupplier, CheckedRunnable)} but returns the value produced
     * by {@code body}.
     */
    static <T, E extends Exception> T callWithCancellation(BooleanSupplier isCancelled, CheckedSupplier<T, E> body) throws E {
        BooleanSupplier previous = CURRENT.get();
        CURRENT.set(isCancelled);
        try {
            return body.get();
        } finally {
            restore(previous);
        }
    }

    private static void restore(BooleanSupplier previous) {
        if (previous == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(previous);
        }
    }

    /** Returns {@code true} when an ambient cancellation signal is installed and reports cancelled. */
    public static boolean isCancelled() {
        BooleanSupplier current = CURRENT.get();
        return current != null && current.getAsBoolean();
    }

    /**
     * The ambient cancellation supplier on this thread, or {@code null} when no scope is
     * installed. Grant threads re-install this around GET start.
     */
    public static BooleanSupplier current() {
        return CURRENT.get();
    }

    /** Returns the ambient cancel-hook list on this thread, or {@code null} when no scope is installed. */
    @Nullable
    public static List<Releasable> currentCancelHooks() {
        return CANCEL_HOOKS.get();
    }

    /** Whether the read can be abandoned rather than waiting for node-local I/O admission. */
    public static boolean isSpeculativeRead() {
        return SPECULATION.get() != null;
    }

    /**
     * A provider-owned retry that should run only if the resolver adopts the speculative read. The
     * retry layer uses the provider's backoff without keeping the speculative read's permit.
     */
    public static final class DeferredRetryException extends Exception {
        private final Exception failure;
        private final long delayMillis;

        /** Carries the original read failure and the backoff the provider would have waited. */
        public DeferredRetryException(Exception failure, long delayMillis) {
            super(failure);
            this.failure = failure;
            this.delayMillis = delayMillis;
        }

        Exception failure() {
            return failure;
        }

        long delayMillis() {
            return delayMillis;
        }
    }

    static Speculation currentSpeculation() {
        return SPECULATION.get();
    }

    static void runWithSpeculation(@Nullable Speculation speculation, Runnable action) {
        if (speculation != null) {
            speculation.run(action);
        } else if (isSpeculativeRead()) {
            Speculation.withScope(null, null, action);
        } else {
            action.run();
        }
    }

    /** An optional metadata read with a cancellation signal independent of the rest of its query. */
    static final class Speculation {
        private final BooleanSupplier queryCancelled;
        private final AtomicBoolean abandoned = new AtomicBoolean();
        private final List<Releasable> aborts = new CopyOnWriteArrayList<>();
        private volatile boolean needsFallback;
        private volatile RetryDelay retryDelay;

        private record RetryDelay(long deadlineNanos, RetryScheduler scheduler, LongSupplier clock) {}

        Speculation(BooleanSupplier queryCancelled) {
            this.queryCancelled = queryCancelled;
        }

        void abandon() {
            abandoned.set(true);
            for (Releasable abort : aborts) {
                if (aborts.remove(abort)) {
                    closeAbortBestEffort(abort);
                }
            }
        }

        boolean cancelled() {
            return abandoned.get() || queryCancelled.getAsBoolean();
        }

        void ensureQueryNotCancelled() {
            if (queryCancelled.getAsBoolean()) {
                throw new TaskCancelledException(CANCELLED_MESSAGE);
            }
        }

        RuntimeException admissionMiss() {
            requireFallback();
            return new ConcurrencyLimiter.SpeculativeAdmissionException();
        }

        void requireFallback() {
            needsFallback = true;
        }

        void retryAfter(long delayMillis, RetryScheduler scheduler, LongSupplier clock) {
            retryDelay = new RetryDelay(clock.getAsLong() + TimeUnit.MILLISECONDS.toNanos(delayMillis), scheduler, clock);
            requireFallback();
        }

        // Only an adopted read honors the failed attempt's cooldown; an abandoned guess has no timer to cancel.
        void scheduleFallback(Runnable fallback) {
            ensureQueryNotCancelled();
            RetryDelay delay = retryDelay;
            long remaining = delay == null ? 0 : delay.deadlineNanos() - delay.clock().getAsLong();
            if (remaining > 0) {
                delay.scheduler().schedule(fallback, 1 + TimeUnit.NANOSECONDS.toMillis(remaining - 1), Runnable::run);
            } else {
                fallback.run();
            }
        }

        boolean needsFallback() {
            return needsFallback;
        }

        void run(Runnable action) {
            withScope(this, this::cancelled, action);
        }

        void finish(Runnable action) {
            withScope(null, queryCancelled, action);
        }

        private static void withScope(@Nullable Speculation scope, @Nullable BooleanSupplier cancelled, Runnable action) {
            Speculation previous = SPECULATION.get();
            if (scope == null) {
                SPECULATION.remove();
            } else {
                SPECULATION.set(scope);
            }
            try {
                runWithCancellation(cancelled, () -> callWithCancelHooks(scope == null ? null : scope.aborts, () -> {
                    action.run();
                    return null;
                }));
            } finally {
                if (previous == null) {
                    SPECULATION.remove();
                } else {
                    SPECULATION.set(previous);
                }
            }
        }

        <T> ActionListener<T> preserve(ActionListener<T> listener) {
            return new ActionListener<>() {
                @Override
                public void onResponse(T value) {
                    run(() -> listener.onResponse(value));
                }

                @Override
                public void onFailure(Exception e) {
                    run(() -> listener.onFailure(e));
                }
            };
        }
    }

    /** Runs {@code body} with {@code hooks} bound for cancel-hook registration. */
    public static <T, E extends Exception> T callWithCancelHooks(@Nullable List<Releasable> hooks, CheckedSupplier<T, E> body) throws E {
        List<Releasable> previous = CANCEL_HOOKS.get();
        if (hooks == null) {
            CANCEL_HOOKS.remove();
        } else {
            CANCEL_HOOKS.set(hooks);
        }
        try {
            return body.get();
        } finally {
            if (previous == null) {
                CANCEL_HOOKS.remove();
            } else {
                CANCEL_HOOKS.set(previous);
            }
        }
    }

    /** Registers an abort hook on the active cancel list, returning an unregister handle. */
    public static Releasable registerCancel(Releasable cancel) {
        List<Releasable> hooks = CANCEL_HOOKS.get();
        if (hooks == null || cancel == null) {
            return () -> {};
        }
        hooks.add(cancel);
        if (isCancelled() && hooks.remove(cancel)) {
            closeAbortBestEffort(cancel);
            return () -> {};
        }
        return () -> hooks.remove(cancel);
    }

    /**
     * Closes an abort hook best-effort: logs and absorbs {@link RuntimeException} so cleanup
     * (reservation refunds, waiter notifications, sibling hooks) always completes, while letting
     * {@link Error} propagate.
     */
    static void closeAbortBestEffort(@Nullable Releasable cancel) {
        if (cancel == null) {
            return;
        }
        try {
            cancel.close();
        } catch (RuntimeException e) {
            logger.debug("Ignoring exception while closing abort hook", e);
        }
    }

    /**
     * Waits for {@code future} while remaining responsive to {@link #isCancelled()}. The delay is
     * consumed in {@link #POLL_INTERVAL_MS} chunks so a cancel that arrives while the caller is
     * blocked aborts instead of waiting for the GET to finish. A cancelled future is surfaced as
     * {@link TaskCancelledException} so callers do not treat it as a prefetch miss and start a
     * replacement GET.
     */
    public static <T> T getWithCancellationChecks(CompletableFuture<T> future) {
        while (true) {
            if (isCancelled()) {
                FutureUtils.cancel(future);
                throw new TaskCancelledException(CANCELLED_MESSAGE);
            }
            try {
                return future.get(POLL_INTERVAL_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException ignored) {
                // poll again
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                FutureUtils.cancel(future);
                throw new TaskCancelledException(CANCELLED_MESSAGE);
            } catch (CancellationException e) {
                FutureUtils.cancel(future);
                throw new TaskCancelledException(CANCELLED_MESSAGE);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                if (cause instanceof Error error) {
                    throw error;
                }
                throw new CompletionException(cause);
            }
        }
    }

    /**
     * Sleeps for {@code millis} while remaining responsive to the ambient cancellation signal. Rather than
     * one blocking {@link Thread#sleep}, the delay is consumed in {@link #POLL_INTERVAL_MS} chunks; the
     * cancellation signal is polled before each chunk and once more after the final wake, so a cancel that
     * arrives <em>after</em> the sleep has begun (flipped from another thread) aborts within roughly one poll
     * interval instead of after the whole delay. A non-positive {@code millis} still performs a single
     * cancellation check and returns.
     *
     * @throws TaskCancelledException if the ambient signal reports cancelled before or during the sleep
     * @throws InterruptedException   if the thread is interrupted while sleeping (caller decides how to map it)
     */
    static void sleepWithCancellationChecks(long millis) throws InterruptedException {
        if (isCancelled()) {
            throw new TaskCancelledException(CANCELLED_MESSAGE);
        }
        if (millis <= 0) {
            return;
        }
        long deadlineNanos = System.nanoTime() + millis * 1_000_000L;
        while (true) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                break;
            }
            long remainingMs = (remainingNanos + 999_999L) / 1_000_000L;
            Thread.sleep(Math.min(POLL_INTERVAL_MS, remainingMs));
            if (isCancelled()) {
                throw new TaskCancelledException(CANCELLED_MESSAGE);
            }
        }
    }
}
