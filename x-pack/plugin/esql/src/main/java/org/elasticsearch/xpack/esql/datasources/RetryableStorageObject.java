/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalObjectChangedException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetricsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * Wraps a {@link StorageObject} with retry logic for transient storage failures.
 * Retries are applied to all I/O operations (stream open, metadata, async reads)
 * using exponential backoff with jitter. Throttling errors (429/503) get a higher
 * retry budget than other transient errors.
 */
class RetryableStorageObject implements StorageObject, ResumeBypassingStorageObject {

    private static final Logger logger = LogManager.getLogger(RetryableStorageObject.class);

    /**
     * Absolute backstop on how many times a single range read may re-open and resume, independent of the
     * per-episode retry budget. Bounds the degenerate "trickle a few bytes, then drop, forever" case; a real
     * range read completes in a handful of re-opens at most, so this is never approached in practice.
     */
    private static final int MAX_TOTAL_RESUMES = 1000;

    /**
     * Anti-drip floor for one {@link ResumingInputStream} progress window, not a transfer SLA.
     * Idle timers (HTTP wrapper, S3 socket timeout) catch a silent body; they reset on any byte, so a
     * keepalive-sized trickle never looks idle. Once a window of
     * {@code esql.external.throttle_max_retry_duration} elapses, that window must have delivered at
     * least this many bytes per second (1 KiB/s). A steady few-KiB/s WAN clears it; a 1-byte drip
     * does not. The window then tumbles, so a fast burst does not buy later silence. {@link
     * RetryPolicy#NO_BUDGET} disables the check.
     */
    static final int MIN_PROGRESS_BYTES_PER_SEC = 1024;

    private final StorageObject delegate;
    private final RetryPolicy retryPolicy;
    /** Schedules the async read-retry continuation after a backoff delay without parking a thread on the wait. */
    private final RetryScheduler retryScheduler;
    @Nullable
    private final ThreadContext threadContext;
    private final boolean stopOnThrottle;
    /** Set by {@link #close()}; first {@link #newStream} and resume must not issue another GET. */
    private volatile boolean aborted;
    /**
     * Local counter for retries observed at this decorator boundary, merged into {@link #metrics()}
     * via {@link StorageObjectMetrics#add}.
     * <p>
     * <b>Invariant:</b> only {@link StorageObjectMetricsCounters#addRetry()} may be called on this
     * instance. The delegate already counts requests / request-nanos / bytes-read; calling
     * {@code addRequest} here would double-count those into the merged snapshot.
     */
    private final StorageObjectMetricsCounters retryCounters = new StorageObjectMetricsCounters();

    /**
     * Best-effort telemetry bound to {@link #retryCounters} (which carries the sink + scheme). Fired once per
     * retry-driven operation: a terminal give-up records a storage error (and a throttled error when the fault
     * was a provider throttle), and both give-up and success record the cumulative backoff time as read stall.
     * Retry <em>counting</em> stays on {@link StorageObjectMetricsCounters#addRetry()} (unchanged) so nothing is
     * double-counted here.
     */
    private final RetryPolicy.RetryTelemetry storageTelemetry = new RetryPolicy.RetryTelemetry() {
        @Override
        public void onGiveUp(Throwable failure, long totalBackoffMillis) {
            recordTerminalFailure(failure, totalBackoffMillis);
        }

        @Override
        public void onComplete(long totalBackoffMillis) {
            // Read-stall is recorded once per retryPolicy.execute(...) call, so a single logical range read that
            // resumes N times (each resume re-drives execute for the re-open) emits N observations. Intentional:
            // each observation has matching requests — it's a per-attempt backoff histogram, not a per-logical-read
            // metric.
            retryCounters.addReadStall(totalBackoffMillis);
        }
    };

    /**
     * Records exactly one terminal give-up to node telemetry: a storage error (only when the fault is a
     * storage-classified fault — a transport {@link IOException} or an {@link ExternalUnavailableException}), a
     * throttled error when that fault was a provider throttle, and — always, regardless of fault type — the
     * cumulative backoff spent getting there as a read stall. Shared by the sync give-up ({@link #storageTelemetry})
     * and both async terminal branches (retry exhausted, and the scheduler-rejected retry). Each terminal path
     * calls this once, so a single failure is never double-counted.
     */
    private void recordTerminalFailure(Throwable failure, long backoffMillis) {
        try {
            // A storage error is only a storage-classified fault: a transport IOException or the unchecked
            // ExternalUnavailableException a provider raises. The sync driver (RetryPolicy.execute) already scopes
            // its give-up telemetry to exactly these two types (it records inside catch (IOException |
            // ExternalUnavailableException)); the async driver reaches here for ANY terminal fault, so gate here so
            // both paths agree on the narrow definition. This also stops a CircuitBreakingException (native-async
            // providers surface breaker trips through this path) double-surfacing as both storage.errors and
            // breaker.tripped. The backoff was spent regardless of the fault type, so the read-stall is always
            // recorded.
            // A permit timeout (LOCAL_CAPACITY) is this node's own admission limit, not a store fault, so it stays out of
            // storage.errors / storage.throttled, which describe the store. Its backoff is still a real read stall.
            if (isStorageFault(failure)) {
                // Storage counters classify the recorded type (what was failing), not the surface type (why
                // retrying stopped). A scheduler refusal is 429 resource_limit to the client; the give-up is
                // still a store fault here. The status is the store's own HTTP status; omitted when the fault
                // was not an HTTP response.
                QueryFailureTelemetry.Failure classified = QueryFailureTelemetry.classify(failure);
                retryCounters.addError(classified.errorType(), QueryFailureTelemetry.storeStatus(failure));
                if (RetryPolicy.isThrottlingError(failure)) {
                    retryCounters.addThrottled();
                }
            }
            retryCounters.addReadStall(backoffMillis);
        } catch (Exception e) {
            // Best-effort: recordTerminalFailure runs BEFORE listener.onFailure(...) on the async path and calls
            // isThrottlingError (not itself guarded), so a throw here must never strand the listener.
            logger.trace("telemetry: recordTerminalFailure failed", e);
        }
    }

    /**
     * Whether {@code failure} is a store fault for {@code storage.errors}. Walks the cause chain the
     * same way retry classification does (so an {@link UncheckedIOException} wrapping a
     * {@link java.net.SocketTimeoutException} still counts), and never searches suppressed failures:
     * a 429 that suppressed the original must be recorded from the original, not from the refusal.
     * {@link Condition#LOCAL_CAPACITY} is this node's admission limit, not a store outage.
     */
    private static boolean isStorageFault(Throwable failure) {
        Throwable current = failure;
        for (int depth = 0; current != null && depth < 12; depth++) {
            if (current instanceof ExternalUnavailableException unavailable) {
                return unavailable.condition() != Condition.LOCAL_CAPACITY;
            }
            if (current instanceof IOException) {
                return true;
            }
            Throwable cause = current.getCause();
            if (cause == current) {
                break;
            }
            current = cause;
        }
        return false;
    }

    RetryableStorageObject(StorageObject delegate, RetryPolicy retryPolicy) {
        this(delegate, retryPolicy, RetryScheduler.DIRECT);
    }

    RetryableStorageObject(StorageObject delegate, RetryPolicy retryPolicy, RetryScheduler retryScheduler) {
        this(delegate, retryPolicy, retryScheduler, null);
    }

    /**
     * @param threadContext when non-null, an async read runs the caller's listener under the context of the thread that issued it,
     *                      so a completion arriving on a storage-SDK thread does not carry that thread's (empty or stale) identity
     *                      into whatever the listener runs next
     */
    RetryableStorageObject(
        StorageObject delegate,
        RetryPolicy retryPolicy,
        RetryScheduler retryScheduler,
        @Nullable ThreadContext threadContext
    ) {
        this(delegate, retryPolicy, retryScheduler, threadContext, false);
    }

    RetryableStorageObject(
        StorageObject delegate,
        RetryPolicy retryPolicy,
        RetryScheduler retryScheduler,
        @Nullable ThreadContext threadContext,
        boolean stopOnThrottle
    ) {
        if (delegate == null) {
            throw new IllegalArgumentException("delegate cannot be null");
        }
        if (retryPolicy == null) {
            throw new IllegalArgumentException("retryPolicy cannot be null");
        }
        if (retryScheduler == null) {
            throw new IllegalArgumentException("retryScheduler cannot be null");
        }
        this.delegate = delegate;
        this.retryPolicy = retryPolicy;
        this.retryScheduler = retryScheduler;
        this.threadContext = threadContext;
        this.stopOnThrottle = stopOnThrottle;
    }

    RetryableStorageObject wrappingDelegate(UnaryOperator<StorageObject> wrapper, boolean stopOnThrottle) {
        return new RetryableStorageObject(wrapper.apply(delegate), retryPolicy, retryScheduler, threadContext, stopOnThrottle);
    }

    @Override
    public InputStream newStream() throws IOException {
        // Whole-object open via the delegate's whole-object read — no length() lookup, so it works for streams
        // with no known length (e.g. compressed objects). Wrapped so a transient fault DURING the read re-opens
        // the undelivered tail [delivered, end] as an open-ended (READ_TO_END) range and resumes, byte-exact.
        // This gives single-file text, compressed text and the ORC seed stream the same resume as ranged reads,
        // for any provider that surfaces a mid-read fault as a (transient-classified) IOException. S3, GCS, Azure
        // and HTTP all do so via their per-provider mid-read typing wrappers (TransientTypingInputStream /
        // GcsTransientTypingInputStream / AzureTransientTypingInputStream / HttpTransientTypingInputStream) — HTTP
        // needs one because a content-length-short premature EOF throws a plain IOException the classifier would
        // otherwise treat as a hard error. Local file reads surface plain IOExceptions and are intentionally NOT
        // typed: a local-disk read fault is a genuine hard error, not a transient transport drop. In production
        // the decompressor sits ABOVE this layer, so a resume re-opens the (length-bearing) compressed bytes.
        return new ResumingInputStream(this::openOrAbort, "newStream", 0, READ_TO_END);
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        // Retry the OPEN (existing behavior), then wrap the stream so a transient fault DURING the read
        // re-opens the remaining byte range and resumes — byte-exact, governed by the same RetryPolicy.
        // This is the path text segments and parquet row-groups/footers read through, so closing the
        // mid-read gap here makes every format resilient without per-format code.
        return new ResumingInputStream(() -> openOrAbort(position, length), "newStream(range)", position, length);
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
    public long length() throws IOException {
        // Metadata ops (length/lastModified/exists) never bump the read-scoped registry request counter, so their
        // retries/errors/read-stall must NOT feed the registry sink — that would leak storage.retries/errors/read_stall
        // past storage.requests, a scope violation on retryable providers. So: pass RetryTelemetry.NONE (drops the
        // error/read-stall/throttled publish) AND route the retry through addRetryProfileOnly (bumps the per-query
        // profile retry count exactly as before, but does NOT publish storage.retries.total). Only newStream() (the
        // read path) keeps storageTelemetry + the registry-publishing addRetry.
        return retryPolicy.execute(
            delegate::length,
            "length",
            delegate.path(),
            retryCounters::addRetryProfileOnly,
            RetryPolicy.RetryTelemetry.NONE,
            stopOnThrottle
        );
    }

    @Override
    public long lengthForFooterCacheKey() throws IOException {
        return retryPolicy.execute(
            delegate::lengthForFooterCacheKey,
            "lengthForFooterCacheKey",
            delegate.path(),
            retryCounters::addRetryProfileOnly,
            RetryPolicy.RetryTelemetry.NONE,
            stopOnThrottle
        );
    }

    @Override
    public Instant lastModified() throws IOException {
        // See length(): metadata-op retries stay off the read-scoped registry sink (RetryTelemetry.NONE +
        // addRetryProfileOnly), but still feed the per-query profile retry count.
        return retryPolicy.execute(
            delegate::lastModified,
            "lastModified",
            delegate.path(),
            retryCounters::addRetryProfileOnly,
            RetryPolicy.RetryTelemetry.NONE,
            stopOnThrottle
        );
    }

    @Override
    public boolean exists() throws IOException {
        // See length(): metadata-op retries stay off the read-scoped registry sink (RetryTelemetry.NONE +
        // addRetryProfileOnly), but still feed the per-query profile retry count.
        return retryPolicy.execute(
            delegate::exists,
            "exists",
            delegate.path(),
            retryCounters::addRetryProfileOnly,
            RetryPolicy.RetryTelemetry.NONE,
            stopOnThrottle
        );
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
        aborted = true;
        delegate.close();
    }

    /**
     * Runs the open-retry loop with {@link #aborted} composed into the ambient cancel signal so
     * {@link RetryPolicy#execute} backoff (up to 30s throttle) wakes on {@link #close()} the same
     * way {@link ResumingInputStream} already does. Query cancel still surfaces as
     * {@link TaskCancelledException}; object close maps to {@code read aborted}.
     */
    private InputStream openWithRetry(RetryPolicy.IOSupplier<InputStream> open, String operationName) throws IOException {
        BooleanSupplier previous = StorageRetryCancellation.current();
        try {
            return StorageRetryCancellation.callWithCancellation(
                () -> aborted || (previous != null && previous.getAsBoolean()),
                () -> retryPolicy.execute(open, operationName, delegate.path(), retryCounters::addRetry, storageTelemetry, stopOnThrottle)
            );
        } catch (TaskCancelledException tce) {
            if (aborted) {
                throw new IOException("read aborted", tce);
            }
            throw tce;
        }
    }

    private InputStream openOrAbort() throws IOException {
        if (aborted) {
            throw new IOException("read aborted");
        }
        return delegate.newStream();
    }

    private InputStream openOrAbort(long position, long length) throws IOException {
        if (aborted) {
            throw new IOException("read aborted");
        }
        return delegate.newStream(position, length);
    }

    /**
     * Returns the live provider stream behind {@code stream} if it came from this class, else {@code stream}.
     * Reading the result bypasses resume, so a fault surfaces to the caller instead of sleeping through a
     * backoff and re-opening a GET for a stream about to be aborted anyway.
     */
    @Override
    public InputStream withoutResume(InputStream stream) {
        return stream instanceof ResumingInputStream resuming
            ? ResumeBypassingStorageObject.withoutResume(delegate, resuming.currentStream())
            : stream;
    }

    @Override
    public int readBytes(long position, ByteBuffer target) throws IOException {
        int savedPosition = target.position();
        return retryPolicy.execute(() -> {
            target.position(savedPosition);
            return delegate.readBytes(position, target);
        }, "readBytes", delegate.path(), retryCounters::addRetry, storageTelemetry, stopOnThrottle);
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
    public void readBytesAsync(long position, ByteBuffer target, Executor executor, ActionListener<Integer> listener) {
        ActionListener<Integer> callerListener = threadContext == null
            ? listener
            : new ContextPreservingActionListener<>(threadContext.newRestorableContext(false), listener);
        StorageObject.super.readBytesAsync(position, target, executor, callerListener);
    }

    @Override
    public Releasable startReadBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicReference<InflightSlot> inflight = new AtomicReference<>(InflightSlot.NONE);
        Supplier<ThreadContext.StoredContext> issuingContext = threadContext == null ? null : threadContext.newRestorableContext(false);
        var speculation = StorageRetryCancellation.currentSpeculation();
        SubscribableListener<Void> done = speculation == null ? null : new SubscribableListener<>();
        ActionListener<DirectReadBuffer> scoped = speculation == null
            ? listener
            : speculation.preserve(ActionListener.runBefore(listener, () -> done.onResponse(null)));
        OnceListener callerListener = new OnceListener(
            issuingContext == null ? scoped : new ContextPreservingActionListener<>(issuingContext, scoped)
        );
        readBytesAsyncWithRetry(
            position,
            length,
            factory,
            executor,
            callerListener,
            0,
            System.nanoTime(),
            0L,
            0L,
            inflight,
            cancelled,
            issuingContext
        );
        Releasable cancel = () -> {
            if (cancelled.compareAndSet(false, true)) {
                inflight.get().handle().close();
            }
        };
        if (done != null && done.isDone() == false) {
            done.addListener(ActionListener.releasing(StorageRetryCancellation.registerCancel(cancel)));
        }
        return cancel;
    }

    /**
     * Generation-tagged cancel handle. A later retry must not be overwritten by a stale
     * {@code startReadBytesAsync} return after an inline {@code onFailure} already started attempt N+1.
     */
    private record InflightSlot(int attempt, Releasable handle) {
        static final InflightSlot NONE = new InflightSlot(-1, () -> {});
    }

    private static void registerInflight(int attempt, Releasable inner, AtomicReference<InflightSlot> inflight, AtomicBoolean cancelled) {
        InflightSlot next = new InflightSlot(attempt, inner);
        while (true) {
            InflightSlot current = inflight.get();
            if (current.attempt() > attempt) {
                return;
            }
            if (inflight.compareAndSet(current, next)) {
                if (cancelled.get()) {
                    inner.close();
                }
                return;
            }
        }
    }

    private void readBytesAsyncWithRetry(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        OnceListener listener,
        int attempt,
        long startNanos,
        long accumulatedBackoffMillis,
        long admissionDeadlineNanos,
        AtomicReference<InflightSlot> inflight,
        AtomicBoolean cancelled,
        @Nullable Supplier<ThreadContext.StoredContext> issuingContext
    ) {
        if (cancelled.get() || (StorageRetryCancellation.isSpeculativeRead() && StorageRetryCancellation.isCancelled())) {
            listener.onFailure(new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE));
            return;
        }
        Releasable inner = startDelegateRead(
            position,
            length,
            factory,
            executor,
            listener,
            attempt,
            startNanos,
            accumulatedBackoffMillis,
            admissionDeadlineNanos,
            inflight,
            cancelled,
            issuingContext
        );
        registerInflight(attempt, inner, inflight, cancelled);
    }

    /**
     * First attempt uses a blocking permit wait. Retries barge ({@link ConcurrencyLimiter#tryAcquire()})
     * so the continuation never parks. A miss waits on {@link StorageObject#admissionWaitTimeoutMs()}
     * without consuming a storage retry attempt or recording retry/error metrics. The node permit
     * is not held across attempts.
     */
    private Releasable startDelegateRead(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        OnceListener listener,
        int attempt,
        long startNanos,
        long accumulatedBackoffMillis,
        long admissionDeadlineNanos,
        AtomicReference<InflightSlot> inflight,
        AtomicBoolean cancelled,
        @Nullable Supplier<ThreadContext.StoredContext> issuingContext
    ) {
        var speculation = StorageRetryCancellation.currentSpeculation();
        ActionListener<DirectReadBuffer> retryingListener = new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer result) {
                retryPolicy.notifySuccess();
                // Read succeeded; publish the cumulative backoff spent getting here (skipped when it never retried).
                retryCounters.addReadStall(accumulatedBackoffMillis);
                // Do NOT route a throw from listener.onResponse into onFailure — that would
                // trigger retry logic or double-complete the downstream listener. Propagate
                // the exception directly so the leaf (StorageObject.readBytesAsync /
                // AbstractMeteredStorageObject.deliverRead) closes the buffer once on failed handoff.
                listener.onResponse(result);
            }

            @Override
            public void onFailure(Exception e) {
                if (speculation != null && e instanceof StorageRetryCancellation.DeferredRetryException deferred) {
                    if (cancelled.get() == false && speculation.cancelled() == false) {
                        speculation.retryAfter(deferred.delayMillis(), retryScheduler, retryPolicy::nanoTime);
                    }
                    listener.onFailure(deferred.failure());
                    return;
                }
                if (cancelled.get() || (speculation != null && speculation.cancelled())) {
                    listener.onFailure(e);
                    return;
                }
                if (e instanceof ConcurrencyLimiter.PermitMissException miss) {
                    scheduleAdmissionRetry(
                        miss,
                        position,
                        length,
                        factory,
                        executor,
                        listener,
                        attempt,
                        startNanos,
                        accumulatedBackoffMillis,
                        admissionDeadlineNanos,
                        inflight,
                        cancelled,
                        issuingContext
                    );
                    return;
                }
                // One shared decision point (classify, budget, backoff) for every driver. The delegate has
                // already released its DirectReadBuffer on the failure path, so a retry simply allocates a
                // fresh one via the factory on the next attempt — nothing to release here.
                RetryPolicy.RetryDecision decision = retryPolicy.decide(e, attempt, startNanos, stopOnThrottle);
                if (decision.retry() == false) {
                    // Terminal give-up on the async path: mirror the sync driver's telemetry.
                    recordTerminalFailure(e, accumulatedBackoffMillis);
                    listener.onFailure(e);
                    return;
                }
                if (speculation != null) {
                    speculation.retryAfter(decision.delayMillis(), retryScheduler, retryPolicy::nanoTime);
                    listener.onFailure(e);
                    return;
                }
                retryCounters.addRetry();
                logger.debug(
                    "retrying async read for [{}] (attempt [{}], delay [{}]ms): [{}]",
                    delegate.path(),
                    attempt + 1,
                    decision.delayMillis(),
                    e.getMessage()
                );
                // Reschedule the retry as a continuation rather than sleeping: the backoff is honored by the
                // scheduler's timer, not by parking this (general-pool) thread on Thread.sleep for the delay.
                // Tripwire: if the scheduler is torn down mid-backoff the queued continuation is silently dropped
                // and the listener never completes. Benign only because that happens solely at node shutdown,
                // which abandons (not awaits) query futures and reclaims all state on JVM exit. Revisit if
                // graceful query drain is ever added — a stranded listener would then stall shutdown.
                // Fresh storage attempt: reset the admission deadline so this hop gets a full permit wait.
                try {
                    Runnable retry = () -> runUnder(
                        issuingContext,
                        () -> readBytesAsyncWithRetry(
                            position,
                            length,
                            factory,
                            executor,
                            listener,
                            attempt + 1,
                            startNanos,
                            accumulatedBackoffMillis + decision.delayMillis(),
                            0L,
                            inflight,
                            cancelled,
                            issuingContext
                        )
                    );
                    retryScheduler.schedule(retry, decision.delayMillis(), executor);
                } catch (Exception rejected) {
                    if (listener.isTerminal()) {
                        throw rejected;
                    }
                    // Scheduler/executor refused the continuation. Surface the refusal (429); record the store
                    // fault that was being retried. Do not initCause the store fault onto the refusal: query
                    // error_type walks cause and would then disagree with the 429.
                    completeWithRefusal(rejected, e, accumulatedBackoffMillis, listener);
                }
            }
        };
        return delegate.startReadBytesAsync(position, length, factory, executor, retryingListener, attempt > 0);
    }

    /**
     * Barge missed the node permit. Wait on {@link StorageObject#admissionWaitTimeoutMs()} with the
     * same attempt number; do not count a storage retry. Deadline 0 means this is the first miss of
     * the hop and starts the clock.
     */
    private void scheduleAdmissionRetry(
        ConcurrencyLimiter.PermitMissException miss,
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        OnceListener listener,
        int attempt,
        long startNanos,
        long accumulatedBackoffMillis,
        long admissionDeadlineNanos,
        AtomicReference<InflightSlot> inflight,
        AtomicBoolean cancelled,
        @Nullable Supplier<ThreadContext.StoredContext> issuingContext
    ) {
        long now = retryPolicy.nanoTime();
        long deadline = admissionDeadlineNanos != 0L
            ? admissionDeadlineNanos
            : now + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, delegate.admissionWaitTimeoutMs()));
        long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - now);
        if (remainingMs <= 0L) {
            ExternalUnavailableException timedOut = miss.toUnavailable();
            recordTerminalFailure(timedOut, accumulatedBackoffMillis);
            listener.onFailure(timedOut);
            return;
        }
        long delay = retryPolicy.delayMillis(0);
        if (delay <= 0L) {
            delay = 1L;
        }
        delay = Math.min(delay, remainingMs);
        logger.debug("waiting for concurrency permit for [{}] (delay [{}]ms, remaining [{}]ms)", delegate.path(), delay, remainingMs);
        try {
            retryScheduler.schedule(
                () -> runUnder(
                    issuingContext,
                    () -> readBytesAsyncWithRetry(
                        position,
                        length,
                        factory,
                        executor,
                        listener,
                        attempt,
                        startNanos,
                        accumulatedBackoffMillis,
                        deadline,
                        inflight,
                        cancelled,
                        issuingContext
                    )
                ),
                delay,
                executor
            );
        } catch (Exception rejected) {
            if (listener.isTerminal()) {
                throw rejected;
            }
            completeWithRefusal(rejected, miss, accumulatedBackoffMillis, listener);
        }
    }

    private static final class OnceListener implements ActionListener<DirectReadBuffer> {
        private final ActionListener<DirectReadBuffer> delegate;
        private final AtomicBoolean terminal = new AtomicBoolean();

        private OnceListener(ActionListener<DirectReadBuffer> delegate) {
            this.delegate = delegate;
        }

        boolean isTerminal() {
            return terminal.get();
        }

        @Override
        public void onResponse(DirectReadBuffer result) {
            if (terminal.compareAndSet(false, true)) {
                delegate.onResponse(result);
            } else {
                result.close();
            }
        }

        @Override
        public void onFailure(Exception e) {
            if (terminal.compareAndSet(false, true)) {
                delegate.onFailure(e);
            }
        }
    }

    private static void runUnder(@Nullable Supplier<ThreadContext.StoredContext> issuingContext, Runnable command) {
        if (issuingContext == null) {
            command.run();
            return;
        }
        try (ThreadContext.StoredContext ignored = issuingContext.get()) {
            command.run();
        }
    }

    /**
     * Completes a refused continuation: record {@code recorded} (what was failing), surface {@code surface}
     * (why retrying stopped), and attach the recorded type as suppressed when it already carries a status.
     * A permit miss is typed as {@link Condition#LOCAL_CAPACITY} first so classify keeps it and
     * {@code storage.errors} does not move.
     */
    private void completeWithRefusal(
        Exception surface,
        Exception recorded,
        long accumulatedBackoffMillis,
        ActionListener<DirectReadBuffer> listener
    ) {
        Exception toRecord = recorded instanceof ConcurrencyLimiter.PermitMissException miss ? miss.toUnavailable() : recorded;
        recordTerminalFailure(toRecord, accumulatedBackoffMillis);
        listener.onFailure(ExternalFailures.attachRecorded(surface, toRecord));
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
        return delegate.metrics().add(retryCounters.snapshot());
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
        // Requests/bytes are counted on the delegate; retries on this decorator's own counter. Attach
        // the sink to both so each event is published once (mirrors how metrics() merges the two).
        delegate.attachMetrics(metrics, scheme);
        retryCounters.attach(metrics, scheme);
    }

    /**
     * Wraps a range read so a transient transport fault <em>during</em> the read re-opens the remaining byte
     * range and resumes, instead of failing the whole read. Resume is byte-exact: {@code delivered} tracks
     * bytes already handed to the caller, so a re-open requests {@code [position + delivered, end]} and no
     * byte is delivered twice or skipped. A clean {@code -1} short of the expected byte count is treated
     * as a truncated body and resumed like a thrown transport fault; a re-open that observes a different
     * generation or object size fails with {@link ExternalObjectChangedException} rather than splicing
     * bytes. Whether a
     * fault is retryable, the backoff, and the total-time budget all come from the same {@link RetryPolicy}
     * used for opens; a non-retryable fault or an exhausted budget propagates unchanged. Reading raw object
     * bytes, a failure here is almost always transport (parsing happens above this stream); a rare
     * data-integrity error misclassified as transient simply re-trips and fails within the bounded budget.
     * <p>
     * Single-threaded by contract: one consumer reads one stream. {@link #close()} sets {@link #aborted}
     * then closes the live underlying stream so a typed transient abort cannot re-open a new GET.
     */
    private final class ResumingInputStream extends InputStream {
        private final long position;
        private final long length;
        // Volatile: the reader thread re-assigns this on resume while {@link #close()} reads it (via
        // currentStream()) from the operator/cancel thread, so close must see the live stream, not a stale ref.
        private volatile InputStream current;
        /** Set by {@link #close()} before the inner close; {@link #reopenOrThrow} must not {@code newStream}. */
        private final AtomicBoolean aborted = new AtomicBoolean();
        @Nullable
        private final Releasable unregisterAbort;

        private boolean isAborted() {
            return aborted.get() || RetryableStorageObject.this.aborted;
        }

        private long delivered = 0;
        /**
         * The provider's generation pin ({@link StorageObject#contentGeneration()}) as of the first open.
         * A successful re-open proves the generation is unchanged because the provider either sends this
         * as a request condition or validates the response generation. {@code null} when the provider
         * could not pin (for example, GCS with metadata access denied); the check below then refuses to
         * adopt a pin that only materializes after bytes were delivered, which is the one case where an
         * unpinned re-open could splice.
         */
        private String pinnedGeneration;
        /** {@link StorageObject#knownLength()} at the first open; {@link #READ_TO_END} if unknown. */
        private long pinnedKnownLength;
        /**
         * Start of the current progress window. Tumbling: when the duration budget elapses with enough
         * bytes, this resets so a fast burst does not excuse a later drip. Independent of
         * {@link #episodeStartNanos}, which still resets on any progress for retry-budget accounting.
         */
        private long windowStartNanos;
        /** Bytes delivered in the current {@link #windowStartNanos} window. */
        private long bytesInWindow;
        /**
         * Set just before a progress-floor give-up. {@link ExternalUnavailableException} is otherwise
         * always treated as transient; this flag keeps the give-up terminal even if a later refactor
         * catches it on the resume path.
         */
        private boolean belowProgressFloor;

        ResumingInputStream(RetryPolicy.IOSupplier<InputStream> open, String operation, long position, long length) throws IOException {
            this.position = position;
            this.length = length;
            unregisterAbort = StorageRetryCancellation.isSpeculativeRead()
                ? StorageRetryCancellation.registerCancel(this::abortSpeculation)
                : null;
            boolean opened = false;
            try {
                adoptStream(openWithRetry(open, operation));
                this.pinnedGeneration = delegate.contentGeneration();
                this.pinnedKnownLength = delegate.knownLength();
                this.windowStartNanos = retryPolicy.nanoTime();
                opened = true;
            } finally {
                if (opened == false) {
                    close();
                }
            }
        }

        private void abortSpeculation() {
            // Drop the active GET (including a blocked open) before closing the stream and returning its permit.
            try (Closeable ignored = this::closeCurrent) {
                RetryableStorageObject.this.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        // Consecutive re-opens since the last byte of progress, and when that "stuck" episode began.
        // Both reset whenever a read delivers bytes: a stream that keeps making progress (even if it drops
        // repeatedly) is not stuck and completes; only a stream stuck at the same offset exhausts the budget.
        private int failuresSinceProgress = 0;
        private long episodeStartNanos = 0;
        // Backstop independent of progress: a single range read that re-opens this many times — even while
        // delivering a trickle of bytes each time — is treated as failed, bounding the degenerate slow-drip
        // case that the per-episode budget alone would let loop. A genuine range read never approaches this.
        private int totalResumes = 0;

        InputStream currentStream() {
            return current;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int n = read(one, 0, 1);
            return n == -1 ? -1 : (one[0] & 0xFF);
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            while (true) {
                if (isAborted()) {
                    throw new IOException("read aborted");
                }
                final int n;
                try {
                    n = current.read(b, off, len);
                } catch (IOException | ExternalUnavailableException e) {
                    // A raw transport fault surfaces as an IOException; a provider's typing wrapper re-types a
                    // mid-read status fault as the unchecked ExternalUnavailableException. Both drive a resume.
                    reopenOrThrow(e);
                    continue;
                }
                if (isAborted()) {
                    throw new IOException("read aborted");
                }
                if (n > 0) {
                    delivered += n;
                    bytesInWindow += n;
                    // Progress give-up is terminal: it must not be caught as a resume-able fault, or a
                    // 1-byte trickle would reset the episode clock and loop. Fail the logical read instead.
                    failIfBelowProgressFloor();
                    failuresSinceProgress = 0;
                    episodeStartNanos = 0;
                    return n;
                }
                if (n < 0 && isPrematureEof()) {
                    ExternalUnavailableException peof = new ExternalUnavailableException(
                        Condition.STORE_UNAVAILABLE,
                        delegate.path(),
                        "",
                        "",
                        false,
                        0L
                    );
                    peof.setDetail("premature end after " + delivered + " of " + expectedCount() + " bytes");
                    reopenOrThrow(peof);
                    continue;
                }
                return n;
            }
        }

        /**
         * Once the current window has lasted the policy duration budget, require
         * {@link #MIN_PROGRESS_BYTES_PER_SEC} over <em>that window</em>. Idle timeouts still handle a
         * silent body; this catches a drip those timers reset on. A window that clears the floor
         * tumbles so later drips cannot ride an earlier burst.
         */
        private void failIfBelowProgressFloor() {
            long budgetMs = retryPolicy.maxTotalDurationMs();
            if (budgetMs <= 0) {
                return;
            }
            long elapsedMs = (retryPolicy.nanoTime() - windowStartNanos) / 1_000_000L;
            if (elapsedMs < budgetMs) {
                return;
            }
            long minBytes = minBytesForWindow(budgetMs);
            if (bytesInWindow >= minBytes) {
                windowStartNanos = retryPolicy.nanoTime();
                bytesInWindow = 0;
                return;
            }
            logger.warn(
                "giving up read of [{}] at byte [{}]: [{}] bytes in [{}] ms window is below [{}] B/s progress floor",
                delegate.path(),
                position + delivered,
                bytesInWindow,
                elapsedMs,
                MIN_PROGRESS_BYTES_PER_SEC
            );
            belowProgressFloor = true;
            ExternalUnavailableException belowFloor = new ExternalUnavailableException(
                Condition.STORE_UNAVAILABLE,
                delegate.path(),
                "",
                "",
                false,
                0L
            );
            belowFloor.setDetail(
                "below progress floor at byte " + (position + delivered) + ": " + bytesInWindow + " bytes in " + elapsedMs + " ms"
            );
            throw belowFloor;
        }

        private static long minBytesForWindow(long windowMs) {
            if (windowMs <= 0) {
                return 0L;
            }
            if (windowMs > Long.MAX_VALUE / MIN_PROGRESS_BYTES_PER_SEC) {
                return Long.MAX_VALUE;
            }
            return MIN_PROGRESS_BYTES_PER_SEC * windowMs / 1000L;
        }

        private void reopenOrThrow(Exception e) throws IOException {
            throwIfAborted(e);
            if (belowProgressFloor) {
                throw rethrow(e);
            }
            if (totalResumes >= MAX_TOTAL_RESUMES) {
                throw rethrow(e);
            }
            if (episodeStartNanos == 0) {
                episodeStartNanos = System.nanoTime();
            }
            // One shared decision: classify, apply the per-episode budget (failuresSinceProgress, which resets on
            // byte progress), feed adaptive backoff on a throttle, and check the episode time budget.
            RetryPolicy.RetryDecision decision = retryPolicy.decide(e, failuresSinceProgress, episodeStartNanos, stopOnThrottle);
            if (decision.retry() == false) {
                throw rethrow(e);
            }
            closeQuietly(current); // abort, not drain: a small unread S3 tail would otherwise block resume/cancel
            // abortStream sets aborted on another thread (parse close). Sleep and RetryPolicy.execute
            // only poll StorageRetryCancellation; they would ignore aborted and sit out a 30s throttle
            // hop. Nest abort into the ambient cancel signal so both sleeps see it. Compose with any
            // producer cancel scope already on this thread. No join, no pool interrupt.
            BooleanSupplier previous = StorageRetryCancellation.current();
            try {
                StorageRetryCancellation.runWithCancellation(() -> aborted.get() || (previous != null && previous.getAsBoolean()), () -> {
                    try {
                        StorageRetryCancellation.sleepWithCancellationChecks(decision.delayMillis());
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new IOException("interrupted while waiting to resume read of [" + delegate.path().objectName() + "]", ie);
                    }
                    throwIfAborted(e);
                    long resumeFrom = position + delivered;
                    // Re-open the undelivered tail THROUGH the open-retry loop, so a transient failure to
                    // re-open the range (not just to read it) is itself retried. A plain IOException inside
                    // execute is not retryable, so an abort mid-open does not burn the open-retry budget.
                    if (length == READ_TO_END) {
                        // Open-ended (to-EOF) mode: re-open [resumeFrom, end] as an open-ended range; the
                        // underlying stream's EOF marks completion. If the fault landed exactly at EOF, the
                        // provider answers the past-the-end open-ended read with an empty stream.
                        adoptStream(openResumeAdmitted(resumeFrom, READ_TO_END, "newStream(resume-open)"));
                    } else {
                        long remaining = length - delivered;
                        // If everything was delivered, an empty stream is EOF.
                        adoptStream(
                            remaining > 0 ? openResumeAdmitted(resumeFrom, remaining, "newStream(resume)") : InputStream.nullInputStream()
                        );
                    }
                    retryCounters.addRetry();
                    failuresSinceProgress++;
                    totalResumes++;
                    logger.debug(
                        "resuming read of [{}] from byte [{}] after transient fault (attempt [{}]): [{}]",
                        delegate.path(),
                        resumeFrom,
                        failuresSinceProgress,
                        e.getMessage()
                    );
                    ensureGenerationConsistent();
                });
            } catch (TaskCancelledException tce) {
                if (aborted.get()) {
                    throw new IOException("read aborted", tce);
                }
                throw tce;
            }
        }

        /**
         * Resume re-open: barge ({@link ConcurrencyLimiter#tryAcquire()}) then poll until a permit
         * or {@link StorageObject#admissionWaitTimeoutMs()}. The poll lives inside one
         * {@link RetryPolicy#execute} supplier so a 503 whose retry then misses the permit cannot
         * restart execute at attempt 0 and keep issuing GETs until the admission clock.
         * {@link ConcurrencyLimiter.PermitMissException} is not an
         * {@link ExternalUnavailableException}, so {@code decide} will not retry it as a store fault.
         * <p>
         * Sync analogue of {@link #scheduleAdmissionRetry}, not an async ticket. Resume runs inside
         * {@link InputStream#read}; there is no listener to hop onto {@code retryScheduler} without
         * still occupying this reader thread. {@link ConcurrencyLimiter#acquireAsync}{@code .join()}
         * is not used: the grant forks onto {@code esql_external_io}, the same pool the segmentator
         * already holds, so a pool of join-waiters would deadlock. Barge skips the fair queue;
         * the poll still pins this thread up to the admission timeout, cancellable each
         * {@link StorageRetryCancellation#POLL_INTERVAL_MS}.
         */
        private InputStream openResumeAdmitted(long resumeFrom, long resumeLength, String operationName) throws IOException {
            long timeoutMs = Math.max(1L, delegate.admissionWaitTimeoutMs());
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            try {
                return retryPolicy.execute(
                    () -> openResumeOnce(resumeFrom, resumeLength, deadlineNanos),
                    operationName,
                    delegate.path(),
                    retryCounters::addRetry,
                    storageTelemetry,
                    stopOnThrottle
                );
            } catch (UncheckedIOException uio) {
                if (uio.getCause() instanceof IOException io) {
                    throw io;
                }
                throw uio;
            } catch (ConcurrencyLimiter.PermitMissException miss) {
                ExternalUnavailableException timedOut = miss.toUnavailable();
                recordTerminalFailure(timedOut, 0L);
                throw timedOut;
            }
        }

        /**
         * One execute attempt: barge, poll on miss, GET only after a permit. Admission timeout
         * throws {@link ConcurrencyLimiter.PermitMissException} so execute does not treat it as a
         * retryable store fault. Abort/interrupt wrap as {@link UncheckedIOException} so
         * execute does not retry them as {@link IOException}.
         */
        private InputStream openResumeOnce(long resumeFrom, long resumeLength, long deadlineNanos) throws IOException {
            while (true) {
                if (isAborted()) {
                    throw new UncheckedIOException(new IOException("read aborted"));
                }
                try {
                    return StoragePermitBarge.call(() -> delegate.newStream(resumeFrom, resumeLength));
                } catch (ConcurrencyLimiter.PermitMissException miss) {
                    if (isAborted()) {
                        throw new UncheckedIOException(new IOException("read aborted"));
                    }
                    if (System.nanoTime() >= deadlineNanos) {
                        throw miss;
                    }
                    long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
                    try {
                        StorageRetryCancellation.sleepWithCancellationChecks(
                            Math.min(StorageRetryCancellation.POLL_INTERVAL_MS, remainingMs)
                        );
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new UncheckedIOException(
                            new IOException(
                                "interrupted while waiting for a concurrency permit to resume read of ["
                                    + delegate.path().objectName()
                                    + "]",
                                ie
                            )
                        );
                    }
                    if (isAborted()) {
                        throw new UncheckedIOException(new IOException("read aborted"));
                    }
                }
            }
        }

        private void adoptStream(InputStream opened) throws IOException {
            synchronized (this) {
                if (isAborted() == false) {
                    current = opened;
                    return;
                }
            }
            opened.close();
            throw new IOException("read aborted");
        }

        private void throwIfAborted(Exception cause) throws IOException {
            if (isAborted()) {
                throw rethrow(cause);
            }
        }

        /**
         * Bytes this stream still owes the caller. {@link StorageObject#READ_TO_END} when the expected
         * count is unknown (open-ended read with no cached object size) — a clean {@code -1} is then
         * trusted as EOF. A non-positive remaining count is real EOF (open-ended resume at/after the
         * end of the object).
         */
        private long expectedCount() {
            long known = pinnedKnownLength != READ_TO_END ? pinnedKnownLength : delegate.knownLength();
            if (length != READ_TO_END) {
                // A closed range past a short object delivers the tail, not the requested count. S3 and
                // local files do that; treating the shortfall as a premature end retries until the budget dies.
                if (known != READ_TO_END) {
                    long remaining = known - position;
                    if (remaining < length) {
                        return Math.max(0L, remaining);
                    }
                }
                return length;
            }
            if (known == READ_TO_END) {
                return READ_TO_END;
            }
            long remaining = known - position;
            return remaining < 0 ? 0 : remaining;
        }

        private boolean isPrematureEof() {
            long expected = expectedCount();
            return expected != READ_TO_END && delivered < expected;
        }

        /**
         * Backstop for the case the provider's pin cannot cover. When the provider is pinned, the
         * re-open either carried If-Match / generationMatch or had its response generation validated,
         * so a rewrite surfaces as {@link ExternalObjectChangedException} from the provider and there is
         * nothing left to compare.
         * When it is <em>not</em> pinned, a pin that materializes only after bytes were delivered is a
         * generation this stream cannot attribute to its earlier bytes — adopting it would splice — and a
         * changed object size is the same story with no generation at all.
         */
        private void ensureGenerationConsistent() {
            String observed = delegate.contentGeneration();
            if (pinnedGeneration == null) {
                if (observed != null && delivered > 0) {
                    throw new ExternalObjectChangedException(delegate.path());
                }
                pinnedGeneration = observed;
            } else if (observed != null && pinnedGeneration.equals(observed) == false) {
                // Providers set the pin once, so this is unreachable today; kept as an assertion of that
                // invariant rather than as a silent splice if a provider ever moves its pin.
                throw new ExternalObjectChangedException(delegate.path());
            }
            long observedLength = delegate.knownLength();
            if (pinnedKnownLength == READ_TO_END) {
                pinnedKnownLength = observedLength;
            } else if (observedLength != READ_TO_END && observedLength != pinnedKnownLength) {
                throw new ExternalObjectChangedException(delegate.path());
            }
        }

        @Override
        public int available() throws IOException {
            return current.available();
        }

        @Override
        public void close() throws IOException {
            try {
                closeCurrent();
            } finally {
                if (unregisterAbort != null) {
                    unregisterAbort.close();
                }
            }
        }

        private void closeCurrent() throws IOException {
            final InputStream stream;
            synchronized (this) {
                if (aborted.compareAndSet(false, true) == false) {
                    return;
                }
                stream = current;
            }
            if (stream != null) {
                stream.close();
            }
        }

        private void closeQuietly(InputStream in) {
            // Best-effort discard before re-opening a fresh range. abortStream, not close(): S3 close()
            // drains a small unread tail and would park cancel before the abort-aware backoff. Swallow
            // checked and unchecked failures (e.g. the AWS SDK's AbortedException) so a noisy abort
            // never masks the resume.
            try {
                delegate.abortStream(in);
            } catch (Exception e) {
                // continue to resume
            }
        }

        /**
         * Rethrows the caught fault preserving its type, on the give-up path. The resume loop only ever catches an
         * {@link IOException} (raw transport) or the unchecked {@link ExternalUnavailableException} (a typed status
         * fault), so the cast is safe. Declares a return type so callers can write {@code throw rethrow(e)} and the
         * compiler sees an exit.
         */
        private static RuntimeException rethrow(Exception e) throws IOException {
            if (e instanceof IOException io) {
                throw io;
            }
            return (RuntimeException) e;
        }
    }
}
