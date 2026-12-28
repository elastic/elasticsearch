/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.SuppressedFailures;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.datasources.cache.StripeStatsStaging;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderStatus;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.ToLongFunction;

/**
 * Thread-safe buffer for async external source data.
 * Modeled after {@link org.elasticsearch.compute.operator.exchange.ExchangeBuffer}.
 *
 * This buffer provides:
 * - Thread-safe page queue for cross-thread communication
 * - Byte-based backpressure control proportional to actual memory usage
 * - Notification via {@link SubscribableListener} when data becomes available
 * - Lifecycle management (finished state tracking)
 */
public final class AsyncExternalSourceBuffer {

    private static final Logger logger = LogManager.getLogger(AsyncExternalSourceBuffer.class);

    /**
     * Default byte limit for the buffer, preserving the original "10 normal-sized pages" intent.
     */
    public static final long DEFAULT_MAX_BUFFER_BYTES = 10L * Operator.TARGET_PAGE_SIZE;

    /**
     * Published bytes_read view: committed total plus, while {@code object} is tracked, the live
     * delta on that object's metrics. One volatile write replaces the record; overlapping
     * read-then-publish calls can lose an update, so production writers must not overlap.
     */
    private record BytesView(long committed, long baseline, @Nullable StorageObject object) {}

    private final Queue<Page> queue = new ConcurrentLinkedQueue<>();
    // uses a separate counter for size for CAS; and ConcurrentLinkedQueue#size is not a constant time operation.
    private final AtomicInteger queueSize = new AtomicInteger();
    private final AtomicLong bytesInBuffer = new AtomicLong();
    private final long maxBufferBytes;

    private final Object notEmptyLock = new Object();
    private SubscribableListener<Void> notEmptyFuture = null;

    private final Object notFullLock = new Object();
    private SubscribableListener<Void> notFullFuture = null;

    /**
     * The producer's current park on a signal this buffer does not own (the iterator's
     * {@code waitForReady()}), so {@link #finish} / {@link #onFailure} can end it. See
     * {@link #waitForReadyOrFinished}. One slot suffices: a buffer has one producer, and a producer
     * only parks again after it resumed from the previous park, so a replaced park is always done.
     */
    private final AtomicReference<SubscribableListener<Void>> parkedProducer = new AtomicReference<>();

    private final SubscribableListener<Void> completionFuture = new SubscribableListener<>();

    private static final int OPEN = 0;
    private static final int FINISHED = 1;
    /** Finished by {@link #stop()} while the producer was still running. */
    private static final int STOPPED = 2;
    /** {@link #OPEN} until the first finish or failure, which also records how it ended. See {@link #noMoreInputs()}. */
    private final AtomicInteger inputState = new AtomicInteger(OPEN);
    private final Object failureLock = new Object();
    private volatile Throwable failure = null;
    /** Raw (pre-classify) first failure, kept for same-instance deduplication in {@link #onFailure}. */
    private volatile Throwable rawFirstFailure = null;

    /**
     * Set when a live producer is cut by a hard stop — i.e. {@link #finish(boolean) finish(true)} performs the
     * running→finishing transition (task cancel / async DELETE tearing the operator down, or a LIMIT teardown
     * closing the source while the producer is still reading). Unlike {@link #noMoreInputs}, this is <em>not</em>
     * set by async STOP ({@code finish(false)}, which keeps buffered pages for a partial response) nor by natural
     * EOF (where the producer's own {@code finish(false)} wins the transition, so the driver's later
     * {@code finish(true)} on close no longer transitions). It is consulted as the ambient
     * {@link StorageRetryCancellation} signal installed around the runtime producer read so an in-flight storage
     * retry/throttle backoff aborts promptly instead of sleeping through its budget while the query is already
     * cancelled. See {@link StorageRetryCancellation} for why STOP must not trip this, and for the
     * degenerate-query case this does <em>not</em> fix: a read wedged in a genuinely uncancellable operation off
     * the scoped thread (a parallel-parse worker, a native reader) still unwinds only on its own timeout, so the
     * driver's completion and final resource release wait for it even though the task is already marked cancelled.
     * A producer that is <em>parked</em> (not blocked) on the iterator's readiness is a different case: it is
     * woken by {@link #waitForReadyOrFinished} on any finish, STOP included, and exits between pages.
     */
    private volatile boolean readCancelled = false;

    /**
     * Per-file captured source metadata contributions, populated by the background reader thread as
     * iterators close. Each path's value is a list of flat {@code _stats.*} maps — one per stripe for
     * parallel parsing, once {@link StripeStatsStaging} has joined the pieces the chunks saw of it, one per
     * split for macro-splits, one for whole-file reads. The coordinator merges them via
     * {@code SourceStatisticsSerializer.mergeStatistics} before enriching the {@code SchemaCacheEntry}.
     */
    private final ConcurrentMap<String, List<Map<String, Object>>> capturedSourceMetadata = new ConcurrentHashMap<>();
    private volatile Map<String, List<Map<String, Object>>> cachedMetadataSnapshot = Map.of();
    private volatile int cachedMetadataPathCount = 0;
    /** Provenance keys per path, stamped on the final snapshot's contributions; see {@link #statsProvenance}. */
    private volatile Function<String, Map<String, Object>> statsProvenance = path -> Map.of();

    /**
     * Client-visible warnings recorded by the background reader path — both genuine partial-results
     * signals (currently a streaming {@code external_max_record_size} truncation under a non-strict
     * {@code error_mode}, see {@code StreamingParallelParsingCoordinator}) and per-record
     * skip/null-fill warnings relayed from format-reader {@code SkipWarnings} sinks (see
     * {@code FormatReadContext#informationalWarningSink()} / {@code RangeReadContext#informationalWarningSink()}),
     * which do not necessarily imply a dropped record. See {@link #recordWarning} vs {@link
     * #recordInformationalWarning}. Producer / parse-worker threads append here off the driver thread;
     * {@link AsyncExternalSourceOperator#close()} drains them into the driver's
     * {@link org.elasticsearch.compute.operator.DriverContext} sink, which {@code DriverCompletionInfo} carries back
     * from whatever node ran the scan for the coordinator to re-emit. Depositing from the forked worker thread
     * directly is not an option: that thread's sink is not this driver's, and the {@code ThreadContext} alternative
     * only reaches the client when the scan happens to run on the coordinator.
     */
    private final Queue<String> pendingWarnings = new ConcurrentLinkedQueue<>();

    /**
     * Cap on informational warning lines a single query may emit via {@link #recordInformationalWarning}
     * across every concurrently-parsed segment/chunk. Each {@code SkipWarnings} instance already caps its
     * own detail count at {@link SkipWarnings#MAX_ADDED_WARNINGS}, but that cap is per reader instance, not
     * per query — a parallel or macro-split read constructs one instance per chunk/segment, so without a
     * cap here a single read could add far more than that to {@link #pendingWarnings}, multiplying response
     * header count by chunk/segment count. The {@code +2} mirrors the 1 summary + 1 overflow line a single
     * {@code SkipWarnings} instance adds around its own cap.
     */
    private static final int MAX_INFORMATIONAL_WARNINGS = SkipWarnings.MAX_ADDED_WARNINGS + 2;

    // Each caller gets a unique count, so exactly one caller ever sees count == MAX_INFORMATIONAL_WARNINGS
    // and adds the overflow line — no separate overflow flag needed.
    private final AtomicInteger informationalWarningsAdded = new AtomicInteger();

    /**
     * Set when the background reader path drops data under a lenient policy — currently a streaming
     * {@code external_max_record_size} truncation under a non-strict {@code error_mode}. Surfaced through the
     * operator's {@code Status} into {@link org.elasticsearch.compute.operator.DriverCompletionInfo} so the
     * coordinator can flip the response's {@code is_partial} flag (the structured counterpart of the
     * client-visible {@link #pendingWarnings} message). {@code volatile}: written on the parse-worker thread,
     * read on the driver thread when building status.
     */
    private volatile boolean partial = false;

    private volatile FormatReaderStatus formatReaderStatus = null;
    private final ExternalReadCounters readCounters = new ExternalReadCounters();
    private volatile BytesView bytesView = new BytesView(0L, 0L, null);
    private final LongAdder requestCount = new LongAdder();
    private final LongAdder retryCount = new LongAdder();
    private volatile long requestBaseline;
    private volatile long retryBaseline;
    private volatile int splitsTotal = 0;
    private final AtomicInteger splitsProcessed = new AtomicInteger();
    private volatile int currentSplit = 0;

    public AsyncExternalSourceBuffer(long maxBufferBytes) {
        if (maxBufferBytes < 1) {
            throw new IllegalArgumentException("max_buffer_bytes must be at least one; got=" + maxBufferBytes);
        }
        this.maxBufferBytes = maxBufferBytes;
    }

    /**
     * Sets the provenance keys (source identity, object version) every contribution for a path carries back to the
     * coordinator. Stamped here rather than by each producer, so every kind (whole-file, stripe, poison) gets it.
     */
    void statsProvenance(Function<String, Map<String, Object>> statsProvenance) {
        this.statsProvenance = statsProvenance;
    }

    /** The mutable per-file capture sink shared with the iterator wrapping. */
    public ConcurrentMap<String, List<Map<String, Object>>> capturedSourceMetadataSink() {
        return capturedSourceMetadata;
    }

    /**
     * Records a client-visible partial-results warning to be re-emitted on the driver thread when the
     * operator closes, and flips {@link #partial}. Thread-safe: called from the background reader /
     * parse-worker thread.
     * <p>
     * This sink is wired exclusively to the lenient {@code external_max_record_size} truncation path (see
     * {@code StreamingParallelParsingCoordinator#emitTruncationWarning}): a recorded warning here
     * always means the read returned fewer records than the source held. Per-record {@code SkipWarnings}
     * warnings (row skipped or field null-filled under a lenient {@code ErrorPolicy}) must use
     * {@link #recordInformationalWarning} instead — not because a skipped row is never a "real" partial
     * result, but because {@link #partial} has never tracked that case (this predates warning-sink
     * relaying entirely: on the driver thread such warnings always emitted straight to
     * {@link org.elasticsearch.common.logging.HeaderWarning} without touching this flag). Overloading
     * {@link #partial}'s meaning to also cover {@code SKIP_ROW} drops is a separate, pre-existing
     * question and out of scope here.
     */
    public void recordWarning(String warning) {
        pendingWarnings.add(warning);
        partial = true;
    }

    /**
     * Records a client-visible warning to be re-emitted on the driver thread when the operator closes,
     * without affecting {@link #partial}. Thread-safe: called from the background reader / parse-worker
     * thread.
     * <p>
     * Use this for warnings relayed from format-reader {@code SkipWarnings} sinks (see {@code
     * FormatReadContext#informationalWarningSink()} / {@code RangeReadContext#informationalWarningSink()})
     * — e.g. CSV/NDJSON per-record skip/null-fill handling or Parquet on-disk/planner type mismatches.
     * These warnings never flip {@link #partial} ({@link #partial} tracks only the {@code external_max_record_size}
     * truncation, not per-record null-fills); this method relays them so they are re-emitted on the driver
     * thread rather than lost on a background reader thread, without changing what they signal. See
     * {@link #recordWarning} for the one warning that maps to {@link #partial}.
     * <p>
     * Each {@code SkipWarnings} instance caps its own per-event details at
     * {@code SkipWarnings.MAX_ADDED_WARNINGS} (20), but that cap is per reader instance, not per query:
     * a parallel or macro-split read constructs one {@code SkipWarnings} per chunk/segment. This method
     * applies {@link #MAX_INFORMATIONAL_WARNINGS} as a single cap across every caller so that a read
     * split into many chunks/segments cannot multiply {@link #pendingWarnings}'s size by chunk/segment
     * count — otherwise a large enough split count can grow response headers past what the client (or
     * an intermediate proxy) is willing to accept.
     * <p>
     * That cap bounds a single driver's contribution, because one buffer is created per driver. To bound
     * the channel per source per node rather than only per driver (a multi-file glob or macro-split read
     * fans across parallel drivers, each with its own buffer), {@code AsyncExternalSourceOperatorFactory}
     * additionally gates every informational sink through one shared {@code InformationalWarningBudget}
     * before it reaches this method; the per-source and per-buffer bounds compose.
     */
    public void recordInformationalWarning(String warning) {
        int count = informationalWarningsAdded.incrementAndGet();
        if (count < MAX_INFORMATIONAL_WARNINGS) {
            pendingWarnings.add(warning);
        } else if (count == MAX_INFORMATIONAL_WARNINGS) {
            // The standard overflow line: the client learns that warnings were suppressed, not a second count.
            pendingWarnings.add(SkipWarnings.overflowMessage());
        }
    }

    /** Removes and returns the next recorded warning, or {@code null} if none remain. */
    public String pollWarning() {
        return pendingWarnings.poll();
    }

    /**
     * Whether the background read dropped data under a lenient policy (see {@link #partial}), or async STOP cut a
     * running producer (see {@link #stop()}). Read on the driver thread when assembling the operator {@code Status}.
     */
    public boolean isPartial() {
        return partial || inputState.get() == STOPPED;
    }

    /**
     * Returns an immutable point-in-time snapshot of the capture sink. Read by the driver thread
     * via {@link AsyncExternalSourceOperator#status()}. Returning an unmodifiable view defends
     * against downstream callers mutating the snapshot in place, which would silently lose stats
     * before they reach the coordinator's reconciler.
     * <p>
     * The snapshot is cached and rebuilt only when the number of tracked file paths grows or when
     * the buffer reaches completion. In-flight status calls during execution may therefore see a
     * slightly stale view of the per-file contribution lists (e.g. missing a later parallel-parsing
     * chunk for an already-tracked path). The final snapshot taken after {@link #finish} is always
     * rebuilt in full so {@code DriverCompletionInfo} captures all contributions.
     */
    Map<String, List<Map<String, Object>>> capturedSourceMetadataSnapshot() {
        int currentSize = capturedSourceMetadata.size();
        if (currentSize == 0) {
            return Map.of();
        }
        if (currentSize == cachedMetadataPathCount && isFinished() == false) {
            return cachedMetadataSnapshot;
        }
        // Only the final snapshot reaches DriverCompletionInfo, so only it pays for the provenance copy.
        boolean stamp = isFinished();
        HashMap<String, List<Map<String, Object>>> snapshot = new HashMap<>(currentSize);
        for (var entry : capturedSourceMetadata.entrySet()) {
            List<Map<String, Object>> list = entry.getValue();
            List<Map<String, Object>> copy;
            synchronized (list) {
                copy = List.copyOf(list);
            }
            snapshot.put(entry.getKey(), stamp ? withProvenance(copy, statsProvenance.apply(entry.getKey())) : copy);
        }
        Map<String, List<Map<String, Object>>> result = Collections.unmodifiableMap(snapshot);
        // Write snapshot before count so that a reader observing the new count via the volatile
        // read is guaranteed (by JMM happens-before) to also see the new snapshot.
        cachedMetadataSnapshot = result;
        cachedMetadataPathCount = currentSize;
        return result;
    }

    private static List<Map<String, Object>> withProvenance(List<Map<String, Object>> contributions, Map<String, Object> provenance) {
        if (provenance.isEmpty()) {
            return contributions;
        }
        List<Map<String, Object>> stamped = new ArrayList<>(contributions.size());
        for (Map<String, Object> contribution : contributions) {
            Map<String, Object> copy = new HashMap<>(contribution);
            provenance.forEach(copy::putIfAbsent); // a producer's own key wins
            stamped.add(copy);
        }
        return List.copyOf(stamped);
    }

    /**
     * Add a page to the buffer. Called by the background reader thread.
     * Always consumes {@code page}: the caller must not {@link Page#releaseBlocks()} after this
     * returns or throws. A throw after the page is queued (for example from a
     * {@link #waitForReading()} listener) does not return ownership.
     */
    public void addPage(Page page) {
        Page owned = page;
        try {
            if (failure != null) {
                // Reject the page without touching buffer state, so the trailing invariantsHold()
                // call is intentionally bypassed: nothing was mutated for it to check.
                return;
            }
            long pageBytes = page.ramBytesUsedByBlocks();
            bytesInBuffer.addAndGet(pageBytes);
            queue.add(page);
            owned = null;
            queueSize.incrementAndGet();
            // Always notify: the conditional guard on prevBytes==0 previously caused a lost-wakeup race
            // when a consumer drained and blocked on notEmptyFuture between our getAndAdd and queue.add.
            // notifyNotEmpty() is a no-op when no listener is registered, so unconditional fire is cheap.
            notifyNotEmpty();
            if (noMoreInputs()) {
                // O(N) but acceptable because it only occurs with finish(), and the queue size should be very small.
                if (queue.removeIf(p -> p == page)) {
                    page.releaseBlocks();
                    queueSize.decrementAndGet();
                    long afterRemove = bytesInBuffer.addAndGet(-pageBytes);
                    if (afterRemove < maxBufferBytes) {
                        notifyNotFull();
                    }
                    if (queueSize.get() == 0) {
                        completionFuture.onResponse(null);
                    }
                }
            }
            assert invariantsHold() : "buffer invariants violated after addPage";
        } finally {
            if (owned != null) {
                owned.releaseBlocks();
            }
        }
    }

    /**
     * Poll a page from the buffer. Called by the operator (driver thread).
     *
     * @return the next page, or {@code null} if no pages available
     */
    public Page pollPage() {
        return pollPage(null);
    }

    /**
     * Like {@link #pollPage()}, then runs {@code beforeVisibleEmpty} after the page leaves the
     * queue and before {@link #size()} drops. Outstanding-emitted can increment while
     * caught-up still sees this page in the buffer.
     */
    public Page pollPage(@Nullable Consumer<Page> beforeVisibleEmpty) {
        Page page = queue.poll();
        if (page == null) {
            signalCompletionIfDrained();
            assert invariantsHold() : "buffer invariants violated after pollPage (empty)";
            return null;
        }
        if (beforeVisibleEmpty != null) {
            beforeVisibleEmpty.accept(page);
        }
        queueSize.decrementAndGet();
        long pageBytes = page.ramBytesUsedByBlocks();
        bytesInBuffer.addAndGet(-pageBytes);
        // Always notify: the previous threshold-crossing guard could miss a crossing because the
        // producer's waitForSpace snapshot of bytesInBuffer can race with concurrent addPage calls,
        // orphaning notFullFuture. notifyNotFull() is a no-op when no listener is registered.
        notifyNotFull();
        signalCompletionIfDrained();
        assert invariantsHold() : "buffer invariants violated after pollPage";
        return page;
    }

    /**
     * Completes {@link #completionFuture} once the queue is drained and no more input is expected.
     * Safe to call repeatedly; no-ops if completion was already signaled.
     */
    private void signalCompletionIfDrained() {
        if (noMoreInputs() == false || queueSize.get() != 0 || completionFuture.isDone()) {
            return;
        }
        if (failure != null) {
            completionFuture.onFailure(new Exception(failure));
        } else {
            completionFuture.onResponse(null);
        }
    }

    private void notifyNotEmpty() {
        final SubscribableListener<Void> toNotify;
        synchronized (notEmptyLock) {
            toNotify = notEmptyFuture;
            notEmptyFuture = null;
        }
        if (toNotify != null) {
            toNotify.onResponse(null);
        }
    }

    private void notifyNotFull() {
        final SubscribableListener<Void> toNotify;
        synchronized (notFullLock) {
            toNotify = notFullFuture;
            notFullFuture = null;
        }
        if (toNotify != null) {
            toNotify.onResponse(null);
        }
    }

    /**
     * Returns a {@link SubscribableListener} that completes when the buffer has space for writing.
     * This is the method producers use for backpressure coordination: it integrates directly with
     * ES async patterns and the producer drain loops.
     *
     * @return a listener that completes when space is available, or an already-completed listener if space exists
     */
    public SubscribableListener<Void> waitForSpace() {
        if (bytesInBuffer.get() < maxBufferBytes || noMoreInputs()) {
            return SubscribableListener.newSucceeded(null);
        }
        synchronized (notFullLock) {
            if (bytesInBuffer.get() < maxBufferBytes || noMoreInputs()) {
                return SubscribableListener.newSucceeded(null);
            }
            if (notFullFuture == null) {
                notFullFuture = new SubscribableListener<>();
            }
            return notFullFuture;
        }
    }

    /**
     * Returns an {@link IsBlockedResult} that completes when the buffer has data for reading.
     * Used by operator to signal driver when waiting for data.
     */
    public IsBlockedResult waitForReading() {
        if (size() > 0 || noMoreInputs()) {
            return Operator.NOT_BLOCKED;
        }
        synchronized (notEmptyLock) {
            if (size() > 0 || noMoreInputs()) {
                return Operator.NOT_BLOCKED;
            }
            if (notEmptyFuture == null) {
                notEmptyFuture = new SubscribableListener<>();
            }
            return new IsBlockedResult(notEmptyFuture, "async external source buffer empty");
        }
    }

    /**
     * Returns a listener for the producer to park on that completes when {@code signal} does
     * <em>or</em> when this buffer is finished, whichever comes first.
     * <p>
     * The producer parks on two kinds of signal: {@link #waitForSpace()}, which this buffer owns
     * and {@link #finish} already completes, and the iterator's {@code waitForReady()}, which only
     * the iterator completes (a byte-budget ticket grant, an in-flight object-store GET settling).
     * Without this hook a cancel ({@code finish(true)} from the operator's close) could not reach a
     * producer parked on the latter: it stayed parked until the GET or ticket ended on its own and
     * only then exited on {@code noMoreInputs}, so {@code removeAsyncAction()} -- and with it the
     * driver's completion and the task's {@code is_running} -- waited on the object store rather
     * than on the cancel. Routing every park through here makes "a finished buffer wakes its
     * producer" hold regardless of which signal the producer is parked on.
     * <p>
     * Success and failure of {@code signal} are forwarded unchanged, so an iterator that fails its
     * readiness still fails the producer; a wake by {@link #finish} / {@link #onFailure} completes
     * the park successfully and the producer exits on {@code noMoreInputs} between pages. A late
     * completion of {@code signal} after the wake is a no-op. When the buffer is already finished
     * the returned listener is complete, and the caller's resume may therefore run inline on the
     * calling thread; callers must release any run-exclusion token before registering the resume,
     * as they already do for an already-done {@code signal}.
     * <p>
     * An already-done {@code signal} is returned as-is: no park is published and {@code noMoreInputs}
     * is not re-checked here, because the caller's resume runs right away and checks the flag itself.
     * The slot holds one park at a time (one producer per buffer) and is cleared only by a wake; a
     * park completed through {@code signal} stays in the slot, already done, until the next park
     * replaces it or a finish drains it.
     */
    public SubscribableListener<Void> waitForReadyOrFinished(SubscribableListener<Void> signal) {
        if (signal.isDone()) {
            return signal;
        }
        SubscribableListener<Void> park = new SubscribableListener<>();
        // Publish the park before re-checking noMoreInputs. finish()/onFailure() set the flag and
        // then drain this slot, so either this re-check sees the flag or the finisher sees the park;
        // the same double-check waitForSpace() relies on.
        SubscribableListener<Void> previous = parkedProducer.getAndSet(park);
        assert previous == null || previous.isDone() : "producer parked twice";
        signal.addListener(park);
        if (noMoreInputs()) {
            notifyParkedProducer();
        }
        return park;
    }

    private void notifyParkedProducer() {
        SubscribableListener<Void> park = parkedProducer.getAndSet(null);
        if (park != null) {
            park.onResponse(null);
        }
    }

    // Drains and releases every queued page on teardown. Only call from finish/onFailure;
    // bytesInBuffer is reset wholesale, which is only safe when no further pollPage() is expected
    // to subtract from it.
    private void discardPages() {
        Page p;
        while ((p = queue.poll()) != null) {
            queueSize.decrementAndGet();
            p.releaseBlocks();
        }
        bytesInBuffer.set(0);
        assert invariantsHold() : "buffer invariants violated after discardPages";
    }

    /**
     * Mark the buffer as finished. Called when reading is done or an error occurs.
     * <p>
     * {@code drainingPages} is honored regardless of whether this call wins the {@code noMoreInputs}
     * transition: {@link AsyncExternalSourceOperator#close()} always calls {@code finish(true)}, and
     * by the time a driver closes its operator {@code noMoreInputs} has very often already been set
     * by the producer's own {@link #onFailure} or an earlier {@code finish(false)} — e.g. the producer
     * reached natural EOF, or the read failed, before the driver got a chance to drain every page via
     * {@code getOutput()}/{@link #pollPage()}. Gating {@link #discardPages()} behind the transition
     * used to skip it entirely in that (common) case, leaking whatever the producer had already
     * buffered when the driver's close is not preceded by a full drain (e.g. cross-driver task
     * cancellation cutting this operator before its own poll loop ever ran).
     *
     * @return {@code true} if this call performed the running→finishing transition; {@code false} if the buffer had
     *         already been finished (e.g. producer reached natural EOF, or a concurrent {@code finish}/{@code onFailure}
     *         beat us to it). The stop-hook path in {@code AsyncExternalSourceOperatorFactory} uses this to distinguish
     *         "STOP genuinely cut a running producer" (partial result) from "STOP raced with natural completion"
     *         (honestly complete result).
     */
    public boolean finish(boolean drainingPages) {
        return finish(drainingPages, FINISHED);
    }

    /**
     * Async STOP: {@link #finish(boolean) finish(false)} that records the cut, which {@link #isPartial()} then reports.
     * <p>
     * The cut is recorded by the same transition that sets {@link #noMoreInputs()}, so a driver that sees the buffer
     * finished also sees the cut, and the query result and its stored async response carry it. STOP's own
     * {@code markPartial} runs after the hooks return and can lose the race with that store. A STOP that loses the
     * transition to natural EOF records nothing.
     *
     * @return {@code true} if this call cut a running producer, as {@link #finish(boolean)}
     */
    public boolean stop() {
        return finish(false, STOPPED);
    }

    private boolean finish(boolean drainingPages, int finishedState) {
        boolean transitioned = inputState.compareAndSet(OPEN, finishedState);
        // A draining finish that actually made the transition is a hard cut of a still-running producer
        // (cancel / DELETE / LIMIT teardown), never natural EOF (producer's own finish(false) wins first) nor
        // STOP (drainingPages == false). Only then arm the read-cancellation signal so an in-flight storage
        // backoff aborts; see the readCancelled javadoc.
        if (drainingPages && transitioned) {
            readCancelled = true;
        }
        // See the javadoc above for why this must not be gated on `transitioned`.
        if (drainingPages) {
            discardPages();
        }
        notifyNotEmpty();
        notifyNotFull(); // wake producers so they observe noMoreInputs and exit
        // Unconditional, like notifyNotFull(): a park published concurrently with this call is woken
        // here, one published after it self-wakes on its own re-check; do not tie it to `transitioned`
        // (onFailure finishes the buffer without going through here and wakes the same way).
        notifyParkedProducer();
        signalCompletionIfDrained();
        assert invariantsHold() : "buffer invariants violated after finish";
        return transitioned;
    }

    /**
     * Mark the buffer as failed. Called when the background reader encounters an error.
     * <p>
     * Queued pages are retained so the driver can drain them before {@link AsyncExternalSourceOperator}
     * surfaces the failure via {@link org.elasticsearch.compute.operator.SourceOperator#getOutput()}.
     */
    public void onFailure(Throwable t) {
        synchronized (failureLock) {
            if (failure != null) {
                // rawFirstFailure tracks the raw winner so same-instance re-reports are silently
                // ignored even when classify() wrapped the winner into a new object.
                // Classify the loser before suppressing so storage-URI messages in raw SDK
                // exceptions cannot surface through the suppressed[] array on the wire.
                if (rawFirstFailure != t) {
                    SuppressedFailures.attach(failure, (t instanceof Error) ? t : ExternalFailures.classifySuppressed(t));
                }
                return;
            }
            rawFirstFailure = t;
            // Classify once here so classify()'s side effects (WARN logging for IAE) fire
            // exactly once and status() / propagateFailure() read an already-typed exception.
            failure = (t instanceof Error) ? t : ExternalFailures.classify(t);
        }
        inputState.compareAndSet(OPEN, FINISHED);
        notifyNotEmpty();
        notifyNotFull();
        notifyParkedProducer();
        signalCompletionIfDrained();
        assert invariantsHold() : "buffer invariants violated after onFailure";
    }

    public boolean isFinished() {
        return completionFuture.isDone();
    }

    public boolean noMoreInputs() {
        return inputState.get() != OPEN;
    }

    /**
     * Whether a live producer was hard-cut (see {@link #readCancelled}). Used as the ambient
     * {@link StorageRetryCancellation} signal around the runtime producer read so a parked storage
     * retry/throttle backoff aborts on cancel rather than sleeping out its budget.
     */
    public boolean readCancelled() {
        return readCancelled;
    }

    public int size() {
        return queueSize.get();
    }

    /**
     * Adds a listener that will be notified when this buffer is finished.
     */
    public void addCompletionListener(ActionListener<Void> listener) {
        completionFuture.addListener(listener);
    }

    public Throwable failure() {
        return failure;
    }

    /**
     * Returns the current number of bytes buffered, as measured by {@link Page#ramBytesUsedByBlocks()}.
     */
    public long bytesInBuffer() {
        return bytesInBuffer.get();
    }

    /** Records the latest format-reader counter snapshot for the operator's status view. */
    public void recordFormatReaderStatus(FormatReaderStatus snapshot) {
        this.formatReaderStatus = snapshot;
    }

    /**
     * Adds {@code delta} to the committed total without dropping a tracked object.
     * COUNT(*) schema folds use this while {@link #trackStorageObject} is following the split.
     */
    public void addBytesRead(long delta) {
        if (delta <= 0) {
            return;
        }
        BytesView view = bytesView;
        bytesView = new BytesView(view.committed() + delta, view.baseline(), view.object());
    }

    /**
     * Starts following {@code object}'s live {@code metrics().bytesRead()} after folding any
     * previously tracked object into committed bytes. Must run before that object is read.
     */
    void trackStorageObject(StorageObject object) {
        finishInFlightBytes();
        long baseline = 0L;
        try {
            StorageObjectMetrics metrics = object.metrics();
            if (metrics != null) {
                baseline = metrics.bytesRead();
            }
        } catch (Exception e) {
            baseline = 0L;
        }
        BytesView view = bytesView;
        bytesView = new BytesView(view.committed(), baseline, object);
        StorageObjectMetrics metrics = metricsOrZero(object);
        requestBaseline = metrics.requestCount();
        retryBaseline = metrics.retryCount();
        boolean attached = false;
        try {
            attached = object.attachDiskCacheStats(committedDiskCacheStats);
        } catch (Exception e) {
            logger.trace(() -> "telemetry: attachDiskCacheStats failed", e);
        }
        diskCacheStatsAttached = attached;
        diskCacheBaseline = attached ? DiskCacheStats.ZERO : diskCacheStatsOrZero(object);
    }

    /**
     * Folds the live delta into committed bytes while keeping the same object tracked. A throw or
     * null metrics snapshot is a no-op so a failed read cannot reset the baseline.
     */
    void commitInFlightBytes() {
        BytesView view = bytesView;
        StorageObject object = view.object();
        if (object == null) {
            return;
        }
        try {
            StorageObjectMetrics metrics = object.metrics();
            if (metrics == null) {
                logger.trace("telemetry: bytesRead snapshot failed");
                return;
            }
            long current = metrics.bytesRead();
            long delta = Math.max(0L, current - view.baseline());
            bytesView = new BytesView(view.committed() + delta, current, object);
            foldRequestRetry(metrics, false);
            foldDiskCacheStats(object, false);
        } catch (Exception e) {
            logger.trace(() -> "telemetry: bytesRead snapshot failed", e);
        }
    }

    /**
     * Folds the live delta into committed bytes and drops the tracked object so later increments
     * on that object are not counted.
     */
    void finishInFlightBytes() {
        BytesView view = bytesView;
        StorageObject object = view.object();
        long delta = 0L;
        if (object != null) {
            try {
                StorageObjectMetrics metrics = object.metrics();
                if (metrics != null) {
                    delta = Math.max(0L, metrics.bytesRead() - view.baseline());
                    foldRequestRetry(metrics, true);
                }
                foldDiskCacheStats(object, true);
            } catch (Exception e) {
                logger.trace(() -> "telemetry: bytesRead snapshot failed", e);
                delta = 0L;
            }
        }
        bytesView = new BytesView(view.committed() + delta, 0L, null);
        if (object == null) {
            requestBaseline = 0L;
            retryBaseline = 0L;
            diskCacheBaseline = DiskCacheStats.ZERO;
            diskCacheStatsAttached = false;
        }
    }

    /**
     * Sets the number of splits the producer has discovered so far. Paged listing bumps this as
     * later pages append; the last value is the final total when the listing is exhausted.
     */
    public void setSplitsTotal(int total) {
        this.splitsTotal = total;
    }

    /** Increments the count of splits the producer has finished processing. */
    public void incSplitsProcessed() {
        splitsProcessed.incrementAndGet();
    }

    /** Records the 1-based index of the split currently being processed by the producer. */
    public void setCurrentSplit(int idx) {
        this.currentSplit = idx;
    }

    /** Returns the latest format-reader counter snapshot, or {@code null} if none recorded yet. */
    public FormatReaderStatus formatReaderStatus() {
        return formatReaderStatus;
    }

    /** Returns the operator-level read counters accumulating wall and CPU time for this buffer's reads. */
    public ExternalReadCounters readCounters() {
        return readCounters;
    }

    /**
     * Returns cumulative pre-decompression bytes read from the storage layer. While an object is
     * tracked this includes the live delta on that object's metrics, so a LIMIT close can copy a
     * non-zero value before the producer commits.
     */
    public long bytesRead() {
        BytesView view = bytesView;
        StorageObject object = view.object();
        if (object == null) {
            return view.committed();
        }
        try {
            StorageObjectMetrics metrics = object.metrics();
            if (metrics == null) {
                return view.committed();
            }
            return view.committed() + Math.max(0L, metrics.bytesRead() - view.baseline());
        } catch (Exception e) {
            return view.committed();
        }
    }

    /** Adds {@code delta} completed storage requests observed off the tracked object. */
    public void addRequestCount(long delta) {
        if (delta > 0) {
            requestCount.add(delta);
        }
    }

    /** Adds {@code delta} storage retries observed off the tracked object. */
    public void addRetryCount(long delta) {
        if (delta > 0) {
            retryCount.add(delta);
        }
    }

    /** Returns completed storage requests, including the live delta on the tracked object. */
    public long requestCount() {
        return requestCount.sum() + liveExtra(StorageObjectMetrics::requestCount, requestBaseline);
    }

    /** Returns storage retries, including the live delta on the tracked object. */
    public long retryCount() {
        return retryCount.sum() + liveExtra(StorageObjectMetrics::retryCount, retryBaseline);
    }

    private void foldRequestRetry(StorageObjectMetrics metrics, boolean clearBaseline) {
        long requests = metrics.requestCount();
        long retries = metrics.retryCount();
        addRequestCount(requests - requestBaseline);
        addRetryCount(retries - retryBaseline);
        if (clearBaseline) {
            requestBaseline = 0L;
            retryBaseline = 0L;
        } else {
            requestBaseline = requests;
            retryBaseline = retries;
        }
    }

    private long liveExtra(ToLongFunction<StorageObjectMetrics> field, long baseline) {
        StorageObject object = bytesView.object();
        if (object == null) {
            return 0L;
        }
        long delta = field.applyAsLong(metricsOrZero(object)) - baseline;
        return delta > 0 ? delta : 0L;
    }

    private final DiskCacheStatsCounters committedDiskCacheStats = DiskCacheStatsCounters.root();
    private volatile DiskCacheStats diskCacheBaseline = DiskCacheStats.ZERO;
    private volatile boolean diskCacheStatsAttached;

    /** Adds per-object disk-cache stats observed off the tracked object. */
    public void addDiskCacheStats(DiskCacheStats stats) {
        committedDiskCacheStats.add(stats);
    }

    /** Returns cumulative disk-cache stats, including any live delta on an unattached tracked object. */
    public DiskCacheStats diskCacheStats() {
        DiskCacheStats committed = committedDiskCacheStats.snapshot();
        if (diskCacheStatsAttached) {
            return committed;
        }
        StorageObject object = bytesView.object();
        if (object == null) {
            return committed;
        }
        DiskCacheStats delta = diskCacheStatsOrZero(object).subtractClamped(diskCacheBaseline);
        return delta.isZero() ? committed : committed.add(delta);
    }

    private void foldDiskCacheStats(StorageObject object, boolean clearBaseline) {
        if (diskCacheStatsAttached) {
            if (clearBaseline) {
                diskCacheBaseline = DiskCacheStats.ZERO;
                diskCacheStatsAttached = false;
            }
            return;
        }
        DiskCacheStats current = diskCacheStatsOrZero(object);
        DiskCacheStats delta = current.subtractClamped(diskCacheBaseline);
        committedDiskCacheStats.add(delta);
        diskCacheBaseline = clearBaseline ? DiskCacheStats.ZERO : current;
    }

    private static DiskCacheStats diskCacheStatsOrZero(StorageObject obj) {
        try {
            DiskCacheStats stats = obj == null ? null : obj.diskCacheStats();
            return stats == null ? DiskCacheStats.ZERO : stats;
        } catch (Exception e) {
            return DiskCacheStats.ZERO;
        }
    }

    private static StorageObjectMetrics metricsOrZero(StorageObject obj) {
        try {
            StorageObjectMetrics metrics = obj == null ? null : obj.metrics();
            return metrics == null ? StorageObjectMetrics.ZERO : metrics;
        } catch (Exception e) {
            return StorageObjectMetrics.ZERO;
        }
    }

    /** Returns the total number of splits the producer expects to process. */
    public int splitsTotal() {
        return splitsTotal;
    }

    /** Returns the number of splits the producer has finished processing. */
    public int splitsProcessed() {
        return splitsProcessed.get();
    }

    /**
     * Returns the 1-based index of the split currently being processed by the producer.
     * <p>
     * Semantics differ slightly between producer paths and the value should not be compared
     * across them: the slice-queue path counts top-level splits pulled from the queue (a
     * coalesced split with N leaves still increments the index by 1, not N), while the
     * file-list / multi-file path uses the absolute file index. Use this for "where am I in
     * the work" UX in a single-query profile, not for cross-query comparison or rate math.
     */
    public int currentSplit() {
        return currentSplit;
    }

    /**
     * Verifies internal invariants under {@code -ea}. Called from each buffer mutator so that
     * every existing test exercises the checks automatically without dedicated assertions.
     * <p>
     * Scope is intentionally narrow. The buffer is lock-free and counter updates are not atomic
     * across fields, so several legitimate transient states cannot be asserted on without
     * introducing flakiness:
     * <ul>
     * <li>{@link #addPage} updates {@code bytesInBuffer} before {@code queueSize}, so a
     *     concurrent reader may briefly observe {@code bytes > 0 && size == 0}.</li>
     * <li>{@link #pollPage} updates {@code queueSize} before {@code bytesInBuffer}, so a
     *     concurrent reader may briefly observe {@code size < N && bytes} still reflecting
     *     {@code N}.</li>
     * <li>A race between {@link #discardPages()} (which sets {@code bytesInBuffer} to {@code 0}
     *     wholesale) and the {@code noMoreInputs} cleanup branch of {@link #addPage} (which
     *     subtracts its own page bytes) can transiently push counters below zero by an
     *     unpredictable amount.</li>
     * </ul>
     * Hence the only invariant asserted here is the forward direction of completion
     * consistency: if {@code completionFuture} has signalled success, then the buffer must
     * already have observed {@code noMoreInputs}. This catches premature completion (signalling
     * done before {@code finish} / {@code onFailure} was called). Lost-wakeup regressions — the
     * bug class fixed in the unconditional {@code notifyNotEmpty}/{@code notifyNotFull} changes
     * — leave counters and the completion future internally consistent and are not detected
     * here; see {@code AsyncExternalSourceBufferTests#testNoLostWakeupUnderConcurrentAddAndPoll}
     * for that coverage.
     */
    private boolean invariantsHold() {
        if (completionFuture.isDone() && failure == null) {
            assert noMoreInputs() : "completionFuture done with no failure but noMoreInputs is false";
        }
        return true;
    }
}
