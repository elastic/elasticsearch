/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.QueryAdmission;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupScheduler;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

/**
 * Per-query concurrency budget that limits the number of concurrent in-flight storage API requests
 * for a single query. Budgets are dynamically resizable: the {@link ConcurrencyBudgetAllocator}
 * adjusts each budget's max permits as queries start and finish to maintain fair-share allocation.
 * <p>
 * When waiters are queued, {@link #choose} grants the next permit to the row-group lease closest
 * to done (fewest remaining GETs) once it leads by {@link #PREEMPT_GAP}, otherwise to the oldest
 * bound lease. Null leases stay FIFO among themselves and never become favoured, except a null
 * waiter that has sat for {@link #NULL_LEASE_MAX_WAIT_MS} takes the next grant.
 * A set {@code queryId} selects a shared {@link ConcurrencyBudgetAllocator.QueryAsyncGroup} and
 * counts once in per-query fair-share accounting (lower-only async cap); synchronous reads remain
 * per-source.
 */
class QueryConcurrencyBudget implements Closeable, RowGroupScheduler {

    private static final Logger logger = LogManager.getLogger(QueryConcurrencyBudget.class);

    /** Outstanding-GET lead required to unseat the incumbent or skip the oldest startSeq. */
    static final int PREEMPT_GAP = 2;

    /**
     * How long a null-lease waiter may sit beside real-lease waiters before taking the next grant.
     * Code constant, not a cluster {@code Setting}.
     */
    static final long NULL_LEASE_MAX_WAIT_MS = 5_000L;

    /** Cap on the query-id prefix of stall-watchdog waiter labels. */
    static final int QUERY_ID_LABEL_MAX = 48;

    private final ReentrantLock lock = new ReentrantLock(true);
    private int inFlight;
    private int asyncInFlight;
    private volatile int maxPermits;
    private final long acquireTimeoutMs;
    private final ConcurrencyBudgetAllocator allocator;
    private final AdmissionTracker tracker;
    @Nullable
    private final TaskId queryId;
    @Nullable
    private final ConcurrencyBudgetAllocator.QueryAsyncGroup asyncGroup;
    private volatile boolean closed;

    private final AtomicLong lastWarnLogTime = new AtomicLong(0);
    private static final long WARN_LOG_INTERVAL_MS = 30_000;
    private static final long WARN_WAIT_THRESHOLD_MS = 5_000;

    private final Set<RowGroupIo> registry = new LinkedHashSet<>();
    private final Set<Waiter> waiters = new LinkedHashSet<>();
    private volatile int queuedAsyncWaiters;
    private final ArrayList<Runnable> pendingCompletions = new ArrayList<>();
    private final AtomicInteger undelivered = new AtomicInteger();
    private boolean pauseGrantDelivery;
    private long nextStartSeq;
    private RowGroupIo favoured;
    private RowGroupIo pinnedLease;

    // Shared singleton for the disabled/unlimited case. Because acquire() short-circuits on
    // maxPermits <= 0, none of the mutable state (lock, condition, closed) is ever exercised.
    // Closing this instance is harmless (and must remain so).
    static final QueryConcurrencyBudget UNLIMITED = new QueryConcurrencyBudget(0, QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS, null);

    private static TaskCancelledException cancelled() {
        return new TaskCancelledException("Cancelled while waiting for permit");
    }

    QueryConcurrencyBudget(int maxPermits, long acquireTimeoutMs, ConcurrencyBudgetAllocator allocator) {
        this(maxPermits, acquireTimeoutMs, allocator, AdmissionTracker.NOOP);
    }

    QueryConcurrencyBudget(int maxPermits, long acquireTimeoutMs, ConcurrencyBudgetAllocator allocator, AdmissionTracker tracker) {
        this(maxPermits, acquireTimeoutMs, allocator, tracker, null);
    }

    QueryConcurrencyBudget(
        int maxPermits,
        long acquireTimeoutMs,
        ConcurrencyBudgetAllocator allocator,
        AdmissionTracker tracker,
        @Nullable TaskId queryId
    ) {
        this(maxPermits, acquireTimeoutMs, allocator, tracker, queryId, null);
    }

    QueryConcurrencyBudget(
        int maxPermits,
        long acquireTimeoutMs,
        ConcurrencyBudgetAllocator allocator,
        AdmissionTracker tracker,
        @Nullable TaskId queryId,
        @Nullable ConcurrencyBudgetAllocator.QueryAsyncGroup asyncGroup
    ) {
        this.maxPermits = maxPermits;
        this.acquireTimeoutMs = acquireTimeoutMs;
        this.allocator = allocator;
        this.tracker = tracker == null ? AdmissionTracker.NOOP : tracker;
        this.queryId = queryId;
        this.asyncGroup = asyncGroup;
    }

    @Nullable
    TaskId queryId() {
        return queryId;
    }

    @Nullable
    ConcurrencyBudgetAllocator.QueryAsyncGroup asyncGroup() {
        return asyncGroup;
    }

    long acquireTimeoutMs() {
        return acquireTimeoutMs;
    }

    private String budgetGate() {
        return allocator == null ? AdmissionTracker.GATE_BUDGET : allocator.name();
    }

    /**
     * Registers {@code io} so later grants and overshoot pins can rank it. Assigns {@code startSeq}
     * once. A second bind of the same instance is a no-op besides re-attaching this scheduler.
     */
    void bind(RowGroupIo io) {
        if (io == null) {
            return;
        }
        if (queryId != null && queryId.isSet()) {
            io.setQueryId(queryId);
        }
        if (maxPermits <= 0) {
            return;
        }
        lock.lock();
        try {
            if (closed) {
                return;
            }
            io.attachScheduler(this);
            if (registry.contains(io) == false) {
                io.setStartSeq(nextStartSeq++);
                registry.add(io);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Acquires a permit, blocking if the query is at its budget limit. Throws immediately if the
     * budget has been closed. Null-lease form used by streams and callers with no row-group scope.
     */
    void acquire() throws TimeoutException, InterruptedException {
        acquire(null, false);
    }

    void acquire(RowGroupIo lease) throws TimeoutException, InterruptedException {
        acquire(lease, false);
    }

    void acquire(RowGroupIo lease, boolean countGets) throws TimeoutException, InterruptedException {
        if (maxPermits <= 0) {
            return;
        }
        if (closed) {
            throw new TimeoutException("Budget is closed");
        }
        long startNanos = System.nanoTime();
        long deadlineNanos = startNanos + TimeUnit.MILLISECONDS.toNanos(acquireTimeoutMs);
        lock.lock();
        try {
            if (closed) {
                throw new TimeoutException("Budget was closed while waiting for permit");
            }
            if (lease != null && lease.isFinished()) {
                throw new TimeoutException("Row group lease was finished while waiting for permit");
            }
            // Under a per-query QueryAsyncGroup, waiters can be non-empty while inFlight < maxPermits
            // when async waiters are parked at the query async cap (or during the transient window
            // between a sibling's QueryAsyncGroup.release() and wakeSources() taking this lock). Sync
            // acquires are not governed by asyncGroup and take the spare source permit immediately
            // without calling grantIfSpare(), avoiding pendingCompletions on a blocking thread.
            if (inFlight < maxPermits && (waiters.isEmpty() || (asyncGroup != null && hasSyncWaiterLocked() == false))) {
                takePermit(lease, countGets);
                return;
            }
            if (InlineCompletionDrain.draining()) {
                throw new TimeoutException("sync acquire from a grant continuation; wait on the ticket instead");
            }
            Waiter waiter = new Waiter(lease, countGets);
            waiters.add(waiter);
            AdmissionTracker.Wait tracked = tracker.waitStarted(budgetGate(), budgetWaiterLabel(lease));
            try {
                while (waiter.granted == false) {
                    if (closed) {
                        waiters.remove(waiter);
                        tracked.finished();
                        throw new TimeoutException("Budget was closed while waiting for permit");
                    }
                    if (lease != null && lease.isFinished()) {
                        waiters.remove(waiter);
                        tracked.finished();
                        throw new TimeoutException("Row group lease was finished while waiting for permit");
                    }
                    long waitNanos = deadlineNanos - System.nanoTime();
                    if (waitNanos <= 0) {
                        waiters.remove(waiter);
                        tracked.finished();
                        throw new TimeoutException(
                            "Timed out waiting for query concurrency budget permit after ["
                                + acquireTimeoutMs
                                + "]ms (max permits ["
                                + maxPermits
                                + "])"
                        );
                    }
                    waiter.condition.awaitNanos(waitNanos);
                }
                tracked.granted();
            } catch (InterruptedException e) {
                if (waiter.granted == false) {
                    waiters.remove(waiter);
                    tracked.finished();
                    throw e;
                }
                tracked.granted();
                Thread.currentThread().interrupt();
            }
        } finally {
            lock.unlock();
        }
        long waitMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        if (waitMs > WARN_WAIT_THRESHOLD_MS) {
            long lastWarn = lastWarnLogTime.get();
            long now = System.currentTimeMillis();
            if (now - lastWarn > WARN_LOG_INTERVAL_MS && lastWarnLogTime.compareAndSet(lastWarn, now)) {
                logger.warn(
                    "per-query storage API request waited [{}]ms for concurrency budget permit (max permits [{}])",
                    waitMs,
                    maxPermits
                );
            }
        }
    }

    /**
     * Async permit ticket. Completes with the permit releaser on grant; fails on close, lease
     * finish, or cancel. Grants and failures complete inline on the releaser so delivery cannot
     * queue behind synchronous {@link #acquire} waiters on {@code esql_external_io}.
     * {@code executor} is required by callers that start a GET after the grant; it is not used to
     * deliver the ticket. A wait ends on grant, cancel, or query close.
     * <p>
     * When called from a grant continuation, an uncontended grant may complete after this
     * method returns ({@link InlineCompletionDrain} defers nested deliveries). Do not block
     * on the ticket from a grant callback.
     */
    SubscribableListener<Runnable> acquireAsync(RowGroupIo lease, boolean countGets, BooleanSupplier cancelSignal, Executor executor) {
        SubscribableListener<Runnable> listener = new SubscribableListener<>();
        if (maxPermits <= 0) {
            listener.onResponse(() -> {});
            return listener;
        }
        BooleanSupplier cancel = cancelSignal == null ? () -> false : cancelSignal;
        if (executor == null) {
            throw new IllegalArgumentException("executor is required");
        }
        if (closed) {
            listener.onFailure(new TimeoutException("Budget is closed"));
            return listener;
        }
        if (cancel.getAsBoolean() || (lease != null && (lease.isCancelled() || lease.isFinished()))) {
            listener.onFailure(cancelled());
            return listener;
        }
        List<Runnable> completions = List.of();
        Exception failNow = null;
        lock.lock();
        try {
            if (closed) {
                failNow = new TimeoutException("Budget was closed while waiting for permit");
            } else if (lease != null && lease.isFinished()) {
                failNow = cancelled();
            } else if (cancel.getAsBoolean() || (lease != null && lease.isCancelled())) {
                failNow = cancelled();
            } else if (waiters.isEmpty() && inFlight < maxPermits && tryAcquireAsyncCap()) {
                takeAsyncPermit(lease, countGets);
                Waiter waiter = new Waiter(lease, countGets, listener, cancel);
                waiter.completeGrant();
                completions = takePendingCompletions();
            } else {
                Waiter waiter = new Waiter(lease, countGets, listener, cancel);
                waiter.tracked = tracker.waitStarted(budgetGate(), budgetWaiterLabel(lease));
                waiters.add(waiter);
                queuedAsyncWaiters++;
                if (lease != null) {
                    lease.setWake(this, this::wakeAsyncWaiters);
                }
                grantIfSpare();
                completions = takePendingCompletions();
            }
        } finally {
            lock.unlock();
        }
        if (failNow != null) {
            listener.onFailure(failNow);
            return listener;
        }
        runCompletions(completions);
        return listener;
    }

    void wakeAsyncWaiters() {
        List<Runnable> completions;
        lock.lock();
        try {
            failCancelledWaitersLocked();
            grantIfSpare();
            completions = takePendingCompletions();
        } finally {
            lock.unlock();
        }
        runCompletions(completions);
    }

    /**
     * Releases a permit, waking the waiter chosen by {@link #choose} when any are queued. Must be
     * paired with a preceding successful {@link #acquire()}.
     */
    void release() {
        release(null, false);
    }

    void release(RowGroupIo lease, boolean countGets) {
        if (maxPermits <= 0) {
            return;
        }
        runCompletions(releaseLocked(lease, countGets, false));
    }

    /**
     * Releases a non-barging async read's source permit and per-query async cap slot. Single-source
     * groups decrement {@code held} before {@link #releaseLocked} so a saturated source grants its
     * queued waiter under one lock acquisition; multi-source groups preserve sibling priority by
     * releasing the group slot afterward. Every release is followed by a sibling scan that observes
     * the released state, preventing lost wakeups across concurrent cap decreases.
     */
    private void releaseAsync(RowGroupIo lease, boolean countGets) {
        if (maxPermits <= 0) {
            return;
        }
        if (asyncGroup == null) {
            runCompletions(releaseLocked(lease, countGets, true));
            return;
        }
        boolean singleSource = asyncGroup.sourceCount() == 1;
        if (singleSource) {
            asyncGroup.release();
        }
        List<Runnable> completions = releaseLocked(lease, countGets, true);
        if (singleSource == false) {
            asyncGroup.release();
        }
        runCompletions(completions);
        asyncGroup.wakeSources();
    }

    private List<Runnable> releaseLocked(RowGroupIo lease, boolean countGets, boolean async) {
        lock.lock();
        try {
            assert inFlight > 0 : "release() called without a matching acquire(), inFlight=" + inFlight;
            if (async) {
                assert asyncInFlight > 0 : "releaseAsync() called without a matching acquireAsync(), asyncInFlight=" + asyncInFlight;
                if (asyncInFlight > 0) {
                    asyncInFlight--;
                }
            } else {
                assert inFlight > asyncInFlight
                    : "sync release() called for an async-acquired permit, inFlight=" + inFlight + ", asyncInFlight=" + asyncInFlight;
            }
            if (inFlight > 0) {
                inFlight--;
            }
            if (countGets && lease != null) {
                lease.onGetComplete();
            }
            failCancelledWaitersLocked();
            grantIfSpare();
            return takePendingCompletions();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Dynamically adjusts the maximum permits. Only grants blocked waiters when the budget
     * increases to avoid thundering herd on shrink.
     */
    void updateMaxPermits(int newMax) {
        runCompletions(rebalanceCollect(newMax, false));
    }

    /**
     * Adjusts {@code maxPermits} and returns grant completions to drain off-lock when either the
     * source permit limit or the query's async cap increased.
     */
    List<Runnable> rebalanceCollect(int newMax, boolean capIncreased) {
        int old = maxPermits;
        maxPermits = newMax;
        if (newMax > old || capIncreased) {
            lock.lock();
            try {
                grantIfSpare();
                return takePendingCompletions();
            } finally {
                lock.unlock();
            }
        }
        return List.of();
    }

    int inFlight() {
        lock.lock();
        try {
            return inFlight;
        } finally {
            lock.unlock();
        }
    }

    /**
     * In-use permits that have been delivered to a waiter. Granted-but-undelivered
     * tickets stay in {@link #inFlight()} so admission does not over-grant, but they
     * are invisible here so the stall watchdog can see a stuck delivery.
     */
    int holders() {
        lock.lock();
        try {
            return Math.max(0, inFlight - undelivered.get());
        } finally {
            lock.unlock();
        }
    }

    /** Test-only: hold {@code deliverGrant} so tests can observe undelivered permits. */
    void pauseGrantDelivery() {
        lock.lock();
        try {
            pauseGrantDelivery = true;
        } finally {
            lock.unlock();
        }
    }

    /** Test-only: pair with {@link #pauseGrantDelivery()}. */
    void resumeGrantDelivery() {
        List<Runnable> completions;
        lock.lock();
        try {
            pauseGrantDelivery = false;
            completions = takePendingCompletions();
        } finally {
            lock.unlock();
        }
        runCompletions(completions);
    }

    int maxPermits() {
        return maxPermits;
    }

    boolean isClosed() {
        return closed;
    }

    boolean hasQueuedAsyncWaiters() {
        return queuedAsyncWaiters > 0;
    }

    boolean isEnabled() {
        return maxPermits > 0;
    }

    /**
     * Closes the budget, unblocking any waiting acquirers and deregistering from the allocator.
     * Copies the registry under the budget lock, unlocks, then {@link RowGroupIo#cancel()}s each
     * lease so wake runnables can take the watermark lock.
     */
    @Override
    public void close() {
        if (maxPermits <= 0) {
            return;
        }
        List<RowGroupIo> toCancel;
        List<Runnable> completions;
        lock.lock();
        try {
            closed = true;
            toCancel = new ArrayList<>(registry);
            Iterator<Waiter> it = waiters.iterator();
            while (it.hasNext()) {
                Waiter waiter = it.next();
                if (waiter.async != null) {
                    it.remove();
                    onAsyncWaiterRemovedLocked();
                    waiter.fail(new TimeoutException("Budget was closed while waiting for permit"));
                } else {
                    waiter.condition.signal();
                }
            }
            completions = takePendingCompletions();
        } finally {
            lock.unlock();
        }
        runCompletions(completions);
        try {
            cancelLeases(toCancel);
        } finally {
            if (allocator != null) {
                allocator.deregister(this);
            }
        }
    }

    private static void cancelLeases(List<RowGroupIo> toCancel) {
        RuntimeException failure = null;
        for (RowGroupIo io : toCancel) {
            try {
                io.cancel();
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else if (failure != e) {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    // ── RowGroupScheduler ──────────────────────────────────────────────────────

    @Override
    public boolean tryPinOvershoot(RowGroupIo io) {
        if (io == null || maxPermits <= 0) {
            return false;
        }
        lock.lock();
        try {
            if (io.isFinished() || closed) {
                return false;
            }
            if (pinnedLease != null && pinnedLease != io && pinnedLease.isFinished() == false) {
                return false;
            }
            favoured = io;
            pinnedLease = io;
            io.setPinned(true);
            return true;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void unpin(RowGroupIo io) {
        if (io == null || maxPermits <= 0) {
            return;
        }
        lock.lock();
        try {
            if (pinnedLease == io) {
                pinnedLease = null;
                io.setPinned(false);
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void finish(RowGroupIo io) {
        if (io == null) {
            return;
        }
        if (maxPermits <= 0) {
            io.markFinished();
            return;
        }
        List<Runnable> completions;
        lock.lock();
        try {
            if (favoured == io) {
                favoured = null;
            }
            if (pinnedLease == io) {
                pinnedLease = null;
            }
            registry.remove(io);
            io.markFinished();
            Iterator<Waiter> it = waiters.iterator();
            while (it.hasNext()) {
                Waiter waiter = it.next();
                if (waiter.lease == io) {
                    it.remove();
                    if (waiter.async != null) {
                        onAsyncWaiterRemovedLocked();
                        waiter.fail(cancelled());
                    } else {
                        waiter.condition.signal();
                    }
                }
            }
            completions = takePendingCompletions();
        } finally {
            lock.unlock();
        }
        runCompletions(completions);
    }

    private String budgetWaiterLabel(RowGroupIo lease) {
        String rest = lease == null ? Thread.currentThread().getName() : "lease#" + lease.startSeq();
        return waiterLabel(queryId, rest);
    }

    /** Prefixes {@code suffix} with query id when set. Caps length by dropping the node-id prefix. */
    static String waiterLabel(@Nullable TaskId queryId, String suffix) {
        if (queryId == null || queryId.isSet() == false) {
            return suffix;
        }
        String id = queryId.toString();
        if (id.length() > QUERY_ID_LABEL_MAX) {
            id = id.substring(id.length() - QUERY_ID_LABEL_MAX);
        }
        return id + '/' + suffix;
    }

    // ── grant policy ───────────────────────────────────────────────────────────

    private void takePermit(RowGroupIo lease, boolean countGets) {
        inFlight++;
        if (countGets && lease != null) {
            lease.onGetStart();
        }
    }

    private void takeAsyncPermit(RowGroupIo lease, boolean countGets) {
        asyncInFlight++;
        takePermit(lease, countGets);
    }

    private void onAsyncWaiterRemovedLocked() {
        assert queuedAsyncWaiters > 0 : "queuedAsyncWaiters=" + queuedAsyncWaiters;
        queuedAsyncWaiters--;
    }

    private void grant(Waiter waiter) {
        if (waiters.remove(waiter) && waiter.async != null) {
            onAsyncWaiterRemovedLocked();
        }
        if (waiter.async != null) {
            takeAsyncPermit(waiter.lease, waiter.countGets);
        } else {
            takePermit(waiter.lease, waiter.countGets);
        }
        waiter.granted = true;
        if (waiter.async != null) {
            waiter.completeGrant();
        } else {
            waiter.condition.signal();
        }
    }

    private boolean tryAcquireAsyncCap() {
        return asyncGroup == null || asyncGroup.tryAcquire();
    }

    private boolean hasSyncWaiterLocked() {
        for (Waiter waiter : waiters) {
            if (waiter.async == null) {
                return true;
            }
        }
        return false;
    }

    private boolean grantOneSyncLocked() {
        List<Waiter> syncWaiters = null;
        for (Waiter waiter : waiters) {
            if (waiter.async == null) {
                if (syncWaiters == null) {
                    syncWaiters = new ArrayList<>();
                }
                syncWaiters.add(waiter);
            }
        }
        if (syncWaiters == null) {
            return false;
        }
        RowGroupIo prevFavoured = favoured;
        Waiter syncChosen = choose(syncWaiters);
        favoured = prevFavoured;
        if (syncChosen == null) {
            return false;
        }
        grant(syncChosen);
        return true;
    }

    private void grantIfSpare() {
        failCancelledWaitersLocked();
        while (closed == false && waiters.isEmpty() == false && inFlight < maxPermits) {
            if (asyncGroup != null && asyncGroup.hasCapacity() == false) {
                if (grantOneSyncLocked() == false) {
                    return;
                }
                continue;
            }
            RowGroupIo prevFavoured = favoured;
            Waiter chosen = choose(waiters);
            if (chosen == null) {
                favoured = prevFavoured;
                return;
            }
            if (chosen.async != null && asyncGroup != null && asyncGroup.tryAcquire() == false) {
                favoured = prevFavoured;
                if (grantOneSyncLocked() == false) {
                    return;
                }
            } else {
                grant(chosen);
            }
        }
    }

    private void failCancelledWaitersLocked() {
        Iterator<Waiter> it = waiters.iterator();
        while (it.hasNext()) {
            Waiter waiter = it.next();
            if (waiter.async == null) {
                continue;
            }
            final boolean isCancelled;
            try {
                isCancelled = waiter.cancel.getAsBoolean() || (waiter.lease != null && waiter.lease.isCancelled());
            } catch (RuntimeException e) {
                it.remove();
                onAsyncWaiterRemovedLocked();
                waiter.fail(e);
                continue;
            }
            if (isCancelled) {
                it.remove();
                onAsyncWaiterRemovedLocked();
                waiter.fail(cancelled());
            }
        }
    }

    private List<Runnable> takePendingCompletions() {
        if (pauseGrantDelivery || pendingCompletions.isEmpty()) { // test-only seam
            return List.of();
        }
        List<Runnable> batch = new ArrayList<>(pendingCompletions);
        pendingCompletions.clear();
        return batch;
    }

    private static void runCompletions(List<Runnable> completions) {
        InlineCompletionDrain.run(completions);
    }

    /**
     * Picks the next waiter. Outstanding is read at grant time, not copied onto the waiter.
     * {@code acquire(null)} is FIFO among null leases and never becomes {@code favoured}, except a
     * null waiter that has waited {@link #NULL_LEASE_MAX_WAIT_MS} takes one grant.
     * A live favoured lease (unfinished, and either waiting, still holding outstanding GETs, or
     * pinned) is not replaced just because it is mid-GET and absent from {@code waiting}.
     */
    Waiter choose(Collection<Waiter> waiting) {
        Waiter nullDue = oldestNullLeaseWaitingAtLeast(waiting, NULL_LEASE_MAX_WAIT_MS);
        if (nullDue != null) {
            return nullDue;
        }

        Waiter incumbent = waiterFor(waiting, favoured);
        boolean favouredLive = favoured != null
            && favoured.isFinished() == false
            && (incumbent != null || favoured.outstanding() > 0 || favoured.isPinned());
        if (favouredLive) {
            if (favoured.isPinned() == false) {
                Waiter challenger = closestOther(waiting, favoured);
                if (challenger != null && favoured.outstanding() - challenger.outstanding() >= PREEMPT_GAP) {
                    favoured = challenger.lease;
                    return challenger;
                }
            }
            if (incumbent != null) {
                return incumbent;
            }
            return grantWithoutUnseating(waiting);
        }
        Waiter oldest = smallestStartSeq(waiting);
        Waiter closest = smallestOutstanding(waiting);
        if (oldest == null) {
            return oldestNull(waiting);
        }
        if (oldest != closest && closest != null && oldest.outstanding() - closest.outstanding() >= PREEMPT_GAP) {
            favoured = closest.lease;
            return closest;
        }
        favoured = oldest.lease;
        return oldest;
    }

    /** Grants a waiter without changing {@link #favoured}. */
    private Waiter grantWithoutUnseating(Collection<Waiter> waiting) {
        Waiter oldest = smallestStartSeq(waiting);
        if (oldest == null) {
            return oldestNull(waiting);
        }
        Waiter closest = smallestOutstanding(waiting);
        if (oldest != closest && closest != null && oldest.outstanding() - closest.outstanding() >= PREEMPT_GAP) {
            return closest;
        }
        return oldest;
    }

    private static Waiter waiterFor(Collection<Waiter> waiting, RowGroupIo lease) {
        if (lease == null) {
            return null;
        }
        for (Waiter waiter : waiting) {
            if (waiter.lease == lease) {
                return waiter;
            }
        }
        return null;
    }

    private static Waiter closestOther(Collection<Waiter> waiting, RowGroupIo incumbent) {
        Waiter best = null;
        for (Waiter waiter : waiting) {
            if (waiter.lease == null || waiter.lease.isFinished() || waiter.lease == incumbent) {
                continue;
            }
            best = closer(best, waiter);
        }
        return best;
    }

    private static Waiter smallestStartSeq(Collection<Waiter> waiting) {
        Waiter oldest = null;
        for (Waiter waiter : waiting) {
            if (waiter.lease == null || waiter.lease.isFinished()) {
                continue;
            }
            if (oldest == null || waiter.lease.startSeq() < oldest.lease.startSeq()) {
                oldest = waiter;
            }
        }
        return oldest;
    }

    private static Waiter smallestOutstanding(Collection<Waiter> waiting) {
        Waiter best = null;
        for (Waiter waiter : waiting) {
            if (waiter.lease == null || waiter.lease.isFinished()) {
                continue;
            }
            best = closer(best, waiter);
        }
        return best;
    }

    private static Waiter closer(Waiter best, Waiter candidate) {
        if (best == null) {
            return candidate;
        }
        int byOutstanding = Integer.compare(candidate.outstanding(), best.outstanding());
        if (byOutstanding < 0) {
            return candidate;
        }
        if (byOutstanding == 0 && candidate.lease.startSeq() < best.lease.startSeq()) {
            return candidate;
        }
        return best;
    }

    private static Waiter oldestNull(Collection<Waiter> waiting) {
        Waiter oldest = null;
        for (Waiter waiter : waiting) {
            if (waiter.lease != null) {
                continue;
            }
            if (oldest == null || waiter.enqueueNanos < oldest.enqueueNanos) {
                oldest = waiter;
            }
        }
        return oldest;
    }

    private static Waiter oldestNullLeaseWaitingAtLeast(Collection<Waiter> waiting, long minWaitMs) {
        long minWaitNanos = TimeUnit.MILLISECONDS.toNanos(minWaitMs);
        long now = System.nanoTime();
        Waiter oldest = null;
        for (Waiter waiter : waiting) {
            if (waiter.lease != null) {
                continue;
            }
            if (now - waiter.enqueueNanos < minWaitNanos) {
                continue;
            }
            if (oldest == null || waiter.enqueueNanos < oldest.enqueueNanos) {
                oldest = waiter;
            }
        }
        return oldest;
    }

    // ── test accessors ─────────────────────────────────────────────────────────

    int waiterCount() {
        lock.lock();
        try {
            return waiters.size();
        } finally {
            lock.unlock();
        }
    }

    int boundLeaseCount() {
        lock.lock();
        try {
            return registry.size();
        } finally {
            lock.unlock();
        }
    }

    RowGroupIo favoured() {
        lock.lock();
        try {
            return favoured;
        } finally {
            lock.unlock();
        }
    }

    boolean isLockHeldByCurrentThread() {
        return lock.isHeldByCurrentThread();
    }

    /** Ages null waiters so {@link #NULL_LEASE_MAX_WAIT_MS} tests need not sleep. */
    void ageNullWaiters(long ms) {
        long delta = TimeUnit.MILLISECONDS.toNanos(ms);
        lock.lock();
        try {
            for (Waiter waiter : waiters) {
                if (waiter.lease == null) {
                    waiter.enqueueNanos -= delta;
                }
            }
        } finally {
            lock.unlock();
        }
    }

    final class Waiter {
        final RowGroupIo lease;
        final boolean countGets;
        long enqueueNanos = System.nanoTime();
        final Condition condition = lock.newCondition();
        boolean granted;
        final SubscribableListener<Runnable> async;
        final BooleanSupplier cancel;
        private final AtomicBoolean completed = new AtomicBoolean();
        private AdmissionTracker.Wait tracked = AdmissionTracker.NOOP_WAIT;

        Waiter(RowGroupIo lease, boolean countGets) {
            this(lease, countGets, null, () -> false);
        }

        Waiter(RowGroupIo lease, boolean countGets, SubscribableListener<Runnable> async, BooleanSupplier cancel) {
            this.lease = lease;
            this.countGets = countGets;
            this.async = async;
            this.cancel = cancel == null ? () -> false : cancel;
        }

        int outstanding() {
            return lease.outstanding();
        }

        void completeGrant() {
            undelivered.incrementAndGet();
            pendingCompletions.add(this::deliverGrant);
        }

        private void deliverGrant() {
            if (completed.compareAndSet(false, true) == false) {
                return;
            }
            int left = undelivered.decrementAndGet();
            assert left >= 0 : "undelivered=" + left;
            final boolean isCancelled;
            try {
                isCancelled = cancel.getAsBoolean() || (lease != null && lease.isCancelled());
            } catch (RuntimeException e) {
                tracked.finished();
                releaseAsync(lease, countGets);
                async.onFailure(e);
                return;
            }
            if (isCancelled) {
                tracked.finished();
                releaseAsync(lease, countGets);
                async.onFailure(cancelled());
                return;
            }
            tracked.granted();
            async.onResponse(() -> releaseAsync(lease, countGets));
        }

        void fail(Exception e) {
            pendingCompletions.add(() -> {
                if (completed.compareAndSet(false, true)) {
                    tracked.finished();
                    async.onFailure(e);
                }
            });
        }
    }
}
