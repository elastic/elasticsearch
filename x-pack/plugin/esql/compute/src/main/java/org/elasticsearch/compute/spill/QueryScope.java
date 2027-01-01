/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.spill;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.spill.spi.SpillScope;
import org.elasticsearch.compute.spill.spi.SpillStore;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * One compute of a query on one node: its spill budget and, when spilling is on, its spilled data. It counts nothing itself:
 * its breaker, block factory and {@link BigArrays} are the query's own on this node, and what the query holds is read
 * from where that breaker is counted, through {@link Memory}. It owns the lazily created {@link SpillScope}.
 * <p>
 * A scope belongs to one compute of the query: the computes of a query that overlap on a node each have their own and
 * share only the query's memory count, so nothing has to find a scope but the drivers it was handed to. It lives as
 * long as any lease on it does; the compute holds one for as long as it runs. When the last lease goes, the scope closes
 * asynchronously: its spilled data is deleted and, once no backend worker touches it any more,
 * {@link #addCloseListener} subscribers run. A scope that has started closing hands out no further leases. Memory may
 * outlive the scope, a page still buffered in an exchange for one: it is released against the query's breaker, which
 * needs no scope.
 */
public final class QueryScope {

    private static final Logger logger = LogManager.getLogger(QueryScope.class);

    /**
     * What the query holds on this node, as its breaker is counted there. The breaker itself cannot say: its
     * {@link CircuitBreaker#getUsed} is the request breaker's.
     */
    @FunctionalInterface
    public interface Memory {
        /**
         * The bytes the query holds on this node now. Operators ask at every page, so it must be a read and no more:
         * no lock, no lookup. It may miss a charge or a release that is being made on another thread, which the next
         * question sees; the answer only decides when an operator prepares to spill or spills.
         */
        long usedBytes();

        /**
         * The most the query has held on this node so far: a bound on {@link #usedBytes} that, where the node keeps
         * one, is written only when the query reaches a new peak, while the count is written by every charge. A
         * question about a line the query never came near stops at it and so reads nothing the query's drivers keep
         * writing. It may trail a charge that is being made on another thread, which the next question sees. By
         * default the count itself.
         */
        default long peakBytes() {
            return usedBytes();
        }
    }

    private final String queryId;
    private final BlockFactory blockFactory;
    private final Memory memory;
    private final long budgetBytes;
    @Nullable
    private final SpillStore store;
    private final Executor codecExecutor;
    /** The own-state minimum as it was configured: the most {@link #minSpillBytes} ever is. */
    private final long configuredMinSpillBytes;
    /** The operators counted by {@link #countSpiller}. Read and written under the scope's monitor. */
    private int spillers;
    /**
     * The own-state minimum in effect, see {@link #minSpillBytes()}. Written when an operator is counted, which is
     * when it is built, and read by every question an operator asks: one read of a field, and no lock.
     */
    private volatile long minSpillBytes;
    private final Consumer<QueryScope> onClosing;
    private final AtomicInteger leases = new AtomicInteger();
    private final AtomicBoolean closeStarted = new AtomicBoolean();
    private final SubscribableListener<Void> closed = new SubscribableListener<>();
    @Nullable
    private SpillScope spillScope;

    private QueryScope(
        String queryId,
        BlockFactory queryFactory,
        Memory memory,
        long budgetBytes,
        long minSpillBytes,
        @Nullable SpillStore store,
        Executor codecExecutor,
        Consumer<QueryScope> onClosing
    ) {
        this.queryId = queryId;
        this.blockFactory = queryFactory;
        this.memory = memory;
        this.budgetBytes = budgetBytes;
        this.store = store;
        this.codecExecutor = codecExecutor;
        this.configuredMinSpillBytes = minSpillBytes;
        this.minSpillBytes = minSpillBytes;
        this.onClosing = onClosing;
    }

    /**
     * A scope with no lease yet; the caller takes the first one.
     *
     * @param queryFactory the query's block factory on this node, whose breaker is the query's own, a child of the
     *                     request breaker; it is the scope's factory and the parent of every driver factory, so that
     *                     everything is the query's memory and a block passed to another driver releases against it
     * @param memory reads what the query holds on this node
     * @param budgetBytes the soft limit: what the query may hold on this node before the operators of this scope are
     *                    asked to spill; fixed for the scope's life
     * @param minSpillBytes the own-state minimum as configured, see {@link #minSpillBytes()}: the most an operator
     *                      has to hold before it may spill; fixed as well
     * @param store the backend, or null when spilling is off
     * @param codecExecutor where the query's run writers serialize, a pool a codec task may wait on an append in
     * @param onClosing called once, when the last lease is released and before the asynchronous close starts; the node's
     *                  count of open scopes uses it
     */
    public static QueryScope create(
        String queryId,
        BlockFactory queryFactory,
        Memory memory,
        long budgetBytes,
        long minSpillBytes,
        @Nullable SpillStore store,
        Executor codecExecutor,
        Consumer<QueryScope> onClosing
    ) {
        return new QueryScope(queryId, queryFactory, memory, budgetBytes, minSpillBytes, store, codecExecutor, onClosing);
    }

    /**
     * A scope over a factory whose breaker counts this query alone, as a test's or a benchmark's does: what the query
     * holds is then that breaker's own count.
     */
    public static QueryScope create(
        String queryId,
        BlockFactory queryFactory,
        long budgetBytes,
        long minSpillBytes,
        @Nullable SpillStore store,
        Executor codecExecutor,
        Consumer<QueryScope> onClosing
    ) {
        CircuitBreaker breaker = queryFactory.breaker();
        return create(queryId, queryFactory, breaker::getUsed, budgetBytes, minSpillBytes, store, codecExecutor, onClosing);
    }

    /**
     * As the one above, with codec tasks that run on the calling thread: for a scope without a store, or a test whose
     * store completes inline.
     */
    public static QueryScope create(
        String queryId,
        BlockFactory queryFactory,
        long budgetBytes,
        long minSpillBytes,
        @Nullable SpillStore store,
        Consumer<QueryScope> onClosing
    ) {
        return create(queryId, queryFactory, budgetBytes, minSpillBytes, store, EsExecutors.DIRECT_EXECUTOR_SERVICE, onClosing);
    }

    public String queryId() {
        return queryId;
    }

    /**
     * The query's breaker on this node: thread-safe, and with no lifetime of its own, so a release may arrive from any
     * thread and after the scope has closed.
     */
    public CircuitBreaker breaker() {
        return blockFactory.breaker();
    }

    /**
     * What the query's own operations charge: codec tasks, restores, writers and indexes, anything that may complete on
     * another thread or after a driver has closed. It is {@link #breaker()}, under the name of the role.
     */
    public CircuitBreaker rootView() {
        return blockFactory.breaker();
    }

    /**
     * The query's block factory on this node; the parent of every driver factory of the query.
     */
    public BlockFactory blockFactory() {
        return blockFactory;
    }

    public BigArrays bigArrays() {
        return blockFactory.bigArrays();
    }

    public boolean spillEnabled() {
        return store != null;
    }

    /**
     * Where this query's run writers serialize.
     */
    public Executor codecExecutor() {
        return codecExecutor;
    }

    public long budgetBytes() {
        return budgetBytes;
    }

    /**
     * The bytes the query holds on this node now, reservations included: one read of a count every charge of the query
     * writes. For a decision use {@link #wouldCrossBudget} or {@link #mayArm}, which read it only once the query's peak
     * says the answer may be yes.
     */
    public long usedBytes() {
        return memory.usedBytes();
    }

    /**
     * The soft signal: true when charging {@code estimateBytes} more would take the query past its budget. Reading it
     * never changes any count; the caller decides what to do about it. Cheap enough to ask before working out anything
     * else: for a query that never came within the estimate of its budget it is one read of the peak, and for one
     * that did one more, of the count. Neither takes a lock.
     */
    public boolean wouldCrossBudget(long estimateBytes) {
        return memory.peakBytes() + estimateBytes > budgetBytes && memory.usedBytes() + estimateBytes > budgetBytes;
    }

    /**
     * True while the query holds half its budget or more: the query's side of the pressure {@link #mayArm} asks about.
     * An operator asks that, not this. One read of the peak for a query that never got there, and one more, of the
     * count, for one that did: a query that stays past the half pays two reads a question and no lock.
     */
    public boolean halfWayToBudget() {
        return memory.peakBytes() * 2 >= budgetBytes && memory.usedBytes() * 2 >= budgetBytes;
    }

    /**
     * True while the node's request breaker holds half its limit or more. The query's breaker is a child of that
     * breaker and reports its count and its limit as its own, so this is two reads and takes no lock. A breaker that
     * reports no limit, zero or less, is never half way: there is no line to be half way to, and any count would
     * pass a comparison with a negative one.
     */
    private boolean nodeHalfWay() {
        CircuitBreaker breaker = blockFactory.breaker();
        long limit = breaker.getLimit();
        if (limit <= 0) {
            return false;
        }
        return breaker.getUsed() >= limit - limit / 2;
    }

    /**
     * Whether an operator that holds {@code ownStateBytes} may prepare to spill, the one place that decides it. Both
     * must hold: the operator is big enough to be the one that spills, at the own-state minimum or past it, see
     * {@link #minSpillBytes()}, and memory is under pressure, the query half way to its budget or the node's request
     * breaker half way to its limit. To prepare costs what a query that never spills must not pay, a backend scope, a
     * writer and its buffers, so a small operator does not prepare whatever the query holds, and a big one does not
     * while there is room for it.
     * <p>
     * What follows from the answer: an operator that has not prepared has no headroom, makes no reserve and cannot
     * turn a tripped breaker into a spill, so a trip fails the query as it does without spilling. Only one that has
     * prepared holds headroom, reserves before it grows and spills where it would have failed. A trip that comes with
     * neither mark reached, the node's real memory check or a jump past the limit between two questions, is therefore
     * not rescued.
     * <p>
     * The cheapest question comes first and the count of the query, which every charge of the query writes, last: an
     * operator under the minimum pays a comparison, and one past it two reads of the node's breaker and one of the
     * query's peak for as long as the peak says no. No question takes a lock.
     * <p>
     * For a test: the breaker of a test's block factory reports no limit, so the node's side never answers yes there.
     * A test that wants an operator to prepare gives the scope a budget the query is past half of when the operator
     * asks, and an own-state minimum the operator has reached; the node's side needs a real request breaker.
     */
    public boolean mayArm(long ownStateBytes) {
        return store != null && ownStateBytes >= minSpillBytes && (nodeHalfWay() || halfWayToBudget());
    }

    /**
     * The own-state minimum of {@link #shouldSpill} and {@link #mayArm}: what an operator holds before it may prepare
     * to spill, and before a crossing is its to spill. It is the configured minimum, or the operator's even share of
     * half the budget where that is less: the budget over twice the operators of this scope that may spill, see
     * {@link #countSpiller}, rounded up and at least a byte.
     * <p>
     * The configured minimum alone fails a query whose state is spread over many operators that are each small: one
     * operator a data driver, say, twenty-five of them on sixteen processors, on a node whose request breaker has
     * room for less than thirteen of them at the minimum. None ever holds the minimum, none prepares, and the query
     * goes past its budget to the breaker's limit with nothing spilled. With the share, operators that hold the
     * query's memory between them evenly have each reached it when the query is half way to its budget, which is
     * when {@link #mayArm} lets them prepare, and so have room to prepare in. An operator much smaller than the
     * others stays under it and is left alone, as before.
     * <p>
     * Wherever the budget is twice the configured minimum for every operator counted, 32 MB an operator with the
     * minimum at its 16 MB, the share is no less than the configured minimum and the rule is that minimum, unchanged.
     * Preparing costs each operator its headroom, so on a small budget with many operators what they hold ahead of a
     * spill is itself a large part of the budget, and they spill before the query's state alone would have crossed it.
     */
    public long minSpillBytes() {
        return minSpillBytes;
    }

    /**
     * Counts an operator that may spill in this scope, once, when it is built: the operators of a plan, not the
     * operators a replay builds for a partition, which stand in for the one that spilled. The count only grows; an
     * operator that has finished is not taken out of it, so that the minimum the others answer to does not rise
     * under them. The questions read what this writes without a lock: one asked while an operator is being counted
     * may still get the minimum of before, and is asked again with the next page.
     */
    public synchronized void countSpiller() {
        spillers++;
        // two shares of the budget an operator: it is to prepare at half the budget, not at the whole of it. Rounded
        // up and never less than a byte, so that an operator holding nothing has no share of a budget of a few bytes
        // or of none.
        minSpillBytes = Math.min(configuredMinSpillBytes, Math.max(1L, Math.ceilDiv(budgetBytes, 2L * spillers)));
    }

    /**
     * The one policy, read at an operator's safe point: true when the query's total plus the estimate would cross the
     * budget and the operator holds at least the own-state minimum, see {@link #minSpillBytes()}, so that a crossing
     * does not spill every small operator of the query at once; a smaller operator that trips the breaker fails as it
     * does today.
     */
    public boolean shouldSpill(long ownStateBytes, long estimateBytes) {
        return store != null && ownStateBytes >= minSpillBytes && wouldCrossBudget(estimateBytes);
    }

    /**
     * The backend scope, created on the first call. The backend charges its own buffers to the query's breaker.
     */
    public synchronized SpillScope spillScope() {
        if (store == null) {
            throw new IllegalStateException("spilling is disabled for query [" + queryId + "]");
        }
        if (spillScope == null) {
            spillScope = store.newScope(queryId, blockFactory.breaker());
        }
        return spillScope;
    }

    /**
     * What a driver with an operator that reserves allocates through: a credit breaker over the query's, a local
     * breaker over it, a {@link BigArrays} over it and a child of the query's block factory over both, so that blocks
     * and arrays consume one reservation. Closed when the driver closes; its blocks may still be released afterwards,
     * against the query. Every other driver of the scope allocates as it does without one, on the query's factory and
     * arrays, and only carries the scope.
     */
    public DriverAllocation newDriverAllocation(LocalCircuitBreaker.SizeSettings settings) {
        CreditBreaker credit = new CreditBreaker(blockFactory.breaker());
        LocalCircuitBreaker local = new LocalCircuitBreaker(credit, settings.overReservedBytes(), settings.maxOverReservedBytes());
        BigArrays arrays = blockFactory.bigArrays().withBreakerService(credit.service());
        return new DriverAllocation(credit, local, arrays, blockFactory.newChildFactory(local, arrays));
    }

    public record DriverAllocation(CreditBreaker credit, LocalCircuitBreaker localBreaker, BigArrays bigArrays, BlockFactory blockFactory)
        implements
            Releasable {
        @Override
        public void close() {
            localBreaker.close();
            credit.close();
        }
    }

    /**
     * A new lease, or null once the scope has started closing. Never blocks.
     */
    @Nullable
    public Lease tryAcquire() {
        while (true) {
            int current = leases.get();
            if (current < 0) {
                return null;
            }
            if (leases.compareAndSet(current, current + 1)) {
                return new Lease();
            }
        }
    }

    public int leaseCount() {
        return Math.max(0, leases.get());
    }

    public boolean isClosing() {
        return leases.get() < 0;
    }

    /**
     * Runs when the scope has finished closing: its spilled data is deleted and no backend worker touches it any more.
     * Runs inline if that already happened.
     */
    public void addCloseListener(ActionListener<Void> listener) {
        closed.addListener(listener);
    }

    private void release() {
        int remaining = leases.decrementAndGet();
        assert remaining >= 0 : "lease released twice on " + this;
        if (remaining == 0 && leases.compareAndSet(0, -1)) {
            close();
        }
    }

    private void close() {
        if (closeStarted.compareAndSet(false, true) == false) {
            return;
        }
        // bytes may still be held, pages in an exchange for one: their release needs the query's breaker, not the scope
        ActionListener<Void> done = ActionListener.running(() -> closed.onResponse(null));
        try {
            onClosing.accept(this);
            SpillScope scope;
            synchronized (this) {
                scope = spillScope;
            }
            if (scope == null) {
                done.onResponse(null);
            } else {
                scope.close(ActionListener.wrap(ignored -> done.onResponse(null), e -> {
                    logger.warn(() -> "failed to delete the spilled data of query [" + queryId + "]", e);
                    done.onResponse(null);
                }));
            }
        } catch (RuntimeException e) {
            // a close listener waits for this scope whatever the hook or the backend did
            logger.warn(() -> "failed to close the scope of query [" + queryId + "]", e);
            if (closed.isDone() == false) {
                done.onResponse(null);
            }
        }
    }

    @Override
    public String toString() {
        return "QueryScope[" + queryId + ", leases=" + leases.get() + ", budget=" + budgetBytes + "]";
    }

    /**
     * One holder's claim on the scope. Idempotent: closing it twice releases once.
     */
    public final class Lease implements Releasable {
        private final AtomicBoolean released = new AtomicBoolean();

        private Lease() {}

        public QueryScope scope() {
            return QueryScope.this;
        }

        @Override
        public void close() {
            if (released.compareAndSet(false, true)) {
                release();
            }
        }
    }
}
