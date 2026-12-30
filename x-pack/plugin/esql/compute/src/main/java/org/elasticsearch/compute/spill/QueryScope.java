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
 * One query on one node: its spill budget and, when spilling is on, its spilled data. The scope counts nothing itself:
 * its breaker, block factory and {@link BigArrays} are the query's own on this node, and what the query holds is read
 * from where that breaker is counted, through {@link Memory}. It owns the lazily created {@link SpillScope}.
 * <p>
 * The scope lives as long as any lease on it does: each compute of the query on this node holds one for as long as it
 * runs, and computes that overlap share the scope. When the last lease goes, the scope closes asynchronously: its
 * spilled data is deleted and, once no backend worker touches it any more, {@link #addCloseListener} subscribers run. A
 * scope that has started closing hands out no further leases; the registry then creates a fresh one for the same query,
 * which is correct because nothing spilled has to survive the gap. Memory may outlive the scope, a page still buffered
 * in an exchange for one: it is released against the query's breaker, which needs no scope.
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
         * The bytes the query holds on this node now.
         */
        long usedBytes();
    }

    private final String queryId;
    private final BlockFactory blockFactory;
    private final Memory memory;
    private volatile long budgetBytes;
    @Nullable
    private final SpillStore store;
    private final Executor codecExecutor;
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
     * @param budgetBytes the soft limit: what the query may hold on this node before its operators are asked to spill
     * @param minSpillBytes the own-state minimum below which an operator never spills, see {@link #shouldSpill}
     * @param store the backend, or null when spilling is off
     * @param codecExecutor where the query's run writers serialize, a pool a codec task may wait on an append in
     * @param onClosing called once, when the last lease is released and before the asynchronous close starts; the
     *                  registry uses it to drop the entry, so that a new scope may be created while this one closes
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
     * Replaces the budget for the rest of the query: the test pragma's value, applied by every compute of the query on
     * the node before any of its drivers runs.
     */
    public void setBudgetBytes(long budgetBytes) {
        this.budgetBytes = budgetBytes;
    }

    /**
     * The bytes the query holds on this node now, reservations included. Not free: for a decision use
     * {@link #wouldCrossBudget} or {@link #halfWayToBudget}.
     */
    public long usedBytes() {
        return memory.usedBytes();
    }

    /**
     * The soft signal: true when charging {@code estimateBytes} more would take the query past its budget. Reading it
     * never changes any count; the caller decides what to do about it.
     */
    public boolean wouldCrossBudget(long estimateBytes) {
        return memory.usedBytes() + estimateBytes > budgetBytes;
    }

    /**
     * True once the query holds half its budget: the point at which an operator that is still small prepares to spill.
     */
    public boolean halfWayToBudget() {
        return memory.usedBytes() * 2 >= budgetBytes;
    }

    /**
     * The own-state minimum of {@link #shouldSpill}: what an operator holds before it acquires its spill headroom.
     */
    public long minSpillBytes() {
        return minSpillBytes;
    }

    /**
     * Replaces the own-state minimum for the rest of the query: the test pragma's value.
     */
    public void setMinSpillBytes(long minSpillBytes) {
        this.minSpillBytes = minSpillBytes;
    }

    /**
     * The one policy, read at an operator's safe point: true when the query's total plus the estimate would cross the
     * budget and the operator holds at least the own-state minimum, so that a crossing does not spill every small
     * operator of the query at once; a smaller operator that trips the breaker fails as it does today.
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
     * What a driver that reserves allocates through: a credit breaker over the query's, a local breaker over it, a
     * {@link BigArrays} over it and a child of the query's block factory over both, so that blocks and arrays consume
     * one reservation. Closed when the driver closes; its blocks may still be released afterwards, against the query.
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
