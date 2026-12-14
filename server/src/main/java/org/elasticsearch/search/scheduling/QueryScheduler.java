/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.scheduling;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.tasks.RemovedTaskListener;
import org.elasticsearch.tasks.TaskId;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

/**
 * Tracks the queries on this node. A query is identified by the task of its coordinator, the same on every node. It is
 * tracked while one of its {@link QueryPart}s is open or one of its tasks is queued or running on this node.
 * <p>
 * It measures the search waiting of the queries. It only measures: tasks go to their pools unchanged and in
 * order. A query waits while it has tasks queued on the node and none running: a query running fewer tasks than it queued
 * is not waiting. While a query waits, each shard with queued work accumulates the waiting time once, however many of its
 * tasks are queued. Shards are charged when a task leaves the queue.
 * <p>
 * The query's own waiting on the node goes to the {@link QueryLoad} of the executor whose task left the queue, so the loads
 * of its executors add up to it.
 * Each query charges its memory through {@link QueryPart#breaker()}, one breaker for all its parts on the node.
 */
public final class QueryScheduler {

    /**
     * Accumulates the search waiting of one shard.
     */
    @FunctionalInterface
    interface SearchWaitingAccumulator {
        /**
         * @param waitedInNanos the time the shard's work waited, in nanoseconds
         * @param nowInNanos    the time the waiting was measured up to, from the scheduler's clock
         */
        void accumulateSearchWaiting(long waitedInNanos, long nowInNanos);
    }

    /**
     * A shard the tasks of an executor work on, and whether they still have work for it. Only shards with work accumulate
     * waiting, and a shard without work does not get work again.
     */
    public record SearchedShard(IndexShard shard, BooleanSupplier hasWork) {}

    /**
     * A shard as the scheduler tracks it. {@code id} identifies it across the executors of a query.
     */
    record Shard(Object id, SearchWaitingAccumulator searchWaiting, BooleanSupplier hasWork) {}

    private final LongSupplier clock;
    private final CircuitBreaker requestBreaker;
    private final ConcurrentHashMap<TaskId, Query> queries = new ConcurrentHashMap<>();
    /** Sum of the bytes charged through each query's {@link QueryCircuitBreaker}. */
    private final LongAdder totalMemory = new LongAdder();
    /** Queries this node coordinates, admitted or exempt, whose coordination part is still open. */
    private final AtomicInteger coordinatingQueries = new AtomicInteger();
    /** Records a query's peak bytes once, when the query is forgotten. */
    private volatile LongConsumer queryPeak = value -> {};
    /** {@code -1} does not limit how many coordinating queries may be reserved. */
    private volatile int maxInFlightQueries = -1;
    /** Byte limit for memory charged through query circuit breakers. {@code -1} does not limit them. */
    private volatile long maxQueryMemory = -1;
    /** The open parts owned by a task, by the id of the task on this node. */
    private final ConcurrentHashMap<Long, List<QueryPart>> partsByOwner = new ConcurrentHashMap<>();

    /**
     * @param clock the clock waiting is measured with, like {@link System#nanoTime()}
     */
    public QueryScheduler(LongSupplier clock) {
        this(clock, new NoopCircuitBreaker(CircuitBreaker.REQUEST));
    }

    /**
     * @param clock          the clock waiting is measured with, like {@link System#nanoTime()}
     * @param requestBreaker the breaker the queries charge their memory to
     */
    public QueryScheduler(LongSupplier clock, CircuitBreaker requestBreaker) {
        this.clock = clock;
        this.requestBreaker = requestBreaker;
    }

    /**
     * Returns an executor that submits the tasks of the query {@code queryId} to {@code delegate}. The tasks work on
     * {@code shards}, each listed once, which accumulate the waiting into {@link ShardSearchStats#accumulateSearchWaiting}.
     * A query is identified by the task of its coordinator in this cluster, the same on every node.
     *
     * @param load where the query's waiting handed to this executor goes, or {@code null} if it takes none
     */
    public QueryExecutor executor(TaskId queryId, Executor delegate, List<SearchedShard> shards, @Nullable QueryLoad load) {
        List<Shard> searched = new ArrayList<>(shards.size());
        for (SearchedShard shard : shards) {
            ShardSearchStats stats = shard.shard().shardSearchStats();
            searched.add(new Shard(stats, stats::accumulateSearchWaiting, shard.hasWork()));
        }
        return newExecutor(queryId, delegate, searched, load);
    }

    /**
     * Returns an executor that submits the tasks of the query {@code queryId} to {@code delegate}, all working on
     * {@code shard}, which has work as long as they are queued.
     *
     * @param load where the query's waiting handed to this executor goes, or {@code null} if it takes none
     */
    public QueryExecutor executor(TaskId queryId, Executor delegate, IndexShard shard, @Nullable QueryLoad load) {
        ShardSearchStats stats = shard.shardSearchStats();
        return newExecutor(queryId, delegate, List.of(new Shard(stats, stats::accumulateSearchWaiting, () -> true)), load);
    }

    QueryExecutor newExecutor(TaskId queryId, Executor delegate, List<Shard> shards) {
        return newExecutor(queryId, delegate, shards, new QueryLoad());
    }

    QueryExecutor newExecutor(TaskId queryId, Executor delegate, List<Shard> shards, @Nullable QueryLoad load) {
        assert queryId.isSet() : "query id must be set";
        assert shards.stream().map(Shard::id).distinct().count() == shards.size() : "shards listed more than once " + shards;
        return new QueryExecutor(queryId, delegate, shards, load);
    }

    /**
     * Opens a part of the query {@code queryId}, owned by the task {@code ownerId} on this node. Its engine closes it.
     * Removing the owner after the part opened closes it too.
     */
    public QueryPart part(TaskId queryId, long ownerId) {
        return openPart(queryId, ownerId, false);
    }

    /**
     * Opens a part of a query this node coordinates without checking the limits, and counts it. A query under a tracked
     * ancestor uses this, so the count can pass the limit. The count ends when this part closes.
     */
    public QueryPart coordinate(TaskId queryId, long ownerId) {
        coordinatingQueries.incrementAndGet();
        return openPart(queryId, ownerId, true);
    }

    /**
     * The most coordinating queries this node reserves at once. {@code -1} does not limit them.
     */
    public void setMaxInFlightQueries(int maxInFlightQueries) {
        this.maxInFlightQueries = maxInFlightQueries;
    }

    /**
     * Percentage of the heap available to this node that memory charged through query circuit breakers may reach.
     * {@code -1} does not limit them. Bytes charged straight to the node request breaker are not counted.
     */
    public void setMaxQueryMemoryPercent(double maxQueryMemoryPercent) {
        if (maxQueryMemoryPercent < 0) {
            maxQueryMemory = -1;
        } else {
            long available = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
            maxQueryMemory = (long) (available * (maxQueryMemoryPercent / 100.0d));
        }
    }

    /**
     * Reserves one coordinating query when this node is under its limits, opens its part, and counts it. A negative
     * limit is not applied. Throws, and leaves the count unchanged, when that many coordinating queries are already
     * counted or memory charged through the query circuit breakers already holds the configured percentage of the heap
     * available to this node.
     * The query being reserved holds nothing yet. The count ends when this part closes. Memory it still holds, and tasks
     * still queued or running, keep the query tracked without the slot.
     */
    public QueryPart admit(TaskId queryId, org.elasticsearch.tasks.Task task) {
        long ownerId = task.getId();
        String action = task.getAction();
        long maxMemory = maxQueryMemory;
        long usedMemory = totalMemory.sum();
        if (maxMemory >= 0 && usedMemory >= maxMemory) {
            throw new EsRejectedExecutionException(
                "rejected execution of [" + action + "]; query memory [" + usedMemory + "], limit [" + maxMemory + "]",
                false
            );
        }
        int maxQueries = maxInFlightQueries;
        if (maxQueries >= 0) {
            int current = coordinatingQueries.get();
            while (current < maxQueries) {
                if (coordinatingQueries.compareAndSet(current, current + 1)) {
                    return openPart(queryId, ownerId, true);
                }
                current = coordinatingQueries.get();
            }
            throw new EsRejectedExecutionException(
                "rejected execution of [" + action + "]; in-flight queries [" + current + "], limit [" + maxQueries + "]",
                false
            );
        }
        coordinatingQueries.incrementAndGet();
        return openPart(queryId, ownerId, true);
    }

    private QueryPart openPart(TaskId queryId, long ownerId, boolean coordinatedByThisNode) {
        assert queryId.isSet() : "query id must be set";
        QueryPart part = new QueryPart(ownerId, coordinatedByThisNode);
        while (true) {
            Query query = query(queryId);
            synchronized (query) {
                if (query.forgotten) {
                    // it was forgotten meanwhile: track the query again
                    queries.remove(queryId, query);
                    continue;
                }
                if (coordinatedByThisNode) {
                    assert query.coordinatedByThisNode == false : "query [" + queryId + "] is already coordinated by this node";
                    query.coordinatedByThisNode = true;
                }
                query.openParts++;
                if (query.breaker == null) {
                    query.breaker = new QueryCircuitBreaker(requestBreaker, totalMemory, () -> forgetIfIdle(query));
                }
                part.query = query;
                part.breaker = query.breaker;
            }
            break;
        }
        partsByOwner.compute(ownerId, (id, parts) -> {
            List<QueryPart> owned = parts == null ? new ArrayList<>(2) : parts;
            owned.add(part);
            return owned;
        });
        return part;
    }

    /**
     * Closes the parts a task owns when the task is removed.
     */
    public RemovedTaskListener removedTaskListener() {
        return task -> {
            if (partsByOwner.isEmpty() == false) {
                List<QueryPart> owned = partsByOwner.remove(task.getId());
                if (owned != null) {
                    for (QueryPart part : owned) {
                        part.close();
                    }
                }
            }
        };
    }

    /**
     * The bytes the query {@code queryId} holds on this node, or 0 if it is not tracked.
     */
    public long memoryBytes(TaskId queryId) {
        Query query = queries.get(queryId);
        if (query == null) {
            return 0;
        }
        synchronized (query) {
            return query.forgotten || query.breaker == null ? 0 : query.breaker.usedBytes();
        }
    }

    /**
     * The bytes charged through the query circuit breakers on this node.
     */
    public long memoryBytes() {
        return totalMemory.sum();
    }

    /**
     * Whether {@code queryId} is tracked on this node.
     */
    public boolean tracks(TaskId queryId) {
        Query query = queries.get(queryId);
        if (query == null) {
            return false;
        }
        synchronized (query) {
            return query.forgotten == false;
        }
    }

    private Query query(TaskId queryId) {
        return queries.computeIfAbsent(queryId, Query::new);
    }

    /**
     * Where a query's peak bytes are recorded once {@link #untrack} forgets it.
     */
    void onQueryForgotten(LongConsumer queryPeak) {
        this.queryPeak = queryPeak;
    }

    /**
     * Drops a query that has just been forgotten. Its admission slot was released when its coordination part closed.
     * A query that had a breaker records the most bytes it held at once.
     */
    private void untrack(Query query) {
        queries.remove(query.id, query);
        long peak;
        synchronized (query) {
            peak = query.breaker == null ? -1 : query.breaker.peakBytes();
        }
        if (peak >= 0) {
            queryPeak.accept(peak);
        }
    }

    /**
     * The number of queries tracked on this node.
     */
    public int queries() {
        return queries.size();
    }

    /**
     * Queries this node coordinates whose coordination part is still open, including those that skipped admission.
     */
    public int coordinatingQueries() {
        return coordinatingQueries.get();
    }

    /**
     * The open parts owned by a task, by the id of the task. Only for tests.
     */
    Map<Long, List<QueryPart>> ownedParts() {
        return partsByOwner;
    }

    /**
     * Forgets the query if it has no task, no open part and no memory left. A later task or part of the same query
     * tracks it again from scratch, as when a search opens a new context on the node for its fetch phase.
     */
    private void forgetIfIdle(Query query) {
        boolean forget;
        synchronized (query) {
            forget = query.forgetIfIdle();
        }
        if (forget) {
            untrack(query);
        }
    }

    /**
     * A part of a query on this node, such as a search context or the coordination. It keeps the query tracked until it
     * closes. Its memory is the query's.
     */
    public final class QueryPart implements Releasable {
        /** The id of the task whose removal closes the part. */
        private final long owner;
        /** Closing this part releases the admission slot it reserved. */
        private final boolean holdsAdmissionSlot;
        /** The query the part keeps tracked while it is open. */
        private Query query;
        private QueryCircuitBreaker breaker;
        /** Guarded by the query. */
        private boolean closed;

        private QueryPart(long owner, boolean holdsAdmissionSlot) {
            this.owner = owner;
            this.holdsAdmissionSlot = holdsAdmissionSlot;
        }

        /**
         * The query's breaker on this node, shared by all its parts. It is a child of the request breaker.
         */
        public CircuitBreaker breaker() {
            return breaker;
        }

        /**
         * A breaker service that returns {@link #breaker()} as the request breaker, to allocate {@link BigArrays}
         * through the query.
         */
        public CircuitBreakerService breakerService(CircuitBreakerService next) {
            return new QueryCircuitBreaker.Service(next, breaker);
        }

        /**
         * Big arrays that charge the query, or {@code bigArrays} itself if it charges no breaker.
         */
        public BigArrays bigArrays(BigArrays bigArrays) {
            CircuitBreakerService next = bigArrays.breakerService();
            return next == null ? bigArrays : bigArrays.withBreakerService(breakerService(next));
        }

        /**
         * The bytes the query holds on this node.
         */
        long memoryBytes() {
            return breaker.usedBytes();
        }

        /**
         * The most bytes the query held at once on this node.
         */
        public long peakMemoryBytes() {
            return breaker.peakBytes();
        }

        boolean isClosed() {
            synchronized (query) {
                return closed;
            }
        }

        /**
         * Ends the part. A part that holds the admission slot releases it here, before the query is forgotten. A
         * multi-search starts its next item once this search has answered, while a local shard task may still be
         * running. Memory the query still holds stays under the memory limit. The query stays tracked while it has
         * tasks queued or running, or memory left.
         */
        @Override
        public void close() {
            boolean forget;
            synchronized (query) {
                if (closed) {
                    return;
                }
                closed = true;
                query.openParts--;
                if (holdsAdmissionSlot) {
                    int left = coordinatingQueries.decrementAndGet();
                    assert left >= 0 : left;
                }
                forget = query.forgetIfIdle();
            }
            if (forget) {
                untrack(query);
            }
            partsByOwner.computeIfPresent(owner, (id, parts) -> {
                parts.remove(this);
                return parts.isEmpty() ? null : parts;
            });
        }
    }

    /**
     * Submits the tasks of a query to the executor it wraps and tracks them for the query. Its state is guarded by the
     * query its tasks are submitted for.
     */
    public final class QueryExecutor implements Executor {
        private final TaskId queryId;
        private final Executor delegate;
        private final List<Shard> shards;
        @Nullable
        private final QueryLoad load;
        /** Tasks submitted and not started. */
        private int queuedTasks;
        /** The waiting of the query when this executor last charged its shards, or started queuing. */
        private long chargedWaitedNanos;
        /** The state of each of {@link #shards} in the query, while {@link #shared}. */
        private QueuedShard[] queuedShards;
        /** Whether other executors of the query queued at the same time, so its shards are charged through the query. */
        private boolean shared;

        private QueryExecutor(TaskId queryId, Executor delegate, List<Shard> shards, QueryLoad load) {
            this.queryId = queryId;
            this.delegate = delegate;
            this.shards = shards;
            this.load = load;
        }

        @Override
        public void execute(Runnable runnable) {
            execute(runnable, delegate);
        }

        /**
         * Submits a task to {@code via} instead of the executor this one wraps, tracked like the other tasks of this
         * executor.
         */
        public void execute(Runnable runnable, Executor via) {
            Task task = new Task(this, runnable);
            onQueued(task);
            try {
                via.execute(runnable instanceof AbstractRunnable ? task : new PlainTask(task));
            } catch (RuntimeException e) {
                onCompleted(task);
                throw e;
            }
        }
    }

    /**
     * Counts the task as queued for its query, tracking the query if it has no other task.
     */
    private void onQueued(Task task) {
        TaskId queryId = task.executor.queryId;
        while (true) {
            Query query = query(queryId);
            synchronized (query) {
                if (query.forgotten) {
                    // its last task completed or its last part closed meanwhile: track the query again
                    queries.remove(queryId, query);
                    continue;
                }
                query.queued(task.executor, clock);
            }
            task.query = query;
            return;
        }
    }

    private void onStarted(Task task) {
        synchronized (task.query) {
            task.started = true;
            // a task its delegate queued before throwing was completed when the delegate threw
            if (task.completed == false) {
                task.query.started(task.executor, clock);
            }
        }
    }

    /**
     * The task completed, or was rejected before it started. Only the first call for a task counts.
     */
    private void onCompleted(Task task) {
        Query query = task.query;
        synchronized (query) {
            if (task.completed) {
                return;
            }
            task.completed = true;
            query.completed(task, clock);
            if (query.forgetIfIdle() == false) {
                return;
            }
        }
        untrack(query);
    }

    /**
     * The tasks of one query on this node, guarded by itself.
     * <p>
     * The query keeps the total time it waited on the node. When a task leaves the queue, its shards are charged the part
     * of that total they were not charged yet, so a task never touches the other shards of the query.
     * <p>
     * An executor remembers what its shards were charged up to. When other executors of the query queue at the same time,
     * the query remembers it for each shard instead, so a shard they share is charged once.
     */
    private static final class Query {
        final TaskId id;
        int queuedTasks;
        int runningTasks;
        /** The time the query waited on the node, up to {@link #waitedUpToNanos}. */
        long waitedNanos;
        /** The last time {@link #waitedNanos} was brought up to date. */
        long waitedUpToNanos;
        /** The part of {@link #waitedNanos} handed to the loads of its executors. */
        long handedOutWaitedNanos;
        /** The executors with tasks queued. */
        int queuingExecutors;
        /** The executor with tasks queued while no other has any, so it is shared once another joins. */
        QueryExecutor alone;
        /** The shards of the shared executors, by id. */
        Map<Object, QueuedShard> queuedShards;
        /** Parts of the query not closed. */
        int openParts;
        /** Whether a coordination part was opened for this query on this node. */
        boolean coordinatedByThisNode;
        /** Whether the query had no task, no open part and no memory left, and is no longer tracked. */
        boolean forgotten;
        /** Created by its first part. */
        QueryCircuitBreaker breaker;

        Query(TaskId id) {
            this.id = id;
        }

        boolean isWaiting() {
            return runningTasks == 0 && queuedTasks > 0;
        }

        boolean isIdle() {
            return runningTasks == 0 && queuedTasks == 0 && openParts == 0 && (breaker == null || breaker.usedBytes() == 0);
        }

        /**
         * Marks the query forgotten if it is idle, and returns whether it did. The caller then stops tracking it.
         */
        boolean forgetIfIdle() {
            if (forgotten || isIdle() == false) {
                return false;
            }
            forgotten = true;
            return true;
        }

        /**
         * Brings {@link #waitedNanos} up to now. Called before a change that can start or stop the waiting, and before the
         * waiting is read while the query waits, so the clock is read only then.
         */
        private void tick(LongSupplier clock) {
            long now = clock.getAsLong();
            if (isWaiting()) {
                waitedNanos += now - waitedUpToNanos;
            }
            waitedUpToNanos = now;
        }

        void queued(QueryExecutor executor, LongSupplier clock) {
            boolean joins = executor.queuedTasks++ == 0;
            // the query starts waiting, or an executor starts queuing while it waits
            if (runningTasks == 0 && (queuedTasks == 0 || joins)) {
                tick(clock);
            }
            queuedTasks++;
            if (joins) {
                join(executor);
            }
        }

        void started(QueryExecutor executor, LongSupplier clock) {
            // the query stops waiting
            if (runningTasks == 0) {
                tick(clock);
            }
            queuedTasks--;
            runningTasks++;
            leaveQueue(executor);
        }

        void completed(Task task, LongSupplier clock) {
            if (task.started) {
                // the query starts waiting
                if (runningTasks == 1 && queuedTasks > 0) {
                    tick(clock);
                }
                runningTasks--;
            } else {
                // rejected before it started: it leaves the queue while the query may wait
                if (runningTasks == 0) {
                    tick(clock);
                }
                queuedTasks--;
                leaveQueue(task.executor);
            }
        }

        /**
         * The executor has its first task queued: its shards are charged from the waiting so far, or, once shared, from where
         * the query has them.
         */
        private void join(QueryExecutor executor) {
            executor.chargedWaitedNanos = waitedNanos;
            if (queuingExecutors++ == 0) {
                alone = executor;
                return;
            }
            if (alone != null) {
                share(alone);
                alone = null;
            }
            share(executor);
        }

        /**
         * Moves what the shards of the executor were charged up to into the query, where the other executors that queue the
         * same shards find it.
         */
        private void share(QueryExecutor executor) {
            if (queuedShards == null) {
                queuedShards = new HashMap<>();
            }
            if (executor.queuedShards == null) {
                executor.queuedShards = new QueuedShard[executor.shards.size()];
            }
            for (int i = 0; i < executor.shards.size(); i++) {
                join(executor, i);
            }
            executor.shared = true;
        }

        /**
         * Adds the executor to the state of its {@code i}th shard in the query. A shard none of the executors still has work
         * for is charged from where this executor is, so the time it had no work is not charged.
         */
        private QueuedShard join(QueryExecutor executor, int i) {
            Shard shard = executor.shards.get(i);
            QueuedShard queued = queuedShards.get(shard.id());
            if (queued == null) {
                queued = new QueuedShard();
                queuedShards.put(shard.id(), queued);
            }
            if (queued.hasWork() == false) {
                queued.chargedWaitedNanos = executor.chargedWaitedNanos;
            }
            queued.hasWork.add(shard.hasWork());
            executor.queuedShards[i] = queued;
            return queued;
        }

        /**
         * A task of the executor left the queue. Hands the query's remaining waiting to the executor's load, if any, charges
         * the shards their waiting, and forgets them if nothing else is queued.
         */
        private void leaveQueue(QueryExecutor executor) {
            if (executor.load != null && handedOutWaitedNanos != waitedNanos) {
                executor.load.addWaiting(waitedNanos - handedOutWaitedNanos);
                handedOutWaitedNanos = waitedNanos;
            }
            if (executor.chargedWaitedNanos != waitedNanos) {
                charge(executor);
            }
            if (--executor.queuedTasks > 0) {
                return;
            }
            queuingExecutors--;
            if (executor.shared == false) {
                assert alone == executor && queuingExecutors == 0 : "executor of query [" + id + "] is neither alone nor shared";
                alone = null;
                return;
            }
            for (int i = 0; i < executor.queuedShards.length; i++) {
                unshare(executor, i);
            }
            executor.shared = false;
        }

        /**
         * Drops the executor from the state of its {@code i}th shard in the query, and the state with the last executor.
         */
        private void unshare(QueryExecutor executor, int i) {
            QueuedShard queued = executor.queuedShards[i];
            if (queued == null) {
                return;
            }
            executor.queuedShards[i] = null;
            queued.hasWork.remove(executor.shards.get(i).hasWork());
            if (queued.hasWork.isEmpty()) {
                queuedShards.remove(executor.shards.get(i).id());
            }
        }

        /**
         * Charges the shards of the executor that have work the waiting since they were last charged. A shard without work
         * leaves its waiting to the other executors of the query that work on it.
         */
        private void charge(QueryExecutor executor) {
            for (int i = 0; i < executor.shards.size(); i++) {
                Shard shard = executor.shards.get(i);
                if (shard.hasWork().getAsBoolean() == false) {
                    if (executor.shared) {
                        unshare(executor, i);
                    }
                    continue;
                }
                long chargedWaitedNanos;
                if (executor.shared) {
                    QueuedShard queued = executor.queuedShards[i];
                    if (queued == null) {
                        // the shard got work again after it had none, which the engines do not do: it joins again
                        queued = join(executor, i);
                    }
                    chargedWaitedNanos = queued.chargedWaitedNanos;
                    queued.chargedWaitedNanos = waitedNanos;
                } else {
                    chargedWaitedNanos = executor.chargedWaitedNanos;
                }
                if (waitedNanos > chargedWaitedNanos) {
                    shard.searchWaiting().accumulateSearchWaiting(waitedNanos - chargedWaitedNanos, waitedUpToNanos);
                }
            }
            executor.chargedWaitedNanos = waitedNanos;
        }
    }

    /**
     * A shard of the shared executors of a query.
     */
    private static final class QueuedShard {
        /** The waiting of the query the shard was charged up to. */
        long chargedWaitedNanos;
        /** {@link Shard#hasWork} of each shared executor with tasks queued for the shard. */
        final List<BooleanSupplier> hasWork = new ArrayList<>(1);

        /**
         * Whether one of the shared executors still has work for the shard.
         */
        boolean hasWork() {
            for (BooleanSupplier supplier : hasWork) {
                if (supplier.getAsBoolean()) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * A task submitted through a {@link QueryExecutor}. It keeps the rejection, failure and force execution behavior of the
     * {@link AbstractRunnable} it wraps. Its query is set before it is submitted to the delegate; its flags are guarded by
     * its query.
     */
    private final class Task extends AbstractRunnable {
        final QueryExecutor executor;
        final Runnable delegate;
        Query query;
        boolean started;
        boolean completed;

        Task(QueryExecutor executor, Runnable delegate) {
            this.executor = executor;
            this.delegate = delegate;
        }

        @Override
        public boolean isForceExecution() {
            return delegate instanceof AbstractRunnable abstractRunnable && abstractRunnable.isForceExecution();
        }

        @Override
        protected void doRun() {
            onStarted(this);
            try {
                delegate.run();
            } finally {
                onCompleted(this);
            }
        }

        @Override
        public void onFailure(Exception e) {
            // thrown by a plain runnable, or by the failure handling of an AbstractRunnable: rethrow it as they would unwrapped
            if (e instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new IllegalStateException(e);
        }

        @Override
        public void onRejection(Exception e) {
            onCompleted(this);
            ((AbstractRunnable) delegate).onRejection(e);
        }

        @Override
        public void onAfter() {
            if (started == false) {
                // rejected: the delegate did not run, so it did not call its own onAfter
                onCompleted(this);
                ((AbstractRunnable) delegate).onAfter();
            }
        }

        @Override
        public String toString() {
            return delegate.toString();
        }
    }

    /**
     * A {@link Task} that wraps a plain {@link Runnable}, submitted as a plain {@link Runnable} so the executor handles it,
     * and rejects it, as it would the runnable.
     */
    private record PlainTask(Task task) implements Runnable {
        @Override
        public void run() {
            task.run();
        }

        @Override
        public String toString() {
            return task.toString();
        }
    }
}
