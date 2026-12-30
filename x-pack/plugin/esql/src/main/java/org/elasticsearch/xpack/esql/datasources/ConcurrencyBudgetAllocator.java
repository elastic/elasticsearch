/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionGate;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.QueryAdmission;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages per-source-node concurrency budgets across active external-source operators. Each
 * registered source plan node receives a fair share of the total concurrency budget
 * ({@code max(MIN_PERMITS_PER_QUERY, totalBudget / activeCount)}), dynamically rebalanced as
 * operators register and deregister. When the total budget is 0 (concurrency limiting disabled),
 * all registrations return unlimited budgets.
 *
 * <p>Note: a single ESQL query with multiple external-file sources (joins, unions, LOOKUP, etc.)
 * registers separate budgets per source plan node for per-source and synchronous fairness, while
 * sources sharing a set {@code TaskId} select a shared {@link QueryAsyncGroup} (lower-only async
 * cap) and count once in per-query fair-share accounting (unset IDs count separately).
 */
class ConcurrencyBudgetAllocator implements AdmissionGate {

    private static final Logger logger = LogManager.getLogger(ConcurrencyBudgetAllocator.class);

    static final int MIN_PERMITS_PER_QUERY = 2;

    private final int totalBudget;
    private final long acquireTimeoutMs;
    private final AdmissionTracker tracker;
    private final String scheme;
    private final Set<QueryConcurrencyBudget> activeBudgets = ConcurrentHashMap.newKeySet();
    private final Object rebalanceLock = new Object();
    private final Map<TaskId, QueryAsyncGroup> activeQueries = new HashMap<>();
    private int unsetCount;

    ConcurrencyBudgetAllocator(int totalBudget, long acquireTimeoutMs) {
        this(totalBudget, acquireTimeoutMs, AdmissionTracker.NOOP);
    }

    ConcurrencyBudgetAllocator(int totalBudget, long acquireTimeoutMs, AdmissionTracker tracker) {
        this(totalBudget, acquireTimeoutMs, tracker, null);
    }

    ConcurrencyBudgetAllocator(int totalBudget, long acquireTimeoutMs, AdmissionTracker tracker, String scheme) {
        this.totalBudget = totalBudget;
        this.acquireTimeoutMs = acquireTimeoutMs;
        this.tracker = tracker == null ? AdmissionTracker.NOOP : tracker;
        this.scheme = scheme;
        this.tracker.register(this);
    }

    ConcurrencyBudgetAllocator(int totalBudget) {
        this(totalBudget, QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS);
    }

    /**
     * Registers a new source-node with no {@code TaskId} and returns its concurrency budget.
     */
    QueryConcurrencyBudget register() {
        return register(null);
    }

    /**
     * Registers a new source-node and returns its concurrency budget, rebalancing existing
     * budgets. A set {@code queryId} selects a shared {@link QueryAsyncGroup} (lower-only async
     * cap) and counts once in per-query fair-share accounting; unset IDs count individually, and
     * synchronous permits remain per-source.
     */
    QueryConcurrencyBudget register(@Nullable TaskId queryId) {
        if (totalBudget <= 0) {
            return QueryConcurrencyBudget.UNLIMITED;
        }
        final QueryConcurrencyBudget budget;
        final List<Runnable> completions;
        final int count;
        synchronized (rebalanceLock) {
            QueryAsyncGroup group = null;
            if (queryId == null || queryId.isSet() == false) {
                unsetCount++;
            } else {
                group = activeQueries.computeIfAbsent(queryId, id -> new QueryAsyncGroup());
            }
            budget = new QueryConcurrencyBudget(MIN_PERMITS_PER_QUERY, acquireTimeoutMs, this, tracker, queryId, group);
            if (group != null) {
                group.addSourceLocked(budget);
            }
            activeBudgets.add(budget);
            completions = rebalanceLocked();
            count = activeBudgets.size();
        }
        InlineCompletionDrain.run(completions);
        logger.debug("Registered query budget [{}], active sources [{}], per-source permits [{}]", queryId, count, computePerQuery(count));
        return budget;
    }

    /**
     * Removes a query's budget and rebalances remaining active budgets.
     */
    void deregister(QueryConcurrencyBudget budget) {
        final List<Runnable> completions;
        final int count;
        final boolean removed;
        synchronized (rebalanceLock) {
            removed = activeBudgets.remove(budget);
            if (removed) {
                TaskId queryId = budget.queryId();
                if (queryId == null || queryId.isSet() == false) {
                    unsetCount--;
                } else {
                    QueryAsyncGroup group = activeQueries.get(queryId);
                    if (group != null && group.removeSourceLocked(budget) == 0) {
                        activeQueries.remove(queryId);
                    }
                }
                completions = rebalanceLocked();
                count = activeBudgets.size();
            } else {
                completions = List.of();
                count = 0;
            }
        }
        if (removed) {
            InlineCompletionDrain.run(completions);
            logger.debug(
                "Deregistered query budget [{}], active sources [{}], per-source permits [{}]",
                budget.queryId(),
                count,
                computePerQuery(count)
            );
        }
    }

    /**
     * Rebalances per-source permits and per-query async caps under {@link #rebalanceLock},
     * returning grant completions to drain off-lock via {@link InlineCompletionDrain}.
     */
    private List<Runnable> rebalanceLocked() {
        int count = activeBudgets.size();
        if (count == 0) {
            return List.of();
        }
        int perSource = computePerQuery(count);
        int perQuery = computePerQuery(activeQueries.size() + unsetCount);
        Set<QueryAsyncGroup> raised = new HashSet<>();
        for (QueryAsyncGroup group : activeQueries.values()) {
            // Widen to long before clamping so k * perSource cannot overflow to a negative cap.
            int asyncCap = (int) Math.min((long) group.sourceCount() * perSource, perQuery);
            if (group.updateCapLocked(asyncCap)) {
                raised.add(group);
            }
        }
        List<Runnable> completions = new ArrayList<>();
        for (QueryConcurrencyBudget budget : activeBudgets) {
            if (budget.isClosed() == false) {
                QueryAsyncGroup group = budget.asyncGroup();
                completions.addAll(budget.rebalanceCollect(perSource, group != null && raised.contains(group)));
            }
        }
        return completions;
    }

    private int computePerQuery(int activeCount) {
        if (activeCount <= 0) {
            return totalBudget;
        }
        return Math.max(MIN_PERMITS_PER_QUERY, totalBudget / activeCount);
    }

    /** Returns the number of currently registered source budgets (historical name). */
    int activeQueryCount() {
        return activeBudgets.size();
    }

    int totalBudget() {
        return totalBudget;
    }

    @Override
    public String name() {
        return scheme == null ? AdmissionTracker.GATE_BUDGET : AdmissionTracker.budget(scheme);
    }

    @Override
    public int holders() {
        int held = 0;
        for (QueryConcurrencyBudget budget : activeBudgets) {
            held += budget.holders();
        }
        return held;
    }

    /**
     * Lock-free per-query async read cap shared across sibling sources of a set {@code TaskId}.
     * If all handles for a {@code TaskId} close and a new handle registers with the same
     * {@code TaskId} while closed siblings still hold in-flight GETs, the new group starts at
     * {@code held = 0}; any brief excess is bounded by the per-source cap ({@code k = 1 => cap = p_src}).
     */
    static final class QueryAsyncGroup {
        // High 32 bits: cap (>= 0); low 32 bits: held (>= 0). Packed so cap updates and slot claims
        // share one atomic state and cannot overshoot the cap via a held ABA across a cap drop.
        private final AtomicLong state = new AtomicLong();
        private volatile List<QueryConcurrencyBudget> sources = List.of();
        private final AtomicInteger nextWakeIdx = new AtomicInteger();

        private static int capOf(long packed) {
            return (int) (packed >>> 32);
        }

        private static int heldOf(long packed) {
            return (int) packed;
        }

        private static long pack(int cap, int held) {
            return (((long) cap) << 32) | (held & 0xFFFF_FFFFL);
        }

        void addSourceLocked(QueryConcurrencyBudget budget) {
            List<QueryConcurrencyBudget> current = sources;
            List<QueryConcurrencyBudget> next = new ArrayList<>(current.size() + 1);
            next.addAll(current);
            next.add(budget);
            sources = List.copyOf(next);
        }

        int removeSourceLocked(QueryConcurrencyBudget budget) {
            List<QueryConcurrencyBudget> current = sources;
            List<QueryConcurrencyBudget> next = new ArrayList<>(current.size());
            for (QueryConcurrencyBudget b : current) {
                if (b != budget) {
                    next.add(b);
                }
            }
            sources = List.copyOf(next);
            return next.size();
        }

        int sourceCount() {
            return sources.size();
        }

        boolean hasCapacity() {
            long current = state.get();
            return heldOf(current) < capOf(current);
        }

        boolean tryAcquire() {
            while (true) {
                long current = state.get();
                int held = heldOf(current);
                int cap = capOf(current);
                if (held >= cap) {
                    return false;
                }
                if (state.compareAndSet(current, pack(cap, held + 1))) {
                    return true;
                }
            }
        }

        /**
         * Releases one group slot. Every release must be followed by {@link #wakeSources()} so a
         * sibling scan observes the released state even across concurrent cap decreases.
         */
        void release() {
            while (true) {
                long current = state.get();
                int held = heldOf(current);
                assert held > 0 : "release() called without held async permit, held=" + held;
                if (held <= 0) {
                    return;
                }
                if (state.compareAndSet(current, pack(capOf(current), held - 1))) {
                    return;
                }
            }
        }

        boolean updateCapLocked(int newCap) {
            assert newCap >= 0 : "cap=" + newCap;
            long prev = state.getAndUpdate(current -> pack(newCap, heldOf(current)));
            return newCap > capOf(prev);
        }

        /**
         * Scans sibling sources in rotating round-robin order while group slots remain available,
         * skipping closed or idle siblings ({@code !hasQueuedAsyncWaiters()}) without taking their
         * source lock. Invoked after every {@link #release()} so concurrent cap decreases cannot
         * strand a queued waiter.
         */
        void wakeSources() {
            List<QueryConcurrencyBudget> snapshot = sources;
            int size = snapshot.size();
            if (size == 0) {
                return;
            }
            int start = Math.floorMod(nextWakeIdx.getAndIncrement(), size);
            for (int i = 0; i < size && hasCapacity(); i++) {
                QueryConcurrencyBudget target = snapshot.get((start + i) % size);
                // Ordering: enqueue publishes queuedAsyncWaiters++ before its post-enqueue
                // grantIfSpare() recheck, and releaseAsync() frees its slot before reading
                // hasQueuedAsyncWaiters(). Seeing false guarantees the recheck runs after the
                // release or a later state update; if capacity is gone by then, the next release
                // or cap increase retries the wakeup, so skipping idle siblings unlocked is safe.
                if (target.isClosed() == false && target.hasQueuedAsyncWaiters()) {
                    try {
                        target.wakeAsyncWaiters();
                    } catch (RuntimeException e) {
                        logger.warn("failed to wake sibling async waiters", e);
                    }
                }
            }
        }
    }
}
