/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.scheduling;

import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.search.stats.CoordinatorSearchLoad;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.index.shard.ShardId;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.ToLongFunction;

/**
 * Charges the coordination work of one query on this node to the indices it reads, split by their number of shards. Work of a query
 * that reads no index goes to {@link CoordinatorSearchLoad#chargeUnattributed}. The waiting goes to each index in full, as the
 * waiting of a shard goes to each shard with work queued.
 *
 * <p>What the tasks ran and waited adds up until the query is {@link #complete}, and is split once then. What is charged afterwards
 * is split as it comes. The merges of shard results are charged as they run, see {@link #mergeOf}.</p>
 */
public final class CoordinatorQueryLoad implements TaskLoadAttribution.Target {

    private final CoordinatorSearchLoad node;
    private volatile Map<Index, Set<Integer>> shards = new ConcurrentHashMap<>();
    // guarded by this
    private long pendingNanos;
    private long pendingCpuNanos;
    private long pendingWaitingInNanos;
    private boolean completed;

    public CoordinatorQueryLoad(CoordinatorSearchLoad node) {
        this.node = node;
    }

    /**
     * Adds a shard the query reads, as the query learns them. A shard retried on another copy counts once.
     */
    public void addShard(ShardId shardId) {
        shards.computeIfAbsent(shardId.getIndex(), ignored -> ConcurrentHashMap.newKeySet()).add(shardId.id());
    }

    /**
     * Replaces the shards the query reads, when it learns that some are not read after all.
     */
    public void setShards(Collection<ShardId> shardIds) {
        Map<Index, Set<Integer>> replacement = new ConcurrentHashMap<>();
        for (ShardId shardId : shardIds) {
            replacement.computeIfAbsent(shardId.getIndex(), ignored -> ConcurrentHashMap.newKeySet()).add(shardId.id());
        }
        shards = replacement;
    }

    /**
     * A target for the tasks that merge shard results. It charges each task right away to the indices whose results it took in, by how
     * much their {@code consumed} count grew since the previous task. When none grew it splits as the previous task did, and by shards
     * until one did.
     *
     * @param consumed the number of results consumed so far from each index
     */
    public TaskLoadAttribution.Target mergeOf(ToLongFunction<Index> consumed) {
        Map<Index, Long> charged = new HashMap<>();
        Map<Index, Long> weights = new HashMap<>();
        return (nanos, cpuNanos, finishNanos) -> {
            List<Index> indices = new ArrayList<>(shards.keySet());
            if (indices.isEmpty()) {
                node.chargeUnattributed(nanos, cpuNanos, finishNanos);
                return;
            }
            synchronized (charged) {
                boolean grew = false;
                Map<Index, Long> grown = new HashMap<>();
                for (Index index : indices) {
                    long total = consumed.applyAsLong(index);
                    long before = charged.getOrDefault(index, 0L);
                    grew |= total > before;
                    grown.put(index, Math.max(0L, total - before));
                    charged.put(index, Math.max(before, total));
                }
                if (grew) {
                    weights.clear();
                    weights.putAll(grown);
                }
                ShardSearchStats.split(
                    indices.size(),
                    i -> weights.isEmpty() ? shards.get(indices.get(i)).size() : weights.getOrDefault(indices.get(i), 0L),
                    nanos,
                    cpuNanos,
                    (i, shareNanos, shareCpuNanos) -> node.charge(indices.get(i), shareNanos, shareCpuNanos, finishNanos)
                );
            }
        };
    }

    /**
     * Charges the task running on this thread to the indices of the query, unless it is charged already.
     */
    public void attribute() {
        TaskLoadAttribution.attribute(this);
    }

    @Override
    public void charge(long nanos, long cpuNanos, long finishNanos) {
        synchronized (this) {
            if (completed == false) {
                pendingNanos += nanos;
                pendingCpuNanos += cpuNanos;
                return;
            }
        }
        split(nanos, cpuNanos, finishNanos);
    }

    /**
     * Adds the time the query waited while its coordination work was queued.
     *
     * @param nowInNanos the time the waiting was measured up to, from {@link System#nanoTime()}
     */
    public void chargeWaiting(long waitedInNanos, long nowInNanos) {
        synchronized (this) {
            if (completed == false) {
                pendingWaitingInNanos += waitedInNanos;
                return;
            }
        }
        splitWaiting(waitedInNanos, nowInNanos);
    }

    /**
     * Splits what the query ran and waited between its indices. Call it when the query is over, on every path; later calls charge
     * nothing.
     *
     * @param nowInNanos the time the query completed, from {@link System#nanoTime()}
     */
    public void complete(long nowInNanos) {
        long nanos;
        long cpuNanos;
        long waitedInNanos;
        synchronized (this) {
            completed = true;
            nanos = pendingNanos;
            cpuNanos = pendingCpuNanos;
            waitedInNanos = pendingWaitingInNanos;
            pendingNanos = 0;
            pendingCpuNanos = 0;
            pendingWaitingInNanos = 0;
        }
        if (nanos > 0) {
            split(nanos, cpuNanos, nowInNanos);
        }
        if (waitedInNanos > 0) {
            splitWaiting(waitedInNanos, nowInNanos);
        }
    }

    private void split(long nanos, long cpuNanos, long nowInNanos) {
        Map<Index, Set<Integer>> shards = this.shards;
        List<Index> indices = new ArrayList<>(shards.keySet());
        if (indices.isEmpty()) {
            node.chargeUnattributed(nanos, cpuNanos, nowInNanos);
            return;
        }
        ShardSearchStats.split(indices.size(), i -> shards.get(indices.get(i)).size(), nanos, cpuNanos, (i, shareNanos, shareCpuNanos) -> {
            node.charge(indices.get(i), shareNanos, shareCpuNanos, nowInNanos);
        });
    }

    private void splitWaiting(long waitedInNanos, long nowInNanos) {
        if (shards.isEmpty()) {
            node.chargeUnattributedWaiting(waitedInNanos, nowInNanos);
            return;
        }
        for (Index index : shards.keySet()) {
            node.chargeWaiting(index, waitedInNanos, nowInNanos);
        }
    }
}
