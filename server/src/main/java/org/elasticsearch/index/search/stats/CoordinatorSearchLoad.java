/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.search.stats;

import org.elasticsearch.common.metrics.ExponentiallyWeightedMovingRate;
import org.elasticsearch.index.Index;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * The recent load, CPU and waiting of the coordination work of queries on this node, per index, as moving rates in threads with the
 * half-life of {@link ShardSearchStats}. Coordination work is the reduces, merges and exchanges of a query that are not tied to a
 * shard, so it runs on the node that coordinates the query, whether or not that node holds a shard of the index. Work that no
 * index took is kept apart, see {@link #unattributed()}.
 */
public final class CoordinatorSearchLoad {

    /** Rates below this, in threads, are noise: an index that decayed under it is forgotten. */
    static final double NEGLIGIBLE_RATE = 1e-4;

    private final SearchStatsSettings searchStatsSettings;
    private final Map<Index, Rates> byIndex = new ConcurrentHashMap<>();
    private final Rates unattributed;
    private final LongAdder totalNanos = new LongAdder();
    private final LongSupplier nanoClock;
    private final long startInNanos;

    public CoordinatorSearchLoad(SearchStatsSettings searchStatsSettings) {
        this(searchStatsSettings, System::nanoTime);
    }

    /**
     * @param nanoClock the clock the charges are timed with and the rates are read at, like {@link System#nanoTime()}
     */
    public CoordinatorSearchLoad(SearchStatsSettings searchStatsSettings, LongSupplier nanoClock) {
        this.searchStatsSettings = searchStatsSettings;
        this.nanoClock = nanoClock;
        // every rate averages over the time since the node started, so an index first charged late does not read as a burst
        this.startInNanos = nanoClock.getAsLong();
        this.unattributed = new Rates(searchStatsSettings, startInNanos);
    }

    /**
     * Charges {@code nanos}, and the {@code cpuNanos} in it, to {@code index}.
     *
     * @param nowInNanos the time the work completed, on the clock of this load
     */
    public void charge(Index index, long nanos, long cpuNanos, long nowInNanos) {
        totalNanos.add(nanos);
        update(index, rates -> rates.addLoad(nanos, cpuNanos, nowInNanos));
    }

    /**
     * Charges the time a query waited while its coordination work was queued to {@code index}, measured up to {@code nowInNanos}.
     */
    public void chargeWaiting(Index index, long waitedInNanos, long nowInNanos) {
        update(index, rates -> rates.addWaiting(waitedInNanos, nowInNanos));
    }

    /**
     * Charges {@code nanos} of load that no index can take, because the query reads none.
     */
    public void chargeUnattributed(long nanos, long cpuNanos, long nowInNanos) {
        totalNanos.add(nanos);
        unattributed.addLoad(nanos, cpuNanos, nowInNanos);
    }

    /**
     * Charges the time a query waited while its coordination work was queued to the work that no index took.
     */
    public void chargeUnattributedWaiting(long waitedInNanos, long nowInNanos) {
        unattributed.addWaiting(waitedInNanos, nowInNanos);
    }

    /**
     * The recent coordinator rates of each index with coordination work, except those that decayed to nothing.
     */
    public Map<Index, SearchStats.Stats> stats() {
        long now = nanoClock.getAsLong();
        Map<Index, SearchStats.Stats> result = new HashMap<>();
        byIndex.forEach((index, rates) -> {
            if (rates.isNegligible(now) == false) {
                result.put(index, rates.stats(now));
            }
        });
        return result;
    }

    /**
     * Forgets the indices that are {@code gone}, and those whose rates decayed to nothing without a charge for a half-life. An index
     * that is still being charged keeps its entry, however small its rates are, so that they can build up.
     */
    public void prune(Predicate<Index> gone) {
        long now = nanoClock.getAsLong();
        long idleInNanos = searchStatsSettings.getRecentReadLoadHalfLifeForNewShards().nanos();
        for (Index index : byIndex.keySet()) {
            byIndex.computeIfPresent(
                index,
                (ignored, rates) -> gone.test(index) || (rates.isNegligible(now) && now - rates.lastChargedInNanos >= idleInNanos)
                    ? null
                    : rates
            );
        }
    }

    int indices() {
        return byIndex.size();
    }

    /**
     * The recent coordinator rates of the work that no index took.
     */
    public SearchStats.Stats unattributed() {
        return unattributed.stats(nanoClock.getAsLong());
    }

    /**
     * The time charged to the indices or to {@link #unattributed()} since the node started, in nanoseconds.
     */
    public long totalChargedNanos() {
        return totalNanos.sum();
    }

    /** Updates the rates of {@code index} while holding its entry, so that {@link #prune} cannot remove them in between. */
    private void update(Index index, Consumer<Rates> update) {
        byIndex.compute(index, (ignored, rates) -> {
            Rates updated = rates != null ? rates : new Rates(searchStatsSettings, startInNanos);
            update.accept(updated);
            return updated;
        });
    }

    private static final class Rates {
        final ExponentiallyWeightedMovingRate load;
        final ExponentiallyWeightedMovingRate cpu;
        final ExponentiallyWeightedMovingRate waiting;
        /** Only written while holding the entry of the index, like the rates. */
        long lastChargedInNanos;

        Rates(SearchStatsSettings searchStatsSettings, long startInNanos) {
            double lambdaInInverseNanos = Math.log(2.0) / searchStatsSettings.getRecentReadLoadHalfLifeForNewShards().nanos();
            load = new ExponentiallyWeightedMovingRate(lambdaInInverseNanos, startInNanos);
            cpu = new ExponentiallyWeightedMovingRate(lambdaInInverseNanos, startInNanos);
            waiting = new ExponentiallyWeightedMovingRate(lambdaInInverseNanos, startInNanos);
            lastChargedInNanos = startInNanos;
        }

        void addLoad(long nanos, long cpuNanos, long nowInNanos) {
            load.addIncrement(nanos, nowInNanos);
            if (cpuNanos > 0) {
                cpu.addIncrement(cpuNanos, nowInNanos);
            }
            lastChargedInNanos = Math.max(lastChargedInNanos, nowInNanos);
        }

        void addWaiting(long waitedInNanos, long nowInNanos) {
            waiting.addIncrement(waitedInNanos, nowInNanos);
            lastChargedInNanos = Math.max(lastChargedInNanos, nowInNanos);
        }

        SearchStats.Stats stats(long now) {
            return SearchStats.Stats.coordinator(load.getRate(now), waiting.getRate(now), cpu.getRate(now));
        }

        boolean isNegligible(long now) {
            return load.getRate(now) < NEGLIGIBLE_RATE && waiting.getRate(now) < NEGLIGIBLE_RATE && cpu.getRate(now) < NEGLIGIBLE_RATE;
        }
    }
}
