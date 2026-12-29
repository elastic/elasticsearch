/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.search.stats;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.common.metrics.CounterMetric;
import org.elasticsearch.common.metrics.ExponentiallyWeightedMovingRate;
import org.elasticsearch.common.metrics.MeanMetric;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.SearchOperationListener;
import org.elasticsearch.search.internal.ReaderContext;
import org.elasticsearch.search.internal.SearchContext;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.IntToLongFunction;

import static java.util.Collections.emptyMap;

public final class ShardSearchStats implements SearchOperationListener {
    private final StatsHolder totalStats;
    private final CounterMetric openContexts = new CounterMetric();
    private volatile Map<String, StatsHolder> groupsStats = emptyMap();
    private final SearchStatsSettings searchStatsSettings;
    private final TaskLoadAttribution.Target searchLoadTarget = this::accumulateSearchLoad;
    // null without windows
    @Nullable
    private volatile Windows windows;

    public ShardSearchStats(SearchStatsSettings searchStatsSettings) {
        this.searchStatsSettings = searchStatsSettings;
        this.totalStats = new StatsHolder(searchStatsSettings);
    }

    /**
     * Returns the stats, including group specific stats. If the groups are null/0 length, then nothing
     * is returned for them. If they are set, then only groups provided will be returned, or
     * {@code _all} for all groups.
     */
    public SearchStats stats(String... groups) {
        // one time for all the rates, so they are comparable
        long now = System.nanoTime();
        Windows windows = this.windows;
        SearchStats.Stats total = totalStats.stats(now, windows == null ? List.of() : windows.stats(now));
        Map<String, SearchStats.Stats> groupsSt = null;
        if (CollectionUtils.isEmpty(groups) == false) {
            groupsSt = Maps.newMapWithExpectedSize(groupsStats.size());
            if (groups.length == 1 && groups[0].equals("_all")) {
                for (Map.Entry<String, StatsHolder> entry : groupsStats.entrySet()) {
                    groupsSt.put(entry.getKey(), entry.getValue().stats(now, List.of()));
                }
            } else {
                for (Map.Entry<String, StatsHolder> entry : groupsStats.entrySet()) {
                    if (Regex.simpleMatch(groups, entry.getKey())) {
                        groupsSt.put(entry.getKey(), entry.getValue().stats(now, List.of()));
                    }
                }
            }
        }
        return new SearchStats(total, openContexts.count(), groupsSt);
    }

    @Override
    public void onPreQueryPhase(SearchContext searchContext) {
        computeStats(
            searchContext,
            searchContext.hasOnlySuggest() ? statsHolder -> statsHolder.suggestCurrent.inc() : statsHolder -> statsHolder.queryCurrent.inc()
        );
    }

    @Override
    public void onFailedQueryPhase(SearchContext searchContext) {
        computeStats(searchContext, statsHolder -> {
            if (searchContext.hasOnlySuggest()) {
                statsHolder.suggestCurrent.dec();
            } else {
                statsHolder.queryCurrent.dec();
                statsHolder.queryFailure.inc();
            }
        });
    }

    @Override
    public void onQueryPhase(SearchContext searchContext, long tookInNanos) {
        chargeTook(searchContext, TaskLoadAttribution.chargedByPool(), tookInNanos);
        computeStats(searchContext, searchContext.hasOnlySuggest() ? statsHolder -> {
            statsHolder.suggestMetric.inc(tookInNanos);
            statsHolder.suggestCurrent.dec();
        } : statsHolder -> {
            statsHolder.queryMetric.inc(tookInNanos);
            statsHolder.queryCurrent.dec();
        });
    }

    @Override
    public void onPreFetchPhase(SearchContext searchContext) {
        // the fetch can complete on a thread that is not a task of its pool
        searchContext.fetchChargedByPool(TaskLoadAttribution.chargedByPool());
        computeStats(searchContext, statsHolder -> statsHolder.fetchCurrent.inc());
    }

    @Override
    public void onFailedFetchPhase(SearchContext searchContext) {
        computeStats(searchContext, statsHolder -> {
            statsHolder.fetchCurrent.dec();
            statsHolder.fetchFailure.inc();
        });
    }

    @Override
    public void onFetchPhase(SearchContext searchContext, long tookInNanos) {
        chargeTook(searchContext, searchContext.fetchChargedByPool(), tookInNanos);
        computeStats(searchContext, statsHolder -> {
            statsHolder.fetchMetric.inc(tookInNanos);
            statsHolder.fetchCurrent.dec();
        });
    }

    @Override
    public void onDfsPhase(SearchContext searchContext, long tookInNanos) {
        chargeTook(searchContext, TaskLoadAttribution.chargedByPool(), tookInNanos);
    }

    /**
     * Charges the took time of a phase to the search load of its groups, and to that of the shard when its pool does not charge
     * the time of its tasks, like the pools of system indices.
     */
    private void chargeTook(SearchContext searchContext, boolean chargedByPool, long tookInNanos) {
        long nowInNanos = System.nanoTime();
        // the CPU time of the phase is not measured, so it counts as all of it
        if (chargedByPool == false) {
            totalStats.addSearchLoad(tookInNanos, tookInNanos, nowInNanos);
        }
        forEachGroup(searchContext, statsHolder -> statsHolder.addSearchLoad(tookInNanos, tookInNanos, nowInNanos));
    }

    private void computeStats(SearchContext searchContext, Consumer<StatsHolder> consumer) {
        consumer.accept(totalStats);
        forEachGroup(searchContext, consumer);
    }

    private void forEachGroup(SearchContext searchContext, Consumer<StatsHolder> consumer) {
        var groupStats = searchContext.groupStats();
        if (groupStats != null) {
            for (String group : groupStats) {
                consumer.accept(groupStats(group));
            }
        }
    }

    private StatsHolder groupStats(String group) {
        StatsHolder stats = groupsStats.get(group);
        if (stats == null) {
            synchronized (this) {
                stats = groupsStats.get(group);
                if (stats == null) {
                    stats = new StatsHolder(searchStatsSettings);
                    groupsStats = Maps.copyMapWithAddedEntry(groupsStats, group, stats);
                }
            }
        }
        return stats;
    }

    @Override
    public void onNewReaderContext(ReaderContext readerContext) {
        openContexts.inc();
    }

    @Override
    public void onFreeReaderContext(ReaderContext readerContext) {
        openContexts.dec();
    }

    @Override
    public void onNewScrollContext(ReaderContext readerContext) {
        totalStats.scrollCurrent.inc();
    }

    @Override
    public void onFreeScrollContext(ReaderContext readerContext) {
        totalStats.scrollCurrent.dec();
        assert totalStats.scrollCurrent.count() >= 0;
        totalStats.scrollMetric.inc(TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - readerContext.getStartTimeInNano()));
    }

    /**
     * Splits the load of this shard between {@code loadWindows}. Set once, when the shard is created.
     */
    public void setLoadWindows(SearchLoadWindows loadWindows) {
        assert windows == null : "the load windows of a shard are set once";
        assert loadWindows.count() >= 1 && loadWindows.count() <= SearchLoadWindows.MAX_COUNT : loadWindows.count() + " windows";
        windows = new Windows(loadWindows, totalStats.lambdaInInverseNanos, totalStats.startNanos);
    }

    /**
     * The window of {@code leaf} when the segments of this shard span several windows, or -1 when there is nothing to split.
     */
    public int splitWindowOf(LeafReaderContext leaf) {
        Windows windows = this.windows;
        return windows == null ? -1 : windows.splitWindowOf(leaf);
    }

    /**
     * The number of windows of this shard, 0 without windows.
     */
    public int windowCount() {
        Windows windows = this.windows;
        return windows == null ? 0 : windows.load.length;
    }

    /**
     * Charges the time of tasks to the search load of this shard, all of it to {@code window}.
     */
    public TaskLoadAttribution.Target windowTarget(int window) {
        return (nanos, cpuNanos, finishNanos) -> {
            totalStats.addSearchLoad(nanos, cpuNanos, finishNanos);
            Windows windows = this.windows;
            if (windows != null) {
                windows.addToWindow(window, nanos, cpuNanos, finishNanos);
            }
        };
    }

    /**
     * Charges the time of tasks to the search load of this shard.
     */
    public TaskLoadAttribution.Target searchLoadTarget() {
        return searchLoadTarget;
    }

    /**
     * Charges the time of tasks equally to {@code shards}, or {@code null} when there are none.
     */
    @Nullable
    public static TaskLoadAttribution.Target target(List<ShardSearchStats> shards) {
        if (shards.isEmpty()) {
            return null;
        }
        return (nanos, cpuNanos, finishNanos) -> charge(shards, nanos, cpuNanos, finishNanos);
    }

    /**
     * Charges {@code nanos}, and the {@code cpuNanos} in it, equally to {@code shards}.
     */
    public static void charge(List<ShardSearchStats> shards, long nanos, long cpuNanos, long finishNanos) {
        assert nanos >= 0 : nanos;
        assert cpuNanos >= 0 && cpuNanos <= nanos : cpuNanos + " of " + nanos;
        if (shards.isEmpty()) {
            return;
        }
        long share = nanos / shards.size();
        long remainder = nanos % shards.size();
        long cpuShare = cpuNanos / shards.size();
        long cpuRemainder = cpuNanos % shards.size();
        for (ShardSearchStats shard : shards) {
            shard.accumulateSearchLoad(remainder-- > 0 ? share + 1 : share, cpuRemainder-- > 0 ? cpuShare + 1 : cpuShare, finishNanos);
        }
    }

    /**
     * Charges {@code nanos}, and the {@code cpuNanos} in it, to {@code shards} in proportion to the first
     * {@code shards.size()} {@code weights}, or equally when they are all 0.
     */
    public static void charge(List<ShardSearchStats> shards, long[] weights, long nanos, long cpuNanos, long finishNanos) {
        charge(shards, weights, null, nanos, cpuNanos, finishNanos);
    }

    /**
     * Like {@link #charge(List, long[], long, long, long)}, and splits each shard's share between its windows by
     * {@code windowWeights}, see {@link #accumulateSearchLoad(long, long, long, long[])}.
     *
     * @param windowWeights indexed like {@code shards}, {@code null} or holding {@code null} where unknown
     */
    public static void charge(
        List<ShardSearchStats> shards,
        long[] weights,
        @Nullable long[][] windowWeights,
        long nanos,
        long cpuNanos,
        long finishNanos
    ) {
        assert nanos >= 0 : nanos;
        assert cpuNanos >= 0 && cpuNanos <= nanos : cpuNanos + " of " + nanos;
        assert weights.length >= shards.size() : weights.length + " < " + shards.size();
        split(
            shards.size(),
            i -> weights[i],
            nanos,
            cpuNanos,
            (i, shareNanos, shareCpuNanos) -> shards.get(i)
                .accumulateSearchLoad(shareNanos, shareCpuNanos, finishNanos, windowWeights == null ? null : windowWeights[i])
        );
    }

    /**
     * The part of a {@link #split} for the {@code i}th weight.
     */
    @FunctionalInterface
    public interface Share {
        void accept(int i, long nanos, long cpuNanos);
    }

    /**
     * Splits {@code nanos}, and the {@code cpuNanos} in it, between {@code parts} in proportion to their weights, or equally when they
     * are all 0. The parts add up to {@code nanos} and {@code cpuNanos}, and none has more CPU time than time.
     */
    public static void split(int parts, IntToLongFunction weights, long nanos, long cpuNanos, Share share) {
        assert nanos >= 0 : nanos;
        assert cpuNanos >= 0 && cpuNanos <= nanos : cpuNanos + " of " + nanos;
        if (parts == 0) {
            return;
        }
        double totalWeight = 0.0;
        for (int i = 0; i < parts; i++) {
            long weight = weights.applyAsLong(i);
            assert weight >= 0 : weight;
            totalWeight += weight;
        }
        if (totalWeight == 0.0) {
            long each = nanos / parts;
            long remainder = nanos % parts;
            long cpuEach = cpuNanos / parts;
            long cpuRemainder = cpuNanos % parts;
            for (int i = 0; i < parts; i++) {
                share.accept(i, remainder-- > 0 ? each + 1 : each, cpuRemainder-- > 0 ? cpuEach + 1 : cpuEach);
            }
            return;
        }
        // rounds the cumulative shares, so the shares add up to nanos and cpuNanos, but no part gets more CPU time than time
        double weightSoFar = 0.0;
        long charged = 0;
        long cpuCharged = 0;
        for (int i = 0; i < parts; i++) {
            weightSoFar += weights.applyAsLong(i);
            double fraction = weightSoFar / totalWeight;
            long upTo = Math.min(nanos, Math.round(nanos * fraction));
            if (upTo > charged) {
                long cpu = Math.min(Math.min(cpuNanos, Math.round(cpuNanos * fraction)) - cpuCharged, upTo - charged);
                share.accept(i, upTo - charged, cpu);
                charged = upTo;
                cpuCharged += cpu;
            }
        }
    }

    /**
     * The total time charged to the search load of this shard, in nanoseconds.
     */
    public long totalSearchLoadNanos() {
        return totalStats.searchLoadNanos.sum();
    }

    /**
     * Accumulates the recent search load for this shard, and the part of it spent on CPU.
     *
     * @param tookInNanos the duration of the search work being accounted for, in nanoseconds
     * @param cpuInNanos  the part of {@code tookInNanos} spent on CPU
     * @param nowInNanos  the current monotonic time, in nanoseconds, obtained from
     *                    {@link System#nanoTime()}, used as the timestamp for the load sample
     */
    public void accumulateSearchLoad(long tookInNanos, long cpuInNanos, long nowInNanos) {
        accumulateSearchLoad(tookInNanos, cpuInNanos, nowInNanos, null);
    }

    /**
     * Like {@link #accumulateSearchLoad(long, long, long)}. On a shard whose segments span several windows, splits the load by
     * {@code windowWeights}, or else by the documents of each window.
     *
     * @param windowWeights what the search read from each window, indexed by window, or {@code null} if unknown
     */
    public void accumulateSearchLoad(long tookInNanos, long cpuInNanos, long nowInNanos, @Nullable long[] windowWeights) {
        totalStats.addSearchLoad(tookInNanos, cpuInNanos, nowInNanos);
        Windows windows = this.windows;
        if (windows != null) {
            windows.addSearchLoad(tookInNanos, cpuInNanos, nowInNanos, windowWeights);
        }
    }

    /**
     * Accumulates the recent search waiting for this shard: the time a query waited with work for it queued on the node.
     *
     * @param waitedInNanos the time waited, in nanoseconds
     * @param nowInNanos    the time the waiting was measured up to, from {@link System#nanoTime()}
     */
    public void accumulateSearchWaiting(long waitedInNanos, long nowInNanos) {
        accumulateSearchWaiting(waitedInNanos, nowInNanos, ALL_WINDOWS);
    }

    /**
     * Means every window that holds segments of the shard, see {@link #accumulateSearchWaiting(long, long, long)}.
     */
    public static final long ALL_WINDOWS = -1L;

    /**
     * Like {@link #accumulateSearchWaiting(long, long)}. On a shard whose segments span several windows, each window the waiting
     * work reads gets all of the waiting, since each of them waited.
     *
     * @param windowsWaiting the windows the waiting work reads, bit {@code w} for window {@code w}, or {@link #ALL_WINDOWS}
     *                       when the work does not know yet which segments it reads
     */
    public void accumulateSearchWaiting(long waitedInNanos, long nowInNanos, long windowsWaiting) {
        totalStats.recentSearchWaiting.addIncrement(waitedInNanos, nowInNanos);
        Windows windows = this.windows;
        if (windows != null) {
            windows.addSearchWaiting(waitedInNanos, nowInNanos, windowsWaiting);
        }
    }

    /**
     * Notes the windows of the segments of {@code reader}, which a search of this shard is about to read, unless they were noted
     * for the same reader less than {@link #WINDOWS_MAX_AGE_NANOS} ago: a segment changes window as it ages.
     */
    public void observeReader(IndexReader reader) {
        if (windows != null) {
            observeReader(reader, System.nanoTime());
        }
    }

    void observeReader(IndexReader reader, long nowInNanos) {
        Windows windows = this.windows;
        if (windows != null) {
            windows.observe(reader, nowInNanos);
        }
    }

    private static boolean hasWeight(@Nullable long[] weights) {
        if (weights != null) {
            for (long weight : weights) {
                if (weight > 0) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * How long the windows of the segments of a reader stay valid.
     */
    static final long WINDOWS_MAX_AGE_NANOS = TimeUnit.MINUTES.toNanos(1);

    /**
     * The windows of the segments of the reader a search of the shard read last: the single window they are all in, or else the
     * documents in each window.
     *
     * @param window the window of all the segments, or -1 if they span several
     */
    private record SegmentWindows(Object readerKey, long notedAtNanos, int window, long[] documents) {}

    /**
     * The load, CPU and waiting rates of each window of a shard.
     */
    private static final class Windows {
        private final SearchLoadWindows loadWindows;
        private final ExponentiallyWeightedMovingRate[] load;
        private final ExponentiallyWeightedMovingRate[] cpu;
        private final ExponentiallyWeightedMovingRate[] waiting;
        /**
         * {@code null} until a search reads the shard: until then, its load goes to the totals only.
         */
        @Nullable
        private volatile SegmentWindows segmentWindows;

        /**
         * @param startNanos the start of the totals' rates, so the rates of the windows are comparable with them
         */
        Windows(SearchLoadWindows loadWindows, double lambdaInInverseNanos, long startNanos) {
            this.loadWindows = loadWindows;
            int count = loadWindows.count();
            assert count > 0 : count;
            load = new ExponentiallyWeightedMovingRate[count];
            cpu = new ExponentiallyWeightedMovingRate[count];
            waiting = new ExponentiallyWeightedMovingRate[count];
            for (int w = 0; w < count; w++) {
                load[w] = new ExponentiallyWeightedMovingRate(lambdaInInverseNanos, startNanos);
                cpu[w] = new ExponentiallyWeightedMovingRate(lambdaInInverseNanos, startNanos);
                waiting[w] = new ExponentiallyWeightedMovingRate(lambdaInInverseNanos, startNanos);
            }
        }

        void observe(IndexReader reader, long nowInNanos) {
            // wrapped readers share the cache key of the reader they wrap, so the windows are noted once per refresh
            IndexReader.CacheHelper cacheHelper = reader.getReaderCacheHelper();
            Object readerKey = cacheHelper == null ? reader : cacheHelper.getKey();
            SegmentWindows noted = segmentWindows;
            if (noted != null && noted.readerKey == readerKey && nowInNanos - noted.notedAtNanos < WINDOWS_MAX_AGE_NANOS) {
                return;
            }
            long[] documents = new long[load.length];
            int window = -1;
            for (LeafReaderContext leaf : reader.leaves()) {
                int leafWindow = loadWindows.windowOf(leaf);
                assert leafWindow >= 0 && leafWindow < load.length : leafWindow + " of " + load.length + " windows";
                documents[leafWindow] += leaf.reader().maxDoc();
                window = window == -1 || window == leafWindow ? leafWindow : -2;
            }
            segmentWindows = new SegmentWindows(readerKey, nowInNanos, Math.max(window, -1), documents);
        }

        void addSearchLoad(long nanos, long cpuNanos, long nowInNanos, @Nullable long[] weights) {
            assert weights == null || weights.length == load.length : weights.length + " weights for " + load.length + " windows";
            split(weights, nanos, cpuNanos, (window, share, cpuShare) -> {
                load[window].addIncrement(share, nowInNanos);
                if (cpuShare > 0) {
                    cpu[window].addIncrement(cpuShare, nowInNanos);
                }
            });
        }

        int splitWindowOf(LeafReaderContext leaf) {
            SegmentWindows noted = segmentWindows;
            return noted == null || noted.window >= 0 ? -1 : loadWindows.windowOf(leaf);
        }

        void addToWindow(int window, long nanos, long cpuNanos, long nowInNanos) {
            load[window].addIncrement(nanos, nowInNanos);
            if (cpuNanos > 0) {
                cpu[window].addIncrement(cpuNanos, nowInNanos);
            }
        }

        void addSearchWaiting(long nanos, long nowInNanos, long windowsWaiting) {
            SegmentWindows noted = segmentWindows;
            if (noted == null) {
                return;
            }
            if (noted.window >= 0) {
                waiting[noted.window].addIncrement(nanos, nowInNanos);
                return;
            }
            boolean charged = false;
            for (int w = 0; w < waiting.length; w++) {
                if (noted.documents[w] > 0 && (windowsWaiting & (1L << w)) != 0) {
                    waiting[w].addIncrement(nanos, nowInNanos);
                    charged = true;
                }
            }
            if (charged == false) {
                // the windows the work reads hold no segments anymore, so it waits on all of them
                for (int w = 0; w < waiting.length; w++) {
                    if (noted.documents[w] > 0) {
                        waiting[w].addIncrement(nanos, nowInNanos);
                    }
                }
            }
        }

        /**
         * Gives all of {@code nanos} to the window of the shard's segments, or splits it by {@code weights}, or else by the documents
         * in each window, when they span several.
         */
        private void split(@Nullable long[] weights, long nanos, long cpuNanos, Share consumer) {
            SegmentWindows noted = segmentWindows;
            if (noted == null) {
                return;
            }
            if (noted.window >= 0) {
                consumer.accept(noted.window, nanos, cpuNanos);
            } else {
                long[] by = hasWeight(weights) ? weights : noted.documents;
                if (hasWeight(by) == false) {
                    // no documents in any window: nothing to charge
                    return;
                }
                ShardSearchStats.split(by.length, i -> by[i], nanos, cpuNanos, consumer);
            }
        }

        List<SearchStats.WindowStats> stats(long nowInNanos) {
            List<SearchStats.WindowStats> stats = new ArrayList<>(load.length);
            for (int w = 0; w < load.length; w++) {
                stats.add(
                    new SearchStats.WindowStats(
                        loadWindows.name(w),
                        load[w].getRate(nowInNanos),
                        waiting[w].getRate(nowInNanos),
                        cpu[w].getRate(nowInNanos)
                    )
                );
            }
            return stats;
        }
    }

    static final class StatsHolder {
        final MeanMetric queryMetric = new MeanMetric();
        final MeanMetric fetchMetric = new MeanMetric();
        /* We store scroll statistics in microseconds because with nanoseconds we run the risk of overflowing the total stats if there are
         * many scrolls. For example, on a system with 2^24 scrolls that have been executed, each executing for 2^10 seconds, then using
         * nanoseconds would require a numeric representation that can represent at least 2^24 * 2^10 * 10^9 > 2^24 * 2^10 * 2^29 = 2^63
         * which exceeds the largest value that can be represented by a long. By using microseconds, we enable capturing one-thousand
         * times as many scrolls (i.e., billions of scrolls which at one per second would take 32 years to occur), or scrolls that execute
         * for one-thousand times as long (i.e., scrolls that execute for almost twelve days on average).
         */
        final MeanMetric scrollMetric = new MeanMetric();
        final MeanMetric suggestMetric = new MeanMetric();
        final CounterMetric queryCurrent = new CounterMetric();
        final CounterMetric fetchCurrent = new CounterMetric();
        final CounterMetric scrollCurrent = new CounterMetric();
        final CounterMetric suggestCurrent = new CounterMetric();

        final CounterMetric queryFailure = new CounterMetric();
        final CounterMetric fetchFailure = new CounterMetric();

        final ExponentiallyWeightedMovingRate recentSearchLoad;
        final ExponentiallyWeightedMovingRate recentSearchCpu;
        final ExponentiallyWeightedMovingRate recentSearchWaiting;
        final LongAdder searchLoadNanos = new LongAdder();
        final double lambdaInInverseNanos;
        final long startNanos;

        StatsHolder(SearchStatsSettings searchStatsSettings) {
            lambdaInInverseNanos = Math.log(2.0) / searchStatsSettings.getRecentReadLoadHalfLifeForNewShards().nanos();
            long now = System.nanoTime();
            startNanos = now;
            this.recentSearchLoad = new ExponentiallyWeightedMovingRate(lambdaInInverseNanos, now);
            this.recentSearchCpu = new ExponentiallyWeightedMovingRate(lambdaInInverseNanos, now);
            this.recentSearchWaiting = new ExponentiallyWeightedMovingRate(lambdaInInverseNanos, now);
        }

        void addSearchLoad(long nanos, long cpuNanos, long nowInNanos) {
            recentSearchLoad.addIncrement(nanos, nowInNanos);
            searchLoadNanos.add(nanos);
            if (cpuNanos > 0) {
                recentSearchCpu.addIncrement(cpuNanos, nowInNanos);
            }
        }

        SearchStats.Stats stats(long now, List<SearchStats.WindowStats> windows) {
            return new SearchStats.Stats(
                queryMetric.count(),
                TimeUnit.NANOSECONDS.toMillis(queryMetric.sum()),
                queryCurrent.count(),
                queryFailure.count(),
                fetchMetric.count(),
                TimeUnit.NANOSECONDS.toMillis(fetchMetric.sum()),
                fetchCurrent.count(),
                fetchFailure.count(),
                scrollMetric.count(),
                TimeUnit.MICROSECONDS.toMillis(scrollMetric.sum()),
                scrollCurrent.count(),
                suggestMetric.count(),
                TimeUnit.NANOSECONDS.toMillis(suggestMetric.sum()),
                suggestCurrent.count(),
                recentSearchLoad.getRate(now),
                recentSearchWaiting.getRate(now),
                recentSearchCpu.getRate(now),
                0.0,
                0.0,
                0.0,
                windows
            );
        }
    }
}
