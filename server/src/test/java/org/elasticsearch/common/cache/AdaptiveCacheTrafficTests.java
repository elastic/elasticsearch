/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.common.cache;

import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Locale;
import java.util.function.IntUnaryOperator;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * Compares stock LRU, fixed LFU with periodic aging, and adaptive eviction on synthetic traffic. Seeds are fixed so the numbers are
 * reproducible; run with {@code -Dtests.output=always} to see the table.
 */
public class AdaptiveCacheTrafficTests extends ESTestCase {

    private static final int REQUESTS = 600_000;
    private static final long CAPACITY = 2_000;

    private record Result(double lru, double fixedLfu, double adaptive, AdaptiveEviction.Stats stats) {}

    private static double replay(CacheTraffic traffic, Cache<Integer, Boolean> cache) throws Exception {
        for (int key : traffic.keys) {
            cache.computeIfAbsent(key, k -> Boolean.TRUE);
        }
        Cache.Stats s = cache.stats();
        return (double) s.getHits() / (s.getHits() + s.getMisses());
    }

    private static Result run(CacheTraffic traffic, long capacity, IntUnaryOperator weight) throws Exception {
        Cache<Integer, Boolean> lru = newCache(capacity, false, weight);
        Cache<Integer, Boolean> adaptive = newCache(capacity, true, weight);
        double l = replay(traffic, lru);
        double a = replay(traffic, adaptive);
        return new Result(l, fixedLfuHitRatio(traffic, capacity, weight), a, adaptive.adaptiveStats());
    }

    private static double fixedLfuHitRatio(CacheTraffic traffic, long capacity, IntUnaryOperator weight) {
        FixedLfu fixedLfu = new FixedLfu(capacity);
        int hits = 0;
        for (int key : traffic.keys) {
            if (fixedLfu.access(key, weight.applyAsInt(key)) == AdaptiveEvictionController.Ghost.HIT) {
                hits++;
            }
        }
        return (double) hits / traffic.keys.length;
    }

    public void testScenarios() throws Exception {
        final long seed = 2;
        List<Supplier<CacheTraffic>> scenarios = List.of(
            () -> CacheTraffic.zipf(REQUESTS, seed),
            () -> CacheTraffic.drift(REQUESTS, seed),
            () -> CacheTraffic.shift(REQUESTS, seed),
            () -> CacheTraffic.scans(REQUESTS, seed),
            () -> CacheTraffic.recency(REQUESTS, seed),
            () -> CacheTraffic.phaseMix(REQUESTS, seed)
        );
        logger.info(
            String.format(
                Locale.ROOT,
                "%n%-18s %9s %10s %10s %10s   follow[lru,lfu] switches%n",
                "scenario",
                "LRU",
                "fixed LFU",
                "adaptive",
                "gain/LRU"
            )
        );
        double[] lru = new double[scenarios.size()];
        double[] fixedLfu = new double[scenarios.size()];
        double[] adaptive = new double[scenarios.size()];
        for (int i = 0; i < scenarios.size(); i++) {
            CacheTraffic traffic = scenarios.get(i).get();
            Result r = run(traffic, CAPACITY, k -> 1);
            lru[i] = r.lru();
            fixedLfu[i] = r.fixedLfu();
            adaptive[i] = r.adaptive();
            AdaptiveEviction.Stats st = r.stats();
            logger.info(
                String.format(
                    Locale.ROOT,
                    "%-18s %9.4f %10.4f %10.4f %+10.4f   [%.2f, %.2f] %d%n",
                    traffic.name,
                    r.lru(),
                    r.fixedLfu(),
                    r.adaptive(),
                    r.adaptive() - r.lru(),
                    st.followShare()[0],
                    st.followShare()[1],
                    st.switches()
                )
            );
        }
        // qualitative expectations established in simulation: never clearly worse than LRU, clearly better where frequency matters
        for (int i = 0; i < lru.length; i++) {
            assertThat("scenario " + i, adaptive[i], greaterThanOrEqualTo(lru[i] - 0.01));
        }
        assertThat(adaptive[0], greaterThan(lru[0] + 0.05));   // stationary zipf
        assertThat(adaptive[1], greaterThan(lru[1] + 0.095));  // slow drift: needs the short default LFU memory (655k: +0.092)
        assertThat(adaptive[2], greaterThan(lru[2] + 0.07));   // abrupt re-rank: needs the early aging of a stale LFU history
        assertThat(adaptive[3], greaterThan(lru[3] + 0.05));   // zipf + scans
        assertThat(adaptive[5], greaterThan(lru[5] + 0.043));  // phase mix
        assertThat("mixed phases", adaptive[5], greaterThan(fixedLfu[5] + 0.05));
    }

    public void testLargeScanResults() throws Exception {
        CacheTraffic scans = CacheTraffic.scans(REQUESTS, 2);
        // One in 64 one-off scan results occupies a tenth of the available cache.
        Result result = run(scans, CAPACITY, key -> key >= CacheTraffic.OFF_SCAN && (key - CacheTraffic.OFF_SCAN) % 64 == 0 ? 200 : 1);
        logger.info("large scan results: LRU [{}], fixed LFU [{}], adaptive [{}]", result.lru(), result.fixedLfu(), result.adaptive());
        assertThat(result.adaptive(), greaterThan(result.lru()));
        // Large one-offs should preserve almost all hits that LFU gets when those same scan results weigh one each.
        assertThat(result.adaptive(), greaterThanOrEqualTo(fixedLfuHitRatio(scans, CAPACITY, key -> 1) - 0.002));
    }

    private static Cache<Integer, Boolean> newCache(long capacity, boolean adaptive, IntUnaryOperator weight) {
        CacheBuilder<Integer, Boolean> b = CacheBuilder.<Integer, Boolean>builder()
            .setMaximumWeight(capacity)
            .weigher((k, v) -> weight.applyAsInt(k));
        if (adaptive) {
            b.setAdaptiveEviction(AdaptiveEviction.<Integer>builder().seed(1).build());
        }
        return b.build();
    }
}
