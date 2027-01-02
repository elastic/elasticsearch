/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.KeyedSpill;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;

import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * The driver context, the query scope and the breakers of one of the regimes spilling adds while it is not triggered,
 * shared by the benchmarks that show those regimes cost what the operator costs without spilling: {@link #NONE}, the
 * operator outside any driver context, as before spilling existed; {@link #CONTEXT}, a driver context without a query
 * scope, which is the operator when spilling is off; {@link #SCOPE_MIN_16MB}, a query scope whose budget is never
 * crossed, with the production own-state minimum; {@link #SCOPE_MIN_0}, the same with no minimum. In those an operator
 * never arms, since neither the query nor the node gets half way to its limit: it holds what it holds without spilling
 * and pays a comparison per page. {@link #SCOPE_ARMED}, measured for what it holds only, is a query whose other drivers
 * hold half its budget, so the operator arms at its first page: it acquires its headroom and checks the budget against
 * its estimate of every page, and never crosses it. The breakers are the node's, real-memory parent included, so a
 * reservation costs what it costs in production.
 */
final class SpillRegimeHarness {
    static final String NONE = "none";
    static final String CONTEXT = "context";
    static final String SCOPE_MIN_16MB = "scope_min16mb";
    static final String SCOPE_MIN_0 = "scope_min0";
    static final String SCOPE_ARMED = "scope_armed";
    /** The regimes {@link #checkPeaks} compares. */
    static final List<String> PEAK_MODES = List.of(NONE, CONTEXT, SCOPE_MIN_16MB, SCOPE_MIN_0, SCOPE_ARMED);
    /** What the other drivers of an armed query hold: half its budget. */
    private static final long OTHER_DRIVERS_BYTES = 128L * 1024 * 1024;

    /** The own-state minimum spilling applies in production, below which an operator never spills. */
    private static final long PRODUCTION_MIN_SPILL_BYTES = 16L * 1024 * 1024;

    private final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
    private final String mode;
    private final LocalCircuitBreaker localBreaker;
    private final DriverContext driverContext;
    /** The node's request breaker, which every regime's charges reach. */
    private final CircuitBreaker nodeBreaker;
    private final MemorySpillStore store;
    private final QueryScope scope;
    private final QueryScope.Lease lease;
    private final QueryScope.DriverAllocation allocation;

    SpillRegimeHarness(String mode, long seed) {
        this.mode = mode;
        CircuitBreakerService breakerService = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            Settings.EMPTY,
            List.of(),
            clusterSettings
        );
        PageCacheRecycler recycler = new PageCacheRecycler(Settings.EMPTY);
        BigArrays bigArrays = new BigArrays(recycler, breakerService, "request");
        CircuitBreaker breaker = breakerService.getBreaker("request");
        this.nodeBreaker = breaker;
        BlockFactory nodeFactory = BlockFactory.builder(bigArrays).breaker(breaker).build();
        LocalCircuitBreaker.SizeSettings sizes = new LocalCircuitBreaker.SizeSettings(
            BlockFactory.LOCAL_BREAKER_OVER_RESERVED_DEFAULT_SIZE.getBytes(),
            BlockFactory.LOCAL_BREAKER_OVER_RESERVED_DEFAULT_MAX_SIZE.getBytes()
        );
        switch (mode) {
            case NONE, CONTEXT -> {
                localBreaker = new LocalCircuitBreaker(breaker, sizes.overReservedBytes(), sizes.maxOverReservedBytes());
                driverContext = new DriverContext(bigArrays, nodeFactory.newChildFactory(localBreaker), null);
                store = null;
                scope = null;
                lease = null;
                allocation = null;
            }
            case SCOPE_MIN_16MB, SCOPE_MIN_0, SCOPE_ARMED -> {
                localBreaker = null;
                store = new MemorySpillStore(MemorySpillStore.Completion.INLINE, null, Long.MAX_VALUE, "benchmark", new Random(seed));
                long minSpillBytes = mode.equals(SCOPE_MIN_16MB) ? PRODUCTION_MIN_SPILL_BYTES : 0;
                // a budget the operator never crosses: the regime of a query that fits
                long budget = mode.equals(SCOPE_ARMED) ? 2 * OTHER_DRIVERS_BYTES : Long.MAX_VALUE / 4;
                scope = QueryScope.create(
                    "benchmark",
                    nodeFactory,
                    budget,
                    minSpillBytes,
                    store,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    s -> {}
                );
                if (mode.equals(SCOPE_ARMED)) {
                    scope.breaker().addEstimateBytesAndMaybeBreak(OTHER_DRIVERS_BYTES, "other drivers");
                }
                lease = scope.tryAcquire();
                allocation = scope.newDriverAllocation(sizes);
                driverContext = new DriverContext(allocation.bigArrays(), allocation.blockFactory(), sizes, "benchmark", scope);
            }
            default -> throw new IllegalArgumentException("unknown mode [" + mode + "]");
        }
    }

    /** Whether the operator is built outside any driver context, through its plain constructor. */
    boolean outsideContext() {
        return mode.equals(NONE);
    }

    /**
     * A probe of the most the node's request breaker holds while it runs, reservations of the driver's local breaker
     * included; for runs outside the measured ones, as each probe reads the breaker.
     */
    Peak peak() {
        return new Peak(nodeBreaker, mode.equals(SCOPE_ARMED) ? OTHER_DRIVERS_BYTES : 0);
    }

    static final class Peak implements Runnable {
        private final CircuitBreaker breaker;
        private final long others;
        private long max;

        private Peak(CircuitBreaker breaker, long others) {
            this.breaker = breaker;
            this.others = others;
        }

        @Override
        public void run() {
            max = Math.max(max, breaker.getUsed() - others);
        }

        long max() {
            return max;
        }
    }

    /** What the driver's local breaker may hold over what it hands out, in every regime: the bound of a peak's noise. */
    static long localOverReserve() {
        return BlockFactory.LOCAL_BREAKER_OVER_RESERVED_DEFAULT_MAX_SIZE.getBytes();
    }

    /**
     * The headroom an operator acquires once it holds the own-state minimum: the run writer's two chunk buffers of
     * 256 KB, each with its 8-byte trailer, and the routing reserve, see {@link KeyedSpill#ROUTING_RESERVE_BYTES}. The
     * key encoder routing takes, a few hundred bytes, is within the local breakers' slack. Nothing else is held ahead
     * of a freeze.
     */
    static final long HEADROOM_BYTES = 2L * (256 * 1024 + 8) + KeyedSpill.ROUTING_RESERVE_BYTES;

    /**
     * Checks the peaks of {@link Peak} per regime against the operator's outside any driver context: a regime that
     * never arms holds what that one holds, and the armed one the headroom more, each give or take what the local
     * breakers keep in reserve. The armed regime's peak leaves out what its other drivers hold.
     */
    static void checkPeaks(String what, Map<String, Long> peaks) {
        long resident = peaks.get(NONE);
        for (Map.Entry<String, Long> e : peaks.entrySet()) {
            long allowed = 2 * localOverReserve() + (e.getKey().equals(SCOPE_ARMED) ? HEADROOM_BYTES : 0);
            if (Math.abs(e.getValue() - resident) > allowed) {
                throw new AssertionError(
                    what
                        + " in ["
                        + e.getKey()
                        + "] held ["
                        + e.getValue()
                        + "] bytes at its peak, against ["
                        + resident
                        + "] in ["
                        + NONE
                        + "]: more than ["
                        + allowed
                        + "] apart"
                );
            }
        }
    }

    DriverContext driverContext() {
        return driverContext;
    }

    void close() {
        if (scope == null) {
            localBreaker.close();
            return;
        }
        // the driver's allocation holds a reservation until it closes, so the account is checked once it is closed
        allocation.close();
        if (mode.equals(SCOPE_ARMED)) {
            scope.breaker().addWithoutBreaking(-OTHER_DRIVERS_BYTES);
        }
        long used = scope.usedBytes();
        if (used != 0) {
            throw new IllegalStateException("the query's account holds [" + used + "] bytes after the invocations: a leak");
        }
        PlainActionFuture<Void> closed = new PlainActionFuture<>();
        scope.addCloseListener(closed);
        lease.close();
        closed.actionGet(30, TimeUnit.SECONDS);
        PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
        store.shutdown(shutdown);
        shutdown.actionGet(30, TimeUnit.SECONDS);
    }
}
