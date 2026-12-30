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
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;

import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * The driver context, the query scope and the breakers of one of the regimes spilling adds while it is not triggered,
 * shared by the benchmarks that show those regimes cost what the operator costs without spilling: {@link #NONE}, the
 * operator outside any driver context, as before spilling existed; {@link #CONTEXT}, a driver context without a query
 * scope, which is the operator when spilling is off; {@link #SCOPE_MIN_16MB}, a query scope whose budget is never
 * crossed, with the production own-state minimum; {@link #SCOPE_MIN_0}, the same with no minimum, so the operator holds
 * headroom from the first page and checks the query's budget against its estimate of every page. The breakers are the
 * node's, real-memory parent included, so a reservation costs what it costs in production.
 */
final class SpillRegimeHarness {
    static final String NONE = "none";
    static final String CONTEXT = "context";
    static final String SCOPE_MIN_16MB = "scope_min16mb";
    static final String SCOPE_MIN_0 = "scope_min0";

    /** The own-state minimum spilling applies in production, below which an operator never spills. */
    private static final long PRODUCTION_MIN_SPILL_BYTES = 16L * 1024 * 1024;

    private final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
    private final String mode;
    private final LocalCircuitBreaker localBreaker;
    private final DriverContext driverContext;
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
            case SCOPE_MIN_16MB, SCOPE_MIN_0 -> {
                localBreaker = null;
                store = new MemorySpillStore(MemorySpillStore.Completion.INLINE, null, Long.MAX_VALUE, "benchmark", new Random(seed));
                long minSpillBytes = mode.equals(SCOPE_MIN_16MB) ? PRODUCTION_MIN_SPILL_BYTES : 0;
                // a budget the operator never crosses: the regime of a query that fits
                scope = QueryScope.create(
                    "benchmark",
                    nodeFactory,
                    Long.MAX_VALUE / 4,
                    minSpillBytes,
                    store,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    s -> {}
                );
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
