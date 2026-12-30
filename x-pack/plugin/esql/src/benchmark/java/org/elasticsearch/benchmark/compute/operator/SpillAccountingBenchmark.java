/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.spill.CreditBreaker;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.spill.SpillScopes;
import org.elasticsearch.xpack.esql.spill.SpillSettings;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * What spill accounting costs a query that never spills, per event, beside the same event without it. Run it with
 * {@code -t 1} and {@code -t 8}: the drivers of a query share its breaker and its count.
 * <ul>
 *     <li>{@code charge}, a charge of the breaker a driver's local breaker refills from, and its release.
 *     {@code query}: the query's breaker, as every driver charges without spilling and a driver with no operator that
 *     reserves charges with it. {@code credit}: through a credit breaker that holds no credit, as a driver with an
 *     operator that reserves does. {@code reserve}: a reservation taken and returned unconsumed, what a page adds once
 *     its operator reserves.</li>
 *     <li>{@code budgetCheck} and {@code armCheck}, the two questions an operator asks at a page: whether the estimate
 *     would take the query past its budget, and whether it may prepare to spill. The second is asked for an operator
 *     at the own-state minimum on a node that is far from half its limit, so that the answer is the query's: whether
 *     it holds half its budget. {@code never}: of a query that holds nothing and never did; both stop at its peak.
 *     {@code halfWay}: of a query that holds six tenths of its budget for its whole life and never crosses it; the
 *     first still stops at the peak, the second reads the count the node keeps and says yes. {@code crossed}: of a
 *     query that was over the budget and holds nothing now: the peak can no longer say no, and both read that count
 *     at every page for the rest of the query.</li>
 *     <li>{@code underCharge}, the second question from three threads while a fourth, another driver of the query,
 *     charges and releases without a pause: the count the question reads is then written all the time.</li>
 * </ul>
 */
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
public class SpillAccountingBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    private static final String LABEL = "<esql_block_factory>";
    private static final TaskId QUERY = new TaskId("coordinator", 1);
    private static final long BUDGET = 1024 * 1024;

    @Param({ "true" })
    public boolean realMemory;

    @Param({ "16384" })
    public long bytes;

    private QueryScheduler scheduler;
    private QueryScheduler.QueryPart part;
    private CircuitBreaker query;

    @Setup(Level.Trial)
    public void setup() {
        Settings settings = Settings.builder().put("indices.breaker.total.use_real_memory", realMemory).build();
        HierarchyCircuitBreakerService service = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            settings,
            List.of(),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        scheduler = new QueryScheduler(System::nanoTime, service.getBreaker(CircuitBreaker.REQUEST));
        part = scheduler.part(QUERY, 1);
        query = part.breaker();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        part.close();
    }

    /**
     * The breaker one benchmark thread charges, as one driver.
     */
    @State(Scope.Thread)
    public static class Charge {
        @Param({ "query", "credit", "reserve" })
        public String path;

        CircuitBreaker breaker;
        CreditBreaker credit;
        boolean reserve;

        @Setup(Level.Iteration)
        public void setup(SpillAccountingBenchmark b) {
            switch (path) {
                case "query" -> breaker = b.query;
                case "credit" -> {
                    credit = new CreditBreaker(b.query);
                    breaker = credit;
                }
                case "reserve" -> {
                    credit = new CreditBreaker(b.query);
                    reserve = true;
                }
                default -> throw new IllegalArgumentException("unknown path [" + path + "]");
            }
        }

        @TearDown(Level.Iteration)
        public void tearDown() {
            if (credit != null) {
                credit.close();
                credit = null;
            }
        }
    }

    @Benchmark
    public void charge(Charge c) {
        if (c.reserve) {
            c.credit.reserve(bytes, LABEL);
            c.credit.releaseReserve();
        } else {
            c.breaker.addEstimateBytesAndMaybeBreak(bytes, LABEL);
            c.breaker.addWithoutBreaking(-bytes);
        }
    }

    /**
     * A scope as a compute gets it, over the query's breaker, with a budget the query is under.
     */
    @State(Scope.Benchmark)
    public static class Check {
        @Param({ "never", "halfWay", "crossed" })
        public String peak;

        MemorySpillStore store;
        QueryScope.Lease lease;
        QueryScope scope;
        CircuitBreaker query;
        long held;
        /** What the asking operator holds: the own-state minimum, so that it is big enough to prepare. */
        long own;

        @Setup(Level.Trial)
        public void setup(SpillAccountingBenchmark b) {
            query = b.query;
            switch (peak) {
                case "never" -> held = 0;
                case "halfWay" -> {
                    held = BUDGET * 6 / 10;
                    query.addWithoutBreaking(held);
                }
                case "crossed" -> {
                    held = 0;
                    query.addWithoutBreaking(2 * BUDGET);
                    query.addWithoutBreaking(-2 * BUDGET);
                }
                default -> throw new IllegalArgumentException("unknown peak [" + peak + "]");
            }
            store = new MemorySpillStore(MemorySpillStore.Completion.INLINE, null, Long.MAX_VALUE, "benchmark", new Random(42));
            Settings enabled = Settings.builder().put(SpillSettings.ENABLED.getKey(), true).build();
            SpillScopes scopes = new SpillScopes(
                new SpillSettings.Holder(
                    new ClusterSettings(enabled, Set.of(SpillSettings.ENABLED, SpillSettings.QUERY_BUDGET, SpillSettings.STORE))
                ),
                store,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            lease = scopes.open(
                QUERY,
                BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(b.query).build(),
                b.scheduler,
                b.part,
                new QueryPragmas(Settings.builder().put(QueryPragmas.SPILL_BUDGET.getKey(), BUDGET + "b").build())
            );
            scope = lease.scope();
            own = scope.minSpillBytes();
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            PlainActionFuture<Void> closed = new PlainActionFuture<>();
            scope.addCloseListener(closed);
            lease.close();
            closed.get(30, TimeUnit.SECONDS);
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
            query.addWithoutBreaking(-held);
        }
    }

    @Benchmark
    public boolean budgetCheck(Check c) {
        return c.scope.wouldCrossBudget(bytes);
    }

    @Benchmark
    public boolean armCheck(Check c) {
        return c.scope.mayArm(c.own);
    }

    @Benchmark
    @Group("underCharge")
    @GroupThreads(3)
    public boolean checking(Check c) {
        return c.scope.mayArm(c.own);
    }

    @Benchmark
    @Group("underCharge")
    @GroupThreads(1)
    public void charging(Check c) {
        c.query.addEstimateBytesAndMaybeBreak(bytes, LABEL);
        c.query.addWithoutBreaking(-bytes);
    }

    /**
     * Runs every path once and checks what each leaves behind.
     */
    static void selfTest() throws Exception {
        SpillAccountingBenchmark benchmark = new SpillAccountingBenchmark();
        benchmark.realMemory = false;
        benchmark.bytes = 16384;
        benchmark.setup();
        try {
            for (String path : new String[] { "query", "credit", "reserve" }) {
                Charge charge = new Charge();
                charge.path = path;
                charge.setup(benchmark);
                benchmark.charge(charge);
                charge.tearDown();
                if (benchmark.scheduler.memoryBytes(QUERY) != 0) {
                    throw new AssertionError("[" + path + "] left [" + benchmark.scheduler.memoryBytes(QUERY) + "] bytes charged");
                }
            }
            for (String peak : new String[] { "never", "halfWay", "crossed" }) {
                Check check = new Check();
                check.peak = peak;
                check.setup(benchmark);
                try {
                    if (benchmark.budgetCheck(check)) {
                        throw new AssertionError("[" + peak + "] a query under its budget is over it");
                    }
                    if (check.scope.wouldCrossBudget(BUDGET + 1) == false) {
                        throw new AssertionError("[" + peak + "] an estimate over the budget does not cross it");
                    }
                    if (benchmark.armCheck(check) != peak.equals("halfWay") || benchmark.checking(check) != peak.equals("halfWay")) {
                        throw new AssertionError("[" + peak + "] may prepare to spill is [" + benchmark.armCheck(check) + "]");
                    }
                    if (check.scope.mayArm(check.own - 1)) {
                        throw new AssertionError("[" + peak + "] an operator under the own-state minimum may prepare to spill");
                    }
                    benchmark.charging(check);
                    if (check.scope.usedBytes() != check.held) {
                        throw new AssertionError("[" + peak + "] holds [" + check.scope.usedBytes() + "], not [" + check.held + "]");
                    }
                } finally {
                    check.tearDown();
                }
                if (benchmark.scheduler.memoryBytes(QUERY) != 0) {
                    throw new AssertionError("[" + peak + "] left [" + benchmark.scheduler.memoryBytes(QUERY) + "] bytes charged");
                }
            }
        } finally {
            benchmark.tearDown();
        }
    }
}
