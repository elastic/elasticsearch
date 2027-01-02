/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.CountAggregatorFunction;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.SumDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.compute.operator.PageConsumerOperator;
import org.elasticsearch.compute.operator.ParallelHashAggregationOperator;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * What the aggregation spill benchmarks share: the FINAL input, the node's breakers, the regimes and a driver that runs
 * the operator as production does, on a pool, with the parallel aggregation's workers on a pool of their own. Every
 * regime runs the same operator over the same pages; only the query scope differs.
 */
final class AggregationSpillHarness implements Releasable {
    /** A driver context without a query scope: the operator when spilling is off. */
    static final String CONTEXT = "context";
    /** A query scope whose budget is never approached, with production's own-state minimum of 16 MB: it never arms. */
    static final String SCOPE_MIN_16MB = "scope_min16mb";
    /** A query scope whose budget is never approached, with no own-state minimum: every page asks, and it never arms. */
    static final String SCOPE_MIN_0 = "scope_min0";
    /**
     * A query scope whose budget is never crossed, with no own-state minimum, on a node whose request breaker is half
     * full: the operator is armed from its first page, holds headroom and reserves before each page, and never spills.
     */
    static final String SCOPE_ARMED = "scope_armed";
    /** A query scope with the budget of a 1 GB heap's query (half of a 5% request breaker), which the query crosses. */
    static final String SCOPE_SMALL = "scope_small";

    /** One long key. */
    static final String LONG = "long";
    /** Two long keys, unique per row, with {@code COUNT} alone: the grouping of a de-duplication. */
    static final String LONG_X2 = "long_x2";
    /** Four keyword keys of 120 bytes each, unique per row: the shape a small heap could not aggregate before spilling. */
    static final String KEYWORD_X4 = "keyword_x4";

    /** The rows of an input page: the partial emit threshold the small-heap runs use. */
    static final int ROWS_PER_PAGE = 5000;
    /** Every group comes from this many partial outputs, as from as many data nodes. */
    static final int PARTIALS = 2;
    static final int KEYWORD_BYTES = 120;
    /** The budget of {@link #SCOPE_SMALL}: half of a 5% request breaker on a 1 GB heap. */
    static final long SMALL_BUDGET = 1024L * 1024 * 1024 / 20 / 2;
    /** The own-state minimum of {@link #SCOPE_SMALL}, as the small-heap runs set it. */
    static final long SMALL_MIN_SPILL_BYTES = 1024L * 1024;
    private static final long PRODUCTION_MIN_SPILL_BYTES = 16L * 1024 * 1024;
    private static final long NEVER_CROSSED = Long.MAX_VALUE / 4;
    private static final long SEED = 42;
    private static final long MIX = 0x9E3779B97F4A7C15L;

    private final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
    private final String mode;
    private final BigArrays bigArrays;
    private final BlockFactory nodeFactory;
    private final PeakBreaker request;
    /** What {@link #SCOPE_ARMED} charges the request breaker with, as the other queries of a busy node would. */
    private final long pressure;
    private final LocalCircuitBreaker.SizeSettings sizes = new LocalCircuitBreaker.SizeSettings(
        BlockFactory.LOCAL_BREAKER_OVER_RESERVED_DEFAULT_SIZE.getBytes(),
        BlockFactory.LOCAL_BREAKER_OVER_RESERVED_DEFAULT_MAX_SIZE.getBytes()
    );
    private final ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
    private final ExecutorService driverExecutor;
    private final ExecutorService workerExecutor;
    private final MemorySpillStore store;
    private final QueryScope scope;
    private final QueryScope.Lease lease;

    /**
     * @param workers the parallel aggregation's pool, zero for an operator without one
     * @param smallBudget the budget of {@link #SCOPE_SMALL}; a self-test gives a smaller one, so that its few groups spill
     * @param smallMinSpillBytes the own-state minimum of {@link #SCOPE_SMALL}
     */
    AggregationSpillHarness(String mode, int workers, long smallBudget, long smallMinSpillBytes) {
        this.mode = mode;
        CircuitBreakerService breakerService = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            Settings.EMPTY,
            List.of(),
            clusterSettings
        );
        request = new PeakBreaker(breakerService.getBreaker(CircuitBreaker.REQUEST));
        CircuitBreakerService peaks = new CircuitBreakerService() {
            @Override
            public CircuitBreaker getBreaker(String name) {
                return name.equals(CircuitBreaker.REQUEST) ? request : breakerService.getBreaker(name);
            }

            @Override
            public AllCircuitBreakerStats stats() {
                return breakerService.stats();
            }

            @Override
            public CircuitBreakerStats stats(String name) {
                return breakerService.stats(name);
            }
        };
        bigArrays = new BigArrays(new PageCacheRecycler(Settings.EMPTY), peaks, CircuitBreaker.REQUEST).withCircuitBreaking();
        nodeFactory = BlockFactory.builder(bigArrays).breaker(request).build();
        pressure = mode.equals(SCOPE_ARMED) ? request.getLimit() - request.getLimit() / 2 : 0;
        driverExecutor = Executors.newSingleThreadExecutor(daemon("driver"));
        workerExecutor = workers > 0 ? Executors.newFixedThreadPool(workers, daemon("worker")) : null;
        switch (mode) {
            case CONTEXT -> {
                store = null;
                scope = null;
                lease = null;
            }
            case SCOPE_MIN_16MB, SCOPE_MIN_0, SCOPE_ARMED, SCOPE_SMALL -> {
                store = new MemorySpillStore(MemorySpillStore.Completion.INLINE, null, Long.MAX_VALUE, "benchmark", new Random(SEED));
                // whole reads: the store's short reads are a test of the readers' framing, not a cost to measure
                store.setShortReads(false);
                long budget = mode.equals(SCOPE_SMALL) ? smallBudget : NEVER_CROSSED;
                long minSpillBytes = switch (mode) {
                    case SCOPE_MIN_0, SCOPE_ARMED -> 0;
                    case SCOPE_SMALL -> smallMinSpillBytes;
                    case SCOPE_MIN_16MB -> PRODUCTION_MIN_SPILL_BYTES;
                    default -> throw new AssertionError("unreachable [" + mode + "]");
                };
                scope = QueryScope.create(
                    "benchmark",
                    nodeFactory,
                    budget,
                    minSpillBytes,
                    store,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    s -> {}
                );
                lease = scope.tryAcquire();
                request.addWithoutBreaking(pressure);
            }
            default -> throw new IllegalArgumentException("unknown mode [" + mode + "]");
        }
    }

    private static ThreadFactory daemon(String name) {
        AtomicInteger count = new AtomicInteger();
        return r -> {
            Thread thread = new Thread(r, "benchmark-" + name + "-" + count.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    /**
     * A parallel configuration as the planner builds it by default, over this harness's workers; a self-test lowers
     * {@code keysThreshold} so that its few groups take the parallel route.
     */
    HashAggregationOperator.ParallelConfig parallelConfig(int workers, int keysThreshold) {
        return new HashAggregationOperator.ParallelConfig(
            workerExecutor,
            workers,
            ParallelHashAggregationOperator.PAGE_PER_WORKER,
            keysThreshold,
            HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD
        );
    }

    /**
     * The FINAL operator's factory over {@code keys}: {@code COUNT(*)} and, but for {@link #LONG_X2}, {@code SUM} of a
     * double, which both carry a partition codec and freeze.
     */
    static HashAggregationOperator.Factory finalAggregation(String keys, HashAggregationOperator.ParallelConfig parallelConfig) {
        int keyColumns = keyColumns(keys);
        List<BlockHash.GroupSpec> groups = new ArrayList<>(keyColumns);
        for (int c = 0; c < keyColumns; c++) {
            groups.add(new BlockHash.GroupSpec(c, keyType(keys)));
        }
        GroupingAggregator.Factory count = CountAggregatorFunction.supplier()
            .groupingAggregatorFactory(AggregatorMode.FINAL, List.of(keyColumns, keyColumns + 1));
        List<GroupingAggregator.Factory> aggregators = keys.equals(LONG_X2)
            ? List.of(count)
            : List.of(
                count,
                new SumDoubleAggregatorFunctionSupplier().groupingAggregatorFactory(
                    AggregatorMode.FINAL,
                    List.of(keyColumns + 2, keyColumns + 3, keyColumns + 4)
                )
            );
        return new HashAggregationOperator.Builder().groups(groups)
            .mode(AggregatorMode.FINAL)
            .aggregators(aggregators)
            .parallelConfig(parallelConfig)
            .build();
    }

    /**
     * Runs {@code factory}'s operator over {@code pages} in a driver of its own, as one query's reduction, and returns the
     * number of groups, the sum of their counts and, if {@code inspect}, whether the operator reports a spill.
     * <p>
     * The driver allocates as the planner has it allocate. In a query scope only a driver with an operator that
     * {@linkplain HashAggregationOperator.Factory#reservesMemory reserves memory} gets an allocation of the scope, and
     * with it the credit breaker: the aggregation that may freeze. One that partitions does not reserve, so its driver
     * allocates on a local breaker as it does without a scope, and its context only carries the scope.
     * </p>
     */
    long[] run(HashAggregationOperator.Factory factory, List<Page> pages, int keyColumns, boolean inspect) {
        QueryScope.DriverAllocation allocation = null;
        LocalCircuitBreaker localBreaker = null;
        DriverContext driverContext;
        if (scope != null && factory.reservesMemory()) {
            allocation = scope.newDriverAllocation(sizes);
            driverContext = new DriverContext(allocation.bigArrays(), allocation.blockFactory(), sizes, "benchmark", scope);
        } else {
            localBreaker = new LocalCircuitBreaker(nodeFactory.breaker(), sizes.overReservedBytes(), sizes.maxOverReservedBytes());
            BlockFactory factoryOfDriver = nodeFactory.newChildFactory(localBreaker);
            driverContext = scope == null
                ? new DriverContext(factoryOfDriver.bigArrays(), factoryOfDriver, sizes)
                : new DriverContext(factoryOfDriver.bigArrays(), factoryOfDriver, sizes, "benchmark", scope);
        }
        AtomicLong groups = new AtomicLong();
        AtomicLong counts = new AtomicLong();
        long spilled = 0;
        request.resetPeak();
        try {
            PageConsumerOperator sink = new PageConsumerOperator(page -> {
                try {
                    groups.addAndGet(page.getPositionCount());
                    LongBlock count = page.getBlock(keyColumns);
                    long sum = 0;
                    for (int p = 0; p < count.getPositionCount(); p++) {
                        sum += count.getLong(count.getFirstValueIndex(p));
                    }
                    counts.addAndGet(sum);
                } finally {
                    page.releaseBlocks();
                }
            });
            try (
                Driver driver = new Driver(
                    "benchmark",
                    "benchmark",
                    "benchmark",
                    "benchmark",
                    System.currentTimeMillis(),
                    System.nanoTime(),
                    driverContext,
                    () -> "benchmark",
                    new CannedSourceOperator(pages.stream().map(Page::shallowCopy).iterator()),
                    List.of(factory.get(driverContext)),
                    sink,
                    Driver.DEFAULT_STATUS_INTERVAL,
                    () -> {}
                )
            ) {
                PlainActionFuture<Void> done = new PlainActionFuture<>();
                Driver.start(threadContext, driverExecutor, driver, 10_000, done);
                done.actionGet(TimeValue.timeValueMinutes(30));
                if (inspect) {
                    // a spill status writes its fields only when something spilled
                    for (OperatorStatus status : driver.status().completedOperators()) {
                        if (status.status() != null && Strings.toString(status.status()).contains("\"spilled_bytes\"")) {
                            spilled = 1;
                        }
                    }
                }
            }
        } finally {
            Releasables.close(allocation, localBreaker);
        }
        return new long[] { groups.get(), counts.get(), spilled };
    }

    /**
     * The most the request breaker held during the last {@link #run} beyond what the node held before it: the
     * operator's state, with what the regime holds on top of it.
     */
    long peakBytes() {
        return request.peak() - pressure;
    }

    /**
     * How many times the last {@link #run} went to the request breaker, to charge or to release: each is a round trip
     * to an account every query of the node shares.
     */
    long breakerCalls() {
        return request.calls();
    }

    @Override
    public void close() {
        try {
            if (scope != null) {
                request.addWithoutBreaking(-pressure);
                long used = scope.usedBytes();
                if (used != 0) {
                    throw new IllegalStateException("the query's account holds [" + used + "] bytes after the invocations: a leak");
                }
                PlainActionFuture<Void> closed = new PlainActionFuture<>();
                scope.addCloseListener(closed);
                lease.close();
                closed.actionGet(TimeValue.timeValueSeconds(30));
                PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
                store.shutdown(shutdown);
                shutdown.actionGet(TimeValue.timeValueSeconds(30));
            }
        } finally {
            driverExecutor.shutdownNow();
            if (workerExecutor != null) {
                workerExecutor.shutdownNow();
            }
        }
    }

    static int keyColumns(String keys) {
        return switch (keys) {
            case LONG -> 1;
            case LONG_X2 -> 2;
            case KEYWORD_X4 -> 4;
            default -> throw new IllegalArgumentException("unknown keys [" + keys + "]");
        };
    }

    private static ElementType keyType(String keys) {
        return switch (keys) {
            case LONG, LONG_X2 -> ElementType.LONG;
            case KEYWORD_X4 -> ElementType.BYTES_REF;
            default -> throw new IllegalArgumentException("unknown keys [" + keys + "]");
        };
    }

    /**
     * The FINAL input of {@code groups} groups, each in {@link #PARTIALS} partial outputs: the keys, then {@code COUNT}'s
     * count and seen, then {@code SUM}'s value, delta and seen, each partial counting one row. The pages are outside every
     * breaker, as the exchange's pages are outside the operator's.
     */
    static List<Page> finalInput(String keys, int groups) {
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
            .build();
        int keyColumns = keyColumns(keys);
        List<Page> pages = new ArrayList<>();
        for (int partial = 0; partial < PARTIALS; partial++) {
            for (int start = 0; start < groups; start += ROWS_PER_PAGE) {
                int count = Math.min(ROWS_PER_PAGE, groups - start);
                Block[] blocks = new Block[keyColumns + 5];
                // every partial lists the groups in an order of its own
                int[] rows = new int[count];
                for (int r = 0; r < count; r++) {
                    int i = start + r;
                    rows[r] = partial % 2 == 0 ? i : groups - 1 - i;
                }
                switch (keys) {
                    case LONG, LONG_X2 -> {
                        for (int c = 0; c < keyColumns; c++) {
                            long[] values = new long[count];
                            for (int r = 0; r < count; r++) {
                                values[r] = (rows[r] * MIX) ^ c;
                            }
                            blocks[c] = factory.newLongArrayVector(values, count).asBlock();
                        }
                    }
                    case KEYWORD_X4 -> {
                        byte[] scratch = new byte[KEYWORD_BYTES];
                        for (int c = 0; c < keyColumns; c++) {
                            try (BytesRefVector.Builder builder = factory.newBytesRefVectorBuilder(count)) {
                                for (int r = 0; r < count; r++) {
                                    builder.appendBytesRef(keyword(scratch, (rows[r] * MIX) ^ c));
                                }
                                blocks[c] = builder.build().asBlock();
                            }
                        }
                    }
                    default -> throw new IllegalArgumentException("unknown keys [" + keys + "]");
                }
                long[] ones = new long[count];
                Arrays.fill(ones, 1);
                double[] values = new double[count];
                Arrays.fill(values, 1.0);
                boolean[] seen = new boolean[count];
                Arrays.fill(seen, true);
                blocks[keyColumns] = factory.newLongArrayVector(ones, count).asBlock();
                blocks[keyColumns + 1] = factory.newBooleanArrayVector(seen, count).asBlock();
                blocks[keyColumns + 2] = factory.newDoubleArrayVector(values, count).asBlock();
                blocks[keyColumns + 3] = factory.newDoubleArrayVector(new double[count], count).asBlock();
                blocks[keyColumns + 4] = factory.newBooleanArrayVector(seen.clone(), count).asBlock();
                pages.add(new Page(blocks));
            }
        }
        return pages;
    }

    /**
     * {@code value} in decimal, right-aligned in {@link #KEYWORD_BYTES} bytes, so that two values make two keys.
     */
    private static BytesRef keyword(byte[] scratch, long value) {
        Arrays.fill(scratch, (byte) ' ');
        long v = value;
        boolean negative = v < 0;
        int i = scratch.length - 1;
        do {
            scratch[i--] = (byte) ('0' + Math.abs(v % 10));
            v /= 10;
        } while (v != 0);
        if (negative) {
            scratch[i] = '-';
        }
        return new BytesRef(scratch);
    }

    /**
     * The node's request breaker, remembering the most it held and counting its calls since {@link #resetPeak}.
     */
    private static final class PeakBreaker implements CircuitBreaker {
        private final CircuitBreaker delegate;
        private final AtomicLong peak = new AtomicLong();
        private final LongAdder calls = new LongAdder();

        PeakBreaker(CircuitBreaker delegate) {
            this.delegate = delegate;
        }

        long peak() {
            return peak.get();
        }

        long calls() {
            return calls.sum();
        }

        void resetPeak() {
            peak.set(delegate.getUsed());
            calls.reset();
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            delegate.circuitBreak(fieldName, bytesNeeded);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            calls.increment();
            delegate.addEstimateBytesAndMaybeBreak(bytes, label);
            if (bytes > 0) {
                peak.accumulateAndGet(delegate.getUsed(), Math::max);
            }
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            calls.increment();
            delegate.addWithoutBreaking(bytes);
            if (bytes > 0) {
                peak.accumulateAndGet(delegate.getUsed(), Math::max);
            }
        }

        @Override
        public long getUsed() {
            return delegate.getUsed();
        }

        @Override
        public long getLimit() {
            return delegate.getLimit();
        }

        @Override
        public double getOverhead() {
            return delegate.getOverhead();
        }

        @Override
        public long getTrippedCount() {
            return delegate.getTrippedCount();
        }

        @Override
        public String getName() {
            return delegate.getName();
        }

        @Override
        public Durability getDurability() {
            return delegate.getDurability();
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {
            delegate.setLimitAndOverhead(limit, overhead);
        }
    }

    /**
     * Checks that a run aggregated every group once and counted every partial.
     */
    static void checkResult(long[] result, int groups, String what) {
        if (result[0] != groups || result[1] != (long) groups * PARTIALS) {
            throw new AssertionError(
                what
                    + " emitted ["
                    + result[0]
                    + "] groups counting ["
                    + result[1]
                    + "], expected ["
                    + groups
                    + "] counting ["
                    + (long) groups * PARTIALS
                    + "]"
            );
        }
    }
}
