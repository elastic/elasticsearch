/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.topn.TopNEncoder;
import org.elasticsearch.compute.operator.topn.TopNOperator;
import org.elasticsearch.compute.operator.topn.TopNOperatorStatus;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * The Top-N operator over a long key and a value column, in four regimes: without a query scope, which is the operator
 * as it runs when spilling is off; under a scope far from its budget, which is the cost of the check spilling adds to a
 * query under no pressure and has to be none; under a scope past half its budget that it never crosses, where an
 * operator whose heap holds the own-state minimum has armed a value run, holds a writer's headroom and asks at every
 * page whether to switch, and one whose heap is under it, as at the lower limit, asks nothing of the store; and under
 * a scope crossed from the start, so the values go to runs of an in-memory store from the second page on and come back
 * for the output, which is the cost of the value-run path itself, framing and codec, without the disk. The disk's
 * share is a workload measurement, outside this benchmark.
 * <p>
 * The order of the input decides how much of the per-row path a page pays for, so it is a parameter: in the order of
 * the sort every row past the limit loses on its key alone, against it every row is admitted and evicts another, which
 * is the most a value run can be asked to write and to compact.
 * </p>
 * <p>
 * Values of 8 bytes are too narrow for a run to pay: there the last two regimes measure an operator that reads the
 * policy at every page, samples its heap for it and stays resident, with no run armed.
 * </p>
 * <p>
 * The store keeps the runs on the fork's heap, the live values and, until a compaction lands, as many dead ones and the
 * copy being written: the heap is sized for the widest values at the highest limit.
 * </p>
 */
@Warmup(iterations = 2)
@Measurement(iterations = 3)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Thread)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector", "-Xms8g", "-Xmx8g" })
public class TopNSpillBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int ROWS_PER_PAGE = 4096;
    /** Value blocks the input pages share, so that wide values do not make the input larger than the heap. */
    private static final int VALUE_BLOCKS = 8;
    private static final long SEED = 42;
    private static final Runnable NOTHING = () -> {};
    /** The own-state minimum spilling applies in production, below which an operator never spills. */
    private static final long PRODUCTION_MIN_SPILL_BYTES = 16L * 1024 * 1024;
    /**
     * What the armed regime leaves between the operator's peak and the budget, over the page the policy weighs: the
     * headroom of the armed run's writer and twice the most the driver's local breaker holds in reserve fit in it.
     */
    private static final long ARMED_SLACK_BYTES = 16L * 1024 * 1024;

    private final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
    private BlockFactory nodeFactory;
    private BigArrays bigArrays;
    private BlockFactory driverFactory;
    private LocalCircuitBreaker.SizeSettings sizes;
    private LocalCircuitBreaker localBreaker;
    private DriverContext driverContext;
    private MemorySpillStore store;
    /** The scope of one invocation, see {@link #openScope}; its budget and own-state minimum are the trial's. */
    private QueryScope scope;
    private QueryScope.Lease lease;
    private long budget;
    private long minSpillBytes;
    /** Bytes the armed regime holds on the node's breaker to stand for the rest of a query half way to its budget. */
    private long ballastBytes;
    /** The own-state minimum of the armed regime: the self test also runs it without one. */
    private long armedMinSpillBytes = PRODUCTION_MIN_SPILL_BYTES;
    private List<Page> pages;
    private long positions;
    /** Rows the last invocation sent to the value store. */
    private long rowsSpilled;

    static {
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            // the regimes must agree on the output, arm a run only under pressure, over a heap that holds the minimum
            // and where the values are wide, and switch to it only past the budget
            selfTest();
        }
    }

    static void selfTest() {
        for (String order : new String[] { "random", "ascending", "descending" }) {
            for (int valueBytes : new int[] { 8, 256 }) {
                List<Row> expected = null;
                // the armed regime twice: as it is measured, where this heap is far under the own-state minimum, and
                // without a minimum
                for (String regime : new String[] { "resident", "scope", "armed", "armed without a minimum", "run" }) {
                    String mode = regime.startsWith("armed") ? "armed" : regime;
                    boolean armedWithoutMinimum = regime.equals("armed without a minimum");
                    TopNSpillBenchmark benchmark = new TopNSpillBenchmark();
                    benchmark.rows = 3 * ROWS_PER_PAGE + 100;
                    benchmark.limit = 1000;
                    benchmark.valueBytes = valueBytes;
                    benchmark.order = order;
                    benchmark.mode = mode;
                    if (armedWithoutMinimum) {
                        benchmark.armedMinSpillBytes = 0;
                    }
                    String shape = "[" + regime + "] with [" + valueBytes + "] byte values in [" + order + "] order";
                    benchmark.setup();
                    try {
                        // twice, as invocations follow each other: the second must be in the regime of the first
                        for (int invocation = 0; invocation < 2; invocation++) {
                            benchmark.openScope();
                            try {
                                selfTestInvocation(benchmark, mode, armedWithoutMinimum, valueBytes, shape, expected);
                            } finally {
                                benchmark.closeScope();
                            }
                            if (expected == null) {
                                expected = benchmark.lastOutput;
                            }
                        }
                    } catch (Exception e) {
                        throw new AssertionError("failed for " + shape, e);
                    } finally {
                        try {
                            benchmark.tearDown();
                        } catch (Exception e) {
                            throw new AssertionError("tear down failed for " + shape, e);
                        }
                    }
                }
            }
        }
    }

    /** The output of the last {@link #selfTestInvocation}. */
    private List<Row> lastOutput;

    private static void selfTestInvocation(
        TopNSpillBenchmark benchmark,
        String mode,
        boolean armedWithoutMinimum,
        int valueBytes,
        String shape,
        List<Row> expected
    ) {
        List<Row> actual = new ArrayList<>();
        benchmark.lastOutput = actual;
        long rowsSpilled = benchmark.run(benchmark.driverContext, page -> {
            LongBlock keys = page.getBlock(0);
            BytesRefBlock values = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                actual.add(new Row(keys.getLong(p), values.getBytesRef(p, new BytesRef()).utf8ToString()));
            }
        }, NOTHING);
        if (actual.size() != benchmark.limit) {
            throw new AssertionError("expected [" + benchmark.limit + "] rows but got [" + actual.size() + "] for " + shape);
        }
        if (expected != null && expected.equals(actual) == false) {
            throw new AssertionError("the output differs from the resident one for " + shape);
        }
        // wide values go to the run in every order: at the least the rows the heap holds at the switch
        boolean spills = mode.equals("run") && valueBytes > 8;
        if (spills != rowsSpilled > 0) {
            throw new AssertionError("spilled [" + rowsSpilled + "] rows for " + shape);
        }
        // a run is armed by its writer, the first thing asked of the store: never far from the budget, never over a
        // heap under the minimum, never over narrow values
        boolean arms = spills || armedWithoutMinimum && valueBytes > 8;
        int operations = benchmark.store == null ? 0 : benchmark.store.operationsAccepted();
        if (arms != operations > 0) {
            throw new AssertionError("asked the store for [" + operations + "] operations for " + shape);
        }
    }

    private record Row(long key, String value) {}

    @Param({ "100000", "1000000" })
    int rows;

    @Param({ "1000", "100000" })
    int limit;

    @Param({ "8", "256", "4096" })
    int valueBytes;

    /** The order of the input's keys, the sort being ascending: {@code ascending} is its best case, {@code descending} its worst. */
    @Param({ "random", "ascending", "descending" })
    String order;

    /**
     * {@code resident}: no scope; {@code scope}: a budget the query stays far from; {@code armed}: a budget the query is
     * half way to and never crosses, with the own-state minimum of production, so that the operator arms a run at the
     * higher limit and wide values only; {@code run}: a budget crossed from the start.
     */
    @Param({ "resident", "scope", "armed", "run" })
    String mode;

    @Setup(Level.Trial)
    public void setup() {
        CircuitBreakerService breakerService = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            Settings.EMPTY,
            List.of(),
            clusterSettings
        );
        PageCacheRecycler recycler = new PageCacheRecycler(Settings.EMPTY);
        bigArrays = new BigArrays(recycler, breakerService, "request");
        CircuitBreaker breaker = breakerService.getBreaker("request");
        nodeFactory = BlockFactory.builder(bigArrays).breaker(breaker).build();
        sizes = new LocalCircuitBreaker.SizeSettings(
            BlockFactory.LOCAL_BREAKER_OVER_RESERVED_DEFAULT_SIZE.getBytes(),
            BlockFactory.LOCAL_BREAKER_OVER_RESERVED_DEFAULT_MAX_SIZE.getBytes()
        );
        // as the planner builds it: no operator of a Top-N driver reserves, so under a scope it allocates as the resident
        // one does and only carries the scope
        localBreaker = new LocalCircuitBreaker(breaker, sizes.overReservedBytes(), sizes.maxOverReservedBytes());
        driverFactory = nodeFactory.newChildFactory(localBreaker);
        DriverContext resident = new DriverContext(bigArrays, driverFactory, null);
        pages = generatePages(driverFactory, new SplittableRandom(SEED));
        if (mode.equals("resident")) {
            driverContext = resident;
            return;
        }
        store = new MemorySpillStore(MemorySpillStore.Completion.INLINE, null, Long.MAX_VALUE, "benchmark", new Random(SEED));
        // whole reads: the store's short reads are a test of the readers' framing, not a cost to measure
        store.setShortReads(false);
        switch (mode) {
            case "scope" -> {
                budget = Long.MAX_VALUE / 4;
                // the own-state minimum of production
                minSpillBytes = PRODUCTION_MIN_SPILL_BYTES;
            }
            case "armed" -> {
                budget = armedBudget(resident, breaker, sizes.maxOverReservedBytes());
                minSpillBytes = armedMinSpillBytes;
            }
            case "run" -> {
                budget = 1;
                minSpillBytes = 0;
            }
            default -> throw new IllegalArgumentException("unknown mode [" + mode + "]");
        }
    }

    /**
     * A scope of its own for every invocation, as every query has one. A scope counts the operators built in it, which
     * share its own-state minimum between them, and never takes one out of the count: one scope over all the
     * invocations would lower the minimum with each of them, and the armed regime would sooner or later prepare a run
     * over a heap that the first operator of a query leaves alone. An invocation sorts a hundred thousand rows or
     * more, so what the scope costs to build does not show.
     */
    @Setup(Level.Invocation)
    public void openScope() {
        if (store == null) {
            return;
        }
        scope = QueryScope.create("benchmark", nodeFactory, budget, minSpillBytes, store, EsExecutors.DIRECT_EXECUTOR_SERVICE, s -> {});
        lease = scope.tryAcquire();
        driverContext = new DriverContext(bigArrays, driverFactory, sizes, "benchmark", scope);
    }

    @TearDown(Level.Invocation)
    public void closeScope() throws Exception {
        if (scope == null) {
            return;
        }
        if (mode.equals("armed") && rowsSpilled != 0) {
            throw new IllegalStateException("the armed regime crossed its budget and spilled [" + rowsSpilled + "] rows");
        }
        PlainActionFuture<Void> closed = new PlainActionFuture<>();
        scope.addCloseListener(closed);
        lease.close();
        closed.get(30, TimeUnit.SECONDS);
        scope = null;
        lease = null;
    }

    /**
     * The budget of the armed regime: one the query is half way to before the operator's first row and stays under at
     * the operator's peak. The peak is measured, by a resident run over the input, and the rest of the query is stood
     * for by a ballast on the node's breaker, as large as the peak and its margin, which is what puts half the budget
     * in use while leaving room for all the operator will hold.
     */
    private long armedBudget(DriverContext resident, CircuitBreaker breaker, long maxOverReservedBytes) {
        long[] peak = { breaker.getUsed() };
        long pageBytes = 0;
        for (Page page : pages) {
            pageBytes = Math.max(pageBytes, page.ramBytesUsedByBlocks());
        }
        run(resident, page -> {}, () -> peak[0] = Math.max(peak[0], breaker.getUsed()));
        long before = breaker.getUsed();
        ballastBytes = peak[0] - before + pageBytes + ARMED_SLACK_BYTES;
        breaker.addWithoutBreaking(ballastBytes);
        // the reading holds what the driver's local breaker has in reserve, which the operator may use up before the
        // node's breaker sees it grow: half the budget is what is in use without it
        return 2 * (before + ballastBytes - maxOverReservedBytes);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        for (Page page : pages) {
            page.releaseBlocks();
        }
        if (ballastBytes != 0) {
            nodeFactory.breaker().addWithoutBreaking(-ballastBytes);
            ballastBytes = 0;
        }
        if (store != null) {
            // the driver's local breaker holds its over-reservation until it closes, so the account is checked once it is
            // closed; every invocation's scope is closed by now, and they all counted on the node's breaker
            localBreaker.close();
            long used = nodeFactory.breaker().getUsed();
            if (used != 0) {
                throw new IllegalStateException("the queries' account holds [" + used + "] bytes after the invocations: a leak");
            }
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        } else {
            localBreaker.close();
        }
    }

    @Benchmark
    public long benchmark() {
        positions = 0;
        rowsSpilled = run(driverContext, page -> positions += page.getPositionCount(), NOTHING);
        return positions;
    }

    /**
     * Runs the operator over the input, calling {@code afterPage} after each page of it, hands each page of output to
     * {@code sink} before releasing it and returns how many rows went to the value store.
     */
    private long run(DriverContext context, Consumer<Page> sink, Runnable afterPage) {
        TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
            limit,
            List.of(ElementType.LONG, ElementType.BYTES_REF),
            List.of(TopNEncoder.DEFAULT_UNSORTABLE, TopNEncoder.DEFAULT_UNSORTABLE),
            List.of(new TopNOperator.SortOrder(0, true, false)),
            ROWS_PER_PAGE,
            Long.MAX_VALUE,
            TopNOperator.InputOrdering.NOT_SORTED,
            null,
            null
        );
        try (TopNOperator operator = factory.get(context)) {
            for (Page page : pages) {
                while (operator.needsInput() == false) {
                    // a call after a compaction or a roll started answers no once and does the housekeeping that lets
                    // the next answer yes; the store completes inline, so the loop never waits on it
                    Thread.onSpinWait();
                }
                operator.addInput(page.shallowCopy());
                afterPage.run();
            }
            operator.finish();
            while (operator.isFinished() == false) {
                Page out = operator.getOutput();
                if (out != null) {
                    try {
                        sink.accept(out);
                    } finally {
                        out.releaseBlocks();
                    }
                }
            }
            return ((TopNOperatorStatus) operator.status()).rowsSpilled();
        }
    }

    private List<Page> generatePages(BlockFactory factory, SplittableRandom random) {
        List<Page> result = new ArrayList<>();
        List<BytesRefBlock> shared = new ArrayList<>();
        for (int start = 0; start < rows; start += ROWS_PER_PAGE) {
            int count = Math.min(ROWS_PER_PAGE, rows - start);
            BytesRefBlock values;
            if (count < ROWS_PER_PAGE) {
                values = valueBlock(factory, random, count);
            } else if (shared.size() < VALUE_BLOCKS) {
                values = valueBlock(factory, random, count);
                shared.add(values);
            } else {
                values = shared.get(result.size() % VALUE_BLOCKS);
                values.incRef();
            }
            try (LongBlock.Builder keys = factory.newLongBlockBuilder(count)) {
                for (int i = 0; i < count; i++) {
                    keys.appendLong(switch (order) {
                        case "random" -> random.nextLong();
                        case "ascending" -> start + i;
                        case "descending" -> rows - start - i;
                        default -> throw new IllegalArgumentException("unknown order [" + order + "]");
                    });
                }
                result.add(new Page(keys.build(), values));
            } catch (RuntimeException e) {
                values.decRef();
                throw e;
            }
        }
        return result;
    }

    private BytesRefBlock valueBlock(BlockFactory factory, SplittableRandom random, int count) {
        byte[] value = new byte[valueBytes];
        try (BytesRefBlock.Builder values = factory.newBytesRefBlockBuilder(count)) {
            for (int i = 0; i < count; i++) {
                for (int b = 0; b < valueBytes; b++) {
                    value[b] = (byte) ('a' + random.nextInt(26));
                }
                values.appendBytesRef(new BytesRef(value));
            }
            return values.build();
        }
    }
}
