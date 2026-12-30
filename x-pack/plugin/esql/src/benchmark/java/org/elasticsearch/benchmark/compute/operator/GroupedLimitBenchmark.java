/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.benchmark.Utils;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.GroupedLimitOperator;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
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

/**
 * {@code LIMIT N BY} over several key shapes, in the regimes spilling adds while it is not triggered, to show that they
 * cost what the operator costs without spilling: {@code none}, the operator outside any driver context, as before
 * spilling existed; {@code context}, a driver context without a query scope, which is the operator when spilling is off;
 * {@code scope_min16mb}, a query scope whose budget is never crossed, with the production own-state minimum, so the
 * operator acquires its headroom only once it holds 16 MB; {@code scope_min0}, the same with no minimum, so it holds
 * headroom from the first page and checks the query's budget against its estimate of every page. No arm reserves
 * anything before a page, and nothing spills in any of them.
 */
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector", "-Xms4g", "-Xmx4g" })
public class GroupedLimitBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int ROWS_PER_PAGE = 8 * 1024;
    private static final int PAGES = 256;
    private static final int SELF_TEST_PAGES = 4;
    private static final long SEED = 42;
    /** The own-state minimum spilling applies in production, below which an operator never spills. */
    private static final long PRODUCTION_MIN_SPILL_BYTES = 16L * 1024 * 1024;

    private static final String LONG = "long";
    private static final String KEYWORD = "keyword";
    private static final String KEYWORD_ORDINALS = "keyword_ordinals";
    private static final String LONG_LONG = "long_long";
    private static final String LONG_KEYWORD = "long_keyword";
    private static final String KEYWORD_X8 = "keyword_x8";

    private static final String NONE = "none";
    private static final String CONTEXT = "context";
    private static final String SCOPE_MIN_16MB = "scope_min16mb";
    private static final String SCOPE_MIN_0 = "scope_min0";

    static {
        // Smoke test every key shape in every regime, and load the classes as production does
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    static void selfTest() {
        for (String keys : Utils.possibleValues(GroupedLimitBenchmark.class, "keys")) {
            for (String mvFraction : Utils.possibleValues(GroupedLimitBenchmark.class, "mvFraction")) {
                List<Page> pages = pages(keys, 1000, Double.parseDouble(mvFraction), SELF_TEST_PAGES);
                try {
                    long expected = -1;
                    for (String mode : Utils.possibleValues(GroupedLimitBenchmark.class, "mode")) {
                        Harness harness = new Harness(mode);
                        try {
                            long positions = run(harness, keys, 3, pages);
                            if (expected >= 0 && positions != expected) {
                                throw new AssertionError(
                                    "[" + keys + "] in [" + mode + "] emitted [" + positions + "] rows, expected [" + expected + "]"
                                );
                            }
                            expected = positions;
                        } finally {
                            harness.close();
                        }
                    }
                    if (expected <= 0) {
                        throw new AssertionError("[" + keys + "] emitted nothing");
                    }
                } finally {
                    Releasables.close(pages);
                }
            }
        }
    }

    @Param({ LONG, KEYWORD, KEYWORD_ORDINALS, LONG_LONG, LONG_KEYWORD, KEYWORD_X8 })
    public String keys;

    @Param({ "1", "1000", "100000", "1000000" })
    public int groups;

    @Param({ "1", "10" })
    public int limitPerGroup;

    /** The fraction of rows whose first key column holds two values. */
    @Param({ "0", "0.05" })
    public double mvFraction;

    @Param({ NONE, CONTEXT, SCOPE_MIN_16MB, SCOPE_MIN_0 })
    public String mode;

    private Harness harness;
    private List<Page> pages;
    private long expected;

    @Setup(Level.Trial)
    public void setup() {
        harness = new Harness(mode);
        pages = pages(keys, groups, mvFraction, PAGES);
        expected = -1;
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        Releasables.close(pages);
        harness.close();
    }

    @Benchmark
    @OperationsPerInvocation(PAGES * ROWS_PER_PAGE)
    public long run() {
        long positions = run(harness, keys, limitPerGroup, pages);
        if (expected < 0) {
            expected = positions;
        } else if (positions != expected) {
            throw new AssertionError("emitted [" + positions + "] rows, expected [" + expected + "]");
        }
        return positions;
    }

    private static long run(Harness harness, String keys, int limitPerGroup, List<Page> pages) {
        int keyColumns = keyColumns(keys);
        List<Integer> channels = new ArrayList<>(keyColumns);
        for (int c = 0; c < keyColumns; c++) {
            channels.add(c);
        }
        List<ElementType> elementTypes = elementTypes(keys);
        long positions = 0;
        try (Operator operator = harness.operator(limitPerGroup, channels, elementTypes)) {
            for (Page page : pages) {
                while (operator.needsInput() == false) {
                    Page out = operator.getOutput();
                    if (out != null) {
                        positions += out.getPositionCount();
                        out.releaseBlocks();
                    }
                }
                operator.addInput(page.shallowCopy());
            }
            operator.finish();
            while (operator.isFinished() == false) {
                Page out = operator.getOutput();
                if (out != null) {
                    positions += out.getPositionCount();
                    out.releaseBlocks();
                }
            }
        }
        return positions;
    }

    /**
     * The driver context, the query scope and the breakers of one regime. The breakers are the node's, real-memory parent
     * included, so a reservation costs what it costs in production.
     */
    private static final class Harness {
        private final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        private final String mode;
        private final BlockFactory nodeFactory;
        private final LocalCircuitBreaker localBreaker;
        private final DriverContext driverContext;
        private final MemorySpillStore store;
        private final QueryScope scope;
        private final QueryScope.Lease lease;
        private final QueryScope.DriverAllocation allocation;

        Harness(String mode) {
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
            nodeFactory = BlockFactory.builder(bigArrays).breaker(breaker).build();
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
                    store = new MemorySpillStore(MemorySpillStore.Completion.INLINE, null, Long.MAX_VALUE, "benchmark", new Random(SEED));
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

        Operator operator(int limitPerGroup, List<Integer> channels, List<ElementType> elementTypes) {
            if (mode.equals(NONE)) {
                int[] channelArray = channels.stream().mapToInt(Integer::intValue).toArray();
                return new GroupedLimitOperator(limitPerGroup, channelArray, elementTypes, driverContext.blockFactory());
            }
            return new GroupedLimitOperator.Factory(limitPerGroup, channels, elementTypes).get(driverContext);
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

    private static int keyColumns(String keys) {
        return switch (keys) {
            case LONG, KEYWORD, KEYWORD_ORDINALS -> 1;
            case LONG_LONG, LONG_KEYWORD -> 2;
            case KEYWORD_X8 -> 8;
            default -> throw new IllegalArgumentException("unknown keys [" + keys + "]");
        };
    }

    private static List<ElementType> elementTypes(String keys) {
        return switch (keys) {
            case LONG -> List.of(ElementType.LONG);
            case KEYWORD, KEYWORD_ORDINALS -> List.of(ElementType.BYTES_REF);
            case LONG_LONG -> List.of(ElementType.LONG, ElementType.LONG);
            case LONG_KEYWORD -> List.of(ElementType.LONG, ElementType.BYTES_REF);
            case KEYWORD_X8 -> {
                List<ElementType> types = new ArrayList<>(8);
                for (int c = 0; c < 8; c++) {
                    types.add(ElementType.BYTES_REF);
                }
                yield types;
            }
            default -> throw new IllegalArgumentException("unknown keys [" + keys + "]");
        };
    }

    /**
     * Pages whose rows fall uniformly in {@code groups} groups; a row's key columns are functions of its group, and a
     * multivalued row repeats its first column's value with a second one.
     */
    private static List<Page> pages(String keys, int groups, double mvFraction, int pageCount) {
        // the input is built apart from the breakers measured, as a source's pages are charged before the operator sees them
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        SplittableRandom random = new SplittableRandom(SEED);
        List<ElementType> types = elementTypes(keys);
        int divisor = (int) Math.ceil(Math.sqrt(groups));
        List<Page> pages = new ArrayList<>(pageCount);
        for (int p = 0; p < pageCount; p++) {
            int[] groupOfRow = new int[ROWS_PER_PAGE];
            boolean[] multivalued = new boolean[ROWS_PER_PAGE];
            for (int r = 0; r < ROWS_PER_PAGE; r++) {
                groupOfRow[r] = random.nextInt(groups);
                multivalued[r] = mvFraction > 0 && random.nextDouble() < mvFraction;
            }
            Block[] blocks = new Block[types.size()];
            for (int c = 0; c < types.size(); c++) {
                blocks[c] = column(factory, keys, types.get(c), c, groupOfRow, multivalued, divisor);
            }
            Page page = new Page(blocks);
            pages.add(keys.equals(KEYWORD_ORDINALS) ? BlockTestUtils.convertBytesRefsToOrdinals(page) : page);
        }
        return pages;
    }

    private static Block column(
        BlockFactory factory,
        String keys,
        ElementType type,
        int column,
        int[] groupOfRow,
        boolean[] multivalued,
        int divisor
    ) {
        int rows = groupOfRow.length;
        return switch (type) {
            case LONG -> {
                try (LongBlock.Builder builder = factory.newLongBlockBuilder(rows)) {
                    for (int r = 0; r < rows; r++) {
                        long value = value(keys, column, groupOfRow[r], divisor);
                        if (column == 0 && multivalued[r]) {
                            builder.beginPositionEntry();
                            builder.appendLong(value);
                            builder.appendLong(value + 1);
                            builder.endPositionEntry();
                        } else {
                            builder.appendLong(value);
                        }
                    }
                    yield builder.build();
                }
            }
            case BYTES_REF -> {
                try (BytesRefBlock.Builder builder = factory.newBytesRefBlockBuilder(rows)) {
                    for (int r = 0; r < rows; r++) {
                        long value = value(keys, column, groupOfRow[r], divisor);
                        if (column == 0 && multivalued[r]) {
                            builder.beginPositionEntry();
                            builder.appendBytesRef(keyword(column, value));
                            builder.appendBytesRef(keyword(column, value + 1));
                            builder.endPositionEntry();
                        } else {
                            builder.appendBytesRef(keyword(column, value));
                        }
                    }
                    yield builder.build();
                }
            }
            default -> throw new IllegalArgumentException("unsupported key type [" + type + "]");
        };
    }

    /**
     * The value of {@code column} for {@code group}. Two-column keys split the group in two, so each column has about the
     * square root of the groups; the eight-column key repeats the group in each, so it is as selective as one column with
     * eight times the bytes.
     */
    private static long value(String keys, int column, int group, int divisor) {
        return switch (keys) {
            case LONG, KEYWORD, KEYWORD_ORDINALS, KEYWORD_X8 -> group;
            case LONG_LONG, LONG_KEYWORD -> column == 0 ? group / divisor : group % divisor;
            default -> throw new IllegalArgumentException("unknown keys [" + keys + "]");
        };
    }

    private static BytesRef keyword(int column, long value) {
        return new BytesRef("c" + column + "-" + value);
    }
}
