/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.Utils;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.topn.GroupedTopNOperator;
import org.elasticsearch.compute.operator.topn.GroupedTopNOperator.OutputOrdering;
import org.elasticsearch.compute.operator.topn.TopNEncoder;
import org.elasticsearch.compute.operator.topn.TopNOperator;
import org.elasticsearch.core.Releasables;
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
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * {@code SORT ... | LIMIT N BY} over a long sort column and several key shapes, in the regimes of
 * {@link SpillRegimeHarness}, to show that they cost what the operator costs without spilling. {@code NOT_SORTED} is
 * the data-node and node-reduce operator, the one that spills; {@code SORTED} is the coordinator's, which stays in
 * memory and only reports it. Nothing spills in any arm.
 */
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector", "-Xms4g", "-Xmx4g" })
public class GroupedTopNSpillBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int ROWS_PER_PAGE = 8 * 1024;
    private static final int PAGES = 256;
    private static final int SELF_TEST_PAGES = 4;
    private static final long SEED = 42;

    private static final String LONG = "long";
    private static final String KEYWORD = "keyword";
    private static final String LONG_KEYWORD = "long_keyword";

    static {
        // Smoke test every key shape in every regime, and load the classes as production does
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    static void selfTest() {
        for (String keys : Utils.possibleValues(GroupedTopNSpillBenchmark.class, "keys")) {
            for (String ordering : Utils.possibleValues(GroupedTopNSpillBenchmark.class, "ordering")) {
                List<Page> pages = pages(keys, 1000, SELF_TEST_PAGES);
                try {
                    long expected = -1;
                    for (String mode : Utils.possibleValues(GroupedTopNSpillBenchmark.class, "mode")) {
                        SpillRegimeHarness harness = new SpillRegimeHarness(mode, SEED);
                        try {
                            long positions = run(harness, keys, 3, OutputOrdering.valueOf(ordering), pages);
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

    @Param({ LONG, KEYWORD, LONG_KEYWORD })
    public String keys;

    @Param({ "1000", "100000", "1000000" })
    public int groups;

    @Param({ "1", "10" })
    public int topCount;

    @Param({ "NOT_SORTED", "SORTED" })
    public String ordering;

    @Param({ SpillRegimeHarness.NONE, SpillRegimeHarness.CONTEXT, SpillRegimeHarness.SCOPE_MIN_16MB, SpillRegimeHarness.SCOPE_MIN_0 })
    public String mode;

    private SpillRegimeHarness harness;
    private List<Page> pages;
    private long expected;

    @Setup(Level.Trial)
    public void setup() {
        harness = new SpillRegimeHarness(mode, SEED);
        pages = pages(keys, groups, PAGES);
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
        long positions = run(harness, keys, topCount, OutputOrdering.valueOf(ordering), pages);
        if (expected < 0) {
            expected = positions;
        } else if (positions != expected) {
            throw new AssertionError("emitted [" + positions + "] rows, expected [" + expected + "]");
        }
        return positions;
    }

    private static long run(SpillRegimeHarness harness, String keys, int topCount, OutputOrdering ordering, List<Page> pages) {
        long positions = 0;
        try (Operator operator = operator(harness, keys, topCount, ordering)) {
            for (Page page : pages) {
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

    /** The sort column first, then the key columns. */
    private static Operator operator(SpillRegimeHarness harness, String keys, int topCount, OutputOrdering ordering) {
        List<ElementType> elementTypes = new ArrayList<>();
        List<TopNEncoder> encoders = new ArrayList<>();
        elementTypes.add(ElementType.LONG);
        encoders.add(TopNEncoder.DEFAULT_SORTABLE);
        List<Integer> groupKeys = new ArrayList<>();
        for (ElementType type : keyTypes(keys)) {
            groupKeys.add(elementTypes.size());
            elementTypes.add(type);
            encoders.add(TopNEncoder.DEFAULT_UNSORTABLE);
        }
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false));
        DriverContext driverContext = harness.driverContext();
        if (harness.outsideContext()) {
            return new GroupedTopNOperator(
                driverContext.blockFactory(),
                driverContext.breaker(),
                topCount,
                elementTypes,
                encoders,
                sortOrders,
                groupKeys.stream().mapToInt(Integer::intValue).toArray(),
                8 * 1024,
                Long.MAX_VALUE,
                ordering
            );
        }
        return new GroupedTopNOperator.GroupedTopNOperatorFactory(
            topCount,
            elementTypes,
            encoders,
            sortOrders,
            groupKeys,
            8 * 1024,
            Long.MAX_VALUE,
            ordering
        ).get(driverContext);
    }

    private static List<ElementType> keyTypes(String keys) {
        return switch (keys) {
            case LONG -> List.of(ElementType.LONG);
            case KEYWORD -> List.of(ElementType.BYTES_REF);
            case LONG_KEYWORD -> List.of(ElementType.LONG, ElementType.BYTES_REF);
            default -> throw new IllegalArgumentException("unknown keys [" + keys + "]");
        };
    }

    /**
     * Pages whose rows fall uniformly in {@code groups} groups, with a random sort value; a two-column key splits the
     * group in two, so each column has about the square root of the groups.
     */
    private static List<Page> pages(String keys, int groups, int pageCount) {
        // the input is built apart from the breakers measured, as a source's pages are charged before the operator sees them
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        SplittableRandom random = new SplittableRandom(SEED);
        List<ElementType> types = keyTypes(keys);
        int divisor = (int) Math.ceil(Math.sqrt(groups));
        List<Page> pages = new ArrayList<>(pageCount);
        for (int p = 0; p < pageCount; p++) {
            Block[] blocks = new Block[1 + types.size()];
            int[] groupOfRow = new int[ROWS_PER_PAGE];
            try (LongBlock.Builder sort = factory.newLongBlockBuilder(ROWS_PER_PAGE)) {
                for (int r = 0; r < ROWS_PER_PAGE; r++) {
                    groupOfRow[r] = random.nextInt(groups);
                    sort.appendLong(random.nextLong());
                }
                blocks[0] = sort.build();
            }
            for (int c = 0; c < types.size(); c++) {
                blocks[1 + c] = keyColumn(factory, types.get(c), c, types.size(), groupOfRow, divisor);
            }
            pages.add(new Page(blocks));
        }
        return pages;
    }

    private static Block keyColumn(BlockFactory factory, ElementType type, int column, int columns, int[] groupOfRow, int divisor) {
        int rows = groupOfRow.length;
        return switch (type) {
            case LONG -> {
                try (LongBlock.Builder builder = factory.newLongBlockBuilder(rows)) {
                    for (int r = 0; r < rows; r++) {
                        builder.appendLong(value(column, columns, groupOfRow[r], divisor));
                    }
                    yield builder.build();
                }
            }
            case BYTES_REF -> {
                try (BytesRefBlock.Builder builder = factory.newBytesRefBlockBuilder(rows)) {
                    for (int r = 0; r < rows; r++) {
                        builder.appendBytesRef(new BytesRef("c" + column + "-" + value(column, columns, groupOfRow[r], divisor)));
                    }
                    yield builder.build();
                }
            }
            default -> throw new IllegalArgumentException("unsupported key type [" + type + "]");
        };
    }

    private static long value(int column, int columns, int group, int divisor) {
        if (columns == 1) {
            return group;
        }
        return column == 0 ? group / divisor : group % divisor;
    }
}
