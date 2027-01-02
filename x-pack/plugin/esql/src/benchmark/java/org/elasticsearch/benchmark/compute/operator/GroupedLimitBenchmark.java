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
import org.elasticsearch.compute.operator.GroupedLimitOperator;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.BlockTestUtils;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
    /** The probe of the measured runs: none. */
    private static final Runnable NO_PROBE = () -> {};

    private static final String LONG = "long";
    private static final String KEYWORD = "keyword";
    private static final String KEYWORD_ORDINALS = "keyword_ordinals";
    private static final String LONG_LONG = "long_long";
    private static final String LONG_KEYWORD = "long_keyword";
    private static final String KEYWORD_X8 = "keyword_x8";

    private static final String NONE = SpillRegimeHarness.NONE;
    private static final String CONTEXT = SpillRegimeHarness.CONTEXT;
    private static final String SCOPE_MIN_16MB = SpillRegimeHarness.SCOPE_MIN_16MB;
    private static final String SCOPE_MIN_0 = SpillRegimeHarness.SCOPE_MIN_0;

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
                        SpillRegimeHarness harness = new SpillRegimeHarness(mode, SEED);
                        try {
                            long positions = run(harness, keys, 3, pages, NO_PROBE);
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
                    SpillRegimeHarness.checkPeaks("[" + keys + "]", peaks(keys, 3, pages));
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

    private SpillRegimeHarness harness;
    private List<Page> pages;
    private long expected;

    @Setup(Level.Trial)
    public void setup() {
        harness = new SpillRegimeHarness(mode, SEED);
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
        long positions = run(harness, keys, limitPerGroup, pages, NO_PROBE);
        if (expected < 0) {
            expected = positions;
        } else if (positions != expected) {
            throw new AssertionError("emitted [" + positions + "] rows, expected [" + expected + "]");
        }
        return positions;
    }

    /**
     * The most the node's breaker held over a run of the operator, per regime: what the regimes hold, as against what
     * they cost in time.
     */
    static Map<String, Long> peaks(String keys, int limitPerGroup, List<Page> pages) {
        Map<String, Long> peaks = new LinkedHashMap<>();
        for (String mode : SpillRegimeHarness.PEAK_MODES) {
            SpillRegimeHarness harness = new SpillRegimeHarness(mode, SEED);
            try {
                SpillRegimeHarness.Peak peak = harness.peak();
                run(harness, keys, limitPerGroup, pages, peak);
                peaks.put(mode, peak.max());
            } finally {
                harness.close();
            }
        }
        return peaks;
    }

    /**
     * Builds the input of {@link #peaks}: {@code pageCount} pages over {@code groups} groups; the caller releases them.
     */
    static List<Page> peakInput(String keys, int groups, int pageCount) {
        return pages(keys, groups, 0, pageCount);
    }

    /** @param probe called after each call that may change what the operator holds */
    private static long run(SpillRegimeHarness harness, String keys, int limitPerGroup, List<Page> pages, Runnable probe) {
        int keyColumns = keyColumns(keys);
        List<Integer> channels = new ArrayList<>(keyColumns);
        for (int c = 0; c < keyColumns; c++) {
            channels.add(c);
        }
        List<ElementType> elementTypes = elementTypes(keys);
        long positions = 0;
        try (Operator operator = operator(harness, limitPerGroup, channels, elementTypes)) {
            for (Page page : pages) {
                while (operator.needsInput() == false) {
                    Page out = operator.getOutput();
                    probe.run();
                    if (out != null) {
                        positions += out.getPositionCount();
                        out.releaseBlocks();
                    }
                }
                operator.addInput(page.shallowCopy());
                probe.run();
            }
            operator.finish();
            probe.run();
            while (operator.isFinished() == false) {
                Page out = operator.getOutput();
                probe.run();
                if (out != null) {
                    positions += out.getPositionCount();
                    out.releaseBlocks();
                }
            }
        }
        return positions;
    }

    private static Operator operator(SpillRegimeHarness harness, int limitPerGroup, List<Integer> channels, List<ElementType> types) {
        DriverContext driverContext = harness.driverContext();
        if (harness.outsideContext()) {
            int[] channelArray = channels.stream().mapToInt(Integer::intValue).toArray();
            return new GroupedLimitOperator(limitPerGroup, channelArray, types, driverContext.blockFactory());
        }
        return new GroupedLimitOperator.Factory(limitPerGroup, channels, types).get(driverContext);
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
