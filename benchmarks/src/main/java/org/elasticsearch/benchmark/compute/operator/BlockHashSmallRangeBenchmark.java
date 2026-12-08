/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.compute.operator;

import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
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
 * Measures only the group id computation of a single-key {@link BlockHash}, with the aggregators replaced by a sink, to isolate the
 * cost of the hash itself.
 * <p>
 *     An {@code int} key goes through {@code IntBlockHash}, which speculates that keys are small non-negative ints, and a
 *     {@code long} key through {@code LongBlockHash}, which uses the Swiss hash. Both see the same keys, so a single build
 *     shows the difference between the two. Every invocation builds a new hash, like an operator does, so the cost of
 *     allocating the table and of migrating out of the speculation is part of the result.
 * </p>
 * <p>
 *     {@code long} is only an approximate baseline, even for {@code random} keys. {@code IntBlockHash} looks a key up once per run
 *     of equal keys, which {@code LongBlockHash} does not do: on {@code sorted} pages that makes the {@code int} versus
 *     {@code long} ratio count an older difference, and on {@code random} pages {@code IntBlockHash} still scans the first rows of
 *     a page for runs before it falls back to one lookup per row. That matters for results near parity. To measure only what the
 *     direct table adds, run the {@code int} cells on a build with and a build without it.
 * </p>
 * <p>
 *     The result is reported per row.
 * </p>
 */
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(value = 2, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector", "-Xms2g", "-Xmx2g" })
public class BlockHashSmallRangeBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int ROWS_PER_PAGE = 8192;
    private static final int PAGES = 128;
    private static final int TOTAL_ROWS = ROWS_PER_PAGE * PAGES;
    private static final long SEED = 42;

    private final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

    /**
     * The element type of the key: {@code int} takes the speculative path, {@code long} is the Swiss hash baseline.
     */
    @Param({ "int", "long" })
    public String type;

    /**
     * Keys are in {@code [0, range)}. The speculation covers {@code [0, 4096)}, so 4097 has a single key out of range.
     */
    @Param({ "4", "64", "1024", "4096", "4097", "100000" })
    public int range;

    /**
     * {@code random} draws every key uniformly, {@code sorted} has long runs of equal keys, like the sort field of an index.
     * {@code long} is an approximate baseline for {@code int} for both, and a poor one for {@code sorted}, see the class description.
     */
    @Param({ "random", "sorted" })
    public String distribution;

    /**
     * {@code none} keeps every key in range. {@code last} replaces the final row with {@code -1}, so the hash speculates for the
     * whole input and only then pays for the migration.
     */
    @Param({ "none", "last" })
    public String outlier;

    private BlockFactory blockFactory;
    private final List<Page> pages = new ArrayList<>();
    private final Sink sink = new Sink();

    @Setup
    public void setup() {
        CircuitBreakerService breakerService = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            Settings.EMPTY,
            List.of(),
            clusterSettings
        );
        BigArrays bigArrays = new BigArrays(new PageCacheRecycler(Settings.EMPTY), breakerService, "request");
        CircuitBreaker breaker = breakerService.getBreaker("request");
        blockFactory = BlockFactory.builder(bigArrays).breaker(breaker).build();

        int[] keys = new int[TOTAL_ROWS];
        SplittableRandom random = new SplittableRandom(SEED);
        for (int i = 0; i < TOTAL_ROWS; i++) {
            keys[i] = switch (distribution) {
                case "random" -> random.nextInt(range);
                case "sorted" -> (int) ((long) i * range / TOTAL_ROWS);
                default -> throw new IllegalArgumentException("unknown distribution [" + distribution + "]");
            };
        }
        switch (outlier) {
            case "none" -> {
            }
            case "last" -> keys[TOTAL_ROWS - 1] = -1;
            default -> throw new IllegalArgumentException("unknown outlier [" + outlier + "]");
        }
        for (int start = 0; start < TOTAL_ROWS; start += ROWS_PER_PAGE) {
            switch (type) {
                case "int" -> {
                    int[] page = new int[ROWS_PER_PAGE];
                    System.arraycopy(keys, start, page, 0, ROWS_PER_PAGE);
                    pages.add(new Page(blockFactory.newIntArrayVector(page, ROWS_PER_PAGE).asBlock()));
                }
                case "long" -> {
                    long[] page = new long[ROWS_PER_PAGE];
                    for (int i = 0; i < ROWS_PER_PAGE; i++) {
                        page[i] = keys[start + i];
                    }
                    pages.add(new Page(blockFactory.newLongArrayVector(page, ROWS_PER_PAGE).asBlock()));
                }
                default -> throw new IllegalArgumentException("unknown type [" + type + "]");
            }
        }
    }

    @TearDown
    public void tearDown() {
        for (Page page : pages) {
            page.releaseBlocks();
        }
        pages.clear();
    }

    @Benchmark
    @OperationsPerInvocation(TOTAL_ROWS)
    public long addAllPages() {
        ElementType elementType = switch (type) {
            case "int" -> ElementType.INT;
            case "long" -> ElementType.LONG;
            default -> throw new IllegalArgumentException("unknown type [" + type + "]");
        };
        try (BlockHash hash = BlockHash.build(List.of(new BlockHash.GroupSpec(0, elementType)), blockFactory, ROWS_PER_PAGE, false)) {
            for (Page page : pages) {
                hash.add(page, sink);
            }
        }
        return sink.checksum;
    }

    /**
     * Stands in for the aggregators: reads the first and last id of every batch of group ids, which is as cheap as it can be while
     * keeping the hash from being optimized away, and the same for both key types.
     */
    private static final class Sink implements GroupingAggregatorFunction.AddInput {
        long checksum;

        @Override
        public void add(int positionOffset, IntArrayBlock groupIds) {
            checksum += groupIds.getInt(0) + groupIds.getInt(groupIds.getPositionCount() - 1);
        }

        @Override
        public void add(int positionOffset, IntBigArrayBlock groupIds) {
            checksum += groupIds.getInt(0) + groupIds.getInt(groupIds.getPositionCount() - 1);
        }

        @Override
        public void add(int positionOffset, IntVector groupIds) {
            checksum += groupIds.getInt(0) + groupIds.getInt(groupIds.getPositionCount() - 1);
        }

        @Override
        public void close() {}
    }
}
