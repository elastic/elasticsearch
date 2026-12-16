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

import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Measures the cost of building and closing many short-lived single-key {@link BlockHash}es that each see only a few rows, like the
 * operators of many drivers or slices do. {@link BlockHashSmallRangeBenchmark} feeds one hash a million rows, which hides the fixed
 * cost of creating a hash; here that cost is most of the work.
 * <p>
 *     An {@code int} key goes through {@code IntBlockHash}, which starts as two arrays that speculate on small keys, and a
 *     {@code long} key through {@code LongBlockHash}, which is the Swiss hash. Both see the same keys.
 * </p>
 * <p>
 *     The result is reported per hash.
 * </p>
 */
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector", "-Xms2g", "-Xmx2g" })
public class BlockHashManySmallHashesBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int ROWS_PER_HASH = 256;
    private static final int HASHES = 2_000;
    private static final long SEED = 42;

    private final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

    /**
     * The element type of the key: {@code int} takes the speculative path, {@code long} is the Swiss hash baseline.
     */
    @Param({ "int", "long" })
    public String type;

    /**
     * {@code inRange} draws keys from {@code [0, 100)}, so the speculation holds. {@code outOfRange} draws keys from
     * {@code [100000, 200000)}, so the first row leaves it and the table migrates at once. {@code empty} builds and closes a
     * hash that never sees a row, like a partitioning target that is only filled later.
     */
    @Param({ "inRange", "outOfRange", "empty" })
    public String keys;

    private BlockFactory blockFactory;
    private Page page;
    private final Sink sink = new Sink();

    /**
     * The hash of the last iteration. It is only written so that the hashes escape, see {@link #buildManyHashes()}.
     */
    private BlockHash lastHash;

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

        SplittableRandom random = new SplittableRandom(SEED);
        int[] values = new int[ROWS_PER_HASH];
        for (int i = 0; i < ROWS_PER_HASH; i++) {
            values[i] = switch (keys) {
                case "inRange", "empty" -> random.nextInt(100);
                case "outOfRange" -> 100_000 + random.nextInt(100_000);
                default -> throw new IllegalArgumentException("unknown keys [" + keys + "]");
            };
        }
        switch (type) {
            case "int" -> page = new Page(blockFactory.newIntArrayVector(values, ROWS_PER_HASH).asBlock());
            case "long" -> {
                long[] longs = new long[ROWS_PER_HASH];
                for (int i = 0; i < ROWS_PER_HASH; i++) {
                    longs[i] = values[i];
                }
                page = new Page(blockFactory.newLongArrayVector(longs, ROWS_PER_HASH).asBlock());
            }
            default -> throw new IllegalArgumentException("unknown type [" + type + "]");
        }
    }

    @TearDown
    public void tearDown() {
        lastHash = null;
        page.releaseBlocks();
    }

    @Benchmark
    @OperationsPerInvocation(HASHES)
    public long buildManyHashes() {
        ElementType elementType = switch (type) {
            case "int" -> ElementType.INT;
            case "long" -> ElementType.LONG;
            default -> throw new IllegalArgumentException("unknown type [" + type + "]");
        };
        boolean addRows = keys.equals("empty") == false;
        for (int i = 0; i < HASHES; i++) {
            try (BlockHash hash = BlockHash.build(List.of(new BlockHash.GroupSpec(0, elementType)), blockFactory, ROWS_PER_HASH, false)) {
                // Publishing the hash to a field makes it escape, so the JIT cannot remove its allocation. An operator keeps its
                // hash for as long as it runs, so the cost of creating one is real there. Without this, a hash that allocates
                // almost nothing, like an empty one, could be optimized away and look free.
                lastHash = hash;
                if (addRows) {
                    hash.add(page, sink);
                }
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
