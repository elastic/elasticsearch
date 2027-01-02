/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.elasticsearch.benchmark.Utils;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.core.Releasables;
import org.openjdk.jmh.annotations.AuxCounters;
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

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.CONTEXT;
import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.KEYWORD_X4;
import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.LONG;
import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.SCOPE_MIN_16MB;
import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.SCOPE_SMALL;

/**
 * The FINAL reduction of a high-cardinality {@code STATS COUNT(*), SUM(d) BY keys} on the parallel route, where the
 * operator hands its groups to workers once they pass the partitioning threshold, in three regimes: {@code context},
 * without a query scope, the reduction when spilling is off; {@code scope_min16mb}, under a scope whose budget it never
 * crosses, which must cost what {@code context} costs; {@code scope_small}, under the budget of a 1 GB heap's query, which
 * it crosses, so the partitions go to an in-memory store and come back: the cost of the spill path, without the disk.
 * <p>
 *     The default matrix is the one a run compares; wider ones go through {@code -p}: {@code groups=10000000} (long keys
 *     on the default heap; four wide keys need about 20 GB more), {@code workers=1,8,32}.
 * </p>
 */
@Warmup(iterations = 2)
@Measurement(iterations = 3)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Thread)
// the test framework is on the classpath, through the test store, but the forks never run under its runner
@Fork(
    value = 1,
    jvmArgsPrepend = { "--add-modules=jdk.incubator.vector", "-Xms8g", "-Xmx8g", "-Des.randomness.ignore_test_framework=true" }
)
public class ParallelHashAggregationBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int SELF_TEST_GROUPS = 20_000;
    private static final int SELF_TEST_KEYS_THRESHOLD = 1000;
    private static final long SELF_TEST_BUDGET = 256 * 1024;

    static {
        // Smoke test every key shape in every regime, and load the classes as production does
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    static void selfTest() {
        for (String keys : Utils.possibleValues(ParallelHashAggregationBenchmark.class, "keys")) {
            List<Page> pages = AggregationSpillHarness.finalInput(keys, SELF_TEST_GROUPS);
            try {
                for (String mode : Utils.possibleValues(ParallelHashAggregationBenchmark.class, "mode")) {
                    try (AggregationSpillHarness harness = new AggregationSpillHarness(mode, 4, SELF_TEST_BUDGET, 0)) {
                        HashAggregationOperator.Factory factory = AggregationSpillHarness.finalAggregation(
                            keys,
                            harness.parallelConfig(4, SELF_TEST_KEYS_THRESHOLD)
                        );
                        String what = "[" + keys + "] in [" + mode + "]";
                        long[] result = harness.run(factory, pages, AggregationSpillHarness.keyColumns(keys), true);
                        AggregationSpillHarness.checkResult(result, SELF_TEST_GROUPS, what);
                        boolean spilled = result[2] > 0;
                        if (spilled != mode.equals(SCOPE_SMALL)) {
                            throw new AssertionError(what + (spilled ? " spilled" : " did not spill"));
                        }
                    }
                }
            } finally {
                Releasables.close(pages);
            }
        }
    }

    @Param({ LONG, KEYWORD_X4 })
    public String keys;

    @Param({ "1000000" })
    public int groups;

    @Param({ "4", "16" })
    public int workers;

    @Param({ CONTEXT, SCOPE_MIN_16MB, SCOPE_SMALL })
    public String mode;

    /**
     * What the regime holds and what it asks: the request breaker's peak over an invocation, and the calls it took.
     * Both are the last invocation's, and JMH sums them over the iterations.
     */
    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class Held {
        public long peakBytes;
        public long breakerCalls;
    }

    private AggregationSpillHarness harness;
    private HashAggregationOperator.Factory factory;
    private List<Page> pages;

    @Setup(Level.Trial)
    public void setup() {
        harness = new AggregationSpillHarness(
            mode,
            workers,
            AggregationSpillHarness.SMALL_BUDGET,
            AggregationSpillHarness.SMALL_MIN_SPILL_BYTES
        );
        factory = AggregationSpillHarness.finalAggregation(
            keys,
            harness.parallelConfig(workers, HashAggregationOperator.DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD)
        );
        pages = AggregationSpillHarness.finalInput(keys, groups);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        try {
            Releasables.close(pages);
        } finally {
            harness.close();
        }
    }

    @Benchmark
    public long run(Held held) {
        long[] result = harness.run(factory, pages, AggregationSpillHarness.keyColumns(keys), false);
        AggregationSpillHarness.checkResult(result, groups, "[" + keys + "] in [" + mode + "]");
        held.peakBytes = harness.peakBytes();
        held.breakerCalls = harness.breakerCalls();
        return result[0];
    }
}
