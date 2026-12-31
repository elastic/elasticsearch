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
import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.LONG_X2;
import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.SCOPE_ARMED;
import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.SCOPE_MIN_0;
import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.SCOPE_MIN_16MB;

/**
 * The FINAL reduction of {@code STATS COUNT(*), SUM(d) BY keys} without a parallel configuration, the operator that
 * spills by freezing its groups, in the regimes spilling adds while it is not triggered: {@code context}, without a query
 * scope, the reduction when spilling is off; {@code scope_min16mb}, under a scope whose budget it never comes near, with
 * production's own-state minimum, so the operator asks before each page whether it may arm and is told no, by a
 * comparison until its groups take 16 MB and by the node's breaker after; {@code scope_min0}, the same with no
 * minimum, so every page asks the node's breaker; {@code scope_armed}, on a node whose request breaker is half full,
 * so the operator is armed from the first page: it holds a run writer and what a page may add, reserved across pages.
 * Nothing spills in any of them.
 * <p>
 *     The scopes that do not arm must cost what {@code context} costs and hold what it holds; {@code scope_armed} may
 *     hold the headroom on top, which {@code peakBytes} shows. Wider matrices go through {@code -p}:
 *     {@code groups=10000000} for long keys.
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
public class HashAggregationFreezeBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int SELF_TEST_GROUPS = 20_000;

    static {
        // Smoke test every key shape in every regime, and load the classes as production does
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    static void selfTest() {
        for (String keys : Utils.possibleValues(HashAggregationFreezeBenchmark.class, "keys")) {
            List<Page> pages = AggregationSpillHarness.finalInput(keys, SELF_TEST_GROUPS);
            try {
                for (String mode : Utils.possibleValues(HashAggregationFreezeBenchmark.class, "mode")) {
                    try (AggregationSpillHarness harness = new AggregationSpillHarness(mode, 0, 0, 0)) {
                        String what = "[" + keys + "] in [" + mode + "]";
                        HashAggregationOperator.Factory factory = AggregationSpillHarness.finalAggregation(keys, null);
                        if (factory.reservesMemory() == false) {
                            // then its driver would not allocate on the scope, and the scopes would measure no credit breaker
                            throw new AssertionError(what + " does not reserve memory");
                        }
                        long[] result = harness.run(factory, pages, AggregationSpillHarness.keyColumns(keys), true);
                        AggregationSpillHarness.checkResult(result, SELF_TEST_GROUPS, what);
                        if (result[2] > 0) {
                            throw new AssertionError(what + " spilled");
                        }
                    }
                }
            } finally {
                Releasables.close(pages);
            }
        }
    }

    @Param({ LONG, LONG_X2, KEYWORD_X4 })
    public String keys;

    @Param({ "100000", "1000000" })
    public int groups;

    @Param({ CONTEXT, SCOPE_MIN_16MB, SCOPE_MIN_0, SCOPE_ARMED })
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
        harness = new AggregationSpillHarness(mode, 0, 0, 0);
        factory = AggregationSpillHarness.finalAggregation(keys, null);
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
