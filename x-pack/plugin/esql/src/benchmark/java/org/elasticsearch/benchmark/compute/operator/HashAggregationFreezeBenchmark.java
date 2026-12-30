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
import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.SCOPE_MIN_0;
import static org.elasticsearch.benchmark.compute.operator.AggregationSpillHarness.SCOPE_MIN_16MB;

/**
 * The FINAL reduction of {@code STATS COUNT(*), SUM(d) BY keys} without a parallel configuration, the operator that
 * spills by freezing its groups, in the regimes spilling adds while it is not triggered: {@code context}, without a query
 * scope, the reduction when spilling is off; {@code scope_min16mb}, under a scope whose budget it never crosses, with
 * production's own-state minimum, so the operator holds headroom, and reserves before each page, only once its groups
 * take 16 MB; {@code scope_min0}, the same with no minimum, so it reserves before every page from the first, as an
 * operator does while its query sits in the upper half of its budget. Nothing spills in any of them.
 * <p>
 *     {@code scope_min16mb} must cost what {@code context} costs while its groups are under 16 MB (100k groups);
 *     {@code scope_min0} measures the round trip per page that remains. Wider matrices go through {@code -p}:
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
                        long[] result = harness.run(
                            AggregationSpillHarness.finalAggregation(keys, null),
                            pages,
                            AggregationSpillHarness.keyColumns(keys),
                            true
                        );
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

    @Param({ LONG, KEYWORD_X4 })
    public String keys;

    @Param({ "100000", "1000000" })
    public int groups;

    @Param({ CONTEXT, SCOPE_MIN_16MB, SCOPE_MIN_0 })
    public String mode;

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
    public long run() {
        long[] result = harness.run(factory, pages, AggregationSpillHarness.keyColumns(keys), false);
        AggregationSpillHarness.checkResult(result, groups, "[" + keys + "] in [" + mode + "]");
        return result[0];
    }
}
