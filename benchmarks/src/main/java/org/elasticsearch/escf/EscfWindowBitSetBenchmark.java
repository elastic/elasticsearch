/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.FixedBitSet;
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
import org.openjdk.jmh.annotations.Warmup;

import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Measures {@link EscfColumn#windowBitSet}, which re-windows a BOOL column's value bitset (bit set = {@code true}) on every
 * {@link EscfColumn#from} and slice, and {@link EscfColumn#windowValidity}, which does the same for every column's validity
 * bitset (bit set = present).
 *
 * <p>This lives in {@code org.elasticsearch.escf} to reach the package-private method: benchmarks run from the classpath,
 * not as modules, so the split package resolves. {@code from} selects a window start that is word aligned ({@code 0},
 * {@code 64}) or not ({@code 13}), and {@code trueRatio} the share of set bits, placed at random; {@code 1.0} is the
 * all-present validity that {@code windowValidity} reports as {@code null}. The source extends 64
 * bits past the window so that the window does not end where the source does.
 *
 * <h2>Ready to run</h2>
 *
 * <pre>{@code
 * cd benchmarks
 * ../gradlew run --args="org.elasticsearch.escf.EscfWindowBitSetBenchmark" | tee /tmp/bench/escf_window_bitset
 *
 * # Sparse, unaligned only
 * ../gradlew run --args="org.elasticsearch.escf.EscfWindowBitSetBenchmark -p trueRatio=0.001 -p from=13"
 * }</pre>
 */
@BenchmarkMode(Mode.AverageTime)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(1)
public class EscfWindowBitSetBenchmark {

    @Param({ "1000", "100000" })
    public int count;

    @Param({ "0", "64", "13" })
    public int from;

    @Param({ "0.001", "0.1", "0.5", "1.0" })
    public double trueRatio;

    private FixedBitSet src;

    @Setup(Level.Trial)
    public void setUp() {
        int length = from + count + 64;
        Random random = new Random(42);
        src = new FixedBitSet(length);
        for (int i = 0; i < length; i++) {
            if (random.nextDouble() < trueRatio) {
                src.set(i);
            }
        }
    }

    @Benchmark
    public FixedBitSet windowBitSet() {
        return EscfColumn.windowBitSet(src, from, count);
    }

    @Benchmark
    public FixedBitSet windowValidity() {
        return EscfColumn.windowValidity(src, from, count);
    }
}
