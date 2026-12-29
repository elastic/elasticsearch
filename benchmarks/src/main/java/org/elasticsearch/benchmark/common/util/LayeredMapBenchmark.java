/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.common.util;

import org.elasticsearch.common.util.CopyOnFirstWriteMap;
import org.elasticsearch.common.util.LayeredMap;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Compares ways of adding entries one at a time to a large immutable map. The workload mirrors {@code ClusterInfoSimulator}: after every
 * write the caller looks a key up in the current version, and some callers also need that version to remain valid afterwards.
 * <ul>
 * <li>{@code layered}: {@link LayeredMap}, every version is an immutable snapshot.</li>
 * <li>{@code copyEveryWrite}: the naive way to get a snapshot per write, a full {@link HashMap} copy each time.</li>
 * <li>{@code copyOnFirstWrite}: {@link CopyOnFirstWriteMap}, one copy and then in place. It hands out no snapshots, so it is the lower
 * bound for write cost, not a like for like alternative when snapshots are needed.</li>
 * <li>{@code copyOnFirstWriteSnapshot}: {@link CopyOnFirstWriteMap} with {@code toImmutableMap()} after every write, which is how
 * {@code ClusterInfoSimulator} used it before it had {@link LayeredMap}.</li>
 * </ul>
 * The state of the map at the end is then read with {@link #lookup} and {@link #iterate}.
 */
@Fork(1)
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
public class LayeredMapBenchmark {

    @Param({ "10000", "100000" })
    public int baseSize;

    @Param({ "10", "100", "1000" })
    public int writes;

    @Param({ "layered", "copyEveryWrite", "copyOnFirstWrite", "copyOnFirstWriteSnapshot" })
    public String impl;

    private Map<String, Long> base;
    private String[] baseKeys;
    private String[] newKeys;
    private Map<String, Long> built;

    @Setup
    public void setUp() {
        final var baseBuilder = new HashMap<String, Long>();
        baseKeys = new String[baseSize];
        for (int i = 0; i < baseSize; i++) {
            baseKeys[i] = "[index-" + i + "][0][p]";
            baseBuilder.put(baseKeys[i], (long) i);
        }
        base = Map.copyOf(baseBuilder);
        newKeys = new String[writes];
        for (int i = 0; i < writes; i++) {
            newKeys[i] = "[new-index-" + i + "][0][p]";
        }
        built = build(null);
    }

    /** Adds {@code writes} new entries, looking up one key after each, and keeps every intermediate version only as long as it is read. */
    @Benchmark
    public void write(Blackhole bh) {
        build(bh);
    }

    /** Looks up every base key in the finished map; a layered map may check several layers per key. */
    @Benchmark
    public void lookup(Blackhole bh) {
        for (String key : baseKeys) {
            bh.consume(built.get(key));
        }
    }

    /** Iterates the finished map, which a layered map must first flatten. */
    @Benchmark
    public void iterate(Blackhole bh) {
        for (var entry : built.entrySet()) {
            bh.consume(entry);
        }
    }

    /** Flattening is cached in the layered map, so a fresh map has to be built to measure the first iteration. */
    @Benchmark
    public void writeThenIterate(Blackhole bh) {
        for (var entry : build(bh).entrySet()) {
            bh.consume(entry);
        }
    }

    private Map<String, Long> build(Blackhole bh) {
        return switch (impl) {
            case "layered" -> {
                var map = LayeredMap.of(base);
                for (int i = 0; i < writes; i++) {
                    map = map.with(newKeys[i], (long) i);
                    consume(bh, map.get(baseKeys[i % baseSize]));
                }
                yield map;
            }
            case "copyEveryWrite" -> {
                Map<String, Long> map = base;
                for (int i = 0; i < writes; i++) {
                    final var copy = new HashMap<>(map);
                    copy.put(newKeys[i], (long) i);
                    map = copy;
                    consume(bh, map.get(baseKeys[i % baseSize]));
                }
                yield map;
            }
            case "copyOnFirstWrite" -> {
                final var map = new CopyOnFirstWriteMap<>(base);
                for (int i = 0; i < writes; i++) {
                    map.put(newKeys[i], (long) i);
                    consume(bh, map.get(baseKeys[i % baseSize]));
                }
                yield map.toImmutableMap();
            }
            case "copyOnFirstWriteSnapshot" -> {
                final var map = new CopyOnFirstWriteMap<>(base);
                Map<String, Long> snapshot = base;
                for (int i = 0; i < writes; i++) {
                    map.put(newKeys[i], (long) i);
                    snapshot = map.toImmutableMap();
                    consume(bh, snapshot.get(baseKeys[i % baseSize]));
                }
                yield snapshot;
            }
            default -> throw new IllegalArgumentException("unknown impl [" + impl + "]");
        };
    }

    private static void consume(Blackhole bh, Object value) {
        if (bh != null) {
            bh.consume(value);
        }
    }
}
