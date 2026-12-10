/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.swisshash;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.swisshash.BytesRefSwissHash;
import org.elasticsearch.swisshash.SwissHashFactory;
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

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Measures only {@link BytesRefSwissHash#splitPartition}: one populated hash is split into its partitions and the partitioned
 * keys are released. It isolates the cost of splitting from insertion and merging, so the effect of how the partitions are
 * sized shows up without host noise from a full query.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 8, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 3, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector", "-Xms4g", "-Xmx4g" })
@State(Scope.Thread)
public class BytesRefSwissHashSplitBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    /** Distinct keys in the hash; the PARTITION_THRESHOLD keeps a driver's table at about this size or smaller. */
    @Param({ "1000000" })
    int cardinality;

    /** 16 is a packed key of four ints (ClickBench q35); 84 is a typical URL (q33, q34). */
    @Param({ "16", "84" })
    int keyBytes;

    @Param({ "false", "true" })
    boolean variableLength;

    private static final PartitionedHashTable.PartitionSplitter NOOP_SPLITTER = new PartitionedHashTable.PartitionSplitter() {
        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {}

        @Override
        public void release(CircuitBreaker breaker) {}
    };

    private final NoopCircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
    private BytesRef[] keys;
    private BytesRefSwissHash hash;

    @Setup(Level.Trial)
    public void setup() {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        final int minLen = Math.max(1, keyBytes / 2);
        final int maxLen = keyBytes + keyBytes / 2;
        keys = new BytesRef[cardinality];
        for (int i = 0; i < cardinality; i++) {
            byte[] data = new byte[variableLength ? r.nextInt(minLen, maxLen + 1) : keyBytes];
            r.nextBytes(data);
            keys[i] = new BytesRef(data);
        }
        hash = newHash();
        for (BytesRef key : keys) {
            hash.add(key);
        }
    }

    private BytesRefSwissHash newHash() {
        return SwissHashFactory.getInstance()
            .newBytesRefSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker, BigArrays.NON_RECYCLING_INSTANCE);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        Releasables.close(hash);
    }

    /** Inserting every key into a new hash, to show what any bookkeeping done on insert costs. */
    @Benchmark
    public long insert() {
        try (BytesRefSwissHash fresh = newHash()) {
            for (BytesRef key : keys) {
                fresh.add(key);
            }
            return fresh.size();
        }
    }

    @Benchmark
    public long split() {
        PartitionedHashTable.PartitionedHashKeys keys = hash.splitPartition(breaker, NOOP_SPLITTER);
        long keysInFirstPartition = keys.keysInPartition(0);
        keys.releaseAll(breaker);
        return keysInFirstPartition;
    }
}
