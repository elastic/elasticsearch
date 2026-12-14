/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * Writes one plain segment, to measure what chunk bounds cost at flush, whether they are kept or not. {@code COLLECT}
 * minus {@code OFF} is the cost of collecting, {@code REJECT} minus {@code COLLECT} of assessing, {@code KEEP} minus
 * {@code REJECT} of writing them, and {@code REJECT} minus {@code OFF} is what a rejected column pays. Only {@code OFF} and {@code REJECT} run by default.
 * Select {@code COLLECT} and {@code KEEP} with {@code -p arm=}.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector" })
@Threads(1)
@Warmup(iterations = 3, time = 3)
@Measurement(iterations = 5, time = 3)
public class ColumnarPlainSkipWriteBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    @Param({ "OFF", "REJECT" })
    PlainSkipArm arm;

    @Param({ "RANDOM", "CLUSTERED", "SORTED_BATCHES", "OVERLAPPING", "LONG_PREFIX" })
    PlainSkipValues values;

    @Param({ "SMALL_32K_128", "DEFAULT_512K_16384" })
    PlainSkipChunks chunks;

    @Param({ "400000" })
    int numDocs;

    private BytesRef[] column;

    /** Bytes of the skip index file; reported by JMH as a secondary metric. */
    @AuxCounters(AuxCounters.Type.EVENTS)
    @State(Scope.Thread)
    public static class Bytes {
        public double skipBytes;

        @Setup(Level.Iteration)
        public void reset() {
            skipBytes = 0;
        }
    }

    @Setup(Level.Trial)
    public void setup() {
        column = values.generate(numDocs, 42);
    }

    @Benchmark
    public long write(Bytes bytes) throws IOException {
        try (Directory directory = new ByteBuffersDirectory()) {
            chunks.write(directory, column, arm.skip());
            bytes.skipBytes = PlainSkipChunks.skipBytes(directory);
            return directory.listAll().length;
        }
    }
}
