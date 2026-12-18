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
import org.elasticsearch.columnar.string.AdaptivePlainSkip;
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
 * Writes one plain segment, to measure what chunk bounds cost at flush: the difference between {@code bounds} true and
 * false is the cost of collecting and writing them.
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

    @Param({ "false", "true" })
    boolean bounds;

    @Param({ "RANDOM", "CLUSTERED", "SORTED_BATCHES", "OVERLAPPING", "LONG_PREFIX" })
    PlainSkipValues values;

    @Param({ "SMALL_32K_128", "DEFAULT_512K_16384" })
    PlainSkipChunks chunks;

    @Param({ "400000" })
    int numDocs;

    private BytesRef[] column;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        column = values.generate(numDocs, 42);
        // The size is the same for every invocation, so it is printed once. A JMH counter would be summed over iterations.
        try (Directory directory = new ByteBuffersDirectory()) {
            chunks.write(directory, column, AdaptivePlainSkip.of(bounds));
            System.out.println("skip index bytes after a write: " + PlainSkipChunks.skipBytes(directory));
        }
    }

    @Benchmark
    public long write() throws IOException {
        try (Directory directory = new ByteBuffersDirectory()) {
            chunks.write(directory, column, AdaptivePlainSkip.of(bounds));
            return directory.listAll().length;
        }
    }
}
