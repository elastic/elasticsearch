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
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.columnar.string.ChunkRangeOptions;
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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * Merges plain segments into one, to measure what chunk bounds cost in a merge. The inputs hold no bounds, so a merge
 * that keeps them works them out from the values. The difference between {@code bounds} true and false is the cost of
 * collecting and writing them.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector" })
@Threads(1)
@Warmup(iterations = 3, time = 3)
@Measurement(iterations = 5, time = 3)
public class ColumnarPlainSkipMergeBenchmark {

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

    @Param({ "4" })
    int segments;

    private Directory inputs;
    private Directory merging;

    @Setup(Level.Trial)
    public void writeInputs() throws IOException {
        final BytesRef[] column = values.generate(numDocs, 42);
        inputs = new ByteBuffersDirectory();
        chunks.writeSegments(inputs, column, segments, ChunkRangeOptions.of(false));
        // The size is the same for every invocation, so it is printed once. A JMH counter would be summed over iterations.
        try (Directory merged = copyOfInputs()) {
            chunks.merge(merged, ChunkRangeOptions.of(bounds));
            System.out.println("skip index bytes after a merge: " + PlainSkipChunks.skipBytes(merged));
        }
    }

    /** Fresh segments for every merge, since merging consumes them. */
    @Setup(Level.Invocation)
    public void copyInputs() throws IOException {
        merging = copyOfInputs();
    }

    private Directory copyOfInputs() throws IOException {
        final Directory copy = new ByteBuffersDirectory();
        for (String file : inputs.listAll()) {
            copy.copyFrom(inputs, file, file, IOContext.DEFAULT);
        }
        return copy;
    }

    @Benchmark
    public long merge() throws IOException {
        chunks.merge(merging, ChunkRangeOptions.of(bounds));
        return merging.listAll().length;
    }

    @TearDown(Level.Invocation)
    public void dropMerged() throws IOException {
        merging.close();
    }

    @TearDown(Level.Trial)
    public void dropInputs() throws IOException {
        inputs.close();
    }
}
