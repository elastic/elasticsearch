/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.escf;

import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.plugins.internal.MeteringModel;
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

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Measures the sweeps an {@link EscfColumn} makes over its own present rows: the tuple cursors it hands to Lucene and the sums of
 * the row sizes. {@link EscfColumnCursorBenchmark} covers reading a column through its cursor; this one covers the code inside the
 * column that decides which rows to visit.
 *
 * <p>The score is per sweep over {@code rows} rows, so the small size shows what it costs to start a sweep and the large one what
 * it costs per row. A column caches the pages of its payload on first use and production sweeps the columns of a batch a few times
 * at most, so every invocation wraps the data in a new column, whose cost is part of the score. Before measuring, every sweep runs
 * on every kind, as on a node that indexes all of them.
 *
 * <pre>{@code
 * ./gradlew -p benchmarks run --args 'EscfColumnSweepBenchmark -prof gc'
 * }</pre>
 *
 * <p>When comparing two versions, compare the same cell across 3 or more forks of each, interleaved if the difference is small.
 */
@BenchmarkMode(Mode.AverageTime)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(3)
public class EscfColumnSweepBenchmark {

    /** The kinds with a tuple cursor that skips absent rows; an array column's walks its offsets instead. */
    private static final List<String> KINDS = List.of("long", "double", "string", "union");

    private static final int POLLUTION_ROWS = 64;
    private static final int POLLUTION_PASSES = 3000;

    private static final MeteringModel MODEL = new MeteringModel() {
        @Override
        public boolean hasExcludedRootField(String fieldName) {
            return false;
        }

        @Override
        public long stringBytes(int utf8Length) {
            return utf8Length;
        }

        @Override
        public long binaryBytes(int length) {
            return length;
        }

        @Override
        public long numberBytes() {
            return Long.BYTES;
        }

        @Override
        public long booleanBytes() {
            return 1;
        }
    };

    /** {@code largeString} holds strings of 1 to 4 KB, some of which span two pages of the payload; {@code string} hardly has any. */
    @Param({ "long", "double", "string", "largeString", "union" })
    public String kind;

    /** {@code dense}: every row has a value. {@code sparse}: about half the rows are absent. */
    @Param({ "dense", "sparse" })
    public String density;

    @Param({ "64", "4096" })
    public int rows;

    private EscfColumnData data;
    private int[] sizes;
    private long[] meteredSizes;

    @Setup
    public void setUp() {
        for (int pass = 0; pass < POLLUTION_PASSES; pass++) {
            for (String pollutingKind : KINDS) {
                init(pollutingKind, pass % 2 == 0, POLLUTION_ROWS);
                pollutionSink += tupleCursor() + sizes()[0] + meteredSizes()[0];
            }
        }
        init(kind, density.equals("sparse"), rows);
    }

    /** Keeps the JIT from dropping the pollution loops as dead code. */
    private static volatile long pollutionSink;

    private void init(String kind, boolean sparse, int rows) {
        data = EscfColumnCursorBenchmark.buildColumn(kind, sparse, 42, rows).columnData();
        sizes = new int[rows];
        meteredSizes = new long[rows];
    }

    /** Walks the cursor Lucene reads the column's values from. */
    @Benchmark
    public long tupleCursor() {
        final EscfColumn column = EscfColumn.from(data);
        return switch (column.kind()) {
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE -> sumLongs(column.longCursor());
            case EscfColumnKind.STRING, EscfColumnKind.UNION -> sumLengths(column.bytesRefCursor(false));
            default -> throw new IllegalStateException("unexpected column kind [" + EscfColumnKind.name(column.kind()) + "]");
        };
    }

    /** Adds up the row sizes. The sums may overflow over the invocations, which is harmless. */
    @Benchmark
    public int[] sizes() {
        EscfColumn.from(data).addSizesInBytes(sizes);
        return sizes;
    }

    /** Adds up the metered row sizes. The sums may overflow over the invocations, which is harmless. */
    @Benchmark
    public long[] meteredSizes() {
        EscfColumn.from(data).addMeteredSizes(meteredSizes, MODEL);
        return meteredSizes;
    }

    private static long sumLongs(LongTupleCursor cursor) {
        long sum = 0;
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            sum = sum * 31 + doc + cursor.longValue();
        }
        return sum;
    }

    private static long sumLengths(ObjectTupleCursor<BytesRef> cursor) {
        long sum = 0;
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            sum = sum * 31 + doc + cursor.value().length;
        }
        return sum;
    }
}
