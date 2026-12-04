/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.Directory;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.columnar.ColumnarNumericRangeQuery;
import org.elasticsearch.columnar.numeric.NumericColumnSource;
import org.elasticsearch.columnar.predicatecache.BlockPredicateCache;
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
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * The block predicate cache on a numeric column, as {@link ColumnarBlockPredicateCacheBenchmark} is for a string one. A
 * range scan costs little for each document and the column already has a skip index, so whether a cache pays is the
 * question here and not a given.
 *
 * <ul>
 *   <li>{@code SORTED}: the values rise with the document, so the skip index finds the interval of the range outright
 *       and nothing is left for a cache to find.</li>
 *   <li>{@code CLUSTERED}: values in runs that stay inside or outside the range, ten of them inside, so the skip index
 *       prunes only the intervals that hold nothing near it, and most blocks hold all of the range or none.</li>
 *   <li>{@code RANDOM}: every value is inside the range with the same probability, so a block holds both unless the
 *       range is rare.</li>
 * </ul>
 *
 * <p>{@code cold} empties the cache first, so it pays to fill it, and {@code warm} runs once the range alone has
 * filled it, as an earlier query of it would have. {@code blockShift=0} has no cache. Run with:
 * <pre>
 * ./gradlew :benchmarks:run --args="ColumnarNumericBlockPredicateCacheBenchmark -rf json -rff numeric-cache.json"
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector" })
@Threads(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 2)
public class ColumnarNumericBlockPredicateCacheBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    public enum Layout {
        SORTED,
        CLUSTERED,
        RANDOM
    }

    private static final String FIELD = NumericFormat.FIELD;
    private static final int CLUSTERS = 10;
    private static final int SPARSE_STEP = 64;
    /** The range the clustered and random layouts ask for; their values are inside it for a match and outside for a miss. */
    private static final long LOW = 1000;
    private static final long HIGH = 1099;

    @Param({ "1000000" })
    int numDocs;

    @Param({ "SORTED", "CLUSTERED", "RANDOM" })
    Layout layout;

    /** The share of rows that match. */
    @Param({ "0.001", "0.1" })
    double selectivity;

    @Param({ "NONE", "WINDOW" })
    ColumnarBlockPredicateCacheBenchmark.Leader leader;

    /** The cache's block is {@code 2^blockShift} documents; 0 turns the cache off. */
    @Param({ "0", "8" })
    int blockShift;

    private Directory directory;
    private DirectoryReader reader;
    private IndexSearcher searcher;
    private Query query;
    private BlockPredicateCache cache;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        BlockPredicateCache.setDefaultBlockShift(blockShift);
        final long[] values = new long[numDocs];
        final boolean[] hot = new boolean[numDocs];
        final long[] range = fill(values, hot);
        directory = NumericFormat.COLUMNAR.buildSegment(FIELD, "GAUGE", values, "columnar-numeric-block-cache-", 128);
        reader = DirectoryReader.open(directory);
        searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);

        final Query filter = new ColumnarNumericRangeQuery(FIELD, range[0], range[1]);
        query = leader == ColumnarBlockPredicateCacheBenchmark.Leader.NONE
            ? filter
            : new BooleanQuery.Builder().add(new SteppedLeaderQuery(from(), to(), 1), BooleanClause.Occur.MUST)
                .add(filter, BooleanClause.Occur.FILTER)
                .build();
        long matching = 0;
        long led = 0;
        for (int i = 0; i < numDocs; i++) {
            final boolean match = values[i] >= range[0] && values[i] <= range[1];
            matching += match ? 1 : 0;
            led += match && i >= from() && i < to() ? 1 : 0;
        }
        final LeafReader leaf = reader.leaves().get(0).reader();
        cache = ((NumericColumnSource) leaf.getBinaryDocValues(FIELD)).predicateCache();

        // The answer must not depend on the cache: a cold run, a warm one, and one over a cache the filter alone has filled.
        check(led, searcher.count(query));
        check(led, searcher.count(query));
        check(matching, searcher.count(filter));
        check(matching, searcher.count(filter));
        check(led, searcher.count(query));
        if (cache != null) {
            final int[] histogram = cache.states(filter).histogram();
            System.out.printf(
                "cache: layout=%s shift=%d blocks[unknown=%d none=%d all=%d mixed=%d] bytes=%d useful-enough=%b%n",
                layout,
                blockShift,
                histogram[0],
                histogram[1],
                histogram[2],
                histogram[3],
                cache.ramBytesUsed(),
                cache.states(filter).worthReading()
            );
        }
    }

    private static void check(long expected, long found) {
        if (expected != found) {
            throw new IllegalStateException("expected " + expected + " matches but found " + found);
        }
    }

    /** Fills the values and which of them are inside the range, and returns the range. */
    private long[] fill(long[] values, boolean[] hot) {
        final Random random = new Random(42);
        switch (layout) {
            case SORTED -> {
                final int run = Math.max(1, (int) (selectivity * numDocs));
                final int start = (numDocs - run) / 2;
                for (int i = 0; i < numDocs; i++) {
                    values[i] = i;
                }
                return new long[] { start, start + run - 1 };
            }
            case CLUSTERED -> {
                final int run = Math.max(1, (int) (selectivity * numDocs) / CLUSTERS);
                final int spacing = numDocs / CLUSTERS;
                for (int cluster = 0; cluster < CLUSTERS; cluster++) {
                    final int start = cluster * spacing + (spacing - run) / 2;
                    for (int i = start; i < Math.min(numDocs, start + run); i++) {
                        hot[i] = true;
                    }
                }
            }
            case RANDOM -> {
                for (int i = 0; i < numDocs; i++) {
                    hot[i] = random.nextDouble() < selectivity;
                }
            }
        }
        for (int i = 0; i < numDocs; i++) {
            // Inside the range for a match, and either side of it for a miss, so the values are not all alike.
            values[i] = hot[i]
                ? LOW + random.nextInt((int) (HIGH - LOW + 1))
                : (random.nextBoolean() ? random.nextInt((int) LOW) : HIGH + 1 + random.nextInt(900));
        }
        return new long[] { LOW, HIGH };
    }

    private int from() {
        return leader == ColumnarBlockPredicateCacheBenchmark.Leader.WINDOW ? (int) (numDocs * 0.445) : 0;
    }

    private int to() {
        return leader == ColumnarBlockPredicateCacheBenchmark.Leader.WINDOW ? (int) (numDocs * 0.455) : numDocs;
    }

    /** A query that has never been run against this segment: the cache is emptied first, and the query fills it. */
    @Benchmark
    public void cold(Blackhole bh) throws IOException {
        if (cache != null) {
            cache.clear();
        }
        bh.consume(searcher.count(query));
    }

    /** The query once the cache holds what an earlier query of the same range found. */
    @Benchmark
    public void warm(Blackhole bh) throws IOException {
        bh.consume(searcher.count(query));
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        BlockPredicateCache.setDefaultBlockShift(BlockPredicateCache.DEFAULT_BLOCK_SHIFT);
        reader.close();
        directory.close();
    }
}
