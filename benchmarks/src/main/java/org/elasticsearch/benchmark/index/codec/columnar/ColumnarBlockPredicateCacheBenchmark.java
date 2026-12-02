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
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreScorerSupplier;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.columnar.ColumnarStringTermQuery;
import org.elasticsearch.columnar.ScanBudget;
import org.elasticsearch.columnar.predicatecache.BlockPredicateCache;
import org.elasticsearch.columnar.string.StringColumnSource;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * The block predicate cache on a {@code PLAIN} string column, for the block size it should have and for what a
 * query pays to fill it.
 *
 * <ul>
 *   <li>{@code cold} runs a query against an empty cache, so it pays to fill it. Against {@code blockShift=0}, where
 *       there is no cache, it is the cost of caching a query that is never repeated. It should be within noise.</li>
 *   <li>{@code warm} runs it again once the cache has been filled, which is what a repeated query gets.</li>
 * </ul>
 *
 * <p>The query goes through an {@link IndexSearcher} with Lucene's own query cache off, so only this cache is
 * measured. The columns are one segment of fixed-width values that differ in every row except for the target.
 * {@code CLUSTERED} puts the target in a few runs, so most blocks hold all of it or none of it, which is the shape the
 * cache wins on. {@code RANDOM} spreads it evenly, so a block holds both unless the target is rare, which is the shape
 * it cannot help and the one that shows what it costs.
 *
 * <p>Run with:
 * <pre>
 * ./gradlew :benchmarks:run --args="ColumnarBlockPredicateCacheBenchmark -rf json -rff block-predicate-cache.json"
 * </pre>
 * A smoke run: {@code -p numDocs=100000 -p blockShift=0,12 -wi 1 -i 1 -w 1 -r 1}.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector" })
@Threads(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 2)
public class ColumnarBlockPredicateCacheBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    public enum Layout {
        /** The target in ten runs spread over the segment. */
        CLUSTERED,
        /** Every row is the target with the same probability, independently. */
        RANDOM
    }

    public enum QueryKind {
        /** A whole-value match. */
        TERM,
        /** The target inside the value, which has to read every value it cannot rule out. */
        CONTAINS
    }

    /**
     * What leads the query. A filter on its own reads the whole segment, but one behind a selective filter, such as a
     * time range, is only asked about the documents that filter lets through, and the cache has to fill from those alone.
     */
    public enum Leader {
        /** Nothing: the query is the only filter. */
        NONE,
        /** One run of about 1% of the documents, over the middle of the fifth cluster, as a time range would be. */
        WINDOW,
        /** One document in 64 across the segment, so the query is advanced over almost every block it could read. */
        SPARSE
    }

    private static final int CLUSTERS = 10;
    private static final int SPARSE_STEP = 64;
    private static final String HOT = "hot-00000000000000000000";

    @Param({ "1000000" })
    int numDocs;

    @Param({ "CLUSTERED", "RANDOM" })
    Layout layout;

    /** The share of rows that match. */
    @Param({ "0.001", "0.1" })
    double selectivity;

    @Param({ "TERM" })
    QueryKind queryKind;

    @Param({ "NONE", "WINDOW", "SPARSE" })
    Leader leader;

    /** The cache's block is {@code 2^blockShift} documents; 0 turns the cache off. */
    @Param({ "0", "7", "8", "9", "10", "12", "13" })
    int blockShift;

    private Path path;
    private Directory directory;
    private DirectoryReader reader;
    private IndexSearcher searcher;
    private Query query;
    private BlockPredicateCache cache;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        BlockPredicateCache.setDefaultBlockShift(blockShift);
        final boolean[] hot = hotRows();
        final BytesRef[] values = new BytesRef[numDocs];
        final BytesRef target = new BytesRef(HOT);
        long hotRows = 0;
        long expected = 0;
        for (int i = 0; i < numDocs; i++) {
            values[i] = hot[i] ? target : new BytesRef(row(i));
            hotRows += hot[i] ? 1 : 0;
            expected += hot[i] && led(i) ? 1 : 0;
        }

        path = Files.createTempDirectory("columnar-block-predicate-cache");
        directory = new MMapDirectory(path);
        StringFormat.COLUMNAR_PLAIN.write(directory, values);
        reader = DirectoryReader.open(directory);
        searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);
        final Query filter = switch (queryKind) {
            case TERM -> ColumnarStringTermQuery.term(StringFormat.FIELD, target, false, ScanBudget.UNLIMITED);
            case CONTAINS -> ColumnarStringTermQuery.contains(StringFormat.FIELD, new BytesRef("hot-"), false, ScanBudget.UNLIMITED);
        };
        query = leader == Leader.NONE
            ? filter
            : new BooleanQuery.Builder().add(new LeaderQuery(from(), to(), step()), BooleanClause.Occur.MUST)
                .add(filter, BooleanClause.Occur.FILTER)
                .build();
        final LeafReader leaf = reader.leaves().get(0).reader();
        cache = ((StringColumnSource) leaf.getBinaryDocValues(StringFormat.FIELD)).predicateCache();

        // The answer must not depend on the cache, so the first (cold) run and a warm one are both checked.
        check(expected, searcher.count(query));
        check(expected, searcher.count(query));
        // What a warm run starts from is a cache the filter alone has filled, as an earlier query of it would have, so
        // that a leader asks about blocks the cache already knows.
        check(hotRows, searcher.count(filter));
        check(hotRows, searcher.count(filter));
        check(expected, searcher.count(query));
        if (cache != null) {
            final int[] histogram = cache.states(filter).histogram();
            System.out.printf(
                "cache: shift=%d blocks[unknown=%d none=%d all=%d mixed=%d] bytes=%d%n",
                blockShift,
                histogram[0],
                histogram[1],
                histogram[2],
                histogram[3],
                cache.ramBytesUsed()
            );
        }
    }

    private static void check(long expected, long found) {
        if (expected != found) {
            throw new IllegalStateException("expected " + expected + " matches but found " + found);
        }
    }

    private int from() {
        return switch (leader) {
            case NONE -> 0;
            case WINDOW -> (int) (numDocs * 0.445);
            case SPARSE -> 0;
        };
    }

    private int to() {
        return switch (leader) {
            case NONE -> numDocs;
            case WINDOW -> (int) (numDocs * 0.455);
            case SPARSE -> numDocs;
        };
    }

    private int step() {
        return leader == Leader.SPARSE ? SPARSE_STEP : 1;
    }

    private boolean led(int doc) {
        return doc >= from() && doc < to() && (doc - from()) % step() == 0;
    }

    /** A row that is not the target; fixed width and distinct, so the column stays plain and no two rows repeat. */
    private static byte[] row(int i) {
        final byte[] bytes = new byte[24];
        Arrays.fill(bytes, (byte) '0');
        bytes[0] = 'r';
        bytes[1] = 'o';
        bytes[2] = 'w';
        bytes[3] = '-';
        final byte[] digits = Integer.toString(i).getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(digits, 0, bytes, bytes.length - digits.length, digits.length);
        return bytes;
    }

    private boolean[] hotRows() {
        final boolean[] hot = new boolean[numDocs];
        switch (layout) {
            case CLUSTERED -> {
                final int run = Math.max(1, (int) (selectivity * numDocs) / CLUSTERS);
                final int spacing = numDocs / CLUSTERS;
                for (int cluster = 0; cluster < CLUSTERS; cluster++) {
                    final int start = cluster * spacing + (spacing - run) / 2;
                    Arrays.fill(hot, start, Math.min(numDocs, start + run), true);
                }
            }
            case RANDOM -> {
                final Random random = new Random(42);
                for (int i = 0; i < numDocs; i++) {
                    hot[i] = random.nextDouble() < selectivity;
                }
            }
        }
        return hot;
    }

    /**
     * Documents in {@code [from, to)} that are a whole number of {@code step}s from {@code from}, found for nothing, so
     * that what leads the query costs next to nothing and the filter behind it is what is measured.
     */
    private static final class LeaderQuery extends Query {
        private final int from;
        private final int to;
        private final int step;

        LeaderQuery(int from, int to, int step) {
            this.from = from;
            this.to = to;
            this.step = step;
        }

        @Override
        public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) {
            return new ConstantScoreWeight(this, boost) {
                @Override
                public ScorerSupplier scorerSupplier(LeafReaderContext context) {
                    final int end = Math.min(to, context.reader().maxDoc());
                    final DocIdSetIterator iterator = new DocIdSetIterator() {
                        private int doc = -1;

                        @Override
                        public int docID() {
                            return doc;
                        }

                        @Override
                        public int nextDoc() {
                            return advance(doc + 1);
                        }

                        @Override
                        public int advance(int target) {
                            // In long, since asked to advance to NO_MORE_DOCS a step count times the step overflows an int.
                            final long at = Math.max(target, from);
                            final long next = from + ((at - from + step - 1) / step) * step;
                            return doc = next >= end ? NO_MORE_DOCS : (int) next;
                        }

                        @Override
                        public long cost() {
                            return Math.max(0, (end - from) / step);
                        }
                    };
                    return ConstantScoreScorerSupplier.fromIterator(iterator, score(), scoreMode, context.reader().maxDoc());
                }

                @Override
                public boolean isCacheable(LeafReaderContext ctx) {
                    return false;
                }
            };
        }

        @Override
        public void visit(QueryVisitor visitor) {
            visitor.visitLeaf(this);
        }

        @Override
        public String toString(String field) {
            return "leader[" + from + "," + to + ")/" + step;
        }

        @Override
        public boolean equals(Object other) {
            return sameClassAs(other)
                && from == ((LeaderQuery) other).from
                && to == ((LeaderQuery) other).to
                && step == ((LeaderQuery) other).step;
        }

        @Override
        public int hashCode() {
            return Objects.hash(classHash(), from, to, step);
        }
    }

    /** A query that has never been run against this segment: the cache is emptied first, and the query fills it. */
    @Benchmark
    public void cold(Blackhole bh) throws IOException {
        if (cache != null) {
            cache.clear();
        }
        bh.consume(searcher.count(query));
    }

    /** The query once the cache holds what an earlier query of the same filter found, so every block it knows is skipped or emitted. */
    @Benchmark
    public void warm(Blackhole bh) throws IOException {
        bh.consume(searcher.count(query));
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        BlockPredicateCache.setDefaultBlockShift(BlockPredicateCache.DEFAULT_BLOCK_SHIFT);
        reader.close();
        directory.close();
        try (Stream<Path> files = Files.walk(path)) {
            files.sorted(Comparator.reverseOrder()).forEach(file -> {
                try {
                    Files.deleteIfExists(file);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }
}
