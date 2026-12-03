/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.search.query.terms;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.index.query.bitmapterms.BitmapTermsQuery;
import org.elasticsearch.index.query.bitmapterms.LongBitmap;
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

import java.io.IOException;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Matches a large {@link LongBitmap} against a shard whose {@code long} ids occupy one narrow slice of
 * the value space, the shape that ids built from a high-order time or partition prefix produce: each
 * shard holds one high-32-bit bucket, while the bitmap spans many.
 * <p>
 * The shard holds {@link #SHARD_DOCS} ids in bucket {@link #SHARD_HIGH}, split into {@code segments}
 * segments of consecutive ids, as monotonically assigned ids land in a shard that is not force-merged.
 * The bitmap holds {@link #HITS} of those ids plus {@code misses} ids the shard does not have, placed by
 * {@code position}. Only matching is timed: the bitmap and query are built once per trial.
 * <p>
 * The field mirrors {@code NumberFieldMapper}'s {@code index_terms} encoding without doc values; see
 * {@link IntegerTermsQueryBenchmark}.
 */
@Fork(value = 1, jvmArgsAppend = { "-Xms4g", "-Xmx4g" })
@Warmup(iterations = 2, time = 2)
@Measurement(iterations = 5, time = 2)
@State(Scope.Benchmark)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@BenchmarkMode(Mode.AverageTime)
@SuppressWarnings("unused") // invoked by JMH
public class LongBitmapTermsQueryBenchmark {

    static final String FIELD = "id";
    static final int SHARD_DOCS = 1_000_000;
    static final int HITS = 10_000;
    static final int SHARD_HIGH = 1 << 20;
    /** Buckets on each side of the shard's bucket that misses spread over, a year of daily buckets. */
    static final int MISS_BUCKETS = 365;
    /** Low halves are drawn below this bound, which keeps them sparse within a bucket. */
    static final int LOW_BOUND = 350_000_000;

    private static final FieldType INDEX_TERMS_FIELD_TYPE;
    static {
        INDEX_TERMS_FIELD_TYPE = new FieldType();
        INDEX_TERMS_FIELD_TYPE.setIndexOptions(IndexOptions.DOCS);
        INDEX_TERMS_FIELD_TYPE.setOmitNorms(true);
        INDEX_TERMS_FIELD_TYPE.setTokenized(false);
        INDEX_TERMS_FIELD_TYPE.freeze();
    }

    /** Where the bitmap values the shard does not hold sort relative to the shard's own ids. */
    public enum Position {
        /** In buckets below the shard's: values a forward-only scan must get past before the first hit. */
        BEFORE,
        /** In buckets above the shard's: the scan stops at the shard's last id and never reaches them. */
        AFTER,
        /** In the shard's own bucket, interleaved with its ids. */
        SAME_BUCKET;

        long miss(Random random) {
            return switch (this) {
                case BEFORE -> longFromHalves(SHARD_HIGH - 1 - random.nextInt(MISS_BUCKETS), random.nextInt(LOW_BOUND));
                case AFTER -> longFromHalves(SHARD_HIGH + 1 + random.nextInt(MISS_BUCKETS), random.nextInt(LOW_BOUND));
                case SAME_BUCKET -> longFromHalves(SHARD_HIGH, random.nextInt(LOW_BOUND));
            };
        }
    }

    @Param({ "1", "32" })
    public int segments;

    @Param({ "10000000" })
    public int misses;

    @Param({ "BEFORE", "AFTER", "SAME_BUCKET" })
    public Position position;

    private Directory directory;
    private DirectoryReader reader;
    private IndexSearcher searcher;
    private BitmapTermsQuery query;

    @Setup(Level.Trial)
    public void setupTrial() throws IOException {
        Random random = new Random(42);
        long[] shardIds = distinctSortedIds(random);

        directory = new ByteBuffersDirectory();
        // A buffer larger than the whole shard, so segments are cut only by the explicit flushes below.
        IndexWriterConfig config = new IndexWriterConfig(null).setMergePolicy(NoMergePolicy.INSTANCE).setRAMBufferSizeMB(512);
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            int perSegment = SHARD_DOCS / segments;
            for (int i = 0; i < SHARD_DOCS; i++) {
                Document doc = new Document();
                doc.add(new Field(FIELD, encodeIndexTerm(shardIds[i]), INDEX_TERMS_FIELD_TYPE));
                writer.addDocument(doc);
                if ((i + 1) % perSegment == 0) {
                    writer.flush();
                }
            }
        }
        reader = DirectoryReader.open(directory);
        if (reader.leaves().size() != segments) {
            throw new IllegalStateException("expected " + segments + " segments but got " + reader.leaves().size());
        }
        searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);

        long[] values = new long[HITS + misses];
        for (int i = 0; i < HITS; i++) {
            values[i] = shardIds[random.nextInt(SHARD_DOCS)];
        }
        for (int i = HITS; i < values.length; i++) {
            long miss;
            do {
                miss = position.miss(random);
            } while (Arrays.binarySearch(shardIds, miss) >= 0);
            values[i] = miss;
        }
        query = new BitmapTermsQuery(FIELD, LongBitmap.bitmapOf(values));

        long expectedHits = Arrays.stream(values, 0, HITS).distinct().count();
        int actualHits = searcher.count(query);
        if (actualHits != expectedHits) {
            throw new IllegalStateException("expected " + expectedHits + " hits but got " + actualHits);
        }
    }

    @TearDown(Level.Trial)
    public void tearDownTrial() throws IOException {
        reader.close();
        directory.close();
    }

    @Benchmark
    public int count() throws IOException {
        return searcher.count(query);
    }

    private static long[] distinctSortedIds(Random random) {
        long[] ids = random.ints(0, LOW_BOUND).distinct().limit(SHARD_DOCS).mapToLong(low -> longFromHalves(SHARD_HIGH, low)).toArray();
        Arrays.sort(ids);
        return ids;
    }

    private static long longFromHalves(int high, int low) {
        return ((long) high << 32) | (low & 0xFFFFFFFFL);
    }

    /** Mirrors {@code NumberFieldMapper#encodeIndexTerm} for {@code long}. */
    private static BytesRef encodeIndexTerm(long value) {
        byte[] bytes = new byte[Long.BYTES];
        NumericUtils.longToSortableBytes(value, bytes, 0);
        return new BytesRef(bytes);
    }
}
