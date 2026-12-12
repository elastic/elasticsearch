/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query.bitmapterms;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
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
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * What a shard pays to decode a {@code bitmap_terms} query on {@code long} ids: either the whole bitmap,
 * or first the shard's range of high 32 bits, read from per-segment min/max terms or points, and then
 * only the buckets in that range. Small bitmaps show the lookup's fixed cost; the large one, as in
 * {@code LongBitmapDecodeBenchmark}, what skipping saves. Lives in the bitmap module's package to reach
 * the range lookup the query builder uses.
 */
@Fork(value = 1, jvmArgsAppend = { "-Xms4g", "-Xmx4g" })
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 5, time = 1)
@State(Scope.Benchmark)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@BenchmarkMode(Mode.AverageTime)
@SuppressWarnings("unused") // invoked by JMH
public class LongBitmapShardRangeBenchmark {

    static final String TERMS_FIELD = "id_terms";
    static final String POINTS_FIELD = "id_points";
    static final int SHARD_DOCS = 100_000;
    static final int BUCKETS = 365;
    /** The shard's bucket, in the middle of the bitmap's range. */
    static final int SHARD_HIGH = (1 << 20) + BUCKETS / 2;
    static final int LOW_BOUND = 350_000_000;

    private static final FieldType INDEX_TERMS_FIELD_TYPE;
    static {
        INDEX_TERMS_FIELD_TYPE = new FieldType();
        INDEX_TERMS_FIELD_TYPE.setIndexOptions(IndexOptions.DOCS);
        INDEX_TERMS_FIELD_TYPE.setOmitNorms(true);
        INDEX_TERMS_FIELD_TYPE.setTokenized(false);
        INDEX_TERMS_FIELD_TYPE.freeze();
    }

    /** Which index structure the shard's range is read from. */
    public enum Index {
        TERMS,
        POINTS
    }

    /** The query's bitmap. */
    public enum Bitmap {
        /** One value, in the shard's bucket. */
        ONE_VALUE(1, 1),
        /** 100 values over ten buckets around the shard's. */
        SMALL(100, 10),
        /** 10M values over a year of daily buckets, sparse within each. */
        LARGE(10_000_000, BUCKETS);

        final int values;
        final int buckets;

        Bitmap(int values, int buckets) {
            this.values = values;
            this.buckets = buckets;
        }
    }

    @Param({ "1", "32" })
    public int segments;

    @Param({ "TERMS", "POINTS" })
    public Index index;

    @Param({ "ONE_VALUE", "SMALL", "LARGE" })
    public Bitmap bitmap;

    private Directory directory;
    private DirectoryReader reader;
    private byte[] bytes;

    @Setup(Level.Trial)
    public void setupTrial() throws IOException {
        Random random = new Random(42);
        directory = new ByteBuffersDirectory();
        // A buffer larger than the whole shard, so segments are cut only by the explicit flushes below.
        IndexWriterConfig config = new IndexWriterConfig(null).setMergePolicy(NoMergePolicy.INSTANCE).setRAMBufferSizeMB(512);
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            int perSegment = SHARD_DOCS / segments;
            for (int i = 0; i < SHARD_DOCS; i++) {
                long id = ((long) SHARD_HIGH << 32) | random.nextInt(LOW_BOUND);
                Document doc = new Document();
                byte[] term = new byte[Long.BYTES];
                NumericUtils.longToSortableBytes(id, term, 0);
                doc.add(new Field(TERMS_FIELD, new BytesRef(term), INDEX_TERMS_FIELD_TYPE));
                doc.add(new LongPoint(POINTS_FIELD, id));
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

        Roaring64NavigableMap values = new Roaring64NavigableMap();
        int firstHigh = SHARD_HIGH - bitmap.buckets / 2;
        for (int i = 0; i < bitmap.values; i++) {
            values.addLong(((long) (firstHigh + random.nextInt(bitmap.buckets)) << 32) | random.nextInt(LOW_BOUND));
        }
        values.runOptimize();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        values.serializePortable(new DataOutputStream(out));
        bytes = out.toByteArray();

        BitmapTermsQueryBuilder.HighRange range = range();
        if (range.min() != SHARD_HIGH || range.max() != SHARD_HIGH) {
            throw new IllegalStateException("expected the shard's range to be bucket " + SHARD_HIGH + " but got " + range);
        }
    }

    @TearDown(Level.Trial)
    public void tearDownTrial() throws IOException {
        reader.close();
        directory.close();
    }

    private BitmapTermsQueryBuilder.HighRange range() throws IOException {
        return switch (index) {
            case TERMS -> BitmapTermsQueryBuilder.HighRange.ofTerms(reader, TERMS_FIELD);
            case POINTS -> BitmapTermsQueryBuilder.HighRange.ofPoints(reader, POINTS_FIELD);
        };
    }

    /** The control: decode every bucket without asking the shard. */
    @Benchmark
    public LongBitmap fullDecode() throws IOException {
        return LongBitmap.deserializePortable(bytes);
    }

    /** What the query builder does: read the shard's range, then decode only the buckets in it. */
    @Benchmark
    public LongBitmap rangeThenDecode() throws IOException {
        BitmapTermsQueryBuilder.HighRange range = range();
        return LongBitmap.deserializePortable(bytes, range.min(), range.max());
    }
}
