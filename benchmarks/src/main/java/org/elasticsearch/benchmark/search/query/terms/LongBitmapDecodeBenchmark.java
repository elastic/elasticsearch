/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.search.query.terms;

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
import org.openjdk.jmh.annotations.Warmup;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Decodes the bytes of a {@code bitmap_terms} query on {@code long} ids, the per-shard work done before
 * any matching. The bitmap spans {@link #BUCKETS} high-32-bit buckets, a year of daily buckets, while a
 * shard whose ids carry a time or partition prefix can only match one of them; see
 * {@link LongBitmapTermsQueryBenchmark}.
 */
@Fork(value = 1, jvmArgsAppend = { "-Xms4g", "-Xmx4g" })
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@State(Scope.Benchmark)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@BenchmarkMode(Mode.AverageTime)
@SuppressWarnings("unused") // invoked by JMH
public class LongBitmapDecodeBenchmark {

    static final int BUCKETS = 365;
    /** The shard's bucket, in the middle of the bitmap's range so buckets are skipped on both sides. */
    static final int SHARD_HIGH = (1 << 20) + BUCKETS / 2;

    /** How closely each bucket's low halves are packed, which decides its container type. */
    public enum Density {
        /** Spread over 350M low halves: a handful per 65,536-value container, so array containers. */
        SPARSE(350_000_000),
        /** Packed into 262,144 low halves: four containers of ~6,800 values each, so bitmap containers. */
        DENSE(1 << 18);

        final int lowBound;

        Density(int lowBound) {
            this.lowBound = lowBound;
        }
    }

    /** Which buckets get decoded into memory. */
    public enum Decode {
        /** Every bucket, as a shard did when it could not tell which ones it may match. */
        ALL {
            @Override
            LongBitmap decode(byte[] bytes) throws IOException {
                return LongBitmap.deserializePortable(bytes);
            }
        },
        /** Only the shard's bucket; the others are stepped over. */
        SHARD_BUCKET {
            @Override
            LongBitmap decode(byte[] bytes) throws IOException {
                return LongBitmap.deserializePortable(bytes, SHARD_HIGH, SHARD_HIGH);
            }
        };

        abstract LongBitmap decode(byte[] bytes) throws IOException;
    }

    @Param({ "10000000" })
    public int values;

    @Param({ "SPARSE", "DENSE" })
    public Density density;

    @Param({ "ALL", "SHARD_BUCKET" })
    public Decode decode;

    private byte[] bytes;

    @Setup(Level.Trial)
    public void setupTrial() throws IOException {
        Random random = new Random(42);
        Roaring64NavigableMap bitmap = new Roaring64NavigableMap();
        for (int i = 0; i < values; i++) {
            int high = SHARD_HIGH - BUCKETS / 2 + random.nextInt(BUCKETS);
            bitmap.addLong(((long) high << 32) | random.nextInt(density.lowBound));
        }
        bitmap.runOptimize();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        bitmap.serializePortable(new DataOutputStream(out));
        bytes = out.toByteArray();

        long expected = switch (decode) {
            case ALL -> bitmap.getLongCardinality();
            case SHARD_BUCKET -> bitmap.rankLong(((long) SHARD_HIGH << 32) | 0xFFFF_FFFFL) - bitmap.rankLong(((long) SHARD_HIGH << 32) - 1);
        };
        long actual = decode.decode(bytes).cardinality();
        if (actual != expected) {
            throw new IllegalStateException("expected " + expected + " values but decoded " + actual);
        }
    }

    @Benchmark
    public LongBitmap deserialize() throws IOException {
        return decode.decode(bytes);
    }
}
