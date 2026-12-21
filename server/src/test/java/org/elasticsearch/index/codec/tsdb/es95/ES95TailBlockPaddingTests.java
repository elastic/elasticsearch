/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.es95;

import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.ByteBuffersIndexOutput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.codec.tsdb.pipeline.FieldContext;
import org.elasticsearch.index.codec.tsdb.pipeline.MetricRole;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineConfig;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineDescriptor;
import org.elasticsearch.index.codec.tsdb.pipeline.StaticPipelineConfigResolver;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.NumericBlockDecoder;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.NumericCodecFactory;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Arrays;
import java.util.Random;

import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Tests {@link ES95NumericFieldEncoder#encodeLastBlock}, which picks the padding of a field's last, partial block.
 * Pipelines are resolved through the production {@link StaticPipelineConfigResolver}, so each shape is encoded as
 * ES95 would encode it. Sizes are logged; run with {@code -Dtests.output=always} to see them.
 */
public class ES95TailBlockPaddingTests extends ESTestCase {

    private static final int[] BLOCK_SIZES = { 128, 512 };
    private static final long SEED = 42L;
    private static final long BASE_TIMESTAMP = 1_700_000_000_000L;
    private static final long INTERVAL_MS = 10_000L;

    /** The real values of the last block decode unchanged, whatever padding was chosen. */
    public void testLastBlockRoundTrips() throws IOException {
        for (int iter = 0; iter < 50; iter++) {
            final int bs = randomFrom(128, 512);
            final PipelineConfig config = randomPipeline(bs);
            final int count = randomIntBetween(1, bs);
            final long[] values = new long[bs];
            for (int i = 0; i < count; i++) {
                values[i] = randomLong();
            }
            final long[] expected = Arrays.copyOf(values, count);

            final ES95NumericFieldEncoder encoder = newEncoder(config);
            final ByteBuffersDataOutput out = new ByteBuffersDataOutput();
            try (IndexOutput indexOut = new ByteBuffersIndexOutput(out, "test", "test")) {
                encoder.encodeLastBlock(values, count, bs, indexOut);
            }

            final NumericBlockDecoder decoder = NumericCodecFactory.DEFAULT.createDecoder(encoder.descriptor()).newBlockDecoder();
            final long[] decoded = new long[bs];
            decoder.decode(decoded, bs, out.toDataInput());
            assertArrayEquals(config.describeStages() + " count=" + count, expected, Arrays.copyOf(decoded, count));
        }
    }

    /** The chosen padding is never larger than zero padding, the layout written before. */
    public void testNeverLargerThanZeroPadding() throws IOException {
        for (int iter = 0; iter < 50; iter++) {
            final int bs = randomFrom(128, 512);
            final PipelineConfig config = randomPipeline(bs);
            final int count = randomIntBetween(1, bs);
            final long[] values = new long[bs];
            final long base = randomLongBetween(-1_000_000, 1_000_000);
            for (int i = 0; i < count; i++) {
                values[i] = base + randomLongBetween(0, 1000);
            }
            assertThat(
                config.describeStages(),
                lastBlockSize(config, values, count),
                lessThanOrEqualTo(zeroPaddedSize(config, values, count))
            );
        }
    }

    /** {@code @timestamp}, descending within one series at a fixed interval. */
    public void testTimestamp() throws IOException {
        for (int bs : BLOCK_SIZES) {
            final long[] full = new long[bs];
            for (int i = 0; i < bs; i++) {
                full[i] = BASE_TIMESTAMP - i * INTERVAL_MS;
            }
            final long[] totals = logSizes("timestamp", resolve(bs, "@timestamp", PipelineDescriptor.DataType.LONG, null), full);
            assertThat(totals[1], lessThan(totals[0]));
        }
    }

    /** Long gauge oscillating in [1000, 1100]. */
    public void testLongGauge() throws IOException {
        for (int bs : BLOCK_SIZES) {
            final long[] full = randomLongsWithEndpoints(bs, 1000, 1100, new Random(SEED));
            final long[] totals = logSizes("long gauge", resolve(bs, "gauge", PipelineDescriptor.DataType.LONG, MetricRole.GAUGE), full);
            assertThat(totals[1], lessThan(totals[0]));
        }
    }

    /** Long counter rising by small random increments from one million. */
    public void testLongCounter() throws IOException {
        for (int bs : BLOCK_SIZES) {
            final Random rng = new Random(SEED);
            final long[] full = new long[bs];
            full[0] = 1_000_000L;
            for (int i = 1; i < bs; i++) {
                full[i] = full[i - 1] + 1 + rng.nextInt(50);
            }
            final long[] totals = logSizes(
                "long counter",
                resolve(bs, "counter", PipelineDescriptor.DataType.LONG, MetricRole.COUNTER),
                full
            );
            assertThat(totals[1], lessThan(totals[0]));
        }
    }

    /** Double gauge in [22.0, 25.0] with one decimal. */
    public void testDoubleGauge() throws IOException {
        for (int bs : BLOCK_SIZES) {
            final long[] full = toSortableDoubles(randomLongsWithEndpoints(bs, 220, 250, new Random(SEED)), 10.0);
            final long[] totals = logSizes(
                "double gauge",
                resolve(bs, "gauge", PipelineDescriptor.DataType.DOUBLE, MetricRole.GAUGE),
                full
            );
            assertThat(totals[1], lessThanOrEqualTo(totals[0]));
        }
    }

    /** Double counter rising by small random two-decimal increments from 1000.00. */
    public void testDoubleCounter() throws IOException {
        for (int bs : BLOCK_SIZES) {
            final Random rng = new Random(SEED);
            final long[] cents = new long[bs];
            cents[0] = 100_000L;
            for (int i = 1; i < bs; i++) {
                cents[i] = cents[i - 1] + 1 + rng.nextInt(500);
            }
            final long[] totals = logSizes(
                "double counter",
                resolve(bs, "counter", PipelineDescriptor.DataType.DOUBLE, MetricRole.COUNTER),
                toSortableDoubles(cents, 100.0)
            );
            assertThat(totals[1], lessThanOrEqualTo(totals[0]));
        }
    }

    /**
     * Encodes the last block for several fill levels with zero padding and with {@link ES95NumericFieldEncoder#encodeLastBlock},
     * logs the sizes, and returns the two totals over all fill levels as {@code [zero, chosen]}.
     */
    private long[] logSizes(final String shape, final PipelineConfig config, final long[] full) throws IOException {
        final int bs = config.blockSize();
        final int[] fills = { 1, 2, bs / 8, bs / 4, bs / 2, bs - 1 };
        final long[] totals = new long[2];
        final StringBuilder table = new StringBuilder();
        for (int n : fills) {
            final long zero = zeroPaddedSize(config, full, n);
            final long chosen = lastBlockSize(config, full, n);
            totals[0] += zero;
            totals[1] += chosen;
            table.append(Strings.format("%n  n=%4d: zero=%dB chosen=%dB", n, zero, chosen));
        }
        logger.info("{} bs={} pipeline={} totals zero={}B chosen={}B:{}", shape, bs, config.describeStages(), totals[0], totals[1], table);
        return totals;
    }

    private static long lastBlockSize(final PipelineConfig config, final long[] values, int count) throws IOException {
        final ByteBuffersDataOutput out = new ByteBuffersDataOutput();
        try (IndexOutput indexOut = new ByteBuffersIndexOutput(out, "test", "test")) {
            newEncoder(config).encodeLastBlock(values.clone(), count, config.blockSize(), indexOut);
        }
        return out.size();
    }

    private static long zeroPaddedSize(final PipelineConfig config, final long[] values, int count) throws IOException {
        final long[] padded = Arrays.copyOf(values, config.blockSize());
        Arrays.fill(padded, count, padded.length, 0L);
        final ByteBuffersDataOutput out = new ByteBuffersDataOutput();
        try (IndexOutput indexOut = new ByteBuffersIndexOutput(out, "test", "test")) {
            newEncoder(config).encodeBlock(padded, config.blockSize(), indexOut);
        }
        return out.size();
    }

    private static ES95NumericFieldEncoder newEncoder(final PipelineConfig config) {
        return new ES95NumericFieldEncoder(NumericCodecFactory.DEFAULT.createEncoder(config));
    }

    private static PipelineConfig randomPipeline(int blockSize) {
        return switch (randomIntBetween(0, 3)) {
            case 0 -> resolve(blockSize, "@timestamp", PipelineDescriptor.DataType.LONG, null);
            case 1 -> resolve(blockSize, "gauge", PipelineDescriptor.DataType.LONG, MetricRole.GAUGE);
            case 2 -> resolve(blockSize, "gauge", PipelineDescriptor.DataType.DOUBLE, MetricRole.GAUGE);
            case 3 -> resolve(blockSize, "counter", PipelineDescriptor.DataType.DOUBLE, MetricRole.COUNTER);
            default -> throw new AssertionError("unreachable");
        };
    }

    private static PipelineConfig resolve(int blockSize, String fieldName, PipelineDescriptor.DataType dataType, MetricRole role) {
        return StaticPipelineConfigResolver.INSTANCE.resolve(new FieldContext(blockSize, fieldName, dataType, role));
    }

    /** Random values in {@code [lo, hi]} with both endpoints present, so the range is exact. */
    private static long[] randomLongsWithEndpoints(int size, long lo, long hi, final Random rng) {
        final long[] values = new long[size];
        for (int i = 0; i < size; i++) {
            values[i] = lo + (long) (rng.nextDouble() * (hi - lo + 1));
        }
        values[size / 3] = lo;
        values[2 * size / 3] = hi;
        return values;
    }

    private static long[] toSortableDoubles(final long[] scaled, double divisor) {
        final long[] out = new long[scaled.length];
        for (int i = 0; i < scaled.length; i++) {
            out[i] = NumericUtils.doubleToSortableLong(scaled[i] / divisor);
        }
        return out;
    }
}
