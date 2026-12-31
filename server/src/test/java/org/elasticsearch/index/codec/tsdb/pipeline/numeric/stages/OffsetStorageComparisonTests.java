/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.pipeline.numeric.stages;

import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.ByteBuffersIndexOutput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.NumericUtils;
import org.apache.lucene.util.packed.PackedInts;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.codec.tsdb.TSDBDocValuesEncoder;
import org.elasticsearch.index.codec.tsdb.pipeline.FieldContext;
import org.elasticsearch.index.codec.tsdb.pipeline.MetricRole;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineConfig;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineDescriptor;
import org.elasticsearch.index.codec.tsdb.pipeline.StageSpec;
import org.elasticsearch.index.codec.tsdb.pipeline.StaticPipelineConfigResolver;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.NumericBlockEncoder;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.NumericCodecFactory;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Arrays;
import java.util.Random;

import static org.hamcrest.Matchers.lessThan;

/**
 * Storage checks for {@link OffsetCodecStage} on blocks whose values cross zero. Pipelines are resolved through the
 * production {@link StaticPipelineConfigResolver}, so each shape is encoded as ES95 would encode it. Sizes are logged;
 * run with {@code -Dtests.output=always} to see them.
 *
 * <p>A non-monotonic block with a negative minimum must have that minimum removed. Otherwise negative values reach
 * bit-packing, whose sign bit forces 64 bits per value. Before the fix, ES95 skipped the offset whenever
 * {@code |min| < |max| >>> 2}, which made a long gauge in {@code [-5, 123]} eight times larger than in ES819.
 */
public class OffsetStorageComparisonTests extends ESTestCase {

    private static final int[] BLOCK_SIZES = { 128, 512 };
    private static final long SEED = 42L;

    /**
     * A non-monotonic long gauge in [-5, 123] packs at 8 bits. It is one byte larger than ES819, whose block header
     * is a single token where ES95 writes a one-byte stage bitmap.
     */
    public void testMixedSignLongGauge() throws IOException {
        for (int bs : BLOCK_SIZES) {
            final PipelineConfig config = resolve(bs, "gauge", PipelineDescriptor.DataType.LONG, MetricRole.GAUGE);
            final long[] mixed = randomLongsWithEndpoints(bs, -5, 123, new Random(SEED));

            final long es95Mixed = encodedSize(config, mixed);
            final long es819Mixed = es819EncodedSize(bs, mixed);
            logger.info(
                "long gauge bs={} pipeline={}: es95[-5,123]={}B ({} bpv), es819[-5,123]={}B",
                bs,
                config.describeStages(),
                es95Mixed,
                bitsPerValue(config, mixed),
                es819Mixed
            );

            assertEquals(8, bitsPerValue(config, mixed));
            assertEquals(es819Mixed + 1, es95Mixed);
        }
    }

    /**
     * A non-monotonic double gauge in [-0.5, 12.3] with one decimal. ALP turns it into the integers -5..123, which
     * then need the negative minimum removed to pack at 8 bits.
     */
    public void testMixedSignDoubleGauge() throws IOException {
        for (int bs : BLOCK_SIZES) {
            final PipelineConfig alp = resolve(bs, "gauge", PipelineDescriptor.DataType.DOUBLE, MetricRole.GAUGE);
            final PipelineConfig baseline = resolve(bs, "plain", null, null);
            final long[] mixed = toSortableDoubles(randomLongsWithEndpoints(bs, -5, 123, new Random(SEED)), 10.0);

            final long alpMixed = encodedSize(alp, mixed);
            final long baselineMixed = encodedSize(baseline, mixed);
            logger.info(
                "double gauge bs={} pipeline={}: alp[-0.5,12.3]={}B ({} bpv), baseline[-0.5,12.3]={}B",
                bs,
                alp.describeStages(),
                alpMixed,
                bitsPerValue(alp, mixed),
                baselineMixed
            );

            assertEquals(8, bitsPerValue(alp, mixed));
            assertThat(alpMixed, lessThan(baselineMixed));
        }
    }

    /**
     * Sweeps the negative minimum {@code -k} against a fixed maximum of 123: every block packs at the bits needed
     * for its range {@code 123 + k}, never at 64.
     */
    public void testMixedSignThresholdSweep() throws IOException {
        final int bs = 128;
        final long max = 123;
        final PipelineConfig config = resolve(bs, "gauge", PipelineDescriptor.DataType.LONG, MetricRole.GAUGE);
        final StringBuilder table = new StringBuilder();
        for (long k = 1; k <= 64; k++) {
            final long[] values = randomLongsWithEndpoints(bs, -k, max, new Random(SEED));
            final int bpv = bitsPerValue(config, values);
            table.append(Strings.format("%n  min=-%d max=%d -> %d bpv, %d B", k, max, bpv, encodedSize(config, values)));
            assertEquals("k=" + k, PackedInts.unsignedBitsRequired(max + k), bpv);
        }
        logger.info("threshold sweep bs={}:{}", bs, table);
    }

    /**
     * Resolves the production transform stages for the field and ends them in bit-packing: these tests pin how the
     * offset stage drives the bit-pack width, whatever payload the resolver currently picks.
     */
    private static PipelineConfig resolve(int blockSize, String fieldName, PipelineDescriptor.DataType dataType, MetricRole role) {
        final PipelineConfig resolved = StaticPipelineConfigResolver.INSTANCE.resolve(
            new FieldContext(blockSize, fieldName, dataType, role)
        );
        return new PipelineConfig(resolved.dataType(), resolved.blockSize(), resolved.transforms(), new StageSpec.BitPackPayload());
    }

    private static byte[] encode(final PipelineConfig config, final long[] values) throws IOException {
        final NumericBlockEncoder blockEncoder = NumericCodecFactory.DEFAULT.createEncoder(config).newBlockEncoder();
        final ByteBuffersDataOutput bufferOut = new ByteBuffersDataOutput();
        try (IndexOutput out = new ByteBuffersIndexOutput(bufferOut, "test", "test")) {
            blockEncoder.encode(Arrays.copyOf(values, values.length), values.length, out);
        }
        return bufferOut.toArrayCopy();
    }

    private static long encodedSize(final PipelineConfig config, final long[] values) throws IOException {
        return encode(config, values).length;
    }

    /**
     * Reads the bit width chosen by bit-packing. The block starts with a one-byte stage bitmap (every production
     * pipeline has at most 8 stages), followed by the bit-pack payload, whose first field is {@code VInt(bpv)}.
     * Bit widths are at most 64, so the VInt is a single byte.
     */
    private static int bitsPerValue(final PipelineConfig config, final long[] values) throws IOException {
        assert config.specs().size() <= 8 : config.describeStages();
        return encode(config, values)[1] & 0xFF;
    }

    private static long es819EncodedSize(int blockSize, final long[] values) throws IOException {
        final ByteBuffersDataOutput bufferOut = new ByteBuffersDataOutput();
        new TSDBDocValuesEncoder(blockSize).encode(Arrays.copyOf(values, values.length), bufferOut);
        return bufferOut.size();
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
