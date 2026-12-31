/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.pipeline;

import org.elasticsearch.test.ESTestCase;

public class StaticPipelineConfigResolverTests extends ESTestCase {

    private static final String TIMESTAMP_FIELD_NAME = "@timestamp";

    public void testResolvesBaselinePipelineShapeForNonTimestampField() {
        final PipelineConfig config = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(randomBlockSize(), randomNonTimestampFieldName(), null, null)
        );

        assertEquals("delta>offset>gcd>bitPack", config.describeStages());
        assertEquals(PipelineDescriptor.DataType.LONG, config.dataType());
        assertEquals(3, config.transforms().size());
        assertNotNull(config.payload());
    }

    public void testResolvesTimestampPipelineShape() {
        final PipelineConfig config = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(randomBlockSize(), TIMESTAMP_FIELD_NAME, null, null)
        );

        assertEquals("splitDelta>delta>offset>gcd>bitPack", config.describeStages());
        assertEquals(PipelineDescriptor.DataType.LONG, config.dataType());
        assertEquals(4, config.transforms().size());
        assertNotNull(config.payload());
    }

    public void testPropagatesBlockSizeFromContext() {
        final int blockSize = randomBlockSize();

        final PipelineConfig config = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, randomNonTimestampFieldName(), null, null)
        );

        assertEquals(blockSize, config.blockSize());
    }

    public void testTimestampFieldGetsDifferentPipelineThanOtherFields() {
        final int blockSize = randomBlockSize();

        final PipelineConfig timestamp = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, TIMESTAMP_FIELD_NAME, null, null)
        );
        final PipelineConfig other = StaticPipelineConfigResolver.resolveBitPack(new FieldContext(blockSize, "metric.value", null, null));

        assertNotEquals(timestamp, other);
        assertEquals("splitDelta>delta>offset>gcd>bitPack", timestamp.describeStages());
        assertEquals("delta>offset>gcd>bitPack", other.describeStages());
    }

    public void testRepeatedResolveReturnsEqualConfigs() {
        final FieldContext context = new FieldContext(randomBlockSize(), randomNonTimestampFieldName(), null, null);

        assertEquals(StaticPipelineConfigResolver.resolveBitPack(context), StaticPipelineConfigResolver.resolveBitPack(context));
    }

    public void testCachedBlockSizesReturnSameInstanceForNonTimestamp() {
        final int blockSize = randomFrom(128, 512);

        final PipelineConfig first = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, randomNonTimestampFieldName(), null, null)
        );
        final PipelineConfig second = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, randomNonTimestampFieldName(), null, null)
        );
        assertSame(first, second);
    }

    public void testCachedBlockSizesReturnSameInstanceForTimestamp() {
        final int blockSize = randomFrom(128, 512);

        final PipelineConfig first = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, TIMESTAMP_FIELD_NAME, null, null)
        );
        final PipelineConfig second = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, TIMESTAMP_FIELD_NAME, null, null)
        );
        assertSame(first, second);
    }

    public void testUncachedBlockSizeStillResolves() {
        final int blockSize = 1 << randomIntBetween(4, 6);

        final PipelineConfig nonTimestamp = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, randomNonTimestampFieldName(), null, null)
        );
        assertEquals(blockSize, nonTimestamp.blockSize());
        assertEquals("delta>offset>gcd>bitPack", nonTimestamp.describeStages());

        final PipelineConfig timestamp = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, TIMESTAMP_FIELD_NAME, null, null)
        );
        assertEquals(blockSize, timestamp.blockSize());
        assertEquals("splitDelta>delta>offset>gcd>bitPack", timestamp.describeStages());
    }

    public void testResolvesSplitDeltaPipelineForLongCounter() {
        final FieldContext context = new FieldContext(
            randomBlockSize(),
            randomNonTimestampFieldName(),
            PipelineDescriptor.DataType.LONG,
            MetricRole.COUNTER
        );

        final PipelineConfig config = StaticPipelineConfigResolver.resolveBitPack(context);

        assertEquals("splitDelta>delta>offset>gcd>bitPack", config.describeStages());
        assertEquals(PipelineDescriptor.DataType.LONG, config.dataType());
    }

    public void testResolvesBaselinePipelineForLongGauge() {
        final FieldContext context = new FieldContext(
            randomBlockSize(),
            randomNonTimestampFieldName(),
            PipelineDescriptor.DataType.LONG,
            MetricRole.GAUGE
        );

        final PipelineConfig config = StaticPipelineConfigResolver.resolveBitPack(context);

        assertEquals("delta>offset>gcd>bitPack", config.describeStages());
    }

    public void testResolvesAlpDoubleCounterPipelineForDoubleCounter() {
        final FieldContext context = new FieldContext(
            randomBlockSize(),
            randomNonTimestampFieldName(),
            PipelineDescriptor.DataType.DOUBLE,
            MetricRole.COUNTER
        );

        final PipelineConfig config = StaticPipelineConfigResolver.resolveBitPack(context);

        assertEquals("alpDouble>splitDelta>delta>offset>gcd>bitPack", config.describeStages());
        assertEquals(PipelineDescriptor.DataType.DOUBLE, config.dataType());
        assertEquals(5, config.transforms().size());
    }

    public void testResolvesAlpDoublePipelineForDoubleGauge() {
        final FieldContext context = new FieldContext(
            randomBlockSize(),
            randomNonTimestampFieldName(),
            PipelineDescriptor.DataType.DOUBLE,
            MetricRole.GAUGE
        );

        final PipelineConfig config = StaticPipelineConfigResolver.resolveBitPack(context);

        assertEquals("alpDouble>delta>offset>gcd>bitPack", config.describeStages());
        assertEquals(PipelineDescriptor.DataType.DOUBLE, config.dataType());
        assertEquals(4, config.transforms().size());
        assertNotNull(config.payload());
    }

    public void testResolvesBaselinePipelineForDoubleWithoutMetricType() {
        final FieldContext context = new FieldContext(
            randomBlockSize(),
            randomNonTimestampFieldName(),
            PipelineDescriptor.DataType.DOUBLE,
            null
        );

        final PipelineConfig config = StaticPipelineConfigResolver.resolveBitPack(context);

        assertEquals("delta>offset>gcd>bitPack", config.describeStages());
    }

    public void testCachedBlockSizesReturnSameInstanceForDoubleGauge() {
        final int blockSize = randomFrom(128, 512);

        final PipelineConfig first = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, randomNonTimestampFieldName(), PipelineDescriptor.DataType.DOUBLE, MetricRole.GAUGE)
        );
        final PipelineConfig second = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, randomNonTimestampFieldName(), PipelineDescriptor.DataType.DOUBLE, MetricRole.GAUGE)
        );
        assertSame(first, second);
    }

    public void testDoubleGaugePipelineDiffersFromBaselineAndSplitDelta() {
        final int blockSize = randomBlockSize();
        final String fieldName = randomNonTimestampFieldName();

        final PipelineConfig alpDouble = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, fieldName, PipelineDescriptor.DataType.DOUBLE, MetricRole.GAUGE)
        );
        final PipelineConfig baseline = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, fieldName, PipelineDescriptor.DataType.LONG, MetricRole.GAUGE)
        );
        final PipelineConfig splitDelta = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, TIMESTAMP_FIELD_NAME, null, null)
        );

        assertNotEquals(alpDouble, baseline);
        assertNotEquals(alpDouble, splitDelta);
        assertEquals("alpDouble>delta>offset>gcd>bitPack", alpDouble.describeStages());
        assertEquals("delta>offset>gcd>bitPack", baseline.describeStages());
        assertEquals("splitDelta>delta>offset>gcd>bitPack", splitDelta.describeStages());
    }

    public void testUncachedBlockSizeStillResolvesForDoubleGauge() {
        final int blockSize = 1 << randomIntBetween(4, 6);

        final PipelineConfig config = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, randomNonTimestampFieldName(), PipelineDescriptor.DataType.DOUBLE, MetricRole.GAUGE)
        );

        assertEquals(blockSize, config.blockSize());
        assertEquals("alpDouble>delta>offset>gcd>bitPack", config.describeStages());
    }

    public void testResolvesBaselinePipelineForLongWithoutMetricType() {
        final FieldContext context = new FieldContext(
            randomBlockSize(),
            randomNonTimestampFieldName(),
            PipelineDescriptor.DataType.LONG,
            null
        );

        final PipelineConfig config = StaticPipelineConfigResolver.resolveBitPack(context);

        assertEquals("delta>offset>gcd>bitPack", config.describeStages());
    }

    public void testCounterAndTimestampShareCachedConfigForKnownBlockSizes() {
        final int blockSize = randomFrom(128, 512);

        final PipelineConfig counter = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, randomNonTimestampFieldName(), PipelineDescriptor.DataType.LONG, MetricRole.COUNTER)
        );
        final PipelineConfig timestamp = StaticPipelineConfigResolver.resolveBitPack(
            new FieldContext(blockSize, TIMESTAMP_FIELD_NAME, null, null)
        );

        assertSame(counter, timestamp);
    }

    public void testByteAlignedZstdKeepsRoutingAndSwapsPayloadAndBlockSize() {
        // NOTE: the experimental routing must mirror the bit-pack routing except for payload and block size.
        final int indexBlockSize = randomBlockSize();
        final FieldContext[] contexts = {
            new FieldContext(indexBlockSize, randomNonTimestampFieldName(), null, null),
            new FieldContext(indexBlockSize, TIMESTAMP_FIELD_NAME, null, null),
            new FieldContext(indexBlockSize, randomNonTimestampFieldName(), PipelineDescriptor.DataType.LONG, MetricRole.COUNTER),
            new FieldContext(indexBlockSize, randomNonTimestampFieldName(), PipelineDescriptor.DataType.DOUBLE, MetricRole.GAUGE),
            new FieldContext(indexBlockSize, randomNonTimestampFieldName(), PipelineDescriptor.DataType.DOUBLE, MetricRole.COUNTER) };
        for (final FieldContext context : contexts) {
            final PipelineConfig bitPack = StaticPipelineConfigResolver.resolveBitPack(context);
            final PipelineConfig zstd = StaticPipelineConfigResolver.resolveByteAlignedZstd(context);

            assertEquals(bitPack.describeStages().replace(">bitPack", ">byteAlignedZstd"), zstd.describeStages());
            assertEquals(bitPack.dataType(), zstd.dataType());
            assertEquals(2048, zstd.blockSize());
            assertEquals(new StageSpec.ByteAlignedZstdPayload(StageSpec.ByteAlignedZstdPayload.DEFAULT_LEVEL), zstd.payload());
        }
    }

    public void testResolveUsesByteAlignedZstdByDefault() {
        // NOTE: the test JVM does not set the opt-out property, so this checks the default
        final FieldContext context = new FieldContext(randomBlockSize(), randomNonTimestampFieldName(), null, null);
        assertSame(StaticPipelineConfigResolver.resolveByteAlignedZstd(context), StaticPipelineConfigResolver.INSTANCE.resolve(context));
    }

    private static int randomBlockSize() {
        return 1 << randomIntBetween(4, 10);
    }

    private static String randomNonTimestampFieldName() {
        // NOTE: randomAlphaOfLengthBetween only produces ASCII alpha characters, so the
        // result can never equal TIMESTAMP_FIELD_NAME ("@timestamp" starts with @).
        return randomAlphaOfLengthBetween(1, 16);
    }
}
