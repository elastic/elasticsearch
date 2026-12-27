/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.pipeline.numeric.stages;

import org.elasticsearch.index.codec.tsdb.pipeline.EncodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.StageId;

import java.io.IOException;

public class OffsetCodecStageTests extends AbstractTransformStageTestCase {

    public void testIdMatchesStageId() {
        assertEquals(StageId.OFFSET_STAGE.id, OffsetCodecStage.INSTANCE.id());
    }

    public void testSkipsWhenMinIsZero() {
        final int blockSize = randomBlockSize();
        final long[] values = new long[blockSize];
        values[0] = 0;
        for (int i = 1; i < blockSize; i++) {
            values[i] = randomLongBetween(0, 1000);
        }

        assertStageSkipped(OffsetCodecStage.INSTANCE, values, blockSize);
    }

    public void testSkipsWhenMinSmallRelativeToMax() {
        final int blockSize = randomBlockSize();
        final long[] values = new long[blockSize];
        values[0] = 1;
        for (int i = 1; i < blockSize; i++) {
            values[i] = randomLongBetween(100, 1000);
        }

        assertStageSkipped(OffsetCodecStage.INSTANCE, values, blockSize);
    }

    public void testAppliesWhenNegativeMinSmallRelativeToMax() {
        final int blockSize = randomBlockSize();
        final long[] values = new long[blockSize];
        values[0] = -5;
        values[1] = 123;
        for (int i = 2; i < blockSize; i++) {
            values[i] = randomLongBetween(-5, 123);
        }
        final long[] original = values.clone();

        final EncodingContext context = createEncodingContext(blockSize);
        OffsetCodecStage.INSTANCE.encode(values, blockSize, context);

        assertTrue(context.isStageApplied(0));
        for (int i = 0; i < blockSize; i++) {
            assertEquals(original[i] + 5, values[i]);
        }
    }

    public void testRoundTripMixedSign() throws IOException {
        for (int iter = 0; iter < 10; iter++) {
            final int blockSize = randomBlockSize();
            final long max = randomLongBetween(4, 1L << 40);
            // NOTE: cover both sides of the former |min| < max >>> 2 skip boundary.
            final long absMin = randomBoolean() ? randomLongBetween(1, Math.max(1, (max >>> 2) - 1)) : randomLongBetween(max >>> 2, max);
            final long min = -absMin;
            final long[] values = new long[blockSize];
            values[0] = min;
            values[1] = max;
            for (int i = 2; i < blockSize; i++) {
                values[i] = randomLongBetween(min, max);
            }

            final EncodingContext context = createEncodingContext(blockSize);
            OffsetCodecStage.INSTANCE.encode(values.clone(), blockSize, context);
            assertTrue("offset must be applied for min=" + min + " max=" + max, context.isStageApplied(0));

            assertTransformRoundTrip(OffsetCodecStage.INSTANCE, values);
        }
    }

    public void testSkipsOnOverflow() {
        final int blockSize = randomBlockSize();
        final long[] values = new long[blockSize];
        values[0] = Long.MIN_VALUE;
        values[1] = Long.MAX_VALUE;
        for (int i = 2; i < blockSize; i++) {
            values[i] = randomLong();
        }

        assertStageSkipped(OffsetCodecStage.INSTANCE, values, blockSize);
    }

    public void testRoundTrip() throws IOException {
        for (int iter = 0; iter < 10; iter++) {
            final int blockSize = randomBlockSize();
            final long base = randomLongBetween(10000, Long.MAX_VALUE / 2);
            final long[] values = new long[blockSize];
            for (int i = 0; i < blockSize; i++) {
                values[i] = base + randomLongBetween(0, 100);
            }
            assertTransformRoundTrip(OffsetCodecStage.INSTANCE, values);
        }
    }

    public void testRoundTripNegativeMin() throws IOException {
        for (int iter = 0; iter < 10; iter++) {
            final int blockSize = randomBlockSize();
            final long base = randomLongBetween(Long.MIN_VALUE / 2, -10000);
            final long[] values = new long[blockSize];
            for (int i = 0; i < blockSize; i++) {
                values[i] = base + randomLongBetween(0, 100);
            }
            assertTransformRoundTrip(OffsetCodecStage.INSTANCE, values);
        }
    }

    public void testMultiBlockRoundTripWithArrayReuse() throws IOException {
        final int blockSize = randomBlockSize();
        final int numBlocks = randomIntBetween(2, 5);
        final long[][] blocks = new long[numBlocks][blockSize];
        for (int b = 0; b < numBlocks; b++) {
            final long base = randomLongBetween(10000, Long.MAX_VALUE / 2);
            for (int i = 0; i < blockSize; i++) {
                blocks[b][i] = base + randomLongBetween(0, 100);
            }
        }
        assertMultiBlockTransformRoundTrip(OffsetCodecStage.INSTANCE, blocks);
    }

    public void testRoundTripMinAtLongMinValue() throws IOException {
        // NOTE: an all-negative block with min at Long.MIN_VALUE and max at -1 applies offset, so the
        // subtraction wraps and must still round trip.
        final int blockSize = randomBlockSize();
        final long[] values = new long[blockSize];
        values[0] = Long.MIN_VALUE;
        values[blockSize - 1] = -1;
        for (int i = 1; i < blockSize - 1; i++) {
            values[i] = randomLongBetween(Long.MIN_VALUE, -1);
        }
        assertTransformRoundTrip(OffsetCodecStage.INSTANCE, values);
    }
}
