/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.pipeline.numeric.stages;

import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.store.ByteArrayDataOutput;
import org.elasticsearch.index.codec.tsdb.pipeline.DecodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.EncodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.StageId;
import org.elasticsearch.index.codec.tsdb.pipeline.StageSpec;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.PayloadCodecStage;

import java.io.IOException;
import java.util.Arrays;

public class BitPackZstdPayloadCodecStageTests extends AbstractPayloadStageTestCase {

    @Override
    protected PayloadCodecStage createStage(int blockSize) {
        return new BitPackZstdPayloadCodecStage(blockSize, randomIntBetween(1, 19));
    }

    public void testIdMatchesStageId() {
        assertEquals(StageId.BITPACK_ZSTD_PAYLOAD.id, new BitPackZstdPayloadCodecStage(128, StageSpec.ZstdPayload.DEFAULT_LEVEL).id());
    }

    public void testRoundTripRandomBitWidths() throws IOException {
        for (int bits = 0; bits <= 64; bits++) {
            final int blockSize = randomBlockSize();
            final long[] values = new long[blockSize];
            for (int i = 0; i < blockSize; i++) {
                values[i] = randomValueWithExactBits(bits);
            }
            assertPayloadRoundTrip(values);
        }
    }

    public void testRoundTripNegativeValues() throws IOException {
        final int blockSize = randomBlockSize();
        final long[] values = new long[blockSize];
        for (int i = 0; i < blockSize; i++) {
            values[i] = randomLongBetween(Long.MIN_VALUE, -1);
        }
        assertPayloadRoundTrip(values);
    }

    public void testRoundTripRepeatedValues() throws IOException {
        final int blockSize = randomBlockSize();
        final long[] values = new long[blockSize];
        Arrays.fill(values, randomLong());
        assertPayloadRoundTrip(values);
    }

    public void testMultiBlockRoundTripWithArrayReuse() throws IOException {
        final int blockSize = randomBlockSize();
        final int numBlocks = randomIntBetween(2, 5);
        final long[][] blocks = new long[numBlocks][blockSize];
        for (int b = 0; b < numBlocks; b++) {
            final int bits = randomIntBetween(0, 64);
            for (int i = 0; i < blockSize; i++) {
                blocks[b][i] = randomValueWithExactBits(bits);
            }
        }
        assertMultiBlockPayloadRoundTrip(blocks);
    }

    /** A partial block decodes its real values and zeros after them. */
    public void testPartialBlockRoundTrip() throws IOException {
        final int blockSize = 128;
        final int valueCount = randomIntBetween(1, blockSize - 1);
        final long[] values = new long[blockSize];
        for (int i = 0; i < valueCount; i++) {
            values[i] = randomLong();
        }
        final long[] expected = values.clone();

        final BitPackZstdPayloadCodecStage stage = new BitPackZstdPayloadCodecStage(blockSize, StageSpec.ZstdPayload.DEFAULT_LEVEL);
        final byte[] buffer = new byte[blockSize * Long.BYTES + 256];
        final ByteArrayDataOutput out = new ByteArrayDataOutput(buffer);
        stage.encode(values, valueCount, out, new EncodingContext(blockSize, 1));

        final long[] decoded = new long[blockSize];
        Arrays.fill(decoded, -1L);
        final int count = stage.decode(decoded, new ByteArrayDataInput(buffer, 0, out.getPosition()), new DecodingContext(blockSize, 1));
        assertEquals(blockSize, count);
        assertArrayEquals(expected, decoded);
    }

    /** Repetition compresses: a constant block is far smaller than its raw 8 bytes per value. */
    public void testConstantBlockCompresses() throws IOException {
        final int blockSize = 512;
        final long[] values = new long[blockSize];
        Arrays.fill(values, 1_700_000_000_000L);
        final byte[] buffer = new byte[blockSize * Long.BYTES + 256];
        final ByteArrayDataOutput out = new ByteArrayDataOutput(buffer);
        new BitPackZstdPayloadCodecStage(blockSize, StageSpec.ZstdPayload.DEFAULT_LEVEL).encode(
            values,
            blockSize,
            out,
            new EncodingContext(blockSize, 1)
        );
        assertTrue("constant block took " + out.getPosition() + " bytes", out.getPosition() < 64);
    }
}
