/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.pipeline.numeric.stages;

import org.apache.lucene.store.ByteArrayDataOutput;
import org.elasticsearch.index.codec.tsdb.pipeline.EncodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.StageId;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.PayloadCodecStage;

import java.io.IOException;

import static org.hamcrest.Matchers.lessThan;

public class ByteAlignedZstdCodecStageTests extends AbstractPayloadStageTestCase {

    @Override
    protected PayloadCodecStage createStage(int blockSize) {
        return new ByteAlignedZstdCodecStage(blockSize, randomIntBetween(1, 19));
    }

    public void testIdMatchesStageId() {
        assertEquals(StageId.BYTE_ALIGNED_ZSTD_PAYLOAD.id, new ByteAlignedZstdCodecStage(128, 3).id());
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

    public void testRoundTripRepetitiveValues() throws IOException {
        // NOTE: the case the stage exists for: values that repeat, so zstd actually compresses
        final int blockSize = randomBlockSize();
        final int bits = randomIntBetween(1, 64);
        final long[] pattern = new long[randomIntBetween(1, 16)];
        for (int i = 0; i < pattern.length; i++) {
            pattern[i] = randomValueWithExactBits(bits);
        }
        final long[] values = new long[blockSize];
        for (int i = 0; i < blockSize; i++) {
            values[i] = pattern[i % pattern.length];
        }
        assertPayloadRoundTrip(values);
    }

    public void testMultiBlockRoundTripWithArrayReuse() throws IOException {
        final int blockSize = randomBlockSize();
        final int numBlocks = randomIntBetween(2, 5);
        final long[][] blocks = new long[numBlocks][blockSize];
        for (int b = 0; b < numBlocks; b++) {
            // NOTE: randomly include all-zeros blocks to verify the zero path clears stale data
            final int bits = randomIntBetween(0, 64);
            final boolean repetitive = randomBoolean();
            final long repeated = randomValueWithExactBits(bits);
            for (int i = 0; i < blockSize; i++) {
                blocks[b][i] = repetitive ? repeated : randomValueWithExactBits(bits);
            }
        }
        assertMultiBlockPayloadRoundTrip(blocks);
    }

    public void testPartialBlockRoundTrip() throws IOException {
        for (int iter = 0; iter < 10; iter++) {
            final int blockSize = randomBlockSize();
            final int partialSize = randomIntBetween(1, blockSize - 1);
            final int bits = randomIntBetween(0, 64);
            final long[] values = new long[partialSize];
            for (int i = 0; i < partialSize; i++) {
                values[i] = randomValueWithExactBits(bits);
            }
            assertPayloadRoundTrip(values, partialSize, blockSize);
        }
    }

    public void testRepetitiveValuesAreCompressed() throws IOException {
        final int blockSize = 2048;
        final long[] values = new long[blockSize];
        for (int i = 0; i < blockSize; i++) {
            values[i] = (i / 16) % 8; // runs of 16 values in [0, 8)
        }
        final int encodedLength = encodedLength(values, blockSize);
        // one byte per value uncompressed; zstd must do much better on runs
        assertThat(encodedLength, lessThan(blockSize / 4));
    }

    public void testIncompressibleValuesAreStoredRaw() throws IOException {
        final int blockSize = randomBlockSize();
        final long[] values = new long[blockSize];
        for (int i = 0; i < blockSize; i++) {
            values[i] = randomValueWithExactBits(64);
        }
        final int encodedLength = encodedLength(values, blockSize);
        // NOTE: bytesPerValue byte + VInt(count) + VInt(0) + raw bytes; random longs do not compress
        final int headerLength = 1 + vIntLength(blockSize) + 1;
        assertEquals(headerLength + blockSize * Long.BYTES, encodedLength);
    }

    private static int encodedLength(final long[] values, int blockSize) throws IOException {
        final EncodingContext context = new EncodingContext(blockSize, 1);
        context.setValueCount(blockSize);
        context.setCurrentPosition(0);
        context.applyStage(0);
        final byte[] buffer = new byte[blockSize * Long.BYTES + 256];
        final ByteArrayDataOutput out = new ByteArrayDataOutput(buffer);
        new ByteAlignedZstdCodecStage(blockSize, 19).encode(values.clone(), blockSize, out, context);
        return out.getPosition();
    }

    private static int vIntLength(int value) {
        int length = 1;
        while ((value & ~0x7F) != 0) {
            value >>>= 7;
            length++;
        }
        return length;
    }
}
