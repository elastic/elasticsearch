/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.substrate;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.elasticsearch.lucene.store.IndexInputUtils;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Exercises each {@link ChunkCodec} on its own — one chunk written and read back through a {@link Directory}
 * — including the mapped input a segment is normally read from, where a chunk is decompressed straight out
 * of the file rather than through a copy.
 */
public class ChunkCodecTests extends ESTestCase {

    public void testRoundTrip() throws IOException {
        for (ChunkCodec codec : ChunkCodec.values()) {
            assertRoundTrip(codec, repetitive(50_000));
            assertRoundTrip(codec, incompressible(50_000));
            assertRoundTrip(codec, new byte[] { 7 });
        }
    }

    public void testDeltaChunksOfEqualWidthValuesRoundTrip() throws IOException {
        for (int width = 1; width <= 16; width++) {
            for (int pattern = 0; pattern < 4; pattern++) {
                final byte[] chunk = fixedWidthValues(width, between(2, 700), pattern);
                try (Directory dir = newDirectory()) {
                    final int stored;
                    try (IndexOutput out = dir.createOutput("chunk.bin", IOContext.DEFAULT)) {
                        stored = ChunkCodec.DELTA_ZSTD.newCompressor(width).write(chunk, chunk.length, out);
                    }
                    try (IndexInput in = dir.openInput("chunk.bin", IOContext.DEFAULT)) {
                        final byte[] read = new byte[chunk.length];
                        ChunkCodec.DELTA_ZSTD.newDecompressor().read(in, stored, read, chunk.length);
                        assertArrayEquals("width " + width + " pattern " + pattern, chunk, read);
                    }
                }
            }
        }
    }

    public void testDeltaChunksShrinkValuesInRuns() throws IOException {
        final int width = 15;
        final byte[] chunk = fixedWidthValues(width, 546, 0);
        try (Directory dir = newDirectory()) {
            final int delta = writeWidth(dir, ChunkCodec.DELTA_ZSTD, width, chunk);
            final int plain = writeWidth(dir, ChunkCodec.ZSTD, width, chunk);
            assertTrue("delta " + delta + " plain " + plain, delta * 2 < plain);
        }
    }

    public void testDeltaChunksOfRandomValuesCostNoMoreThanZstd() throws IOException {
        final byte[] chunk = incompressible(15 * 546);
        try (Directory dir = newDirectory()) {
            final int delta = writeWidth(dir, ChunkCodec.DELTA_ZSTD, 15, chunk);
            final int plain = writeWidth(dir, ChunkCodec.ZSTD, 15, chunk);
            assertTrue("delta " + delta + " plain " + plain, delta <= plain + 1);
        }
    }

    public void testDeltaChunkWithPartialValueFallsBackToZstd() throws IOException {
        final byte[] chunk = fixedWidthValues(15, 100, 0);
        final byte[] partial = Arrays.copyOf(chunk, chunk.length - 3);
        assertRoundTrip(ChunkCodec.DELTA_ZSTD, partial);
        try (Directory dir = newDirectory()) {
            final int stored = writeWidth(dir, ChunkCodec.DELTA_ZSTD, 15, partial);
            try (IndexInput in = dir.openInput("chunk-DELTA_ZSTD.bin", IOContext.DEFAULT)) {
                final byte[] read = new byte[partial.length];
                ChunkCodec.DELTA_ZSTD.newDecompressor().read(in, stored, read, partial.length);
                assertArrayEquals(partial, read);
            }
        }
    }

    private int writeWidth(Directory dir, ChunkCodec codec, int width, byte[] chunk) throws IOException {
        try (IndexOutput out = dir.createOutput("chunk-" + codec + ".bin", IOContext.DEFAULT)) {
            return codec.newCompressor(width).write(chunk, chunk.length, out);
        }
    }

    /** Pattern 0 counts down in small steps, 1 counts up, 2 is random, 3 jumps between the extremes of the width. */
    private byte[] fixedWidthValues(int width, int count, int pattern) {
        final byte[] bytes = new byte[width * count];
        final byte[] value = new byte[width];
        random().nextBytes(value);
        for (int i = 0; i < count; i++) {
            switch (pattern) {
                case 0 -> step(value, -between(1, 5));
                case 1 -> step(value, between(1, 5));
                case 2 -> random().nextBytes(value);
                case 3 -> Arrays.fill(value, randomBoolean() ? (byte) 0 : (byte) 0xff);
                default -> throw new AssertionError();
            }
            System.arraycopy(value, 0, bytes, i * width, width);
        }
        return bytes;
    }

    private static void step(byte[] value, int delta) {
        int carry = delta;
        for (int i = value.length - 1; i >= 0 && carry != 0; i--) {
            final int sum = (value[i] & 0xff) + carry;
            value[i] = (byte) sum;
            carry = sum >> 8;
        }
    }

    /**
     * The read path takes the compressed bytes as a slice of the mapped file when the input can hand one
     * out, which {@link MMapDirectory} can and the wrapping directories used elsewhere in these tests
     * cannot. Both paths must decode the same chunk identically.
     */
    public void testRoundTripOverMappedInput() throws IOException {
        try (Directory dir = new MMapDirectory(createTempDir())) {
            final byte[] chunk = repetitive(200_000);
            final int stored = write(dir, ChunkCodec.ZSTD, chunk);
            try (IndexInput in = dir.openInput("chunk.bin", IOContext.DEFAULT)) {
                assertTrue("a mapped input must be able to hand out segment slices", IndexInputUtils.canUseSegmentSlices(in));
                final byte[] read = new byte[chunk.length];
                ChunkCodec.ZSTD.newDecompressor().read(in, stored, read, chunk.length);
                assertArrayEquals(chunk, read);
            }
        }
    }

    /** A chunk is decoded into a reused buffer, which is usually larger than the chunk it holds. */
    public void testDecodesIntoOversizedBuffer() throws IOException {
        try (Directory dir = newDirectory()) {
            final byte[] chunk = repetitive(20_000);
            final int stored = write(dir, ChunkCodec.ZSTD, chunk);
            try (IndexInput in = dir.openInput("chunk.bin", IOContext.DEFAULT)) {
                final byte[] read = new byte[chunk.length * 3];
                Arrays.fill(read, (byte) 0x7f);
                ChunkCodec.ZSTD.newDecompressor().read(in, stored, read, chunk.length);
                assertArrayEquals(chunk, Arrays.copyOf(read, chunk.length));
                assertEquals("decoding must not write past the chunk", (byte) 0x7f, read[chunk.length]);
            }
        }
    }

    /** A truncated or corrupted chunk must fail rather than hand back a short or wrong buffer. */
    public void testCorruptChunkIsRejected() throws IOException {
        try (Directory dir = newDirectory()) {
            final byte[] chunk = repetitive(10_000);
            final int stored = write(dir, ChunkCodec.ZSTD, chunk);
            try (IndexInput in = dir.openInput("chunk.bin", IOContext.DEFAULT)) {
                final byte[] read = new byte[chunk.length];
                expectThrows(
                    Exception.class,
                    () -> ChunkCodec.ZSTD.newDecompressor().read(in, stored - between(1, stored / 2), read, chunk.length)
                );
            }
        }
    }

    private void assertRoundTrip(ChunkCodec codec, byte[] chunk) throws IOException {
        try (Directory dir = newDirectory()) {
            final int stored = write(dir, codec, chunk);
            try (IndexInput in = dir.openInput("chunk.bin", IOContext.DEFAULT)) {
                final byte[] read = new byte[chunk.length];
                codec.newDecompressor().read(in, stored, read, chunk.length);
                assertArrayEquals("codec " + codec + " over " + chunk.length + " bytes", chunk, read);
            }
        }
    }

    private static int write(Directory dir, ChunkCodec codec, byte[] chunk) throws IOException {
        try (IndexOutput out = dir.createOutput("chunk.bin", IOContext.DEFAULT)) {
            return codec.newCompressor().write(chunk, chunk.length, out);
        }
    }

    private static byte[] repetitive(int length) {
        final StringBuilder builder = new StringBuilder(length + 32);
        for (int i = 0; builder.length() < length; i++) {
            builder.append("host-").append(i % 16).append(".prod.example.com/api/v1/search");
        }
        return Arrays.copyOf(builder.toString().getBytes(StandardCharsets.UTF_8), length);
    }

    private byte[] incompressible(int length) {
        final byte[] bytes = new byte[length];
        random().nextBytes(bytes);
        return bytes;
    }
}
