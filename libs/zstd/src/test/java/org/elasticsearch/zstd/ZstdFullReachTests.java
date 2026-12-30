/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.zstd;

import org.elasticsearch.test.ESTestCase;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.util.Arrays;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

public class ZstdFullReachTests extends ESTestCase {

    private static final Zstd ZSTD = Zstd.instance();

    /** A random block repeated {@code copies} times, so repeats are {@code blockSize} bytes apart. */
    private static byte[] repeatedBlocks(int blockSize, int copies) {
        final byte[] block = randomByteArrayOfLength(blockSize);
        final byte[] data = new byte[blockSize * copies];
        for (int i = 0; i < copies; i++) {
            System.arraycopy(block, 0, data, i * blockSize, blockSize);
        }
        return data;
    }

    private static byte[] compressWithFullReach(byte[] data) {
        final byte[] compressed = new byte[ZSTD.compressBound(data.length)];
        final int length = ZSTD.compressWithFullReach(compressed, 0, compressed.length, data, 0, data.length);
        return Arrays.copyOf(compressed, length);
    }

    private static byte[] compressLevel1(byte[] data) {
        final byte[] compressed = new byte[ZSTD.compressBound(data.length)];
        final int length = ZSTD.compress(compressed, 0, compressed.length, data, 0, data.length, 1);
        return Arrays.copyOf(compressed, length);
    }

    private static byte[] decompress(byte[] compressed, int length) {
        final byte[] restored = new byte[length];
        assertThat(ZSTD.decompress(restored, 0, length, compressed, 0, compressed.length), equalTo(length));
        return restored;
    }

    /** Inputs level 1 already spans compress to the same bytes as level 1. */
    public void testSmallInputsMatchLevel1() {
        final byte[] data = switch (between(0, 2)) {
            case 0 -> new byte[0];
            case 1 -> randomByteArrayOfLength(between(1, 1 << 19));
            case 2 -> repeatedBlocks(between(1, 1 << 16), between(1, 8));
            default -> throw new AssertionError("unexpected draw");
        };
        assertArrayEquals(compressLevel1(data), compressWithFullReach(data));
    }

    /** Repeats 1MB apart are out of level 1's reach and within full reach. */
    public void testReachesRepeatsLevel1Misses() {
        final byte[] data = repeatedBlocks(1 << 20, 4);
        final byte[] level1 = compressLevel1(data);
        assertThat(level1.length, greaterThan(3 * (1 << 20)));
        final byte[] compressed = compressWithFullReach(data);
        assertThat(compressed.length, lessThan(level1.length / 2));
        assertArrayEquals(data, decompress(compressed, data.length));
    }

    /** A frame of any input size reads back through every decompression entry point. */
    public void testReadsBackEverywhere() {
        final int blockSize = randomFrom(between(1, 1 << 16), between(1 << 19, 1 << 21), between(3 << 20, 5 << 20));
        final byte[] data = repeatedBlocks(blockSize, between(1, 3));
        final byte[] compressed = compressWithFullReach(data);

        assertArrayEquals(data, decompress(compressed, data.length));

        final byte[] fromHeapSegments = new byte[data.length];
        ZSTD.decompress(MemorySegment.ofArray(fromHeapSegments), MemorySegment.ofArray(compressed));
        assertArrayEquals(data, fromHeapSegments);

        try (Arena arena = Arena.ofConfined()) {
            final MemorySegment src = arena.allocate(compressed.length);
            MemorySegment.copy(compressed, 0, src, JAVA_BYTE, 0, compressed.length);
            final MemorySegment dst = arena.allocate(data.length);
            assertThat(ZSTD.decompress(dst, src), equalTo(data.length));
            assertArrayEquals(data, dst.toArray(JAVA_BYTE));
        }

        final ByteBuffer src = ByteBuffer.allocateDirect(compressed.length + 7);
        src.put(7, compressed);
        final ByteBuffer dst = ByteBuffer.allocateDirect(data.length);
        assertThat(ZSTD.decompress(dst, 0, data.length, src, 7, compressed.length), equalTo(data.length));
        final byte[] fromBuffers = new byte[data.length];
        dst.get(0, fromBuffers);
        assertArrayEquals(data, fromBuffers);

        // The streaming decoder refuses windows above 8MB, so this also checks the window stays within that.
        final byte[] streamed = new byte[data.length];
        try (Zstd.DStream stream = ZSTD.newDStream()) {
            final int chunk = ZSTD.dStreamInSize();
            int srcPos = 0;
            int dstPos = 0;
            long hint = 1;
            while (hint != 0) {
                final int end = Math.min(compressed.length, srcPos + chunk);
                hint = stream.decompress(streamed, dstPos, streamed.length, compressed, srcPos, end);
                srcPos = stream.lastSrcPos();
                dstPos = stream.lastDstPos();
            }
            assertThat(dstPos, equalTo(data.length));
        }
        assertArrayEquals(data, streamed);
    }

    public void testSlicesOfLargerArrays() {
        final byte[] data = repeatedBlocks(between(1 << 19, 1 << 20), 2);
        final int srcOffset = between(0, 16);
        final byte[] src = new byte[srcOffset + data.length + between(0, 16)];
        System.arraycopy(data, 0, src, srcOffset, data.length);
        final int dstOffset = between(0, 16);
        final byte[] dst = new byte[dstOffset + ZSTD.compressBound(data.length)];
        final int length = ZSTD.compressWithFullReach(dst, dstOffset, dst.length - dstOffset, src, srcOffset, data.length);
        assertArrayEquals(data, decompress(Arrays.copyOfRange(dst, dstOffset, dstOffset + length), data.length));
    }

    public void testRejectsBadArguments() {
        final byte[] src = randomByteArrayOfLength(between(1 << 19, 1 << 20) + 1);
        expectThrows(IllegalArgumentException.class, () -> ZSTD.compressWithFullReach(new byte[2], 0, 2, src, 0, src.length));
        expectThrows(IllegalArgumentException.class, () -> ZSTD.compressWithFullReach(new byte[16], 0, 17, src, 0, src.length));
        expectThrows(IllegalArgumentException.class, () -> ZSTD.compressWithFullReach(new byte[16], 0, 16, src, -1, src.length));
        expectThrows(NullPointerException.class, () -> ZSTD.compressWithFullReach(null, 0, 0, src, 0, src.length));
        expectThrows(NullPointerException.class, () -> ZSTD.compressWithFullReach(new byte[16], 0, 16, null, 0, 1 << 20));
    }
}
