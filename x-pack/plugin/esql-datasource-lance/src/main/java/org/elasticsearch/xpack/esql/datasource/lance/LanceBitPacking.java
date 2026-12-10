/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/** Restores fixed-width values from the FastLanes layout used by Lance 2.1/2.2. */
final class LanceBitPacking {
    private static final int BLOCK_ROWS = 1024;
    private static final int[] ORDER = { 0, 4, 2, 6, 1, 5, 3, 7 };

    private LanceBitPacking() {}

    static int flatBits(LanceProto compression) throws IOException {
        if (compression.variant("compression") != 1 || compression.message(1).has(2)) {
            throw new IOException("Unsupported Lance flat compression");
        }
        return LanceInput.count(compression.message(1).number(1), "flat width");
    }

    static ByteBuffer decode(LanceProto encoding, ByteBuffer data, int bits, int rows) throws IOException {
        if (rows < 0 || rows > 65536) {
            throw new IOException("Invalid or oversized Lance fixed-width block");
        }
        int kind = encoding.variant("compression");
        if (kind == 1) {
            if (flatBits(encoding) != bits || data.limit() != (rows * (long) bits + 7) / 8) {
                throw new IOException("Invalid Lance flat payload width or size");
            }
            return data;
        }
        if ((kind != 4 && kind != 5) || (bits != 16 && bits != 32 && bits != 64)) {
            throw new IOException("Unsupported Lance fixed-width compression [" + kind + "]");
        }
        LanceProto packing = encoding.message(kind);
        if (packing.number(1) != bits || packing.has(2)) {
            throw new IOException("Unsupported Lance bitpacking width or buffer compression");
        }
        int wordBytes = bits / 8;
        int width;
        int start;
        boolean rawTail = false;
        if (kind == 5) {
            if (rows == 0 || rows > BLOCK_ROWS || data.limit() < wordBytes) {
                throw new IOException("Invalid Lance inline bitpacking header or row count");
            }
            width = LanceInput.count(word(data, 0, bits), "inline packed width");
            start = wordBytes;
            if (width > bits || data.limit() != start + 128L * width) {
                throw new IOException("Invalid Lance inline bitpacking width or payload size");
            }
        } else {
            width = flatBits(packing.message(3));
            start = 0;
            long fullBytes = (rows / BLOCK_ROWS) * 128L * width;
            int tail = rows % BLOCK_ROWS;
            long rawSize = fullBytes + tail * wordBytes;
            long paddedSize = fullBytes + (tail == 0 ? 0 : 128L * width);
            if (width > bits || (data.limit() != rawSize && data.limit() != paddedSize)) {
                throw new IOException("Invalid Lance out-of-line bitpacking width or payload size");
            }
            // Stable writers have emitted both tail layouts. Equal sizes mean a raw tail.
            rawTail = data.limit() == rawSize;
        }
        ByteBuffer result = ByteBuffer.allocate(rows * wordBytes).order(ByteOrder.LITTLE_ENDIAN);
        for (int row = 0; row < rows; row++) {
            int block = row / BLOCK_ROWS;
            int within = row % BLOCK_ROWS;
            int offset = start + block * 128 * width;
            long value = rawTail && block == rows / BLOCK_ROWS
                ? word(data, offset + within * wordBytes, bits)
                : unpack(data, offset, bits, width, within);
            switch (bits) {
                case 16 -> result.putShort((short) value);
                case 32 -> result.putInt((int) value);
                case 64 -> result.putLong(value);
                default -> throw new AssertionError(bits);
            }
        }
        return result.flip();
    }

    private static long unpack(ByteBuffer data, int start, int bits, int width, int index) {
        if (width == 0) {
            return 0;
        }
        // FastLanes permutes rows even at full width; it is not a contiguous bit stream.
        // Invert index = ORDER[row / 8] * 16 + (row % 8) * 128 + lane.
        int lanes = BLOCK_ROWS / bits;
        int lane = index & (lanes - 1);
        int row = (ORDER[(index & 127 & ~(lanes - 1)) >>> 4] << 3) | (index >>> 7);
        int bit = row * width;
        int shift = bit % bits;
        int offset = start + ((bit / bits) * lanes + lane) * (bits / 8);
        long value = word(data, offset, bits) >>> shift;
        if (shift + width > bits) {
            value |= word(data, offset + lanes * (bits / 8), bits) << (bits - shift);
        }
        return width == 64 ? value : value & ((1L << width) - 1);
    }

    private static long word(ByteBuffer data, int offset, int bits) {
        return switch (bits) {
            case 16 -> Short.toUnsignedLong(data.getShort(offset));
            case 32 -> Integer.toUnsignedLong(data.getInt(offset));
            case 64 -> data.getLong(offset);
            default -> throw new AssertionError(bits);
        };
    }
}
