/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.substrate;

import org.apache.lucene.store.DataOutput;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.zstd.Zstd;

import java.io.IOException;

/**
 * Chunks of equal-width values, stored as the differences between neighbours and then Zstd-compressed. Values that
 * arrive in runs (counters, time-ordered ids) leave small differences, which compress far better than the values.
 *
 * <p>A chunk is {@code [width][vint deltaLength][zstd(deltas)]}, or {@code [0][zstd(bytes)]} where the differences
 * do not pay. The deltas are the first value, then the zigzag varint of each value minus the one before, both read
 * as big-endian unsigned integers of {@code width} bytes.
 */
final class DeltaZstdChunkCodec {

    static final int MAX_WIDTH = 16;
    private static final int LEVEL = 1;
    private static final int MAX_VARINT_BYTES = 19;
    private static final Zstd ZSTD = Zstd.instance();

    private DeltaZstdChunkCodec() {}

    static final class Compressor implements ChunkCompressor {

        private final int width;
        private byte[] deltas = new byte[0];
        private byte[] deltaOut = new byte[0];
        private byte[] rawOut = new byte[0];

        Compressor(int width) {
            this.width = width;
        }

        @Override
        public int write(byte[] src, int length, DataOutput out) throws IOException {
            int deltaLength = -1;
            if (width > 0 && width <= MAX_WIDTH && length % width == 0 && length / width >= 2) {
                deltaLength = encodeDeltas(src, length);
            }
            int deltaStored = -1;
            if (deltaLength >= 0 && deltaLength < length) {
                deltaOut = ArrayUtil.growNoCopy(deltaOut, ZSTD.compressBound(deltaLength));
                deltaStored = ZSTD.compress(deltaOut, 0, deltaOut.length, deltas, 0, deltaLength, LEVEL);
            }
            // The deltas win clearly when they are less than half the values; otherwise measure both.
            int rawStored = -1;
            if (deltaStored < 0 || deltaLength * 2 > length) {
                rawOut = ArrayUtil.growNoCopy(rawOut, ZSTD.compressBound(length));
                rawStored = ZSTD.compress(rawOut, 0, rawOut.length, src, 0, length, LEVEL);
            }
            if (deltaStored >= 0 && (rawStored < 0 || deltaStored + 6 < rawStored)) {
                out.writeByte((byte) width);
                out.writeVInt(deltaLength);
                out.writeBytes(deltaOut, 0, deltaStored);
                return 1 + vintBytes(deltaLength) + deltaStored;
            }
            out.writeByte((byte) 0);
            out.writeBytes(rawOut, 0, rawStored);
            return 1 + rawStored;
        }

        private static int vintBytes(int value) {
            return (38 - Integer.numberOfLeadingZeros(value | 1)) / 7;
        }

        private int encodeDeltas(byte[] src, int length) {
            final int values = length / width;
            deltas = ArrayUtil.growNoCopy(deltas, width + (values - 1) * MAX_VARINT_BYTES);
            System.arraycopy(src, 0, deltas, 0, width);
            int pos = width;
            long previousHi = readHi(src, 0);
            long previousLo = readLo(src, 0);
            final int hiBits = width > 8 ? 8 * (width - 8) : 0;
            final int loBits = Math.min(width, 8) * 8;
            for (int offset = width; offset < length; offset += width) {
                final long hi = readHi(src, offset);
                final long lo = readLo(src, offset);
                long deltaLo = lo - previousLo;
                long deltaHi = hi - previousHi - (Long.compareUnsigned(lo, previousLo) < 0 ? 1 : 0);
                // Sign-extend from the width of a value so a wrapped difference stays small.
                if (hiBits > 0) {
                    deltaHi = (deltaHi << (64 - hiBits)) >> (64 - hiBits);
                } else {
                    deltaLo = (deltaLo << (64 - loBits)) >> (64 - loBits);
                    deltaHi = deltaLo >> 63;
                }
                final long sign = deltaHi >> 63;
                long zigHi = ((deltaHi << 1) | (deltaLo >>> 63)) ^ sign;
                long zigLo = (deltaLo << 1) ^ sign;
                while (zigHi != 0 || (zigLo >>> 7) != 0) {
                    deltas[pos++] = (byte) ((zigLo & 0x7f) | 0x80);
                    zigLo = (zigLo >>> 7) | (zigHi << 57);
                    zigHi >>>= 7;
                }
                deltas[pos++] = (byte) zigLo;
                previousHi = hi;
                previousLo = lo;
            }
            return pos;
        }

        private long readHi(byte[] src, int offset) {
            long value = 0;
            for (int i = 0; i < width - 8; i++) {
                value = (value << 8) | (src[offset + i] & 0xffL);
            }
            return value;
        }

        private long readLo(byte[] src, int offset) {
            long value = 0;
            for (int i = Math.max(0, width - 8); i < width; i++) {
                value = (value << 8) | (src[offset + i] & 0xffL);
            }
            return value;
        }
    }

    static final class Decompressor implements ChunkDecompressor {

        private byte[] scratch = new byte[0];
        private byte[] deltas = new byte[0];

        @Override
        public void read(IndexInput in, int storedLength, byte[] dst, int uncompressedLength) throws IOException {
            final long start = in.getFilePointer();
            final int width = in.readByte();
            if (width == 0) {
                final int stored = storedLength - 1;
                scratch = ArrayUtil.growNoCopy(scratch, stored);
                in.readBytes(scratch, 0, stored);
                check(ZSTD.decompress(dst, 0, uncompressedLength, scratch, 0, stored), uncompressedLength);
                return;
            }
            if (width < 0 || width > MAX_WIDTH || uncompressedLength % width != 0 || uncompressedLength < 2 * width) {
                throw new IOException("chunk of " + uncompressedLength + " bytes cannot hold values of " + width + " bytes");
            }
            final int deltaLength = in.readVInt();
            final int stored = storedLength - Math.toIntExact(in.getFilePointer() - start);
            if (deltaLength < 0 || stored < 0) {
                throw new IOException("corrupt delta chunk header");
            }
            scratch = ArrayUtil.growNoCopy(scratch, stored);
            deltas = ArrayUtil.growNoCopy(deltas, deltaLength);
            in.readBytes(scratch, 0, stored);
            check(ZSTD.decompress(deltas, 0, deltaLength, scratch, 0, stored), deltaLength);
            decodeDeltas(width, dst, uncompressedLength, deltaLength);
        }

        private void decodeDeltas(int width, byte[] dst, int length, int deltaLength) throws IOException {
            System.arraycopy(deltas, 0, dst, 0, width);
            int pos = width;
            long hi = 0;
            long lo = 0;
            for (int i = 0; i < width; i++) {
                if (i < width - 8) {
                    hi = (hi << 8) | (dst[i] & 0xffL);
                } else {
                    lo = (lo << 8) | (dst[i] & 0xffL);
                }
            }
            for (int offset = width; offset < length; offset += width) {
                long zigLo = 0;
                long zigHi = 0;
                for (int shift = 0;; shift += 7) {
                    if (pos >= deltaLength || shift > 126) {
                        throw new IOException("corrupt delta chunk");
                    }
                    final long b = deltas[pos++];
                    if (shift < 64) {
                        zigLo |= (b & 0x7f) << shift;
                        if (shift > 57) {
                            zigHi |= (b & 0x7f) >>> (64 - shift);
                        }
                    } else {
                        zigHi |= (b & 0x7f) << (shift - 64);
                    }
                    if (b >= 0) {
                        break;
                    }
                }
                final long sign = -(zigLo & 1);
                final long deltaLo = ((zigLo >>> 1) | (zigHi << 63)) ^ sign;
                final long deltaHi = (zigHi >>> 1) ^ sign;
                final long newLo = lo + deltaLo;
                hi = hi + deltaHi + (Long.compareUnsigned(newLo, lo) < 0 ? 1 : 0);
                lo = newLo;
                for (int i = 0; i < width; i++) {
                    final int bit = 8 * (width - 1 - i);
                    dst[offset + i] = (byte) (bit >= 64 ? hi >>> (bit - 64) : lo >>> bit);
                }
            }
            if (pos != deltaLength) {
                throw new IOException("delta chunk has " + (deltaLength - pos) + " bytes left over");
            }
        }

        private static void check(int decompressed, int expected) throws IOException {
            if (decompressed != expected) {
                throw new IOException("chunk decompressed to " + decompressed + " bytes, expected " + expected);
            }
        }
    }
}
