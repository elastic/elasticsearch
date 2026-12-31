/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.pipeline.numeric.stages;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;
import org.elasticsearch.index.codec.tsdb.pipeline.DecodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.EncodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.StageId;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.PayloadCodecStage;
import org.elasticsearch.zstd.Zstd;

import java.io.IOException;
import java.util.Arrays;

/**
 * Byte-aligned Zstandard terminal payload stage: an alternative to {@link BitPackCodecStage} that packs each value
 * into a whole number of bytes and compresses the block's bytes with Zstandard.
 *
 * <h2>Effectiveness</h2>
 * <p>Always applied as the terminal stage. Bit-packing at an arbitrary width lets a value straddle byte boundaries,
 * which hides repetition from a byte-oriented compressor. Here every value takes the same whole number of bytes, the
 * smallest that holds the widest value in the block (0 to 8), so repeated values become repeated byte sequences that
 * Zstandard can match. Each block is compressed on its own; an all-zero block writes no frame at all.
 *
 * <h2>Byte planes</h2>
 * <p>By default the values are laid out one after another, so the noisy low bytes and the near-constant high bytes
 * of consecutive values alternate. With {@code bytePlanes} the block is transposed first: the lowest byte of every
 * value, then the second byte of every value, and so on. Repeated values still repeat within each plane, and each
 * plane gets a stream with a single byte distribution, which Zstandard's entropy coder handles better. The two
 * layouts have their own {@link StageId}, since the decoder must know which one it reads.
 *
 * <h2>Payload layout</h2>
 * <p>Written directly to the data stream as the payload section of the block
 * (see {@link org.elasticsearch.index.codec.tsdb.pipeline.BlockFormat}):
 * <pre>
 *   +----------------------+------------------+------------------------+--------------------------+
 *   | byte(bytesPerValue)  | VInt(valueCount) | VInt(compressedLength) | Zstandard frame          |
 *   | 1 byte               | 1-5 bytes        | 1-5 bytes              | compressedLength bytes   |
 *   +----------------------+------------------+------------------------+--------------------------+
 * </pre>
 * <p>When {@code bytesPerValue} is 0 every value is zero and the last two fields are absent. Otherwise the frame
 * decompresses to {@code valueCount * bytesPerValue} bytes, each value stored little-endian in its low
 * {@code bytesPerValue} bytes, or byte {@code b} of value {@code i} at {@code b * valueCount + i} with byte planes.
 * The compression level is an encode-time choice only and is not persisted.
 *
 * <h2>Thread safety</h2>
 * <p>Not thread-safe: scratch buffers are allocated once in the constructor and reused across blocks. Each
 * pipeline must own its own instance.
 */
public final class ZstdPayloadCodecStage implements PayloadCodecStage {

    private final int level;
    private final boolean bytePlanes;
    private final byte[] raw;
    private final byte[] compressed;

    /**
     * @param blockSize the number of values per block; must be at least one
     * @param level     the Zstandard compression level used when encoding
     */
    public ZstdPayloadCodecStage(int blockSize, int level) {
        this(blockSize, level, false);
    }

    /**
     * @param blockSize  the number of values per block; must be at least one
     * @param level      the Zstandard compression level used when encoding
     * @param bytePlanes whether to transpose the block into byte planes before compressing
     */
    public ZstdPayloadCodecStage(int blockSize, int level, boolean bytePlanes) {
        if (blockSize < 1) {
            throw new IllegalArgumentException("blockSize must be at least 1, got: " + blockSize);
        }
        this.level = level;
        this.bytePlanes = bytePlanes;
        this.raw = new byte[blockSize * Long.BYTES];
        this.compressed = new byte[Zstd.instance().compressBound(raw.length)];
    }

    @Override
    public byte id() {
        return bytePlanes ? StageId.BYTE_PLANE_ZSTD_PAYLOAD.id : StageId.ZSTD_PAYLOAD.id;
    }

    @Override
    public void encode(final long[] values, final int valueCount, final DataOutput out, final EncodingContext context) throws IOException {
        assert valueCount <= raw.length / Long.BYTES : "valueCount [" + valueCount + "] exceeds block size";
        long or = 0;
        for (int i = 0; i < valueCount; i++) {
            or |= values[i];
        }
        final int bytesPerValue = (Long.SIZE - Long.numberOfLeadingZeros(or) + Byte.SIZE - 1) / Byte.SIZE;
        out.writeByte((byte) bytesPerValue);
        if (bytesPerValue == 0) {
            return;
        }
        final int rawLength = valueCount * bytesPerValue;
        if (bytePlanes) {
            for (int b = 0; b < bytesPerValue; b++) {
                final int shift = b * Byte.SIZE;
                final int plane = b * valueCount;
                for (int i = 0; i < valueCount; i++) {
                    raw[plane + i] = (byte) (values[i] >>> shift);
                }
            }
        } else {
            int pos = 0;
            for (int i = 0; i < valueCount; i++) {
                long v = values[i];
                for (int b = 0; b < bytesPerValue; b++) {
                    raw[pos++] = (byte) v;
                    v >>>= Byte.SIZE;
                }
            }
        }
        final int compressedLength = Zstd.instance().compress(compressed, 0, compressed.length, raw, 0, rawLength, level);
        out.writeVInt(valueCount);
        out.writeVInt(compressedLength);
        out.writeBytes(compressed, 0, compressedLength);
    }

    @Override
    public int decode(final long[] values, final DataInput in, final DecodingContext context) throws IOException {
        final int bytesPerValue = in.readByte() & 0xFF;
        if (bytesPerValue == 0) {
            Arrays.fill(values, 0, context.blockSize(), 0L);
            return context.blockSize();
        }
        final int valueCount = in.readVInt();
        final int compressedLength = in.readVInt();
        if (bytesPerValue > Long.BYTES || valueCount > raw.length / Long.BYTES || compressedLength > compressed.length) {
            throw new CorruptIndexException(
                "zstd payload of ["
                    + valueCount
                    + "] values at ["
                    + bytesPerValue
                    + "] bytes each in ["
                    + compressedLength
                    + "] bytes exceeds the block size",
                in.toString()
            );
        }
        in.readBytes(compressed, 0, compressedLength);
        final int rawLength = Zstd.instance().decompress(raw, 0, raw.length, compressed, 0, compressedLength);
        if (rawLength != valueCount * bytesPerValue) {
            throw new CorruptIndexException(
                "zstd payload decompressed to [" + rawLength + "] bytes, expected [" + valueCount * bytesPerValue + "]",
                in.toString()
            );
        }
        if (bytePlanes) {
            Arrays.fill(values, 0, valueCount, 0L);
            for (int b = 0; b < bytesPerValue; b++) {
                final int shift = b * Byte.SIZE;
                final int plane = b * valueCount;
                for (int i = 0; i < valueCount; i++) {
                    values[i] |= (raw[plane + i] & 0xFFL) << shift;
                }
            }
        } else {
            int pos = 0;
            for (int i = 0; i < valueCount; i++) {
                long v = 0;
                for (int b = 0; b < bytesPerValue; b++) {
                    v |= (raw[pos++] & 0xFFL) << (b * Byte.SIZE);
                }
                values[i] = v;
            }
        }
        Arrays.fill(values, valueCount, context.blockSize(), 0L);
        return context.blockSize();
    }
}
