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
import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.index.codec.tsdb.pipeline.DecodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.EncodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.StageId;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.PayloadCodecStage;
import org.elasticsearch.zstd.Zstd;

import java.io.IOException;
import java.util.Arrays;

/**
 * Experimental terminal payload stage: byte-aligned values compressed with zstd.
 *
 * <p>Dense bit-packing places a repeated value at a different bit offset each time
 * the bit width does not divide 8, so repeated value sequences do not produce repeated
 * byte sequences and a general purpose compressor cannot match them. This stage instead
 * rounds the bit width up to whole bytes, writes every value little-endian in its own
 * byte slot, and compresses the result with zstd. That trades padding for structure a
 * compressor can exploit (runs, periodic patterns, slowly varying gauges). It is meant
 * to be used with large blocks (for example 2048 values) so zstd has enough input to
 * find matches; on small blocks the frame overhead dominates.
 *
 * <h2>Payload layout</h2>
 * <pre>
 *   +------------------+---------------+------------------+-------------------------------+
 *   | byte bytesPerVal | VInt count    | VInt storedLen   | stored bytes                  |
 *   +------------------+---------------+------------------+-------------------------------+
 * </pre>
 * <ul>
 *   <li>{@code bytesPerVal == 0}: every value is zero; nothing else is written.</li>
 *   <li>{@code storedLen == 0}: zstd did not shrink the input, so the
 *       {@code count * bytesPerVal} raw bytes follow uncompressed.</li>
 *   <li>otherwise {@code storedLen} bytes of a single zstd frame follow, which
 *       decompress to {@code count * bytesPerVal} bytes.</li>
 * </ul>
 *
 * <p>The compression level is an encode-time choice and is not persisted: zstd frames
 * decode the same way regardless of the level that produced them.
 *
 * <p>Instances hold scratch buffers and are not thread-safe, matching
 * {@link BitPackCodecStage}; each pipeline builds its own instance.
 */
public final class ByteAlignedZstdCodecStage implements PayloadCodecStage {

    private static final Zstd ZSTD = Zstd.instance();

    private final int blockSize;
    private final int level;
    private final byte[] raw;
    private byte[] compressed;

    /**
     * @param blockSize the number of values per block
     * @param level     the zstd compression level used when encoding
     */
    public ByteAlignedZstdCodecStage(int blockSize, int level) {
        this.blockSize = blockSize;
        this.level = level;
        this.raw = new byte[blockSize * Long.BYTES];
        this.compressed = new byte[0];
    }

    @Override
    public byte id() {
        return StageId.BYTE_ALIGNED_ZSTD_PAYLOAD.id;
    }

    @Override
    public void encode(final long[] values, final int valueCount, final DataOutput out, final EncodingContext context) throws IOException {
        assert valueCount >= 1 && valueCount <= blockSize : "valueCount must be in [1, " + blockSize + "], got: " + valueCount;
        long or = 0;
        for (int i = 0; i < valueCount; i++) {
            or |= values[i];
        }
        final int bytesPerValue = (Long.SIZE - Long.numberOfLeadingZeros(or) + Byte.SIZE - 1) / Byte.SIZE;
        out.writeByte((byte) bytesPerValue);
        if (bytesPerValue == 0) {
            return;
        }
        out.writeVInt(valueCount);

        final int rawLength = valueCount * bytesPerValue;
        writeLittleEndian(values, valueCount, bytesPerValue, raw);

        final int bound = ZSTD.compressBound(rawLength);
        if (compressed.length < bound) {
            compressed = new byte[ArrayUtil.oversize(bound, Byte.BYTES)];
        }
        final int compressedLength = ZSTD.compress(compressed, 0, bound, raw, 0, rawLength, level);
        if (compressedLength < rawLength) {
            out.writeVInt(compressedLength);
            out.writeBytes(compressed, 0, compressedLength);
        } else {
            out.writeVInt(0);
            out.writeBytes(raw, 0, rawLength);
        }
    }

    @Override
    public int decode(final long[] values, final DataInput in, final DecodingContext context) throws IOException {
        final int bytesPerValue = in.readByte();
        if (bytesPerValue == 0) {
            Arrays.fill(values, 0, blockSize, 0L);
            return blockSize;
        }
        if (bytesPerValue < 0 || bytesPerValue > Long.BYTES) {
            throw new CorruptIndexException("invalid bytes per value [" + bytesPerValue + "]", in.toString());
        }
        final int valueCount = in.readVInt();
        if (valueCount < 1 || valueCount > blockSize) {
            throw new CorruptIndexException("invalid value count [" + valueCount + "] for block size [" + blockSize + "]", in.toString());
        }
        final int rawLength = valueCount * bytesPerValue;
        final int storedLength = in.readVInt();
        if (storedLength == 0) {
            in.readBytes(raw, 0, rawLength);
        } else {
            if (compressed.length < storedLength) {
                compressed = new byte[ArrayUtil.oversize(storedLength, Byte.BYTES)];
            }
            in.readBytes(compressed, 0, storedLength);
            final int decompressedLength = ZSTD.decompress(raw, 0, rawLength, compressed, 0, storedLength);
            if (decompressedLength != rawLength) {
                throw new CorruptIndexException(
                    "expected [" + rawLength + "] decompressed bytes but got [" + decompressedLength + "]",
                    in.toString()
                );
            }
        }
        readLittleEndian(raw, valueCount, bytesPerValue, values);
        Arrays.fill(values, valueCount, blockSize, 0L);
        return blockSize;
    }

    private static void writeLittleEndian(final long[] values, int valueCount, int bytesPerValue, final byte[] dst) {
        if (bytesPerValue == 1) {
            for (int i = 0; i < valueCount; i++) {
                dst[i] = (byte) values[i];
            }
            return;
        }
        int k = 0;
        for (int i = 0; i < valueCount; i++) {
            final long v = values[i];
            for (int b = 0; b < bytesPerValue; b++) {
                dst[k++] = (byte) (v >>> (b * Byte.SIZE));
            }
        }
    }

    private static void readLittleEndian(final byte[] src, int valueCount, int bytesPerValue, final long[] values) {
        if (bytesPerValue == 1) {
            for (int i = 0; i < valueCount; i++) {
                values[i] = src[i] & 0xFFL;
            }
            return;
        }
        int k = 0;
        for (int i = 0; i < valueCount; i++) {
            long v = 0;
            for (int b = 0; b < bytesPerValue; b++) {
                v |= (src[k++] & 0xFFL) << (b * Byte.SIZE);
            }
            values[i] = v;
        }
    }
}
