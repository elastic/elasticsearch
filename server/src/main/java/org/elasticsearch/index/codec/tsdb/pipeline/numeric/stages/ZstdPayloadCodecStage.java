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
import org.apache.lucene.util.BitUtil;
import org.elasticsearch.index.codec.tsdb.pipeline.DecodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.EncodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.StageId;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.PayloadCodecStage;
import org.elasticsearch.zstd.Zstd;

import java.io.IOException;
import java.util.Arrays;

/**
 * Zstandard terminal payload stage: an alternative to {@link BitPackCodecStage} that writes each value as a
 * full little-endian long and compresses the block's bytes with Zstandard.
 *
 * <h2>Effectiveness</h2>
 * <p>Always applied as the terminal stage. Unlike bit-packing, which only exploits a narrow value range,
 * Zstandard also exploits repetition: repeated values, repeated sequences and long runs of zero bytes (the
 * high bytes of small values). Each block is compressed on its own, so Zstandard sees at most
 * {@code blockSize * 8} bytes of input and pays its frame overhead on every block.
 *
 * <h2>Payload layout</h2>
 * <p>Written directly to the data stream as the payload section of the block
 * (see {@link org.elasticsearch.index.codec.tsdb.pipeline.BlockFormat}):
 * <pre>
 *   +------------------+-------------------------+----------------------------------+
 *   | VInt(valueCount) | VInt(compressedLength)  | Zstandard frame                  |
 *   | 1-5 bytes        | 1-5 bytes               | compressedLength bytes           |
 *   +------------------+-------------------------+----------------------------------+
 * </pre>
 * <p>The frame decompresses to {@code valueCount * 8} bytes. The compression level is an encode-time choice
 * only and is not persisted: any level decodes with the same decoder.
 *
 * <h2>Thread safety</h2>
 * <p>Not thread-safe: scratch buffers are allocated once in the constructor and reused across blocks. Each
 * pipeline must own its own instance.
 */
public final class ZstdPayloadCodecStage implements PayloadCodecStage {

    private final int level;
    private final byte[] raw;
    private final byte[] compressed;

    /**
     * @param blockSize the number of values per block; must be at least one
     * @param level     the Zstandard compression level used when encoding
     */
    public ZstdPayloadCodecStage(int blockSize, int level) {
        if (blockSize < 1) {
            throw new IllegalArgumentException("blockSize must be at least 1, got: " + blockSize);
        }
        this.level = level;
        this.raw = new byte[blockSize * Long.BYTES];
        this.compressed = new byte[Zstd.instance().compressBound(raw.length)];
    }

    @Override
    public byte id() {
        return StageId.ZSTD_PAYLOAD.id;
    }

    @Override
    public void encode(final long[] values, final int valueCount, final DataOutput out, final EncodingContext context) throws IOException {
        assert valueCount <= raw.length / Long.BYTES : "valueCount [" + valueCount + "] exceeds block size";
        for (int i = 0; i < valueCount; i++) {
            BitUtil.VH_LE_LONG.set(raw, i * Long.BYTES, values[i]);
        }
        final int compressedLength = Zstd.instance().compress(compressed, 0, compressed.length, raw, 0, valueCount * Long.BYTES, level);
        out.writeVInt(valueCount);
        out.writeVInt(compressedLength);
        out.writeBytes(compressed, 0, compressedLength);
    }

    @Override
    public int decode(final long[] values, final DataInput in, final DecodingContext context) throws IOException {
        final int valueCount = in.readVInt();
        final int compressedLength = in.readVInt();
        if (valueCount > raw.length / Long.BYTES || compressedLength > compressed.length) {
            throw new CorruptIndexException(
                "zstd payload of [" + valueCount + "] values in [" + compressedLength + "] bytes exceeds the block size",
                in.toString()
            );
        }
        in.readBytes(compressed, 0, compressedLength);
        final int rawLength = Zstd.instance().decompress(raw, 0, raw.length, compressed, 0, compressedLength);
        if (rawLength != valueCount * Long.BYTES) {
            throw new CorruptIndexException(
                "zstd payload decompressed to [" + rawLength + "] bytes, expected [" + valueCount * Long.BYTES + "]",
                in.toString()
            );
        }
        for (int i = 0; i < valueCount; i++) {
            values[i] = (long) BitUtil.VH_LE_LONG.get(raw, i * Long.BYTES);
        }
        Arrays.fill(values, valueCount, context.blockSize(), 0L);
        return context.blockSize();
    }
}
