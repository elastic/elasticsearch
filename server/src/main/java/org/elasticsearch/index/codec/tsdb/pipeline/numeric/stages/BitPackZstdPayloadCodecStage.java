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
import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.store.ByteArrayDataOutput;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;
import org.elasticsearch.index.codec.tsdb.DocValuesForUtil;
import org.elasticsearch.index.codec.tsdb.pipeline.DecodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.EncodingContext;
import org.elasticsearch.index.codec.tsdb.pipeline.StageId;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.PayloadCodecStage;
import org.elasticsearch.zstd.Zstd;

import java.io.IOException;
import java.util.Arrays;

/**
 * Zstandard over bit-packing terminal payload stage: packs the block exactly as {@link BitPackCodecStage} does, then
 * compresses the packed bytes with Zstandard.
 *
 * <h2>Effectiveness</h2>
 * <p>The control for {@link ZstdPayloadCodecStage}: it shows what Zstandard gains when values straddle byte
 * boundaries, so comparing the two isolates the effect of byte alignment. An all-zero block writes no frame.
 *
 * <h2>Payload layout</h2>
 * <pre>
 *   +----------------------+------------------------+--------------------------+
 *   | VInt(packedLength)   | VInt(compressedLength) | Zstandard frame          |
 *   | 1-5 bytes            | 1-5 bytes              | compressedLength bytes   |
 *   +----------------------+------------------------+--------------------------+
 * </pre>
 * <p>When {@code packedLength} is 0 every value is zero and the last two fields are absent. Otherwise the frame
 * decompresses to the {@code packedLength} bytes {@link BitPackCodecStage} would have written.
 *
 * <h2>Thread safety</h2>
 * <p>Not thread-safe: scratch buffers are allocated once in the constructor and reused across blocks.
 */
public final class BitPackZstdPayloadCodecStage implements PayloadCodecStage {

    private final int level;
    private final BitPackCodecStage bitPack;
    private final byte[] packed;
    private final byte[] compressed;

    /**
     * @param blockSize the number of values per block; must be at least one
     * @param level     the Zstandard compression level used when encoding
     */
    public BitPackZstdPayloadCodecStage(int blockSize, int level) {
        if (blockSize < 1) {
            throw new IllegalArgumentException("blockSize must be at least 1, got: " + blockSize);
        }
        this.level = level;
        this.bitPack = new BitPackCodecStage(new DocValuesForUtil(blockSize));
        // NOTE: the bit width VInt takes at most 5 bytes, followed by at most 8 bytes per value.
        this.packed = new byte[5 + blockSize * Long.BYTES];
        this.compressed = new byte[Zstd.instance().compressBound(packed.length)];
    }

    @Override
    public byte id() {
        return StageId.BITPACK_ZSTD_PAYLOAD.id;
    }

    @Override
    public void encode(final long[] values, final int valueCount, final DataOutput out, final EncodingContext context) throws IOException {
        final ByteArrayDataOutput packedOut = new ByteArrayDataOutput(packed);
        bitPack.encode(values, valueCount, packedOut, context);
        final int packedLength = packedOut.getPosition();
        // NOTE: a single zero byte is the bit width VInt of an all-zero block.
        if (packedLength == 1 && packed[0] == 0) {
            out.writeVInt(0);
            return;
        }
        final int compressedLength = Zstd.instance().compress(compressed, 0, compressed.length, packed, 0, packedLength, level);
        out.writeVInt(packedLength);
        out.writeVInt(compressedLength);
        out.writeBytes(compressed, 0, compressedLength);
    }

    @Override
    public int decode(final long[] values, final DataInput in, final DecodingContext context) throws IOException {
        final int packedLength = in.readVInt();
        if (packedLength == 0) {
            Arrays.fill(values, 0, context.blockSize(), 0L);
            return context.blockSize();
        }
        final int compressedLength = in.readVInt();
        if (packedLength > packed.length || compressedLength > compressed.length) {
            throw new CorruptIndexException(
                "bit-packed zstd payload of [" + packedLength + "] bytes in [" + compressedLength + "] bytes exceeds the block size",
                in.toString()
            );
        }
        in.readBytes(compressed, 0, compressedLength);
        final int decompressedLength = Zstd.instance().decompress(packed, 0, packed.length, compressed, 0, compressedLength);
        if (decompressedLength != packedLength) {
            throw new CorruptIndexException(
                "bit-packed zstd payload decompressed to [" + decompressedLength + "] bytes, expected [" + packedLength + "]",
                in.toString()
            );
        }
        return bitPack.decode(values, new ByteArrayDataInput(packed, 0, packedLength), context);
    }
}
