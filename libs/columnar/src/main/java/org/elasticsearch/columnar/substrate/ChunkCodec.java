/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.substrate;

/**
 * How a chunk of a column's byte stream is stored. A chunk is a byte-bounded unit of compression: it holds
 * whole values, and a value is located by its offset in the uncompressed stream plus the index that maps
 * such an offset to the chunk holding it.
 *
 * <p>The codec itself is stateless and shared. The buffers a codec needs belong to the compressor and
 * decompressor it hands out, one per writer and per reader, because a segment is read by many threads at
 * once and a buffer cannot be shared between them.
 */
public enum ChunkCodec {

    /** Chunk bytes are stored verbatim, which lets a reader take values straight from the mapped input. */
    IDENTITY((byte) 0) {
        @Override
        public ChunkCompressor newCompressor(int compressionLevel) {
            checkCompressionLevel(compressionLevel);
            return IdentityChunkCodec.COMPRESSOR;
        }

        @Override
        public ChunkDecompressor newDecompressor() {
            return IdentityChunkCodec.DECOMPRESSOR;
        }
    },

    /** Chunk bytes are Zstd-compressed through the native binding. */
    ZSTD((byte) 1) {
        @Override
        public ChunkCompressor newCompressor(int compressionLevel) {
            return new ZstdChunkCodec.Compressor(checkCompressionLevel(compressionLevel));
        }

        @Override
        public ChunkDecompressor newDecompressor() {
            return new ZstdChunkCodec.Decompressor();
        }
    };

    public static final int MIN_COMPRESSION_LEVEL = 1;

    /**
     * Compression runs in a critical downcall, which holds off safepoints until the chunk is done. Higher
     * levels are several times slower per chunk, so they are not offered.
     */
    public static final int MAX_COMPRESSION_LEVEL = 9;

    /** The level used for a column unless it is configured otherwise. */
    public static final int DEFAULT_COMPRESSION_LEVEL = 1;

    private final byte id;

    ChunkCodec(byte id) {
        this.id = id;
    }

    /** Frozen identifier persisted in column metadata. Never reuse or repurpose an id. */
    public byte id() {
        return id;
    }

    /** Whether a chunk is stored uncompressed, so its bytes can be read without decoding the chunk. */
    public boolean isIdentity() {
        return this == IDENTITY;
    }

    /**
     * A compressor for one writer; not shared between them. The level only changes how the writer searches for
     * matches, so any level is read back by the same decompressor. {@link #IDENTITY} ignores it.
     */
    public abstract ChunkCompressor newCompressor(int compressionLevel);

    /** Returns {@code level}, or throws when it is outside the supported range. */
    public static int checkCompressionLevel(int level) {
        if (level < MIN_COMPRESSION_LEVEL || level > MAX_COMPRESSION_LEVEL) {
            throw new IllegalArgumentException(
                "compression level must be in [" + MIN_COMPRESSION_LEVEL + ", " + MAX_COMPRESSION_LEVEL + "], got " + level
            );
        }
        return level;
    }

    /** A decompressor for one reader; not shared between them. */
    public abstract ChunkDecompressor newDecompressor();

    public static ChunkCodec forId(byte id) {
        for (ChunkCodec codec : values()) {
            if (codec.id == id) {
                return codec;
            }
        }
        throw new IllegalArgumentException("Unknown chunk codec id: " + id);
    }
}
