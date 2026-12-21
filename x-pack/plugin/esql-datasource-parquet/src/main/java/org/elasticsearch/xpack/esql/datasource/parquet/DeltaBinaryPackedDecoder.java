/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.values.bitpacking.BytePacker;
import org.apache.parquet.column.values.bitpacking.BytePackerForLong;
import org.apache.parquet.column.values.bitpacking.Packer;
import org.apache.parquet.io.ParquetDecodingException;
import org.elasticsearch.compute.data.UninitializedArrays;

import java.nio.ByteBuffer;

/**
 * Streaming bulk decoder for Parquet {@code DELTA_BINARY_PACKED}-encoded {@code INT32} and
 * {@code INT64} pages. Avoids per-value virtual dispatch and whole-page or whole-block allocations
 * by decoding in bounded 32- or 8-value chunks with cached little-endian packers and reading each
 * miniblock's bit-width byte directly from the block header slice.
 */
final class DeltaBinaryPackedDecoder {

    private static final int CHUNK_SIZE = 32;

    private static final BytePacker[] INT_PACKERS = createIntPackers();
    private static final BytePackerForLong[] LONG_PACKERS = createLongPackers();

    private static BytePacker[] createIntPackers() {
        BytePacker[] packers = new BytePacker[33];
        for (int w = 0; w <= 32; w++) {
            packers[w] = Packer.LITTLE_ENDIAN.newBytePacker(w);
        }
        return packers;
    }

    private static BytePackerForLong[] createLongPackers() {
        BytePackerForLong[] packers = new BytePackerForLong[65];
        for (int w = 0; w <= 64; w++) {
            packers[w] = Packer.LITTLE_ENDIAN.newBytePackerForLong(w);
        }
        return packers;
    }

    // Input state: either a zero-copy view into a heap ByteBuffer's backing array or a
    // direct/read-only ByteBuffer read into scratchBytes one chunk at a time.
    private byte[] heapBytes;
    private int heapPos;
    private int heapLimit;
    private ByteBuffer directBuf;
    private byte[] scratchBytes;

    // Header & cursor state.
    private boolean isInt64;
    private int miniBlockCount;
    private int miniBlockSize;
    private int totalValueCount;
    private int valuesRead;
    private int valuesProduced;

    // Current block header state (bit-widths remain in the input buffer; no per-block array).
    private int bitWidthsPos;
    private int miniBlockIndex;
    private int miniBlockBitWidth;
    private int miniBlockValuesLeft;
    private long currentMinDelta;

    // Current scalar state (firstValue before emission, running sum afterwards).
    private int lastInt;
    private long lastLong;

    // Fixed O(1) reusable decode buffers (at most CHUNK_SIZE values).
    private int[] intBuf;
    private long[] longBuf;
    private int bufPos;
    private int bufLen;

    /**
     * Initializes the decoder for a {@code DELTA_BINARY_PACKED} page payload.
     *
     * @param valueBytes page payload bytes; its position is not modified
     * @param isInt64 {@code true} for {@code INT64} pages, {@code false} for {@code INT32} pages
     * @return {@code true} when the page header is valid and the decoder is initialized
     */
    boolean init(ByteBuffer valueBytes, boolean isInt64) {
        return init(valueBytes, isInt64, Integer.MAX_VALUE);
    }

    /**
     * Initializes the decoder for a {@code DELTA_BINARY_PACKED} page payload whose physical page
     * contains at most {@code maxValueCount} values. Streams any valid block/miniblock geometry in
     * O(1) memory without allocating whole-block or bit-width arrays.
     *
     * @param valueBytes page payload bytes; its position is not modified
     * @param isInt64 {@code true} for {@code INT64} pages, {@code false} for {@code INT32} pages
     * @param maxValueCount upper bound on {@code totalValueCount} from page metadata
     * @return {@code true} when the page header is valid and the decoder is initialized
     */
    boolean init(ByteBuffer valueBytes, boolean isInt64, int maxValueCount) {
        resetState();
        try {
            return initInternal(valueBytes, isInt64, maxValueCount);
        } catch (RuntimeException e) {
            resetState();
            throw e;
        }
    }

    private boolean initInternal(ByteBuffer valueBytes, boolean isInt64, int maxValueCount) {
        this.isInt64 = isInt64;

        ByteBuffer buf = valueBytes.duplicate();
        if (buf.hasArray()) {
            heapBytes = buf.array();
            heapPos = buf.arrayOffset() + buf.position();
            heapLimit = buf.arrayOffset() + buf.limit();
            directBuf = null;
        } else {
            heapBytes = null;
            heapPos = 0;
            heapLimit = 0;
            directBuf = buf;
        }

        if (remainingBytes() == 0) {
            throw new ParquetDecodingException("Truncated DELTA_BINARY_PACKED header");
        }

        int blockSize = readUnsignedVarInt();
        int miniBlocks = readUnsignedVarInt();

        // Validate header dimensions up front: parquet-java does not enforce the 128-value block
        // rule. The Parquet spec requires valuesPerMiniBlock to be a multiple of 32; multiples of 8
        // are accepted here for compatibility with parquet-java (DeltaBinaryPackingConfig).
        if (blockSize <= 0 || (blockSize & 127) != 0) {
            throw new ParquetDecodingException("Invalid DELTA_BINARY_PACKED blockSize: " + blockSize);
        }
        if (miniBlocks <= 0 || blockSize % miniBlocks != 0) {
            throw new ParquetDecodingException(
                "Invalid DELTA_BINARY_PACKED miniBlockCount: " + miniBlocks + " for blockSize: " + blockSize
            );
        }
        int computedMiniBlockSize = blockSize / miniBlocks;
        if ((computedMiniBlockSize & 7) != 0) {
            throw new ParquetDecodingException("Invalid DELTA_BINARY_PACKED miniBlockSize: " + computedMiniBlockSize);
        }

        int total = readUnsignedVarInt();
        if (total < 0) {
            throw new ParquetDecodingException("DELTA_BINARY_PACKED totalValueCount exceeds Integer.MAX_VALUE");
        }
        if (total > maxValueCount) {
            throw new ParquetDecodingException(
                "DELTA_BINARY_PACKED totalValueCount " + total + " exceeds page value count " + maxValueCount
            );
        }

        this.miniBlockCount = miniBlocks;
        this.miniBlockSize = computedMiniBlockSize;
        this.totalValueCount = total;
        this.miniBlockIndex = miniBlocks;
        this.miniBlockValuesLeft = 0;

        if (total == 0) {
            if (remainingBytes() > 0) {
                readZigZagVarLong();
            }
            return true;
        }

        long firstValue = readZigZagVarLong();
        if (isInt64) {
            lastLong = firstValue;
        } else {
            lastInt = (int) firstValue;
        }

        if (total > 1) {
            if (remainingBytes() < miniBlocks) {
                throw new ParquetDecodingException(
                    "Truncated DELTA_BINARY_PACKED miniblock bit-widths: need " + miniBlocks + " bytes, remaining " + remainingBytes()
                );
            }
            if (isInt64) {
                if (longBuf == null) {
                    longBuf = UninitializedArrays.newLongArray(CHUNK_SIZE);
                }
            } else {
                if (intBuf == null) {
                    intBuf = UninitializedArrays.newIntArray(CHUNK_SIZE);
                }
            }
        }
        return true;
    }

    /** Detaches references to the current page input while retaining reusable scratch buffers. */
    void clearInput() {
        resetState();
    }

    private void resetState() {
        heapBytes = null;
        heapPos = 0;
        heapLimit = 0;
        directBuf = null;
        miniBlockCount = 0;
        miniBlockSize = 0;
        totalValueCount = 0;
        valuesRead = 0;
        valuesProduced = 0;
        bitWidthsPos = 0;
        miniBlockIndex = 0;
        miniBlockBitWidth = 0;
        miniBlockValuesLeft = 0;
        currentMinDelta = 0;
        lastInt = 0;
        lastLong = 0;
        bufPos = 0;
        bufLen = 0;
    }

    /** Decodes {@code count} {@code INT32} values into {@code dest[offset .. offset + count)}. */
    void readInts(int[] dest, int offset, int count) {
        if (isInt64) {
            throw new IllegalStateException("Decoder initialized for INT64, cannot read INT32");
        }
        checkRange(count);
        if (count == 0) {
            return;
        }

        int pos = offset;
        int remaining = count;

        if (valuesRead == 0) {
            dest[pos++] = lastInt;
            valuesRead = 1;
            valuesProduced = 1;
            remaining--;
        }

        while (remaining > 0) {
            if (bufPos < bufLen) {
                int take = Math.min(remaining, bufLen - bufPos);
                System.arraycopy(intBuf, bufPos, dest, pos, take);
                bufPos += take;
                pos += take;
                valuesRead += take;
                remaining -= take;
            } else {
                beginMiniBlockIfNeeded();
                int chunkSize = miniBlockValuesLeft >= CHUNK_SIZE ? CHUNK_SIZE : 8;
                if (remaining >= chunkSize && totalValueCount - valuesProduced >= chunkSize) {
                    decodeIntChunk(dest, pos, chunkSize, chunkSize);
                    pos += chunkSize;
                    valuesRead += chunkSize;
                    remaining -= chunkSize;
                } else {
                    loadNextIntChunk(chunkSize);
                }
            }
        }
    }

    /** Decodes {@code count} {@code INT64} values into {@code dest[offset .. offset + count)}. */
    void readLongs(long[] dest, int offset, int count) {
        if (isInt64 == false) {
            throw new IllegalStateException("Decoder initialized for INT32, cannot read INT64");
        }
        checkRange(count);
        if (count == 0) {
            return;
        }

        int pos = offset;
        int remaining = count;

        if (valuesRead == 0) {
            dest[pos++] = lastLong;
            valuesRead = 1;
            valuesProduced = 1;
            remaining--;
        }

        while (remaining > 0) {
            if (bufPos < bufLen) {
                int take = Math.min(remaining, bufLen - bufPos);
                System.arraycopy(longBuf, bufPos, dest, pos, take);
                bufPos += take;
                pos += take;
                valuesRead += take;
                remaining -= take;
            } else {
                beginMiniBlockIfNeeded();
                int chunkSize = miniBlockValuesLeft >= CHUNK_SIZE ? CHUNK_SIZE : 8;
                if (remaining >= chunkSize && totalValueCount - valuesProduced >= chunkSize) {
                    decodeLongChunk(dest, pos, chunkSize, chunkSize);
                    pos += chunkSize;
                    valuesRead += chunkSize;
                    remaining -= chunkSize;
                } else {
                    loadNextLongChunk(chunkSize);
                }
            }
        }
    }

    /**
     * Skips {@code count} values while maintaining the running delta sum so subsequent reads
     * remain exact.
     */
    void skip(int count) {
        checkRange(count);
        if (count == 0) {
            return;
        }

        int remaining = count;
        if (valuesRead == 0) {
            valuesRead = 1;
            valuesProduced = 1;
            remaining--;
        }

        while (remaining > 0) {
            if (bufPos < bufLen) {
                int take = Math.min(remaining, bufLen - bufPos);
                bufPos += take;
                valuesRead += take;
                remaining -= take;
            } else {
                beginMiniBlockIfNeeded();
                int chunkSize = miniBlockValuesLeft >= CHUNK_SIZE ? CHUNK_SIZE : 8;
                if (isInt64) {
                    loadNextLongChunk(chunkSize);
                } else {
                    loadNextIntChunk(chunkSize);
                }
            }
        }
    }

    private void checkRange(int count) {
        if (count < 0 || (long) valuesRead + count > totalValueCount) {
            throw new ParquetDecodingException(
                "Attempted to read past end of DELTA_BINARY_PACKED page: valuesRead="
                    + valuesRead
                    + ", count="
                    + count
                    + ", totalValueCount="
                    + totalValueCount
            );
        }
    }

    private void loadNextIntChunk(int chunkSize) {
        int valid = Math.min(chunkSize, totalValueCount - valuesProduced);
        decodeIntChunk(intBuf, 0, chunkSize, valid);
        bufPos = 0;
        bufLen = valid;
    }

    private void loadNextLongChunk(int chunkSize) {
        int valid = Math.min(chunkSize, totalValueCount - valuesProduced);
        decodeLongChunk(longBuf, 0, chunkSize, valid);
        bufPos = 0;
        bufLen = valid;
    }

    private void loadBlockHeaderIfNeeded() {
        if (miniBlockIndex < miniBlockCount) {
            return;
        }
        currentMinDelta = readZigZagVarLong();
        if (remainingBytes() < miniBlockCount) {
            throw new ParquetDecodingException("Truncated DELTA_BINARY_PACKED miniblock bit-widths");
        }
        if (heapBytes != null) {
            bitWidthsPos = heapPos;
            heapPos += miniBlockCount;
        } else {
            bitWidthsPos = directBuf.position();
            directBuf.position(bitWidthsPos + miniBlockCount);
        }
        miniBlockIndex = 0;
    }

    private void beginMiniBlockIfNeeded() {
        if (miniBlockValuesLeft > 0) {
            return;
        }
        loadBlockHeaderIfNeeded();
        int idx = bitWidthsPos + miniBlockIndex++;
        int bitWidth = (heapBytes != null ? heapBytes[idx] : directBuf.get(idx)) & 0xFF;
        int maxBitWidth = isInt64 ? 64 : 32;
        if (bitWidth > maxBitWidth) {
            throw new ParquetDecodingException("Invalid DELTA_BINARY_PACKED " + (isInt64 ? "INT64" : "INT32") + " bit width: " + bitWidth);
        }
        miniBlockBitWidth = bitWidth;
        miniBlockValuesLeft = miniBlockSize;
    }

    private void decodeIntChunk(int[] dst, int dstOffset, int chunkSize, int valid) {
        int bitWidth = miniBlockBitWidth;
        int minDelta = (int) currentMinDelta;
        int prev = lastInt;

        if (bitWidth == 0) {
            for (int i = 0; i < valid; i++) {
                prev += minDelta;
                dst[dstOffset + i] = prev;
            }
            lastInt = prev;
            miniBlockValuesLeft -= chunkSize;
            valuesProduced += valid;
            return;
        }

        int byteLen = (chunkSize * bitWidth) >>> 3;
        byte[] src;
        int srcOffset;
        if (heapBytes != null) {
            if (heapLimit - heapPos < byteLen) {
                throw new ParquetDecodingException("Truncated DELTA_BINARY_PACKED INT32 miniblock");
            }
            src = heapBytes;
            srcOffset = heapPos;
            heapPos += byteLen;
        } else {
            if (directBuf.remaining() < byteLen) {
                throw new ParquetDecodingException("Truncated DELTA_BINARY_PACKED INT32 miniblock");
            }
            src = ensureScratchBytes(byteLen);
            directBuf.get(src, 0, byteLen);
            srcOffset = 0;
        }

        BytePacker packer = INT_PACKERS[bitWidth];
        if (chunkSize == CHUNK_SIZE) {
            packer.unpack32Values(src, srcOffset, dst, dstOffset);
        } else {
            packer.unpack8Values(src, srcOffset, dst, dstOffset);
        }

        for (int i = 0; i < valid; i++) {
            prev = prev + minDelta + dst[dstOffset + i];
            dst[dstOffset + i] = prev;
        }
        lastInt = prev;
        miniBlockValuesLeft -= chunkSize;
        valuesProduced += valid;
    }

    private void decodeLongChunk(long[] dst, int dstOffset, int chunkSize, int valid) {
        int bitWidth = miniBlockBitWidth;
        long minDelta = currentMinDelta;
        long prev = lastLong;

        if (bitWidth == 0) {
            for (int i = 0; i < valid; i++) {
                prev += minDelta;
                dst[dstOffset + i] = prev;
            }
            lastLong = prev;
            miniBlockValuesLeft -= chunkSize;
            valuesProduced += valid;
            return;
        }

        int byteLen = (chunkSize * bitWidth) >>> 3;
        byte[] src;
        int srcOffset;
        if (heapBytes != null) {
            if (heapLimit - heapPos < byteLen) {
                throw new ParquetDecodingException("Truncated DELTA_BINARY_PACKED INT64 miniblock");
            }
            src = heapBytes;
            srcOffset = heapPos;
            heapPos += byteLen;
        } else {
            if (directBuf.remaining() < byteLen) {
                throw new ParquetDecodingException("Truncated DELTA_BINARY_PACKED INT64 miniblock");
            }
            src = ensureScratchBytes(byteLen);
            directBuf.get(src, 0, byteLen);
            srcOffset = 0;
        }

        BytePackerForLong packer = LONG_PACKERS[bitWidth];
        if (chunkSize == CHUNK_SIZE) {
            packer.unpack32Values(src, srcOffset, dst, dstOffset);
        } else {
            packer.unpack8Values(src, srcOffset, dst, dstOffset);
        }

        for (int i = 0; i < valid; i++) {
            prev = prev + minDelta + dst[dstOffset + i];
            dst[dstOffset + i] = prev;
        }
        lastLong = prev;
        miniBlockValuesLeft -= chunkSize;
        valuesProduced += valid;
    }

    private byte[] ensureScratchBytes(int minSize) {
        if (scratchBytes == null || scratchBytes.length < minSize) {
            scratchBytes = UninitializedArrays.newByteArray(minSize);
        }
        return scratchBytes;
    }

    private int remainingBytes() {
        return heapBytes != null ? heapLimit - heapPos : directBuf.remaining();
    }

    private int readByte() {
        if (heapBytes != null) {
            if (heapPos >= heapLimit) {
                throw new ParquetDecodingException("Truncated varint in DELTA_BINARY_PACKED stream");
            }
            return heapBytes[heapPos++] & 0xFF;
        }
        if (directBuf.hasRemaining() == false) {
            throw new ParquetDecodingException("Truncated varint in DELTA_BINARY_PACKED stream");
        }
        return directBuf.get() & 0xFF;
    }

    private int readUnsignedVarInt() {
        int shift = 0;
        int result = 0;
        while (true) {
            int b = readByte();
            int payload = b & 0x7F;
            if (shift == 28 && (payload > 0x0F || (b & 0x80) != 0)) {
                throw new ParquetDecodingException("Varint overflow in DELTA_BINARY_PACKED stream");
            }
            result |= payload << shift;
            if ((b & 0x80) == 0) {
                return result;
            }
            shift += 7;
        }
    }

    private long readUnsignedVarLong() {
        int shift = 0;
        long result = 0L;
        while (true) {
            int b = readByte();
            long payload = b & 0x7FL;
            if (shift == 63 && (payload > 0x01L || (b & 0x80) != 0)) {
                throw new ParquetDecodingException("Varlong overflow in DELTA_BINARY_PACKED stream");
            }
            result |= payload << shift;
            if ((b & 0x80) == 0) {
                return result;
            }
            shift += 7;
        }
    }

    private long readZigZagVarLong() {
        long zigzag = readUnsignedVarLong();
        return (zigzag >>> 1) ^ -(zigzag & 1L);
    }
}
