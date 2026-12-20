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
 * Bulk decoder for Parquet {@code DELTA_BINARY_PACKED}-encoded {@code INT32} and {@code INT64}
 * pages. Avoids per-value virtual dispatch and whole-page {@code long[]} buffering by decoding
 * one miniblock at a time into reusable scratch buffers with cached little-endian packers.
 *
 * <p>Unusual valid header shapes (for example {@code blockSize > 4096} or
 * {@code miniBlockCount > 64}) return {@code false} from {@link #init(ByteBuffer, boolean)} so
 * {@link PageColumnReader} can fall back to parquet-java's values reader without touching the
 * caller's buffer position.
 */
final class DeltaBinaryPackedDecoder {

    private static final int MAX_BLOCK_SIZE = 4096;
    private static final int MAX_MINI_BLOCK_COUNT = 64;
    private static final long MAX_FALLBACK_ALLOC_BYTES = 4L * 1024L * 1024L;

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
    // direct/read-only ByteBuffer read into scratchBytes one miniblock at a time.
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

    // Current block header state.
    private int[] bitWidths;
    private int miniBlockIndex;
    private long currentMinDelta;

    // Current scalar state (firstValue before emission, running sum afterwards).
    private int lastInt;
    private long lastLong;

    // Reusable miniblock decode buffers (at most one miniblock, bounded by MAX_BLOCK_SIZE).
    private int[] intBuf;
    private long[] longBuf;
    private int bufPos;
    private int bufLen;

    /**
     * Initializes the decoder for a {@code DELTA_BINARY_PACKED} page payload.
     *
     * @param valueBytes page payload bytes; its position is not modified
     * @param isInt64 {@code true} for {@code INT64} pages, {@code false} for {@code INT32} pages
     * @return {@code true} if this decoder handles the page, {@code false} if the caller should
     *     delegate to the fallback reader
     */
    boolean init(ByteBuffer valueBytes, boolean isInt64) {
        return init(valueBytes, isInt64, Integer.MAX_VALUE);
    }

    /**
     * Initializes the decoder for a {@code DELTA_BINARY_PACKED} page payload whose physical page
     * contains at most {@code maxValueCount} values.
     *
     * @param valueBytes page payload bytes; its position is not modified
     * @param isInt64 {@code true} for {@code INT64} pages, {@code false} for {@code INT32} pages
     * @param maxValueCount upper bound on {@code totalValueCount} from page metadata
     * @return {@code true} if this decoder handles the page, {@code false} if the caller should
     *     delegate an oversized valid header to the fallback reader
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

        // Validate header dimensions before any fallback delegation: parquet-java does not
        // enforce the 128-value block rule and eagerly allocates arrays from encoded metadata.
        // The Parquet spec requires valuesPerMiniBlock to be a multiple of 32; multiples of 8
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

        // Delegate oversized valid headers to the fallback reader only when the block header fits
        // in the remaining bytes and parquet-java's eager long[] + int[] allocations stay bounded.
        if (blockSize > MAX_BLOCK_SIZE || miniBlocks > MAX_MINI_BLOCK_COUNT) {
            if (total > 1 && remainingBytes() < miniBlocks) {
                throw new ParquetDecodingException(
                    "Truncated DELTA_BINARY_PACKED miniblock bit-widths: need " + miniBlocks + " bytes, remaining " + remainingBytes()
                );
            }
            long paddedMiniBlocks = ((long) total + computedMiniBlockSize - 1L) / computedMiniBlockSize;
            long eagerBufferValues = paddedMiniBlocks * computedMiniBlockSize + 1L;
            if (eagerBufferValues > Integer.MAX_VALUE || eagerBufferValues > Long.MAX_VALUE / Long.BYTES) {
                throw new ParquetDecodingException("DELTA_BINARY_PACKED page buffer size overflow for totalValueCount: " + total);
            }
            long eagerAllocBytes = eagerBufferValues * Long.BYTES + (long) miniBlocks * Integer.BYTES;
            if (eagerAllocBytes > MAX_FALLBACK_ALLOC_BYTES) {
                throw new ParquetDecodingException(
                    "DELTA_BINARY_PACKED fallback allocation " + eagerAllocBytes + " bytes exceeds limit " + MAX_FALLBACK_ALLOC_BYTES
                );
            }
            resetState();
            return false;
        }

        this.miniBlockCount = miniBlocks;
        this.miniBlockSize = computedMiniBlockSize;
        this.totalValueCount = total;
        this.miniBlockIndex = miniBlocks;

        if (bitWidths == null || bitWidths.length < miniBlocks) {
            bitWidths = new int[miniBlocks];
        }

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

        if (isInt64) {
            if (longBuf == null || longBuf.length < miniBlockSize) {
                longBuf = UninitializedArrays.newLongArray(miniBlockSize);
            }
        } else {
            if (intBuf == null || intBuf.length < miniBlockSize) {
                intBuf = UninitializedArrays.newIntArray(miniBlockSize);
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
        miniBlockIndex = 0;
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
            } else if (remaining >= miniBlockSize && totalValueCount - valuesProduced >= miniBlockSize) {
                decodeIntMiniBlock(dest, pos, miniBlockSize);
                pos += miniBlockSize;
                valuesRead += miniBlockSize;
                remaining -= miniBlockSize;
            } else {
                loadNextIntMiniBlock();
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
            } else if (remaining >= miniBlockSize && totalValueCount - valuesProduced >= miniBlockSize) {
                decodeLongMiniBlock(dest, pos, miniBlockSize);
                pos += miniBlockSize;
                valuesRead += miniBlockSize;
                remaining -= miniBlockSize;
            } else {
                loadNextLongMiniBlock();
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
            } else if (isInt64) {
                loadNextLongMiniBlock();
            } else {
                loadNextIntMiniBlock();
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

    private void loadNextIntMiniBlock() {
        int valid = Math.min(miniBlockSize, totalValueCount - valuesProduced);
        decodeIntMiniBlock(intBuf, 0, valid);
        bufPos = 0;
        bufLen = valid;
    }

    private void loadNextLongMiniBlock() {
        int valid = Math.min(miniBlockSize, totalValueCount - valuesProduced);
        decodeLongMiniBlock(longBuf, 0, valid);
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
            for (int i = 0; i < miniBlockCount; i++) {
                bitWidths[i] = heapBytes[heapPos++] & 0xFF;
            }
        } else {
            for (int i = 0; i < miniBlockCount; i++) {
                bitWidths[i] = directBuf.get() & 0xFF;
            }
        }
        miniBlockIndex = 0;
    }

    private void decodeIntMiniBlock(int[] dst, int dstOffset, int valid) {
        loadBlockHeaderIfNeeded();
        int bitWidth = bitWidths[miniBlockIndex++];
        if (bitWidth > 32) {
            throw new ParquetDecodingException("Invalid DELTA_BINARY_PACKED INT32 bit width: " + bitWidth);
        }
        int minDelta = (int) currentMinDelta;
        int prev = lastInt;

        if (bitWidth == 0) {
            for (int i = 0; i < valid; i++) {
                prev += minDelta;
                dst[dstOffset + i] = prev;
            }
            lastInt = prev;
            valuesProduced += valid;
            return;
        }

        int byteLen = (miniBlockSize * bitWidth) >>> 3;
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
        int unpacked = 0;
        int inOff = srcOffset;
        int step32Bytes = bitWidth << 2;
        while (unpacked + 32 <= miniBlockSize) {
            packer.unpack32Values(src, inOff, dst, dstOffset + unpacked);
            inOff += step32Bytes;
            unpacked += 32;
        }
        while (unpacked < miniBlockSize) {
            packer.unpack8Values(src, inOff, dst, dstOffset + unpacked);
            inOff += bitWidth;
            unpacked += 8;
        }

        for (int i = 0; i < valid; i++) {
            prev = prev + minDelta + dst[dstOffset + i];
            dst[dstOffset + i] = prev;
        }
        lastInt = prev;
        valuesProduced += valid;
    }

    private void decodeLongMiniBlock(long[] dst, int dstOffset, int valid) {
        loadBlockHeaderIfNeeded();
        int bitWidth = bitWidths[miniBlockIndex++];
        if (bitWidth > 64) {
            throw new ParquetDecodingException("Invalid DELTA_BINARY_PACKED INT64 bit width: " + bitWidth);
        }
        long minDelta = currentMinDelta;
        long prev = lastLong;

        if (bitWidth == 0) {
            for (int i = 0; i < valid; i++) {
                prev += minDelta;
                dst[dstOffset + i] = prev;
            }
            lastLong = prev;
            valuesProduced += valid;
            return;
        }

        int byteLen = (miniBlockSize * bitWidth) >>> 3;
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
        int unpacked = 0;
        int inOff = srcOffset;
        int step32Bytes = bitWidth << 2;
        while (unpacked + 32 <= miniBlockSize) {
            packer.unpack32Values(src, inOff, dst, dstOffset + unpacked);
            inOff += step32Bytes;
            unpacked += 32;
        }
        while (unpacked < miniBlockSize) {
            packer.unpack8Values(src, inOff, dst, dstOffset + unpacked);
            inOff += bitWidth;
            unpacked += 8;
        }

        for (int i = 0; i < valid; i++) {
            prev = prev + minDelta + dst[dstOffset + i];
            dst[dstOffset + i] = prev;
        }
        lastLong = prev;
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
