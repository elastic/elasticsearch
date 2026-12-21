/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.values.bitpacking.BytePacker;
import org.apache.parquet.column.values.bitpacking.BytePackerForLong;
import org.apache.parquet.column.values.bitpacking.Packer;
import org.apache.parquet.io.ParquetDecodingException;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.compute.data.UninitializedArrays;
import org.elasticsearch.core.Releasable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Bulk decoder for Parquet {@code DELTA_BYTE_ARRAY} {@code BINARY} pages (V1 and V2).
 *
 * <p>Decodes both delta-packed int32 length streams (prefix lengths and suffix lengths) up front
 * into breaker-admitted reusable {@code int[]} buffers, validates stream counts against the
 * physical page value count and packed body bounds before allocating, validates lengths and the
 * PARQUET-246 cross-page prefix invariant, and reconstructs values straight into caller-supplied
 * flat arrays so {@link PageColumnReader} can reuse its {@link FlatBytesRefAccumulator} and packed
 * UTF-8 fast path.
 *
 * <p>Spec-valid headers outside the fast envelope (non-power-of-two {@code blockSize},
 * {@code blockSize > MAX_FAST_BLOCK_SIZE}, or {@code miniBlockNum > MAX_FAST_MINIBLOCKS}) return
 * {@code false} from {@link #init} so the caller falls back to parquet-mr's
 * {@code DeltaByteArrayReader}. Bit widths 33..64 are unpacked with {@link BytePackerForLong} and
 * wrapped to {@code int}, matching parquet-mr. Corrupt streams throw
 * {@link ParquetDecodingException}.
 */
final class DeltaByteArrayDecoder implements Releasable {

    private static final int MAX_FAST_BLOCK_SIZE = 4096;
    private static final int MAX_FAST_MINIBLOCKS = 64;
    private static final int SMALL_COPY_LIMIT = 16;
    private static final int[] EMPTY_INTS = new int[0];
    private static final String LENGTHS_BREAKER_LABEL = "parquet delta_byte_array lengths";
    private static final String PREV_BREAKER_LABEL = "parquet delta_byte_array prevBytes";
    private static final VarHandle LONG_VIEW = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());
    private static final VarHandle INT_VIEW = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.nativeOrder());
    private static final VarHandle SHORT_VIEW = MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.nativeOrder());

    private static final BytePacker[] INT_PACKERS = new BytePacker[33];

    static {
        for (int bw = 0; bw <= 32; bw++) {
            INT_PACKERS[bw] = Packer.LITTLE_ENDIAN.newBytePacker(bw);
        }
    }

    private int[] prefixLengths = EMPTY_INTS;
    private int[] suffixLengths = EMPTY_INTS;
    private CircuitBreaker prefixBreaker;
    private long prefixCharged;
    private CircuitBreaker suffixBreaker;
    private long suffixCharged;

    private int[] bitWidths;
    private int[] miniBlockScratch;
    private long[] longMiniBlockScratch;

    private byte[] prevBytes = BytesRef.EMPTY_BYTES;
    private int prevLen;
    private CircuitBreaker prevBreaker;
    private long prevCharged;

    private ByteBuffer suffixBuffer;
    private byte[] suffixArray;
    private int suffixArrayOffset;
    private int suffixPos;
    private int suffixLimit;

    private int totalValueCount;
    private int cursor;
    private long lastFittingBytes;

    private ParquetDecodeBudget decodeBudget = ParquetDecodeBudget.NOOP;
    private CircuitBreaker activeBreaker = NoopCircuitBreaker.INSTANCE;
    private String columnName = "";

    private int parsePos;

    /**
     * Initializes the decoder from {@code valueBytes} (positioned at the start of the page's value
     * stream without mutating caller state).
     *
     * @param maxValueCount     physical page value count (upper bound for both required and optional pages)
     * @param requireExactCount {@code true} on required pages where stream count must equal {@code maxValueCount}
     * @param breaker           circuit breaker admitting length-array and {@code prevBytes} scratch growth
     * @return {@code true} if the page is decoded natively; {@code false} if the page header is
     *         spec-valid but outside the fast envelope and the caller should fall back to parquet-mr
     * @throws ParquetDecodingException if the stream is corrupt or violates PARQUET-246
     */
    boolean init(
        ByteBuffer valueBytes,
        int maxValueCount,
        boolean requireExactCount,
        String columnName,
        ParquetDecodeBudget decodeBudget,
        CircuitBreaker breaker
    ) {
        clear();
        this.columnName = columnName;
        this.decodeBudget = decodeBudget == null ? ParquetDecodeBudget.NOOP : decodeBudget;
        this.activeBreaker = breaker == null ? NoopCircuitBreaker.INSTANCE : breaker;

        ByteBuffer buf = valueBytes.duplicate();
        int startPos = buf.position();
        int limit = buf.limit();
        byte[] heap = buf.hasArray() ? buf.array() : null;
        int heapBase = heap != null ? buf.arrayOffset() : 0;

        if ((maxValueCount <= 0 || requireExactCount == false) && startPos == limit) {
            return true;
        }

        parsePos = startPos;
        int prefixCount = decodeDeltaInt32Stream(buf, limit, heap, heapBase, true, maxValueCount, requireExactCount);
        if (prefixCount < 0) {
            clear();
            return false;
        }
        int suffixCount = decodeDeltaInt32Stream(buf, limit, heap, heapBase, false, maxValueCount, requireExactCount);
        if (suffixCount < 0) {
            clear();
            return false;
        }
        if (prefixCount != suffixCount) {
            throw new ParquetDecodingException(
                "DELTA_BYTE_ARRAY prefix count " + prefixCount + " does not match suffix count " + suffixCount + " in " + columnName
            );
        }

        long suffixTotal = 0L;
        int runningPrevLen = 0;
        for (int i = 0; i < prefixCount; i++) {
            int p = prefixLengths[i];
            int s = suffixLengths[i];
            if (p < 0) {
                throw new ParquetDecodingException("DELTA_BYTE_ARRAY negative prefix length " + p + " at value " + i + " in " + columnName);
            }
            if (s < 0) {
                throw new ParquetDecodingException("DELTA_BYTE_ARRAY negative suffix length " + s + " at value " + i + " in " + columnName);
            }
            if (i == 0 && p > 0) {
                throw new ParquetDecodingException(
                    "DELTA_BYTE_ARRAY page starts with non-zero prefix (PARQUET-246 writer bug): prefixLen=" + p + " in " + columnName
                );
            }
            if (p > runningPrevLen) {
                throw new ParquetDecodingException(
                    "DELTA_BYTE_ARRAY prefix length "
                        + p
                        + " exceeds previous value length "
                        + runningPrevLen
                        + " at value "
                        + i
                        + " in "
                        + columnName
                );
            }
            if ((long) p + s > Integer.MAX_VALUE) {
                throw new ParquetDecodingException(
                    "DELTA_BYTE_ARRAY value length overflows int32 at value " + i + " (prefix=" + p + ", suffix=" + s + ") in " + columnName
                );
            }
            suffixTotal += s;
            runningPrevLen = p + s;
        }

        long remainingSuffix = (long) limit - parsePos;
        if (suffixTotal > remainingSuffix) {
            throw new ParquetDecodingException(
                "DELTA_BYTE_ARRAY suffix stream truncated: need " + suffixTotal + " bytes, have " + remainingSuffix + " in " + columnName
            );
        }

        this.suffixBuffer = buf;
        this.suffixArray = heap;
        this.suffixArrayOffset = heapBase;
        this.suffixPos = parsePos;
        this.suffixLimit = limit;
        this.totalValueCount = prefixCount;
        this.cursor = 0;
        this.prevLen = 0;
        return true;
    }

    /** Updates the breaker used for subsequent {@code prevBytes} growth during batch reads. */
    void setActiveBreaker(CircuitBreaker breaker) {
        this.activeBreaker = breaker == null ? NoopCircuitBreaker.INSTANCE : breaker;
    }

    /** Clears references to the current page's buffer so retired page memory is never pinned. */
    void clear() {
        suffixBuffer = null;
        suffixArray = null;
        suffixArrayOffset = 0;
        suffixPos = 0;
        suffixLimit = 0;
        totalValueCount = 0;
        cursor = 0;
        lastFittingBytes = 0L;
        prevLen = 0;
    }

    /** Releases all reusable scratch buffers and refunds their circuit-breaker charges. */
    @Override
    public void close() {
        clear();
        if (prefixCharged > 0L && prefixBreaker != null) {
            prefixBreaker.addWithoutBreaking(-prefixCharged);
        }
        prefixLengths = EMPTY_INTS;
        prefixBreaker = null;
        prefixCharged = 0L;

        if (suffixCharged > 0L && suffixBreaker != null) {
            suffixBreaker.addWithoutBreaking(-suffixCharged);
        }
        suffixLengths = EMPTY_INTS;
        suffixBreaker = null;
        suffixCharged = 0L;

        if (prevCharged > 0L && prevBreaker != null) {
            prevBreaker.addWithoutBreaking(-prevCharged);
        }
        prevBytes = BytesRef.EMPTY_BYTES;
        prevBreaker = null;
        prevCharged = 0L;

        bitWidths = null;
        miniBlockScratch = null;
        longMiniBlockScratch = null;
    }

    int cursor() {
        return cursor;
    }

    int remaining() {
        return totalValueCount - cursor;
    }

    /** Throws {@link ParquetDecodingException} if decoded values remain unconsumed at end of page. */
    void requireExhausted() {
        int remaining = totalValueCount - cursor;
        if (remaining != 0) {
            throw new ParquetDecodingException(
                "DELTA_BYTE_ARRAY stream has "
                    + remaining
                    + " unconsumed surplus values at end of page (cursor="
                    + cursor
                    + ", total="
                    + totalValueCount
                    + ") in "
                    + columnName
            );
        }
    }

    /** Throws {@link ParquetDecodingException} if fewer than {@code needed} decoded values remain. */
    void requireRemaining(int needed) {
        if (needed < 0 || needed > totalValueCount - cursor) {
            throw new ParquetDecodingException(
                "DELTA_BYTE_ARRAY requested "
                    + needed
                    + " values, only "
                    + (totalValueCount - cursor)
                    + " remain (cursor="
                    + cursor
                    + ", total="
                    + totalValueCount
                    + ") in "
                    + columnName
            );
        }
    }

    /**
     * Returns the maximal number of remaining values (up to {@code maxValues}) whose combined
     * reconstructed byte length fits within {@code maxBytes}. May return {@code 0} if the very
     * next value exceeds {@code maxBytes}.
     */
    int maxFittingCount(int maxValues, long maxBytes) {
        requireRemaining(maxValues);
        int[] pLens = prefixLengths;
        int[] sLens = suffixLengths;
        int cur = cursor;
        long total = 0L;
        int n = 0;
        while (n < maxValues) {
            long len = (long) pLens[cur + n] + sLens[cur + n];
            if (total + len > maxBytes) {
                break;
            }
            total += len;
            n++;
        }
        lastFittingBytes = total;
        return n;
    }

    /** Exact reconstructed byte sum of the prefix returned by the most recent {@link #maxFittingCount} call. */
    long lastFittingBytes() {
        return lastFittingBytes;
    }

    long payloadBytes(int count) {
        requireRemaining(count);
        long total = 0L;
        int end = cursor + count;
        for (int i = cursor; i < end; i++) {
            total += (long) prefixLengths[i] + suffixLengths[i];
        }
        return total;
    }

    long nextValueBytes() {
        requireRemaining(1);
        return (long) prefixLengths[cursor] + suffixLengths[cursor];
    }

    /**
     * Reconstructs {@code count} values into {@code dest} starting at {@code destOff}, storing
     * each value's exclusive end offset relative to {@code destOff} in {@code exclusiveEnds}.
     * Always copies the last reconstructed value into {@code prevBytes} when more values remain,
     * so callers may freely discard or reallocate {@code dest}.
     */
    int copyPayloads(byte[] dest, int destOff, int[] exclusiveEnds, int count) {
        if (count == 0) {
            return 0;
        }
        requireRemaining(count);
        int[] pLens = prefixLengths;
        int[] sLens = suffixLengths;
        int cur = cursor;
        int sp = suffixPos;
        int d = destOff;
        int prevStart = destOff;
        try {
            int p0 = pLens[cur];
            int s0 = sLens[cur];
            if (p0 > 0) {
                copyBytes(prevBytes, 0, dest, d, p0);
            }
            if (s0 > 0) {
                if (suffixArray != null) {
                    copyBytes(suffixArray, suffixArrayOffset + sp, dest, d + p0, s0);
                } else {
                    suffixBuffer.get(sp, dest, d + p0, s0);
                }
                sp += s0;
            }
            d += p0 + s0;
            exclusiveEnds[0] = d - destOff;

            if (suffixArray != null) {
                byte[] src = suffixArray;
                int srcBase = suffixArrayOffset;
                int absSp = srcBase + sp;
                try {
                    for (int i = 1; i < count; i++) {
                        int idx = cur + i;
                        int p = pLens[idx];
                        int s = sLens[idx];
                        if (p > 0) {
                            copyBytes(dest, prevStart, dest, d, p);
                        }
                        if (s > 0) {
                            copyBytes(src, absSp, dest, d + p, s);
                            absSp += s;
                        }
                        prevStart = d;
                        d += p + s;
                        exclusiveEnds[i] = d - destOff;
                    }
                } finally {
                    sp = absSp - srcBase;
                }
            } else {
                ByteBuffer src = suffixBuffer;
                for (int i = 1; i < count; i++) {
                    int idx = cur + i;
                    int p = pLens[idx];
                    int s = sLens[idx];
                    if (p > 0) {
                        copyBytes(dest, prevStart, dest, d, p);
                    }
                    if (s > 0) {
                        src.get(sp, dest, d + p, s);
                        sp += s;
                    }
                    prevStart = d;
                    d += p + s;
                    exclusiveEnds[i] = d - destOff;
                }
            }
        } finally {
            suffixPos = sp;
        }

        if (cur + count < totalValueCount) {
            int lastLen = d - prevStart;
            if (lastLen > 0) {
                ensurePrevCapacity(lastLen, 0);
                copyBytes(dest, prevStart, prevBytes, 0, lastLen);
            }
            cursor = cur + count;
            prevLen = lastLen;
        } else {
            cursor = cur + count;
            prevLen = 0;
        }
        return d - destOff;
    }

    /** Copies {@code len} bytes ({@code len > 0}); safe for overlapping {@code src == dst} because both reads precede both writes. */
    private static void copyBytes(byte[] src, int srcPos, byte[] dst, int dstPos, int len) {
        if (len > SMALL_COPY_LIMIT) {
            System.arraycopy(src, srcPos, dst, dstPos, len);
        } else if (len >= Long.BYTES) {
            long lo = (long) LONG_VIEW.get(src, srcPos);
            long hi = (long) LONG_VIEW.get(src, srcPos + len - Long.BYTES);
            LONG_VIEW.set(dst, dstPos, lo);
            LONG_VIEW.set(dst, dstPos + len - Long.BYTES, hi);
        } else if (len >= Integer.BYTES) {
            int lo = (int) INT_VIEW.get(src, srcPos);
            int hi = (int) INT_VIEW.get(src, srcPos + len - Integer.BYTES);
            INT_VIEW.set(dst, dstPos, lo);
            INT_VIEW.set(dst, dstPos + len - Integer.BYTES, hi);
        } else if (len >= Short.BYTES) {
            short lo = (short) SHORT_VIEW.get(src, srcPos);
            short hi = (short) SHORT_VIEW.get(src, srcPos + len - Short.BYTES);
            SHORT_VIEW.set(dst, dstPos, lo);
            SHORT_VIEW.set(dst, dstPos + len - Short.BYTES, hi);
        } else {
            dst[dstPos] = src[srcPos];
        }
    }

    /** Fallback read returning breaker-admitted freshly allocated {@link BytesRef} instances. */
    void readBinaries(BytesRef[] values, int offset, int count) {
        requireRemaining(count);
        for (int i = 0; i < count; i++) {
            long lenLong = nextValueBytes();
            if (lenLong == 0L) {
                cursor++;
                prevLen = 0;
                values[offset + i] = new BytesRef();
            } else {
                int len = Math.toIntExact(lenLong);
                activeBreaker.addEstimateBytesAndMaybeBreak(lenLong, PREV_BREAKER_LABEL);
                try {
                    byte[] copy = UninitializedArrays.newByteArray(len);
                    int[] end = new int[1];
                    copyPayloads(copy, 0, end, 1);
                    values[offset + i] = new BytesRef(copy, 0, len);
                } finally {
                    activeBreaker.addWithoutBreaking(-lenLong);
                }
            }
        }
    }

    /** Advances {@code count} values forward without materializing output arrays. */
    void skip(int count) {
        if (count == 0) {
            return;
        }
        requireRemaining(count);
        int target = cursor + count;
        if (target == totalValueCount) {
            cursor = totalValueCount;
            suffixPos = suffixLimit;
            prevLen = 0;
            return;
        }
        if (prefixLengths[target] == 0) {
            long skipBytes = 0L;
            for (int i = cursor; i < target; i++) {
                skipBytes += suffixLengths[i];
            }
            suffixPos += (int) skipBytes;
            cursor = target;
            prevLen = 0;
            return;
        }
        for (int i = cursor; i < target; i++) {
            int p = prefixLengths[i];
            int s = suffixLengths[i];
            int len = p + s;
            if (s > 0) {
                ensurePrevCapacity(len, prevLen);
                copySuffixBytes(suffixPos, prevBytes, p, s);
                suffixPos += s;
            }
            prevLen = len;
            cursor = i + 1;
        }
    }

    private void copySuffixBytes(int srcPos, byte[] dest, int destOff, int length) {
        if (suffixArray != null) {
            System.arraycopy(suffixArray, suffixArrayOffset + srcPos, dest, destOff, length);
        } else {
            suffixBuffer.get(srcPos, dest, destOff, length);
        }
    }

    private void ensurePrevCapacity(int needed, int preserveLen) {
        if (needed <= prevBytes.length) {
            return;
        }
        int oldCap = prevBytes.length;
        int newCap = needed;
        if (oldCap > 0) {
            long doubled = (long) oldCap * 2L;
            newCap = (int) Math.min(Math.max(doubled, needed), Integer.MAX_VALUE - 8);
        }
        CircuitBreaker breaker = activeBreaker;
        long chargeDelta = breaker == prevBreaker ? (long) newCap - prevCharged : newCap;
        if (chargeDelta > 0L) {
            breaker.addEstimateBytesAndMaybeBreak(chargeDelta, PREV_BREAKER_LABEL);
        }
        byte[] grown;
        try {
            grown = UninitializedArrays.newByteArray(newCap);
        } catch (Throwable t) {
            if (chargeDelta > 0L) {
                breaker.addWithoutBreaking(-chargeDelta);
            }
            throw t;
        }
        if (preserveLen > 0) {
            System.arraycopy(prevBytes, 0, grown, 0, preserveLen);
        }
        if (breaker != prevBreaker && prevCharged > 0L && prevBreaker != null) {
            prevBreaker.addWithoutBreaking(-prevCharged);
        }
        prevBytes = grown;
        prevBreaker = breaker;
        prevCharged = newCap;
        decodeBudget.consume(Math.max(0L, (long) newCap - oldCap));
    }

    /**
     * Decodes one {@code DELTA_BINARY_PACKED} int32 length stream into {@link #prefixLengths} or
     * {@link #suffixLengths}. Returns {@code -1} when the header is spec-valid but outside the
     * fast envelope.
     */
    private int decodeDeltaInt32Stream(
        ByteBuffer buf,
        int limit,
        byte[] heap,
        int heapBase,
        boolean isPrefix,
        int maxValueCount,
        boolean requireExactCount
    ) {
        int blockSize = readUnsignedVarInt(buf, limit, heap, heapBase);
        int miniBlockNum = readUnsignedVarInt(buf, limit, heap, heapBase);
        if (blockSize <= 0 || miniBlockNum <= 0 || blockSize % miniBlockNum != 0) {
            throw new ParquetDecodingException(
                "Invalid DELTA_BINARY_PACKED header: blockSize=" + blockSize + ", miniBlockNum=" + miniBlockNum + " in " + columnName
            );
        }
        int miniBlockSize = blockSize / miniBlockNum;
        if ((miniBlockSize & 7) != 0) {
            throw new ParquetDecodingException(
                "Invalid DELTA_BINARY_PACKED miniBlockSize " + miniBlockSize + " (must be multiple of 8) in " + columnName
            );
        }
        if ((blockSize & (blockSize - 1)) != 0 || blockSize > MAX_FAST_BLOCK_SIZE || miniBlockNum > MAX_FAST_MINIBLOCKS) {
            return -1;
        }

        int valueCount = readUnsignedVarInt(buf, limit, heap, heapBase);
        if (valueCount < 0) {
            throw new ParquetDecodingException("Invalid DELTA_BINARY_PACKED value count " + valueCount + " in " + columnName);
        }
        if (maxValueCount >= 0 && valueCount > maxValueCount) {
            throw new ParquetDecodingException(
                "DELTA_BYTE_ARRAY value count " + valueCount + " exceeds physical page value count " + maxValueCount + " in " + columnName
            );
        }
        if (requireExactCount && maxValueCount >= 0 && valueCount < maxValueCount) {
            throw new ParquetDecodingException(
                "DELTA_BYTE_ARRAY stream has " + valueCount + " values, expected " + maxValueCount + " in " + columnName
            );
        }
        long firstValue = readZigZagVarLong(buf, limit, heap, heapBase);
        if (valueCount > 1) {
            long minBlocks = ((long) valueCount - 1L + blockSize - 1L) / blockSize;
            long minHeaderBytes = minBlocks * (1L + miniBlockNum);
            if (minHeaderBytes > (long) limit - parsePos) {
                throw new ParquetDecodingException(
                    "Truncated DELTA_BINARY_PACKED stream for valueCount=" + valueCount + " in " + columnName
                );
            }
            int bodyStart = parsePos;
            prevalidateDeltaBody(buf, limit, heap, heapBase, blockSize, miniBlockNum, miniBlockSize, valueCount);
            parsePos = bodyStart;
        }

        int[] out = ensureLengthArray(isPrefix, valueCount);
        if (valueCount == 0) {
            return 0;
        }

        long running = firstValue;
        out[0] = (int) running;
        int written = 1;

        if (bitWidths == null || bitWidths.length < miniBlockNum) {
            bitWidths = new int[miniBlockNum];
        }
        if (miniBlockScratch == null || miniBlockScratch.length < miniBlockSize) {
            miniBlockScratch = new int[miniBlockSize];
        }

        while (written < valueCount) {
            long minDelta = readZigZagVarLong(buf, limit, heap, heapBase);
            if (limit - parsePos < miniBlockNum) {
                throw new ParquetDecodingException("Truncated DELTA_BINARY_PACKED mini-block bit widths in " + columnName);
            }
            if (heap != null) {
                int base = heapBase + parsePos;
                for (int m = 0; m < miniBlockNum; m++) {
                    bitWidths[m] = heap[base + m] & 0xFF;
                }
            } else {
                for (int m = 0; m < miniBlockNum; m++) {
                    bitWidths[m] = buf.get(parsePos + m) & 0xFF;
                }
            }
            parsePos += miniBlockNum;

            // Unpack only needed mini-blocks; trailing unneeded bit-width bytes are arbitrary per spec and have no body.
            for (int m = 0; m < miniBlockNum && written < valueCount; m++) {
                int bw = bitWidths[m];
                if (bw > 64) {
                    throw new ParquetDecodingException("Invalid DELTA_BINARY_PACKED bit width " + bw + " in " + columnName);
                }
                int paddedBytes = (miniBlockSize * bw) / 8;
                if (limit - parsePos < paddedBytes) {
                    throw new ParquetDecodingException("Truncated DELTA_BINARY_PACKED mini-block body in " + columnName);
                }
                int toCopy = Math.min(miniBlockSize, valueCount - written);
                if (bw == 0) {
                    for (int i = 0; i < toCopy; i++) {
                        running += minDelta;
                        out[written + i] = (int) running;
                    }
                } else if (bw <= 32) {
                    BytePacker packer = INT_PACKERS[bw];
                    int[] scratch = miniBlockScratch;
                    int pos = parsePos;
                    if (heap != null) {
                        for (int i = 0; i < miniBlockSize; i += 8) {
                            packer.unpack8Values(heap, heapBase + pos, scratch, i);
                            pos += bw;
                        }
                    } else {
                        for (int i = 0; i < miniBlockSize; i += 8) {
                            packer.unpack8Values(buf, pos, scratch, i);
                            pos += bw;
                        }
                    }
                    int minDeltaInt = (int) minDelta;
                    int runInt = (int) running;
                    for (int i = 0; i < toCopy; i++) {
                        runInt += minDeltaInt + scratch[i];
                        out[written + i] = runInt;
                    }
                    running = runInt;
                } else {
                    BytePackerForLong packer = Packer.LITTLE_ENDIAN.newBytePackerForLong(bw);
                    if (longMiniBlockScratch == null) {
                        longMiniBlockScratch = new long[8];
                    }
                    long[] scratch = longMiniBlockScratch;
                    int pos = parsePos;
                    int remainingInMini = toCopy;
                    int dst = written;
                    for (int i = 0; i < miniBlockSize; i += 8) {
                        if (heap != null) {
                            packer.unpack8Values(heap, heapBase + pos, scratch, 0);
                        } else {
                            packer.unpack8Values(buf, pos, scratch, 0);
                        }
                        pos += bw;
                        int groupCopy = Math.min(8, remainingInMini);
                        for (int j = 0; j < groupCopy; j++) {
                            running += minDelta + scratch[j];
                            out[dst++] = (int) running;
                        }
                        remainingInMini -= groupCopy;
                    }
                }
                parsePos += paddedBytes;
                written += toCopy;
            }
        }
        return valueCount;
    }

    /**
     * Validates that every block header and needed packed mini-block body fits within
     * {@code [parsePos, limit)} without allocating or admitting breaker charges. Unneeded trailing
     * mini-block bit-width bytes are skipped without inspection, matching the Parquet spec.
     */
    private void prevalidateDeltaBody(
        ByteBuffer buf,
        int limit,
        byte[] heap,
        int heapBase,
        int blockSize,
        int miniBlockNum,
        int miniBlockSize,
        int valueCount
    ) {
        int remaining = valueCount - 1;
        while (remaining > 0) {
            readZigZagVarLong(buf, limit, heap, heapBase); // minDelta
            if (limit - parsePos < miniBlockNum) {
                throw new ParquetDecodingException("Truncated DELTA_BINARY_PACKED mini-block bit widths in " + columnName);
            }
            int widthsStart = parsePos;
            parsePos += miniBlockNum;
            int neededInBlock = Math.min(blockSize, remaining);
            int neededMinis = (neededInBlock + miniBlockSize - 1) / miniBlockSize;
            for (int m = 0; m < neededMinis; m++) {
                int bw = (heap != null ? heap[heapBase + widthsStart + m] : buf.get(widthsStart + m)) & 0xFF;
                if (bw > 64) {
                    throw new ParquetDecodingException("Invalid DELTA_BINARY_PACKED bit width " + bw + " in " + columnName);
                }
                int paddedBytes = (miniBlockSize * bw) / 8;
                if (limit - parsePos < paddedBytes) {
                    throw new ParquetDecodingException("Truncated DELTA_BINARY_PACKED mini-block body in " + columnName);
                }
                parsePos += paddedBytes;
            }
            remaining -= neededInBlock;
        }
    }

    private int[] ensureLengthArray(boolean isPrefix, int count) {
        int[] current = isPrefix ? prefixLengths : suffixLengths;
        if (current.length >= count) {
            return current;
        }
        long neededBytes = (long) count * Integer.BYTES;
        CircuitBreaker oldBreaker = isPrefix ? prefixBreaker : suffixBreaker;
        long oldCharged = isPrefix ? prefixCharged : suffixCharged;
        CircuitBreaker breaker = activeBreaker;
        long chargeDelta = breaker == oldBreaker ? neededBytes - oldCharged : neededBytes;
        if (chargeDelta > 0L) {
            breaker.addEstimateBytesAndMaybeBreak(chargeDelta, LENGTHS_BREAKER_LABEL);
        }
        int[] grown;
        try {
            grown = UninitializedArrays.newIntArray(count);
        } catch (Throwable t) {
            if (chargeDelta > 0L) {
                breaker.addWithoutBreaking(-chargeDelta);
            }
            throw t;
        }
        if (breaker != oldBreaker && oldCharged > 0L && oldBreaker != null) {
            oldBreaker.addWithoutBreaking(-oldCharged);
        }
        if (isPrefix) {
            prefixLengths = grown;
            prefixBreaker = breaker;
            prefixCharged = neededBytes;
        } else {
            suffixLengths = grown;
            suffixBreaker = breaker;
            suffixCharged = neededBytes;
        }
        return grown;
    }

    private int readUnsignedVarInt(ByteBuffer buf, int limit, byte[] heap, int heapBase) {
        int result = 0;
        int shift = 0;
        while (true) {
            if (parsePos >= limit) {
                throw new ParquetDecodingException("Truncated unsigned varint in DELTA_BYTE_ARRAY header for " + columnName);
            }
            int b = (heap != null ? heap[heapBase + parsePos] : buf.get(parsePos)) & 0xFF;
            parsePos++;
            if (shift == 28 && (b & 0xF0) != 0) {
                throw new ParquetDecodingException("Malformed unsigned varint (overflow) in DELTA_BYTE_ARRAY header for " + columnName);
            }
            result |= (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return result;
            }
            shift += 7;
            if (shift >= 35) {
                throw new ParquetDecodingException("Malformed unsigned varint (too long) in DELTA_BYTE_ARRAY header for " + columnName);
            }
        }
    }

    private long readZigZagVarLong(ByteBuffer buf, int limit, byte[] heap, int heapBase) {
        long raw = 0L;
        int shift = 0;
        while (true) {
            if (parsePos >= limit) {
                throw new ParquetDecodingException("Truncated zigzag varlong in DELTA_BYTE_ARRAY header for " + columnName);
            }
            int b = (heap != null ? heap[heapBase + parsePos] : buf.get(parsePos)) & 0xFF;
            parsePos++;
            if (shift == 63 && (b & 0xFE) != 0) {
                throw new ParquetDecodingException("Malformed zigzag varlong (overflow) in DELTA_BYTE_ARRAY header for " + columnName);
            }
            raw |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return (raw >>> 1) ^ -(raw & 1L);
            }
            shift += 7;
            if (shift >= 70) {
                throw new ParquetDecodingException("Malformed zigzag varlong (too long) in DELTA_BYTE_ARRAY header for " + columnName);
            }
        }
    }
}
