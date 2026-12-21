/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.column.values.bitpacking.BytePackerForLong;
import org.apache.parquet.column.values.bitpacking.Packer;
import org.apache.parquet.column.values.deltastrings.DeltaByteArrayReader;
import org.apache.parquet.column.values.deltastrings.DeltaByteArrayWriter;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridEncoder;
import org.apache.parquet.compression.CompressionCodecFactory.BytesInputDecompressor;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DirectBytesRefVector;
import org.elasticsearch.compute.data.Utf8Sanitizer;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.CountingBreaker;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Tests for {@link DeltaByteArrayDecoder} and its {@link PageColumnReader} integration covering
 * the full 12-case spec matrix: amplification bounds, trailing garbage bit-widths, non-pow2/large
 * block sizes, width &gt; 32 deltas, 0/1-value pages, PARQUET-246, cross-batch constant runs and
 * flat reallocations, skips, optional nulls, UTF-8 boundaries, corrupt streams, and randomized
 * parity fuzzing against parquet-mr's {@link DeltaByteArrayReader}.
 */
public class DeltaByteArrayDecoderTests extends ESTestCase {

    private static final PrimitiveType REQ_BIN = Types.required(BINARY).as(LogicalTypeAnnotation.stringType()).named("s");
    private static final ColumnDescriptor REQ_DESC = new ColumnDescriptor(new String[] { "s" }, REQ_BIN, 0, 0);
    private static final ColumnInfo REQ_INFO = new ColumnInfo(REQ_DESC, BINARY, DataType.KEYWORD, 0, 0, LogicalTypeAnnotation.stringType());

    private static final PrimitiveType OPT_BIN = Types.optional(BINARY).as(LogicalTypeAnnotation.stringType()).named("s");
    private static final ColumnDescriptor OPT_DESC = new ColumnDescriptor(new String[] { "s" }, OPT_BIN, 0, 1);
    private static final ColumnInfo OPT_INFO = new ColumnInfo(OPT_DESC, BINARY, DataType.KEYWORD, 0, 1, LogicalTypeAnnotation.stringType());

    /** Case 1: Amplification bomb sub-chunks cleanly, trips breaker when over limit, and rejects &gt; int32 single value. */
    public void testAmplificationBombSubChunkingAndBreaker() throws IOException {
        byte[] seed = new byte[4096];
        Arrays.fill(seed, (byte) 'a');
        int count = 64;
        byte[][] values = new byte[count][];
        for (int i = 0; i < count; i++) {
            values[i] = Arrays.copyOf(seed, seed.length);
            values[i][seed.length - 1] = (byte) ('a' + (i % 26));
        }
        byte[] pageBytes = encodeRawDeltaByteArray(128, 4, values, null, null, 0);

        // Tight breaker: 64 * 4096 = 262144 bytes of logical payload from a tiny compressed/delta page.
        LimitBreaker tight = new LimitBreaker(64L * 1024L);
        BlockFactory tightFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, tight.service()))
            .breaker(tight)
            .build();
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, count, 0, BytesInput.empty(), pageBytes)) {
            expectThrows(CircuitBreakingException.class, () -> pcr.readBatch(count, tightFactory));
        }
        assertEquals(0L, tight.used);

        // Generous breaker with tiny maxPrimitiveArraySize forces sub-chunking across flat -> BytesRefArray.
        CountingBreaker subChunkBreaker = new CountingBreaker();
        BlockFactory subChunkFactory = BlockFactory.builder(
            new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, subChunkBreaker.service())
        ).breaker(subChunkBreaker).maxPrimitiveArraySize(12 * 1024).build();
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, count, 0, BytesInput.empty(), pageBytes)) {
            try (Block block = pcr.readBatch(count, subChunkFactory)) {
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertNull(pcr.fallbackReaderForTest());
                assertBlockBytes(block, values);
            }
        }
        assertEquals(0L, subChunkBreaker.used());

        // Single reconstructed length exceeding Integer.MAX_VALUE must fail in init() without allocating.
        int[] prefixes = { 0, Integer.MAX_VALUE - 5 };
        int[] suffixes = { Integer.MAX_VALUE - 5, 10 };
        byte[] overflowHeader = concat(
            encodeDeltaInt32Stream(128, 4, prefixes, new int[0]),
            encodeDeltaInt32Stream(128, 4, suffixes, new int[0])
        );
        DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder();
        ParquetDecodingException ex = expectThrows(
            ParquetDecodingException.class,
            () -> dec.init(ByteBuffer.wrap(overflowHeader), 2, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE)
        );
        assertThat(ex.getMessage(), containsString("overflows int32"));
    }

    /** Case 2: Unneeded trailing miniblock bit-width bytes may contain arbitrary garbage per spec. */
    public void testGarbageBitWidthsInUnneededTrailingMiniblocks() throws IOException {
        byte[][] values = utf8Array("alpha", "alphabet", "alphabetical", "beta", "bet", "better", "b", "c", "cat");
        int[] trailingGarbage = { 0xFF, 0xAB, 0x7F };
        byte[] pageBytes = encodeRawDeltaByteArray(128, 4, values, null, null, 0, trailingGarbage);

        byte[][] mrValues = decodeWithParquetMr(pageBytes, values.length);
        assertByteArraysEqual(values, mrValues);

        DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder();
        assertTrue(dec.init(ByteBuffer.wrap(pageBytes), values.length, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE));
        assertByteArraysEqual(values, readAllFromDecoder(dec, values.length));

        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, values.length, 0, BytesInput.empty(), pageBytes)) {
            BlockFactory factory = newFactory();
            try (Block block = pcr.readBatch(values.length, factory)) {
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertBlockBytes(block, values);
            }
        }
    }

    /** Case 3: Non-power-of-2 and oversized blockSize return false and fall back cleanly to parquet-mr. */
    public void testNonPowerOfTwoAndOversizedBlockSize() throws IOException {
        byte[][] values = utf8Array("p-001", "p-002", "p-003", "q-100", "q-101", "q-102", "r", "r-a", "r-ab", "r-abc");

        // Non-pow2 blockSize (blockSize=24, miniBlockNum=3, miniBlockSize=8) falls back cleanly.
        byte[] nonPow2 = encodeRawDeltaByteArray(24, 3, values, null, null, 0);
        assertByteArraysEqual(values, decodeWithParquetMr(nonPow2, values.length));
        DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder();
        assertFalse(dec.init(ByteBuffer.wrap(nonPow2), values.length, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE));
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, values.length, 0, BytesInput.empty(), nonPow2)) {
            try (Block block = pcr.readBatch(values.length, newFactory())) {
                assertEquals(PageColumnReader.ActiveDecoder.FALLBACK, pcr.activeDecoderForTest());
                assertNotNull(pcr.fallbackReaderForTest());
                assertBlockBytes(block, values);
            }
        }

        // Spec-valid oversized blockSize (4104 > MAX_FAST_BLOCK_SIZE=4096) returns false and falls back cleanly.
        byte[] oversized = encodeRawDeltaByteArray(4104, 3, values, null, null, 0);
        assertByteArraysEqual(values, decodeWithParquetMr(oversized, values.length));
        assertFalse(dec.init(ByteBuffer.wrap(oversized), values.length, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE));
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, values.length, 0, BytesInput.empty(), oversized)) {
            try (Block block = pcr.readBatch(values.length, newFactory())) {
                assertEquals(PageColumnReader.ActiveDecoder.FALLBACK, pcr.activeDecoderForTest());
                assertNotNull(pcr.fallbackReaderForTest());
                assertBlockBytes(block, values);
            }
        }
    }

    /** Case 4: Deltas with bitWidth &gt; 32 (width 33) match parquet-mr's long-accumulate + (int) wrap parity. */
    public void testWidthGreaterThan32DeltasMatchParquetMr() throws IOException {
        // Construct a 4-value prefix stream using bitWidth=33 and minDelta = -(1L << 32) so a needed
        // delta slot carries bit 32 (>= 2^32) and the (int)-truncated running sum yields [0, 3, 2, 0].
        long minDelta = -(1L << 32);
        long[] deltas = new long[8];
        deltas[0] = (1L << 32) + 3L; // minDelta + d0 = +3 -> running = 3
        deltas[1] = (1L << 32) - 1L; // minDelta + d1 = -1 -> running = 2
        deltas[2] = (1L << 32) - 2L; // minDelta + d2 = -2 -> running = 0

        int[] suffixes = { 5, 2, 1, 4 };
        byte[] suffixData = "hello!!?abcd".getBytes(StandardCharsets.UTF_8);
        byte[][] expected = utf8Array("hello", "hel!!", "he?", "abcd");

        byte[] prefixStream = encodeCustomSingleBlockDeltaStream(128, 4, 4, 0L, minDelta, 33, deltas);
        byte[] suffixStream = encodeDeltaInt32Stream(128, 4, suffixes, new int[0]);
        byte[] pageBytes = concat(prefixStream, suffixStream, suffixData);

        byte[][] mrValues = decodeWithParquetMr(pageBytes, 4);
        assertByteArraysEqual(expected, mrValues);
        DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder();
        assertTrue(dec.init(ByteBuffer.wrap(pageBytes), 4, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE));
        assertByteArraysEqual(mrValues, readAllFromDecoder(dec, 4));
    }

    /** Case 5: totalValueCount == 0 and 1 pages work cleanly. */
    public void testZeroAndSingleValuePages() throws IOException {
        // Empty buffer with expectedValueCount == 0.
        DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder();
        assertTrue(dec.init(ByteBuffer.allocate(0), 0, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE));
        assertEquals(0, dec.remaining());

        // Encoded 0-value stream.
        byte[] zeroBytes = encodeRawDeltaByteArray(128, 4, new byte[0][], null, null, 0);
        assertTrue(dec.init(ByteBuffer.wrap(zeroBytes), 0, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE));
        assertEquals(0, dec.remaining());

        // Encoded 1-value stream (non-empty and empty string).
        for (byte[][] single : List.of(utf8Array("solo"), utf8Array(""))) {
            byte[] oneBytes = encodeRawDeltaByteArray(128, 4, single, null, null, 0);
            assertByteArraysEqual(single, decodeWithParquetMr(oneBytes, 1));
            try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, 1, 0, BytesInput.empty(), oneBytes)) {
                try (Block block = pcr.readBatch(1, newFactory())) {
                    assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                    assertBlockBytes(block, single);
                }
            }
        }
    }

    /** Case 6: PARQUET-246 — page starting with prefixLen &gt; 0 throws explicit ParquetDecodingException. */
    public void testParquet246ThrowsExplicitException() throws IOException {
        byte[][] values = utf8Array("abc", "abd");
        int[] badPrefixes = { 2, 2 };
        int[] suffixes = { 1, 1 };
        byte[] badBytes = concat(
            encodeDeltaInt32Stream(128, 4, badPrefixes, new int[0]),
            encodeDeltaInt32Stream(128, 4, suffixes, new int[0]),
            "cd".getBytes(StandardCharsets.UTF_8)
        );
        DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder();
        ParquetDecodingException ex = expectThrows(
            ParquetDecodingException.class,
            () -> dec.init(ByteBuffer.wrap(badBytes), values.length, true, "my_col", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE)
        );
        assertThat(ex.getMessage(), containsString("PARQUET-246"));
        assertThat(ex.getMessage(), containsString("my_col"));
    }

    /** Case 7: Cross-batch prefix chain across constant-run scratch drop, flat.reserve reallocation, direct and offset buffers. */
    public void testCrossBatchConstantRunFlatReallocAndBufferModes() throws IOException {
        List<byte[]> list = new ArrayList<>();
        // Leading constant run sharing prefix with the non-constant tail.
        for (int i = 0; i < 6; i++) {
            list.add("shared-prefix-value".getBytes(StandardCharsets.UTF_8));
        }
        for (int i = 0; i < 30; i++) {
            list.add(("shared-prefix-value-extended-" + i + "-" + "x".repeat(i * 4)).getBytes(StandardCharsets.UTF_8));
        }
        byte[][] values = list.toArray(new byte[0][]);
        byte[] raw = encodeRawDeltaByteArray(128, 4, values, null, null, 0);

        for (boolean direct : new boolean[] { false, true }) {
            ByteBuffer buf = direct ? wrapDirectWithOffset(raw, 7, 9) : wrapHeapWithOffset(raw, 13, 5, 11);
            int origPos = buf.position();
            int origLim = buf.limit();
            DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder();
            assertTrue(dec.init(buf, values.length, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE));
            assertEquals(origPos, buf.position());
            assertEquals(origLim, buf.limit());

            // Simulate constant-run scratch drop followed by growing reallocations.
            int idx = 0;
            int[] batchSizes = { 3, 3, 1, 2, 5, 7, 15 };
            for (int bs : batchSizes) {
                int[] ends = new int[bs];
                int bytes = (int) dec.payloadBytes(bs);
                byte[] scratch = new byte[bytes + 16];
                dec.copyPayloads(scratch, 8, ends, bs);
                int start = 8;
                for (int i = 0; i < bs; i++) {
                    byte[] actual = Arrays.copyOfRange(scratch, start, 8 + ends[i]);
                    assertArrayEquals("direct=" + direct + " idx=" + (idx + i), values[idx + i], actual);
                    start = 8 + ends[i];
                }
                // Poison caller buffer to prove prevBytes never aliases caller storage.
                Arrays.fill(scratch, (byte) 0x7E);
                idx += bs;
            }
            assertEquals(values.length, idx);
        }

        // End-to-end PageColumnReader across small batches hitting constant -> flat -> reserve reallocation.
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, values.length, 0, BytesInput.empty(), raw)) {
            List<Block> blocks = new ArrayList<>();
            BlockFactory factory = newFactory();
            try {
                blocks.add(pcr.readBatch(4, factory)); // all constant
                blocks.add(pcr.readBatch(6, factory)); // 2 constant + 4 growing (commitAfterConstantRun)
                blocks.add(pcr.readBatch(26, factory)); // flat continuation
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertThat(((BytesRefBlock) blocks.get(1)).asVector(), instanceOf(DirectBytesRefVector.class));
                assertThat(((BytesRefBlock) blocks.get(2)).asVector(), instanceOf(DirectBytesRefVector.class));
                assertBlocksBytes(blocks, values);
            } finally {
                blocks.forEach(Block::close);
            }
        }
    }

    /** Case 8: skip() mid-chain, cross-batch, fast prefixLen==0 skip, and page boundary reset. */
    public void testSkipPatternsAndPageBoundaryReset() throws IOException {
        byte[][] page0 = utf8Array(
            "prefix-aaa",
            "prefix-aab",
            "prefix-aac",
            "prefix-aad",
            "reset-0",
            "reset-1",
            "prefix-xyz",
            "prefix-xyzw"
        );
        byte[][] page1 = utf8Array("new-page-0", "new-page-1", "new-page-2");
        byte[] p0 = encodeRawDeltaByteArray(128, 4, page0, null, null, 0);
        byte[] p1 = encodeRawDeltaByteArray(128, 4, page1, null, null, 0);

        // Direct decoder skip checks.
        DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder();
        assertTrue(dec.init(ByteBuffer.wrap(p0), page0.length, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE));
        dec.skip(2); // mid-chain skip -> next value "prefix-aac" has prefixLen > 0
        assertArrayEquals(page0[2], readAllFromDecoder(dec, 1)[0]);
        dec.skip(1); // fast skip: next value "reset-0" has prefixLen == 0
        assertArrayEquals(page0[4], readAllFromDecoder(dec, 1)[0]);
        dec.skip(3); // skip to exact end
        assertEquals(0, dec.remaining());

        // PageColumnReader skip across page remainder (finishCurrentPageRemainder -> new page resets prevLen = 0).
        List<DataPage> pages = List.of(
            DataPageV2.uncompressed(
                page0.length,
                0,
                page0.length,
                BytesInput.empty(),
                BytesInput.empty(),
                Encoding.DELTA_BYTE_ARRAY,
                BytesInput.from(p0),
                new BinaryStatistics()
            ),
            DataPageV2.uncompressed(
                page1.length,
                0,
                page1.length,
                BytesInput.empty(),
                BytesInput.empty(),
                Encoding.DELTA_BYTE_ARRAY,
                BytesInput.from(p1),
                new BinaryStatistics()
            )
        );
        try (PageColumnReader pcr = multiPageReader(REQ_DESC, REQ_INFO, pages, page0.length + page1.length)) {
            BlockFactory factory = newFactory();
            try (Block b0 = pcr.readBatch(2, factory)) {
                assertBlockBytes(b0, Arrays.copyOfRange(page0, 0, 2));
            }
            pcr.skipRows(7); // skips remainder of page0 (6 rows) + first row of page1
            try (Block b1 = pcr.readBatch(2, factory)) {
                assertBlockBytes(b1, Arrays.copyOfRange(page1, 1, 3));
            }
        }
    }

    /** Case 9: Optional column with nulls interleaved inside a shared prefix chain (V1, V2, and all-null page). */
    public void testOptionalColumnWithNullsInSharedPrefixChain() throws IOException {
        String[] rows = { "http://ex/a", null, "http://ex/ab", "http://ex/abc", null, null, "http://ex/abd", "http://other", null };
        List<byte[]> nonNullList = new ArrayList<>();
        int[] defLevels = new int[rows.length];
        int nullCount = 0;
        for (int i = 0; i < rows.length; i++) {
            if (rows[i] == null) {
                defLevels[i] = 0;
                nullCount++;
            } else {
                defLevels[i] = 1;
                nonNullList.add(rows[i].getBytes(StandardCharsets.UTF_8));
            }
        }
        byte[][] nonNull = nonNullList.toArray(new byte[0][]);
        byte[] valueBytes = encodeRawDeltaByteArray(128, 4, nonNull, null, null, 0);
        byte[] defRaw = encodeDefLevelsRle(defLevels);
        byte[] defV1 = concat(int32Le(defRaw.length), defRaw);

        // V2 with tiny maxPrimitiveArraySize forces sub-chunking across interleaved nulls.
        CountingBreaker tinyBreaker = new CountingBreaker();
        BlockFactory tiny = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, tinyBreaker.service()))
            .breaker(tinyBreaker)
            .maxPrimitiveArraySize(64)
            .build();
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, rows.length, nullCount, BytesInput.from(defRaw), valueBytes)) {
            try (Block block = pcr.readBatch(rows.length, tiny)) {
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertOptionalBlock(block, rows);
            }
        }

        // V1 page.
        DataPageV1 v1 = new DataPageV1(
            BytesInput.from(concat(defV1, valueBytes)),
            rows.length,
            defV1.length + valueBytes.length,
            new BinaryStatistics(),
            Encoding.RLE,
            Encoding.RLE,
            Encoding.DELTA_BYTE_ARRAY
        );
        try (PageColumnReader pcr = multiPageReader(OPT_DESC, OPT_INFO, List.of(v1), rows.length)) {
            try (Block block = pcr.readBatch(rows.length, newFactory())) {
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertOptionalBlock(block, rows);
            }
        }

        // All-null optional page with empty value bytes.
        int[] allZeroDefs = new int[5];
        byte[] allNullDef = encodeDefLevelsRle(allZeroDefs);
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, 5, 5, BytesInput.from(allNullDef), new byte[0])) {
            try (Block block = pcr.readBatch(5, newFactory())) {
                assertEquals(5, block.getPositionCount());
                for (int i = 0; i < 5; i++) {
                    assertTrue(block.isNull(i));
                }
            }
        }
    }

    /** Case 10: UTF-8 multibyte code point split across prefix/suffix and invalid sequence created by concatenation. */
    public void testUtf8SplitAndConcatenationInvalidation() throws IOException {
        // 'é' is 0xC3 0xA9; prefix holds 0xC3 and suffix holds 0xA9 (valid after concat, invalid alone).
        // Next value keeps prefix 0xC3 and appends 0x41 ('A') -> invalid sequence created by concat!
        byte[][] values = new byte[][] {
            new byte[] { 'a', (byte) 0xC3, (byte) 0xA9 }, // "aé"
            new byte[] { 'a', (byte) 0xC3, 'A' }, // invalid UTF-8 after prefix reuse
            new byte[] { 'a', (byte) 0xC3, (byte) 0xA9, '!' } // valid again
        };
        byte[] pageBytes = encodeRawDeltaByteArray(128, 4, values, null, null, 0);

        byte[][] expectedSanitized = new byte[values.length][];
        for (int i = 0; i < values.length; i++) {
            BytesRef s = Utf8Sanitizer.sanitize(new BytesRef(values[i]));
            expectedSanitized[i] = Arrays.copyOfRange(s.bytes, s.offset, s.offset + s.length);
        }

        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, values.length, 0, BytesInput.empty(), pageBytes)) {
            try (Block block = pcr.readBatch(values.length, newFactory())) {
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertBlockBytes(block, expectedSanitized);
            }
        }

        // Valid-only split multibyte stays on DirectBytesRefVector fast path.
        byte[][] validSplit = new byte[][] {
            new byte[] { (byte) 0xE2, (byte) 0x82, (byte) 0xAC }, // "€"
            new byte[] { (byte) 0xE2, (byte) 0x82, (byte) 0xAC, '1' },
            new byte[] { (byte) 0xE2, (byte) 0x82, (byte) 0xAC, '2' } };
        byte[] validBytes = encodeRawDeltaByteArray(128, 4, validSplit, null, null, 0);
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, validSplit.length, 0, BytesInput.empty(), validBytes)) {
            try (Block block = pcr.readBatch(validSplit.length, newFactory())) {
                assertThat(((BytesRefBlock) block).asVector(), instanceOf(DirectBytesRefVector.class));
                assertBlockBytes(block, validSplit);
            }
        }
    }

    /** Case 11: Corrupt streams throw ParquetDecodingException (never AIOOBE / NegativeArraySizeException). */
    public void testCorruptStreamsThrowParquetDecodingException() throws IOException {
        DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder();
        byte[][] valid = utf8Array("foo", "foobar", "baz");
        byte[] good = encodeRawDeltaByteArray(128, 4, valid, null, null, 0);

        // Truncated varint / widths / body / suffix at every strict prefix length.
        for (int len = 1; len < good.length; len++) {
            byte[] truncated = Arrays.copyOf(good, len);
            expectThrows(
                ParquetDecodingException.class,
                () -> dec.init(ByteBuffer.wrap(truncated), valid.length, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE)
            );
        }

        // Negative prefix length.
        byte[] negPrefix = concat(
            encodeDeltaInt32Stream(128, 4, new int[] { -1 }, new int[0]),
            encodeDeltaInt32Stream(128, 4, new int[] { 1 }, new int[0]),
            new byte[] { 'a' }
        );
        expectThrows(
            ParquetDecodingException.class,
            () -> dec.init(ByteBuffer.wrap(negPrefix), 1, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE)
        );

        // Negative suffix length.
        byte[] negSuffix = concat(
            encodeDeltaInt32Stream(128, 4, new int[] { 0 }, new int[0]),
            encodeDeltaInt32Stream(128, 4, new int[] { -3 }, new int[0])
        );
        expectThrows(
            ParquetDecodingException.class,
            () -> dec.init(ByteBuffer.wrap(negSuffix), 1, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE)
        );

        // prefixLen > prevLen.
        byte[] prefixExceedsPrev = concat(
            encodeDeltaInt32Stream(128, 4, new int[] { 0, 5 }, new int[0]),
            encodeDeltaInt32Stream(128, 4, new int[] { 2, 1 }, new int[0]),
            "abc".getBytes(StandardCharsets.UTF_8)
        );
        expectThrows(
            ParquetDecodingException.class,
            () -> dec.init(ByteBuffer.wrap(prefixExceedsPrev), 2, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE)
        );

        // prefixCount != suffixCount.
        byte[] countMismatch = concat(
            encodeDeltaInt32Stream(128, 4, new int[] { 0, 1 }, new int[0]),
            encodeDeltaInt32Stream(128, 4, new int[] { 2 }, new int[0]),
            "ab".getBytes(StandardCharsets.UTF_8)
        );
        expectThrows(
            ParquetDecodingException.class,
            () -> dec.init(ByteBuffer.wrap(countMismatch), 2, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE)
        );

        // sum(suffixLen) > remaining suffix bytes.
        byte[] suffixOverflow = concat(
            encodeDeltaInt32Stream(128, 4, new int[] { 0, 0 }, new int[0]),
            encodeDeltaInt32Stream(128, 4, new int[] { 3, 4 }, new int[0]),
            "abcdef".getBytes(StandardCharsets.UTF_8)
        );
        expectThrows(
            ParquetDecodingException.class,
            () -> dec.init(ByteBuffer.wrap(suffixOverflow), 2, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE)
        );

        // Invalid bitWidth > 64 in a needed mini-block.
        byte[] badBw = encodeCustomSingleBlockDeltaStream(128, 4, 4, 0L, 0L, 65, new long[8]);
        expectThrows(
            ParquetDecodingException.class,
            () -> dec.init(ByteBuffer.wrap(badBw), 4, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE)
        );

        // miniBlockSize % 8 != 0.
        ByteArrayOutputStream badCfg = new ByteArrayOutputStream();
        BytesUtils.writeUnsignedVarInt(12, badCfg);
        BytesUtils.writeUnsignedVarInt(2, badCfg);
        expectThrows(
            ParquetDecodingException.class,
            () -> dec.init(ByteBuffer.wrap(badCfg.toByteArray()), 1, true, "s", ParquetDecodeBudget.NOOP, NoopCircuitBreaker.INSTANCE)
        );
    }

    /** FLBA stays on FALLBACK (out of scope for native DELTA_BA decoder). */
    public void testFixedLenByteArrayStaysOnFallback() throws IOException {
        PrimitiveType flba = Types.required(FIXED_LEN_BYTE_ARRAY).length(4).named("f");
        ColumnDescriptor flbaDesc = new ColumnDescriptor(new String[] { "f" }, flba, 0, 0);
        ColumnInfo flbaInfo = new ColumnInfo(flbaDesc, FIXED_LEN_BYTE_ARRAY, DataType.KEYWORD, 0, 0, null);
        byte[][] vals = utf8Array("abcd", "abce", "wxyz");
        byte[] bytes = encodeRawDeltaByteArray(128, 4, vals, null, null, 0);
        try (PageColumnReader pcr = singleV2Reader(flbaDesc, flbaInfo, vals.length, 0, BytesInput.empty(), bytes)) {
            try (Block block = pcr.readBatch(vals.length, newFactory())) {
                assertEquals(PageColumnReader.ActiveDecoder.FALLBACK, pcr.activeDecoderForTest());
                assertNotNull(pcr.fallbackReaderForTest());
                assertBlockBytes(block, vals);
            }
        }
    }

    /** Case 12: Randomized parity fuzz against parquet-mr's DeltaByteArrayReader across V1/V2, skips, block sizes, and invalid UTF-8. */
    public void testRandomizedParityFuzzAgainstParquetMr() throws IOException {
        Random rnd = random();
        int[][] configs = { { 128, 4 }, { 64, 2 }, { 24, 3 }, { 16, 1 }, { 32, 4 } };
        for (int iter = 0; iter < 40; iter++) {
            int[] cfg = configs[rnd.nextInt(configs.length)];
            int count = rnd.nextInt(180) + 1;
            byte[][] values = new byte[count][];
            byte[] prev = new byte[0];
            for (int i = 0; i < count; i++) {
                int choice = rnd.nextInt(10);
                if (choice == 0) {
                    values[i] = new byte[0];
                } else if (choice <= 4 && prev.length > 0) {
                    int p = rnd.nextInt(prev.length + 1);
                    int s = rnd.nextInt(12);
                    byte[] cur = Arrays.copyOf(prev, p + s);
                    for (int j = 0; j < s; j++) {
                        cur[p + j] = rnd.nextInt(12) == 0 ? (byte) (0x80 + rnd.nextInt(128)) : (byte) ('a' + rnd.nextInt(26));
                    }
                    values[i] = cur;
                } else {
                    int len = rnd.nextInt(20);
                    byte[] cur = new byte[len];
                    for (int j = 0; j < len; j++) {
                        cur[j] = rnd.nextInt(15) == 0 ? (byte) (0x80 + rnd.nextInt(128)) : (byte) ('a' + rnd.nextInt(26));
                    }
                    values[i] = cur;
                }
                prev = values[i];
            }
            byte[] pageBytes = encodeRawDeltaByteArray(cfg[0], cfg[1], values, null, null, 0);
            byte[][] mr = decodeWithParquetMr(pageBytes, count);
            assertByteArraysEqual(values, mr);

            boolean v1 = rnd.nextBoolean();
            byte[][] expectedSanitized = new byte[count][];
            for (int i = 0; i < count; i++) {
                BytesRef s = Utf8Sanitizer.sanitize(new BytesRef(values[i]));
                expectedSanitized[i] = Arrays.copyOfRange(s.bytes, s.offset, s.offset + s.length);
            }

            DataPage page = v1
                ? new DataPageV1(
                    BytesInput.from(pageBytes),
                    count,
                    pageBytes.length,
                    new BinaryStatistics(),
                    Encoding.RLE,
                    Encoding.RLE,
                    Encoding.DELTA_BYTE_ARRAY
                )
                : DataPageV2.uncompressed(
                    count,
                    0,
                    count,
                    BytesInput.empty(),
                    BytesInput.empty(),
                    Encoding.DELTA_BYTE_ARRAY,
                    BytesInput.from(pageBytes),
                    new BinaryStatistics()
                );

            boolean expectNative = (cfg[0] & (cfg[0] - 1)) == 0;
            try (PageColumnReader pcr = multiPageReader(REQ_DESC, REQ_INFO, List.of(page), count)) {
                BlockFactory factory = newFactory();
                int pos = 0;
                while (pos < count) {
                    if (rnd.nextInt(4) == 0 && count - pos > 1) {
                        int skip = 1 + rnd.nextInt(Math.min(17, count - pos));
                        pcr.skipRows(skip);
                        pos += skip;
                    } else {
                        int take = 1 + rnd.nextInt(Math.min(31, count - pos));
                        try (Block block = pcr.readBatch(take, factory)) {
                            assertEquals(
                                expectNative ? PageColumnReader.ActiveDecoder.DELTA_BA : PageColumnReader.ActiveDecoder.FALLBACK,
                                pcr.activeDecoderForTest()
                            );
                            assertBlockBytes(block, Arrays.copyOfRange(expectedSanitized, pos, pos + take));
                        }
                        pos += take;
                    }
                }
            }
        }
    }

    /** P2: Optional page whose definition levels request more non-nulls than encoded throws ParquetDecodingException. */
    public void testMalformedOptionalCardinalityThrowsParquetDecodingException() throws IOException {
        byte[][] onlyTwo = utf8Array("alpha", "beta");
        byte[] valueBytes = encodeRawDeltaByteArray(128, 4, onlyTwo, null, null, 0);
        // Def levels encode 4 non-nulls even though the DELTA_BYTE_ARRAY stream only holds 2 values.
        int[] defLevels = { 1, 0, 1, 1, 1 };
        byte[] defRaw = encodeDefLevelsRle(defLevels);
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, defLevels.length, 1, BytesInput.from(defRaw), valueBytes)) {
            expectThrows(ParquetDecodingException.class, () -> pcr.readBatch(defLevels.length, newFactory()));
        }

        // Also verify empty value stream with non-zero def-level non-nulls fails with ParquetDecodingException.
        int[] oneNonNull = { 0, 1, 0 };
        byte[] oneNonNullDef = encodeDefLevelsRle(oneNonNull);
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, oneNonNull.length, 2, BytesInput.from(oneNonNullDef), new byte[0])) {
            expectThrows(ParquetDecodingException.class, () -> pcr.readBatch(oneNonNull.length, newFactory()));
        }
    }

    /** P2: Length headers are validated before allocation and length/prevBytes growth are admitted by CircuitBreaker. */
    public void testLengthStreamBoundsAndBreakerAdmissionBeforeAllocation() throws IOException {
        // Header claims valueCount = 1_000_000 > maxValueCount = 10; rejected BEFORE touching breaker.
        ByteArrayOutputStream hugeHeader = new ByteArrayOutputStream();
        BytesUtils.writeUnsignedVarInt(128, hugeHeader);
        BytesUtils.writeUnsignedVarInt(4, hugeHeader);
        BytesUtils.writeUnsignedVarInt(1_000_000, hugeHeader);
        BytesUtils.writeZigZagVarLong(0L, hugeHeader);
        LimitBreaker zeroBreaker = new LimitBreaker(0L);
        try (DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder()) {
            expectThrows(
                ParquetDecodingException.class,
                () -> dec.init(ByteBuffer.wrap(hugeHeader.toByteArray()), 10, false, "s", ParquetDecodeBudget.NOOP, zeroBreaker)
            );
        }
        assertEquals(0L, zeroBreaker.getUsed());

        // Header claims valueCount = 10_000 (<= maxValueCount) but body is truncated; rejected BEFORE touching breaker.
        ByteArrayOutputStream truncatedBody = new ByteArrayOutputStream();
        BytesUtils.writeUnsignedVarInt(128, truncatedBody);
        BytesUtils.writeUnsignedVarInt(4, truncatedBody);
        BytesUtils.writeUnsignedVarInt(10_000, truncatedBody);
        BytesUtils.writeZigZagVarLong(0L, truncatedBody);
        try (DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder()) {
            expectThrows(
                ParquetDecodingException.class,
                () -> dec.init(ByteBuffer.wrap(truncatedBody.toByteArray()), 10_000, false, "s", ParquetDecodeBudget.NOOP, zeroBreaker)
            );
        }
        assertEquals(0L, zeroBreaker.getUsed());

        // Valid stream rejected BEFORE allocating length arrays when breaker cannot admit prefix/suffix int[].
        byte[][] values = utf8Array("abcdefghij", "abcdefghik", "abcdefghil", "abcdefghim", "abcdefghin", "abcdefghio");
        byte[] pageBytes = encodeRawDeltaByteArray(128, 4, values, null, null, 0);
        LimitBreaker tinyForLengths = new LimitBreaker((values.length * (long) Integer.BYTES) - 1);
        try (DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder()) {
            expectThrows(
                CircuitBreakingException.class,
                () -> dec.init(ByteBuffer.wrap(pageBytes), values.length, true, "s", ParquetDecodeBudget.NOOP, tinyForLengths)
            );
        }
        assertEquals(0L, tinyForLengths.getUsed());

        // Valid stream fits length arrays (2 * 6 * 4 = 48 bytes) but rejects prevBytes growth on skip() BEFORE allocation.
        LimitBreaker tightForPrev = new LimitBreaker(2L * values.length * Integer.BYTES + 2);
        try (DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder()) {
            assertTrue(dec.init(ByteBuffer.wrap(pageBytes), values.length, true, "s", ParquetDecodeBudget.NOOP, tightForPrev));
            int beforeCursor = dec.cursor();
            expectThrows(CircuitBreakingException.class, () -> dec.skip(2));
            assertEquals(beforeCursor, dec.cursor());
        }
        assertEquals(0L, tightForPrev.getUsed());
    }

    /** P2(a): Dictionary-to-delta transition routes through bounded append path (no untracked per-value arrays). */
    public void testDictionaryToDeltaAmplificationBoundary() throws IOException {
        byte[] dictEntry = "dict-prefix".getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream dictBuf = new ByteArrayOutputStream();
        dictBuf.write(int32Le(dictEntry.length));
        dictBuf.write(dictEntry);
        DictionaryPage dictPage = new DictionaryPage(BytesInput.from(dictBuf.toByteArray()), 1, Encoding.PLAIN_DICTIONARY);

        int dictRows = 4;
        byte[] dictIds = encodeDictionaryIds(dictRows);

        byte[] seed = new byte[4096];
        Arrays.fill(seed, (byte) 'z');
        int deltaRows = 64;
        byte[][] deltaValues = new byte[deltaRows][];
        for (int i = 0; i < deltaRows; i++) {
            deltaValues[i] = Arrays.copyOf(seed, seed.length);
            deltaValues[i][seed.length - 1] = (byte) ('a' + (i % 26));
        }
        byte[] deltaBytes = encodeRawDeltaByteArray(128, 4, deltaValues, null, null, 0);

        for (boolean optional : new boolean[] { false, true }) {
            ColumnDescriptor desc = optional ? OPT_DESC : REQ_DESC;
            ColumnInfo info = optional ? OPT_INFO : REQ_INFO;
            byte[] dictDef = optional ? encodeDefLevelsRle(new int[] { 1, 0, 1, 1 }) : new byte[0];
            int[] deltaDefs = new int[deltaRows];
            Arrays.fill(deltaDefs, 1);
            byte[] deltaDef = optional ? encodeDefLevelsRle(deltaDefs) : new byte[0];
            int total = dictRows + deltaRows;

            List<DataPage> pages = List.of(
                DataPageV2.uncompressed(
                    dictRows,
                    optional ? 1 : 0,
                    dictRows,
                    BytesInput.empty(),
                    BytesInput.from(dictDef),
                    Encoding.RLE_DICTIONARY,
                    BytesInput.from(dictIds),
                    new BinaryStatistics()
                ),
                DataPageV2.uncompressed(
                    deltaRows,
                    0,
                    deltaRows,
                    BytesInput.empty(),
                    BytesInput.from(deltaDef),
                    Encoding.DELTA_BYTE_ARRAY,
                    BytesInput.from(deltaBytes),
                    new BinaryStatistics()
                )
            );

            // Tight breaker trips cleanly during dictionary-to-delta finishMaterializedFallback().
            LimitBreaker tight = new LimitBreaker(64L * 1024L);
            BlockFactory tightFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, tight.service()))
                .breaker(tight)
                .build();
            try (PageColumnReader pcr = multiPageReader(desc, info, pages, dictPage, total)) {
                expectThrows(CircuitBreakingException.class, () -> pcr.readBatch(total, tightFactory));
            }
            assertEquals(0L, tight.getUsed());

            // Generous breaker with tiny maxPrimitiveArraySize succeeds via bounded append chunks.
            CountingBreaker okBreaker = new CountingBreaker();
            BlockFactory okFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, okBreaker.service()))
                .breaker(okBreaker)
                .maxPrimitiveArraySize(12 * 1024)
                .build();
            try (PageColumnReader pcr = multiPageReader(desc, info, pages, dictPage, total)) {
                try (Block block = pcr.readBatch(total, okFactory)) {
                    assertEquals(total, block.getPositionCount());
                    BytesRefBlock brb = (BytesRefBlock) block;
                    BytesRef scratch = new BytesRef();
                    for (int i = 0; i < dictRows; i++) {
                        if (optional && i == 1) {
                            assertTrue(brb.isNull(i));
                        } else {
                            assertFalse(brb.isNull(i));
                            brb.getBytesRef(i, scratch);
                            assertEquals("dict-prefix", scratch.utf8ToString());
                        }
                    }
                    for (int i = 0; i < deltaRows; i++) {
                        assertFalse(brb.isNull(dictRows + i));
                        brb.getBytesRef(dictRows + i, scratch);
                        assertArrayEquals(
                            deltaValues[i],
                            Arrays.copyOfRange(scratch.bytes, scratch.offset, scratch.offset + scratch.length)
                        );
                    }
                }
            }
            assertEquals(0L, okBreaker.used());
        }
    }

    /** P2(b): Batch logical sum exceeding Integer.MAX_VALUE stays in long arithmetic and trips breaker cleanly. */
    public void testBatchSumIntOverflow() throws IOException {
        int count = 2200;
        int len = 1_000_000;
        int[] prefixes = new int[count];
        int[] suffixes = new int[count];
        Arrays.fill(prefixes, len);
        prefixes[0] = 0;
        suffixes[0] = len;
        byte[] payload = new byte[len];
        Arrays.fill(payload, (byte) 'x');
        byte[] pageBytes = concat(
            encodeDeltaInt32Stream(128, 4, prefixes, new int[0]),
            encodeDeltaInt32Stream(128, 4, suffixes, new int[0]),
            payload
        );

        long expectedTotal = (long) count * len;
        assertTrue(expectedTotal > Integer.MAX_VALUE);

        CountingBreaker decBreaker = new CountingBreaker();
        try (DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder()) {
            assertTrue(dec.init(ByteBuffer.wrap(pageBytes), count, true, "s", ParquetDecodeBudget.NOOP, decBreaker));
            assertEquals(expectedTotal, dec.payloadBytes(count));
            assertTrue(dec.maxFittingCount(count, Integer.MAX_VALUE) < count);
        }
        assertEquals(0L, decBreaker.used());

        LimitBreaker tight = new LimitBreaker(64L * 1024L * 1024L);
        BlockFactory tightFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, tight.service()))
            .breaker(tight)
            .build();
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, count, 0, BytesInput.empty(), pageBytes)) {
            expectThrows(CircuitBreakingException.class, () -> pcr.readBatch(count, tightFactory));
        }
        assertEquals(0L, tight.getUsed());
    }

    /** P2(c): Two-phase PrefetchedPageReader with RowRanges skips pages and mid-page rows cleanly with zero breaker leak. */
    public void testTwoPhasePrefetchAndSurvivorSkipPath() throws IOException {
        byte[][] page0 = utf8Array("p0-a", "p0-ab", "p0-abc", "p0-abcd", "p0-abcde", "p0-abcdef", "p0-end", "p0-end2");
        byte[][] page1 = utf8Array("p1-skip-0", "p1-skip-1", "p1-skip-2", "p1-skip-3", "p1-skip-4", "p1-skip-5");
        byte[][] page2 = utf8Array("p2-0", "p2-01", "p2-012", "p2-0123", "p2-01234", "p2-012345");
        byte[] b0 = encodeRawDeltaByteArray(128, 4, page0, null, null, 0);
        byte[] b1 = encodeRawDeltaByteArray(128, 4, page1, null, null, 0);
        byte[] b2 = encodeRawDeltaByteArray(128, 4, page2, null, null, 0);
        int totalRows = page0.length + page1.length + page2.length;

        List<PrefetchedPageReader.CompressedPage> compressed = List.of(
            new PrefetchedPageReader.CompressedPage(
                DataPageV2.uncompressed(
                    page0.length,
                    0,
                    page0.length,
                    BytesInput.empty(),
                    BytesInput.empty(),
                    Encoding.DELTA_BYTE_ARRAY,
                    BytesInput.from(b0),
                    new BinaryStatistics()
                ),
                0L
            ),
            new PrefetchedPageReader.CompressedPage(
                DataPageV2.uncompressed(
                    page1.length,
                    0,
                    page1.length,
                    BytesInput.empty(),
                    BytesInput.empty(),
                    Encoding.DELTA_BYTE_ARRAY,
                    BytesInput.from(b1),
                    new BinaryStatistics()
                ),
                page0.length
            ),
            new PrefetchedPageReader.CompressedPage(
                DataPageV2.uncompressed(
                    page2.length,
                    0,
                    page2.length,
                    BytesInput.empty(),
                    BytesInput.empty(),
                    Encoding.DELTA_BYTE_ARRAY,
                    BytesInput.from(b2),
                    new BinaryStatistics()
                ),
                page0.length + page1.length
            )
        );

        // RowRanges selects [2, 5) in page0 and [16, 19) in page2, skipping all of page1.
        RowRanges ranges = RowRanges.ofSorted(new long[] { 2L, 16L }, new long[] { 5L, 19L }, totalRows);
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory factory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker.service()))
            .breaker(breaker)
            .build();
        BytesInputDecompressor decomp = new PlainCompressionCodecFactory().getDecompressor(CompressionCodecName.UNCOMPRESSED);
        byte[][] expected = new byte[][] { page0[2], page0[3], page0[4], page2[2], page2[3], page2[4] };
        try (
            PrefetchedPageReader pr = new PrefetchedPageReader(decomp, breaker, compressed, null, totalRows);
            PageColumnReader pcr = new PageColumnReader(pr, REQ_DESC, REQ_INFO, ranges)
        ) {
            List<Block> blocks = new ArrayList<>();
            try {
                pcr.skipRows(2); // mid-page entry into page0
                blocks.add(pcr.readBatch(2, factory)); // page0[2..3]
                blocks.add(pcr.readBatch(1, factory)); // page0[4]
                pcr.skipRows(11); // skips page0[5..7] (3) + all of page1 (6) + page2[0..1] (2)
                blocks.add(pcr.readBatch(3, factory)); // page2[2..4]
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertBlocksBytes(blocks, expected);
            } finally {
                blocks.forEach(Block::close);
            }
        }
        assertEquals(0L, breaker.used());
    }

    /** P3: When offsets alone exceed maxPrimitiveArraySize, empty strings must NOT commit to DirectBytesRefVector. */
    public void testOptionalFlatCapOffsetsExceedMaxBytes() throws IOException {
        int count = 16;
        byte[][] empties = new byte[count][0];
        byte[] valueBytes = encodeRawDeltaByteArray(128, 4, empties, null, null, 0);
        int[] defLevels = new int[count];
        Arrays.fill(defLevels, 1);
        byte[] defRaw = encodeDefLevelsRle(defLevels);

        // (16 + 1) * 4 = 68 bytes for offsets > maxPrimitiveArraySize = 32.
        CountingBreaker reqBreaker = new CountingBreaker();
        BlockFactory reqFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, reqBreaker.service()))
            .breaker(reqBreaker)
            .maxPrimitiveArraySize(32)
            .build();
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, count, 0, BytesInput.empty(), valueBytes)) {
            try (Block block = pcr.readBatch(count, reqFactory)) {
                assertFalse(((BytesRefBlock) block).asVector() instanceof DirectBytesRefVector);
                assertBlockBytes(block, empties);
            }
        }
        assertEquals(0L, reqBreaker.used());

        CountingBreaker optBreaker = new CountingBreaker();
        BlockFactory optFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, optBreaker.service()))
            .breaker(optBreaker)
            .maxPrimitiveArraySize(32)
            .build();
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, count, 0, BytesInput.from(defRaw), valueBytes)) {
            try (Block block = pcr.readBatch(count, optFactory)) {
                assertFalse(((BytesRefBlock) block).asVector() instanceof DirectBytesRefVector);
                assertBlockBytes(block, empties);
            }
        }
        assertEquals(0L, optBreaker.used());
    }

    /** P2 (Sol R2 #1): List-child preload (positionsLeftInPage) admits DeltaByteArrayDecoder scratch before readBatch. */
    public void testListChildPreloadAdmitsBreakerBeforeReadBatch() throws IOException {
        PrimitiveType listLeaf = Types.optional(BINARY).as(LogicalTypeAnnotation.stringType()).named("s");
        ColumnDescriptor childDesc = new ColumnDescriptor(new String[] { "items", "s" }, listLeaf, 1, 2);
        ColumnInfo childInfo = new ColumnInfo(childDesc, BINARY, DataType.KEYWORD, 1, 2, LogicalTypeAnnotation.stringType());

        byte[][] values = utf8Array("list-000", "list-001", "list-002", "list-003", "list-004", "list-005", "list-006", "list-007");
        byte[] valueBytes = encodeRawDeltaByteArray(128, 4, values, null, null, 0);
        int[] repLevels = new int[values.length];
        int[] defLevels = new int[values.length];
        Arrays.fill(defLevels, 2);
        byte[] repRaw = encodeLevelsRle(repLevels, 1);
        byte[] defRaw = encodeLevelsRle(defLevels, 2);
        DataPageV2 page = DataPageV2.uncompressed(
            values.length,
            0,
            values.length,
            BytesInput.from(repRaw),
            BytesInput.from(defRaw),
            Encoding.DELTA_BYTE_ARRAY,
            BytesInput.from(valueBytes),
            new BinaryStatistics()
        );
        PageReader pageReader = new PageReader() {
            private boolean sent;

            @Override
            public DictionaryPage readDictionaryPage() {
                return null;
            }

            @Override
            public long getTotalValueCount() {
                return values.length;
            }

            @Override
            public DataPage readPage() {
                if (sent) {
                    return null;
                }
                sent = true;
                return page;
            }
        };

        // Tight breaker rejects length-table allocation during positionsLeftInPage() preload (before any readBatch).
        LimitBreaker tight = new LimitBreaker(values.length * (long) Integer.BYTES - 1L);
        try (PageColumnReader pcr = PageColumnReader.ofListChild(pageReader, childDesc, childInfo, "items.s", null, null, tight)) {
            expectThrows(CircuitBreakingException.class, pcr::positionsLeftInPage);
        }
        assertEquals(0L, tight.getUsed());

        // Generous breaker observes non-zero charge immediately after positionsLeftInPage() and releases to 0 on close.
        PageReader pageReader2 = new PageReader() {
            private boolean sent;

            @Override
            public DictionaryPage readDictionaryPage() {
                return null;
            }

            @Override
            public long getTotalValueCount() {
                return values.length;
            }

            @Override
            public DataPage readPage() {
                if (sent) {
                    return null;
                }
                sent = true;
                return page;
            }
        };
        CountingBreaker counting = new CountingBreaker();
        try (PageColumnReader pcr = PageColumnReader.ofListChild(pageReader2, childDesc, childInfo, "items.s", null, null, counting)) {
            assertEquals(values.length, pcr.positionsLeftInPage());
            assertTrue("expected delta length scratch to be charged during preload", counting.used() > 0L);
        }
        assertEquals(0L, counting.used());
    }

    /** P2 (Sol R2 #2a): Complete headers with truncated packed mini-block body fail BEFORE breaker admission or int[] allocation. */
    public void testTruncatedMiniblockBodyRejectedBeforeLengthAllocation() throws IOException {
        // blockSize=128, miniBlockNum=4 (miniBlockSize=32), valueCount=10 -> 1 block needing miniBlock 0 only.
        // Header + widths are complete; miniBlock 0 claims bitWidth=8 (32 body bytes), but only 10 bytes follow.
        ByteArrayOutputStream truncated = new ByteArrayOutputStream();
        BytesUtils.writeUnsignedVarInt(128, truncated);
        BytesUtils.writeUnsignedVarInt(4, truncated);
        BytesUtils.writeUnsignedVarInt(10, truncated);
        BytesUtils.writeZigZagVarLong(0L, truncated); // firstValue
        BytesUtils.writeZigZagVarLong(0L, truncated); // minDelta
        truncated.write(8); // needed miniBlock 0 width -> requires 32 bytes
        truncated.write(0xFF); // unneeded trailing widths (must stay ignored)
        truncated.write(0xAB);
        truncated.write(0xCD);
        truncated.write(new byte[10]); // truncated body (< 32 bytes)

        LimitBreaker zeroBreaker = new LimitBreaker(0L);
        try (DeltaByteArrayDecoder dec = new DeltaByteArrayDecoder()) {
            ParquetDecodingException ex = expectThrows(
                ParquetDecodingException.class,
                () -> dec.init(ByteBuffer.wrap(truncated.toByteArray()), 10, true, "s", ParquetDecodeBudget.NOOP, zeroBreaker)
            );
            assertThat(ex.getMessage(), containsString("Truncated DELTA_BINARY_PACKED mini-block body"));
        }
        assertEquals(0L, zeroBreaker.getUsed());
    }

    /** P2 (Sol R2 #2b): Optional pages with surplus encoded values throw ParquetDecodingException at end of page. */
    public void testOptionalSurplusEncodedValuesThrowsParquetDecodingException() throws IOException {
        byte[][] fourValues = utf8Array("a", "ab", "abc", "abcd");
        byte[] valueBytes = encodeRawDeltaByteArray(128, 4, fourValues, null, null, 0);

        // Single page: 4 rows with 3 non-nulls, 1 null — stream has 1 surplus encoded value.
        int[] defLevels = { 1, 0, 1, 1 };
        byte[] defRaw = encodeDefLevelsRle(defLevels);
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, 4, 1, BytesInput.from(defRaw), valueBytes)) {
            ParquetDecodingException ex = expectThrows(ParquetDecodingException.class, () -> pcr.readBatch(4, newFactory()));
            assertThat(ex.getMessage(), containsString("surplus"));
        }

        // All-null optional page with 1 encoded value in stream.
        byte[] oneVal = encodeRawDeltaByteArray(128, 4, utf8Array("extra"), null, null, 0);
        byte[] allNullDef = encodeDefLevelsRle(new int[] { 0, 0, 0, 0 });
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, 4, 4, BytesInput.from(allNullDef), oneVal)) {
            ParquetDecodingException ex = expectThrows(ParquetDecodingException.class, () -> pcr.readBatch(4, newFactory()));
            assertThat(ex.getMessage(), containsString("surplus"));
        }

        // Remainder-skip boundary: reading first 2 rows succeeds, skipping the remaining 2 rejects the surplus value.
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, 4, 1, BytesInput.from(defRaw), valueBytes)) {
            try (Block first = pcr.readBatch(2, newFactory())) {
                assertOptionalBlock(first, new String[] { "a", null });
            }
            ParquetDecodingException ex = expectThrows(ParquetDecodingException.class, () -> pcr.skipRows(2));
            assertThat(ex.getMessage(), containsString("surplus"));
        }
    }

    /** P3 (Sol R2 #3): PageColumnReader.readSurvivors() directly across a leading gap and a skipped middle page. */
    public void testReadSurvivorsDirectlyWithLeadingGapAndSkippedPage() throws IOException {
        byte[][] page0 = utf8Array("p0-0", "p0-1", "p0-2", "p0-3", "p0-4", "p0-5", "p0-6", "p0-7");
        byte[][] page1 = utf8Array("p1-0", "p1-1", "p1-2", "p1-3", "p1-4", "p1-5");
        byte[][] page2 = utf8Array("p2-0", "p2-1", "p2-2", "p2-3", "p2-4", "p2-5");
        byte[] b0 = encodeRawDeltaByteArray(128, 4, page0, null, null, 0);
        byte[] b1 = encodeRawDeltaByteArray(128, 4, page1, null, null, 0);
        byte[] b2 = encodeRawDeltaByteArray(128, 4, page2, null, null, 0);
        int totalRows = page0.length + page1.length + page2.length;

        List<PrefetchedPageReader.CompressedPage> compressed = List.of(
            new PrefetchedPageReader.CompressedPage(
                DataPageV2.uncompressed(
                    page0.length,
                    0,
                    page0.length,
                    BytesInput.empty(),
                    BytesInput.empty(),
                    Encoding.DELTA_BYTE_ARRAY,
                    BytesInput.from(b0),
                    new BinaryStatistics()
                ),
                0L
            ),
            new PrefetchedPageReader.CompressedPage(
                DataPageV2.uncompressed(
                    page1.length,
                    0,
                    page1.length,
                    BytesInput.empty(),
                    BytesInput.empty(),
                    Encoding.DELTA_BYTE_ARRAY,
                    BytesInput.from(b1),
                    new BinaryStatistics()
                ),
                page0.length
            ),
            new PrefetchedPageReader.CompressedPage(
                DataPageV2.uncompressed(
                    page2.length,
                    0,
                    page2.length,
                    BytesInput.empty(),
                    BytesInput.empty(),
                    Encoding.DELTA_BYTE_ARRAY,
                    BytesInput.from(b2),
                    new BinaryStatistics()
                ),
                page0.length + page1.length
            )
        );

        int[] positions = { 3, 4, 6, 15, 18 };
        byte[][] expected = { page0[3], page0[4], page0[6], page2[1], page2[4] };
        RowRanges ranges = RowRanges.ofSorted(
            new long[] { 0L, page0.length + page1.length },
            new long[] { page0.length, totalRows },
            totalRows
        );
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory factory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker.service()))
            .breaker(breaker)
            .build();
        BytesInputDecompressor decomp = new PlainCompressionCodecFactory().getDecompressor(CompressionCodecName.UNCOMPRESSED);
        try (
            PrefetchedPageReader pr = new PrefetchedPageReader(decomp, breaker, compressed, null, totalRows);
            PageColumnReader pcr = new PageColumnReader(pr, REQ_DESC, REQ_INFO, ranges)
        ) {
            try (Block block = pcr.readSurvivors(totalRows, factory, positions, positions.length)) {
                assertFalse("expected sparse survivor skip path, not bulk decode", pcr.lastReadWasBulk());
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertBlockBytes(block, expected);
            }
        }
        assertEquals(0L, breaker.used());
    }

    // --- Helpers ---

    private static BlockFactory newFactory() {
        CountingBreaker breaker = new CountingBreaker();
        return BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker.service()))
            .breaker(breaker)
            .build();
    }

    private static PageColumnReader singleV2Reader(
        ColumnDescriptor desc,
        ColumnInfo info,
        int valueCount,
        int nullCount,
        BytesInput defLevels,
        byte[] valueBytes
    ) {
        DataPageV2 page = DataPageV2.uncompressed(
            valueCount,
            nullCount,
            valueCount,
            BytesInput.empty(),
            defLevels,
            Encoding.DELTA_BYTE_ARRAY,
            BytesInput.from(valueBytes),
            new BinaryStatistics()
        );
        return multiPageReader(desc, info, List.of(page), valueCount);
    }

    private static PageColumnReader multiPageReader(ColumnDescriptor desc, ColumnInfo info, List<DataPage> pages, long totalValues) {
        return multiPageReader(desc, info, pages, null, totalValues);
    }

    private static PageColumnReader multiPageReader(
        ColumnDescriptor desc,
        ColumnInfo info,
        List<DataPage> pages,
        DictionaryPage dictPage,
        long totalValues
    ) {
        PageReader pr = new PageReader() {
            private int idx;
            private boolean dictRead;

            @Override
            public DictionaryPage readDictionaryPage() {
                if (dictRead) {
                    return null;
                }
                dictRead = true;
                return dictPage;
            }

            @Override
            public long getTotalValueCount() {
                return totalValues;
            }

            @Override
            public DataPage readPage() {
                return idx < pages.size() ? pages.get(idx++) : null;
            }
        };
        return new PageColumnReader(pr, desc, info, RowRanges.all(totalValues));
    }

    private static byte[] encodeDictionaryIds(int count) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(1); // bitWidth = 1
        RunLengthBitPackingHybridEncoder enc = new RunLengthBitPackingHybridEncoder(1, 64, 64, HeapByteBufferAllocator.getInstance());
        for (int i = 0; i < count; i++) {
            enc.writeInt(0);
        }
        out.write(enc.toBytes().toByteArray());
        return out.toByteArray();
    }

    private static byte[][] decodeWithParquetMr(byte[] pageBytes, int count) throws IOException {
        DeltaByteArrayReader mr = new DeltaByteArrayReader();
        mr.initFromPage(count, ByteBufferInputStream.wrap(ByteBuffer.wrap(pageBytes)));
        byte[][] out = new byte[count][];
        for (int i = 0; i < count; i++) {
            out[i] = mr.readBytes().getBytes();
        }
        return out;
    }

    private static byte[][] readAllFromDecoder(DeltaByteArrayDecoder dec, int count) {
        if (count == 0) {
            return new byte[0][];
        }
        int total = (int) dec.payloadBytes(count);
        byte[] buf = new byte[total];
        int[] ends = new int[count];
        dec.copyPayloads(buf, 0, ends, count);
        byte[][] out = new byte[count][];
        int start = 0;
        for (int i = 0; i < count; i++) {
            out[i] = Arrays.copyOfRange(buf, start, ends[i]);
            start = ends[i];
        }
        return out;
    }

    private static byte[] encodeRawDeltaByteArray(
        int blockSize,
        int miniBlockNum,
        byte[][] values,
        int[] overridePrefixes,
        int[] overrideSuffixes,
        int trailingPad,
        int... trailingGarbageWidths
    ) throws IOException {
        int[] prefixes = new int[values.length];
        int[] suffixes = new int[values.length];
        ByteArrayOutputStream suffixPayload = new ByteArrayOutputStream();
        byte[] prev = new byte[0];
        for (int i = 0; i < values.length; i++) {
            int p = 0;
            int maxP = Math.min(prev.length, values[i].length);
            while (p < maxP && prev[p] == values[i][p]) {
                p++;
            }
            prefixes[i] = overridePrefixes != null ? overridePrefixes[i] : p;
            suffixes[i] = overrideSuffixes != null ? overrideSuffixes[i] : (values[i].length - p);
            suffixPayload.write(values[i], p, values[i].length - p);
            prev = values[i];
        }
        byte[] prefixStream = encodeDeltaInt32Stream(blockSize, miniBlockNum, prefixes, trailingGarbageWidths);
        byte[] suffixStream = encodeDeltaInt32Stream(blockSize, miniBlockNum, suffixes, trailingGarbageWidths);
        return concat(prefixStream, suffixStream, suffixPayload.toByteArray(), new byte[trailingPad]);
    }

    private static byte[] encodeDeltaInt32Stream(int blockSize, int miniBlockNum, int[] values, int[] trailingGarbageWidths)
        throws IOException {
        int miniBlockSize = blockSize / miniBlockNum;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BytesUtils.writeUnsignedVarInt(blockSize, out);
        BytesUtils.writeUnsignedVarInt(miniBlockNum, out);
        BytesUtils.writeUnsignedVarInt(values.length, out);
        if (values.length == 0) {
            BytesUtils.writeZigZagVarLong(0L, out);
            return out.toByteArray();
        }
        BytesUtils.writeZigZagVarLong(values[0], out);
        int idx = 1;
        while (idx < values.length) {
            int blockEnd = Math.min(values.length, idx + blockSize);
            long minDelta = Long.MAX_VALUE;
            long[] blockDeltas = new long[blockEnd - idx];
            long prev = values[idx - 1];
            for (int i = idx; i < blockEnd; i++) {
                long d = (long) values[i] - prev;
                blockDeltas[i - idx] = d;
                if (d < minDelta) {
                    minDelta = d;
                }
                prev = values[i];
            }
            BytesUtils.writeZigZagVarLong(minDelta, out);
            int neededMinis = (blockDeltas.length + miniBlockSize - 1) / miniBlockSize;
            int[] widths = new int[miniBlockNum];
            for (int m = 0; m < miniBlockNum; m++) {
                if (m < neededMinis) {
                    int mStart = m * miniBlockSize;
                    int mEnd = Math.min(blockDeltas.length, mStart + miniBlockSize);
                    long max = 0L;
                    for (int i = mStart; i < mEnd; i++) {
                        long v = blockDeltas[i] - minDelta;
                        if (v > max) {
                            max = v;
                        }
                    }
                    widths[m] = max == 0L ? 0 : (Long.SIZE - Long.numberOfLeadingZeros(max));
                } else if (trailingGarbageWidths != null && trailingGarbageWidths.length > 0) {
                    widths[m] = trailingGarbageWidths[(m - neededMinis) % trailingGarbageWidths.length];
                } else {
                    widths[m] = 0;
                }
                out.write(widths[m]);
            }
            for (int m = 0; m < neededMinis; m++) {
                int bw = widths[m];
                if (bw == 0) {
                    continue;
                }
                BytePackerForLong packer = Packer.LITTLE_ENDIAN.newBytePackerForLong(bw);
                long[] group = new long[8];
                byte[] packed = new byte[bw];
                int mStart = m * miniBlockSize;
                for (int off = 0; off < miniBlockSize; off += 8) {
                    for (int j = 0; j < 8; j++) {
                        int dIdx = mStart + off + j;
                        group[j] = dIdx < blockDeltas.length ? (blockDeltas[dIdx] - minDelta) : 0L;
                    }
                    packer.pack8Values(group, 0, packed, 0);
                    out.write(packed);
                }
            }
            idx = blockEnd;
        }
        return out.toByteArray();
    }

    private static byte[] encodeCustomSingleBlockDeltaStream(
        int blockSize,
        int miniBlockNum,
        int valueCount,
        long firstValue,
        long minDelta,
        int bitWidth,
        long[] firstMiniDeltas
    ) throws IOException {
        int miniBlockSize = blockSize / miniBlockNum;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BytesUtils.writeUnsignedVarInt(blockSize, out);
        BytesUtils.writeUnsignedVarInt(miniBlockNum, out);
        BytesUtils.writeUnsignedVarInt(valueCount, out);
        BytesUtils.writeZigZagVarLong(firstValue, out);
        BytesUtils.writeZigZagVarLong(minDelta, out);
        out.write(bitWidth);
        for (int m = 1; m < miniBlockNum; m++) {
            out.write(0);
        }
        if (bitWidth <= 64) {
            BytePackerForLong packer = Packer.LITTLE_ENDIAN.newBytePackerForLong(bitWidth);
            long[] group = new long[8];
            byte[] packed = new byte[bitWidth];
            for (int off = 0; off < miniBlockSize; off += 8) {
                for (int j = 0; j < 8; j++) {
                    int i = off + j;
                    group[j] = i < firstMiniDeltas.length ? firstMiniDeltas[i] : 0L;
                }
                packer.pack8Values(group, 0, packed, 0);
                out.write(packed);
            }
        } else {
            // Write dummy body bytes so the decoder reaches the bitWidth > 64 validation check.
            out.write(new byte[(miniBlockSize * bitWidth) / 8]);
        }
        return out.toByteArray();
    }

    private static byte[] encodeDefLevelsRle(int[] defLevels) throws IOException {
        return encodeLevelsRle(defLevels, 1);
    }

    private static byte[] encodeLevelsRle(int[] levels, int bitWidth) throws IOException {
        RunLengthBitPackingHybridEncoder enc = new RunLengthBitPackingHybridEncoder(
            bitWidth,
            64,
            64,
            HeapByteBufferAllocator.getInstance()
        );
        for (int v : levels) {
            enc.writeInt(v);
        }
        return enc.toBytes().toByteArray();
    }

    private static byte[] int32Le(int v) {
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(v).array();
    }

    private static byte[] concat(byte[]... parts) {
        int total = 0;
        for (byte[] p : parts) {
            total += p.length;
        }
        byte[] out = new byte[total];
        int pos = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, out, pos, p.length);
            pos += p.length;
        }
        return out;
    }

    private static byte[][] utf8Array(String... strings) {
        byte[][] out = new byte[strings.length][];
        for (int i = 0; i < strings.length; i++) {
            out[i] = strings[i].getBytes(StandardCharsets.UTF_8);
        }
        return out;
    }

    private static ByteBuffer wrapHeapWithOffset(byte[] src, int arrayOff, int posOff, int tailPad) {
        byte[] backing = new byte[arrayOff + posOff + src.length + tailPad];
        Arrays.fill(backing, (byte) 0x5A);
        System.arraycopy(src, 0, backing, arrayOff + posOff, src.length);
        ByteBuffer sliced = ByteBuffer.wrap(backing, arrayOff, posOff + src.length + tailPad).slice();
        sliced.position(posOff);
        sliced.limit(posOff + src.length);
        return sliced;
    }

    private static ByteBuffer wrapDirectWithOffset(byte[] src, int posOff, int tailPad) {
        ByteBuffer buf = ByteBuffer.allocateDirect(posOff + src.length + tailPad);
        for (int i = 0; i < buf.capacity(); i++) {
            buf.put(i, (byte) 0x3C);
        }
        buf.position(posOff);
        buf.put(src);
        buf.position(posOff);
        buf.limit(posOff + src.length);
        return buf;
    }

    private static void assertByteArraysEqual(byte[][] expected, byte[][] actual) {
        assertEquals(expected.length, actual.length);
        for (int i = 0; i < expected.length; i++) {
            assertArrayEquals("row " + i, expected[i], actual[i]);
        }
    }

    private static void assertBlockBytes(Block block, byte[][] expected) {
        assertEquals(expected.length, block.getPositionCount());
        BytesRefBlock brb = (BytesRefBlock) block;
        BytesRef scratch = new BytesRef();
        for (int i = 0; i < expected.length; i++) {
            assertFalse("row " + i + " null", brb.isNull(i));
            brb.getBytesRef(i, scratch);
            byte[] got = Arrays.copyOfRange(scratch.bytes, scratch.offset, scratch.offset + scratch.length);
            assertArrayEquals("row " + i, expected[i], got);
        }
    }

    private static void assertBlocksBytes(List<Block> blocks, byte[][] expected) {
        int idx = 0;
        BytesRef scratch = new BytesRef();
        for (Block block : blocks) {
            BytesRefBlock brb = (BytesRefBlock) block;
            for (int i = 0; i < brb.getPositionCount(); i++) {
                brb.getBytesRef(i, scratch);
                byte[] got = Arrays.copyOfRange(scratch.bytes, scratch.offset, scratch.offset + scratch.length);
                assertArrayEquals("row " + idx, expected[idx], got);
                idx++;
            }
        }
        assertEquals(expected.length, idx);
    }

    private static void assertOptionalBlock(Block block, String[] expected) {
        assertEquals(expected.length, block.getPositionCount());
        BytesRefBlock brb = (BytesRefBlock) block;
        BytesRef scratch = new BytesRef();
        for (int i = 0; i < expected.length; i++) {
            if (expected[i] == null) {
                assertTrue("row " + i + " should be null", brb.isNull(i));
            } else {
                assertFalse("row " + i + " should be non-null", brb.isNull(i));
                brb.getBytesRef(i, scratch);
                assertEquals("row " + i, expected[i], scratch.utf8ToString());
            }
        }
    }

    // Smoke test helper matching unused-import cleanliness with DeltaByteArrayWriter if needed.
    public void testParityWithParquetMrWriter() throws IOException {
        byte[][] values = utf8Array("a", "ab", "abc", "ab", "", "", "z", "za", "zab", "zabc");
        byte[] written;
        try (DeltaByteArrayWriter w = new DeltaByteArrayWriter(1024, 1024, HeapByteBufferAllocator.getInstance())) {
            for (byte[] v : values) {
                w.writeBytes(Binary.fromConstantByteArray(v));
            }
            written = w.getBytes().toByteArray();
        }
        assertByteArraysEqual(values, decodeWithParquetMr(written, values.length));
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, values.length, 0, BytesInput.empty(), written)) {
            try (Block block = pcr.readBatch(values.length, newFactory())) {
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertThat(((BytesRefBlock) block).asVector(), instanceOf(DirectBytesRefVector.class));
                assertBlockBytes(block, values);
            }
        }
    }

    /** Scratch breaker reservation must include the {@code ends} int[] alongside payload bytes on both slow paths. */
    public void testDeltaScratchReservationIncludesEndsArray() throws IOException {
        int tailCount = 4096;
        byte[][] optValues = new byte[tailCount][];
        for (int i = 0; i < tailCount - 1; i++) {
            optValues[i] = new byte[0];
        }
        optValues[tailCount - 1] = new byte[] { 'x' };
        byte[] optEncoded = encodeRawDeltaByteArray(128, 4, optValues, null, null, 0);

        // Leading 200-byte value exceeds maxPrimitiveArraySize(128), forcing appendDeltaChunkToArray for the tail.
        byte[][] reqValues = new byte[tailCount + 1][];
        byte[] lead = new byte[200];
        Arrays.fill(lead, (byte) 'a');
        reqValues[0] = lead;
        System.arraycopy(optValues, 0, reqValues, 1, tailCount);
        byte[] reqEncoded = encodeRawDeltaByteArray(128, 4, reqValues, null, null, 0);

        long expectedTailScratch = 1L + (long) tailCount * Integer.BYTES;

        // Required slow path (appendDeltaChunkToArray): peak scratch charge includes ends bytes and releases back to 0.
        AtomicLong reqScratchPeak = new AtomicLong();
        AtomicLong reqUsedBeforeTail = new AtomicLong(-1L);
        AtomicLong reqPeakUsed = new AtomicLong();
        LimitBreaker reqBreaker = new LimitBreaker(Long.MAX_VALUE) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if ("parquet delta_byte_array scratch".equals(label)) {
                    reqScratchPeak.accumulateAndGet(bytes, Math::max);
                    if (bytes == expectedTailScratch) {
                        reqUsedBeforeTail.set(getUsed());
                    }
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
                reqPeakUsed.accumulateAndGet(getUsed(), Math::max);
            }
        };
        BlockFactory reqFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, reqBreaker.service()))
            .breaker(reqBreaker)
            .maxPrimitiveArraySize(128)
            .build();
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, reqValues.length, 0, BytesInput.empty(), reqEncoded)) {
            try (Block block = pcr.readBatch(reqValues.length, reqFactory)) {
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertBlockBytes(block, reqValues);
            }
        }
        assertEquals(expectedTailScratch, reqScratchPeak.get());
        assertTrue(reqUsedBeforeTail.get() >= 0L);
        assertEquals(0L, reqBreaker.getUsed());

        // Optional slow path (appendDeltaChunkToBuilder): leading null forces BytesRefBlock.Builder path.
        int optTotal = tailCount + 1;
        int[] defLevels = new int[optTotal];
        Arrays.fill(defLevels, 1, optTotal, 1);
        byte[] defRaw = encodeDefLevelsRle(defLevels);
        AtomicLong optScratchPeak = new AtomicLong();
        AtomicLong optUsedBeforeTail = new AtomicLong(-1L);
        AtomicLong optPeakUsed = new AtomicLong();
        LimitBreaker optBreaker = new LimitBreaker(Long.MAX_VALUE) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if ("parquet delta_byte_array scratch".equals(label)) {
                    optScratchPeak.accumulateAndGet(bytes, Math::max);
                    if (bytes == expectedTailScratch) {
                        optUsedBeforeTail.set(getUsed());
                    }
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
                optPeakUsed.accumulateAndGet(getUsed(), Math::max);
            }
        };
        BlockFactory optFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, optBreaker.service()))
            .breaker(optBreaker)
            .build();
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, optTotal, 1, BytesInput.from(defRaw), optEncoded)) {
            try (Block block = pcr.readBatch(optTotal, optFactory)) {
                assertEquals(PageColumnReader.ActiveDecoder.DELTA_BA, pcr.activeDecoderForTest());
                assertTrue(block.isNull(0));
                assertEquals(optTotal, block.getPositionCount());
            }
        }
        assertEquals(expectedTailScratch, optScratchPeak.get());
        assertTrue(optUsedBeforeTail.get() >= 0L);
        assertEquals(0L, optBreaker.getUsed());

        // Tight breaker admits decoder length tables and prior allocations, then trips specifically on the
        // tail scratch reservation (1 byte short of payload + ends), leaving 0 bytes charged on both paths.
        LimitBreaker reqTight = new LimitBreaker(reqUsedBeforeTail.get() + expectedTailScratch - 1);
        BlockFactory reqTightFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, reqTight.service()))
            .breaker(reqTight)
            .maxPrimitiveArraySize(128)
            .build();
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, reqValues.length, 0, BytesInput.empty(), reqEncoded)) {
            CircuitBreakingException ex = expectThrows(
                CircuitBreakingException.class,
                () -> pcr.readBatch(reqValues.length, reqTightFactory)
            );
            assertThat(ex.getMessage(), containsString("parquet delta_byte_array scratch"));
        }
        assertEquals(0L, reqTight.getUsed());

        LimitBreaker optTight = new LimitBreaker(optUsedBeforeTail.get() + expectedTailScratch - 1);
        BlockFactory optTightFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, optTight.service()))
            .breaker(optTight)
            .build();
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, optTotal, 1, BytesInput.from(defRaw), optEncoded)) {
            CircuitBreakingException ex = expectThrows(CircuitBreakingException.class, () -> pcr.readBatch(optTotal, optTightFactory));
            assertThat(ex.getMessage(), containsString("parquet delta_byte_array scratch"));
        }
        assertEquals(0L, optTight.getUsed());

        // Exact-peak budget (including ends bytes) succeeds cleanly and releases back to 0 on both paths.
        LimitBreaker reqExact = new LimitBreaker(reqPeakUsed.get());
        BlockFactory reqExactFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, reqExact.service()))
            .breaker(reqExact)
            .maxPrimitiveArraySize(128)
            .build();
        try (PageColumnReader pcr = singleV2Reader(REQ_DESC, REQ_INFO, reqValues.length, 0, BytesInput.empty(), reqEncoded)) {
            try (Block block = pcr.readBatch(reqValues.length, reqExactFactory)) {
                assertBlockBytes(block, reqValues);
            }
        }
        assertEquals(0L, reqExact.getUsed());

        LimitBreaker optExact = new LimitBreaker(optPeakUsed.get());
        BlockFactory optExactFactory = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, optExact.service()))
            .breaker(optExact)
            .build();
        try (PageColumnReader pcr = singleV2Reader(OPT_DESC, OPT_INFO, optTotal, 1, BytesInput.from(defRaw), optEncoded)) {
            try (Block block = pcr.readBatch(optTotal, optExactFactory)) {
                assertTrue(block.isNull(0));
                assertEquals(optTotal, block.getPositionCount());
            }
        }
        assertEquals(0L, optExact.getUsed());
    }

    /** Minimal {@link CircuitBreaker} that trips at {@code limit} bytes (tracks exact release back to 0). */
    private static class LimitBreaker implements CircuitBreaker {
        private final long limit;
        private long used;

        private LimitBreaker(long limit) {
            this.limit = limit;
        }

        private CircuitBreakerService service() {
            LimitBreaker self = this;
            return new CircuitBreakerService() {
                @Override
                public CircuitBreaker getBreaker(String name) {
                    return self;
                }

                @Override
                public AllCircuitBreakerStats stats() {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CircuitBreakerStats stats(String name) {
                    throw new UnsupportedOperationException();
                }
            };
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            throw new CircuitBreakingException("limit exceeded for " + fieldName, used + bytesNeeded, limit, Durability.TRANSIENT);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (used + bytes > limit) {
                throw new CircuitBreakingException("limit exceeded for " + label, used + bytes, limit, Durability.TRANSIENT);
            }
            used += bytes;
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used += bytes;
        }

        @Override
        public long getUsed() {
            return used;
        }

        @Override
        public long getLimit() {
            return limit;
        }

        @Override
        public double getOverhead() {
            return 1.0;
        }

        @Override
        public long getTrippedCount() {
            return 0;
        }

        @Override
        public String getName() {
            return CircuitBreaker.REQUEST;
        }

        @Override
        public Durability getDurability() {
            return Durability.TRANSIENT;
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {}
    }
}
