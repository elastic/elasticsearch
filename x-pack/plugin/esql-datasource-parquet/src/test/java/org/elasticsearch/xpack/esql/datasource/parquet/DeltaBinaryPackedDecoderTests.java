/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.statistics.IntStatistics;
import org.apache.parquet.column.statistics.LongStatistics;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesReader;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForInteger;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForLong;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;

/**
 * Unit, differential, and {@link PageColumnReader} integration tests for
 * {@link DeltaBinaryPackedDecoder}.
 */
public class DeltaBinaryPackedDecoderTests extends ESTestCase {

    private static final int[][] VALID_SHAPES = { { 128, 1 }, { 128, 4 }, { 128, 16 }, { 256, 4 }, { 512, 8 }, { 4096, 64 } };

    public void testInt32DifferentialParityAndEdgePatterns() throws IOException {
        int[] counts = { 0, 1, 2, 7, 8, 9, 31, 32, 33, 127, 128, 129, 300, 1000 };
        DeltaBinaryPackedDecoder reused = new DeltaBinaryPackedDecoder();
        for (int[] shape : VALID_SHAPES) {
            int blockSize = shape[0];
            int miniBlocks = shape[1];
            for (int count : counts) {
                int[] values = buildInt32Pattern(count);
                byte[] encoded = encodeInts(values, blockSize, miniBlocks);
                int[] ref = count == 0 ? new int[0] : decodeIntsReference(encoded, count);
                assertArrayEquals("reference mismatch shape=" + Arrays.toString(shape) + " count=" + count, values, ref);

                // Heap buffer with non-zero array offset + chunked read/skip parity.
                byte[] padded = new byte[encoded.length + 13];
                Arrays.fill(padded, (byte) 0x5A);
                System.arraycopy(encoded, 0, padded, 7, encoded.length);
                ByteBuffer slicedHeap = ByteBuffer.wrap(padded, 7, encoded.length).slice();
                assertTrue(reused.init(slicedHeap, false));
                assertEquals(7, slicedHeap.position() + 7);
                assertChunkedReadAndSkipInts(reused, values, "heap " + Arrays.toString(shape) + " count=" + count);

                // Direct buffer full read.
                ByteBuffer direct = ByteBuffer.allocateDirect(encoded.length);
                direct.put(encoded).flip();
                assertFalse(direct.hasArray());
                assertTrue(reused.init(direct, false));
                int outOffset = 3;
                int[] out = new int[outOffset + count + 2];
                Arrays.fill(out, 0x12345678);
                reused.readInts(out, outOffset, count);
                for (int i = 0; i < outOffset; i++) {
                    assertEquals(0x12345678, out[i]);
                }
                assertArrayEquals(values, Arrays.copyOfRange(out, outOffset, outOffset + count));
                for (int i = outOffset + count; i < out.length; i++) {
                    assertEquals(0x12345678, out[i]);
                }
            }
        }
    }

    public void testInt64DifferentialParityAndAllBitWidths() throws IOException {
        int[] counts = { 0, 1, 2, 7, 8, 9, 31, 32, 33, 127, 128, 129, 300, 1000 };
        DeltaBinaryPackedDecoder reused = new DeltaBinaryPackedDecoder();
        for (int[] shape : VALID_SHAPES) {
            int blockSize = shape[0];
            int miniBlocks = shape[1];
            for (int count : counts) {
                long[] values = buildInt64Pattern(count);
                byte[] encoded = encodeLongs(values, blockSize, miniBlocks);
                long[] ref = count == 0 ? new long[0] : decodeLongsReference(encoded, count);
                assertArrayEquals("reference mismatch shape=" + Arrays.toString(shape) + " count=" + count, values, ref);

                // Heap slice.
                byte[] padded = new byte[encoded.length + 11];
                Arrays.fill(padded, (byte) 0xA5);
                System.arraycopy(encoded, 0, padded, 5, encoded.length);
                ByteBuffer slicedHeap = ByteBuffer.wrap(padded, 5, encoded.length).slice();
                assertTrue(reused.init(slicedHeap, true));
                assertChunkedReadAndSkipLongs(reused, values, "heap " + Arrays.toString(shape) + " count=" + count);

                // Direct buffer.
                ByteBuffer direct = ByteBuffer.allocateDirect(encoded.length);
                direct.put(encoded).flip();
                assertTrue(reused.init(direct, true));
                long[] out = new long[count];
                reused.readLongs(out, 0, count);
                assertArrayEquals(values, out);
            }
        }

        // Explicitly exercise every single delta bit-width 0..64 for INT64.
        for (int w = 0; w <= 64; w++) {
            long[] values = new long[34];
            long delta = w == 0 ? 0L : (w == 64 ? Long.MIN_VALUE : (1L << (w - 1)));
            values[0] = -1000L + w;
            for (int i = 1; i < values.length; i++) {
                values[i] = values[i - 1] + ((i & 1) == 0 ? 0L : delta);
            }
            byte[] encoded = encodeLongs(values, 128, 4);
            assertTrue(reused.init(ByteBuffer.wrap(encoded), true));
            long[] out = new long[values.length];
            reused.readLongs(out, 0, values.length);
            assertArrayEquals("bitWidth=" + w, values, out);
        }
    }

    public void testTrailingUnusedMiniBlockBitWidthsIgnored() {
        // blockSize=128, miniBlockCount=4 (32 values/miniblock), totalValueCount=10 (firstValue + 9 deltas -> only miniblock 0 used).
        // Trailing miniblocks 1..3 carry invalid bit-width bytes (0xFF, 0x7F, 0x41) with NO payload bytes following.
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeUnsignedVarInt(out, 128);
        writeUnsignedVarInt(out, 4);
        writeUnsignedVarInt(out, 10);
        writeZigZagVarLong(out, 100L); // firstValue
        writeZigZagVarLong(out, 5L); // minDelta
        out.write(0); // miniblock 0 bitWidth = 0 (constant +5 delta)
        out.write(0xFF); // unused miniblock 1
        out.write(0x7F); // unused miniblock 2
        out.write(0x41); // unused miniblock 3

        DeltaBinaryPackedDecoder decoder = new DeltaBinaryPackedDecoder();
        assertTrue(decoder.init(ByteBuffer.wrap(out.toByteArray()), false));
        int[] actual = new int[10];
        decoder.readInts(actual, 0, 10);
        int[] expected = new int[10];
        for (int i = 0; i < 10; i++) {
            expected[i] = 100 + i * 5;
        }
        assertArrayEquals(expected, actual);

        // Same for INT64.
        assertTrue(decoder.init(ByteBuffer.wrap(out.toByteArray()), true));
        long[] actualLongs = new long[10];
        decoder.readLongs(actualLongs, 0, 10);
        long[] expectedLongs = new long[10];
        for (int i = 0; i < 10; i++) {
            expectedLongs[i] = 100L + i * 5L;
        }
        assertArrayEquals(expectedLongs, actualLongs);
    }

    public void testLargeValidConfigStreamsAndRejectsMalformed() throws IOException {
        DeltaBinaryPackedDecoder decoder = new DeltaBinaryPackedDecoder();
        int[][] largeValidShapes = {
            { 8192, 16 }, // blockSize > 4096, miniBlockSize == 512
            { 8192, 1 }, // miniBlockSize == 8192 > 32
            { 1024, 128 } // miniBlockCount > 64, miniBlockSize == 8
        };
        int[] expected4 = { 42, 42, 42, 42 };
        for (int[] shape : largeValidShapes) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            writeUnsignedVarInt(out, shape[0]);
            writeUnsignedVarInt(out, shape[1]);
            writeUnsignedVarInt(out, expected4.length);
            writeZigZagVarLong(out, 42L);
            writeZigZagVarLong(out, 0L);
            for (int i = 0; i < shape[1]; i++) {
                out.write(0);
            }
            byte[] payload = out.toByteArray();
            for (boolean direct : new boolean[] { false, true }) {
                ByteBuffer buf = direct ? toDirectBuffer(payload) : ByteBuffer.wrap(payload);
                int startPos = buf.position();
                assertTrue("expected streaming decode for " + Arrays.toString(shape), decoder.init(buf, false, expected4.length));
                assertEquals("buffer position must not move", startPos, buf.position());
                int[] actual = new int[expected4.length];
                decoder.readInts(actual, 0, actual.length);
                assertArrayEquals(expected4, actual);
            }
        }

        // Malformed header dimensions must be rejected with ParquetDecodingException.
        int[][] malformedShapes = {
            { 0, 4 }, // blockSize == 0
            { 192, 4 }, // blockSize not multiple of 128
            { 128, 0 }, // miniBlockCount == 0
            { 128, 3 }, // blockSize not divisible by miniBlockCount
            { 128, 32 } // miniBlockSize == 4 (not multiple of 8)
        };
        for (int[] shape : malformedShapes) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            writeUnsignedVarInt(out, shape[0]);
            writeUnsignedVarInt(out, shape[1]);
            writeUnsignedVarInt(out, 4);
            writeZigZagVarLong(out, 42L);
            ByteBuffer buf = ByteBuffer.wrap(out.toByteArray());
            expectThrows(ParquetDecodingException.class, () -> decoder.init(buf, false, 4));
        }

        // totalValueCount exceeding page metadata must be rejected even on a large blockSize header.
        ByteArrayOutputStream overCount = new ByteArrayOutputStream();
        writeUnsignedVarInt(overCount, 8192);
        writeUnsignedVarInt(overCount, 16);
        writeUnsignedVarInt(overCount, 50);
        writeZigZagVarLong(overCount, 0L);
        expectThrows(ParquetDecodingException.class, () -> decoder.init(ByteBuffer.wrap(overCount.toByteArray()), false, 10));

        // Truncated large-block stream with totalValueCount > 1 must still reject missing bit-width bytes.
        ByteArrayOutputStream eagerOverflow = new ByteArrayOutputStream();
        writeUnsignedVarInt(eagerOverflow, 8192);
        writeUnsignedVarInt(eagerOverflow, 1);
        writeUnsignedVarInt(eagerOverflow, Integer.MAX_VALUE);
        writeZigZagVarLong(eagerOverflow, 0L);
        expectThrows(ParquetDecodingException.class, () -> decoder.init(ByteBuffer.wrap(eagerOverflow.toByteArray()), true));

        // Huge blockSize with totalValueCount == 2 and bitWidth == 0 streams in O(1) memory without
        // allocating a block-sized buffer.
        ByteArrayOutputStream hugeBlockTwoValues = new ByteArrayOutputStream();
        writeUnsignedVarInt(hugeBlockTwoValues, 1_048_576);
        writeUnsignedVarInt(hugeBlockTwoValues, 1);
        writeUnsignedVarInt(hugeBlockTwoValues, 2);
        writeZigZagVarLong(hugeBlockTwoValues, 7L);
        writeZigZagVarLong(hugeBlockTwoValues, 3L);
        hugeBlockTwoValues.write(0);
        assertTrue(decoder.init(ByteBuffer.wrap(hugeBlockTwoValues.toByteArray()), true, 2));
        long[] twoLongs = new long[2];
        decoder.readLongs(twoLongs, 0, 2);
        assertArrayEquals(new long[] { 7L, 10L }, twoLongs);

        // Oversized miniBlockCount with totalValueCount > 1 exceeding remaining bytes on a tiny page.
        ByteArrayOutputStream hugeMiniBlocks = new ByteArrayOutputStream();
        writeUnsignedVarInt(hugeMiniBlocks, 8192);
        writeUnsignedVarInt(hugeMiniBlocks, 1024);
        writeUnsignedVarInt(hugeMiniBlocks, 2);
        writeZigZagVarLong(hugeMiniBlocks, 0L);
        expectThrows(ParquetDecodingException.class, () -> decoder.init(ByteBuffer.wrap(hugeMiniBlocks.toByteArray()), false, 2));

        // Huge miniBlockCount with totalValueCount == 1 allocates no bitWidths table and returns firstValue.
        ByteArrayOutputStream hugeWidthsSingleValue = new ByteArrayOutputStream();
        writeUnsignedVarInt(hugeWidthsSingleValue, 134_217_728);
        writeUnsignedVarInt(hugeWidthsSingleValue, 1_048_576);
        writeUnsignedVarInt(hugeWidthsSingleValue, 1);
        writeZigZagVarLong(hugeWidthsSingleValue, 99L);
        assertTrue(decoder.init(ByteBuffer.wrap(hugeWidthsSingleValue.toByteArray()), true, 1));
        long[] singleLong = new long[1];
        decoder.readLongs(singleLong, 0, 1);
        assertArrayEquals(new long[] { 99L }, singleLong);

        // Valid blockSize > 4096 encoded by parquet-java writer (single and multi-block) streams identically.
        int[] singleBlockValues = buildInt32Pattern(150);
        int[] multiBlockValues = buildInt32Pattern(8300);
        int[][] intConfigs = { { 8192, 16 }, { 8192, 256 }, { 8192, 1 } };
        for (int[] values : new int[][] { singleBlockValues, multiBlockValues }) {
            for (int[] cfg : intConfigs) {
                byte[] largeBlock = encodeInts(values, cfg[0], cfg[1]);
                for (boolean direct : new boolean[] { false, true }) {
                    ByteBuffer buf = direct ? toDirectBuffer(largeBlock) : ByteBuffer.wrap(largeBlock);
                    int startPos = buf.position();
                    assertTrue(decoder.init(buf, false, values.length));
                    assertEquals(startPos, buf.position());
                    assertChunkedReadAndSkipInts(decoder, values, "int32 " + Arrays.toString(cfg) + " direct=" + direct);
                }
            }
        }
        long[] multiBlockLongs = buildInt64Pattern(8300);
        byte[] largeLongBlock = encodeLongs(multiBlockLongs, 8192, 16);
        for (boolean direct : new boolean[] { false, true }) {
            ByteBuffer buf = direct ? toDirectBuffer(largeLongBlock) : ByteBuffer.wrap(largeLongBlock);
            assertTrue(decoder.init(buf, true, multiBlockLongs.length));
            assertChunkedReadAndSkipLongs(decoder, multiBlockLongs, "int64 [8192, 16] direct=" + direct);
        }
    }

    public void testPageColumnReaderSkipsExcludedPageAndCrossesDeltaToPlainBoundary() throws IOException {
        ColumnDescriptor intDesc = Types.buildMessage()
            .required(PrimitiveTypeName.INT32)
            .named("col")
            .named("s")
            .getColumnDescription(new String[] { "col" });
        ColumnInfo intInfo = new ColumnInfo(intDesc, PrimitiveTypeName.INT32, DataType.INTEGER, 0, 0, null);

        int[] p0Vals = { 10, 11, 12, 13, 14, 15, 16, 17, 18, 19 };
        int[] p1Vals = { 100, 101, 102, 103, 104, 105, 106, 107, 108, 109 };
        int[] p2Vals = { 200, 201, 202, 203, 204, 205, 206, 207, 208, 209 };
        byte[] p0Bytes = encodeInts(p0Vals, 128, 4);
        byte[] p1Bytes = encodeInts(p1Vals, 128, 4);
        byte[] p2Bytes = encodePlainInts(p2Vals);

        DataPageV2 p0 = new DataPageV2(
            10,
            0,
            10,
            BytesInput.empty(),
            BytesInput.empty(),
            Encoding.DELTA_BINARY_PACKED,
            BytesInput.from(p0Bytes),
            p0Bytes.length,
            new IntStatistics(),
            true
        );
        DataPageV2 p1 = new DataPageV2(
            10,
            0,
            10,
            BytesInput.empty(),
            BytesInput.empty(),
            Encoding.DELTA_BINARY_PACKED,
            BytesInput.from(p1Bytes),
            p1Bytes.length,
            new IntStatistics(),
            true
        );
        DataPageV2 p2 = new DataPageV2(
            10,
            0,
            10,
            BytesInput.empty(),
            BytesInput.empty(),
            Encoding.PLAIN,
            BytesInput.from(p2Bytes),
            p2Bytes.length,
            new IntStatistics(),
            true
        );

        // Exclude middle page [10, 20) via RowRanges and read across DELTA_BINARY_PACKED -> PLAIN boundary.
        RowRanges ranges = RowRanges.ofSorted(new long[] { 0, 20 }, new long[] { 10, 30 }, 30);
        List<DataPage> pages = List.of(p0, p1, p2);
        PageReader pageReader = new PageReader() {
            private int idx = 0;

            @Override
            public DictionaryPage readDictionaryPage() {
                return null;
            }

            @Override
            public long getTotalValueCount() {
                return 30;
            }

            @Override
            public DataPage readPage() {
                return idx < pages.size() ? pages.get(idx++) : null;
            }
        };

        BlockFactory blockFactory = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);
        try (PageColumnReader pcr = new PageColumnReader(pageReader, intDesc, intInfo, ranges)) {
            int[] got = new int[20];
            int out = 0;
            while (out < got.length) {
                try (IntBlock b = (IntBlock) pcr.readBatch(7, blockFactory)) {
                    assertNotNull(b);
                    for (int i = 0; i < b.getPositionCount(); i++) {
                        got[out++] = b.getInt(i);
                    }
                }
            }
            assertArrayEquals(new int[] { 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 200, 201, 202, 203, 204, 205, 206, 207, 208, 209 }, got);
            try (Block eof = pcr.readBatch(1, blockFactory)) {
                assertEquals(0, eof.getPositionCount());
            }
        }
    }

    private static byte[] encodePlainInts(int[] values) {
        ByteBuffer buf = ByteBuffer.allocate(values.length * Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (int v : values) {
            buf.putInt(v);
        }
        return buf.array();
    }

    public void testCorruptAndTruncatedStreamsThrowParquetDecodingException() throws IOException {
        DeltaBinaryPackedDecoder decoder = new DeltaBinaryPackedDecoder();

        // Empty buffer.
        expectThrows(ParquetDecodingException.class, () -> decoder.init(ByteBuffer.allocate(0), false));

        // 5th-byte high-bit overflow in blockSize unsigned varint.
        ByteBuffer badVarInt = ByteBuffer.wrap(new byte[] { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x10 });
        expectThrows(ParquetDecodingException.class, () -> decoder.init(badVarInt, false));

        // 10th-byte high-bit overflow in firstValue zigzag varlong.
        ByteArrayOutputStream badVarLong = new ByteArrayOutputStream();
        writeUnsignedVarInt(badVarLong, 128);
        writeUnsignedVarInt(badVarLong, 4);
        writeUnsignedVarInt(badVarLong, 1);
        for (int i = 0; i < 9; i++) {
            badVarLong.write(0x80);
        }
        badVarLong.write(0x02);
        expectThrows(ParquetDecodingException.class, () -> decoder.init(ByteBuffer.wrap(badVarLong.toByteArray()), true));

        // Invalid bit-width (33 for INT32, 65 for INT64) in a used miniblock.
        for (boolean isInt64 : new boolean[] { false, true }) {
            ByteArrayOutputStream badWidth = new ByteArrayOutputStream();
            writeUnsignedVarInt(badWidth, 128);
            writeUnsignedVarInt(badWidth, 4);
            writeUnsignedVarInt(badWidth, 2);
            writeZigZagVarLong(badWidth, 0L);
            writeZigZagVarLong(badWidth, 0L);
            badWidth.write(isInt64 ? 65 : 33);
            badWidth.write(0);
            badWidth.write(0);
            badWidth.write(0);
            assertTrue(decoder.init(ByteBuffer.wrap(badWidth.toByteArray()), isInt64));
            if (isInt64) {
                expectThrows(ParquetDecodingException.class, () -> decoder.readLongs(new long[2], 0, 2));
            } else {
                expectThrows(ParquetDecodingException.class, () -> decoder.readInts(new int[2], 0, 2));
            }
        }

        // Truncated miniblock payload.
        int[] values = buildInt32Pattern(40);
        byte[] encoded = encodeInts(values, 128, 4);
        byte[] truncated = Arrays.copyOf(encoded, encoded.length - 1);
        assertTrue(decoder.init(ByteBuffer.wrap(truncated), false));
        expectThrows(ParquetDecodingException.class, () -> decoder.readInts(new int[40], 0, 40));

        // Reading or skipping past totalValueCount and negative counts.
        assertTrue(decoder.init(ByteBuffer.wrap(encoded), false));
        expectThrows(ParquetDecodingException.class, () -> decoder.readInts(new int[41], 0, 41));
        expectThrows(ParquetDecodingException.class, () -> decoder.skip(41));
        expectThrows(ParquetDecodingException.class, () -> decoder.readInts(new int[1], 0, -1));
        expectThrows(ParquetDecodingException.class, () -> decoder.skip(-1));

        // Wrong element width call.
        expectThrows(IllegalStateException.class, () -> decoder.readLongs(new long[1], 0, 1));
    }

    public void testPageColumnReaderParquetV2Integration() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveTypeName.INT32)
            .named("i32_req")
            .optional(PrimitiveTypeName.INT32)
            .named("i32_opt")
            .required(PrimitiveTypeName.INT64)
            .named("i64_req")
            .optional(PrimitiveTypeName.INT64)
            .named("i64_opt")
            .required(PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.dateType())
            .named("d32")
            .named("delta_v2");

        int rows = 600;
        int[] i32Req = buildInt32Pattern(rows);
        Integer[] i32Opt = new Integer[rows];
        long[] i64Req = buildInt64Pattern(rows);
        Long[] i64Opt = new Long[rows];
        int[] d32 = new int[rows];
        for (int i = 0; i < rows; i++) {
            i32Opt[i] = (i % 7 == 0) ? null : i32Req[i];
            i64Opt[i] = (i % 5 == 0) ? null : i64Req[i];
            d32[i] = 18_000 + (i % 40) * 3 - (i / 100);
        }

        InMemoryOutputFile out = new InMemoryOutputFile();
        SimpleGroupFactory gf = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(out)
                .withType(schema)
                .withConf(new PlainParquetConfiguration())
                .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
                .withDictionaryEncoding(false)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withPageSize(256)
                .withRowGroupSize(1024 * 1024)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = gf.newGroup();
                g.add("i32_req", i32Req[i]);
                if (i32Opt[i] != null) {
                    g.add("i32_opt", i32Opt[i]);
                }
                g.add("i64_req", i64Req[i]);
                if (i64Opt[i] != null) {
                    g.add("i64_opt", i64Opt[i]);
                }
                g.add("d32", d32[i]);
                writer.write(g);
            }
        }

        BlockFactory blockFactory = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new InMemoryInputFile(out.bytes),
                ParquetReadOptions.builder(new PlainParquetConfiguration()).build()
            )
        ) {
            PageReadStore store = reader.readNextRowGroup();
            assertNotNull(store);

            // Verify required INT32 via mixed readBatch + skipRows.
            ColumnDescriptor i32ReqDesc = schema.getColumnDescription(new String[] { "i32_req" });
            ColumnInfo i32ReqInfo = new ColumnInfo(i32ReqDesc, PrimitiveTypeName.INT32, DataType.INTEGER, 0, 0, null);
            try (
                PageColumnReader pcr = new PageColumnReader(store.getPageReader(i32ReqDesc), i32ReqDesc, i32ReqInfo, RowRanges.all(rows))
            ) {
                int pos = 0;
                while (pos < rows) {
                    int skip = Math.min(randomIntBetween(0, 17), rows - pos);
                    if (skip > 0) {
                        pcr.skipRows(skip);
                        pos += skip;
                    }
                    if (pos >= rows) {
                        break;
                    }
                    int want = Math.min(randomIntBetween(1, 73), rows - pos);
                    try (Block b = pcr.readBatch(want, blockFactory)) {
                        assertEquals(want, b.getPositionCount());
                        IntBlock ib = (IntBlock) b;
                        for (int i = 0; i < want; i++) {
                            assertEquals("i32_req@" + (pos + i), i32Req[pos + i], ib.getInt(i));
                        }
                    }
                    pos += want;
                }
            }

            // Verify optional INT32 via readBatchSparse.
            ColumnDescriptor i32OptDesc = schema.getColumnDescription(new String[] { "i32_opt" });
            ColumnInfo i32OptInfo = new ColumnInfo(i32OptDesc, PrimitiveTypeName.INT32, DataType.INTEGER, 1, 0, null);
            try (
                PageColumnReader pcr = new PageColumnReader(store.getPageReader(i32OptDesc), i32OptDesc, i32OptInfo, RowRanges.all(rows))
            ) {
                int[] survivors = { 0, 1, 7, 15, 64, 127, 128, 129, 199 };
                try (Block b = pcr.readBatchSparse(200, blockFactory, survivors, survivors.length)) {
                    assertEquals(survivors.length, b.getPositionCount());
                    IntBlock ib = (IntBlock) b;
                    for (int i = 0; i < survivors.length; i++) {
                        Integer expected = i32Opt[survivors[i]];
                        if (expected == null) {
                            assertTrue(ib.isNull(i));
                        } else {
                            assertFalse(ib.isNull(i));
                            assertEquals(expected.intValue(), ib.getInt(i));
                        }
                    }
                }
            }

            // Verify required INT64 full scan.
            ColumnDescriptor i64ReqDesc = schema.getColumnDescription(new String[] { "i64_req" });
            ColumnInfo i64ReqInfo = new ColumnInfo(i64ReqDesc, PrimitiveTypeName.INT64, DataType.LONG, 0, 0, null);
            try (
                PageColumnReader pcr = new PageColumnReader(store.getPageReader(i64ReqDesc), i64ReqDesc, i64ReqInfo, RowRanges.all(rows))
            ) {
                int pos = 0;
                while (pos < rows) {
                    int want = Math.min(randomIntBetween(1, 97), rows - pos);
                    try (Block b = pcr.readBatch(want, blockFactory)) {
                        assertEquals(want, b.getPositionCount());
                        LongBlock lb = (LongBlock) b;
                        for (int i = 0; i < want; i++) {
                            assertEquals("i64_req@" + (pos + i), i64Req[pos + i], lb.getLong(i));
                        }
                    }
                    pos += want;
                }
            }

            // Verify optional INT64 with nulls and skips.
            ColumnDescriptor i64OptDesc = schema.getColumnDescription(new String[] { "i64_opt" });
            ColumnInfo i64OptInfo = new ColumnInfo(i64OptDesc, PrimitiveTypeName.INT64, DataType.LONG, 1, 0, null);
            try (
                PageColumnReader pcr = new PageColumnReader(store.getPageReader(i64OptDesc), i64OptDesc, i64OptInfo, RowRanges.all(rows))
            ) {
                int pos = 0;
                while (pos < rows) {
                    int want = Math.min(randomIntBetween(1, 61), rows - pos);
                    try (Block b = pcr.readBatch(want, blockFactory)) {
                        assertEquals(want, b.getPositionCount());
                        LongBlock lb = (LongBlock) b;
                        for (int i = 0; i < want; i++) {
                            Long expected = i64Opt[pos + i];
                            if (expected == null) {
                                assertTrue("expected null at " + (pos + i), lb.isNull(i));
                            } else {
                                assertFalse("expected non-null at " + (pos + i), lb.isNull(i));
                                assertEquals("i64_opt@" + (pos + i), expected.longValue(), lb.getLong(i));
                            }
                        }
                    }
                    pos += want;
                }
            }

            // Verify logical DATE backed by INT32.
            ColumnDescriptor d32Desc = schema.getColumnDescription(new String[] { "d32" });
            ColumnInfo d32Info = new ColumnInfo(
                d32Desc,
                PrimitiveTypeName.INT32,
                DataType.DATETIME,
                0,
                0,
                LogicalTypeAnnotation.dateType()
            );
            try (PageColumnReader pcr = new PageColumnReader(store.getPageReader(d32Desc), d32Desc, d32Info, RowRanges.all(rows))) {
                try (Block b = pcr.readBatch(rows, blockFactory)) {
                    assertEquals(rows, b.getPositionCount());
                    LongBlock lb = (LongBlock) b;
                    for (int i = 0; i < rows; i++) {
                        assertEquals(d32[i] * 86_400_000L, lb.getLong(i));
                    }
                }
            }
        }
    }

    public void testPageColumnReaderStreamsLargeIntBlockSize() throws IOException {
        int[] expected = buildInt32Pattern(8300);
        byte[] payload = encodeInts(expected, 8192, 16);
        ColumnDescriptor desc = Types.buildMessage()
            .required(PrimitiveTypeName.INT32)
            .named("col")
            .named("s")
            .getColumnDescription(new String[] { "col" });
        ColumnInfo info = new ColumnInfo(desc, PrimitiveTypeName.INT32, DataType.INTEGER, 0, 0, null);
        DataPageV2 page = new DataPageV2(
            expected.length,
            0,
            expected.length,
            BytesInput.empty(),
            BytesInput.empty(),
            Encoding.DELTA_BINARY_PACKED,
            BytesInput.from(payload),
            payload.length,
            new IntStatistics(),
            true
        );
        PageReader pageReader = singlePageReader(page, expected.length);
        BlockFactory blockFactory = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);
        try (PageColumnReader pcr = new PageColumnReader(pageReader, desc, info, RowRanges.all(expected.length))) {
            try (IntBlock b = (IntBlock) pcr.readBatch(expected.length, blockFactory)) {
                assertNull("large-block INT32 page must stream without fallbackReader", pcr.fallbackReaderForTest());
                assertEquals(expected.length, b.getPositionCount());
                for (int i = 0; i < expected.length; i++) {
                    assertEquals(expected[i], b.getInt(i));
                }
            }
        }
    }

    public void testPageColumnReaderStreamsLargeLongBlockSize() throws IOException {
        long[] expected = buildInt64Pattern(8300);
        byte[] payload = encodeLongs(expected, 8192, 16);
        ColumnDescriptor desc = Types.buildMessage()
            .required(PrimitiveTypeName.INT64)
            .named("col")
            .named("s")
            .getColumnDescription(new String[] { "col" });
        ColumnInfo info = new ColumnInfo(desc, PrimitiveTypeName.INT64, DataType.LONG, 0, 0, null);
        DataPageV2 page = new DataPageV2(
            expected.length,
            0,
            expected.length,
            BytesInput.empty(),
            BytesInput.empty(),
            Encoding.DELTA_BINARY_PACKED,
            BytesInput.from(payload),
            payload.length,
            new LongStatistics(),
            true
        );
        PageReader pageReader = singlePageReader(page, expected.length);
        BlockFactory blockFactory = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);
        try (PageColumnReader pcr = new PageColumnReader(pageReader, desc, info, RowRanges.all(expected.length))) {
            try (LongBlock b = (LongBlock) pcr.readBatch(expected.length, blockFactory)) {
                assertNull("large-block INT64 page must stream without fallbackReader", pcr.fallbackReaderForTest());
                assertEquals(expected.length, b.getPositionCount());
                for (int i = 0; i < expected.length; i++) {
                    assertEquals(expected[i], b.getLong(i));
                }
            }
        }
    }

    private static void assertChunkedReadAndSkipInts(DeltaBinaryPackedDecoder decoder, int[] expected, String label) {
        int pos = 0;
        int n = expected.length;
        while (pos < n) {
            int action = randomIntBetween(0, 3);
            if (action == 0) {
                int skip = Math.min(randomIntBetween(0, 40), n - pos);
                decoder.skip(skip);
                pos += skip;
            } else {
                int take = Math.min(randomIntBetween(0, 65), n - pos);
                int off = randomIntBetween(0, 4);
                int[] out = new int[off + take + 2];
                Arrays.fill(out, 0x7F7F7F7F);
                decoder.readInts(out, off, take);
                for (int i = 0; i < take; i++) {
                    assertEquals(label + " idx=" + (pos + i), expected[pos + i], out[off + i]);
                }
                for (int i = 0; i < off; i++) {
                    assertEquals(0x7F7F7F7F, out[i]);
                }
                for (int i = off + take; i < out.length; i++) {
                    assertEquals(0x7F7F7F7F, out[i]);
                }
                pos += take;
            }
        }
    }

    private static void assertChunkedReadAndSkipLongs(DeltaBinaryPackedDecoder decoder, long[] expected, String label) {
        int pos = 0;
        int n = expected.length;
        while (pos < n) {
            int action = randomIntBetween(0, 3);
            if (action == 0) {
                int skip = Math.min(randomIntBetween(0, 40), n - pos);
                decoder.skip(skip);
                pos += skip;
            } else {
                int take = Math.min(randomIntBetween(0, 65), n - pos);
                int off = randomIntBetween(0, 4);
                long[] out = new long[off + take + 2];
                Arrays.fill(out, 0x7F7F7F7F7F7F7F7FL);
                decoder.readLongs(out, off, take);
                for (int i = 0; i < take; i++) {
                    assertEquals(label + " idx=" + (pos + i), expected[pos + i], out[off + i]);
                }
                for (int i = 0; i < off; i++) {
                    assertEquals(0x7F7F7F7F7F7F7F7FL, out[i]);
                }
                for (int i = off + take; i < out.length; i++) {
                    assertEquals(0x7F7F7F7F7F7F7F7FL, out[i]);
                }
                pos += take;
            }
        }
    }

    private static ByteBuffer toDirectBuffer(byte[] bytes) {
        int prefix = 3;
        ByteBuffer direct = ByteBuffer.allocateDirect(prefix + bytes.length);
        direct.position(prefix);
        direct.put(bytes);
        direct.position(prefix);
        return direct;
    }

    private static int[] buildInt32Pattern(int count) {
        int[] values = new int[count];
        for (int i = 0; i < count; i++) {
            if (i < 16) {
                // Constant delta run (bitWidth == 0).
                values[i] = 1000 + i * 7;
            } else if (i < 32) {
                // Extreme wraparound deltas (bitWidth == 32).
                values[i] = (i & 1) == 0 ? Integer.MIN_VALUE : Integer.MAX_VALUE;
            } else if (i < 48) {
                // Negative deltas.
                values[i] = values[i - 1] - (i * 13);
            } else {
                values[i] = randomInt();
            }
        }
        return values;
    }

    private static long[] buildInt64Pattern(int count) {
        long[] values = new long[count];
        for (int i = 0; i < count; i++) {
            if (i < 16) {
                // Constant delta run (bitWidth == 0).
                values[i] = 1_700_000_000_000L + i * 1000L;
            } else if (i < 32) {
                // Extreme wraparound deltas (bitWidth == 64).
                values[i] = (i & 1) == 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
            } else if (i < 48) {
                // Negative deltas.
                values[i] = values[i - 1] - ((long) i * 10_000_003L);
            } else {
                values[i] = randomLong();
            }
        }
        return values;
    }

    private static byte[] encodeInts(int[] values, int blockSize, int miniBlocks) throws IOException {
        DeltaBinaryPackingValuesWriterForInteger writer = new DeltaBinaryPackingValuesWriterForInteger(
            blockSize,
            miniBlocks,
            256,
            4096,
            HeapByteBufferAllocator.getInstance()
        );
        for (int v : values) {
            writer.writeInteger(v);
        }
        return writer.getBytes().toByteArray();
    }

    private static byte[] encodeLongs(long[] values, int blockSize, int miniBlocks) throws IOException {
        DeltaBinaryPackingValuesWriterForLong writer = new DeltaBinaryPackingValuesWriterForLong(
            blockSize,
            miniBlocks,
            256,
            4096,
            HeapByteBufferAllocator.getInstance()
        );
        for (long v : values) {
            writer.writeLong(v);
        }
        return writer.getBytes().toByteArray();
    }

    private static int[] decodeIntsReference(byte[] encoded, int count) throws IOException {
        DeltaBinaryPackingValuesReader reader = new DeltaBinaryPackingValuesReader();
        reader.initFromPage(count, ByteBufferInputStream.wrap(ByteBuffer.wrap(encoded)));
        int[] out = new int[count];
        for (int i = 0; i < count; i++) {
            out[i] = reader.readInteger();
        }
        return out;
    }

    private static long[] decodeLongsReference(byte[] encoded, int count) throws IOException {
        DeltaBinaryPackingValuesReader reader = new DeltaBinaryPackingValuesReader();
        reader.initFromPage(count, ByteBufferInputStream.wrap(ByteBuffer.wrap(encoded)));
        long[] out = new long[count];
        for (int i = 0; i < count; i++) {
            out[i] = reader.readLong();
        }
        return out;
    }

    private static PageReader singlePageReader(DataPage page, int totalValues) {
        List<DataPage> pages = List.of(page);
        return new PageReader() {
            private int idx = 0;

            @Override
            public DictionaryPage readDictionaryPage() {
                return null;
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
    }

    private static void writeUnsignedVarInt(ByteArrayOutputStream out, int value) {
        int v = value;
        while ((v & ~0x7F) != 0) {
            out.write((v & 0x7F) | 0x80);
            v >>>= 7;
        }
        out.write(v);
    }

    private static void writeZigZagVarLong(ByteArrayOutputStream out, long value) {
        long v = (value << 1) ^ (value >> 63);
        while ((v & ~0x7FL) != 0L) {
            out.write((int) ((v & 0x7FL) | 0x80L));
            v >>>= 7;
        }
        out.write((int) v);
    }

    private static final class InMemoryOutputFile implements OutputFile {
        byte[] bytes;

        @Override
        public PositionOutputStream create(long blockSizeHint) {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            return new PositionOutputStream() {
                @Override
                public long getPos() {
                    return baos.size();
                }

                @Override
                public void write(int b) {
                    baos.write(b);
                }

                @Override
                public void write(byte[] b, int off, int len) {
                    baos.write(b, off, len);
                }

                @Override
                public void close() {
                    bytes = baos.toByteArray();
                }
            };
        }

        @Override
        public PositionOutputStream createOrOverwrite(long blockSizeHint) {
            return create(blockSizeHint);
        }

        @Override
        public boolean supportsBlockSize() {
            return false;
        }

        @Override
        public long defaultBlockSize() {
            return 0;
        }
    }

    private static final class InMemoryInputFile implements InputFile {
        private final byte[] bytes;

        InMemoryInputFile(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public long getLength() {
            return bytes.length;
        }

        @Override
        public SeekableInputStream newStream() {
            ByteArrayInputStream bais = new ByteArrayInputStream(bytes);
            return new SeekableInputStream() {
                private long pos = 0;

                @Override
                public long getPos() {
                    return pos;
                }

                @Override
                public void seek(long newPos) {
                    pos = newPos;
                    bais.reset();
                    bais.skip(newPos);
                }

                @Override
                public void readFully(byte[] dst) {
                    readFully(dst, 0, dst.length);
                }

                @Override
                public void readFully(byte[] dst, int start, int len) {
                    int read = 0;
                    while (read < len) {
                        int n = bais.read(dst, start + read, len - read);
                        if (n < 0) {
                            throw new IllegalStateException("Unexpected EOF");
                        }
                        read += n;
                    }
                    pos += len;
                }

                @Override
                public int read(ByteBuffer buf) {
                    int want = Math.min(buf.remaining(), (int) (bytes.length - pos));
                    if (want <= 0) {
                        return -1;
                    }
                    buf.put(bytes, (int) pos, want);
                    pos += want;
                    return want;
                }

                @Override
                public void readFully(ByteBuffer buf) {
                    int want = buf.remaining();
                    if (pos + want > bytes.length) {
                        throw new IllegalStateException("Unexpected EOF");
                    }
                    buf.put(bytes, (int) pos, want);
                    pos += want;
                }

                @Override
                public int read() {
                    int b = bais.read();
                    if (b >= 0) {
                        pos++;
                    }
                    return b;
                }
            };
        }
    }
}
