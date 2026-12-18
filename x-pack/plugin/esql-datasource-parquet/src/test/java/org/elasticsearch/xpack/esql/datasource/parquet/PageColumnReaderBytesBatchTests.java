/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridEncoder;
import org.apache.parquet.schema.PrimitiveType;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefArrayVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DirectBytesRefVector;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.CountingBreaker;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Tests for single-pass PLAIN BINARY batch decoding in {@link PageColumnReader}: geometric grow on
 * skewed pages, mid-chunk cap rewind parity, direct-{@link ByteBuffer} exact two-pass routing, and
 * {@link DecodeBuffers#ends} / {@link FlatBytesRefAccumulator#commitAfterConstantRun} alias safety.
 */
public class PageColumnReaderBytesBatchTests extends ESTestCase {

    public void testSinglePassGrowRewindDirectAndAliasSafety() throws Exception {
        testSinglePassSkewedGrowAndBoundedSlack();
        testMidChunkCapCrossingRewindsToExactSlowPath();
        testSkewedPartialPageParityAndBoundedRetainedCapacity();
        testNonEmptyOverEstimateWithinActualCapDoesNotEject();
        testDirectByteBufferPageStaysOnExactPath();
        testEndsReuseAcrossOptionalRequiredAndConstantBatches();
        testZeroPayloadOffsetsOnlyBoundary();
    }

    private void testSinglePassSkewedGrowAndBoundedSlack() throws IOException {
        // 1. Single skewed page: wide prefix (25 x 200 B = 5,000 B) + short unread tail (40 x 2 B = 80 B).
        // Reading the first 25 rows gives bound = 5,080 B, meanTotal = 1,954 B, initialEst = 2,140 B < 5,000 B,
        // forcing multiple growTail + resume steps on an initially empty accumulator.
        int wideCount = 25;
        int shortCount = 40;
        int totalRows = wideCount + shortCount;
        List<BytesRef> values = new ArrayList<>(totalRows);
        for (int i = 0; i < wideCount; i++) {
            values.add(new BytesRef(String.format(Locale.ROOT, "w%03d-", i) + "x".repeat(195)));
        }
        for (int i = 0; i < shortCount; i++) {
            values.add(new BytesRef(String.format(Locale.ROOT, "%02d", i)));
        }
        byte[] pagePayload = packPlain(values);
        DataPageV1 page = requiredPlainPage(BytesInput.from(pagePayload), totalRows);

        CountingBreaker breaker = new CountingBreaker();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker.service());
        BlockFactory factory = BlockFactory.builder(bigArrays).breaker(breaker).build();
        ColumnDescriptor desc = requiredDescriptor();
        ColumnInfo info = binaryInfo(desc);

        List<BytesRefBlock> blocks = new ArrayList<>();
        try (PageColumnReader pcr = new PageColumnReader(pages(totalRows, page), desc, info, RowRanges.all(totalRows))) {
            BytesRefBlock skewed = (BytesRefBlock) pcr.readBatch(wideCount, factory);
            blocks.add(skewed);
            BytesRefVector vec = skewed.asVector();
            assertThat(vec, instanceOf(DirectBytesRefVector.class));
            int actualTotal = values.subList(0, wideCount).stream().mapToInt(b -> b.length).sum();
            long maxExpectedRam = RamUsageEstimator.alignObjectSize(16L + ArrayUtil.oversize(actualTotal, Byte.BYTES)) + RamUsageEstimator
                .sizeOf(new int[wideCount + 1]) + RamUsageEstimator.shallowSizeOfInstance(DirectBytesRefVector.class)
                + Block.PAGE_MEM_OVERHEAD_PER_BLOCK + 512L;
            assertThat("growTail slack must stay bounded by oversize + headroom", vec.ramBytesUsed(), lessThanOrEqualTo(maxExpectedRam));

            blocks.add((BytesRefBlock) pcr.readBatch(shortCount, factory));
            assertBlocksValues(blocks, values);
        } finally {
            Releasables.close(blocks);
        }
        assertEquals(0L, breaker.used());

        // 2. Non-empty accumulator: page 1 commits 4 x 10 B (length > 0), page 2 has the skewed 25 wide + 40 short
        // layout; reading 4 + 25 = 29 rows forces growTail + resume with length > 0.
        List<BytesRef> p1Values = new ArrayList<>(4);
        for (int i = 0; i < 4; i++) {
            p1Values.add(new BytesRef(String.format(Locale.ROOT, "p1-%07d", i)));
        }
        List<BytesRef> multiExpected = new ArrayList<>(p1Values);
        multiExpected.addAll(values);
        byte[] p1Payload = packPlain(p1Values);
        List<BytesRefBlock> multiBlocks = new ArrayList<>();
        try (
            PageColumnReader pcr = new PageColumnReader(
                pages(
                    multiExpected.size(),
                    requiredPlainPage(BytesInput.from(p1Payload), 4),
                    requiredPlainPage(BytesInput.from(pagePayload), totalRows)
                ),
                desc,
                info,
                RowRanges.all(multiExpected.size())
            )
        ) {
            BytesRefBlock grown = (BytesRefBlock) pcr.readBatch(4 + wideCount, factory);
            multiBlocks.add(grown);
            BytesRefVector vec = grown.asVector();
            assertThat(vec, instanceOf(DirectBytesRefVector.class));
            int actualTotal = multiExpected.subList(0, 4 + wideCount).stream().mapToInt(b -> b.length).sum();
            long maxExpectedRam = RamUsageEstimator.alignObjectSize(16L + ArrayUtil.oversize(actualTotal, Byte.BYTES)) + RamUsageEstimator
                .sizeOf(new int[4 + wideCount + 1]) + RamUsageEstimator.shallowSizeOfInstance(DirectBytesRefVector.class)
                + Block.PAGE_MEM_OVERHEAD_PER_BLOCK + 512L;
            assertThat("non-empty growTail slack must stay bounded", vec.ramBytesUsed(), lessThanOrEqualTo(maxExpectedRam));

            multiBlocks.add((BytesRefBlock) pcr.readBatch(shortCount, factory));
            assertBlocksValues(multiBlocks, multiExpected);
        } finally {
            Releasables.close(multiBlocks);
        }
        assertEquals(0L, breaker.used());
    }

    private void testMidChunkCapCrossingRewindsToExactSlowPath() throws IOException {
        // Chunk 1 (page 1): 8 distinct 10 B values -> 80 B committed in flat.
        // Chunk 2 (page 2): 6 short 4 B values (24 B) + 4 wide 40 B values (160 B) -> total 184 B.
        // Chunk 3 (same page 2): 3 values read in the next batch to verify post-batch decoder position.
        // Cap allows 80 + 80 = 160 B payload + offsets: chunk 2's clamped initialEst fits chunk 2's prefix,
        // then crosses the cap mid-chunk, rewinds to chunkStartPos, and matches the direct-buffer exact path.
        int batch1MaxRows = 18;
        int page1Rows = 8;
        int page2Rows = 13;
        int totalRows = page1Rows + page2Rows;
        List<BytesRef> values = new ArrayList<>(totalRows);
        for (int i = 0; i < page1Rows; i++) {
            values.add(new BytesRef(String.format(Locale.ROOT, "p1-%07d", i)));
        }
        for (int i = 0; i < 6; i++) {
            values.add(new BytesRef(String.format(Locale.ROOT, "s-%02d", i)));
        }
        for (int i = 0; i < 4; i++) {
            values.add(new BytesRef(String.format(Locale.ROOT, "wide-%035d", i)));
        }
        for (int i = 0; i < 3; i++) {
            values.add(new BytesRef("tail-" + i));
        }

        byte[] p1Bytes = packPlain(values.subList(0, page1Rows));
        byte[] p2Bytes = packPlain(values.subList(page1Rows, totalRows));
        long tightCap = (batch1MaxRows + 1L) * Integer.BYTES + 160L;

        List<BytesRefBlock> heapBlocks = readTwoPageBatches(p1Bytes, page1Rows, p2Bytes, page2Rows, batch1MaxRows, tightCap, false);
        List<BytesRefBlock> directBlocks = readTwoPageBatches(p1Bytes, page1Rows, p2Bytes, page2Rows, batch1MaxRows, tightCap, true);
        try {
            assertEquals(2, heapBlocks.size());
            assertEquals(2, directBlocks.size());
            assertThat(heapBlocks.get(0).asVector(), instanceOf(BytesRefArrayVector.class));
            assertThat(directBlocks.get(0).asVector(), instanceOf(BytesRefArrayVector.class));
            assertBlocksValues(heapBlocks, values);
            assertBlocksValues(directBlocks, values);
        } finally {
            Releasables.close(heapBlocks);
            Releasables.close(directBlocks);
        }
    }

    private void testSkewedPartialPageParityAndBoundedRetainedCapacity() throws IOException {
        // 4 distinct 10 B values followed by 4 unread 100 B values under a 70 B cap (50 B payload after
        // 5 int offsets = 20 B): initialEst = 297 B > 50 B cap, while actual 40 B <= 50 B cap.
        // Heap and direct must both return DirectBytesRefVector and retain <= 50 B payload backing.
        int totalRows = 8;
        List<BytesRef> values = new ArrayList<>(totalRows);
        for (int i = 0; i < 4; i++) {
            values.add(new BytesRef(String.format(Locale.ROOT, "fit-%06d", i)));
        }
        for (int i = 4; i < totalRows; i++) {
            values.add(new BytesRef(String.format(Locale.ROOT, "wide-%095d", i)));
        }
        byte[] payload = packPlain(values);
        long cap = 70L;
        int maxPayloadCap = 50;
        long maxDirectVectorRam = RamUsageEstimator.shallowSizeOfInstance(DirectBytesRefVector.class) + RamUsageEstimator
            .shallowSizeOfInstance(org.elasticsearch.compute.data.BytesRefVectorBlock.class) + Block.PAGE_MEM_OVERHEAD_PER_BLOCK
            + RamUsageEstimator.sizeOf(new byte[maxPayloadCap]) + RamUsageEstimator.sizeOf(new int[5]);

        for (boolean direct : new boolean[] { false, true }) {
            CountingBreaker breaker = new CountingBreaker();
            BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker.service());
            BlockFactory factory = BlockFactory.builder(bigArrays).breaker(breaker).maxPrimitiveArraySize(cap).build();
            ColumnDescriptor desc = requiredDescriptor();
            ColumnInfo info = binaryInfo(desc);
            DataPageV1 page = requiredPlainPage(direct ? directBytesInput(payload) : BytesInput.from(payload), totalRows);

            List<BytesRefBlock> blocks = new ArrayList<>();
            try (PageColumnReader pcr = new PageColumnReader(pages(totalRows, page), desc, info, RowRanges.all(totalRows))) {
                BytesRefBlock batch1 = (BytesRefBlock) pcr.readBatch(4, factory);
                blocks.add(batch1);
                BytesRefVector vec1 = batch1.asVector();
                assertThat(
                    "skewed partial page must keep DirectBytesRefVector (direct=" + direct + ")",
                    vec1,
                    instanceOf(DirectBytesRefVector.class)
                );
                assertThat(
                    "retained flat backing must not exceed cap (direct=" + direct + ")",
                    vec1.ramBytesUsed(),
                    lessThanOrEqualTo(maxDirectVectorRam)
                );

                BytesRefBlock batch2 = (BytesRefBlock) pcr.readBatch(4, factory);
                blocks.add(batch2);
                assertThat(batch2.asVector(), instanceOf(BytesRefArrayVector.class));
                assertBlocksValues(blocks, values);
            } finally {
                Releasables.close(blocks);
            }
            assertEquals(0L, breaker.used());
        }
    }

    private void testNonEmptyOverEstimateWithinActualCapDoesNotEject() throws IOException {
        // Page 1: 4 distinct 10 B values = 40 B committed in flat.
        // Page 2: 4 distinct 5 B values (20 B) + 4 unread 100 B values (400 B) in the same page:
        // reading 4 from page 2 yields bound = 420 B, meanTotal = 210 B, initialEst = 287 B > remaining 30 B cap,
        // while actual chunk bytes (20 B) fit under the 70 B payload cap. Must stay DirectBytesRefVector.
        int batchRows = 8;
        int totalRows = 12;
        List<BytesRef> p1Values = new ArrayList<>(4);
        for (int i = 0; i < 4; i++) {
            p1Values.add(new BytesRef(String.format(Locale.ROOT, "fit-%06d", i)));
        }
        List<BytesRef> p2Values = new ArrayList<>(8);
        for (int i = 0; i < 4; i++) {
            p2Values.add(new BytesRef(String.format(Locale.ROOT, "ok-%02d", i)));
        }
        for (int i = 4; i < 8; i++) {
            p2Values.add(new BytesRef(String.format(Locale.ROOT, "tail-%095d", i)));
        }
        List<BytesRef> expected = new ArrayList<>(p1Values);
        expected.addAll(p2Values);
        byte[] p1Bytes = packPlain(p1Values);
        byte[] p2Bytes = packPlain(p2Values);
        long cap = (batchRows + 1L) * Integer.BYTES + 70L;

        CountingBreaker breaker = new CountingBreaker();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker.service());
        BlockFactory factory = BlockFactory.builder(bigArrays).breaker(breaker).maxPrimitiveArraySize(cap).build();
        ColumnDescriptor desc = requiredDescriptor();
        ColumnInfo info = binaryInfo(desc);

        List<BytesRefBlock> blocks = new ArrayList<>();
        try (
            PageColumnReader pcr = new PageColumnReader(
                pages(totalRows, requiredPlainPage(BytesInput.from(p1Bytes), 4), requiredPlainPage(BytesInput.from(p2Bytes), 8)),
                desc,
                info,
                RowRanges.all(totalRows)
            )
        ) {
            BytesRefBlock batch = (BytesRefBlock) pcr.readBatch(batchRows, factory);
            blocks.add(batch);
            assertThat("over-estimate must not eject when actual bytes fit", batch.asVector(), instanceOf(DirectBytesRefVector.class));
            blocks.add((BytesRefBlock) pcr.readBatch(4, factory));
            assertBlocksValues(blocks, expected);
        } finally {
            Releasables.close(blocks);
        }
        assertEquals(0L, breaker.used());
    }

    private void testDirectByteBufferPageStaysOnExactPath() throws IOException {
        int totalRows = 30;
        List<BytesRef> values = new ArrayList<>(totalRows);
        for (int i = 0; i < 20; i++) {
            values.add(new BytesRef("a"));
        }
        for (int i = 20; i < totalRows; i++) {
            values.add(new BytesRef("direct-wide-" + "z".repeat(150) + i));
        }
        byte[] payload = packPlain(values);
        DataPageV1 directPage = requiredPlainPage(directBytesInput(payload), totalRows);

        CountingBreaker breaker = new CountingBreaker();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker.service());
        BlockFactory factory = BlockFactory.builder(bigArrays).breaker(breaker).build();
        ColumnDescriptor desc = requiredDescriptor();
        ColumnInfo info = binaryInfo(desc);

        List<BytesRefBlock> blocks = new ArrayList<>();
        try (PageColumnReader pcr = new PageColumnReader(pages(totalRows, directPage), desc, info, RowRanges.all(totalRows))) {
            blocks.add((BytesRefBlock) pcr.readBatch(10, factory));
            blocks.add((BytesRefBlock) pcr.readBatch(20, factory));
            assertThat(blocks.get(1).asVector(), instanceOf(DirectBytesRefVector.class));
            assertBlocksValues(blocks, values);
        } finally {
            Releasables.close(blocks);
        }
        assertEquals(0L, breaker.used());
    }

    private void testEndsReuseAcrossOptionalRequiredAndConstantBatches() throws IOException {
        // 1. Optional reader sharing one DecodeBuffers.ends array across a batch with nulls (nonNull=32)
        // and a following null-free batch at smaller n=8 (into flat).
        List<BytesRef> optExpected = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            optExpected.add(i % 5 == 0 ? null : new BytesRef("opt-" + i));
        }
        for (int i = 0; i < 8; i++) {
            optExpected.add(new BytesRef("nf-" + i));
        }
        byte[] optPage1 = packOptionalV1Page(optExpected.subList(0, 40));
        byte[] optPage2 = packOptionalV1Page(optExpected.subList(40, 48));

        CountingBreaker breaker = new CountingBreaker();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker.service());
        BlockFactory factory = BlockFactory.builder(bigArrays).breaker(breaker).build();
        ColumnDescriptor optDesc = optionalDescriptor();
        ColumnInfo optInfo = binaryInfo(optDesc);
        List<BytesRefBlock> optBlocks = new ArrayList<>();
        try (
            PageColumnReader pcr = new PageColumnReader(
                pages(48, optionalPlainPage(optPage1, 40), optionalPlainPage(optPage2, 8)),
                optDesc,
                optInfo,
                RowRanges.all(48)
            )
        ) {
            optBlocks.add((BytesRefBlock) pcr.readBatch(40, factory));
            BytesRefBlock nullFree = (BytesRefBlock) pcr.readBatch(8, factory);
            optBlocks.add(nullFree);
            assertThat(nullFree.asVector(), instanceOf(DirectBytesRefVector.class));
            assertBlocksValues(optBlocks, optExpected);
        } finally {
            Releasables.close(optBlocks);
        }
        assertEquals(0L, breaker.used());

        // 2. Required reader: large chunk (n=48) grows ends -> smaller constant run (times=10) broken by
        // chunk (n=5) via commitAfterConstantRun -> smaller chunk (n=6) with stale ends tail untouched.
        List<BytesRef> reqExpected = new ArrayList<>();
        for (int i = 0; i < 48; i++) {
            reqExpected.add(new BytesRef("large-" + i));
        }
        BytesRef constant = new BytesRef("const-val");
        for (int i = 0; i < 10; i++) {
            reqExpected.add(constant);
        }
        for (int i = 0; i < 5; i++) {
            reqExpected.add(new BytesRef("break-" + i));
        }
        for (int i = 0; i < 6; i++) {
            reqExpected.add(new BytesRef("small-" + i));
        }

        ColumnDescriptor reqDesc = requiredDescriptor();
        ColumnInfo reqInfo = binaryInfo(reqDesc);
        List<BytesRefBlock> reqBlocks = new ArrayList<>();
        try (
            PageColumnReader pcr = new PageColumnReader(
                pages(
                    reqExpected.size(),
                    requiredPlainPage(BytesInput.from(packPlain(reqExpected.subList(0, 48))), 48),
                    requiredPlainPage(BytesInput.from(packPlain(reqExpected.subList(48, 58))), 10),
                    requiredPlainPage(BytesInput.from(packPlain(reqExpected.subList(58, 63))), 5),
                    requiredPlainPage(BytesInput.from(packPlain(reqExpected.subList(63, 69))), 6)
                ),
                reqDesc,
                reqInfo,
                RowRanges.all(reqExpected.size())
            )
        ) {
            reqBlocks.add((BytesRefBlock) pcr.readBatch(48, factory));
            BytesRefBlock constBreak = (BytesRefBlock) pcr.readBatch(15, factory);
            reqBlocks.add(constBreak);
            assertThat(constBreak.asVector(), instanceOf(DirectBytesRefVector.class));
            reqBlocks.add((BytesRefBlock) pcr.readBatch(6, factory));
            assertBlocksValues(reqBlocks, reqExpected);
        } finally {
            Releasables.close(reqBlocks);
        }
        assertEquals(0L, breaker.used());
    }

    private List<BytesRefBlock> readTwoPageBatches(
        byte[] p1Bytes,
        int page1Rows,
        byte[] p2Bytes,
        int page2Rows,
        int batch1MaxRows,
        long cap,
        boolean direct
    ) throws IOException {
        CountingBreaker breaker = new CountingBreaker();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker.service());
        BlockFactory factory = BlockFactory.builder(bigArrays).breaker(breaker).maxPrimitiveArraySize(cap).build();
        ColumnDescriptor desc = requiredDescriptor();
        ColumnInfo info = binaryInfo(desc);
        DataPageV1 p1 = requiredPlainPage(direct ? directBytesInput(p1Bytes) : BytesInput.from(p1Bytes), page1Rows);
        DataPageV1 p2 = requiredPlainPage(direct ? directBytesInput(p2Bytes) : BytesInput.from(p2Bytes), page2Rows);
        int totalRows = page1Rows + page2Rows;
        List<BytesRefBlock> blocks = new ArrayList<>();
        boolean success = false;
        try (PageColumnReader pcr = new PageColumnReader(pages(totalRows, p1, p2), desc, info, RowRanges.all(totalRows))) {
            blocks.add((BytesRefBlock) pcr.readBatch(batch1MaxRows, factory));
            blocks.add((BytesRefBlock) pcr.readBatch(totalRows - batch1MaxRows, factory));
            success = true;
            return blocks;
        } finally {
            if (success == false) {
                Releasables.close(blocks);
            }
        }
    }

    private static void assertBlocksValues(List<BytesRefBlock> blocks, List<BytesRef> expected) {
        BytesRef scratch = new BytesRef();
        int row = 0;
        for (BytesRefBlock block : blocks) {
            for (int p = 0; p < block.getPositionCount(); p++, row++) {
                BytesRef exp = expected.get(row);
                if (exp == null) {
                    assertTrue("expected null at row " + row, block.isNull(p));
                } else {
                    assertFalse("expected non-null at row " + row, block.isNull(p));
                    assertEquals("row " + row, exp, block.getBytesRef(p, scratch));
                }
            }
        }
        assertEquals(expected.size(), row);
    }

    private void testZeroPayloadOffsetsOnlyBoundary() throws IOException {
        int maxRows = 4;
        long offsetsBytes = (maxRows + 1L) * Integer.BYTES;
        List<BytesRef> emptyValues = List.of(new BytesRef(), new BytesRef(), new BytesRef(), new BytesRef());
        byte[] optionalPayload = packOptionalV1Page(emptyValues);
        ColumnDescriptor desc = optionalDescriptor();
        ColumnInfo info = binaryInfo(desc);

        // Below offsets-only budget: flat path would exceed maxPrimitiveArraySize with offsets alone, so slow path runs.
        CountingBreaker belowBreaker = new CountingBreaker();
        BigArrays belowArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, belowBreaker.service());
        BlockFactory belowFactory = BlockFactory.builder(belowArrays)
            .breaker(belowBreaker)
            .maxPrimitiveArraySize(offsetsBytes - Integer.BYTES)
            .build();
        try (
            PageColumnReader pcr = new PageColumnReader(
                pages(maxRows, optionalPlainPage(optionalPayload, maxRows)),
                desc,
                info,
                RowRanges.all(maxRows)
            )
        ) {
            try (BytesRefBlock block = (BytesRefBlock) pcr.readBatch(maxRows, belowFactory)) {
                assertThat(block.asVector(), instanceOf(BytesRefArrayVector.class));
                assertBlocksValues(List.of(block), emptyValues);
            }
        }
        assertEquals(0L, belowBreaker.used());

        // At equality: offsets-only budget accommodates zero-payload flat storage directly.
        CountingBreaker exactBreaker = new CountingBreaker();
        BigArrays exactArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, exactBreaker.service());
        BlockFactory exactFactory = BlockFactory.builder(exactArrays).breaker(exactBreaker).maxPrimitiveArraySize(offsetsBytes).build();
        try (
            PageColumnReader pcr = new PageColumnReader(
                pages(maxRows, optionalPlainPage(optionalPayload, maxRows)),
                desc,
                info,
                RowRanges.all(maxRows)
            )
        ) {
            try (BytesRefBlock block = (BytesRefBlock) pcr.readBatch(maxRows, exactFactory)) {
                assertThat(block.asVector(), instanceOf(DirectBytesRefVector.class));
                assertBlocksValues(List.of(block), emptyValues);
            }
        }
        assertEquals(0L, exactBreaker.used());
    }

    private static ColumnDescriptor requiredDescriptor() {
        return new ColumnDescriptor(
            new String[] { "s" },
            new PrimitiveType(PrimitiveType.Repetition.REQUIRED, PrimitiveType.PrimitiveTypeName.BINARY, "s"),
            0,
            0
        );
    }

    private static ColumnDescriptor optionalDescriptor() {
        return new ColumnDescriptor(
            new String[] { "s" },
            new PrimitiveType(PrimitiveType.Repetition.OPTIONAL, PrimitiveType.PrimitiveTypeName.BINARY, "s"),
            0,
            1
        );
    }

    private static ColumnInfo binaryInfo(ColumnDescriptor desc) {
        return new ColumnInfo(desc, PrimitiveType.PrimitiveTypeName.BINARY, DataType.KEYWORD, desc.getMaxDefinitionLevel(), 0, null);
    }

    private static DataPageV1 requiredPlainPage(BytesInput bytes, int count) {
        return new DataPageV1(
            bytes,
            count,
            Math.toIntExact(bytes.size()),
            new BinaryStatistics(),
            Encoding.RLE,
            Encoding.RLE,
            Encoding.PLAIN
        );
    }

    private static DataPageV1 optionalPlainPage(byte[] bytes, int count) {
        return new DataPageV1(
            BytesInput.from(bytes),
            count,
            bytes.length,
            new BinaryStatistics(),
            Encoding.RLE,
            Encoding.RLE,
            Encoding.PLAIN
        );
    }

    private static PageReader pages(long total, DataPage... dataPages) {
        List<DataPage> list = new ArrayList<>(Arrays.asList(dataPages));
        return new PageReader() {
            @Override
            public @Nullable DictionaryPage readDictionaryPage() {
                return null;
            }

            @Override
            public long getTotalValueCount() {
                return total;
            }

            @Override
            public @Nullable DataPage readPage() {
                return list.isEmpty() ? null : list.remove(0);
            }
        };
    }

    private static byte[] packPlain(List<BytesRef> values) {
        int len = 0;
        for (BytesRef v : values) {
            if (v != null) {
                len += Integer.BYTES + v.length;
            }
        }
        byte[] packed = new byte[len];
        int pos = 0;
        for (BytesRef v : values) {
            if (v == null) {
                continue;
            }
            int n = v.length;
            packed[pos] = (byte) n;
            packed[pos + 1] = (byte) (n >>> 8);
            packed[pos + 2] = (byte) (n >>> 16);
            packed[pos + 3] = (byte) (n >>> 24);
            pos += Integer.BYTES;
            System.arraycopy(v.bytes, v.offset, packed, pos, n);
            pos += n;
        }
        return packed;
    }

    private static byte[] packOptionalV1Page(List<BytesRef> values) throws IOException {
        byte[] defs;
        try (
            RunLengthBitPackingHybridEncoder defEncoder = new RunLengthBitPackingHybridEncoder(
                1,
                values.size(),
                values.size(),
                HeapByteBufferAllocator.getInstance()
            )
        ) {
            for (BytesRef v : values) {
                defEncoder.writeInt(v == null ? 0 : 1);
            }
            defs = defEncoder.toBytes().toByteArray();
        }
        byte[] vals = packPlain(values);
        ByteArrayOutputStream out = new ByteArrayOutputStream(Integer.BYTES + defs.length + vals.length);
        out.write(defs.length);
        out.write(defs.length >>> 8);
        out.write(defs.length >>> 16);
        out.write(defs.length >>> 24);
        out.write(defs);
        out.write(vals);
        return out.toByteArray();
    }

    private static BytesInput directBytesInput(byte[] bytes) {
        ByteBuffer direct = ByteBuffer.allocateDirect(bytes.length).order(ByteOrder.LITTLE_ENDIAN);
        direct.put(bytes).flip();
        return BytesInput.from(direct);
    }
}
