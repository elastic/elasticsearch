/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ByteRegionInputStream;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;
import org.elasticsearch.xpack.esql.datasources.spi.StripeStatsSink;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;

/**
 * Differential parity tests for the validated UTF-8 {@code byte[]} CSV fast path
 * ({@link CsvByteRecordReader} + byte overloads in {@link CsvTokenizerKernel}) against the
 * existing {@code char[]} direct-to-block path.
 */
public class CsvBytePathParityTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    @After
    public void clearWarningHeaders() {
        if (threadContext != null) {
            threadContext.stashContext();
        }
    }

    public void testHotTypesAndSpaceDateImmutability() throws IOException {
        List<DatasetField> schema = List.of(
            col("id", DataType.LONG),
            col("cnt", DataType.INTEGER),
            col("val", DataType.DOUBLE),
            col("flag", DataType.BOOLEAN),
            col("ts", DataType.DATETIME),
            col("ts_ns", DataType.DATE_NANOS),
            col("kw", DataType.KEYWORD),
            col("txt", DataType.TEXT)
        );
        String csv = "1,42,3.14,true,2026-01-02 03:04:05,2026-01-02T03:04:05.123456789Z,alpha,hello world\n"
            + "-9999999999,-7,-0.5,false,2026-05-06 07:08:09.123,2026-05-06T07:08:09.000000001Z,бета,日本語\r\n"
            + "0,0,1e5,true,2026-12-19,2026-12-19T23:59:59Z,\"quoted \"\"x\"\"\",\"multi\nline\"";
        List<List<Object>> rows = assertParity(
            Map.of("multiline_fields", true),
            schema,
            null,
            csv,
            true,
            true,
            0,
            ErrorPolicy.STRICT,
            64 * 1024
        );
        assertEquals(3, rows.size());
        assertEquals(1L, rows.get(0).get(0));
        assertEquals(new BytesRef("бета"), rows.get(1).get(6));
        assertEquals(new BytesRef("quoted \"x\""), rows.get(2).get(6));
        assertEquals(new BytesRef("multi\nline"), rows.get(2).get(7));
    }

    public void testSignedByteNonAsciiAndWhitespace() throws IOException {
        List<DatasetField> schema = List.of(col("a", DataType.KEYWORD), col("b", DataType.LONG), col("c", DataType.TEXT));
        String csv = "привет,10,мир\n" + "кириллица,20,текст\n" + "  東京  , 30 ,  🚀  \n" + "\u00A0nb\u00A0,40,end\n";
        assertParity(Map.of("trim_spaces", true), schema, null, csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        assertParity(Map.of("trim_spaces", false), schema, null, csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
    }

    public void testEmojiMaxFieldSize() throws IOException {
        List<DatasetField> schema = List.of(col("a", DataType.KEYWORD), col("b", DataType.KEYWORD));
        // Each emoji is 4 UTF-8 bytes and 2 UTF-16 chars.
        // 5 emojis = 20 UTF-8 bytes, 10 UTF-16 chars (MUST pass max_field_size=10).
        // 6 emojis = 24 UTF-8 bytes, 12 UTF-16 chars (MUST fail max_field_size=10).
        String fiveEmoji = "🚀".repeat(5);
        String sixEmoji = "🚀".repeat(6);
        String csv = fiveEmoji + ",ok\n" + sixEmoji + ",too_long\n" + "abc,fine\n";
        List<List<Object>> rows = assertParity(
            Map.of("max_field_size", 10),
            schema,
            List.of("a"),
            csv,
            true,
            true,
            0,
            skipRow(),
            64 * 1024
        );
        assertEquals(2, rows.size());
        assertEquals(new BytesRef(fiveEmoji), rows.get(0).get(0));
        assertEquals(new BytesRef("abc"), rows.get(1).get(0));

        // Unprojected field cap must also count UTF-16 chars, not UTF-8 bytes.
        String csvUnproj = "ok," + fiveEmoji + "\n" + "drop," + sixEmoji + "\n";
        List<List<Object>> rowsUnproj = assertParity(
            Map.of("max_field_size", 10),
            schema,
            List.of("a"),
            csvUnproj,
            true,
            true,
            0,
            skipRow(),
            64 * 1024
        );
        assertEquals(1, rowsUnproj.size());
        assertEquals(new BytesRef("ok"), rowsUnproj.get(0).get(0));

        // Quoted emoji field cap.
        String csvQuoted = "\"" + fiveEmoji + "\",ok\n\"" + sixEmoji + "\",drop\n";
        List<List<Object>> rowsQuoted = assertParity(
            Map.of("max_field_size", 10),
            schema,
            List.of("a"),
            csvQuoted,
            true,
            true,
            0,
            skipRow(),
            64 * 1024
        );
        assertEquals(1, rowsQuoted.size());
        assertEquals(new BytesRef(fiveEmoji), rowsQuoted.get(0).get(0));
    }

    public void testQuotedEscapesAndMalformedRecovery() throws IOException {
        List<DatasetField> schema = List.of(col("a", DataType.KEYWORD), col("b", DataType.KEYWORD), col("c", DataType.LONG));
        String csv = "\"a,b\",\"c\"\"d\",1\n" + "\"e\\\"f\",\"g\\th\",2\n" + "plain\\nval,raw,3\n" + "\"x\"trailing,y,4\n" + "z,w,5\n";
        Map<String, Object> opts = Map.of("escape", "\\", "quote", "\"", "mode", "quoted");
        assertParity(opts, schema, null, csv, true, true, 0, skipRow(), 64 * 1024);
        assertParity(opts, schema, List.of("a", "c"), csv, true, true, 0, skipRow(), 64 * 1024);

        // Malformed quote-reopening recovery ("a" "b spanning a newline) under multiline_fields: true.
        String malformed = "\"a\" \"b\nstill\",2,3\nok,y,4\n";
        assertParity(Map.of("mode", "quoted", "multiline_fields", true), schema, null, malformed, true, true, 0, skipRow(), 64 * 1024);
    }

    public void testCountStarAndBoundedProjection() throws IOException {
        List<DatasetField> schema = List.of(
            col("a", DataType.LONG),
            col("b", DataType.KEYWORD),
            col("c", DataType.KEYWORD),
            col("d", DataType.LONG)
        );
        String csv = "1,x,y,10\n" + "2,\"hello,world\",\"\"\"q\"\"\",20\n" + "3,z,w,30\n";
        List<List<Object>> countRows = assertParity(Map.of(), schema, List.of(), csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        assertEquals(3, countRows.size());
        assertEquals(0, countRows.get(0).size());

        List<List<Object>> bounded = assertParity(Map.of(), schema, List.of("a"), csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        assertEquals(3, bounded.size());
        assertEquals(1L, bounded.get(0).get(0));
        assertEquals(2L, bounded.get(1).get(0));
        assertEquals(3L, bounded.get(2).get(0));

        // Whitespace quote char must NOT take structural fast path (must agree with char[] path).
        String wsQuoteCsv = "1, x ,y,10\n2,a,b,20\n";
        assertParity(Map.of("quote", " "), schema, List.of(), wsQuoteCsv, true, true, 0, skipRow(), 64 * 1024);
        assertParity(Map.of("quote", " "), schema, List.of("a"), wsQuoteCsv, true, true, 0, skipRow(), 64 * 1024);
    }

    public void testInvalidUtf8FallsBackToCharPath() throws IOException {
        List<DatasetField> schema = List.of(col("a", DataType.KEYWORD), col("b", DataType.LONG));
        byte[] badUtf8 = new byte[] { 'o', 'k', ',', '1', '\n', (byte) 0xFF, (byte) 0xFE, ',', '2', '\n', 'z', ',', '3', '\n' };
        assertParityBytes(Map.of(), schema, null, badUtf8, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
    }

    public void testBomAndNonFirstSplitHeaderBinding() throws IOException {
        List<DatasetField> schema = List.of(col("a", DataType.LONG), col("b", DataType.KEYWORD));
        byte[] bom = new byte[] { (byte) 0xEF, (byte) 0xBB, (byte) 0xBF };
        byte[] body = "1,one\n2,two\n".getBytes(StandardCharsets.UTF_8);
        byte[] withBom = new byte[bom.length + body.length];
        System.arraycopy(bom, 0, withBom, 0, bom.length);
        System.arraycopy(body, 0, withBom, bom.length, body.length);
        List<List<Object>> bomRows = assertParityBytes(Map.of(), schema, null, withBom, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        assertEquals(2, bomRows.size());
        assertEquals(1L, bomRows.get(0).get(0));
        assertEquals(new BytesRef("one"), bomRows.get(0).get(1));

        // Non-first split with header_row: true binds by context.fileHeaderColumns().
        byte[] splitBody = "two,2\nthree,3\n".getBytes(StandardCharsets.UTF_8);
        CsvFormatReader reader = (CsvFormatReader) baseReader().withConfig(Map.of("header_row", true));
        FormatReadContext ctx = FormatReadContext.builder()
            .batchSize(16)
            .errorPolicy(ErrorPolicy.STRICT)
            .firstSplit(false)
            .recordAligned(true)
            .splitStartByte(10)
            .readSchema(schema)
            .fileHeaderColumns(List.of("b", "a"))
            .build();
        List<List<Object>> byteRows = collectByteRegion(reader, ctx, splitBody);
        List<List<Object>> charRows = collectPlainStream(reader, ctx, splitBody);
        assertEquals(charRows, byteRows);
        assertEquals(2L, byteRows.get(0).get(0));
        assertEquals(new BytesRef("two"), byteRows.get(0).get(1));
    }

    public void testNullValueAndCommentFiltering() throws IOException {
        List<DatasetField> schema = List.of(col("id", DataType.LONG), col("kw", DataType.KEYWORD), col("n", DataType.LONG));
        String csv = "# raw comment\n"
            + "  # indented comment\n"
            + "1,NA,null\n"
            + "2,\"\",NULL\n"
            + "3,, 0 \n"
            + "\"# quoted comment\",x,4\n";
        assertParity(Map.of("comment", "#", "null_value", "NA"), schema, null, csv, true, true, 0, skipRow(), 64 * 1024);
        assertParity(Map.of("comment", "#", "null_value", ""), schema, null, csv, true, true, 0, skipRow(), 64 * 1024);
        assertParity(
            Map.of("comment", "#", "null_value", " 0 ", "trim_spaces", false),
            schema,
            null,
            csv,
            true,
            true,
            0,
            skipRow(),
            64 * 1024
        );
    }

    public void testUnpairedSurrogateNullValueFallsBackToCharPath() throws IOException {
        assertFalse(CsvByteRecordReader.isEligible(optionsWithNullValue("\uD800")));
        assertFalse(CsvByteRecordReader.isEligible(optionsWithNullValue("\uDC00")));
        assertFalse(CsvByteRecordReader.isEligible(optionsWithNullValue("a\uD800b")));
        assertFalse(CsvByteRecordReader.isEligible(optionsWithNullValue("\uDC00\uD800")));
        assertFalse(CsvByteRecordReader.isEligible(optionsWithNullValue("\uD83D\uDE00\uD800")));
        assertTrue(CsvByteRecordReader.isEligible(optionsWithNullValue("\uD83D\uDE00")));

        List<DatasetField> schema = List.of(col("id", DataType.LONG), col("kw", DataType.KEYWORD));
        String csv = "1,?\n2,ok\n";
        List<List<Object>> rows = assertParity(
            Map.of("null_value", "\uD800"),
            schema,
            null,
            csv,
            true,
            true,
            0,
            ErrorPolicy.STRICT,
            64 * 1024
        );
        assertEquals(2, rows.size());
        assertEquals(1L, rows.get(0).get(0));
        assertEquals(new BytesRef("?"), rows.get(0).get(1));
        assertEquals(2L, rows.get(1).get(0));
        assertEquals(new BytesRef("ok"), rows.get(1).get(1));
    }

    private static CsvFormatOptions optionsWithNullValue(String nullValue) {
        return new CsvFormatOptions(
            ',',
            '"',
            '\\',
            "//",
            nullValue,
            StandardCharsets.UTF_8,
            null,
            CsvFormatOptions.DEFAULT_MAX_FIELD_SIZE,
            CsvFormatOptions.MultiValueSyntax.NONE,
            true,
            CsvFormatOptions.DEFAULT_COLUMN_PREFIX,
            true,
            true,
            false,
            0,
            false
        );
    }

    public void testMaxRecordBytesDrainAndLineTerminators() throws IOException {
        List<DatasetField> schema = List.of(col("a", DataType.KEYWORD), col("b", DataType.LONG));
        String csv = "ok,1\r" + "this_record_is_way_longer_than_the_configured_cap,2\r\n" + "after,3\n" + "eof,4";
        List<List<Object>> rows = assertParity(Map.of(), schema, null, csv, true, true, 0, skipRow(), 16);
        assertEquals(3, rows.size());
        assertEquals(new BytesRef("ok"), rows.get(0).get(0));
        assertEquals(new BytesRef("after"), rows.get(1).get(0));
        assertEquals(new BytesRef("eof"), rows.get(2).get(0));

        // Direct unit test for CsvByteRecordReader byte offsets + failOnLineSpan + eligibility.
        byte[] data = "a,b\r\n\"line1\nline2\",2\n".getBytes(StandardCharsets.UTF_8);
        CsvByteRecordReader rr = new CsvByteRecordReader(data, 0, data.length, '"', ',', '\\', 1024, true, true);
        rr.failOnLineSpan();
        assertTrue(rr.nextRecord());
        assertEquals(5, rr.bytesRead());
        assertEquals(5, rr.lastRecordBytes());
        assertTrue(rr.lastRecordTerminated());
        assertTrue(rr.isStructurallySimple());
        ExternalClientException lineSpan = expectThrows(ExternalClientException.class, rr::nextRecord);
        assertTrue(lineSpan.getCause() instanceof CsvLogicalRecordReader.LineSpanningRecordException);

        // Non-UTF-8 encoding is ineligible.
        CsvFormatOptions latin1 = new CsvFormatOptions(
            ',',
            '"',
            '\\',
            "//",
            null,
            StandardCharsets.ISO_8859_1,
            null,
            CsvFormatOptions.DEFAULT_MAX_FIELD_SIZE,
            CsvFormatOptions.MultiValueSyntax.NONE,
            true,
            CsvFormatOptions.DEFAULT_COLUMN_PREFIX,
            true,
            true,
            false,
            0,
            false
        );
        assertFalse(CsvByteRecordReader.isEligible(latin1));
        assertTrue(CsvByteRecordReader.isEligible(CsvFormatOptions.DEFAULT));
    }

    public void testPlainModeNoQuotingAndNullByteBoundary() throws IOException {
        List<DatasetField> schema = List.of(col("k", DataType.KEYWORD), col("n", DataType.LONG));
        String csv = "one,1\ntwo,2\nthree,3\n";
        assertParity(Map.of("mode", "plain"), schema, null, csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        assertParity(Map.of("mode", "plain"), schema, List.of(), csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
    }

    public void testOverCapMultilineDrainClosingQuote() throws IOException {
        byte[] raw = "\"oversized\",1\nok,2\n".getBytes(StandardCharsets.UTF_8);
        CsvByteRecordReader rr = new CsvByteRecordReader(raw, 0, raw.length, '"', ',', '\\', 5, true, false);
        expectThrows(CsvRecordTooLargeException.class, rr::nextRecord);
        assertEquals(14, rr.bytesRead());
        assertTrue(rr.nextRecord());
        assertEquals("ok,2", new String(rr.buffer(), rr.recordStart(), rr.recordEnd() - rr.recordStart(), StandardCharsets.UTF_8));
        assertEquals(5, rr.lastRecordBytes());
        assertEquals(19, rr.bytesRead());
        assertTrue(rr.lastRecordTerminated());
        assertTrue(rr.isStructurallySimple());
        assertFalse(rr.nextRecord());

        List<DatasetField> schema = List.of(col("a", DataType.KEYWORD), col("b", DataType.LONG));
        List<List<Object>> rows = assertParity(
            Map.of("mode", "quoted", "multiline_fields", true),
            schema,
            null,
            "\"oversized\",1\nok,2\n",
            true,
            true,
            0,
            skipRow(),
            5
        );
        assertEquals(1, rows.size());
        assertEquals(new BytesRef("ok"), rows.get(0).get(0));
        assertEquals(2L, rows.get(0).get(1));
    }

    public void testSplitCrLfAcrossSiblingChunks() throws IOException {
        List<DatasetField> schema = List.of(col("a", DataType.KEYWORD), col("b", DataType.LONG));
        byte[] chunk1 = "a,1\r".getBytes(StandardCharsets.UTF_8);
        byte[] chunk2 = "\nb,2\n".getBytes(StandardCharsets.UTF_8);

        // COUNT(*) and projection parity on chunk 2 starting with LF after chunk 1's trailing CR.
        assertParityBytes(Map.of(), schema, List.of(), chunk1, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        assertParityBytes(Map.of(), schema, List.of(), chunk2, false, true, chunk1.length, ErrorPolicy.STRICT, 64 * 1024);
        List<List<Object>> c2Rows = assertParityBytes(
            Map.of(),
            schema,
            null,
            chunk2,
            false,
            true,
            chunk1.length,
            ErrorPolicy.STRICT,
            64 * 1024
        );
        assertEquals(1, c2Rows.size());
        assertEquals(new BytesRef("b"), c2Rows.get(0).get(0));
        assertEquals(2L, c2Rows.get(0).get(1));

        // Compare stripe fragments across sibling chunks for both byte and char paths.
        List<StripeFragment> byteFrags = collectSiblingStripes(schema, null, List.of(chunk1, chunk2), true, 4);
        List<StripeFragment> charFrags = collectSiblingStripes(schema, null, List.of(chunk1, chunk2), false, 4);
        assertEquals(charFrags, byteFrags);
        assertFalse(byteFrags.isEmpty());
    }

    public void testSharedReadSetupContracts() throws IOException {
        List<DatasetField> schema = List.of(col("a", DataType.KEYWORD), col("b", DataType.LONG));

        // 1. Valid UTF-8 containing NUL byte on first split must fail the text probe identically.
        byte[] withNul = new byte[] { 'a', ',', '1', 0, 'b', '\n' };
        CsvFormatReader plainReader = baseReader();
        FormatReadContext firstCtx = FormatReadContext.builder()
            .batchSize(16)
            .errorPolicy(ErrorPolicy.STRICT)
            .firstSplit(true)
            .recordAligned(true)
            .readSchema(schema)
            .build();
        ExternalClientException charErr = expectThrows(
            ExternalClientException.class,
            () -> collectPlainStream(plainReader, firstCtx, withNul)
        );
        ExternalClientException byteErr = expectThrows(
            ExternalClientException.class,
            () -> collectByteRegion(plainReader, firstCtx, withNul)
        );
        assertEquals(charErr.getMessage(), byteErr.getMessage());

        // 2. Empty sibling header early return must close the stream and return 0 rows on both paths.
        CsvFormatReader headered = (CsvFormatReader) baseReader().withConfig(Map.of("header_row", true));
        byte[] body = "# comment\nfoo,1\n".getBytes(StandardCharsets.UTF_8);
        FormatReadContext emptyHeaderCtx = FormatReadContext.builder()
            .batchSize(16)
            .errorPolicy(ErrorPolicy.STRICT)
            .firstSplit(false)
            .recordAligned(true)
            .splitStartByte(5)
            .readSchema(schema)
            .fileHeaderColumns(List.of())
            .build();
        assertEquals(List.of(), collectPlainStream(headered, emptyHeaderCtx, body));
        assertEquals(List.of(), collectByteRegion(headered, emptyHeaderCtx, body));

        // 3. Absent-column warnings must match identically on both paths.
        List<DatasetField> widerSchema = List.of(col("a", DataType.KEYWORD), col("missing", DataType.LONG));
        List<String> charWarnings = new ArrayList<>();
        List<String> byteWarnings = new ArrayList<>();
        byte[] singleCol = "hello\nworld\n".getBytes(StandardCharsets.UTF_8);
        FormatReadContext charWarnCtx = FormatReadContext.builder()
            .batchSize(16)
            .errorPolicy(ErrorPolicy.STRICT)
            .firstSplit(false)
            .recordAligned(true)
            .splitStartByte(2)
            .readSchema(widerSchema)
            .fileHeaderColumns(List.of("a"))
            .informationalWarningSink(charWarnings::add)
            .build();
        FormatReadContext byteWarnCtx = FormatReadContext.builder()
            .batchSize(16)
            .errorPolicy(ErrorPolicy.STRICT)
            .firstSplit(false)
            .recordAligned(true)
            .splitStartByte(2)
            .readSchema(widerSchema)
            .fileHeaderColumns(List.of("a"))
            .informationalWarningSink(byteWarnings::add)
            .build();
        List<List<Object>> charRows = collectPlainStream(headered, charWarnCtx, singleCol);
        List<List<Object>> byteRows = collectByteRegion(headered, byteWarnCtx, singleCol);
        assertEquals(charRows, byteRows);
        assertFalse(charWarnings.isEmpty());
        assertEquals(charWarnings, byteWarnings);
    }

    public void testStructuralShortcutsAndSiblingStripeFragments() throws IOException {
        List<DatasetField> schema = List.of(
            col("a", DataType.LONG),
            col("b", DataType.KEYWORD),
            col("c", DataType.KEYWORD),
            col("d", DataType.LONG)
        );
        String csv = "1,alpha,beta,10\n" + "2,\"quoted,val\",gamma,20\n" + "3,delta,epsilon,30\n";
        // Finite cap where recLen <= maxFieldChars fires both COUNT(*) and bounded-projection shortcuts.
        assertParity(Map.of("max_field_size", 1024), schema, List.of(), csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        assertParity(Map.of("max_field_size", 1024), schema, List.of("a"), csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        // Unbounded cap (max_field_size: 0 -> Integer.MAX_VALUE) also fires both shortcuts.
        assertParity(Map.of("max_field_size", 0), schema, List.of(), csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        assertParity(Map.of("max_field_size", 0), schema, List.of("a"), csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        // Tight cap where recLen > maxFieldChars falls back to per-field enforcement accurately.
        assertParity(Map.of("max_field_size", 5), schema, List.of(), csv, true, true, 0, skipRow(), 64 * 1024);
        assertParity(Map.of("max_field_size", 5), schema, List.of("a"), csv, true, true, 0, skipRow(), 64 * 1024);

        // Compare stripe fragments for valid UTF-8 sibling chunks.
        byte[] valid1 = "1,aa,bb,10\n2,cc,dd,20\n".getBytes(StandardCharsets.UTF_8);
        byte[] valid2 = "3,ee,ff,30\n4,gg,hh,40\n".getBytes(StandardCharsets.UTF_8);
        assertEquals(
            collectSiblingStripes(schema, List.of("a", "b"), List.of(valid1, valid2), false, 16),
            collectSiblingStripes(schema, List.of("a", "b"), List.of(valid1, valid2), true, 16)
        );
        assertEquals(
            collectSiblingStripes(schema, List.of(), List.of(valid1, valid2), false, 16),
            collectSiblingStripes(schema, List.of(), List.of(valid1, valid2), true, 16)
        );

        // Compare stripe fragments when one sibling chunk contains invalid UTF-8 (fallback to char[] path).
        byte[] invalid2 = new byte[] { '3', ',', (byte) 0xFF, ',', 'f', ',', '3', '0', '\n' };
        assertEquals(
            collectSiblingStripes(schema, List.of("a", "b"), List.of(valid1, invalid2), false, 16),
            collectSiblingStripes(schema, List.of("a", "b"), List.of(valid1, invalid2), true, 16)
        );
    }

    public void testQuotedScanParity() throws IOException {
        List<DatasetField> schema = List.of(
            col("skip1", DataType.KEYWORD),
            col("kw", DataType.KEYWORD),
            col("num", DataType.LONG),
            col("ts", DataType.DATETIME),
            col("skip2", DataType.KEYWORD)
        );
        String csv = "\"unprojected clean long title привет мир\",\"clean_slice\",42,\"2026-12-19T12:34:56Z\",\"tail\"\n"
            + "\"unproj \"\"dbl\"\"\",\"has \"\"quote\"\"\",7,\"2026-01-02T03:04:05Z\",\"esc\\\"🚀\"\n"
            + "\"unproj\\😀esc\",\"\\😀\",11,\"2026-04-05T06:07:08Z\",\"ok\"\n"
            + "\"\",\"\",0,\"2026-02-03T04:05:06Z\",\"NA\"\n"
            + "\"unproj_ok\",\"NA\",9,\"2026-03-04T05:06:07Z\",\"done\"\n";
        Map<String, Object> opts = Map.of("mode", "quoted", "escape", "\\", "null_value", "NA");
        assertParity(opts, schema, List.of("kw", "num", "ts"), csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        assertParity(opts, schema, List.of("num", "ts"), csv, true, true, 0, ErrorPolicy.STRICT, 64 * 1024);
        // Tight max_field_size forces decodeQuotedBody fallback on unprojected field (!bytesBoundCap).
        assertParity(
            Map.of("mode", "quoted", "escape", "\\", "max_field_size", 10),
            schema,
            List.of("num"),
            csv,
            true,
            true,
            0,
            skipRow(),
            64 * 1024
        );

        // Pin direct scanQuotedBody vs decodeQuotedBody parity for escape+emoji, trailing escape, and inactive escaping.
        assertScanQuotedParity("abcdefgh\\😀tail\"", true);
        assertScanQuotedParity("\\😀\"", true);
        assertScanQuotedParity("abcdefgh\\", true);
        assertScanQuotedParity("abc\\", true);
        assertScanQuotedParity("abcdefgh\\", false);
        assertScanQuotedParity("a\\\"", false);
        assertScanQuotedParity("a\\\"", true);
        assertScanQuotedParity("clean_long_utf8_привет_😀\"", false);
        assertScanQuotedParity("has \"\"doubled\"\"\"", false);
    }

    public void testMultibyteUnclosedQuoteExcerptParity() throws IOException {
        // Multibyte prefix before unclosed quote longer than ErrorExcerpts.MAX_EXCERPT_CHARS (256 UTF-16 chars)
        // so CsvErrorMessages.summarizeAround truncates using the UTF-16 fault offset (60 Cyrillic chars + ',' = 61).
        List<DatasetField> twoCol = List.of(col("a", DataType.KEYWORD), col("b", DataType.KEYWORD));
        String unclosedLine = "Д".repeat(60) + ",\"unclosed field trailing text " + "x".repeat(260);
        assertTrue(unclosedLine.length() > 256);
        byte[] unclosed = unclosedLine.getBytes(StandardCharsets.UTF_8);
        CsvFormatReader reader = (CsvFormatReader) baseReader().withConfig(Map.of("mode", "quoted", "multiline_fields", true));
        FormatReadContext ctx = FormatReadContext.builder()
            .batchSize(16)
            .errorPolicy(ErrorPolicy.STRICT)
            .firstSplit(true)
            .recordAligned(true)
            .readSchema(twoCol)
            .build();
        ExternalClientException charErr = expectThrows(ExternalClientException.class, () -> collectPlainStream(reader, ctx, unclosed));
        ExternalClientException byteErr = expectThrows(ExternalClientException.class, () -> collectByteRegion(reader, ctx, unclosed));
        assertEquals(charErr.getMessage(), byteErr.getMessage());
        assertTrue("expected truncated offset 61 in: " + byteErr.getMessage(), byteErr.getMessage().contains("offset 61"));
        assertTrue(
            "expected exact total length in: " + byteErr.getMessage(),
            byteErr.getMessage().contains("offset 61 of " + unclosedLine.length() + " chars")
        );
    }

    private static void assertScanQuotedParity(String body, boolean escapeAware) {
        byte[] src = body.getBytes(StandardCharsets.UTF_8);
        byte quote = '"';
        byte esc = '\\';
        long quoteB = CsvSwar.broadcast(quote);
        long escB = CsvSwar.broadcast(esc);
        long sr = CsvTokenizerKernel.scanQuotedBody(src, 0, src.length, quote, esc, escapeAware, quoteB, escB);
        BytesRef out = new BytesRef(new byte[src.length]);
        long dr = CsvTokenizerKernel.decodeQuotedBody(src, 0, src.length, quote, esc, escapeAware, out);
        if (dr == CsvTokenizerKernel.UNCLOSED_QUOTED_FIELD) {
            assertEquals("unclosed mismatch for " + body + " ea=" + escapeAware, CsvTokenizerKernel.UNCLOSED_QUOTED_FIELD, sr);
            return;
        }
        assertNotEquals("unexpected unclosed for " + body + " ea=" + escapeAware, CsvTokenizerKernel.UNCLOSED_QUOTED_FIELD, sr);
        assertEquals(
            "endPos mismatch for " + body + " ea=" + escapeAware,
            CsvTokenizerKernel.quotedBodyEndPos(dr),
            CsvTokenizerKernel.quotedBodyEndPos(sr)
        );
        if ((sr & CsvTokenizerKernel.QUOTED_DIRTY) == 0) {
            int cleanLen = CsvTokenizerKernel.quotedBodyEndPos(sr) - 1;
            assertEquals("clean slice mismatch for " + body + " ea=" + escapeAware, out, new BytesRef(src, 0, cleanLen));
        }
    }

    private record StripeFragment(long ordinal, long start, long end, boolean atStart, boolean atEnd, boolean eof, long rows) {}

    private List<StripeFragment> collectSiblingStripes(
        List<DatasetField> schema,
        List<String> projection,
        List<byte[]> chunks,
        boolean useByteRegion,
        long stripeSize
    ) throws IOException {
        CsvFormatReader reader = baseReader();
        List<StripeFragment> fragments = new ArrayList<>();
        StripeStatsSink sink = (loc, id, ordinal, start, end, atStart, atEnd, eof, stats) -> fragments.add(
            new StripeFragment(ordinal, start, end, atStart, atEnd, eof, stats.rowCount().orElse(-1L))
        );
        long offset = 0;
        for (int i = 0; i < chunks.size(); i++) {
            byte[] chunk = chunks.get(i);
            FormatReadContext ctx = FormatReadContext.builder()
                .projectedColumns(projection)
                .batchSize(16)
                .errorPolicy(ErrorPolicy.STRICT)
                .firstSplit(i == 0)
                .recordAligned(true)
                .splitStartByte(offset)
                .stats(offset, stripeSize, i == chunks.size() - 1)
                .statsColumnScope(projection != null && projection.isEmpty() ? StripeColumnScope.COUNT : StripeColumnScope.PROJECTED)
                .statsStripeSink(sink)
                .readSchema(schema)
                .build();
            if (useByteRegion) {
                collectByteRegion(reader, ctx, chunk);
            } else {
                collectPlainStream(reader, ctx, chunk);
            }
            offset += chunk.length;
        }
        return fragments;
    }

    private List<List<Object>> assertParity(
        Map<String, Object> config,
        List<DatasetField> schema,
        List<String> projection,
        String content,
        boolean firstSplit,
        boolean recordAligned,
        long splitStartByte,
        ErrorPolicy policy,
        int maxRecordBytes
    ) throws IOException {
        return assertParityBytes(
            config,
            schema,
            projection,
            content.getBytes(StandardCharsets.UTF_8),
            firstSplit,
            recordAligned,
            splitStartByte,
            policy,
            maxRecordBytes
        );
    }

    private List<List<Object>> assertParityBytes(
        Map<String, Object> config,
        List<DatasetField> schema,
        List<String> projection,
        byte[] bytes,
        boolean firstSplit,
        boolean recordAligned,
        long splitStartByte,
        ErrorPolicy policy,
        int maxRecordBytes
    ) throws IOException {
        CsvFormatReader reader = config.isEmpty() ? baseReader() : (CsvFormatReader) baseReader().withConfig(config);
        FormatReadContext ctx = FormatReadContext.builder()
            .projectedColumns(projection)
            .batchSize(2)
            .errorPolicy(policy)
            .firstSplit(firstSplit)
            .recordAligned(recordAligned)
            .splitStartByte(splitStartByte)
            .maxRecordBytes(maxRecordBytes)
            .readSchema(schema)
            .build();
        List<List<Object>> charRows = collectPlainStream(reader, ctx, bytes);
        List<List<Object>> byteRows = collectByteRegion(reader, ctx, bytes);
        assertEquals("byte path diverged from char path", charRows, byteRows);
        return byteRows;
    }

    private List<List<Object>> collectByteRegion(CsvFormatReader reader, FormatReadContext ctx, byte[] bytes) throws IOException {
        // Place payload inside a larger array with sentinel bytes outside [offset, offset + len).
        int padLeft = 7;
        int padRight = 5;
        byte[] padded = new byte[padLeft + bytes.length + padRight];
        Arrays.fill(padded, (byte) 0x5A);
        System.arraycopy(bytes, 0, padded, padLeft, bytes.length);
        byte[] snapshot = padded.clone();
        StorageObject obj = new ByteRegionStorageObject(padded, padLeft, bytes.length);
        List<List<Object>> rows = collect(reader, obj, ctx);
        assertArrayEquals("byte path mutated backing array or slack bytes", snapshot, padded);
        return rows;
    }

    private List<List<Object>> collectPlainStream(CsvFormatReader reader, FormatReadContext ctx, byte[] bytes) throws IOException {
        return collect(reader, new PlainStorageObject(bytes), ctx);
    }

    private List<List<Object>> collect(CsvFormatReader reader, StorageObject object, FormatReadContext ctx) throws IOException {
        List<List<Object>> rows = new ArrayList<>();
        try (CloseableIterator<Page> pages = reader.read(object, ctx)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        List<Object> r = new ArrayList<>(page.getBlockCount());
                        for (int b = 0; b < page.getBlockCount(); b++) {
                            r.add(valueAt(page.getBlock(b), p));
                        }
                        rows.add(r);
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return rows;
    }

    private static DatasetField col(String name, DataType type) {
        return datasetColumn(name, type, false);
    }

    private static ErrorPolicy skipRow() {
        return new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 100, 0.0, true);
    }

    private CsvFormatReader baseReader() {
        return (CsvFormatReader) new CsvFormatReader(blockFactory, "csv", List.of(".csv")).withDirectBlockEnabled(true)
            .withConfig(Map.of("header_row", false));
    }

    private static Object valueAt(Block block, int p) {
        if (block.isNull(p)) {
            return null;
        }
        int first = block.getFirstValueIndex(p);
        return switch (block.elementType()) {
            case LONG -> ((LongBlock) block).getLong(first);
            case INT -> ((IntBlock) block).getInt(first);
            case DOUBLE -> ((DoubleBlock) block).getDouble(first);
            case BOOLEAN -> ((BooleanBlock) block).getBoolean(first);
            case BYTES_REF -> ((BytesRefBlock) block).getBytesRef(first, new BytesRef());
            default -> throw new AssertionError("unexpected element type: " + block.elementType());
        };
    }

    private record ByteRegionStorageObject(byte[] buf, int offset, int len) implements StorageObject {
        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        @Override
        public InputStream newStream() {
            return new ByteRegionInputStream(buf, offset, len);
        }

        @Override
        public InputStream newStream(long position, long sliceLen) {
            return new ByteRegionInputStream(buf, offset + Math.toIntExact(position), Math.toIntExact(sliceLen));
        }

        @Override
        public long length() {
            return len;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("mem://host/csv-byte-path-parity-tests");
        }

        @Override
        public StorageIdentity storageIdentity() {
            return AbstractTestStorageObject.NOOP;
        }
    }

    private record PlainStorageObject(byte[] bytes) implements StorageObject {
        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(bytes);
        }

        @Override
        public InputStream newStream(long position, long length) {
            return new ByteArrayInputStream(bytes, Math.toIntExact(position), Math.toIntExact(length));
        }

        @Override
        public long length() {
            return bytes.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("mem://host/csv-byte-path-parity-tests");
        }

        @Override
        public StorageIdentity storageIdentity() {
            return AbstractTestStorageObject.NOOP;
        }
    }
}
