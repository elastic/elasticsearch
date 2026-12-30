/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.Before;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

/**
 * End-to-end behavior of the {@code mode} presets through {@link CsvFormatReader#read}: {@code plain}
 * (every byte literal), {@code escaped} (database-export backslash semantics), and
 * {@code quoted} (RFC 4180, unchanged) — plus the permissive {@code quote}/{@code escape} overrides
 * that reach the rest of the (quoting, escaping) grid. The plain/escaped cases are the cure for the
 * original field-leading-quote failure: with quoting on, a value starting with {@code "} opens a
 * quoted region tab-delimited data never closes, gluing rows until the record cap.
 */
public class CsvModeReadTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * The original bug, as data: a TSV value that STARTS with a literal {@code "}. Under
     * {@code plain} the quote is a byte like any other — every row arrives, none glue.
     */
    public void testPlainTsvFieldLeadingQuoteReadsExactRows() throws IOException {
        int rows = 50;
        StringBuilder tsv = new StringBuilder("id:keyword\tnote:keyword\n");
        for (int i = 0; i < rows; i++) {
            // every 7th note starts with a lone quote that never closes
            String note = i % 7 == 0 ? "\"unbalanced quote " + i : "plain note " + i;
            tsv.append("id").append(i).append('\t').append(note).append('\n');
        }
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "plain")), tsv.toString());
        assertEquals(rows, values.size());
        assertEquals("\"unbalanced quote 0", values.get(0).get(1));
        assertEquals("\"unbalanced quote 49", values.get(49).get(1));
    }

    /** Under {@code plain} nothing decodes: a backslash sequence and {@code \N} are literal data. */
    public void testPlainKeepsBackslashSequencesLiteral() throws IOException {
        String tsv = """
            path:keyword\tnote:keyword
            C:\\temp\t\\N
            """;
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "plain")), tsv);
        assertEquals(1, values.size());
        assertEquals("C:\\temp", values.get(0).get(0));
        assertEquals("\\N", values.get(0).get(1));
    }

    /** {@code escaped}: {@code \t}/{@code \n} decode to the control bytes, {@code \\} to one backslash. */
    public void testEscapedDecodesBackslashSequences() throws IOException {
        String tsv = """
            a:keyword\tb:keyword\tc:keyword
            has\\ttab\tline1\\nline2\tC:\\\\temp
            """;
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "escaped")), tsv);
        assertEquals(1, values.size());
        assertEquals("has\ttab", values.get(0).get(0));
        assertEquals("line1\nline2", values.get(0).get(1));
        assertEquals("C:\\temp", values.get(0).get(2));
    }

    /** {@code escaped}: a whole-field {@code \N} is null — the DB-export null representation. */
    public void testEscapedDecodesBackslashNAsNull() throws IOException {
        String tsv = """
            a:keyword\tb:keyword
            \\N\tvalue
            """;
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "escaped")), tsv);
        assertEquals(1, values.size());
        assertNull(values.get(0).get(0));
        assertEquals("value", values.get(0).get(1));
    }

    /**
     * {@code escaped} + a custom {@code null_value}: a field equal to {@code null_value} after
     * decode, and a whole-field {@code \N}, both land on null in the same read.
     */
    public void testEscapedWithCustomNullValueKeepsBothNullRoutes() throws IOException {
        String tsv = """
            a:keyword\tb:keyword\tc:keyword
            NULL\t\\N\tvalue
            """;
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "escaped", "null_value", "NULL")), tsv);
        assertEquals(1, values.size());
        assertNull(values.get(0).get(0)); // null_value match after decode
        assertNull(values.get(0).get(1)); // whole-field \N
        assertEquals("value", values.get(0).get(2));
    }

    /**
     * Escaped mode tokenizes with the house grammar, which preserves first-column leading whitespace
     * under no-trim (it does not apply Jackson {@code SKIP_EMPTY_LINES}).
     */
    public void testEscapedModePreservesColumnZeroLeadingWhitespaceUnderNoTrim() throws IOException {
        String tsv = "a:keyword\tb:keyword\n  x\t  y\n";
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "escaped")), tsv);
        assertEquals(1, values.size());
        assertEquals("  x", values.get(0).get(0));
        assertEquals("  y", values.get(0).get(1));
    }

    /** {@code escaped} is still a no-quote mode: a field-leading {@code "} is data, rows never glue. */
    public void testEscapedFieldLeadingQuoteIsData() throws IOException {
        String tsv = """
            a:keyword\tb:keyword
            "starts with quote\tnormal
            second row\talso normal
            """;
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "escaped")), tsv);
        assertEquals(2, values.size());
        assertEquals("\"starts with quote", values.get(0).get(0));
    }

    public void testEscapedSemicolonDelimiterStaysInField() throws IOException {
        String csv = "ts:keyword;url:keyword;agent:keyword;host:keyword;ip:keyword\n"
            + "1704880800000;https://www.elastic.co/downloads/elasticsearch;"
            + "Mozilla/5.0 (Windows NT 10.0\\; Win64\\; x64) AppleWebKit/537.36;www.elastic.co;8.8.8.8\n";
        List<List<String>> values = readAll(csvReader(Map.of("mode", "escaped", "delimiter", ";")), csv);
        assertEquals(1, values.size());
        assertEquals(5, values.get(0).size());
        assertEquals("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36", values.get(0).get(2));
    }

    public void testEscapedCommaDelimiterStaysInField() throws IOException {
        String csv = "a:keyword,b:keyword\nfoo\\,bar,ok\n";
        List<List<String>> values = readAll(csvReader(Map.of("mode", "escaped")), csv);
        assertEquals(1, values.size());
        assertEquals(List.of("foo,bar", "ok"), values.get(0));
    }

    public void testEscapedRawTabDelimiterStaysInField() throws IOException {
        String tsv = "a:keyword\tb:keyword\nhello\\\tworld\tok\n";
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "escaped")), tsv);
        assertEquals(1, values.size());
        assertEquals("hello\tworld", values.get(0).get(0));
        assertEquals("ok", values.get(0).get(1));
    }

    public void testEscapedRawTabDelimiterStaysInFieldUnderTrimSpaces() throws IOException {
        String tsv = "a:keyword\tb:keyword\nhello\\\tworld\tok\n";
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "escaped", "trim_spaces", true)), tsv);
        assertEquals(1, values.size());
        assertEquals("hello\tworld", values.get(0).get(0));
        assertEquals("ok", values.get(0).get(1));
    }

    public void testEscapedNonDelimTabAtFieldEdgeSurvivesTrimSpaces() throws IOException {
        String csv = "a:keyword,b:keyword\nhello\\\t,ok\n";
        List<List<String>> values = readAll(csvReader(Map.of("mode", "escaped", "trim_spaces", true)), csv);
        assertEquals(List.of("hello\t", "ok"), values.get(0));
    }

    public void testEscapedDoubledEscapeThenNonDelimTabStillTrims() throws IOException {
        String csv = "a:keyword,b:keyword\nhello\\\\\t,ok\n";
        List<List<String>> values = readAll(csvReader(Map.of("mode", "escaped", "trim_spaces", true)), csv);
        assertEquals(List.of("hello\\", "ok"), values.get(0));
    }

    public void testEscapedBackslashThenDelimiterStillSplits() throws IOException {
        String csv = "a:keyword;b:keyword\nfoo\\\\;bar\n";
        List<List<String>> values = readAll(csvReader(Map.of("mode", "escaped", "delimiter", ";")), csv);
        assertEquals(1, values.size());
        assertEquals(List.of("foo\\", "bar"), values.get(0));
    }

    public void testEscapedCustomEscapeCharProtectsDelimiter() throws IOException {
        String csv = "a:keyword;b:keyword\nfoo~;bar;ok\n";
        List<List<String>> values = readAll(csvReader(Map.of("mode", "escaped", "delimiter", ";", "escape", "~")), csv);
        assertEquals(1, values.size());
        assertEquals(List.of("foo;bar", "ok"), values.get(0));
    }

    public void testQuotedWrapsDelimiterAndPlainSplits() throws IOException {
        String quoted = "a:keyword;b:keyword\n\"foo;bar\";ok\n";
        List<List<String>> quotedValues = readAll(csvReader(Map.of("delimiter", ";")), quoted);
        assertEquals(List.of("foo;bar", "ok"), quotedValues.get(0));

        String plain = "a:keyword;b:keyword;c:keyword\nfoo\\;bar;ok\n";
        List<List<String>> plainValues = readAll(csvReader(Map.of("mode", "plain", "delimiter", ";")), plain);
        assertEquals(List.of("foo\\", "bar", "ok"), plainValues.get(0));
    }

    public void testEscapedDelimiterHoldsPastSampleWindow() throws IOException {
        int rows = 80;
        StringBuilder csv = new StringBuilder("a:keyword,b:keyword\n");
        for (int i = 0; i < rows; i++) {
            csv.append("foo\\,bar,").append(i).append('\n');
        }
        List<List<String>> values = readAll(csvReader(Map.of("mode", "escaped", "schema_sample_size", 8)), csv.toString());
        assertEquals(rows, values.size());
        assertEquals("foo,bar", values.get(0).get(0));
        assertEquals("foo,bar", values.get(rows - 1).get(0));
        assertEquals(Integer.toString(rows - 1), values.get(rows - 1).get(1));
    }

    public void testEscapedDelimiterDoesNotExplodeInferredWidth() throws IOException {
        String csv = "a,b\nfoo\\,bar,ok\n1,2\n";
        List<List<String>> values = readAll(csvReader(Map.of("mode", "escaped")), csv);
        assertEquals(2, values.size());
        assertEquals(List.of("foo,bar", "ok"), values.get(0));
        assertEquals(List.of("1", "2"), values.get(1));
    }

    public void testEscapedSemicolonDelimiterStaysInFieldUnderTrimSpaces() throws IOException {
        String csv = "a:keyword;b:keyword\nfoo\\;bar;ok\n";
        List<List<String>> values = readAll(csvReader(Map.of("mode", "escaped", "delimiter", ";", "trim_spaces", true)), csv);
        assertEquals(List.of("foo;bar", "ok"), values.get(0));
    }

    /** The default CSV path is untouched: RFC-4180 wrapping and doubling still work. */
    public void testQuotedModeUnchanged() throws IOException {
        String csv = "a:keyword,b:keyword\n\"has,comma\",\"he said \"\"hi\"\"\"\n";
        List<List<String>> values = readAll(csvReader(Map.of()), csv);
        assertEquals(1, values.size());
        assertEquals("has,comma", values.get(0).get(0));
        assertEquals("he said \"hi\"", values.get(0).get(1));
    }

    /**
     * Splitter dispatch is decided once, from the (quoting, escaping) pair and {@code multiline_fields}: plain (no
     * quoting, no escaping) and a quoting or escaping dataset not declared {@code multiline_fields: true} take the
     * strided terminator scan. {@code mode: escaped} is in that group when the flag is unset. A raw newline already
     * ends its records (an in-field newline is the two bytes {@code \}+{@code n}), so the quote-state splitter is used
     * only when {@code multiline_fields} is {@code true}, and that does not change the rows.
     */
    public void testSplitterDispatchByQuoting() throws IOException {
        assertThat(tsvReader(Map.of("mode", "plain")).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(tsvReader(Map.of("mode", "escaped")).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(csvReader(Map.of("mode", "escaped")).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(
            tsvReader(Map.of("mode", "escaped", "multiline_fields", true)).recordSplitter(1024),
            instanceOf(CsvRecordSplitter.class)
        );
        // The .tsv baseline is plain, so an unconfigured TSV reader takes the terminator scan; quoting is opt-in.
        assertThat(tsvReader(Map.of()).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(tsvReader(Map.of("mode", "quoted", "multiline_fields", true)).recordSplitter(1024), instanceOf(CsvRecordSplitter.class));
        assertThat(csvReader(Map.of()).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(csvReader(Map.of("multiline_fields", true)).recordSplitter(1024), instanceOf(CsvRecordSplitter.class));
    }

    private static final List<DatasetField> TWO_KEYWORDS = List.of(
        datasetColumn("a", DataType.KEYWORD, false),
        datasetColumn("b", DataType.KEYWORD, false)
    );

    private static FormatReadContext splitContext(boolean firstSplit, boolean lastSplit, boolean recordAligned) {
        return FormatReadContext.builder()
            .batchSize(100)
            .firstSplit(firstSplit)
            .lastSplit(lastSplit)
            .recordAligned(recordAligned)
            .readSchema(TWO_KEYWORDS)
            .fileHeaderColumns(List.of("a", "b"))
            .build();
    }

    private static InMemoryStorageObject bytes(String content) {
        return new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * A quoted field holding a line break breaks the contract the file is read on when {@code multiline_fields} is not
     * {@code true}: fail rather than return misaligned rows. The failure does not depend on how the file was read: a cut
     * split, a parallel-parsing chunk and a file read in one piece fail alike, so the same file cannot read while it is
     * small and fail once it grows past the split threshold.
     */
    public void testMultiLineFieldFailsHoweverTheFileIsRead() throws IOException {
        String csv = "x,y\n\"multi\nline\",z\n";
        CsvFormatReader reader = csvReader(Map.of()).withSchema(TWO_KEYWORDS);
        for (FormatReadContext context : List.of(
            splitContext(true, false, true), // the first of several splits: its record runs into the newline the file was cut at
            splitContext(true, true, true),  // a lone parallel-parsing chunk
            splitContext(true, true, false)  // the whole file in one piece
        )) {
            Exception e = expectThrows(ExternalClientException.class, () -> drain(reader, bytes(csv), context));
            assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("spans several lines"));
            // Data without multi-line fields is unaffected.
            assertEquals(1, drain(reader, bytes("x,y\nu,v\n"), context));
        }
    }

    /**
     * Schema inference reads the file's first rows on the same contract, so a multi-line value within the sample is
     * reported at planning, with the same remedy, rather than by the first split read.
     */
    public void testSchemaInferenceFailsOnMultiLineFieldUnlessMultilineFields() throws IOException {
        String csv = "x,y\n\"multi\nline\",z\n";
        Exception e = expectThrows(ExternalClientException.class, () -> csvReader(Map.of()).metadata(bytes(csv)));
        assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("multiline_fields"));
        // The failure is not a sampling error that error_mode may skip.
        Exception lenient = expectThrows(
            ExternalClientException.class,
            () -> csvReader(Map.of("error_mode", "skip_row")).metadata(bytes(csv))
        );
        assertThat(ExceptionsHelper.unwrapCause(lenient).getMessage(), containsString("multiline_fields"));
        assertEquals(2, csvReader(Map.of("multiline_fields", true)).metadata(bytes(csv)).schema().size());
    }

    /**
     * An unquoted backslash-escaped newline is in-field content for a quoting dialect. The schema sample uses the same
     * escape-aware guard as the data read, so the failure is reported at planning rather than as two short rows.
     */
    public void testSchemaInferenceFailsOnEscapedLineBreak() throws IOException {
        // Untyped header: a typed header returns before the sample rows are read.
        String csv = "k\nfoo\\\nbar\n";
        Exception e = expectThrows(ExternalClientException.class, () -> csvReader(Map.of()).metadata(bytes(csv)));
        assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("multiline_fields"));
        Exception lenient = expectThrows(
            ExternalClientException.class,
            () -> csvReader(Map.of("error_mode", "skip_row")).metadata(bytes(csv))
        );
        assertThat(ExceptionsHelper.unwrapCause(lenient).getMessage(), containsString("multiline_fields"));
        assertEquals(1, csvReader(Map.of("multiline_fields", true)).metadata(bytes(csv)).schema().size());
    }

    /**
     * A quoted line that also crosses the record cap is still a line-span failure. The cap must not turn it into a
     * skipped oversized row and then parse the tail of the value as further rows.
     */
    public void testOverCapQuotedLineSpanIsNotSkippedByErrorMode() throws IOException {
        int cap = 16;
        String csv = "a,b\n\"" + "a".repeat(cap) + "\nline\",z\nu,v\n";
        FormatReadContext context = FormatReadContext.builder()
            .batchSize(100)
            .firstSplit(true)
            .lastSplit(true)
            .recordAligned(false)
            .readSchema(TWO_KEYWORDS)
            .fileHeaderColumns(List.of("a", "b"))
            .maxRecordBytes(cap)
            .build();
        for (String errorMode : List.of("fail_fast", "skip_row", "null_field")) {
            for (boolean directBlock : List.of(true, false)) {
                CsvFormatReader reader = csvReader(Map.of("error_mode", errorMode)).withDirectBlockEnabled(directBlock)
                    .withSchema(TWO_KEYWORDS);
                Exception e = expectThrows(ExternalClientException.class, () -> drain(reader, bytes(csv), context));
                assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("spans several lines"));
            }
        }
    }

    /**
     * A single-line quoted field that only exceeds the record cap stays a cap failure: the quote closes before the
     * newline, so {@code skip_row} drops that row and keeps the next one.
     */
    public void testOverCapSingleLineQuotedFieldIsSkipped() throws IOException {
        int cap = 16;
        String csv = "a,b\n\"" + "a".repeat(cap) + "\",z\nu,v\n";
        FormatReadContext context = FormatReadContext.builder()
            .batchSize(100)
            .firstSplit(true)
            .lastSplit(true)
            .recordAligned(false)
            .readSchema(TWO_KEYWORDS)
            .fileHeaderColumns(List.of("a", "b"))
            .maxRecordBytes(cap)
            .build();
        CsvFormatReader reader = csvReader(Map.of("error_mode", "skip_row")).withSchema(TWO_KEYWORDS);
        assertEquals(1, drain(reader, bytes(csv), context));
        List<String> warnings = drainWarnings();
        assertTrue(
            "skip_row summarizes the skipped rows, got: " + warnings,
            warnings.stream().anyMatch(w -> w.contains("cannot be read; skipping them"))
        );
        assertTrue(
            "the skipped row is the oversized one, got: " + warnings,
            warnings.stream().anyMatch(w -> w.contains("record exceeds [16b]"))
        );
    }

    /**
     * The failure is not a bad row: no {@code error_mode} may turn it into a skipped row, on the record-iterator path
     * (reached here with the direct-to-block read disabled) or the direct path.
     */
    public void testLineSpanningRecordIsNotSkippedByErrorMode() throws IOException {
        for (String errorMode : List.of("fail_fast", "skip_row", "null_field")) {
            Map<String, Object> config = Map.of("error_mode", errorMode);
            for (boolean directBlock : List.of(true, false)) {
                CsvFormatReader reader = csvReader(config).withDirectBlockEnabled(directBlock).withSchema(TWO_KEYWORDS);
                Exception e = expectThrows(
                    ExternalClientException.class,
                    () -> drain(reader, bytes("x,y\n\"multi\nline\",z\nu,v\n"), splitContext(true, false, true))
                );
                assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("spans several lines"));
            }
        }
    }

    /**
     * A split that starts on the tail of a value cut by the previous split is not told apart from one that starts on a real
     * boundary: the previous split, which owns the value, is the one that fails. A quote inside an unquoted field is valid
     * data, so it must not fail a split's first record.
     */
    public void testQuoteInUnquotedFieldAtSplitStartReadsNormally() throws IOException {
        CsvFormatReader reader = csvReader(Map.of()).withSchema(TWO_KEYWORDS);
        FormatReadContext split = splitContext(false, true, true);
        assertEquals(2, drain(reader, bytes("5000,12\" ruler\nu,v\n"), split));
        assertEquals(2, drain(reader, bytes("u,v\n\"w\",x\n"), split));
        // The previous split's record runs into the cut newline: that is where the contradiction is reported.
        Exception owner = expectThrows(
            ExternalClientException.class,
            () -> drain(reader, bytes("u,v\n\"first part\n"), splitContext(true, false, true))
        );
        assertThat(ExceptionsHelper.unwrapCause(owner).getMessage(), containsString("spans several lines"));
    }

    /**
     * {@code multiline_fields} is a contract with no sample involved: only an explicit {@code true} keeps the quote-aware
     * walk, so unset behaves like {@code false}, whatever the dialect.
     */
    public void testUnsetMultilineFieldsBehavesLikeFalse() {
        assertThat(csvReader(Map.of()).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(csvReader(Map.of("multiline_fields", false)).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(csvReader(Map.of("multiline_fields", "false")).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(csvReader(Map.of("multiline_fields", true)).recordSplitter(1024), instanceOf(CsvRecordSplitter.class));
        assertThat(csvReader(Map.of("multiline_fields", "true")).recordSplitter(1024), instanceOf(CsvRecordSplitter.class));
        // An explicit dialect does not change the contract.
        assertThat(csvReader(Map.of("mode", "quoted")).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(csvReader(Map.of("mode", "quoted", "multiline_fields", true)).recordSplitter(1024), instanceOf(CsvRecordSplitter.class));
        // Bracketed cells can span lines, so unset keeps the quote-aware walk there.
        assertThat(csvReader(Map.of("multi_value_syntax", "brackets")).recordSplitter(1024), instanceOf(CsvRecordSplitter.class));
    }

    public void testMultilineFieldsRejectsBadValuesAndBracketsAtStoreTime() {
        Exception bad = expectThrows(IllegalArgumentException.class, () -> csvReader(Map.of("multiline_fields", "maybe")));
        assertThat(bad.getMessage(), containsString("multiline_fields"));
        Map<String, Object> bracketed = Map.of("multiline_fields", false, "multi_value_syntax", "brackets");
        Exception stored = expectThrows(
            IllegalArgumentException.class,
            () -> CsvFormatReader.validateConfig(bracketed, CsvFormatOptions.DEFAULT)
        );
        assertThat(stored.getMessage(), containsString(CsvFormatReader.MULTILINE_FALSE_WITH_BRACKETS_MESSAGE));
        CsvFormatReader.validateConfig(Map.of("multiline_fields", true, "multi_value_syntax", "brackets"), CsvFormatOptions.DEFAULT);
        // A dataset stored before the check keeps reading, on the proven walk.
        assertThat(csvReader(bracketed).recordSplitter(1024), instanceOf(CsvRecordSplitter.class));
    }

    /** Unless {@code multiline_fields} is {@code true}, a record spanning lines fails a split read. */
    public void testMultilineFieldsNotTrueGuardsSplits() throws IOException {
        CsvFormatReader reader = csvReader(Map.of("multiline_fields", false)).withSchema(TWO_KEYWORDS);
        String csv = "x,y\n\"multi\nline\",z\n";
        Exception e = expectThrows(ExternalClientException.class, () -> drain(reader, bytes(csv), splitContext(true, false, true)));
        assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("multiline_fields"));
        Exception unset = expectThrows(
            ExternalClientException.class,
            () -> drain(csvReader(Map.of()).withSchema(TWO_KEYWORDS), bytes(csv), splitContext(true, false, true))
        );
        assertThat(ExceptionsHelper.unwrapCause(unset).getMessage(), containsString("multiline_fields"));
        // multiline_fields: true reads the same bytes as one multi-line field.
        CsvFormatReader multiline = csvReader(Map.of("multiline_fields", true)).withSchema(TWO_KEYWORDS);
        assertEquals(1, drain(multiline, bytes(csv), splitContext(true, false, true)));
    }

    /** Withers keep newline splitting: the splitter and the guard must not depend on the order they are applied in. */
    public void testWithDirectBlockEnabledKeepsNewlineSplitting() throws IOException {
        CsvFormatReader reader = csvReader(Map.of());
        assertThat(reader.withDirectBlockEnabled(false).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
    }

    /**
     * The splitting decision follows the options a reader currently holds, not those it was built with: a reader derived
     * through {@link CsvFormatReader#withOptions} lands where one built from the same options does.
     */
    public void testWithOptionsDerivesSplittingFromTheNewOptions() {
        CsvFormatReader fromTsv = new CsvFormatReader(blockFactory, CsvFormatOptions.TSV, "tsv", List.of(".tsv"));
        assertThat(fromTsv.recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(fromTsv.withOptions(CsvFormatOptions.DEFAULT).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        CsvFormatReader multiline = csvReader(Map.of("multiline_fields", true));
        assertThat(multiline.recordSplitter(1024), instanceOf(CsvRecordSplitter.class));
        assertThat(multiline.withOptions(CsvFormatOptions.TSV).recordSplitter(1024), instanceOf(NewlineRecordSplitter.class));
        assertThat(multiline.withOptions(CsvFormatOptions.DEFAULT).recordSplitter(1024), instanceOf(CsvRecordSplitter.class));
    }

    /**
     * A bzip2 block split reaches the reader as a decompressed range that starts in the middle of a record the previous
     * split already emitted ({@code firstSplit=false}, {@code recordAligned=false}). Even with a pinned schema that tail
     * must be dropped rather than parsed as a row: the stream below is what {@code decompressRange} yields for the second
     * block of a file cut in the middle of the {@code 2,bb} row.
     */
    public void testByteRangeSplitWithPinnedSchemaDropsLeadingPartialRecord() throws IOException {
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false), datasetColumn("name", DataType.KEYWORD, false));
        FormatReadContext split = FormatReadContext.builder()
            .batchSize(100)
            .firstSplit(false)
            .lastSplit(true)
            .recordAligned(false)
            .readSchema(schema)
            .fileHeaderColumns(List.of("id", "name"))
            .build();
        // The tail "b,x" is not a valid long in its first column, so parsing it as a row would fail.
        byte[] tail = "b,x\n3,cc\n4,dd\n".getBytes(StandardCharsets.UTF_8);
        assertEquals(2, drain(csvReader(Map.of()).withSchema(schema), new InMemoryStorageObject(tail), split));
    }

    /**
     * Unless {@code multiline_fields} is {@code true}, the discarded tail ends at the first newline, by contract, whatever
     * quote state a quote-aware read would enter on it: a tail that starts with the closing quote of the previous split's
     * value ({@code 1,"a,|"} cut before the quote) would otherwise open a quoted field and swallow the rows up to the next
     * quote. A quote inside the tail is just as inert.
     */
    public void testByteRangeSplitDiscardsLeadingPartialRecordUpToTheNewline() throws IOException {
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false), datasetColumn("name", DataType.KEYWORD, false));
        FormatReadContext split = FormatReadContext.builder()
            .batchSize(100)
            .firstSplit(false)
            .lastSplit(true)
            .recordAligned(false)
            .readSchema(schema)
            .fileHeaderColumns(List.of("id", "name"))
            .build();
        CsvFormatReader reader = csvReader(Map.of()).withSchema(schema);
        // Every line terminator ends the tail: LF, CRLF and a lone CR, which must not swallow the character after it.
        for (String tail : List.of("\"\n3,cc\n4,dd\n", "\",x\r\n3,cc\n4,dd\n", "\",x\r3,cc\r4,dd\r", "12\" ruler,x\n3,cc\n4,dd\n")) {
            assertEquals(tail, 2, drain(reader, bytes(tail), split));
        }
    }

    /**
     * {@code multiline_fields: true} promises nothing a plain dialect can hold, so it is accepted but reported: the user
     * likely expects multi-line values to come through, and they will read as separate rows instead.
     */
    public void testMultilineFieldsTrueOnPlainDialectIsNoticed() {
        assertEquals(
            List.of(CsvFormatReader.MULTILINE_TRUE_WITH_PLAIN_MESSAGE),
            tsvReader(Map.of("multiline_fields", true)).configWarnings()
        );
        assertEquals(
            List.of(CsvFormatReader.MULTILINE_TRUE_WITH_PLAIN_MESSAGE),
            csvReader(Map.of("mode", "plain", "multiline_fields", "true")).configWarnings()
        );
        // Not a conflict: stored as is, and silent where the flag means something or says nothing.
        CsvFormatReader.validateConfig(Map.of("multiline_fields", true), CsvFormatOptions.TSV);
        assertTrue(tsvReader(Map.of("multiline_fields", false)).configWarnings().isEmpty());
        assertTrue(tsvReader(Map.of("mode", "escaped", "multiline_fields", true)).configWarnings().isEmpty());
        assertTrue(csvReader(Map.of("multiline_fields", true)).configWarnings().isEmpty());
    }

    /**
     * {@code pad_short_rows: true} has nothing to pad in a headerless file, which states no width, so it is accepted
     * but reported, as {@code multiline_fields} on a plain dialect is.
     */
    public void testPadShortRowsOnAHeaderlessFileIsNoticed() {
        assertEquals(
            List.of(CsvFormatReader.PAD_SHORT_ROWS_HEADERLESS_MESSAGE),
            csvReader(Map.of("header_row", false, "pad_short_rows", true)).configWarnings()
        );
        assertTrue(csvReader(Map.of("header_row", true, "pad_short_rows", true)).configWarnings().isEmpty());
        assertTrue(csvReader(Map.of("header_row", false, "pad_short_rows", false)).configWarnings().isEmpty());
    }

    private static int drain(CsvFormatReader reader, StorageObject object, FormatReadContext context) throws IOException {
        int rows = 0;
        try (CloseableIterator<Page> pages = reader.read(object, context)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        return rows;
    }

    /** Bare brackets selects QUOTED (bracket cells carry quoted elements), even on the plain .tsv baseline. */
    public void testBareBracketsEnablesQuoting() throws IOException {
        assertThat(tsvReader(Map.of("multi_value_syntax", "brackets")).recordSplitter(1024), instanceOf(CsvRecordSplitter.class));
    }

    /**
     * Permissive override: {@code mode: plain, quote: "\""} turns quoting back on, so a quoted field
     * may carry the tab delimiter as data and the reader switches to the quote-state splitter.
     */
    public void testPlainQuoteOverrideEnablesQuoting() throws IOException {
        assertThat(
            tsvReader(Map.of("mode", "plain", "quote", "\"", "multiline_fields", true)).recordSplitter(1024),
            instanceOf(CsvRecordSplitter.class)
        );
        String tsv = "a:keyword\tb:keyword\n\"x\ty\"\tz\n";
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "plain", "quote", "\"")), tsv);
        assertEquals(1, values.size());
        assertEquals("x\ty", values.get(0).get(0)); // tab inside quotes is data, one field
        assertEquals("z", values.get(0).get(1));
    }

    /**
     * Permissive override: {@code escape: none} under quoted is pure RFC 4180 — quoting stays on but
     * the backslash is left as data, so a Windows path inside quotes survives intact instead of
     * losing the character after the backslash to Jackson's in-quote escape.
     */
    public void testQuotedEscapeNoneKeepsBackslashLiteral() throws IOException {
        String csv = "p:keyword\n\"C:\\Users\"\n";
        List<List<String>> values = readAll(csvReader(Map.of("escape", "none")), csv);
        assertEquals(1, values.size());
        assertEquals("C:\\Users", values.get(0).get(0));
    }

    /**
     * Permissive override: {@code mode: escaped, quote: "\""} turns quoting on, so the reader switches
     * to the quote-state splitter and a quoted field may carry the tab delimiter as data. (The C-style
     * value decode is off once quoting is on — {@link CsvFormatOptions#decodesEscapes()} is false — so
     * this is plain RFC-4180-with-escape parsing, not C-style escaped decoding.)
     */
    public void testEscapedQuoteOverrideEnablesQuoting() throws IOException {
        assertThat(
            tsvReader(Map.of("mode", "escaped", "quote", "\"", "multiline_fields", true)).recordSplitter(1024),
            instanceOf(CsvRecordSplitter.class)
        );
        String tsv = "a:keyword\tb:keyword\n\"x\ty\"\tz\n";
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "escaped", "quote", "\"")), tsv);
        assertEquals(1, values.size());
        assertEquals("x\ty", values.get(0).get(0)); // tab inside quotes is data — quoting is on
        assertEquals("z", values.get(0).get(1));
        assertTrue("the decode-disabled notice rides on the metadata, not on this thread's headers", drainWarnings().isEmpty());
    }

    /**
     * The original ClickBench failure shape under the DEFAULT {@code .tsv} configuration — no
     * mode option supplied. A field-leading {@code "} is data; rows never glue and the count is exact.
     */
    public void testDefaultTsvFieldLeadingQuoteReadsExactRows() throws IOException {
        StringBuilder tsv = new StringBuilder("id:keyword\tnote:keyword\n");
        for (int i = 0; i < 50; i++) {
            String note = i % 10 == 0 ? "\"starts with a quote" : "plain note " + i;
            tsv.append("id").append(i).append('\t').append(note).append('\n');
        }
        List<List<String>> values = readAll(tsvReader(Map.of()), tsv.toString());
        assertEquals(50, values.size());
        assertEquals("\"starts with a quote", values.get(0).get(1));
    }

    /**
     * Volume guard for the merge: after schema resolution the data rows flow through the Jackson
     * BULK iterator (not the per-record sampler), which builds its schema from {@code newCsvSchema()}.
     * If that schema is not quoting-aware ({@code withoutQuoteChar()} for plain), a field-leading
     * {@code "} opens a region Jackson scans across newlines and rows glue. 500 rows span multiple
     * read batches, so this exercises the bulk path repeatedly, not a single small sample.
     */
    public void testBulkPathPlainHandlesFieldLeadingQuoteAtVolume() throws IOException {
        int rows = 500;
        StringBuilder tsv = new StringBuilder("id:keyword\tnote:keyword\n");
        for (int i = 0; i < rows; i++) {
            String note = i % 50 == 0 ? "\"unbalanced quote " + i : "note " + i;
            tsv.append("id").append(i).append('\t').append(note).append('\n');
        }
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "plain")), tsv.toString());
        assertEquals(rows, values.size());
        assertEquals("\"unbalanced quote 0", values.get(0).get(1)); // first quoted row, literal
        assertEquals("\"unbalanced quote 450", values.get(450).get(1)); // a later batch, still literal
    }

    /**
     * Volume guard: escaped-mode C-style decode ({@code \t}, whole-field {@code \N}) holds across
     * many batches after the sample window, on the house per-record iterator.
     */
    public void testBulkPathEscapedDecodesAtVolume() throws IOException {
        int rows = 500;
        StringBuilder tsv = new StringBuilder("id:keyword\tnote:keyword\tmaybe:keyword\n");
        for (int i = 0; i < rows; i++) {
            tsv.append("id").append(i).append("\thas\\ttab").append('\t').append(i % 2 == 0 ? "\\N" : "present").append('\n');
        }
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "escaped")), tsv.toString());
        assertEquals(rows, values.size());
        assertEquals("has\ttab", values.get(0).get(1)); // \t decoded on the bulk path
        assertEquals("has\ttab", values.get(499).get(1)); // still decoded in a later batch
        assertNull(values.get(0).get(2)); // whole-field \N -> null
        assertEquals("present", values.get(1).get(2));
    }

    /**
     * Tripwire for the SCHEMA-INFERENCE path. Inference (here headerless → inferSchemaWithSyntheticNames)
     * samples rows through the per-record iterator and its mode schema. If that path were not
     * quoting-aware, a field-leading {@code "} in the sample would open a quoted region and the
     * sampling would glue rows — wrong count / mis-aligned columns. Under plain it stays data.
     */
    public void testPlainInferenceFieldLeadingQuoteDoesNotGlue() throws IOException {
        StringBuilder tsv = new StringBuilder();
        for (int i = 0; i < 30; i++) {
            String note = i % 5 == 0 ? "\"quote-start " + i : "note " + i;
            tsv.append("id").append(i).append('\t').append(note).append('\n');
        }
        List<List<String>> values = readAll(tsvReader(Map.of("mode", "plain", "header_row", false)), tsv.toString());
        assertEquals(30, values.size());
        assertEquals("\"quote-start 0", values.get(0).get(1));
    }

    /**
     * Tripwire for ESCAPED decoding ON THE INFERENCE PATH: a single column whose non-null samples
     * are integers and whose nulls are {@code \N} must infer as a NUMERIC type — which is only
     * possible if the sample {@code \N} was decoded to null before type inference. If the sample
     * path skipped decoding, the literal {@code \N} string forces the column to keyword (BYTES_REF),
     * and this assertion fails immediately.
     */
    public void testEscapedInferenceDecodesNullBeforeTypeInference() throws IOException {
        StringBuilder tsv = new StringBuilder();
        for (int i = 0; i < 30; i++) {
            tsv.append(i % 3 == 0 ? "\\N" : Integer.toString(i)).append('\n');
        }
        List<ElementType> types = readColumnTypes(tsvReader(Map.of("mode", "escaped", "header_row", false)), tsv.toString());
        assertEquals(1, types.size());
        assertNotEquals(
            "escaped \\N must decode to null in the sample so the column infers numeric, not keyword",
            ElementType.BYTES_REF,
            types.get(0)
        );
    }

    /**
     * Same tripwire through the HEADERED inference path (inferSchemaFromSample): a header with
     * no {@code :type} annotations forces type inference from the sample.
     */
    public void testEscapedHeaderedInferenceDecodesNull() throws IOException {
        StringBuilder tsv = new StringBuilder("id\tn\n");
        for (int i = 0; i < 30; i++) {
            tsv.append("id").append(i).append('\t').append(i % 3 == 0 ? "\\N" : Integer.toString(i)).append('\n');
        }
        List<ElementType> types = readColumnTypes(tsvReader(Map.of("mode", "escaped")), tsv.toString());
        assertEquals(2, types.size());
        assertNotEquals("the n column must infer numeric, proving \\N decoded in the sample", ElementType.BYTES_REF, types.get(1));
    }

    /**
     * Tripwire for the hint: a non-decoding mode ({@code plain} here) whose sample carries the whole-field {@code \N}
     * null marker nudges toward {@code mode: escaped}. The hint is raised at resolve time (schema inference) and at
     * read time (first-split inference). Neither runs on a thread whose response headers reach the client, so the
     * former rides on the metadata and the latter goes to the read context's sink; nothing may land on this thread's
     * headers.
     */
    public void testPlainNullMarkerEmitsWarning() throws IOException {
        CsvFormatReader reader = tsvReader(Map.of("mode", "plain", "header_row", false));
        StorageObject object = new InMemoryStorageObject("id0\t\\N\nid1\tplain note\n".getBytes(StandardCharsets.UTF_8));

        assertNullMarkerWarning(reader.metadata(object).warnings());

        assertNullMarkerWarning(readAllCollectingWarnings(reader, object));
        assertTrue("the hint must never land on this thread's response headers", drainWarnings().isEmpty());
    }

    /**
     * A condensed repro: a column inferred {@code integer}
     * from its first two rows widens to {@code keyword} on a third, non-numeric row still inside the
     * sample. The widen must be reported — naming the column, the forced type, and the value — exactly
     * like the {@code \N} hint above, and must never land on this thread's response headers either.
     * Checked on both inference entry points: {@code metadata()} (planning) and {@code read()} without a
     * pre-resolved schema (the cold-resolve inline-inference path a first-split read without a schema
     * handed down by planning takes) — a within-file widen must warn on either.
     */
    public void testWithinSampleKeywordWideningEmitsWarning() throws IOException {
        CsvFormatReader reader = csvReader(Map.of());
        StorageObject object = new InMemoryStorageObject("a,b\n1,r1\n2,r2\noops,r3\n".getBytes(StandardCharsets.UTF_8));

        assertWideningWarning(reader.metadata(object).warnings());
        assertTrue("the widening notice must never land on this thread's response headers", drainWarnings().isEmpty());

        assertWideningWarning(readAllCollectingWarnings(reader, object));
        assertTrue("the widening notice must never land on this thread's response headers", drainWarnings().isEmpty());
    }

    /**
     * A column that only ever moves losslessly (here {@code integer -> long}) must stay silent, matching
     * the cross-file emitters' own gating ({@code emitKeywordFallbackWarnings} /
     * {@code emitPrecisionLossWarnings}, which likewise never fire on a lossless promotion).
     */
    public void testLosslessPromotionEmitsNoWideningWarning() throws IOException {
        CsvFormatReader reader = csvReader(Map.of());
        StorageObject object = new InMemoryStorageObject("a\n1\n9999999999\n".getBytes(StandardCharsets.UTF_8));

        assertTrue("a lossless promotion must not be reported", reader.metadata(object).warnings().isEmpty());
    }

    private static void assertWideningWarning(List<String> warnings) {
        assertTrue(
            "expected a within-sample widening warning naming the column, the forced type, and the value, got: " + warnings,
            warnings.stream().anyMatch(w -> w.contains("column [a]") && w.contains("[keyword]") && w.contains("oops"))
        );
    }

    /**
     * A read context without a sink (tests, benchmarks) falls back to this thread's response headers, the same fallback
     * {@code SkipWarnings} uses, so the two read-time channels agree. Production read paths always supply a sink.
     */
    public void testPlainNullMarkerFallsBackToHeaderWarningWithoutSink() throws IOException {
        CsvFormatReader reader = tsvReader(Map.of("mode", "plain", "header_row", false));
        readAll(reader, "id0\t\\N\nid1\tplain note\n");
        assertNullMarkerWarning(drainWarnings());
    }

    /**
     * Sharp-edge mitigation, config-time arm: {@code mode: escaped, quote: …} resolves to quoted, which hands the
     * escape char to Jackson and drops the C-style decode. The data scan can't catch this (Jackson rewrites
     * {@code \N} to {@code N} before the sample exists), so the notice is decided when the config is parsed and
     * exposed as {@link CsvFormatReader#configWarnings()} for the resolver to raise once per path. It is about the
     * options, not a file, so it stays off per-file metadata; and it is never a header on this thread.
     */
    public void testEscapedPlusQuoteWarnsDecodeDisabled() throws IOException {
        CsvFormatReader reader = tsvReader(Map.of("mode", "escaped", "quote", "\""));
        StorageObject object = new InMemoryStorageObject("a:keyword\tb:keyword\nx\ty\n".getBytes(StandardCharsets.UTF_8));

        List<String> configWarnings = reader.configWarnings();
        assertTrue(
            "expected a config-time decode-disabled warning, got: " + configWarnings,
            configWarnings.stream().anyMatch(w -> w.contains("turns off the [escaped] mode"))
        );
        List<String> fileWarnings = reader.metadata(object).warnings();
        assertTrue(
            "a file's metadata must not repeat the dataset-level notice, got: " + fileWarnings,
            fileWarnings.stream().noneMatch(w -> w.contains("turns off the [escaped] mode"))
        );
        assertTrue("the notice must never land on this thread's response headers", drainWarnings().isEmpty());
    }

    /**
     * The warning stays quiet when there is no whole-field {@code \N} and no contradictory override:
     * clean data (no false nudge), a literal Windows path {@code C:\temp} under plain (the path is NOT
     * a null marker — the key precision win over a broad backslash scan), and the {@code escaped} mode
     * with no quote (already decoding). No response warning of any kind should accumulate.
     */
    public void testNoWarningForCleanWindowsPathOrEscapedMode() throws IOException {
        CsvFormatReader plain = tsvReader(Map.of("mode", "plain", "header_row", false));
        CsvFormatReader escaped = tsvReader(Map.of("mode", "escaped", "header_row", false));
        for (var readerAndContent : List.of(
            Map.entry(plain, "id0\tclean\nid1\talso clean\n"),
            Map.entry(plain, "id0\tC:\\temp\nid1\tC:\\Users\n"),
            Map.entry(escaped, "id0\t\\N\nid1\tvalue\n")
        )) {
            StorageObject object = new InMemoryStorageObject(readerAndContent.getValue().getBytes(StandardCharsets.UTF_8));
            assertTrue("no resolve-time notice expected", readerAndContent.getKey().metadata(object).warnings().isEmpty());
            assertTrue("no read-time notice expected", readAllCollectingWarnings(readerAndContent.getKey(), object).isEmpty());
        }
        assertTrue("no response warning expected", drainWarnings().isEmpty());
    }

    /**
     * Core parity fix: a TSV row whose only content is TAB characters (the delimiter) must produce
     * empty/null fields on every read path — it must NOT be silently dropped as a "blank" row.
     * This covers the no-trim house path (direct walkers grammar) and the trim=true Jackson path.
     * The two paths must also agree with each other on row count and field values.
     */
    public void testTsvSeparatorOnlyRowEmitsNullFieldsNotDropped() throws IOException {
        // \t\t is TAB TAB — with a TAB delimiter this is 3 fields (all null/empty), not a blank line.
        String tsv = "a:keyword\tb:keyword\tc:keyword\nreal\tdata\trow\n\t\t\nmore\treal\tdata\n";

        // no-trim quoted path (house splitter)
        List<List<String>> plain = readAll(tsvReader(Map.of("mode", "quoted")), tsv);
        assertEquals("separator-only row must not be dropped (plain/house path)", 3, plain.size());
        assertEquals("separator-only row must have 3 fields (plain path)", 3, plain.get(1).size());
        assertNullOrEmpty(plain.get(1).get(0));
        assertNullOrEmpty(plain.get(1).get(1));
        assertNullOrEmpty(plain.get(1).get(2));

        // trim_spaces=true (Jackson path)
        List<List<String>> trimmed = readAll(tsvReader(Map.of("mode", "quoted", "trim_spaces", true)), tsv);
        assertEquals("separator-only row must not be dropped (trim_spaces path)", 3, trimmed.size());

        // both paths must produce identical results
        assertEquals("plain and trim_spaces paths must agree", plain, trimmed);
    }

    /**
     * Escaped-mode separator-only row: {@code \t\t} in TSV with mode=escaped must also emit
     * null/empty fields, not be dropped.
     */
    public void testTsvEscapedModeSeparatorOnlyRowEmitsNullFields() throws IOException {
        String tsv = "a:keyword\tb:keyword\tc:keyword\nreal\tdata\trow\n\t\t\nmore\treal\tdata\n";

        List<List<String>> rows = readAll(tsvReader(Map.of("mode", "escaped")), tsv);
        assertEquals("escaped-mode separator-only row must not be dropped", 3, rows.size());
        assertNullOrEmpty(rows.get(1).get(0));
        assertNullOrEmpty(rows.get(1).get(1));
        assertNullOrEmpty(rows.get(1).get(2));
    }

    /**
     * Whitespace-only rows (no delimiter characters) must be skipped on all paths — they are
     * genuine blank lines, not separator-only rows.
     */
    public void testWhitespaceOnlyRowIsSkipped() throws IOException {
        // spaces only — no TAB delimiter, genuinely blank
        String tsv = "a:keyword\tb:keyword\nreal\tdata\n   \nmore\treal\n";

        List<List<String>> plain = readAll(tsvReader(Map.of("mode", "quoted")), tsv);
        assertEquals("whitespace-only row must be skipped (plain/house path)", 2, plain.size());

        List<List<String>> trimmed = readAll(tsvReader(Map.of("mode", "quoted", "trim_spaces", true)), tsv);
        assertEquals("whitespace-only row must be skipped (trim_spaces path)", 2, trimmed.size());
    }

    /**
     * CSV separator-only row (comma-only). A row like {@code ","} with comma delimiter must produce
     * two empty/null fields, not be dropped, on both the house path and the Jackson (trim_spaces) path.
     */
    public void testCsvSeparatorOnlyRowEmitsNullFields() throws IOException {
        String csv = "a:keyword,b:keyword\nreal,data\n,\nmore,data\n";

        List<List<String>> plain = readAll(csvReader(Map.of()), csv);
        assertEquals("separator-only CSV row must not be dropped (plain path)", 3, plain.size());
        assertEquals("separator-only CSV row must have 2 fields (plain path)", 2, plain.get(1).size());
        assertNullOrEmpty(plain.get(1).get(0));
        assertNullOrEmpty(plain.get(1).get(1));

        List<List<String>> trimmed = readAll(csvReader(Map.of("trim_spaces", true)), csv);
        assertEquals("separator-only CSV row must not be dropped (trim_spaces path)", 3, trimmed.size());

        assertEquals("plain and trim_spaces paths must agree on row count and values", plain, trimmed);
    }

    /**
     * Regression: a TSV file whose first line is a separator-only row (only TABs, no column names)
     * must skip that line and take the next real header line. A {@code \t\t} leading row becomes empty
     * after {@code String.trim()}, so header discovery skips it and reads the next record.
     */
    public void testTsvSeparatorOnlyFirstLineSkippedForHeader() throws IOException {
        // First line "\t\t" is all TABs — trim → "" → skip. Second line has real column names.
        String tsv = "\t\t\na:keyword\tb:keyword\tc:keyword\nval\t1\t2\n";

        List<List<String>> rows = readAll(tsvReader(Map.of()), tsv);
        assertEquals("separator-only first line must be skipped; one data row expected", 1, rows.size());
        assertEquals("val", rows.get(0).get(0));
        assertEquals("1", rows.get(0).get(1));
        assertEquals("2", rows.get(0).get(2));
    }

    /**
     * Regression: a TSV header that starts with a leading TAB (e.g. {@code "\ta\tb"}) must produce
     * 3 columns, not 2. Before the fix, {@code record.trim()} stripped the leading TAB and collapsed
     * the header from 3 fields to 2, making subsequent data rows appear too wide.
     */
    public void testTsvLeadingTabHeaderPreservesColumnCount() throws IOException {
        // Untyped header with leading TAB: split by TAB → ["", "a", "b"] → 3 columns (inferred schema).
        String tsv = "\ta\tb\n\tx\ty\n";

        List<List<String>> rows = readAll(tsvReader(Map.of()), tsv);
        assertEquals("leading-TAB TSV header must yield 3 columns, not 2", 1, rows.size());
        assertEquals("data row must have 3 fields (including the empty-named first column)", 3, rows.get(0).size());
    }

    private static void assertNullOrEmpty(String value) {
        assertTrue("expected null or empty string for separator-only field, got: " + value, value == null || value.isEmpty());
    }

    private static void assertNullMarkerWarning(List<String> warnings) {
        // Match on a slice of the message and assert the directed action and a location field are present.
        assertTrue(
            "expected an undecoded null-marker response warning, got: " + warnings,
            warnings.stream()
                .anyMatch(
                    w -> w.contains("N] at sample row [")
                        && w.contains("is read as text")
                        && w.contains("; set [mode] to [escaped] to read it as null")
                )
        );
    }

    /** Drain and clear the response {@code Warning} headers accumulated on the test thread context. */
    private List<String> drainWarnings() {
        List<String> raw = threadContext.getResponseHeaders().getOrDefault("Warning", List.of());
        List<String> messages = raw.stream().map(s -> HeaderWarning.extractWarningValueFromWarningHeader(s, false)).toList();
        threadContext.stashContext();
        return messages;
    }

    /** The no-quote splitter never reports a too-large record for well-formed newline-terminated data. */
    public void testNewlineSplitterBoundaries() throws IOException {
        NewlineRecordSplitter splitter = new NewlineRecordSplitter(32);
        byte[] data = "row with a \" quote\nsecond\n".getBytes(StandardCharsets.UTF_8);
        assertEquals("row with a \" quote\n".length(), splitter.findNextRecordBoundary(new ByteArrayInputStream(data)));
        assertEquals(data.length - 1, splitter.findLastRecordBoundary(data, 0, data.length));

        byte[] oversized = ("x".repeat(40) + "\n").getBytes(StandardCharsets.UTF_8);
        assertEquals(RecordSplitter.RECORD_TOO_LARGE, splitter.findNextRecordBoundary(new ByteArrayInputStream(oversized)));
    }

    /**
     * A lone-CR boundary restores the peeked byte: reading the NEXT record through the SAME stream
     * starts at the first byte after the CR, so nothing is dropped. (The stream is passed as a
     * {@link BufferedInputStream} because the splitter only reuses an already-buffered stream —
     * a fresh wrapper per call would discard the wrapper's read-ahead between calls.)
     */
    public void testNewlineSplitterLoneCrRestoresPeekedByte() throws IOException {
        NewlineRecordSplitter splitter = new NewlineRecordSplitter(32);
        byte[] data = "a\rb\n".getBytes(StandardCharsets.UTF_8);
        InputStream stream = new BufferedInputStream(new ByteArrayInputStream(data));
        assertEquals(2L, splitter.findNextRecordBoundary(stream)); // "a\r"
        assertEquals(2L, splitter.findNextRecordBoundary(stream)); // "b\n" — the peeked 'b' was pushed back
    }

    // ---- harness ----

    private CsvFormatReader csvReader(Map<String, Object> config) {
        return configured(new CsvFormatReader(blockFactory, "csv", List.of(".csv")), config);
    }

    private CsvFormatReader tsvReader(Map<String, Object> config) {
        return configured(new CsvFormatReader(blockFactory, CsvFormatOptions.TSV, "tsv", List.of(".tsv")), config);
    }

    private static CsvFormatReader configured(CsvFormatReader reader, Map<String, Object> config) {
        return (CsvFormatReader) reader.withConfigTrackingConsumedKeys(config).value();
    }

    /** The inferred per-column {@link ElementType} from the first page (used to assert type inference). */
    private static List<ElementType> readColumnTypes(CsvFormatReader reader, String content) throws IOException {
        StorageObject object = new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
        try (CloseableIterator<Page> pages = reader.read(object, FormatReadContext.of(null, 100))) {
            if (pages.hasNext() == false) {
                return List.of();
            }
            Page page = pages.next();
            try {
                List<ElementType> types = new ArrayList<>(page.getBlockCount());
                for (int b = 0; b < page.getBlockCount(); b++) {
                    types.add(page.getBlock(b).elementType());
                }
                return types;
            } finally {
                page.releaseBlocks();
            }
        }
    }

    /** Reads {@code object} to exhaustion with a capturing informational sink and returns what the read sent to it. */
    private static List<String> readAllCollectingWarnings(CsvFormatReader reader, StorageObject object) throws IOException {
        List<String> sink = new ArrayList<>();
        FormatReadContext context = FormatReadContext.builder().batchSize(100).informationalWarningSink(sink::add).build();
        try (CloseableIterator<Page> pages = reader.read(object, context)) {
            while (pages.hasNext()) {
                pages.next().releaseBlocks();
            }
        }
        return sink;
    }

    /** Reads every page and renders each value as a string ({@code null} stays null). */
    private static List<List<String>> readAll(CsvFormatReader reader, String content) throws IOException {
        return readAll(reader, new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8)), FormatReadContext.of(null, 100));
    }

    private static List<List<String>> readAll(CsvFormatReader reader, StorageObject object, FormatReadContext context) throws IOException {
        List<List<String>> rows = new ArrayList<>();
        try (CloseableIterator<Page> pages = reader.read(object, context)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        List<String> row = new ArrayList<>(page.getBlockCount());
                        for (int b = 0; b < page.getBlockCount(); b++) {
                            BytesRefBlock block = page.getBlock(b);
                            if (block.isNull(p)) {
                                row.add(null);
                            } else {
                                row.add(block.getBytesRef(block.getFirstValueIndex(p), new BytesRef()).utf8ToString());
                            }
                        }
                        rows.add(row);
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return rows;
    }

    private record OverCapCase(String name, String csv, boolean escape) {}

    /**
     * Trips the record cap exactly on each lookahead branch (doubled quote, escaped follower inside and
     * outside quotes, and LF in CRLF) on the direct-block path, pinning {@code fail_fast} error and
     * {@code skip_row} recovery.
     */
    public void testOverCapLookaheadBranchesFailStrictAndRecoverLenient() throws IOException {
        int cap = 20;
        FormatReadContext context = FormatReadContext.builder()
            .batchSize(100)
            .firstSplit(true)
            .lastSplit(true)
            .recordAligned(false)
            .readSchema(TWO_KEYWORDS)
            .fileHeaderColumns(List.of("a", "b"))
            .maxRecordBytes(cap)
            .build();
        List<OverCapCase> cases = List.of(
            new OverCapCase("doubled quote", "a,b\n\"" + "x".repeat(18) + "\"\"zz\",2\nu,v\n", false),
            new OverCapCase("escaped inside quotes", "a,b\n\"" + "x".repeat(18) + "\\azz\",2\nu,v\n", true),
            new OverCapCase("escaped outside quotes", "a,b\n" + "x".repeat(19) + "\\azz,2\nu,v\n", true),
            new OverCapCase("LF after CR", "a,b\r\n" + "x".repeat(17) + ",2\r\nu,v\r\n", false)
        );
        for (OverCapCase tc : cases) {
            Map<String, Object> strictConfig = tc.escape()
                ? Map.of("escape", "\\", "error_mode", "fail_fast")
                : Map.of("error_mode", "fail_fast");
            CsvFormatReader strictReader = csvReader(strictConfig).withDirectBlockEnabled(true).withSchema(TWO_KEYWORDS);
            Exception ex = expectThrows(ExternalClientException.class, tc.name(), () -> drain(strictReader, bytes(tc.csv()), context));
            assertThat(tc.name(), ex.getCause(), instanceOf(CsvRecordTooLargeException.class));

            Map<String, Object> lenientConfig = tc.escape()
                ? Map.of("escape", "\\", "error_mode", "skip_row")
                : Map.of("error_mode", "skip_row");
            CsvFormatReader lenientReader = csvReader(lenientConfig).withDirectBlockEnabled(true).withSchema(TWO_KEYWORDS);
            assertEquals(tc.name(), List.of(List.of("u", "v")), readAll(lenientReader, bytes(tc.csv()), context));
            List<String> warnings = drainWarnings();
            assertTrue(
                tc.name() + ": expected skip_row warning, got: " + warnings,
                warnings.stream().anyMatch(w -> w.contains("record exceeds [20b]"))
            );
        }
    }

    private record InMemoryStorageObject(byte[] bytes) implements StorageObject {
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
            return StoragePath.of("mem://csv-mode-read-tests");
        }

        @Override
        public StorageIdentity storageIdentity() {
            return AbstractTestStorageObject.NOOP;
        }
    }
}
