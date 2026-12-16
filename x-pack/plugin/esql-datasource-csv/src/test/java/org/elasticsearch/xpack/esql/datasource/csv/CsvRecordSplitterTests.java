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
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;
import org.junit.Before;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;

public class CsvRecordSplitterTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    public void testTsvFindLastRecordBoundaryWithLiteralMidFieldQuotes() throws IOException {
        RecordSplitter splitter = splitter(quotedTsv());
        String data = "1\ta\"b\tc\n2\td\"e\"f\"g\th\n";
        byte[] buf = bytes(data);

        int boundary = splitter.findLastRecordBoundary(buf, buf.length);
        assertEquals("must find the terminating newline of the last complete record", buf.length - 1, boundary);
        assertEquals('\n', (char) buf[boundary]);
    }

    public void testTsvFindLastRecordBoundaryClickBenchShaped() throws IOException {
        RecordSplitter splitter = splitter(quotedTsv());
        String row = clickBenchShapedTsvRow();
        byte[] buf = bytes(row + row);

        int boundary = splitter.findLastRecordBoundary(buf, buf.length);
        assertEquals(buf.length - 1, boundary);
        assertEquals('\n', (char) buf[boundary]);
    }

    public void testTsvFindNextRecordBoundaryWithLiteralMidFieldQuotes() throws IOException {
        RecordSplitter splitter = splitter(quotedTsv());
        String row1 = "1\ta\"b\tc\n";
        byte[] buf = bytes(row1 + "2\td\te\n");

        long consumed = splitter.findNextRecordBoundary(new BufferedInputStream(new ByteArrayInputStream(buf)));
        assertEquals(row1.length(), consumed);
    }

    public void testTsvDoubledQuoteInQuotedFieldIsLiteral() throws IOException {
        RecordSplitter splitter = splitter(quotedTsv());
        String row1 = "\"a\"\"b\"\tc\n";
        byte[] buf = bytes(row1 + "d\te\n");

        assertEquals(row1.length(), splitter.findNextRecordBoundary(new BufferedInputStream(new ByteArrayInputStream(buf))));
        assertEquals(buf.length - 1, splitter.findLastRecordBoundary(buf, buf.length));
    }

    public void testBracketMvcNewlineDoesNotTerminateRecord() throws IOException {
        // CsvFormatOptions.DEFAULT now defaults to MultiValueSyntax.NONE, so a literal `[..\n..]` does
        // terminate at the first newline; construct an explicit BRACKETS options to test the bracket-aware path.
        RecordSplitter splitter = splitter(bracketsDefault());
        String row1 = "before,[line1\nline2\nline3],after\n";
        byte[] buf = bytes(row1 + "next\n");

        assertEquals(row1.length(), splitter.findNextRecordBoundary(new ByteArrayInputStream(buf)));
        assertEquals(buf.length - 1, splitter.findLastRecordBoundary(buf, buf.length));
    }

    public void testBracketMvcFindLastHonorsOffset() throws IOException {
        RecordSplitter splitter = splitter(bracketsDefault());
        byte[] prefix = bytes("xx");
        byte[] payload = bytes("a,[v1\nv2],b\nrow2,plain,c\n");
        byte[] buf = new byte[prefix.length + payload.length];
        System.arraycopy(prefix, 0, buf, 0, prefix.length);
        System.arraycopy(payload, 0, buf, prefix.length, payload.length);

        assertEquals(buf.length - 1, splitter.findLastRecordBoundary(buf, prefix.length, payload.length));
    }

    private static CsvFormatOptions bracketsDefault() {
        return new CsvFormatOptions(
            ',',
            '"',
            '\\',
            "//",
            null,
            StandardCharsets.UTF_8,
            null,
            CsvFormatOptions.DEFAULT_MAX_FIELD_SIZE,
            CsvFormatOptions.MultiValueSyntax.BRACKETS,
            true,
            CsvFormatOptions.DEFAULT_COLUMN_PREFIX
        );
    }

    /** Tab-delimited, quoting on, escaping off - the quote-aware TSV shape these boundary tests target. */
    private static CsvFormatOptions quotedTsv() {
        return new CsvFormatOptions(
            '\t',
            '"',
            '\\',
            "//",
            null,
            StandardCharsets.UTF_8,
            null,
            CsvFormatOptions.DEFAULT_MAX_FIELD_SIZE,
            CsvFormatOptions.MultiValueSyntax.NONE,
            true,
            CsvFormatOptions.DEFAULT_COLUMN_PREFIX,
            true,
            false,
            false
        );
    }

    /** No quoting, escaping on - the {@code mode=escaped} shape where a backslash carries the next byte verbatim. */
    private static CsvFormatOptions escaped() {
        return new CsvFormatOptions(
            ',',
            '"',
            '\\',
            "//",
            null,
            StandardCharsets.UTF_8,
            null,
            CsvFormatOptions.DEFAULT_MAX_FIELD_SIZE,
            CsvFormatOptions.MultiValueSyntax.NONE,
            true,
            CsvFormatOptions.DEFAULT_COLUMN_PREFIX,
            false,
            true,
            false
        );
    }

    public void testEscapedModeDisablesStridedProbing() {
        // mode=escaped has quoting off but escaping on: a backslash-escaped raw newline is in-field content,
        // so a mid-file probe could land right after a lone escape and misread the newline as a terminator.
        // The reader must therefore hand out the non-strided splitter, not the plain newline splitter.
        assertFalse(productionSplitter(escaped()).supportsStridedProbing());
    }

    public void testEscapedNewlineDoesNotTerminateRecord() throws IOException {
        RecordSplitter splitter = splitter(escaped());
        // x \ <NL> y <NL> z <NL> : the backslash escapes the first newline, so the first record is
        // "x\<NL>y" and the file holds two records, not three physical lines.
        byte[] buf = bytes("x\\\ny\nz\n");

        assertEquals("x\\\ny\n".length(), splitter.findNextRecordBoundary(new ByteArrayInputStream(buf)));
        assertEquals(buf.length - 1, splitter.findLastRecordBoundary(buf, buf.length));
    }

    public void testEscapedModeBoundaryCountAgreesWithReadRecord() throws IOException {
        CsvFormatOptions options = escaped();
        RecordSplitter splitter = splitter(options);
        // Rows whose fields carry backslash-escaped newlines, plain newlines, and escaped backslashes.
        String data = "a\\\nb\nc,d\ne\\\\\nf\\\ng\\\nh\n";
        byte[] buf = bytes(data);

        int parserRecords = 0;
        try (BufferedReader br = new BufferedReader(new StringReader(data))) {
            CsvLogicalRecordReader recordReader = new CsvLogicalRecordReader(
                br,
                options.quoteChar(),
                options.delimiter(),
                options.escapeChar(),
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                options.encoding(),
                options.quoting(),
                options.escaping()
            );
            while (recordReader.readRecord(false) != null) {
                parserRecords++;
            }
        }

        int scannerRecords = 0;
        BufferedInputStream in = new BufferedInputStream(new ByteArrayInputStream(buf));
        while (splitter.findNextRecordBoundary(in) >= 0) {
            scannerRecords++;
        }

        assertEquals("record count mismatch for escaped data:\n" + data, parserRecords, scannerRecords);
        assertEquals(buf.length - 1, splitter.findLastRecordBoundary(buf, buf.length));
    }

    public void testMultiValueSyntaxNoneDoesNotTreatBracketsAsMvc() throws IOException {
        CsvFormatOptions options = new CsvFormatOptions(
            ',',
            '"',
            '\\',
            "//",
            null,
            StandardCharsets.UTF_8,
            null,
            CsvFormatOptions.DEFAULT_MAX_FIELD_SIZE,
            CsvFormatOptions.MultiValueSyntax.NONE,
            true,
            CsvFormatOptions.DEFAULT_COLUMN_PREFIX
        );
        RecordSplitter splitter = splitter(options);
        byte[] buf = bytes("before,[not\nmvc],after\nnext\n");

        assertEquals("before,[not\n".length(), splitter.findNextRecordBoundary(new ByteArrayInputStream(buf)));
    }

    public void testRecordBoundaryCountAgreesWithReadCsvRecord() throws IOException {
        for (boolean tsv : new boolean[] { true, false }) {
            CsvFormatOptions options = tsv ? CsvFormatOptions.TSV : CsvFormatOptions.DEFAULT;
            RecordSplitter splitter = splitter(options);
            char delim = options.delimiter();
            boolean bracketAware = options.multiValueSyntax() == CsvFormatOptions.MultiValueSyntax.BRACKETS && delim == ',';

            int rows = randomIntBetween(5, 50);
            StringBuilder sb = new StringBuilder();
            for (int r = 0; r < rows; r++) {
                int cols = randomIntBetween(1, 8);
                for (int c = 0; c < cols; c++) {
                    if (c > 0) {
                        sb.append(delim);
                    }
                    sb.append(randomFieldWithLiteralQuotes(delim));
                }
                sb.append('\n');
            }
            String data = sb.toString();
            byte[] buf = bytes(data);

            int parserRecords = 0;
            try (BufferedReader br = new BufferedReader(new StringReader(data))) {
                // The reader's quote/escape awareness must match the options the splitter reads, so the two
                // agree on where records end (TSV is now plain, DEFAULT is quoted).
                CsvLogicalRecordReader recordReader = new CsvLogicalRecordReader(
                    br,
                    options.quoteChar(),
                    delim,
                    options.escapeChar(),
                    SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                    options.encoding(),
                    options.quoting(),
                    options.escaping()
                );
                while (recordReader.readRecord(bracketAware) != null) {
                    parserRecords++;
                }
            }

            int scannerRecords = 0;
            BufferedInputStream in = new BufferedInputStream(new ByteArrayInputStream(buf));
            while (splitter.findNextRecordBoundary(in) >= 0) {
                scannerRecords++;
            }

            assertEquals("record count mismatch (tsv=" + tsv + ") for data:\n" + data, parserRecords, scannerRecords);
            assertEquals(buf.length - 1, splitter.findLastRecordBoundary(buf, buf.length));
        }
    }

    public void testLoneCrBoundaryCountAgreesWithReadCsvRecord() throws IOException {
        CsvFormatOptions options = CsvFormatOptions.DEFAULT;
        RecordSplitter splitter = splitter(options);
        String data = "a,b\rc,d\r\"e\rf\",g\r";
        byte[] buf = bytes(data);

        int parserRecords = 0;
        try (BufferedReader br = new BufferedReader(new StringReader(data))) {
            CsvLogicalRecordReader recordReader = new CsvLogicalRecordReader(
                br,
                options.quoteChar(),
                options.delimiter(),
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                options.encoding()
            );
            while (recordReader.readRecord(false) != null) {
                parserRecords++;
            }
        }

        int scannerRecords = 0;
        BufferedInputStream in = new BufferedInputStream(new ByteArrayInputStream(buf));
        while (splitter.findNextRecordBoundary(in) >= 0) {
            scannerRecords++;
        }

        assertEquals(parserRecords, scannerRecords);
        assertEquals(buf.length - 1, splitter.findLastRecordBoundary(buf, buf.length));
    }

    public void testQuotedReaderDisablesStridedProbing() {
        // Route through the production factory: with quoting on the reader hands out the quote-aware
        // splitter, whose state machine can carry a record across a raw newline. A mid-file probe is then
        // unsafe, so it reports it cannot be probed at arbitrary offsets and must be driven serially.
        assertFalse(productionSplitter(CsvFormatOptions.DEFAULT).supportsStridedProbing());
        assertFalse(productionSplitter(bracketsDefault()).supportsStridedProbing());
    }

    public void testPlainReaderKeepsStridedProbing() {
        // Route through the production factory: with quoting off (default .tsv is plain, and .csv with
        // mode=plain) every newline is an unambiguous boundary, so the reader hands out the plain newline
        // splitter that keeps the strided default enabling cross-node byte-range splitting.
        assertTrue(productionSplitter(CsvFormatOptions.TSV).supportsStridedProbing());
        assertTrue(plainModeCsvSplitter().supportsStridedProbing());
    }

    /**
     * Mirrors production: the reader, not the caller, picks the splitter from the quoting knob
     * (see {@link CsvFormatReader#recordSplitter(int)}). Tests of strided probing must go through here
     * rather than constructing a {@link CsvRecordSplitter} directly, since a plain file never gets one.
     */
    private RecordSplitter productionSplitter(CsvFormatOptions options) {
        // multiline_fields left unset would cut a quoting dialect on plain newlines, so ask for the quote-aware walk.
        return ((CsvFormatReader) new CsvFormatReader(blockFactory).withOptions(options).withConfig(Map.of("multiline_fields", true)))
            .recordSplitter();
    }

    /**
     * Plain-mode CSV via the real config path ({@code WITH {"mode":"plain"}}) rather than hand-building
     * every option field, so the test tracks whatever plain mode actually installs in production.
     */
    private RecordSplitter plainModeCsvSplitter() {
        SegmentableFormatReader reader = (SegmentableFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("mode", "plain"));
        return reader.recordSplitter();
    }

    private static RecordSplitter splitter(CsvFormatOptions options) {
        return new CsvRecordSplitter(options, SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String clickBenchShapedTsvRow() {
        StringBuilder row = new StringBuilder();
        for (int c = 0; c < 105; c++) {
            if (c > 0) {
                row.append('\t');
            }
            switch (c % 7) {
                case 0 -> row.append(c);
                case 3 -> row.append("http://x/?q=\"a\"&p=").append(c);
                case 5 -> row.append("Title \"with\" quotes ").append(c);
                default -> row.append('v').append(c);
            }
        }
        row.append('\n');
        return row.toString();
    }

    private String randomFieldWithLiteralQuotes(char delim) {
        if (randomInt(4) == 0) {
            StringBuilder b = new StringBuilder("\"");
            int n = randomIntBetween(0, 6);
            for (int i = 0; i < n; i++) {
                int pick = randomInt(4);
                switch (pick) {
                    case 0 -> b.append(delim);
                    case 1 -> b.append('\n');
                    case 2 -> b.append("\"\"");
                    default -> b.append((char) ('a' + randomInt(25)));
                }
            }
            b.append('"');
            return b.toString();
        }
        StringBuilder b = new StringBuilder();
        b.append((char) ('a' + randomInt(25)));
        int n = randomIntBetween(0, 8);
        for (int i = 0; i < n; i++) {
            b.append(randomBoolean() ? '"' : (char) ('a' + randomInt(25)));
        }
        return b.toString();
    }

    /**
     * Differential + independent-oracle property test for {@link CsvRecordSplitter#tailProbe} and
     * {@link CsvRecordSplitter#findLastRecordBoundary}: checks that every converged tail probe lands on a true
     * record start from an independent forward oracle, agrees with {@link CsvRecordSplitter#findProvenRecordBoundary(InputStream)},
     * matches {@link CsvRecordSplitter#findLastRecordBoundaryQuotedFieldsOnly}, and actually converges in at least
     * half the generated chunks per option set.
     */
    public void testTailProbeDifferentialAndOracle() throws IOException {
        int window = CsvRecordSplitter.TAIL_PROBE_WINDOW_BYTES;
        int totalCases = 16;
        for (CsvFormatOptions options : List.of(quotedComma(), CsvTestOptions.csvDefaults(), escaped())) {
            CsvRecordSplitter splitter = new CsvRecordSplitter(options, SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES);
            int convergedCount = 0;
            for (int iter = 0; iter < totalCases; iter++) {
                int offset = randomIntBetween(1, 29);
                int len = window + randomIntBetween(1, 32 * 1024);
                int trailing = randomIntBetween(0, 17);
                byte[] chunkBytes = buildTailProbeChunk(options, len, window, iter);
                byte[] buf = new byte[offset + len + trailing];
                Arrays.fill(buf, 0, offset, (byte) '"');
                buf[0] = '\n';
                System.arraycopy(chunkBytes, 0, buf, offset, len);
                Arrays.fill(buf, offset + len, buf.length, (byte) '\n');

                Set<Integer> trueRecordStarts = independentTrueRecordStarts(buf, offset, len, options);
                int provenStart = splitter.tailProbe(buf, offset, len);
                int probeStart = offset + len - window;
                long streamProbed = splitter.findProvenRecordBoundary(new ByteArrayInputStream(buf, probeStart, window));
                if (provenStart >= 0) {
                    convergedCount++;
                    assertTrue(
                        "tailProbe returned non-record-start " + provenStart + " (options=" + options + ", iter=" + iter + ")",
                        trueRecordStarts.contains(provenStart)
                    );
                    assertEquals(
                        "byte[] tailProbe and InputStream findProvenRecordBoundary must agree (iter=" + iter + ")",
                        (long) (provenStart - probeStart),
                        streamProbed
                    );
                } else {
                    assertEquals((int) RecordSplitter.AMBIGUOUS, provenStart);
                    assertEquals(RecordSplitter.AMBIGUOUS, streamProbed);
                }
                assertEquals(
                    "findLastRecordBoundary must equal full scan (iter=" + iter + ")",
                    splitter.findLastRecordBoundaryQuotedFieldsOnly(buf, offset, len),
                    splitter.findLastRecordBoundary(buf, offset, len)
                );
            }
            assertTrue(
                "expected at least half of cases to converge for quoting="
                    + options.quoting()
                    + ", escaping="
                    + options.escaping()
                    + ", got "
                    + convergedCount
                    + "/"
                    + totalCases,
                convergedCount >= totalCases / 2
            );
        }
    }

    /** Quote opens before {@code probeStart}: converges if closed inside window, falls back if kept open through end. */
    public void testTailProbeQuoteOpeningBeforeWindow() throws IOException {
        int window = CsvRecordSplitter.TAIL_PROBE_WINDOW_BYTES;
        CsvRecordSplitter splitter = new CsvRecordSplitter(quotedComma(), SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES);

        // Case A: quote opens before probeStart, closes inside [probeStart, end), followed by more records.
        String prefix = "r1,ok\n\"open-before-window\n";
        int totalLen = window + 4096;
        StringBuilder sb = new StringBuilder(prefix);
        while (sb.length() < totalLen - window + 256) {
            sb.append("inside-quote-line\n");
        }
        sb.append("close-quote\",after\n\"r2\",tail\nr3,partial");
        while (sb.length() < totalLen) {
            sb.append('z');
        }
        byte[] closedBuf = bytes(sb.substring(0, totalLen));
        assertTrue("expected convergence after quote closes in window", splitter.tailProbe(closedBuf, 0, closedBuf.length) >= 0);
        int expectedClosed = splitter.findLastRecordBoundaryQuotedFieldsOnly(closedBuf, 0, closedBuf.length);
        assertEquals(expectedClosed, splitter.findLastRecordBoundary(closedBuf, 0, closedBuf.length));
        assertTrue(expectedClosed > totalLen - window);

        // Case B: quote opens before probeStart and stays open through end with embedded newlines in the window.
        String preQuote = "r1,ok\n";
        StringBuilder openSb = new StringBuilder(preQuote).append('"');
        while (openSb.length() < totalLen) {
            openSb.append("embedded-line\n");
        }
        byte[] openBuf = bytes(openSb.substring(0, totalLen));
        assertEquals((int) RecordSplitter.AMBIGUOUS, splitter.tailProbe(openBuf, 0, openBuf.length));
        assertEquals(preQuote.length() - 1, splitter.findLastRecordBoundary(openBuf, 0, openBuf.length));
        assertEquals(
            splitter.findLastRecordBoundaryQuotedFieldsOnly(openBuf, 0, openBuf.length),
            splitter.findLastRecordBoundary(openBuf, 0, openBuf.length)
        );
    }

    /** CRLF chunks > W, CRLF straddling probeStart, lone CR inside window, and lone CR as the final byte. */
    public void testTailProbeCrLfAndLoneCrSeams() throws IOException {
        int window = CsvRecordSplitter.TAIL_PROBE_WINDOW_BYTES;
        CsvRecordSplitter splitter = new CsvRecordSplitter(quotedComma(), SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES);

        // 1. CRLF-delimited chunk > W
        StringBuilder crlf = new StringBuilder();
        int row = 0;
        while (crlf.length() < window + 4096) {
            crlf.append("\"q").append(row).append("\",v").append(row).append("\r\n");
            row++;
        }
        crlf.append("open");
        byte[] crlfBuf = bytes(crlf.toString());
        assertTrue(splitter.tailProbe(crlfBuf, 0, crlfBuf.length) >= 0);
        assertEquals(
            splitter.findLastRecordBoundaryQuotedFieldsOnly(crlfBuf, 0, crlfBuf.length),
            splitter.findLastRecordBoundary(crlfBuf, 0, crlfBuf.length)
        );

        // 2. CRLF straddling probeStart: \r at probeStart - 1, \n at probeStart
        int totalLen = window + 2048;
        int probeStart = totalLen - window;
        StringBuilder straddle = new StringBuilder();
        while (straddle.length() < probeStart - 16) {
            straddle.append("\"p\",1\r\n");
        }
        while (straddle.length() < probeStart - 1) {
            straddle.append('a');
        }
        straddle.setLength(probeStart - 1);
        straddle.append("\r\n");
        assertEquals('\r', straddle.charAt(probeStart - 1));
        assertEquals('\n', straddle.charAt(probeStart));
        while (straddle.length() < totalLen - 5) {
            straddle.append("\"q\",2\r\n");
        }
        straddle.setLength(totalLen);
        byte[] straddleBuf = bytes(straddle.toString());
        int proven = splitter.tailProbe(straddleBuf, 0, straddleBuf.length);
        if (proven >= 0) {
            assertTrue(independentTrueRecordStarts(straddleBuf, 0, straddleBuf.length, quotedComma()).contains(proven));
        }
        assertEquals(
            splitter.findLastRecordBoundaryQuotedFieldsOnly(straddleBuf, 0, straddleBuf.length),
            splitter.findLastRecordBoundary(straddleBuf, 0, straddleBuf.length)
        );

        // 3. Lone \r inside window and lone \r as the final byte buf[end - 1]
        StringBuilder loneCr = new StringBuilder();
        while (loneCr.length() < window + 2048) {
            loneCr.append("\"k\",val\r");
        }
        loneCr.append("tail\r");
        byte[] loneCrBuf = bytes(loneCr.toString());
        assertEquals(loneCrBuf.length - 1, splitter.findLastRecordBoundary(loneCrBuf, 0, loneCrBuf.length));
        assertEquals(
            splitter.findLastRecordBoundaryQuotedFieldsOnly(loneCrBuf, 0, loneCrBuf.length),
            splitter.findLastRecordBoundary(loneCrBuf, 0, loneCrBuf.length)
        );

        // 4. Lone \r as buf[end - 1] with no earlier convergence (quote-free): tailProbe returns AMBIGUOUS, fallback returns end - 1.
        StringBuilder quoteFreeCr = new StringBuilder();
        while (quoteFreeCr.length() < window + 2048) {
            quoteFreeCr.append("plain,1\r");
        }
        byte[] quoteFreeCrBuf = bytes(quoteFreeCr.toString());
        assertEquals((int) RecordSplitter.AMBIGUOUS, splitter.tailProbe(quoteFreeCrBuf, 0, quoteFreeCrBuf.length));
        assertEquals(quoteFreeCrBuf.length - 1, splitter.findLastRecordBoundary(quoteFreeCrBuf, 0, quoteFreeCrBuf.length));
    }

    /** Unterminated record > W within maxRecordBytes returns -1; exceeding maxRecordBytes falls back and returns RECORD_TOO_LARGE. */
    public void testTailProbeChunkWithNoBoundary() throws IOException {
        int window = CsvRecordSplitter.TAIL_PROBE_WINDOW_BYTES;
        byte[] unterminated = new byte[window + 1024];
        Arrays.fill(unterminated, (byte) 'x');

        CsvRecordSplitter largeCap = new CsvRecordSplitter(quotedComma(), SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES);
        assertEquals((int) RecordSplitter.AMBIGUOUS, largeCap.tailProbe(unterminated, 0, unterminated.length));
        assertEquals(-1, largeCap.findLastRecordBoundary(unterminated, 0, unterminated.length));

        CsvRecordSplitter smallCap = new CsvRecordSplitter(quotedComma(), window + 512);
        assertEquals((int) RecordSplitter.RECORD_TOO_LARGE, smallCap.findLastRecordBoundary(unterminated, 0, unterminated.length));

        // Oversized first record followed by 64 KiB of short quoted rows: the tail converges, so without the
        // length <= maxRecordBytes gate tailProbe would return a late boundary instead of RECORD_TOO_LARGE.
        StringBuilder oversizedThenQuoted = new StringBuilder();
        oversizedThenQuoted.append("x".repeat(window + 513)).append('\n');
        int tailStart = oversizedThenQuoted.length();
        while (oversizedThenQuoted.length() - tailStart < window + 256) {
            oversizedThenQuoted.append("\"q\",1\n");
        }
        byte[] oversizedThenQuotedBuf = bytes(oversizedThenQuoted.toString());
        assertTrue(
            "tail must converge so this case exercises the length <= maxRecordBytes gate",
            smallCap.tailProbe(oversizedThenQuotedBuf, 0, oversizedThenQuotedBuf.length) >= 0
        );
        assertEquals(
            (int) RecordSplitter.RECORD_TOO_LARGE,
            smallCap.findLastRecordBoundary(oversizedThenQuotedBuf, 0, oversizedThenQuotedBuf.length)
        );

        // When length > maxRecordBytes and a valid boundary precedes an oversized tail, fallback returns the safe boundary.
        byte[] prefix = bytes("ok\n");
        byte[] withSafePrefix = new byte[prefix.length + unterminated.length];
        System.arraycopy(prefix, 0, withSafePrefix, 0, prefix.length);
        System.arraycopy(unterminated, 0, withSafePrefix, prefix.length, unterminated.length);
        assertEquals(prefix.length - 1, smallCap.findLastRecordBoundary(withSafePrefix, 0, withSafePrefix.length));
    }

    /** Chunks around the exact TAIL_PROBE_WINDOW_BYTES seam (0, 1, W - 1, W, W + 1) match the full scan. */
    public void testTailProbeChunksAroundWindowBoundary() throws IOException {
        int window = CsvRecordSplitter.TAIL_PROBE_WINDOW_BYTES;
        CsvRecordSplitter splitter = new CsvRecordSplitter(quotedComma(), SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES);
        StringBuilder sb = new StringBuilder();
        while (sb.length() < window + 64) {
            sb.append("\"a\nb\",123\n");
        }
        byte[] raw = bytes(sb.toString());
        for (int len : new int[] { 0, 1, window - 1, window, window + 1 }) {
            int offset = 7;
            byte[] buf = new byte[offset + len + 5];
            Arrays.fill(buf, (byte) '"');
            System.arraycopy(raw, 0, buf, offset, len);
            assertEquals(
                "mismatch at len=" + len,
                splitter.findLastRecordBoundaryQuotedFieldsOnly(buf, offset, len),
                splitter.findLastRecordBoundary(buf, offset, len)
            );
        }
    }

    /** Quoted records before probeStart followed by an unquoted tail falls back via AMBIGUOUS and returns exact boundary. */
    public void testTailProbeQuoteFreeTailUnderQuotingOn() throws IOException {
        int window = CsvRecordSplitter.TAIL_PROBE_WINDOW_BYTES;
        CsvRecordSplitter splitter = new CsvRecordSplitter(quotedComma(), SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES);
        StringBuilder sb = new StringBuilder("\"q1\",1\n\"q2\",2\n");
        while (sb.length() < window + 2048) {
            sb.append("plain,row\n");
        }
        sb.append("open");
        byte[] buf = bytes(sb.toString());
        assertEquals((int) RecordSplitter.AMBIGUOUS, splitter.tailProbe(buf, 0, buf.length));
        assertEquals(
            splitter.findLastRecordBoundaryQuotedFieldsOnly(buf, 0, buf.length),
            splitter.findLastRecordBoundary(buf, 0, buf.length)
        );
    }

    /** Bracket MVC chunks larger than the tail-probe window stay on the bracket-aware scanner, not the quoted-only probe. */
    public void testBracketMvcChunkAboveWindowUsesBracketScanner() throws IOException {
        int window = CsvRecordSplitter.TAIL_PROBE_WINDOW_BYTES;
        StringBuilder sb = new StringBuilder();
        while (sb.length() < window + 1024) {
            sb.append("\"q\",1\n");
        }
        int expectedBoundary = sb.length() - 1;
        sb.append("a,[open1\nopen2],b");
        byte[] buf = bytes(sb.toString());
        RecordSplitter splitter = splitter(bracketsDefault());
        assertEquals(expectedBoundary, splitter.findLastRecordBoundary(buf, 0, buf.length));
    }

    /**
     * Reads a CSV payload larger than the streaming chunk size with a quoted multiline field exceeding one chunk
     * through {@link StreamingParallelParsingCoordinator} ({@code growUntilRecordBoundary}) and checks exact row
     * parity against a serial {@link CsvFormatReader#read} pass.
     */
    public void testCoordinatorGrowPathWithMultilineFieldLongerThanChunk() throws Exception {
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false), datasetColumn("note", DataType.KEYWORD, false));
        CsvFormatReader reader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(
            Map.of("header_row", true, "multiline_fields", true)
        ).withDeclaredProvenanceBinding(true).withSchema(schema);
        long chunkSize = reader.minimumSegmentSize();

        StringBuilder csv = new StringBuilder("id,note\n");
        long id = 0;
        for (int i = 0; i < 40; i++) {
            csv.append(id++).append(",\"pre-").append(i).append("\nline2\"\n");
        }
        // Single quoted multiline field longer than one streaming chunk (> chunkSize), forcing growUntilRecordBoundary.
        csv.append(id++).append(",\"");
        StringBuilder bigField = new StringBuilder();
        while (bigField.length() < chunkSize + 32 * 1024) {
            bigField.append("chunk-spanning-\"\"line\"\"-").append(bigField.length()).append('\n');
        }
        csv.append(bigField).append("\"\n");
        for (int i = 0; i < 4000; i++) {
            csv.append(id++).append(",\"post-").append(i).append("\nline2\"\n");
        }
        byte[] csvBytes = bytes(csv.toString());

        List<String> serialRows = new ArrayList<>();
        try (
            CloseableIterator<Page> serialPages = reader.read(
                new BytesStorageObject(csvBytes),
                FormatReadContext.builder()
                    .firstSplit(true)
                    .lastSplit(true)
                    .recordAligned(true)
                    .batchSize(1000)
                    .readSchema(schema)
                    .projectedColumns(List.of("id", "note"))
                    .build()
            )
        ) {
            collectRows(serialPages, serialRows);
        }

        // Cap each read at 8 KiB ending at the last '\n' in that slice so growUntilNewline stops inside the
        // still-open multiline field at an embedded newline before the closing quote.
        InputStream shortGrowStream = new InputStream() {
            private int pos;

            @Override
            public int read() {
                return pos < csvBytes.length ? csvBytes[pos++] & 0xff : -1;
            }

            @Override
            public int read(byte[] b, int off, int len) {
                if (pos >= csvBytes.length) {
                    return -1;
                }
                int max = Math.min(len, Math.min(8192, csvBytes.length - pos));
                int n = max;
                for (int i = max - 1; i >= 0; i--) {
                    if (csvBytes[pos + i] == '\n') {
                        n = i + 1;
                        break;
                    }
                }
                System.arraycopy(csvBytes, pos, b, off, n);
                pos += n;
                return n;
            }
        };

        List<String> parallelRows = new ArrayList<>();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (
            CloseableIterator<Page> parallelPages = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                shortGrowStream,
                null,
                List.of("id", "note"),
                1000,
                4,
                executor,
                ErrorPolicy.STRICT,
                schema,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            )
        ) {
            collectRows(parallelPages, parallelRows);
        } finally {
            executor.shutdownNow();
        }

        assertEquals(id, serialRows.size());
        assertEquals(serialRows, parallelRows);
    }

    private static void collectRows(CloseableIterator<Page> pages, List<String> out) {
        BytesRef scratch = new BytesRef();
        while (pages.hasNext()) {
            Page page = pages.next();
            try {
                LongBlock ids = (LongBlock) page.getBlock(0);
                BytesRefBlock notes = (BytesRefBlock) page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    out.add(ids.getLong(i) + ":" + notes.getBytesRef(notes.getFirstValueIndex(i), scratch).utf8ToString());
                }
            } finally {
                page.releaseBlocks();
            }
        }
    }

    private byte[] buildTailProbeChunk(CsvFormatOptions options, int len, int window, int iter) {
        int probeStart = len - window;
        StringBuilder sb = new StringBuilder(len + 256);
        boolean plantedStraddle = false;
        while (sb.length() < len) {
            if (plantedStraddle == false && sb.length() + 80 >= probeStart && sb.length() < probeStart) {
                plantedStraddle = true;
                int mode = iter % 4;
                if (mode == 0 && options.quoting()) {
                    // Multiline quoted field straddling probeStart.
                    while (sb.length() < probeStart - 3) {
                        sb.append('x');
                    }
                    sb.append(",\"a\nb\nc\",end\n");
                    continue;
                } else if (mode == 1) {
                    // CRLF straddling probeStart (\r at probeStart - 1, \n at probeStart).
                    while (sb.length() < probeStart - 1) {
                        sb.append('k');
                    }
                    sb.setLength(probeStart - 1);
                    sb.append("\r\n\"after\",1\n");
                    continue;
                } else if (mode == 2) {
                    // Lone CR right before probeStart.
                    while (sb.length() < probeStart - 1) {
                        sb.append('m');
                    }
                    sb.setLength(probeStart - 1);
                    sb.append("\r\"next\",2\n");
                    continue;
                } else if (options.escaping()) {
                    // Escaped newline or escaped quote straddling probeStart.
                    while (sb.length() < probeStart - 1) {
                        sb.append('e');
                    }
                    sb.setLength(probeStart - 1);
                    sb.append(options.quoting() ? "\\\"q\\\"\n" : "\\\nx\n");
                    continue;
                }
            }
            int cols = randomIntBetween(1, 4);
            for (int c = 0; c < cols; c++) {
                if (c > 0) {
                    sb.append(',');
                }
                sb.append(randomTailProbeField(options, c == 0));
            }
            sb.append(randomFrom("\n", "\r\n", "\r"));
        }
        return Arrays.copyOf(bytes(sb.toString()), len);
    }

    private String randomTailProbeField(CsvFormatOptions options, boolean firstCol) {
        // Bias toward quoted fields when quoting is on so probes converge frequently.
        if (options.quoting() && (firstCol || randomInt(4) != 0)) {
            int pick = randomInt(5);
            return switch (pick) {
                case 0 -> "\"q" + randomInt(99) + "\"";
                case 1 -> "\"multi\nline" + randomInt(9) + "\"";
                case 2 -> "\"doubled\"\"q\"";
                case 3 -> options.escaping() ? "\"esc\\\"q\"" : "\"a,b\"";
                default -> " \"ws\"";
            };
        }
        if (options.escaping() && randomInt(3) == 0) {
            return randomFrom("a\\\nb", "c\\\\d", "e\\,f");
        }
        return "v" + randomInt(99);
    }

    /** Independent forward CSV record-start oracle in the test (never calls production CsvRecordSplitter methods). */
    private static Set<Integer> independentTrueRecordStarts(byte[] buf, int offset, int length, CsvFormatOptions options) {
        Set<Integer> starts = new HashSet<>();
        starts.add(offset);
        int end = offset + length;
        boolean quoteAware = options.quoting();
        boolean escapeAware = options.escaping();
        byte quote = (byte) options.quoteChar();
        byte escape = (byte) options.escapeChar();
        byte delim = (byte) options.delimiter();
        boolean inQuotes = false;
        boolean atFieldStart = true;
        int i = offset;
        while (i < end) {
            byte b = buf[i];
            if (escapeAware && b == escape) {
                i += (i + 1 < end) ? 2 : 1;
                if (inQuotes == false) {
                    atFieldStart = false;
                }
                continue;
            }
            if (inQuotes) {
                if (b == quote) {
                    if (i + 1 < end && buf[i + 1] == quote) {
                        i += 2;
                        continue;
                    }
                    inQuotes = false;
                }
                i++;
                continue;
            }
            if (b == '\n') {
                i++;
                starts.add(i);
                atFieldStart = true;
                continue;
            }
            if (b == '\r') {
                if (i + 1 < end && buf[i + 1] == '\n') {
                    i += 2;
                } else {
                    i++;
                }
                starts.add(i);
                atFieldStart = true;
                continue;
            }
            if (b == delim) {
                atFieldStart = true;
            } else if (quoteAware && b == quote && atFieldStart) {
                inQuotes = true;
            } else if (b != ' ' && b != '\t' && b != '\f') {
                atFieldStart = false;
            }
            i++;
        }
        return starts;
    }

    private static CsvFormatOptions quotedComma() {
        return new CsvFormatOptions(
            ',',
            '"',
            '\\',
            "//",
            null,
            StandardCharsets.UTF_8,
            null,
            CsvFormatOptions.DEFAULT_MAX_FIELD_SIZE,
            CsvFormatOptions.MultiValueSyntax.NONE,
            true,
            CsvFormatOptions.DEFAULT_COLUMN_PREFIX,
            true,
            false,
            false
        );
    }

    private static final class BytesStorageObject extends AbstractTestStorageObject {
        private final byte[] bytes;

        BytesStorageObject(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(bytes);
        }

        @Override
        public InputStream newStream(long position, long length) {
            int from = Math.toIntExact(position);
            int len = length < 0 ? bytes.length - from : Math.toIntExact(Math.min(length, bytes.length - position));
            return new ByteArrayInputStream(bytes, from, len);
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
            return StoragePath.of("memory://grow-path.csv");
        }
    }
}
