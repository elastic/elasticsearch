/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.StringReader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.IntSupplier;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Pins the per-record byte accounting that {@link CsvLogicalRecordReader} exposes via
 * {@link CsvLogicalRecordReader#lastRecordBytes()} / {@link CsvLogicalRecordReader#bytesRead()}.
 * The byte arithmetic feeds the {@code _rowPosition} channel on multi-split CSV reads, so a
 * regression in encoded-byte counting here surfaces as drifting {@code _id} values upstream.
 */
public class CsvLogicalRecordReaderTests extends ESTestCase {

    private static final int MAX_BYTES = 1 << 16;

    public void testAsciiUtf8RecordsCountOneBytePerChar() throws IOException {
        // 3 rows; each terminated by '\n'. Every character is ASCII so encoded length equals char length.
        String input = "a,b,c\n1,2,3\nfoo,bar,baz\n";
        CsvLogicalRecordReader reader = newReader(input, StandardCharsets.UTF_8);

        String r1 = reader.readRecord(false);
        assertEquals("a,b,c", r1);
        assertEquals(6, reader.lastRecordBytes()); // 5 chars + '\n'
        assertEquals(6L, reader.bytesRead());

        String r2 = reader.readRecord(false);
        assertEquals("1,2,3", r2);
        assertEquals(6, reader.lastRecordBytes());
        assertEquals(12L, reader.bytesRead());

        String r3 = reader.readRecord(false);
        assertEquals("foo,bar,baz", r3);
        assertEquals(12, reader.lastRecordBytes()); // 11 chars + '\n'
        assertEquals(24L, reader.bytesRead());

        assertNull(reader.readRecord(false));
        // lastRecordBytes / bytesRead unchanged after the null EOF return.
        assertEquals(12, reader.lastRecordBytes());
        assertEquals(24L, reader.bytesRead());
    }

    public void testCrlfTerminatorCountsTwoBytes() throws IOException {
        String input = "ab\r\ncd\r\n";
        CsvLogicalRecordReader reader = newReader(input, StandardCharsets.UTF_8);

        assertEquals("ab", reader.readRecord(false));
        assertEquals(4, reader.lastRecordBytes()); // 'a','b','\r','\n'
        assertEquals(4L, reader.bytesRead());

        assertEquals("cd", reader.readRecord(false));
        assertEquals(4, reader.lastRecordBytes());
        assertEquals(8L, reader.bytesRead());
    }

    public void testLoneCarriageReturnCountsOneByte() throws IOException {
        // Classic Mac line ending: '\r' alone terminates without consuming a follow-up byte.
        String input = "ab\rcd\r";
        CsvLogicalRecordReader reader = newReader(input, StandardCharsets.UTF_8);

        assertEquals("ab", reader.readRecord(false));
        assertEquals(3, reader.lastRecordBytes()); // 'a','b','\r'
        assertEquals(3L, reader.bytesRead());

        assertEquals("cd", reader.readRecord(false));
        assertEquals(3, reader.lastRecordBytes());
        assertEquals(6L, reader.bytesRead());
    }

    public void testUnterminatedLastRecordCountsItsBytes() throws IOException {
        String input = "x,y,z";
        CsvLogicalRecordReader reader = newReader(input, StandardCharsets.UTF_8);

        assertEquals("x,y,z", reader.readRecord(false));
        // No line terminator at EOF — bytes count only the characters consumed.
        assertEquals(5, reader.lastRecordBytes());
        assertEquals(5L, reader.bytesRead());

        assertNull(reader.readRecord(false));
        assertEquals(5L, reader.bytesRead());
    }

    public void testMultiByteUtf8RecordsCountEncodedBytes() throws IOException {
        // 'é' is 2 bytes (U+00E9), '€' is 3 bytes (U+20AC) in UTF-8.
        // Row "é,€\n" is 2 + 1 + 3 + 1 = 7 bytes.
        String input = "é,€\nabc\n";
        CsvLogicalRecordReader reader = newReader(input, StandardCharsets.UTF_8);

        assertEquals("é,€", reader.readRecord(false));
        assertEquals(7, reader.lastRecordBytes());
        assertEquals(7L, reader.bytesRead());

        assertEquals("abc", reader.readRecord(false));
        assertEquals(4, reader.lastRecordBytes());
        assertEquals(11L, reader.bytesRead());
    }

    public void testNonUtf8SingleByteCharsetCountsOneBytePerChar() throws IOException {
        // ISO-8859-1: 'é' (U+00E9) is a single byte (0xE9). Total "é,a\n" = 4 bytes.
        Charset latin1 = StandardCharsets.ISO_8859_1;
        String input = "é,a\nbc\n";
        CsvLogicalRecordReader reader = newReader(input, latin1);

        assertEquals("é,a", reader.readRecord(false));
        assertEquals(4, reader.lastRecordBytes());
        assertEquals(4L, reader.bytesRead());

        assertEquals("bc", reader.readRecord(false));
        assertEquals(3, reader.lastRecordBytes());
        assertEquals(7L, reader.bytesRead());
    }

    public void testQuotedFieldWithEmbeddedNewlineCountsEverything() throws IOException {
        // The quoted newline is data, not a terminator. Record "\"a\nb\",x\n" is 8 bytes.
        String input = "\"a\nb\",x\nnext\n";
        CsvLogicalRecordReader reader = newReader(input, StandardCharsets.UTF_8);

        String r1 = reader.readRecord(false);
        assertEquals("\"a\nb\",x", r1);
        assertEquals(8, reader.lastRecordBytes()); // " a \n b " , x \n
        assertEquals(8L, reader.bytesRead());

        assertEquals("next", reader.readRecord(false));
        assertEquals(5, reader.lastRecordBytes());
        assertEquals(13L, reader.bytesRead());
    }

    public void testBytesReadMatchesRawInputForUtf8Ascii() throws IOException {
        String input = "h1,h2,h3\n1,2,3\n4,5,6\n";
        CsvLogicalRecordReader reader = newReader(input, StandardCharsets.UTF_8);

        while (reader.readRecord(false) != null) {
            // drain
        }
        long expected = input.getBytes(StandardCharsets.UTF_8).length;
        assertEquals(expected, reader.bytesRead());
    }

    private static CsvLogicalRecordReader newReader(String input, Charset charset) {
        // Anchor character decoding on the requested charset so the encoded-length arithmetic
        // matches what an InputStreamReader-fed reader would see in production.
        BufferedReader br = new BufferedReader(new InputStreamReader(new ByteArrayInputStream(input.getBytes(charset)), charset));
        return new CsvLogicalRecordReader(br, '"', ',', MAX_BYTES, charset);
    }

    public void testStringReaderPathAlsoTracksUtf8Bytes() throws IOException {
        // StringReader operates directly on Java chars (not encoded bytes), but the byte-counting
        // logic inside CsvLogicalRecordReader is derived from the char + charset, so encoded-length
        // accounting is identical to the InputStreamReader path above.
        String input = "ab\n€\n";
        CsvLogicalRecordReader reader = new CsvLogicalRecordReader(
            new BufferedReader(new StringReader(input)),
            '"',
            ',',
            MAX_BYTES,
            StandardCharsets.UTF_8
        );

        assertEquals("ab", reader.readRecord(false));
        assertEquals(3, reader.lastRecordBytes());
        assertEquals(3L, reader.bytesRead());

        assertEquals("€", reader.readRecord(false));
        assertEquals(4, reader.lastRecordBytes()); // 3-byte '€' + 1-byte '\n'
        assertEquals(7L, reader.bytesRead());
    }

    /**
     * When {@code CsvRecordTooLargeException} is thrown for an oversized record, the reader must
     * drain the rest of that physical line before throwing: {@code bytesRead} counts the WHOLE
     * oversized line and the reader is left at the next record's first byte. Otherwise the lenient
     * error policy resumes mid-line — yielding a phantom record from the line's tail and a
     * file-global offset short by the undrained bytes, which produces silently wrong (and possibly
     * colliding) {@code _id} values for every subsequent record. This pins the drain-then-throw.
     */
    public void testRecordTooLargeDrainsLineSoNextRecordOffsetIsAnchored() throws IOException {
        String input = "ab\nabcdefgh\nfin\n";
        CsvLogicalRecordReader reader = new CsvLogicalRecordReader(
            new BufferedReader(new StringReader(input)),
            '"',
            ',',
            5,
            StandardCharsets.UTF_8
        );

        assertEquals("ab", reader.readRecord(false));
        assertEquals(3, reader.lastRecordBytes());
        assertEquals(3L, reader.bytesRead());

        // Second record overflows at the 6th byte ("abcde" = 5 bytes is exactly the cap; 'f' pushes
        // next to 6 > maxRecordBytes). The throw drains the rest of "abcdefgh\n" (9 bytes total), so
        // bytesRead = 3 + 9 = 12 and the reader sits at "fin\n".
        IOException ex = expectThrows(IOException.class, () -> reader.readRecord(false));
        assertEquals("record exceeds [5b], possibly an unclosed quote or bracket", ex.getMessage());
        assertEquals("bytesRead must count the whole drained oversized line", 12L, reader.bytesRead());

        // lastRecordBytes intentionally unchanged from the prior successful read — caller's catch
        // treats the failed record as "no record produced".
        assertEquals(3, reader.lastRecordBytes());

        // The next record is the real "fin", NOT a phantom "gh" from the un-drained tail, and its
        // file-global start offset resolves to 12 (immediately after the oversized line).
        assertEquals("fin", reader.readRecord(false));
        assertEquals(4, reader.lastRecordBytes()); // "fin" + '\n'
        assertEquals(16L, reader.bytesRead());
        assertEquals("next record start offset", 12L, reader.bytesRead() - reader.lastRecordBytes());
    }

    /**
     * CRLF variant of {@link #testRecordTooLargeDrainsLineSoNextRecordOffsetIsAnchored}: the drain
     * must treat {@code \r\n} as a single terminator and leave the reader at the next record.
     */
    public void testRecordTooLargeDrainsCrlfTerminatedLine() throws IOException {
        String input = "ab\r\nabcdefgh\r\nfin\r\n";
        CsvLogicalRecordReader reader = new CsvLogicalRecordReader(
            new BufferedReader(new StringReader(input)),
            '"',
            ',',
            5,
            StandardCharsets.UTF_8
        );

        assertEquals("ab", reader.readRecord(false));
        assertEquals(4L, reader.bytesRead()); // "ab\r\n"

        // "abcdefgh\r\n" = 10 bytes; drained whole. bytesRead = 4 + 10 = 14, reader at "fin\r\n".
        expectThrows(IOException.class, () -> reader.readRecord(false));
        assertEquals(14L, reader.bytesRead());

        assertEquals("fin", reader.readRecord(false));
        assertEquals(5, reader.lastRecordBytes()); // "fin\r\n"
        assertEquals("next record start offset", 14L, reader.bytesRead() - reader.lastRecordBytes());
    }

    private static CsvLogicalRecordReader newCappedReader(String input, int cap) {
        return new CsvLogicalRecordReader(new BufferedReader(new StringReader(input)), '"', ',', cap, StandardCharsets.UTF_8);
    }

    public void testRecordTooLargeDrainsPastANewlineInsideAQuotedField() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(30) + "\nzz\",2\n" + "fin,3\n";
        CsvLogicalRecordReader reader = newCappedReader(input, 20).enableBulkBuffering();

        assertTrue(reader.nextRecord());
        expectThrows(CsvRecordTooLargeException.class, reader::nextRecord);
        assertEquals(43L, reader.bytesRead());
        assertTrue(reader.nextRecord());
        assertEquals("fin,3", new String(reader.recordBuffer(), 0, reader.recordLength()));
    }

    public void testRecordTooLargeDrainsPastAQuoteOpenedAfterTheTippingByte() throws IOException {
        String input = "ok,1\n" + "x".repeat(30) + ",\"a\nb\",2\n" + "fin,3\n";
        CsvLogicalRecordReader reader = newCappedReader(input, 20).enableBulkBuffering();

        assertTrue(reader.nextRecord());
        expectThrows(CsvRecordTooLargeException.class, reader::nextRecord);
        assertEquals(44L, reader.bytesRead());
        assertTrue(reader.nextRecord());
        assertEquals("fin,3", new String(reader.recordBuffer(), 0, reader.recordLength()));
    }

    public void testRecordTooLargeDrainsPastANewlineInsideABracketCell() throws IOException {
        String input = "ok,1\n" + "[" + "x".repeat(30) + "\nzz],2\n" + "fin,3\n";
        CsvLogicalRecordReader reader = newCappedReader(input, 20);

        assertEquals("ok,1", reader.readRecord(true));
        expectThrows(CsvRecordTooLargeException.class, () -> reader.readRecord(true));
        assertEquals(43L, reader.bytesRead());
        assertEquals("fin,3", reader.readRecord(true));
    }

    public void testRecordTooLargeAtEofInsideAQuotedFieldTerminates() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(30) + "\nzz";
        CsvLogicalRecordReader reader = newCappedReader(input, 20).enableBulkBuffering();

        assertTrue(reader.nextRecord());
        expectThrows(CsvRecordTooLargeException.class, reader::nextRecord);
        assertEquals((long) input.length(), reader.bytesRead());
        assertFalse(reader.nextRecord());
    }

    private static CsvLogicalRecordReader newEscapingReader(String input) {
        return new CsvLogicalRecordReader(
            new BufferedReader(new StringReader(input)),
            '"',
            ',',
            '\\',
            20,
            StandardCharsets.UTF_8,
            true,
            true
        ).enableBulkBuffering();
    }

    private static void assertDrainsToFin(CsvLogicalRecordReader reader, long expectedBytesRead) throws IOException {
        assertTrue(reader.nextRecord());
        expectThrows(CsvRecordTooLargeException.class, reader::nextRecord);
        assertEquals(expectedBytesRead, reader.bytesRead());
        assertTrue(reader.nextRecord());
        assertEquals("fin,3", new String(reader.recordBuffer(), 0, reader.recordLength()));
    }

    public void testRecordTooLargeDrainsPastAnEscapedNewline() throws IOException {
        String input = "ok,1\n" + "x".repeat(30) + "\\\nzz,2\n" + "fin,3\n";
        assertDrainsToFin(newEscapingReader(input), 42L);
    }

    public void testRecordTooLargeDrainsPastADoubledQuoteInsideAQuotedField() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(30) + "\"\"\nzz\",2\n" + "fin,3\n";
        assertDrainsToFin(newCappedReader(input, 20).enableBulkBuffering(), 45L);
    }

    public void testRecordTooLargeDrainsPastACrlfInsideAQuotedFieldToTheCrlfTerminator() throws IOException {
        String input = "ok,1\r\n" + "\"" + "x".repeat(30) + "\r\nzz\",2\r\n" + "fin,3\r\n";
        assertDrainsToFin(newCappedReader(input, 20).enableBulkBuffering(), 46L);
    }

    public void testRecordTooLargeDrainsPastNestedBrackets() throws IOException {
        String input = "ok,1\n" + "[" + "x".repeat(30) + "[a\n]\nzz],2\n" + "fin,3\n";
        CsvLogicalRecordReader reader = newCappedReader(input, 20);

        assertEquals("ok,1", reader.readRecord(true));
        expectThrows(CsvRecordTooLargeException.class, () -> reader.readRecord(true));
        assertEquals(47L, reader.bytesRead());
        assertEquals("fin,3", reader.readRecord(true));
    }

    public void testRecordTooLargeTrippedByAnEscapedNewlineInsideAQuotedField() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(18) + "\\\nzz\",2\n" + "fin,3\n";
        assertDrainsToFin(newEscapingReader(input), 32L);
    }

    private static CsvLogicalRecordReader newBracketEscapingReader(String input) {
        return new CsvLogicalRecordReader(
            new BufferedReader(new StringReader(input)),
            '"',
            ',',
            '\\',
            20,
            StandardCharsets.UTF_8,
            true,
            true
        );
    }

    private static void assertBracketAwareDrainsToFin(CsvLogicalRecordReader reader, String input) throws IOException {
        assertEquals("ok,1", reader.readRecord(true));
        expectThrows(CsvRecordTooLargeException.class, () -> reader.readRecord(true));
        assertEquals((long) input.indexOf("fin,3"), reader.bytesRead());
        assertEquals("fin,3", reader.readRecord(true));
    }

    public void testRecordTooLargeInQuotedFieldDrainsPastALaterMultiLineBracket() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(30) + "\nzz\",[a\nb],2\n" + "fin,3\n";
        assertBracketAwareDrainsToFin(newCappedReader(input, 20), input);
    }

    public void testRecordTooLargeInBracketDrainsPastALaterMultiLineQuotedField() throws IOException {
        String input = "ok,1\n" + "[" + "x".repeat(30) + "],\"a\nb\",2\n" + "fin,3\n";
        assertBracketAwareDrainsToFin(newCappedReader(input, 20), input);
    }

    public void testRecordTooLargeInQuotedFieldDrainsPastABracketWithSeveralLineBreaks() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(30) + "\nzz\",[a\nb\nc]\n" + "fin,3\n";
        assertBracketAwareDrainsToFin(newCappedReader(input, 20), input);
    }

    public void testRecordTooLargeInBracketIgnoresAQuoteInsideTheBracket() throws IOException {
        String input = "ok,1\n" + "[" + "x".repeat(30) + "\"\n],2\n" + "fin,3\n";
        assertBracketAwareDrainsToFin(newCappedReader(input, 20), input);
    }

    public void testRecordTooLargeInQuotedFieldIgnoresABracketInsideTheQuotes() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(30) + "[\n\",2\n" + "fin,3\n";
        assertBracketAwareDrainsToFin(newCappedReader(input, 20), input);
    }

    public void testRecordTooLargeInQuotedFieldDrainsPastAnEscapedQuoteThenABracket() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(30) + "\\\"\nzz\",[a\nb]\n" + "fin,3\n";
        assertBracketAwareDrainsToFin(newBracketEscapingReader(input), input);
    }

    public void testTwoConsecutiveOversizedMultiLineRecordsAreEachDrained() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(30) + "\nzz\",1\n" + "[" + "x".repeat(30) + "\nzz],2\n" + "fin,3\n";
        CsvLogicalRecordReader reader = newCappedReader(input, 20);

        assertEquals("ok,1", reader.readRecord(true));
        expectThrows(CsvRecordTooLargeException.class, () -> reader.readRecord(true));
        assertEquals((long) input.indexOf("[x"), reader.bytesRead());
        expectThrows(CsvRecordTooLargeException.class, () -> reader.readRecord(true));
        assertEquals((long) input.indexOf("fin,3"), reader.bytesRead());
        assertEquals("fin,3", reader.readRecord(true));
    }

    public void testMultiLineRecordUnderTheCapIsReadWholeAfterAnOversizedOne() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(30) + "\nzz\",1\n" + "\"ok\nline\",2\n" + "fin,3\n";
        CsvLogicalRecordReader reader = newCappedReader(input, 20);

        assertEquals("ok,1", reader.readRecord(true));
        expectThrows(CsvRecordTooLargeException.class, () -> reader.readRecord(true));
        assertEquals((long) input.indexOf("\"ok\nline"), reader.bytesRead());
        assertEquals("\"ok\nline\",2", reader.readRecord(true));
        assertEquals("fin,3", reader.readRecord(true));
    }

    public void testRecordTooLargeInQuotedFieldWithAnOpenBracketAtEofTerminates() throws IOException {
        String input = "ok,1\n" + "\"" + "x".repeat(30) + "\nzz\",[a\nb";
        CsvLogicalRecordReader reader = newCappedReader(input, 20);

        assertEquals("ok,1", reader.readRecord(true));
        expectThrows(CsvRecordTooLargeException.class, () -> reader.readRecord(true));
        assertEquals((long) input.length(), reader.bytesRead());
        assertNull(reader.readRecord(true));
    }

    public void testRecordTooLargeInQuotedFieldDrainsPastALaterBracketWithCrlf() throws IOException {
        String input = "ok,1\r\n" + "\"" + "x".repeat(30) + "\r\nzz\",[a\r\nb]\r\n" + "fin,3\r\n";
        assertBracketAwareDrainsToFin(newCappedReader(input, 20), input);
    }

    public void testLineSpanAfterDoubledQuoteFollowerAtCap() throws IOException {
        String input = "ok,1\n\"" + "x".repeat(18) + "\"\"\nzz\",2\nfin,3\n";
        for (boolean bulk : new boolean[] { false, true }) {
            CsvLogicalRecordReader reader = newFailOnLineSpanCappedReader(input, 20, false, bulk);
            assertEquals("ok,1", nextRecordText(reader, bulk));
            ExternalClientException ex = expectThrows(ExternalClientException.class, () -> nextRecordText(reader, bulk));
            assertThat(ex.getCause(), instanceOf(CsvLogicalRecordReader.LineSpanningRecordException.class));
        }
    }

    public void testEscapedBackslashBeforeClosingQuoteAtCapDoesNotReportLineSpan() throws IOException {
        String input = "ok,1\n\"" + "x".repeat(18) + "\\\\\",2\nfin,3\n";
        for (boolean bulk : new boolean[] { false, true }) {
            CsvLogicalRecordReader reader = newFailOnLineSpanCappedReader(input, 20, true, bulk);
            assertEquals("ok,1", nextRecordText(reader, bulk));
            assertThrows(CsvRecordTooLargeException.class, () -> nextRecordText(reader, bulk));
            assertEquals("fin,3", nextRecordText(reader, bulk));
        }
    }

    public void testEscapedBackslashBeforeNewlineAtCapEndsPhysicalLine() throws IOException {
        String input = "ok,1\n" + "x".repeat(19) + "\\\\\nfin,3\n";
        for (boolean bulk : new boolean[] { false, true }) {
            CsvLogicalRecordReader reader = newFailOnLineSpanCappedReader(input, 20, true, bulk);
            assertEquals("ok,1", nextRecordText(reader, bulk));
            assertThrows(CsvRecordTooLargeException.class, () -> nextRecordText(reader, bulk));
            assertEquals(5L + 22L, reader.bytesRead());
            assertEquals("fin,3", nextRecordText(reader, bulk));
        }
    }

    /**
     * Differential test comparing {@link CsvLogicalRecordReader#readRecord(boolean)} against
     * bulk {@link CsvLogicalRecordReader#nextRecord()} under ordinary buffering and forced tiny
     * 1–3-char read chunks so every refill seam in {@code nextRecord()} is crossed.
     */
    public void testNextRecordMatchesReadRecordAcrossTinyForcedAndOrdinaryBuffers() throws IOException {
        Random rnd = random();
        Charset[] charsets = { StandardCharsets.UTF_8, StandardCharsets.ISO_8859_1 };
        for (int iter = 0; iter < 40; iter++) {
            boolean quoteAware = rnd.nextBoolean();
            boolean escapeAware = rnd.nextBoolean();
            boolean failOnLineSpan = rnd.nextBoolean();
            Charset charset = charsets[rnd.nextInt(charsets.length)];
            boolean allowMultiline = failOnLineSpan == false;
            String input = generateRandomCsv(rnd, quoteAware, escapeAware, allowMultiline, charset);

            List<RecordSnapshot> expected = readAllViaReadRecord(input, quoteAware, escapeAware, failOnLineSpan, charset);

            // Ordinary 8192-char bulk buffer.
            List<RecordSnapshot> ordinary = readAllViaNextRecord(
                new BufferedReader(new StringReader(input)),
                quoteAware,
                escapeAware,
                failOnLineSpan,
                charset
            );
            assertEquals("ordinary bulk mismatch iter=" + iter, expected, ordinary);

            // Fixed tiny forced buffers (1, 2, 3 chars) and randomized 1..3-char chunks.
            for (int chunkSize : new int[] { 1, 2, 3 }) {
                List<RecordSnapshot> tiny = readAllViaNextRecord(
                    new ChunkedMarkReader(input, () -> chunkSize),
                    quoteAware,
                    escapeAware,
                    failOnLineSpan,
                    charset
                );
                assertEquals("chunkSize=" + chunkSize + " mismatch iter=" + iter, expected, tiny);
            }
            long chunkSeed = rnd.nextLong();
            Random chunkRnd = new Random(chunkSeed);
            List<RecordSnapshot> jitter = readAllViaNextRecord(
                new ChunkedMarkReader(input, () -> 1 + chunkRnd.nextInt(3)),
                quoteAware,
                escapeAware,
                failOnLineSpan,
                charset
            );
            assertEquals("jitter chunk mismatch iter=" + iter, expected, jitter);
        }
    }

    /**
     * Deterministic seam test placing each lookahead pair across the 8192-char bulk refill boundary
     * and, in a fresh reader whose {@code recBuf} still has length 256, across the 256-char output-buffer
     * growth boundary.
     */
    public void testNextRecordMatchesReadRecordAcross8192SeamAnd256Growth() throws IOException {
        String[] seamPairs = { "\"\"", "\",", "\\\"", "\\a", "\r\n", "\rx", ",\"" };
        for (String pair : seamPairs) {
            for (boolean escapeAware : new boolean[] { true, false }) {
                for (boolean allowMultiline : new boolean[] { true, false }) {
                    boolean failOnLineSpan = allowMultiline == false;

                    // 1. Place pair[0] at offset 8191 and pair[1] at offset 8192 (input refill seam).
                    StringBuilder seamSb = new StringBuilder();
                    boolean startsQuoted = pair.equals("\"\"") || pair.equals("\",") || pair.equals("\\\"");
                    String prefix = startsQuoted ? "\"" : "p";
                    int padLen = 8191 - prefix.length();
                    seamSb.append(prefix).append("a".repeat(padLen)).append(pair);
                    if (startsQuoted) {
                        if (pair.equals("\",")) {
                            seamSb.append("tail\n");
                        } else {
                            seamSb.append("tail\",ok\n");
                        }
                    } else if (pair.equals(",\"")) {
                        seamSb.append("tail\",ok\n");
                    } else {
                        seamSb.append("tail,ok\n");
                    }
                    if (allowMultiline && escapeAware) {
                        seamSb.append("\"ml\nline\",\\\\\nnext\n");
                    }
                    seamSb.append("last_unterminated");
                    String seamInput = seamSb.toString();

                    List<RecordSnapshot> expectedSeam = readAllViaReadRecord(
                        seamInput,
                        true,
                        escapeAware,
                        failOnLineSpan,
                        StandardCharsets.UTF_8
                    );
                    List<RecordSnapshot> ordinarySeam = readAllViaNextRecord(
                        new BufferedReader(new StringReader(seamInput)),
                        true,
                        escapeAware,
                        failOnLineSpan,
                        StandardCharsets.UTF_8
                    );
                    assertEquals("8192 ordinary mismatch pair=" + pair, expectedSeam, ordinarySeam);

                    List<RecordSnapshot> oneCharSeam = readAllViaNextRecord(
                        new ChunkedMarkReader(seamInput, () -> 1),
                        true,
                        escapeAware,
                        failOnLineSpan,
                        StandardCharsets.UTF_8
                    );
                    assertEquals("8192 1-char mismatch pair=" + pair, expectedSeam, oneCharSeam);

                    // 2. Fresh reader (recBuf starts at 256): place pair[0] at recBuf[255] and pair[1] at recBuf[256] so growth triggers.
                    StringBuilder growthSb = new StringBuilder();
                    growthSb.append(prefix).append("b".repeat(255 - prefix.length())).append(pair);
                    if (startsQuoted) {
                        if (pair.equals("\",")) {
                            growthSb.append("end\n");
                        } else {
                            growthSb.append("end\",ok\n");
                        }
                    } else if (pair.equals(",\"")) {
                        growthSb.append("end\",ok\n");
                    } else {
                        growthSb.append("end,ok\n");
                    }
                    growthSb.append("last_unterminated");
                    String growthInput = growthSb.toString();

                    List<RecordSnapshot> expectedGrowth = readAllViaReadRecord(
                        growthInput,
                        true,
                        escapeAware,
                        failOnLineSpan,
                        StandardCharsets.UTF_8
                    );
                    for (boolean forcedRefill : new boolean[] { false, true }) {
                        Reader src = forcedRefill
                            ? new ChunkedMarkReader(growthInput, () -> 1)
                            : new BufferedReader(new StringReader(growthInput));
                        CsvLogicalRecordReader growthReader = new CsvLogicalRecordReader(
                            src,
                            '"',
                            ',',
                            '\\',
                            MAX_BYTES,
                            StandardCharsets.UTF_8,
                            true,
                            escapeAware
                        ).enableBulkBuffering();
                        if (failOnLineSpan) {
                            growthReader.failOnLineSpan();
                        }
                        assertEquals(256, growthReader.recordBuffer().length);
                        List<RecordSnapshot> actualGrowth = new ArrayList<>();
                        while (growthReader.nextRecord()) {
                            if (actualGrowth.isEmpty() && pair.startsWith("\r") == false) {
                                assertEquals(
                                    "recBuf must grow from 256 to 512 on record 1 for pair=" + pair,
                                    512,
                                    growthReader.recordBuffer().length
                                );
                            }
                            actualGrowth.add(
                                new RecordSnapshot(
                                    new String(growthReader.recordBuffer(), 0, growthReader.recordLength()),
                                    growthReader.lastRecordBytes(),
                                    growthReader.bytesRead()
                                )
                            );
                        }
                        assertFalse(growthReader.nextRecord());
                        actualGrowth.add(new RecordSnapshot("<EOF>", growthReader.lastRecordBytes(), growthReader.bytesRead()));
                        assertEquals("256 growth mismatch forcedRefill=" + forcedRefill + " pair=" + pair, expectedGrowth, actualGrowth);
                    }
                }
            }
        }
    }

    public void testCapTrippedByDoubledQuoteFollowerInBufferAndAtRefillSeam() throws IOException {
        // Record 2: "\"" (1) + 18*'x' (18) + '"' (1) = 20 == cap; second '"' pushes to 21 > cap.
        String input = "ok,1\n\"" + "x".repeat(18) + "\"\"zz\",2\nfin,3\n";
        long expectedDrainedBytes = 5L + (1 + 18 + 2 + 3 + 2 + 1); // "ok,1\n" + "\"xxx...\"\"zz\",2\n"

        for (boolean failOnLineSpan : new boolean[] { false, true }) {
            for (boolean forcedRefill : new boolean[] { false, true }) {
                CsvLogicalRecordReader reader = newBulkCappedReader(input, 20, false, failOnLineSpan, forcedRefill);
                assertTrue(reader.nextRecord());
                assertEquals("ok,1", new String(reader.recordBuffer(), 0, reader.recordLength()));
                assertEquals(5, reader.lastRecordBytes());

                assertThrows(CsvRecordTooLargeException.class, reader::nextRecord);
                assertEquals(expectedDrainedBytes, reader.bytesRead());
                assertEquals(5, reader.lastRecordBytes());

                assertTrue(reader.nextRecord());
                assertEquals("fin,3", new String(reader.recordBuffer(), 0, reader.recordLength()));
            }
        }

        // Strict precedence: when a quoted field spans a line after a doubled-quote cap trip, failOnLineSpan wins during drain.
        String lineSpanAfterDoubleQuote = "ok,1\n\"" + "x".repeat(18) + "\"\"\nzz\",2\nfin,3\n";
        for (boolean forcedRefill : new boolean[] { false, true }) {
            CsvLogicalRecordReader strictReader = newBulkCappedReader(lineSpanAfterDoubleQuote, 20, false, true, forcedRefill);
            assertTrue(strictReader.nextRecord());
            ExternalClientException ex = expectThrows(ExternalClientException.class, strictReader::nextRecord);
            assertThat(ex.getCause(), instanceOf(CsvLogicalRecordReader.LineSpanningRecordException.class));
        }
    }

    public void testCapTrippedByEscapedFollowerInsideQuotesInBufferAndAtRefillSeam() throws IOException {
        // Record 2: "\"" (1) + 18*'x' (18) + '\\' (1) = 20 == cap; 'a' pushes to 21 > cap.
        String input = "ok,1\n\"" + "x".repeat(18) + "\\azz\",2\nfin,3\n";
        long expectedDrainedBytes = 5L + (1 + 18 + 2 + 3 + 2 + 1);

        for (boolean failOnLineSpan : new boolean[] { false, true }) {
            for (boolean forcedRefill : new boolean[] { false, true }) {
                CsvLogicalRecordReader reader = newBulkCappedReader(input, 20, true, failOnLineSpan, forcedRefill);
                assertTrue(reader.nextRecord());
                assertThrows(CsvRecordTooLargeException.class, reader::nextRecord);
                assertEquals(expectedDrainedBytes, reader.bytesRead());
                assertEquals(5, reader.lastRecordBytes());

                assertTrue(reader.nextRecord());
                assertEquals("fin,3", new String(reader.recordBuffer(), 0, reader.recordLength()));
            }
        }

        // Strict precedence: forbidden escaped newline at exact byte 21 throws LineSpanningRecordException, not cap.
        String newlineFollower = "ok,1\n\"" + "x".repeat(18) + "\\\nzz\",2\nfin,3\n";
        for (boolean forcedRefill : new boolean[] { false, true }) {
            CsvLogicalRecordReader strictReader = newBulkCappedReader(newlineFollower, 20, true, true, forcedRefill);
            assertTrue(strictReader.nextRecord());
            ExternalClientException ex = expectThrows(ExternalClientException.class, strictReader::nextRecord);
            assertThat(ex.getCause(), instanceOf(CsvLogicalRecordReader.LineSpanningRecordException.class));
        }

        // Consumed follower: an escaped backslash at exact byte 21 followed by a closing quote and newline is only too large.
        String escapedBackslashThenClose = "ok,1\n\"" + "x".repeat(18) + "\\\\\",2\nfin,3\n";
        for (boolean forcedRefill : new boolean[] { false, true }) {
            CsvLogicalRecordReader strictReader = newBulkCappedReader(escapedBackslashThenClose, 20, true, true, forcedRefill);
            assertTrue(strictReader.nextRecord());
            assertThrows(CsvRecordTooLargeException.class, strictReader::nextRecord);
            assertTrue(strictReader.nextRecord());
            assertEquals("fin,3", new String(strictReader.recordBuffer(), 0, strictReader.recordLength()));
        }
    }

    public void testCapTrippedByEscapedFollowerOutsideQuotesInBufferAndAtRefillSeam() throws IOException {
        // Record 2: 19*'x' (19) + '\\' (1) = 20 == cap; 'a' pushes to 21 > cap.
        String input = "ok,1\n" + "x".repeat(19) + "\\azz,2\nfin,3\n";
        long expectedDrainedBytes = 5L + (19 + 2 + 2 + 2 + 1);

        for (boolean failOnLineSpan : new boolean[] { false, true }) {
            for (boolean forcedRefill : new boolean[] { false, true }) {
                CsvLogicalRecordReader reader = newBulkCappedReader(input, 20, true, failOnLineSpan, forcedRefill);
                assertTrue(reader.nextRecord());
                assertThrows(CsvRecordTooLargeException.class, reader::nextRecord);
                assertEquals(expectedDrainedBytes, reader.bytesRead());
                assertEquals(5, reader.lastRecordBytes());

                assertTrue(reader.nextRecord());
                assertEquals("fin,3", new String(reader.recordBuffer(), 0, reader.recordLength()));
            }
        }

        // Strict precedence: forbidden escaped newline outside quotes at exact byte 21 throws LineSpanningRecordException.
        String newlineFollower = "ok,1\n" + "x".repeat(19) + "\\\nzz,2\nfin,3\n";
        for (boolean forcedRefill : new boolean[] { false, true }) {
            CsvLogicalRecordReader strictReader = newBulkCappedReader(newlineFollower, 20, true, true, forcedRefill);
            assertTrue(strictReader.nextRecord());
            ExternalClientException ex = expectThrows(ExternalClientException.class, strictReader::nextRecord);
            assertThat(ex.getCause(), instanceOf(CsvLogicalRecordReader.LineSpanningRecordException.class));
        }

        // Consumed follower: an escaped backslash at exact byte 21 followed by '\n' ends the physical line, not an escaped newline.
        String escapedBackslashBeforeNewline = "ok,1\n" + "x".repeat(19) + "\\\\\nfin,3\n";
        for (boolean forcedRefill : new boolean[] { false, true }) {
            CsvLogicalRecordReader strictReader = newBulkCappedReader(escapedBackslashBeforeNewline, 20, true, true, forcedRefill);
            assertTrue(strictReader.nextRecord());
            assertThrows(CsvRecordTooLargeException.class, strictReader::nextRecord);
            assertEquals(5L + 22L, strictReader.bytesRead());
            assertTrue(strictReader.nextRecord());
            assertEquals("fin,3", new String(strictReader.recordBuffer(), 0, strictReader.recordLength()));
        }
    }

    public void testCapTrippedByLfInCrlfInBufferAndAtRefillSeam() throws IOException {
        // Record 2: 19*'x' (19) + '\r' (1) = 20 == cap; '\n' pushes to 21 > cap.
        String input = "ok,1\r\n" + "x".repeat(19) + "\r\nfin,3\r\n";
        long expectedDrainedBytes = 6L + 21L;

        for (boolean failOnLineSpan : new boolean[] { false, true }) {
            for (boolean forcedRefill : new boolean[] { false, true }) {
                CsvLogicalRecordReader reader = newBulkCappedReader(input, 20, false, failOnLineSpan, forcedRefill);
                assertTrue(reader.nextRecord());
                assertEquals("ok,1", new String(reader.recordBuffer(), 0, reader.recordLength()));
                assertEquals(6, reader.lastRecordBytes());

                CsvRecordTooLargeException ex = expectThrows(CsvRecordTooLargeException.class, reader::nextRecord);
                assertThat(ex.getMessage(), containsString("[20b]"));
                assertEquals(expectedDrainedBytes, reader.bytesRead());
                assertEquals(6, reader.lastRecordBytes());

                assertTrue(reader.nextRecord());
                assertEquals("fin,3", new String(reader.recordBuffer(), 0, reader.recordLength()));
                assertEquals(7, reader.lastRecordBytes());
                assertEquals(34L, reader.bytesRead());
            }
        }
    }

    private static CsvLogicalRecordReader newBulkCappedReader(
        String input,
        int cap,
        boolean escapeAware,
        boolean failOnLineSpan,
        boolean forcedRefill
    ) {
        Reader source = forcedRefill ? new ChunkedMarkReader(input, () -> 1) : new BufferedReader(new StringReader(input));
        CsvLogicalRecordReader reader = new CsvLogicalRecordReader(source, '"', ',', '\\', cap, StandardCharsets.UTF_8, true, escapeAware)
            .enableBulkBuffering();
        return failOnLineSpan ? reader.failOnLineSpan() : reader;
    }

    private static CsvLogicalRecordReader newFailOnLineSpanCappedReader(String input, int cap, boolean escapeAware, boolean bulk) {
        CsvLogicalRecordReader reader = new CsvLogicalRecordReader(
            new BufferedReader(new StringReader(input)),
            '"',
            ',',
            '\\',
            cap,
            StandardCharsets.UTF_8,
            true,
            escapeAware
        ).failOnLineSpan();
        return bulk ? reader.enableBulkBuffering() : reader;
    }

    private static String nextRecordText(CsvLogicalRecordReader reader, boolean bulk) throws IOException {
        if (bulk == false) {
            return reader.readRecord(false);
        }
        if (reader.nextRecord() == false) {
            return null;
        }
        return new String(reader.recordBuffer(), 0, reader.recordLength());
    }

    private record RecordSnapshot(String record, int lastRecordBytes, long bytesRead) {}

    private static List<RecordSnapshot> readAllViaReadRecord(
        String input,
        boolean quoteAware,
        boolean escapeAware,
        boolean failOnLineSpan,
        Charset charset
    ) throws IOException {
        CsvLogicalRecordReader reader = new CsvLogicalRecordReader(
            new BufferedReader(new StringReader(input)),
            '"',
            ',',
            '\\',
            MAX_BYTES,
            charset,
            quoteAware,
            escapeAware
        );
        if (failOnLineSpan) {
            reader.failOnLineSpan();
        }
        List<RecordSnapshot> records = new ArrayList<>();
        String rec;
        while ((rec = reader.readRecord(false)) != null) {
            records.add(new RecordSnapshot(rec, reader.lastRecordBytes(), reader.bytesRead()));
        }
        records.add(new RecordSnapshot("<EOF>", reader.lastRecordBytes(), reader.bytesRead()));
        return records;
    }

    private static List<RecordSnapshot> readAllViaNextRecord(
        Reader source,
        boolean quoteAware,
        boolean escapeAware,
        boolean failOnLineSpan,
        Charset charset
    ) throws IOException {
        CsvLogicalRecordReader reader = new CsvLogicalRecordReader(source, '"', ',', '\\', MAX_BYTES, charset, quoteAware, escapeAware)
            .enableBulkBuffering();
        if (failOnLineSpan) {
            reader.failOnLineSpan();
        }
        List<RecordSnapshot> records = new ArrayList<>();
        while (reader.nextRecord()) {
            records.add(
                new RecordSnapshot(
                    new String(reader.recordBuffer(), 0, reader.recordLength()),
                    reader.lastRecordBytes(),
                    reader.bytesRead()
                )
            );
        }
        assertFalse(reader.nextRecord());
        records.add(new RecordSnapshot("<EOF>", reader.lastRecordBytes(), reader.bytesRead()));
        return records;
    }

    private static String generateRandomCsv(Random rnd, boolean quoteAware, boolean escapeAware, boolean allowMultiline, Charset charset) {
        StringBuilder sb = new StringBuilder();
        int rows = 10 + rnd.nextInt(25);
        for (int r = 0; r < rows; r++) {
            int cols = 1 + rnd.nextInt(4);
            for (int c = 0; c < cols; c++) {
                if (c > 0) {
                    sb.append(',');
                }
                if (rnd.nextInt(8) == 0) {
                    continue; // empty field
                }
                boolean quoted = quoteAware && rnd.nextInt(3) == 0;
                if (quoted) {
                    if (rnd.nextBoolean()) {
                        sb.append(' ');
                    }
                    sb.append('"');
                }
                int tokens = 1 + rnd.nextInt(8);
                if (rnd.nextInt(15) == 0) {
                    tokens = 40 + rnd.nextInt(30); // push past 256-char recBuf
                }
                boolean hasNonWs = quoted;
                for (int t = 0; t < tokens; t++) {
                    int choice = rnd.nextInt(12);
                    switch (choice) {
                        case 0 -> {
                            sb.append("abc");
                            hasNonWs = true;
                        }
                        case 1 -> sb.append("  ");
                        case 2 -> {
                            if (quoted) {
                                sb.append("\"\"");
                            } else if (hasNonWs) {
                                sb.append('"');
                            } else {
                                sb.append('q');
                            }
                            hasNonWs = true;
                        }
                        case 3 -> {
                            if (escapeAware) {
                                sb.append('\\');
                                if (allowMultiline && rnd.nextInt(3) == 0) {
                                    sb.append(rnd.nextBoolean() ? '\n' : '\r');
                                } else {
                                    sb.append(rnd.nextBoolean() ? '"' : '\\');
                                }
                            } else {
                                sb.append('\\');
                            }
                            hasNonWs = true;
                        }
                        case 4 -> {
                            if (quoted && allowMultiline) {
                                sb.append(rnd.nextInt(3) == 0 ? "\r\n" : (rnd.nextBoolean() ? "\n" : "\r"));
                            } else {
                                sb.append('x');
                            }
                            hasNonWs = true;
                        }
                        case 5 -> {
                            sb.append('é');
                            hasNonWs = true;
                        }
                        case 6 -> {
                            if (StandardCharsets.UTF_8.equals(charset)) {
                                sb.append(rnd.nextBoolean() ? "€" : "\uD83D\uDE00");
                            } else {
                                sb.append('z');
                            }
                            hasNonWs = true;
                        }
                        default -> {
                            sb.append((char) ('a' + rnd.nextInt(10)));
                            hasNonWs = true;
                        }
                    }
                }
                if (quoted) {
                    sb.append('"');
                }
            }
            if (r < rows - 1 || rnd.nextBoolean()) {
                int eol = rnd.nextInt(3);
                sb.append(eol == 0 ? "\n" : (eol == 1 ? "\r\n" : "\r"));
            }
        }
        return sb.toString();
    }

    /**
     * Mark-capable {@link Reader} that yields at most {@code chunkLimit.getAsInt()} characters per
     * bulk {@code read(char[], int, int)} call so every buffer-refill seam in {@link CsvLogicalRecordReader}
     * can be exercised deterministically.
     */
    private static final class ChunkedMarkReader extends Reader {
        private final String data;
        private final IntSupplier chunkLimit;
        private int pos;
        private int markPos = -1;

        ChunkedMarkReader(String data, IntSupplier chunkLimit) {
            this.data = data;
            this.chunkLimit = chunkLimit;
        }

        @Override
        public boolean markSupported() {
            return true;
        }

        @Override
        public void mark(int readAheadLimit) {
            markPos = pos;
        }

        @Override
        public void reset() throws IOException {
            if (markPos < 0) {
                throw new IOException("not marked");
            }
            pos = markPos;
        }

        @Override
        public int read() {
            return pos < data.length() ? data.charAt(pos++) : -1;
        }

        @Override
        public int read(char[] cbuf, int off, int len) {
            if (len == 0) {
                return 0;
            }
            if (pos >= data.length()) {
                return -1;
            }
            int limit = Math.max(1, chunkLimit.getAsInt());
            int n = Math.min(len, Math.min(limit, data.length() - pos));
            data.getChars(pos, pos + n, cbuf, off);
            pos += n;
            return n;
        }

        @Override
        public void close() {}
    }
}
