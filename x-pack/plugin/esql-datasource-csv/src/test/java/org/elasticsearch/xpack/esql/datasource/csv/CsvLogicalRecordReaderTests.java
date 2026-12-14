/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.elasticsearch.test.ESTestCase;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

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

    /**
     * {@link CsvLogicalRecordReader#nextRecord}, which consumes a run of ordinary chars in one loop, returns the records,
     * byte counts and errors that {@link CsvLogicalRecordReader#readRecord} returns reading one char at a time. The input
     * mixes quoted and unquoted fields, doubled quotes, a quote in the middle of a field, escapes, every line terminator
     * and multi-byte text; the bulk reader is fed a few chars per read so runs stop at every kind of buffer end.
     */
    public void testNextRecordMatchesReadRecordOnRandomInput() throws IOException {
        for (int iter = 0; iter < 2000; iter++) {
            // A quote wider than one byte makes a doubled quote count for more than two.
            char quote = randomBoolean() ? '"' : '\u00AB';
            String input = randomRecords().replace('"', quote);
            boolean quoteAware = randomBoolean();
            boolean escapeAware = randomBoolean();
            boolean failOnLineSpan = randomBoolean();
            int cap = randomBoolean() ? between(5, 60) : MAX_BYTES;
            // Small reads end runs at every kind of buffer end; an unbounded one lets a run outgrow the record buffer.
            int charsPerRead = randomBoolean() ? between(1, 9) : Integer.MAX_VALUE;
            // Outside UTF-8 the run scan is off, and nextRecord must still agree.
            Charset charset = rarely() ? StandardCharsets.ISO_8859_1 : StandardCharsets.UTF_8;
            List<String> expected = drain(
                newReader(input, quote, charset, quoteAware, escapeAware, failOnLineSpan, cap, Integer.MAX_VALUE),
                false
            );
            List<String> actual = drain(
                newReader(input, quote, charset, quoteAware, escapeAware, failOnLineSpan, cap, charsPerRead).enableBulkBuffering(),
                true
            );
            assertEquals(
                "input=["
                    + input.replace("\r", "\\r").replace("\n", "\\n")
                    + "] quote="
                    + quote
                    + " charset="
                    + charset
                    + " quoteAware="
                    + quoteAware
                    + " escapeAware="
                    + escapeAware
                    + " failOnLineSpan="
                    + failOnLineSpan
                    + " cap="
                    + cap
                    + " charsPerRead="
                    + charsPerRead,
                expected,
                actual
            );
        }
    }

    public void testDoubledQuoteThatCrossesTheRecordCapIsTooLarge() throws IOException {
        CsvLogicalRecordReader reader = new CsvLogicalRecordReader(
            new StringReader("\"\"\""),
            '"',
            ',',
            '\\',
            2,
            StandardCharsets.UTF_8,
            true,
            false
        ).enableBulkBuffering();
        expectThrows(CsvRecordTooLargeException.class, reader::nextRecord);
        assertEquals(3L, reader.bytesRead());
    }

    private static CsvLogicalRecordReader newReader(
        String input,
        char quote,
        Charset charset,
        boolean quoteAware,
        boolean escapeAware,
        boolean failOnLineSpan,
        int cap,
        int charsPerRead
    ) {
        StringReader source = new StringReader(input) {
            @Override
            public int read(char[] cbuf, int off, int len) throws IOException {
                return super.read(cbuf, off, Math.min(len, charsPerRead));
            }
        };
        CsvLogicalRecordReader reader = new CsvLogicalRecordReader(source, quote, ',', '\\', cap, charset, quoteAware, escapeAware);
        return failOnLineSpan ? reader.failOnLineSpan() : reader;
    }

    /** Every record with its byte accounting, and every error; an oversized record is skipped, any other error ends the read. */
    private static List<String> drain(CsvLogicalRecordReader reader, boolean bulk) throws IOException {
        List<String> out = new ArrayList<>();
        for (int guard = 0; guard < 10_000; guard++) {
            String record;
            try {
                if (bulk) {
                    record = reader.nextRecord() ? new String(reader.recordBuffer(), 0, reader.recordLength()) : null;
                } else {
                    record = reader.readRecord(false);
                }
            } catch (CsvRecordTooLargeException e) {
                out.add("too large, bytesRead=" + reader.bytesRead());
                continue;
            } catch (RuntimeException e) {
                out.add("error " + e.getClass().getSimpleName() + ": " + e.getMessage());
                return out;
            }
            if (record == null) {
                out.add("end, bytesRead=" + reader.bytesRead());
                return out;
            }
            out.add(record + " bytesRead=" + reader.bytesRead() + " lastRecordBytes=" + reader.lastRecordBytes());
        }
        throw new AssertionError("reader made no progress");
    }

    static String randomRecords() {
        StringBuilder sb = new StringBuilder();
        int rows = between(0, 12);
        for (int r = 0; r < rows; r++) {
            int fields = between(1, 6);
            for (int f = 0; f < fields; f++) {
                if (f > 0) {
                    sb.append(',');
                }
                sb.append(switch (between(0, 12)) {
                    case 0 -> "";
                    case 1 -> Integer.toString(between(-1000, 1000));
                    case 2 -> randomAlphaOfLengthBetween(1, 12);
                    case 3 -> randomFrom("привет", "日本語", "a\uD83D\uDE00b", "é");
                    case 4 -> "\"" + randomFrom("a,b", "x\ny", "q\"\"q", "\r\nz", "", "привет", " sp ", "r\rs") + "\"";
                    case 5 -> randomFrom("\"a\\\"b\"", "\"c\\\\\"", "\"\\n\"", "\"d\\\ne\"");
                    case 6 -> randomFrom("a\\,b", "x\\", "\\\"y", "p\\\nq", "p\\\r\nq");
                    // A line break inside the quotes shows whether the quote opened after the leading whitespace.
                    case 7 -> randomFrom(
                        "  \"x\"",
                        "\t\"y,z\"",
                        " plain",
                        "\f\"w\"",
                        "\"x\" \"y\nz\"",
                        " \"x\ny\"",
                        "\t\"x\ny\"",
                        "\f\"x\r\ny\""
                    );
                    case 8 -> randomFrom("\"x\"y", "\"x\" ", "\"a\"\"", "\"x\"\"y\"z");
                    case 9 -> randomFrom("ab\"c", "1\"", "a \"b\"", "Inch \" mark");
                    case 10 -> "\"unterminated";
                    case 11 -> randomAlphaOfLengthBetween(20, 70);
                    default -> randomAlphaOfLengthBetween(600, 900);
                });
            }
            if (r < rows - 1 || randomBoolean()) {
                sb.append(randomFrom("\n", "\n", "\r\n", "\r"));
            }
        }
        return sb.toString();
    }
}
