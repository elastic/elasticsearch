/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;

import java.nio.charset.StandardCharsets;
import java.util.Random;

/**
 * Exhaustive and differential fuzz tests for {@link CsvSwar} and SWAR-accelerated
 * {@link CsvByteRecordReader#nextRecord()} against a frozen scalar oracle.
 */
public class CsvSwarTests extends ESTestCase {

    public void testExhaustivePrimitivesAllLanes() {
        Random rnd = random();
        for (int target = 0; target < 256; target++) {
            long bb = CsvSwar.broadcast((byte) target);
            for (int lane = 0; lane < 8; lane++) {
                byte[] bytes = new byte[8];
                for (int j = 0; j < 8; j++) {
                    bytes[j] = (byte) (j == lane ? target : rnd.nextInt(256));
                }
                long w = ByteUtils.readLongLE(bytes, 0);
                long expectedEq = 0;
                long expectedLe20 = 0;
                long expectedLe0D = 0;
                for (int j = 0; j < 8; j++) {
                    int u = bytes[j] & 0xFF;
                    if (u == target) expectedEq |= 0x80L << (j << 3);
                    if (u <= 0x20) expectedLe20 |= 0x80L << (j << 3);
                    if (u <= 0x0D) expectedLe0D |= 0x80L << (j << 3);
                }
                assertEquals("eq target=" + target + " lane=" + lane, expectedEq, CsvSwar.eq(w, bb));
                assertEquals("le20 target=" + target + " lane=" + lane, expectedLe20, CsvSwar.le20(w));
                assertEquals("le0D target=" + target + " lane=" + lane, expectedLe0D, CsvSwar.le0D(w));
            }
        }
    }

    public void testNoBorrowFalsePositives() {
        // 0x00 next to 0x01 and 0x20 next to 0x21 would corrupt classic haszero in upper lanes.
        byte[] b1 = new byte[] { 0x00, 0x01, 0x00, 0x01, 0x00, 0x01, 0x00, 0x01 };
        long w1 = ByteUtils.readLongLE(b1, 0);
        assertEquals(0x80008000800080L, CsvSwar.eq(w1, CsvSwar.broadcast((byte) 0x00)));
        assertEquals(0x8000800080008000L, CsvSwar.eq(w1, CsvSwar.broadcast((byte) 0x01)));
        assertEquals(0x8080808080808080L, CsvSwar.le20(w1));

        byte[] b2 = new byte[] { 0x20, 0x21, 0x20, 0x21, 0x0D, 0x0E, 0x00, (byte) 0x80 };
        long w2 = ByteUtils.readLongLE(b2, 0);
        assertEquals(0x00800080L, CsvSwar.le20(w2) & 0x00000000FFFFFFFFL);
        assertEquals(0x0080008000000000L, CsvSwar.le0D(w2));
    }

    public void testDifferentialScalarVsSwarFuzz() {
        Random rnd = random();
        byte[][] utf8Samples = {
            "é".getBytes(StandardCharsets.UTF_8),
            "Д".getBytes(StandardCharsets.UTF_8),
            "日".getBytes(StandardCharsets.UTF_8),
            "🚀".getBytes(StandardCharsets.UTF_8) };
        int iterations = 3000;
        for (int iter = 0; iter < iterations; iter++) {
            char delim = rnd.nextBoolean() ? ',' : '\t';
            char quote = rnd.nextInt(10) == 0 ? ' ' : '"';
            char esc = '\\';
            boolean qa = rnd.nextBoolean();
            boolean ea = rnd.nextBoolean();
            boolean failOnLineSpan = rnd.nextBoolean();
            if (qa && (quote == '\n' || quote == '\r')) {
                continue;
            }
            int cap = rnd.nextInt(10) == 0 ? Integer.MAX_VALUE : (1 + rnd.nextInt(64));
            int targetLen = rnd.nextInt(96);
            byte[] buf = new byte[targetLen + 8];
            int len = 0;
            while (len < targetLen) {
                int pick = rnd.nextInt(16);
                switch (pick) {
                    case 0, 1 -> buf[len++] = (byte) delim;
                    case 2, 3 -> buf[len++] = (byte) quote;
                    case 4 -> buf[len++] = (byte) esc;
                    case 5 -> buf[len++] = '\n';
                    case 6 -> buf[len++] = '\r';
                    case 7 -> buf[len++] = ' ';
                    case 8 -> buf[len++] = '\t';
                    case 9 -> buf[len++] = '\f';
                    case 10 -> buf[len++] = 0x0B;
                    case 11 -> buf[len++] = 0x00;
                    case 12, 13 -> buf[len++] = (byte) ('a' + rnd.nextInt(26));
                    default -> {
                        byte[] u = utf8Samples[rnd.nextInt(utf8Samples.length)];
                        if (len + u.length <= targetLen) {
                            System.arraycopy(u, 0, buf, len, u.length);
                            len += u.length;
                        } else {
                            buf[len++] = 'x';
                        }
                    }
                }
            }
            byte[] data = java.util.Arrays.copyOf(buf, len);
            int offset = len == 0 ? 0 : rnd.nextInt(Math.min(len, 5));

            CsvByteRecordReader swar = new CsvByteRecordReader(data, offset, len, quote, delim, esc, cap, qa, ea);
            ScalarOracle scalar = new ScalarOracle(data, offset, len, quote, delim, esc, cap, qa, ea);
            if (failOnLineSpan) {
                swar.failOnLineSpan();
                scalar.failOnLineSpan();
            }

            while (true) {
                boolean swarRes = false;
                boolean scalarRes = false;
                Throwable swarErr = null;
                Throwable scalarErr = null;
                try {
                    swarRes = swar.nextRecord();
                } catch (Throwable t) {
                    swarErr = t;
                }
                try {
                    scalarRes = scalar.nextRecord();
                } catch (Throwable t) {
                    scalarErr = t;
                }
                if (swarErr != null || scalarErr != null) {
                    assertNotNull("iter=" + iter + " scalar threw but swar did not: " + scalarErr, swarErr);
                    assertNotNull("iter=" + iter + " swar threw but scalar did not: " + swarErr, scalarErr);
                    assertEquals("iter=" + iter, scalarErr.getClass(), swarErr.getClass());
                    assertEquals("iter=" + iter + " bytesRead after err", scalar.bytesRead, swar.bytesRead());
                    if (scalarErr instanceof CsvRecordTooLargeException) {
                        continue;
                    }
                    break;
                }
                assertEquals("iter=" + iter + " hasRecord", scalarRes, swarRes);
                if (scalarRes == false) {
                    assertEquals("iter=" + iter + " final bytesRead", scalar.bytesRead, swar.bytesRead());
                    break;
                }
                assertEquals("iter=" + iter + " recStart", scalar.recStart, swar.recordStart());
                assertEquals("iter=" + iter + " recEnd", scalar.recEnd, swar.recordEnd());
                assertEquals("iter=" + iter + " lastRecordBytes", scalar.lastRecordBytes, swar.lastRecordBytes());
                assertEquals("iter=" + iter + " bytesRead", scalar.bytesRead, swar.bytesRead());
                assertEquals("iter=" + iter + " terminated", scalar.lastRecordTerminated, swar.lastRecordTerminated());
                assertEquals("iter=" + iter + " fieldCount", scalar.unquotedDelims + 1, swar.fieldCount());
                assertEquals("iter=" + iter + " simple", scalar.structurallySimple, swar.isStructurallySimple());
            }
        }
    }

    public void testPinnedEdgeCases() throws Exception {
        // 1. Cap crossing at each block offset 0..7.
        byte[] longLine = "abcdefghijklmnopqrstuvwxyz0123456789\nok,1\n".getBytes(StandardCharsets.UTF_8);
        for (int cap = 8; cap <= 16; cap++) {
            assertMatchesOracle(longLine, '"', ',', '\\', cap, true, true, false);
        }

        // 2. CRLF straddling the cap.
        assertMatchesOracle("0123456789ab\r\nok,1\n".getBytes(StandardCharsets.UTF_8), '"', ',', '\\', 13, true, true, false);

        // 3. Line break inside quotes at exactly start + cap (line-span beats cap).
        assertMatchesOracle("\"012345678\n9\",1\n".getBytes(StandardCharsets.UTF_8), '"', ',', '\\', 10, true, true, true);

        // 4. Escape as last byte of block and chunk.
        assertMatchesOracle("abcdefg\\".getBytes(StandardCharsets.UTF_8), '"', ',', '\\', 64, true, true, false);
        assertMatchesOracle("abcdefg\\h,1\n".getBytes(StandardCharsets.UTF_8), '"', ',', '\\', 64, true, true, false);

        // 5. cap = Integer.MAX_VALUE (must not overflow start + cap).
        assertMatchesOracle(
            "abcdefgh,ijklmnop,12345678\n".getBytes(StandardCharsets.UTF_8),
            '"',
            ',',
            '\\',
            Integer.MAX_VALUE,
            true,
            true,
            false
        );

        // 6. Whitespace quote char.
        assertMatchesOracle("a b c,1,2\n".getBytes(StandardCharsets.UTF_8), ' ', ',', '\\', 64, true, false, false);

        // 7. TAB-delimited row with runs of \t\t\t.
        byte[] tsv = "alpha\t\t\tbeta\t\t\t\tgamma\t1\n".getBytes(StandardCharsets.UTF_8);
        CsvByteRecordReader tsvReader = new CsvByteRecordReader(tsv, 0, tsv.length, '"', '\t', '\\', 64, false, false);
        assertTrue(tsvReader.nextRecord());
        assertEquals(9, tsvReader.fieldCount());
        assertTrue(tsvReader.isStructurallySimple());

        // 8. Content after closing quote ("a"b,) sets structurallySimple == false.
        byte[] badQuote = "\"a\"b,1\n".getBytes(StandardCharsets.UTF_8);
        CsvByteRecordReader badReader = new CsvByteRecordReader(badQuote, 0, badQuote.length, '"', ',', '\\', 64, true, false);
        assertTrue(badReader.nextRecord());
        assertEquals(2, badReader.fieldCount());
        assertFalse(badReader.isStructurallySimple());
    }

    private void assertMatchesOracle(
        byte[] data,
        char quote,
        char delim,
        char esc,
        int cap,
        boolean qa,
        boolean ea,
        boolean failOnLineSpan
    ) {
        CsvByteRecordReader swar = new CsvByteRecordReader(data, 0, data.length, quote, delim, esc, cap, qa, ea);
        ScalarOracle scalar = new ScalarOracle(data, 0, data.length, quote, delim, esc, cap, qa, ea);
        if (failOnLineSpan) {
            swar.failOnLineSpan();
            scalar.failOnLineSpan();
        }
        while (true) {
            Throwable swarErr = null;
            Throwable scalarErr = null;
            boolean swarRes = false;
            boolean scalarRes = false;
            try {
                swarRes = swar.nextRecord();
            } catch (Throwable t) {
                swarErr = t;
            }
            try {
                scalarRes = scalar.nextRecord();
            } catch (Throwable t) {
                scalarErr = t;
            }
            if (swarErr != null || scalarErr != null) {
                assertNotNull(swarErr);
                assertNotNull(scalarErr);
                assertEquals(scalarErr.getClass(), swarErr.getClass());
                assertEquals(scalar.bytesRead, swar.bytesRead());
                if (scalarErr instanceof CsvRecordTooLargeException) {
                    continue;
                }
                break;
            }
            assertEquals(scalarRes, swarRes);
            if (scalarRes == false) {
                assertEquals(scalar.bytesRead, swar.bytesRead());
                break;
            }
            assertEquals(scalar.recStart, swar.recordStart());
            assertEquals(scalar.recEnd, swar.recordEnd());
            assertEquals(scalar.lastRecordBytes, swar.lastRecordBytes());
            assertEquals(scalar.bytesRead, swar.bytesRead());
            assertEquals(scalar.lastRecordTerminated, swar.lastRecordTerminated());
            assertEquals(scalar.unquotedDelims + 1, swar.fieldCount());
            assertEquals(scalar.structurallySimple, swar.isStructurallySimple());
        }
    }

    /** Frozen scalar reference implementation of {@link CsvByteRecordReader#nextRecord()}. */
    private static final class ScalarOracle {
        private final byte[] buf;
        private int pos;
        private final int limit;
        private final byte quoteByte;
        private final byte delimByte;
        private final byte escapeByte;
        private final int maxRecordBytes;
        private final boolean quoteAware;
        private final boolean escapeAware;
        private boolean failOnLineSpan;
        int recStart;
        int recEnd;
        int lastRecordBytes;
        boolean lastRecordTerminated = true;
        long bytesRead;
        int unquotedDelims;
        boolean structurallySimple;

        ScalarOracle(
            byte[] buf,
            int offset,
            int limit,
            char quoteChar,
            char delimiter,
            char escapeChar,
            int maxRecordBytes,
            boolean quoteAware,
            boolean escapeAware
        ) {
            this.buf = buf;
            this.pos = offset;
            this.limit = limit;
            this.quoteByte = (byte) quoteChar;
            this.delimByte = (byte) delimiter;
            this.escapeByte = (byte) escapeChar;
            this.maxRecordBytes = maxRecordBytes;
            this.quoteAware = quoteAware;
            this.escapeAware = escapeAware;
        }

        void failOnLineSpan() {
            this.failOnLineSpan = true;
        }

        private void failIfLineBreak(byte b) {
            if (failOnLineSpan && (b == '\n' || b == '\r')) {
                throw ExternalFailures.rowError(new CsvLogicalRecordReader.LineSpanningRecordException(), "line span");
            }
        }

        boolean nextRecord() throws CsvRecordTooLargeException {
            final byte[] data = buf;
            final int end = limit;
            int i = pos;
            if (i >= end) {
                return false;
            }
            final int start = i;
            final byte quote = quoteByte;
            final byte delim = delimByte;
            final byte esc = escapeByte;
            final boolean qa = quoteAware;
            final boolean ea = escapeAware;
            final int cap = maxRecordBytes;

            boolean inQuotes = false;
            boolean fieldHasNonWhitespace = false;
            boolean fieldClosedQuote = false;
            int delims = 0;
            boolean simple = true;

            while (i < end) {
                byte b = data[i];
                if (inQuotes) {
                    failIfLineBreak(b);
                }
                int count = i - start + 1;
                if (count > cap) {
                    throw overCap(i, start, inQuotes, fieldHasNonWhitespace, false);
                }
                if (inQuotes) {
                    if (ea && b == esc) {
                        simple = false;
                        i++;
                        if (i < end) {
                            byte next = data[i];
                            failIfLineBreak(next);
                            if (i - start + 1 > cap) {
                                throw overCap(i, start, true, fieldHasNonWhitespace, true);
                            }
                            i++;
                        }
                        continue;
                    }
                    if (b == quote) {
                        if (i + 1 < end && data[i + 1] == quote) {
                            i++;
                            if (i - start + 1 > cap) {
                                throw overCap(i, start, true, fieldHasNonWhitespace, true);
                            }
                            i++;
                            continue;
                        }
                        inQuotes = false;
                        fieldClosedQuote = true;
                        i++;
                        continue;
                    }
                    i++;
                    continue;
                }
                if (ea && b == esc) {
                    simple = false;
                    i++;
                    if (i < end) {
                        byte next = data[i];
                        failIfLineBreak(next);
                        if (i - start + 1 > cap) {
                            throw overCap(i, start, false, true, true);
                        }
                        i++;
                    }
                    fieldHasNonWhitespace = true;
                    continue;
                }
                if (b == '\n') {
                    recStart = start;
                    recEnd = i;
                    pos = i + 1;
                    lastRecordBytes = pos - start;
                    bytesRead += lastRecordBytes;
                    lastRecordTerminated = true;
                    unquotedDelims = delims;
                    structurallySimple = simple;
                    return true;
                }
                if (b == '\r') {
                    int nextPos = i + 1;
                    if (nextPos < end && data[nextPos] == '\n') {
                        nextPos++;
                        if (nextPos - start > cap) {
                            throw overCap(nextPos - 1, start, false, false, false);
                        }
                    }
                    recStart = start;
                    recEnd = i;
                    pos = nextPos;
                    lastRecordBytes = nextPos - start;
                    bytesRead += lastRecordBytes;
                    lastRecordTerminated = true;
                    unquotedDelims = delims;
                    structurallySimple = simple;
                    return true;
                }
                if (b == delim) {
                    delims++;
                    fieldHasNonWhitespace = false;
                    fieldClosedQuote = false;
                    i++;
                    continue;
                }
                if (qa) {
                    if (b == quote) {
                        if (fieldHasNonWhitespace == false) {
                            if (fieldClosedQuote) {
                                simple = false;
                            }
                            inQuotes = true;
                        } else {
                            simple = false;
                        }
                    } else if (CsvFormatReader.isAsciiCsvFieldLeadingWhitespace(b & 0xFF) == false) {
                        if (fieldClosedQuote || (b & 0xFF) <= ' ') {
                            simple = false;
                        }
                        fieldHasNonWhitespace = true;
                    }
                } else if (CsvFormatReader.isAsciiCsvFieldLeadingWhitespace(b & 0xFF) == false) {
                    fieldHasNonWhitespace = true;
                }
                i++;
            }
            recStart = start;
            recEnd = end;
            pos = end;
            int total = end - start;
            lastRecordBytes = total;
            bytesRead += total;
            lastRecordTerminated = false;
            unquotedDelims = delims;
            structurallySimple = simple && inQuotes == false;
            return total > 0;
        }

        private CsvRecordTooLargeException overCap(int tipIdx, int start, boolean inQuotes, boolean fhnw, boolean consumed) {
            int endPos = drainOverCap(tipIdx, inQuotes, fhnw, consumed);
            pos = endPos;
            bytesRead += (endPos - start);
            return new CsvRecordTooLargeException(maxRecordBytes);
        }

        private int drainOverCap(int tipIdx, boolean inQuotes, boolean fhnw, boolean consumed) {
            if (failOnLineSpan == false) {
                return drainRecord(tipIdx, inQuotes, fhnw, consumed);
            }
            if (inQuotes) {
                return drainOpenQuote(tipIdx, consumed);
            }
            if (escapeAware) {
                return drainPhysicalLineAware(tipIdx, consumed);
            }
            return drainPhysicalLine(tipIdx);
        }

        private int drainRecord(int i, boolean inQuotes, boolean fhnw, boolean consumed) {
            boolean escaped = consumed;
            while (i < limit) {
                byte b = buf[i];
                if (escaped) {
                    escaped = false;
                } else if (inQuotes) {
                    if (escapeAware && b == escapeByte) {
                        escaped = true;
                    } else if (b == quoteByte) {
                        if (i + 1 >= limit) {
                            return limit;
                        }
                        if (buf[i + 1] == quoteByte) {
                            i++;
                        } else {
                            inQuotes = false;
                            i++;
                            continue;
                        }
                    }
                } else if (escapeAware && b == escapeByte) {
                    escaped = true;
                    fhnw = true;
                } else if (b == '\n') {
                    return i + 1;
                } else if (b == '\r') {
                    return drainCarriageReturn(i);
                } else if (b == delimByte) {
                    fhnw = false;
                } else if (quoteAware && b == quoteByte && fhnw == false) {
                    inQuotes = true;
                } else if (CsvFormatReader.isAsciiCsvFieldLeadingWhitespace(b & 0xFF) == false) {
                    fhnw = true;
                }
                i++;
            }
            return limit;
        }

        private int drainPhysicalLine(int i) {
            while (i < limit) {
                byte b = buf[i];
                if (b == '\n') return i + 1;
                if (b == '\r') return drainCarriageReturn(i);
                i++;
            }
            return limit;
        }

        private int drainOpenQuote(int i, boolean consumed) {
            boolean pendingEscape = consumed;
            while (i < limit) {
                byte b = buf[i];
                if (pendingEscape) {
                    pendingEscape = false;
                    failIfLineBreak(b);
                } else if (escapeAware && b == escapeByte) {
                    pendingEscape = true;
                } else if (b == quoteByte) {
                    if (i + 1 >= limit) return limit;
                    if (buf[i + 1] == quoteByte) {
                        i++;
                    } else {
                        return drainPhysicalLineAware(i + 1, false);
                    }
                } else {
                    failIfLineBreak(b);
                }
                i++;
            }
            return limit;
        }

        private int drainPhysicalLineAware(int i, boolean consumed) {
            boolean pendingEscape = consumed;
            while (i < limit) {
                byte b = buf[i];
                if (pendingEscape) {
                    pendingEscape = false;
                    failIfLineBreak(b);
                } else if (escapeAware && b == escapeByte) {
                    pendingEscape = true;
                } else if (b == '\n') {
                    return i + 1;
                } else if (b == '\r') {
                    return drainCarriageReturn(i);
                }
                i++;
            }
            return limit;
        }

        private int drainCarriageReturn(int crIdx) {
            int next = crIdx + 1;
            return (next < limit && buf[next] == '\n') ? next + 1 : next;
        }
    }
}
