/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class CsvByteRecordScannerTests extends ESTestCase {

    private static final int MAX_BYTES = 1 << 20;

    /**
     * The scanner must cut the same records, with the same byte accounting, as {@link CsvLogicalRecordReader}, which
     * is the definition of a record everywhere else. The buffer starts smaller than most records and the stream
     * returns a few bytes at a time, so records straddle every refill and the buffer grows.
     */
    public void testRecordsMatchTheRecordReaderOnRandomInput() throws IOException {
        for (int iter = 0; iter < 2000; iter++) {
            String input = CsvLogicalRecordReaderTests.randomRecords();
            boolean quoteAware = randomBoolean();
            boolean escapeAware = randomBoolean();
            int cap = randomBoolean() ? between(5, 60) : MAX_BYTES;
            int bytesPerRead = randomBoolean() ? between(1, 9) : Integer.MAX_VALUE;
            int bufferSize = randomBoolean() ? between(1, 16) : CsvByteRecordScanner.DEFAULT_BUFFER_SIZE;
            List<String> expected = new ArrayList<>();
            CsvLogicalRecordReader reader = CsvLogicalRecordReaderTests.newReader(
                input,
                '"',
                StandardCharsets.UTF_8,
                quoteAware,
                escapeAware,
                false,
                cap,
                Integer.MAX_VALUE
            );
            while (true) {
                try {
                    String record = reader.readRecord(false);
                    if (record == null) {
                        expected.add("end, bytesRead=" + reader.bytesRead());
                        break;
                    }
                    expected.add(record + " bytesRead=" + reader.bytesRead() + " lastRecordBytes=" + reader.lastRecordBytes());
                } catch (CsvRecordTooLargeException e) {
                    expected.add("too large, bytesRead=" + reader.bytesRead());
                }
            }
            InputStream bytes = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)) {
                @Override
                public int read(byte[] b, int off, int len) {
                    return super.read(b, off, Math.min(len, bytesPerRead));
                }
            };
            CsvByteRecordScanner scanner = new CsvByteRecordScanner(bytes, '"', ',', '\\', quoteAware, escapeAware, cap, 0, bufferSize);
            List<String> actual = new ArrayList<>();
            while (true) {
                try {
                    if (scanner.nextRecord() == false) {
                        actual.add("end, bytesRead=" + scanner.bytesRead());
                        break;
                    }
                    actual.add(
                        scanner.recordText() + " bytesRead=" + scanner.bytesRead() + " lastRecordBytes=" + scanner.lastRecordBytes()
                    );
                } catch (CsvRecordTooLargeException e) {
                    actual.add("too large, bytesRead=" + scanner.bytesRead());
                }
            }
            assertEquals(
                "input=["
                    + input.replace("\r", "\\r").replace("\n", "\\n")
                    + "] quoteAware="
                    + quoteAware
                    + " escapeAware="
                    + escapeAware
                    + " cap="
                    + cap
                    + " bytesPerRead="
                    + bytesPerRead
                    + " bufferSize="
                    + bufferSize,
                expected,
                actual
            );
        }
    }

    /** A field the scanner calls simple is one a caller may drop without the tokenizer noticing; anything else is not. */
    public void testFieldBoundariesAndComplexity() throws IOException {
        assertFields("a,bb,,c\n", false, "a", "bb", "", "c");
        assertFields("\"a,b\",c\n", false, "\"a,b\"", "c");
        assertFields("\"a\"\"b\",c\n", false, "\"a\"\"b\"", "c");
        assertFields("a\"b,c\n", true, "a\"b", "c");
        assertFields("\"a\"x,c\n", true, "\"a\"x", "c");
        assertFields(" \"a\",c\n", true, " \"a\"", "c");
        assertFields("a\\,b,c\n", true, "a\\,b", "c");
        assertFields("\"a\\\"b\",c\n", true, "\"a\\\"b\"", "c");
        assertFields("\"open,c", true, "\"open,c");
    }

    public void testFieldsPastTheTrackingLimitMakeTheRecordComplex() throws IOException {
        int fields = CsvByteRecordScanner.MAX_TRACKED_FIELDS + between(1, 50);
        String record = "x,".repeat(fields - 1) + "x";
        CsvByteRecordScanner scanner = scanner(new ByteArrayInputStream((record + "\na,b\n").getBytes(StandardCharsets.UTF_8)));
        assertTrue(scanner.nextRecord());
        assertTrue(scanner.hasComplexField());
        assertEquals(CsvByteRecordScanner.MAX_TRACKED_FIELDS, scanner.fieldCount());
        assertEquals(record, scanner.recordText());
        assertTrue(scanner.nextRecord());
        assertFalse(scanner.hasComplexField());
        assertEquals(2, scanner.fieldCount());
    }

    public void testFirstRecordsDoNotPullAWholeBufferFromTheStream() throws IOException {
        byte[] bytes = "a,b\n".repeat(CsvByteRecordScanner.DEFAULT_BUFFER_SIZE).getBytes(StandardCharsets.UTF_8);
        int[] pulled = new int[1];
        InputStream counting = new ByteArrayInputStream(bytes) {
            @Override
            public synchronized int read(byte[] b, int off, int len) {
                int n = super.read(b, off, len);
                pulled[0] += Math.max(n, 0);
                return n;
            }
        };
        CsvByteRecordScanner scanner = scanner(counting);
        int records = between(1, 100);
        for (int i = 0; i < records; i++) {
            assertTrue(scanner.nextRecord());
        }
        assertEquals(CsvByteRecordScanner.FIRST_READ_SIZE, pulled[0]);
        while (scanner.nextRecord()) {
            assertEquals(2, scanner.fieldCount());
        }
        assertEquals(bytes.length, pulled[0]);
        assertEquals(bytes.length, scanner.bytesRead());
    }

    public void testStreamReturningNoBytesFailsTheRead() {
        InputStream stalled = new InputStream() {
            @Override
            public int read() {
                return 'a';
            }

            @Override
            public int read(byte[] b, int off, int len) {
                return 0;
            }
        };
        IOException e = expectThrows(IOException.class, () -> scanner(stalled).nextRecord());
        assertEquals("Underlying input stream returned zero bytes", e.getMessage());
    }

    private static CsvByteRecordScanner scanner(InputStream in) {
        return new CsvByteRecordScanner(in, '"', ',', '\\', true, true, MAX_BYTES, 0, CsvByteRecordScanner.DEFAULT_BUFFER_SIZE);
    }

    private static void assertFields(String input, boolean complex, String... fields) throws IOException {
        byte[] bytes = input.getBytes(StandardCharsets.UTF_8);
        CsvByteRecordScanner scanner = new CsvByteRecordScanner(
            new ByteArrayInputStream(bytes),
            '"',
            ',',
            '\\',
            true,
            true,
            MAX_BYTES,
            0,
            CsvByteRecordScanner.DEFAULT_BUFFER_SIZE
        );
        assertTrue(scanner.nextRecord());
        List<String> actual = new ArrayList<>();
        for (int k = 0; k < scanner.fieldCount(); k++) {
            actual.add(
                new String(scanner.buffer(), scanner.fieldStart(k), scanner.fieldEnd(k) - scanner.fieldStart(k), StandardCharsets.UTF_8)
            );
        }
        assertEquals(input, List.of(fields), actual);
        assertEquals(input, complex, scanner.hasComplexField());
        assertFalse(scanner.nextRecord());
    }

    public void testSupportsOnlySingleByteSpecialsWithOneRoleEach() {
        assertTrue(CsvByteRecordScanner.supports('"', ',', '\\', true, true));
        assertTrue(CsvByteRecordScanner.supports('"', '\t', '\\', false, false));
        assertFalse(CsvByteRecordScanner.supports('"', '\u00A7', '\\', true, true));
        assertFalse(CsvByteRecordScanner.supports('\u00AB', ',', '\\', true, false));
        assertTrue(CsvByteRecordScanner.supports('\u00AB', ',', '\\', false, false));
        assertFalse(CsvByteRecordScanner.supports(',', ',', '\\', true, false));
        assertFalse(CsvByteRecordScanner.supports('"', ',', '"', true, true));
        assertFalse(CsvByteRecordScanner.supports('"', ',', ',', true, true));
        assertFalse(CsvByteRecordScanner.supports('"', ',', '\u00A7', true, true));
    }
}
