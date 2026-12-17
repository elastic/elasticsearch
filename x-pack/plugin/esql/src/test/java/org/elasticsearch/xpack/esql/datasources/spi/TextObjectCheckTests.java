/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class TextObjectCheckTests extends ESTestCase {

    private static final StoragePath PATH = StoragePath.of("s3://bucket/data/typed.csv");

    private static String problem(byte[] bytes, Charset encoding) {
        return TextObjectCheck.problem(bytes, encoding, "", true);
    }

    private static String problem(byte[] bytes, Charset encoding, String allowedControls) {
        return TextObjectCheck.problem(bytes, encoding, allowedControls, true);
    }

    public void testBinaryFixturesAreNotText() {
        byte[][] fixtures = {
            { 0x1f, (byte) 0x8b, 0x08, 0x00, ':', (byte) 0xff, (byte) 0xfe, '\n' },
            { (byte) 0x89, 'P', 'N', 'G', '\n', 0x1a, 0x00, ',', 0x01, '\n' },
            { 'P', 'K', 0x03, 0x04, 0x14, 0x00, 0x00, 0x00, 0x08, 0x00 },
            new byte[4096] };
        for (byte[] bytes : fixtures) {
            for (Charset charset : new Charset[] { StandardCharsets.UTF_8, StandardCharsets.ISO_8859_1 }) {
                assertNotNull(problem(bytes, charset));
            }
        }
    }

    public void testZeroFilledUtf16IsNotText() {
        assertNotNull(problem(new byte[4096], StandardCharsets.UTF_16LE));
    }

    public void testInvalidUtf8IsNotText() {
        assertNotNull(problem(highBytes(100), StandardCharsets.UTF_8));
    }

    public void testStrayMalformedByteInTextIsText() {
        byte[] bytes = "id,name\n1,alpha\n2,bravo\n3,charlie\n4,caf".getBytes(StandardCharsets.UTF_8);
        byte[] withStray = new byte[bytes.length + 2];
        System.arraycopy(bytes, 0, withStray, 0, bytes.length);
        withStray[bytes.length] = (byte) 0xE9;
        withStray[bytes.length + 1] = '\n';
        assertNull(problem(withStray, StandardCharsets.UTF_8));
    }

    public void testTextIsText() {
        for (Charset charset : new Charset[] { StandardCharsets.UTF_8, StandardCharsets.UTF_16, StandardCharsets.UTF_16LE }) {
            assertNull(problem("a,b\r\né\t1\f\n".getBytes(charset), charset));
        }
        assertNull(problem(new byte[0], StandardCharsets.UTF_8));
        // Windows-1252 text read as ISO-8859-1 holds C1 characters and is still text.
        assertNull(problem(new byte[] { (byte) 0x93, 'x', (byte) 0x94 }, StandardCharsets.ISO_8859_1));
    }

    public void testCharacterCutAtTheEndOfTheWindowIsText() {
        byte[] euro = "€".getBytes(StandardCharsets.UTF_8);
        assertNull(problem(new byte[] { 'a', euro[0], euro[1] }, StandardCharsets.UTF_8));
    }

    public void testEveryCharsetAcceptsItsOwnPlainText() {
        for (Charset charset : Charset.availableCharsets().values()) {
            if (charset.canEncode() == false || charset.newEncoder().canEncode("a,b\n1,2\n") == false) {
                continue;
            }
            byte[] bytes = "a,b\n1,2\n".getBytes(charset);
            assertNull(charset.name(), problem(bytes, charset));
        }
    }

    public void testRequireReturnsTheSameBytesAndNamesTheObject() throws IOException {
        byte[] bytes = randomAlphaOfLength(TextObjectCheck.PROBE_BYTES + randomIntBetween(0, 100)).getBytes(StandardCharsets.UTF_8);
        try (var in = TextObjectCheck.require(new ByteArrayInputStream(bytes), StandardCharsets.UTF_8, PATH, "CSV", true)) {
            assertArrayEquals(bytes, in.readAllBytes());
        }
        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> TextObjectCheck.require(
                new ByteArrayInputStream(new byte[] { 0x1f, (byte) 0x8b, 0x08, 0x00 }),
                StandardCharsets.UTF_8,
                PATH,
                "CSV",
                true
            )
        );
        assertThat(e.getMessage(), containsString("typed.csv"));
        assertThat(e.getMessage(), containsString("is not a CSV file"));
    }

    /** Real object streams (S3, gzip, zstd) do not support mark: the bytes must still come back whole, or the refusal be raised. */
    public void testStreamWithoutMarkSupportKeepsItsBytes() throws IOException {
        byte[] bytes = randomAlphaOfLength(TextObjectCheck.PROBE_BYTES * 2).getBytes(StandardCharsets.UTF_8);
        try (var in = TextObjectCheck.require(unmarkable(bytes), StandardCharsets.UTF_8, PATH, "CSV", true)) {
            assertArrayEquals(bytes, in.readAllBytes());
        }
        expectThrows(
            ExternalClientException.class,
            () -> TextObjectCheck.require(
                unmarkable(new byte[] { 0x1f, (byte) 0x8b, 0x08, 0x00 }),
                StandardCharsets.UTF_8,
                PATH,
                "CSV",
                true
            )
        );
    }

    /**
     * The probed bytes answer the first read on their own: a source that trickles past its first bytes is not asked for the
     * rest of the request, as it would be through a PushbackInputStream, which stalled a reader that had enough.
     */
    public void testReplayDoesNotReadTheSourceWhileProbedBytesAnswer() throws IOException {
        byte[] bytes = ("id,name\n" + "1,a\n".repeat(30)).getBytes(StandardCharsets.UTF_8);
        AtomicInteger sourceReads = new AtomicInteger();
        InputStream source = new FilterInputStream(new ByteArrayInputStream(bytes)) {
            private boolean served;

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                sourceReads.incrementAndGet();
                if (served) {
                    throw new AssertionError("the source was read again although the probed bytes answered the request");
                }
                served = true;
                return super.read(b, off, Math.min(len, bytes.length));
            }

            @Override
            public boolean markSupported() {
                return false;
            }
        };
        InputStream checked = TextObjectCheck.require(source, StandardCharsets.UTF_8, PATH, "CSV", true);
        byte[] buffer = new byte[8192];
        int n = checked.read(buffer, 0, buffer.length);
        assertEquals(bytes.length, n);
        assertEquals(1, sourceReads.get());
    }

    /** The replay stream honours the InputStream contract for skip and available, and reads on past the probed bytes. */
    public void testReplayStreamSkipAndAvailable() throws IOException {
        byte[] bytes = "id,name\n1,a\n2,b\n".getBytes(StandardCharsets.UTF_8);
        try (InputStream in = TextObjectCheck.require(unmarkable(bytes), StandardCharsets.UTF_8, PATH, "CSV", true)) {
            assertEquals(0, in.skip(-5));
            assertEquals(0, in.skip(0));
            assertEquals(bytes.length, in.available());
            assertEquals(3, in.skip(3));
            assertEquals('n', in.read());
            byte[] rest = in.readAllBytes();
            assertArrayEquals(Arrays.copyOfRange(bytes, 4, bytes.length), rest);
            assertEquals(-1, in.read());
        }
    }

    /** A U+FFFD the file really holds is valid text, not a decoding error. */
    public void testLiteralReplacementCharacterIsText() {
        assertNull(problem("name\n\uFFFD\uFFFD\n".getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8));
        assertNull(problem("{\"a\":\"\uFFFD\uFFFD\"}\n".getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8));
    }

    /** A stray control character is tolerated like a stray malformed byte; NUL and control-heavy objects are not. */
    public void testStrayControlCharactersAreToleratedButNulIsNot() {
        String body = "id,name\n1,alpha\n2,bravo\n3,charlie\n4,delta\n5,echo\n6,foxtrot\n7,golf\n8,hotel\n";
        assertNull(problem((body + "\u001a").getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8));
        assertNull(problem((body.replace("echo", "ec\u0007ho")).getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8));
        assertNotNull(problem(body.replace("echo", "ec\u0000ho").getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8));
        assertNotNull(problem("\u0011\u0012".repeat(40).getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8, "\u0001"));
    }

    /** UTF-16 read as UTF-8 is full of NULs, and the user is told which option fixes it. */
    public void testUtf16ReadAsUtf8NamesTheEncodingOption() {
        String problem = problem("a,b\n1,2\n".getBytes(StandardCharsets.UTF_16LE), StandardCharsets.UTF_8);
        assertNotNull(problem);
        assertThat(problem, containsString("[encoding]"));
    }

    /** A format that is always read as UTF-8 does not point at an [encoding] option it does not have. */
    public void testFixedEncodingDoesNotNameTheEncodingOption() {
        byte[] utf16 = "a,b\n1,2\n".getBytes(StandardCharsets.UTF_16LE);
        String nul = TextObjectCheck.problem(utf16, StandardCharsets.UTF_8, "", false);
        assertThat(nul, containsString("must be in encoding [UTF-8]"));
        assertThat(nul, not(containsString("[encoding]")));
        String mostlyBad = TextObjectCheck.problem(highBytes(100), StandardCharsets.UTF_8, "", false);
        assertThat(mostlyBad, containsString("mostly not text in encoding [UTF-8]"));
        assertThat(mostlyBad, not(containsString("[encoding]")));
    }

    /** A bounded sample is not read past its budget. */
    public void testProbeIsCappedAtTheBudget() throws IOException {
        byte[] bytes = new byte[1000];
        Arrays.fill(bytes, (byte) 'a');
        AtomicInteger consumed = new AtomicInteger();
        var counting = new FilterInputStream(unmarkable(bytes)) {
            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                int n = super.read(b, off, len);
                if (n > 0) {
                    consumed.addAndGet(n);
                }
                return n;
            }
        };
        TextObjectCheck.require(counting, StandardCharsets.UTF_8, PATH, "CSV", 64, "", true);
        assertEquals(64, consumed.get());
    }

    /** A budget under the floor is the limit: the probe never reads past it. */
    public void testBudgetBelowTheFloorIsNotExceeded() throws IOException {
        byte[] bytes = new byte[1000];
        Arrays.fill(bytes, (byte) 'a');
        AtomicInteger consumed = new AtomicInteger();
        var counting = new FilterInputStream(unmarkable(bytes)) {
            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                int n = super.read(b, off, len);
                if (n > 0) {
                    consumed.addAndGet(n);
                }
                return n;
            }
        };
        TextObjectCheck.require(counting, StandardCharsets.UTF_8, PATH, "CSV", 10, "", true);
        assertEquals(10, consumed.get());
    }

    /** A delimiter that is a control character (Hive's {@code \u0001}, the unit separator) is part of the text; NUL never is. */
    public void testConfiguredControlCharacterIsText() {
        byte[] bytes = "a\u0001b\n1\u00012\n".repeat(20).getBytes(StandardCharsets.UTF_8);
        assertNotNull(problem(bytes, StandardCharsets.UTF_8));
        assertNull(problem(bytes, StandardCharsets.UTF_8, "\u0001"));
        assertNotNull(problem(new byte[4096], StandardCharsets.UTF_8, "\u0000"));
    }

    /**
     * Under 64 characters there is too little to judge the share of bad ones, so such a file is text unless it holds a NUL: two
     * stray controls in a 20-character file are the file's business, and the row-level error policy deals with them.
     */
    public void testShortObjectIsJudgedByNulOnly() {
        assertNull(problem("a,b\n\u0007\u0007\n".getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8));
        assertNull(problem(new byte[] { 0x1f, (byte) 0x8b }, StandardCharsets.UTF_8));
        assertNotNull(problem(new byte[] { 0x1f, (byte) 0x8b, 0x00 }, StandardCharsets.UTF_8));
    }

    /**
     * A source whose first chunks are tiny does not decide the verdict on a byte or two: the probe goes on to 64 bytes, and
     * no further.
     */
    public void testProbeReadsUpToTheFloorFromATricklingSource() throws IOException {
        byte[] bytes = highBytes(500);
        AtomicInteger consumed = new AtomicInteger();
        InputStream oneByteAtATime = new FilterInputStream(unmarkable(bytes)) {
            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                int n = super.read(b, off, Math.min(len, 1));
                if (n > 0) {
                    consumed.addAndGet(n);
                }
                return n;
            }
        };
        expectThrows(
            ExternalClientException.class,
            () -> TextObjectCheck.require(oneByteAtATime, StandardCharsets.UTF_8, PATH, "CSV", true)
        );
        assertEquals(64, consumed.get());
    }

    private static byte[] highBytes(int length) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, (byte) 0xff);
        bytes[0] = 'a';
        return bytes;
    }

    /** One malformed byte in a short legacy-encoded file is not enough to call it binary. */
    public void testShortLatin1FileReadAsUtf8IsText() {
        assertNull(problem("id,name\n1,Jos\u00e9\n".getBytes(StandardCharsets.ISO_8859_1), StandardCharsets.UTF_8));
    }

    private static InputStream unmarkable(byte[] bytes) {
        return new FilterInputStream(new ByteArrayInputStream(bytes)) {
            @Override
            public boolean markSupported() {
                return false;
            }
        };
    }

    public void testArticle() {
        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> TextObjectCheck.require(new ByteArrayInputStream(new byte[] { 0 }), StandardCharsets.UTF_8, PATH, "NDJSON", false)
        );
        assertThat(e.getMessage(), containsString("is not an NDJSON file"));
    }
}
