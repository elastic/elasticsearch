/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdjson;

import org.elasticsearch.foreign.LibraryProvider;
import org.elasticsearch.foreign.Platform;
import org.elasticsearch.simdjson.internal.SimdJsonUtf8Library;
import org.elasticsearch.test.ESTestCase;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

public class SimdJsonUtf8ValidatorTests extends ESTestCase {

    public void testRuntimeGating() {
        if (Runtime.version().feature() < 22) {
            assertFalse("native UTF-8 validation must be disabled on JDK < 22", SimdJsonUtf8Validator.isSupported());
            assertEquals("unavailable", SimdJsonUtf8Validator.activeImplementation());
            return;
        }
        assumeTrue(
            "Native simdjson UTF-8 validation not supported on [" + Platform.current() + "]",
            LibraryProvider.isAvailableOnCurrentPlatform(SimdJsonUtf8Library.class)
        );
        assertTrue("simdjson UTF-8 validator must be supported on [" + Platform.current() + "]", SimdJsonUtf8Validator.isSupported());
        String impl = SimdJsonUtf8Validator.activeImplementation();
        logger.info("simdjson active impl: {}", impl);
        assertNotEquals("unavailable", impl);
        assertNotEquals("best_supported_detector", impl);
    }

    public void testValidateUtf8DifferentialAndEdgeCases() {
        assumeTrue("simdjson native library required (JDK 22+)", SimdJsonUtf8Validator.isSupported());

        // Valid cases: empty, ASCII, Cyrillic, CJK, emoji, max Unicode code point U+10FFFF.
        List<byte[]> valid = List.of(
            new byte[0],
            "hello world 123 https://example.com/search?q=esql".getBytes(StandardCharsets.UTF_8),
            "Поиск по новостям и видео — Яндекс".getBytes(StandardCharsets.UTF_8),
            "日本語と中文のテキスト検索テスト".getBytes(StandardCharsets.UTF_8),
            "emoji 😀🚀🔥👨‍💻 end".getBytes(StandardCharsets.UTF_8),
            new byte[] { (byte) 0xF4, (byte) 0x8F, (byte) 0xBF, (byte) 0xBF }, // U+10FFFF
            new byte[] { (byte) 0xED, (byte) 0x9F, (byte) 0xBF }, // U+D7FF
            new byte[] { (byte) 0xEE, (byte) 0x80, (byte) 0x80 }, // U+E000
            new byte[] { (byte) 0xE0, (byte) 0xA0, (byte) 0x80 }, // U+0800
            new byte[] { (byte) 0xF0, (byte) 0x90, (byte) 0x80, (byte) 0x80 } // U+10000
        );
        for (byte[] v : valid) {
            assertTrue(oracleIsWellFormed(v, 0, v.length));
            assertTrue("expected valid: " + Arrays.toString(v), SimdJsonUtf8Validator.isWellFormed(v, 0, v.length));
            // Non-zero offset with invalid guard bytes outside slice.
            byte[] padded = new byte[v.length + 14];
            Arrays.fill(padded, (byte) 0xFF);
            System.arraycopy(v, 0, padded, 7, v.length);
            assertTrue(SimdJsonUtf8Validator.isWellFormed(padded, 7, v.length));
        }

        // Invalid cases: overlongs, surrogates, truncated ends, F4 90+, F5-FF, lone continuations.
        List<byte[]> invalid = List.of(
            new byte[] { (byte) 0x80 },
            new byte[] { (byte) 0xBF },
            new byte[] { (byte) 0xC0, (byte) 0xAF }, // overlong '/'
            new byte[] { (byte) 0xC1, (byte) 0xBF }, // overlong U+007F
            new byte[] { (byte) 0xE0, (byte) 0x80, (byte) 0xAF }, // overlong 3-byte
            new byte[] { (byte) 0xE0, (byte) 0x9F, (byte) 0xBF }, // overlong 3-byte
            new byte[] { (byte) 0xF0, (byte) 0x80, (byte) 0x80, (byte) 0xAF }, // overlong 4-byte
            new byte[] { (byte) 0xF0, (byte) 0x8F, (byte) 0xBF, (byte) 0xBF }, // overlong 4-byte
            new byte[] { (byte) 0xED, (byte) 0xA0, (byte) 0x80 }, // surrogate U+D800
            new byte[] { (byte) 0xED, (byte) 0xBF, (byte) 0xBF }, // surrogate U+DFFF
            new byte[] { (byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80 }, // > U+10FFFF
            new byte[] { (byte) 0xF5, (byte) 0x80, (byte) 0x80, (byte) 0x80 },
            new byte[] { (byte) 0xF8, (byte) 0x88, (byte) 0x80, (byte) 0x80, (byte) 0x80 },
            new byte[] { (byte) 0xFF },
            new byte[] { 'a', (byte) 0xC3 }, // truncated 2-byte
            new byte[] { 'a', (byte) 0xE2, (byte) 0x82 }, // truncated 3-byte
            new byte[] { 'a', (byte) 0xF0, (byte) 0x9F, (byte) 0x98 } // truncated 4-byte
        );
        for (byte[] bad : invalid) {
            assertFalse(oracleIsWellFormed(bad, 0, bad.length));
            assertFalse("expected invalid: " + Arrays.toString(bad), SimdJsonUtf8Validator.isWellFormed(bad, 0, bad.length));
            byte[] padded = new byte[bad.length + 10];
            Arrays.fill(padded, (byte) 'a');
            System.arraycopy(bad, 0, padded, 5, bad.length);
            assertFalse(SimdJsonUtf8Validator.isWellFormed(padded, 5, bad.length));
        }

        // Packed continuation boundary check.
        byte[] split = { (byte) 0xC3, (byte) 0xA9 }; // valid concatenated "é", invalid split [1, 2]
        assertTrue(SimdJsonUtf8Validator.isWellFormed(split, 0, 2));
        assertFalse(SimdJsonUtf8Validator.isPackedWellFormed(split, 0, 2, new int[] { 1, 2 }, 2));
        assertTrue(SimdJsonUtf8Validator.isPackedWellFormed(split, 0, 2, new int[] { 2 }, 1));

        // Randomized differential fuzz across lengths and offsets.
        Random rnd = random();
        for (int i = 0; i < 2000; i++) {
            int len = rnd.nextInt(300);
            int off = rnd.nextInt(17);
            byte[] buf = new byte[off + len + rnd.nextInt(17)];
            if (rnd.nextBoolean()) {
                StringBuilder sb = new StringBuilder();
                while (sb.length() < len) {
                    int cp = switch (rnd.nextInt(4)) {
                        case 0 -> 'a' + rnd.nextInt(26);
                        case 1 -> 0x0410 + rnd.nextInt(64);
                        case 2 -> 0x4E00 + rnd.nextInt(256);
                        default -> 0x1F600 + rnd.nextInt(64);
                    };
                    sb.appendCodePoint(cp);
                }
                byte[] encoded = sb.toString().getBytes(StandardCharsets.UTF_8);
                byte[] slice = Arrays.copyOf(encoded, Math.min(len, encoded.length));
                System.arraycopy(slice, 0, buf, off, slice.length);
                len = slice.length;
                if (rnd.nextInt(4) == 0 && len > 0) {
                    buf[off + rnd.nextInt(len)] = (byte) (0x80 + rnd.nextInt(128));
                }
            } else {
                rnd.nextBytes(buf);
            }
            boolean expected = oracleIsWellFormed(buf, off, len);
            boolean actual = SimdJsonUtf8Validator.isWellFormed(buf, off, len);
            assertEquals("mismatch at iter=" + i + " off=" + off + " len=" + len, expected, actual);
        }
    }

    public void testChunkedBoundaryStraddling() {
        assumeTrue("simdjson native library required (JDK 22+)", SimdJsonUtf8Validator.isSupported());

        int chunk = SimdJsonUtf8Validator.MAX_CRITICAL_CHUNK_BYTES;
        byte[][] validSeqs = {
            new byte[] { (byte) 0xC3, (byte) 0xA9 }, // 2-byte é
            new byte[] { (byte) 0xE2, (byte) 0x82, (byte) 0xAC }, // 3-byte €
            new byte[] { (byte) 0xF0, (byte) 0x9F, (byte) 0x98, (byte) 0x80 } // 4-byte 😀
        };
        byte[][] invalidSeqs = {
            new byte[] { (byte) 0xED, (byte) 0xA0, (byte) 0x80 }, // surrogate
            new byte[] { (byte) 0xF0, (byte) 0x80, (byte) 0x80, (byte) 0xAF }, // overlong 4-byte
            new byte[] { (byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80 }, // > U+10FFFF
            new byte[] { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80 } // 4 continuation bytes
        };

        int len = chunk + 4096;
        for (int off : new int[] { 0, 1, 7, 13 }) {
            byte[] buf = new byte[off + len + 7];
            Arrays.fill(buf, (byte) 'a');
            // Guard invalid bytes outside slice.
            if (off > 0) {
                buf[0] = (byte) 0xFF;
            }
            buf[off + len] = (byte) 0xFF;
            assertTrue(SimdJsonUtf8Validator.isWellFormed(buf, off, len));

            // Place every valid sequence at every offset straddling chunk boundary.
            for (byte[] seq : validSeqs) {
                for (int startDelta = -(seq.length - 1); startDelta <= 0; startDelta++) {
                    int pos = off + chunk + startDelta;
                    Arrays.fill(buf, off + chunk - 8, off + chunk + 8, (byte) 'a');
                    System.arraycopy(seq, 0, buf, pos, seq.length);
                    assertTrue(
                        "valid seq len=" + seq.length + " off=" + off + " delta=" + startDelta,
                        SimdJsonUtf8Validator.isWellFormed(buf, off, len)
                    );
                    // Packed split right inside the sequence at chunk boundary must be rejected.
                    int splitEnd = chunk + startDelta + 1;
                    assertFalse(
                        "split across chunk boundary must fail",
                        SimdJsonUtf8Validator.isPackedWellFormed(buf, off, len, new int[] { splitEnd, len }, 2)
                    );
                }
            }

            // Place every invalid sequence straddling chunk boundary.
            for (byte[] seq : invalidSeqs) {
                for (int startDelta = -(seq.length - 1); startDelta <= 0; startDelta++) {
                    int pos = off + chunk + startDelta;
                    Arrays.fill(buf, off + chunk - 8, off + chunk + 8, (byte) 'a');
                    System.arraycopy(seq, 0, buf, pos, seq.length);
                    assertFalse(
                        "invalid seq len=" + seq.length + " off=" + off + " delta=" + startDelta,
                        SimdJsonUtf8Validator.isWellFormed(buf, off, len)
                    );
                }
            }
        }
    }

    public void testOutOfRangeSliceWithInvalidPrefix() {
        assumeTrue("simdjson native library required (JDK 22+)", SimdJsonUtf8Validator.isSupported());

        int chunk = SimdJsonUtf8Validator.MAX_CRITICAL_CHUNK_BYTES;
        byte[] buf = new byte[chunk + 64];
        Arrays.fill(buf, (byte) 'a');
        // Invalid UTF-8 prefix plus continuation bytes right at chunk boundary.
        buf[0] = (byte) 0xFF;
        Arrays.fill(buf, chunk - 3, chunk + 1, (byte) 0x80);
        expectThrows(IndexOutOfBoundsException.class, () -> SimdJsonUtf8Validator.isWellFormed(buf, 0, buf.length + 1));
        expectThrows(IndexOutOfBoundsException.class, () -> SimdJsonUtf8Validator.isWellFormed(buf, 1, buf.length));
        expectThrows(IndexOutOfBoundsException.class, () -> SimdJsonUtf8Validator.isWellFormed(buf, -1, 10));
        expectThrows(IndexOutOfBoundsException.class, () -> SimdJsonUtf8Validator.isWellFormed(buf, buf.length + 1, 0));
    }

    /** Exact oracle matching Utf8Sanitizer.sequenceLength. */
    private static boolean oracleIsWellFormed(byte[] bytes, int off, int len) {
        int i = off;
        int end = off + len;
        while (i < end) {
            int b0 = bytes[i] & 0xFF;
            if (b0 < 0x80) {
                i++;
            } else if (b0 < 0xC2) {
                return false;
            } else if (b0 < 0xE0) {
                if (i + 1 >= end || (bytes[i + 1] & 0xC0) != 0x80) {
                    return false;
                }
                i += 2;
            } else if (b0 < 0xF0) {
                int lo = b0 == 0xE0 ? 0xA0 : 0x80;
                int hi = b0 == 0xED ? 0x9F : 0xBF;
                int b1;
                if (i + 2 >= end || (b1 = bytes[i + 1] & 0xFF) < lo || b1 > hi || (bytes[i + 2] & 0xC0) != 0x80) {
                    return false;
                }
                i += 3;
            } else if (b0 < 0xF5) {
                int lo = b0 == 0xF0 ? 0x90 : 0x80;
                int hi = b0 == 0xF4 ? 0x8F : 0xBF;
                int b1;
                if (i + 3 >= end
                    || (b1 = bytes[i + 1] & 0xFF) < lo
                    || b1 > hi
                    || (bytes[i + 2] & 0xC0) != 0x80
                    || (bytes[i + 3] & 0xC0) != 0x80) {
                    return false;
                }
                i += 4;
            } else {
                return false;
            }
        }
        return true;
    }
}
