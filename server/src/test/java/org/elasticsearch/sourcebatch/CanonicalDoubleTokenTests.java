/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentString;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Random;

public class CanonicalDoubleTokenTests extends ESTestCase {

    private final StringBuilder buffer = new StringBuilder(SourceBatchEncodeHelper.MAX_DOUBLE_RENDERING_LENGTH);

    public void testKnownTokens() {
        String[] canonical = {
            "0.0",
            "-0.0",
            "0.1",
            "-1.5",
            "100.0",
            "0.001",
            "9999999.0",
            "1.0E7",
            "1.2345E10",
            "-1.0E-4",
            "9.999E-4",
            "1.0E23",
            "0.30000000000000004",
            "1.7976931348623157E308",
            "4.9E-324",
            "2.2250738585072014E-308" };
        for (String token : canonical) {
            assertTrue(token, isCanonical(token));
        }
        String[] notCanonical = {
            "0.00",
            "-0.00",
            "2.50",
            "1.190",
            "01.5",
            "00.5",
            "1e2",
            "1.0e2",
            "1.0E+2",
            "1.0E02",
            "1.0E2",
            "10000000.0",
            "12345678.5",
            "0.0001",
            "0.00099",
            "1.5E5",
            "1.5E0",
            "1E23",
            "1.50E10",
            "0.1000000000000000055511151231257827",
            "2.220446049250313e-16",
            "1e-400" };
        for (String token : notCanonical) {
            assertFalse(token, isCanonical(token));
        }
    }

    public void testTokensOfFewDigitsDoNotRender() {
        // The point of the shortcut: what clients send for prices and readings is decided from its text.
        for (int i = 0; i < 1_000; i++) {
            String token = Double.toString(randomIntBetween(0, 10_000_000) / (double) randomFrom(1, 10, 100, 1_000));
            assertEquals(token, CanonicalDoubleToken.CANONICAL, decide(token));
        }
        assertEquals(CanonicalDoubleToken.NOT_CANONICAL, decide("19.90"));
        assertEquals(CanonicalDoubleToken.NOT_CANONICAL, decide("1e2"));
    }

    public void testTokensThatTheTextCannotSettleAreRendered() {
        // 16 and 17 digits, subnormals and the largest doubles give up the 15-digit guarantee.
        for (String token : new String[] { "0.30000000000000004", "731.0585787324723", "4.9E-324", "1.7976931348623157E308" }) {
            assertEquals(token, CanonicalDoubleToken.UNKNOWN, decide(token));
            assertTrue(token, isCanonical(token));
        }
        // The same digits, one off from what the value renders as: the text alone cannot tell, the rendering does
        assertEquals(CanonicalDoubleToken.UNKNOWN, decide("731.0585787324722"));
        assertFalse(isCanonical("731.0585787324722"));
        assertEquals(CanonicalDoubleToken.UNKNOWN, CanonicalDoubleToken.decide(new byte[] { '1', '.', '5' }, 0, 3, Double.NaN));
        assertEquals(
            CanonicalDoubleToken.UNKNOWN,
            CanonicalDoubleToken.decide(new byte[] { '1', '.', '5' }, 0, 3, Double.POSITIVE_INFINITY)
        );
        assertFalse(CanonicalDoubleToken.isCanonical(bytes("1e999"), 0, 5, Double.POSITIVE_INFINITY, buffer));
    }

    public void testLongTextIsNotCopiedToBeDecided() {
        // 15 digits and a point, one more for a sign
        assertTrue(CanonicalDoubleToken.mayDecide("123456789012345.0".substring(1)));
        assertFalse(CanonicalDoubleToken.mayDecide("1234567890123456.0"));
        assertTrue(CanonicalDoubleToken.mayDecide("-12345678901234.5"));
        assertFalse(CanonicalDoubleToken.mayDecide("-123456789012345.5"));
        assertTrue(CanonicalDoubleToken.mayDecide("1.5E-10"));
    }

    public void testTokenInsideALargerBuffer() {
        byte[] bytes = bytes("{\"d\":2.5,\"e\":2.50}");
        assertTrue(CanonicalDoubleToken.isCanonical(bytes, 5, 3, 2.5, buffer));
        assertFalse(CanonicalDoubleToken.isCanonical(bytes, 13, 4, 2.5, buffer));
    }

    public void testAgreesWithRenderingOnRandomTokens() {
        Random random = random();
        int iterations = scaledRandomIntBetween(20_000, 400_000);
        int decided = 0;
        for (int i = 0; i < iterations; i++) {
            String token = randomToken(random);
            double value;
            try {
                value = Double.parseDouble(token);
            } catch (NumberFormatException e) {
                continue;
            }
            boolean rendered = Double.toString(value).equals(token);
            byte[] bytes = bytes(token);
            int decision = CanonicalDoubleToken.decide(bytes, 0, bytes.length, value);
            if (decision != CanonicalDoubleToken.UNKNOWN) {
                decided++;
                assertEquals(token, rendered, decision == CanonicalDoubleToken.CANONICAL);
            }
            assertEquals(token, rendered, CanonicalDoubleToken.isCanonical(bytes, 0, bytes.length, value, buffer));
        }
        assertTrue("decided " + decided + " of " + iterations, decided > iterations / 3);
    }

    public void testFloat32TextIsRenderedNotTrusted() {
        // The text of a binary float32 is the float's rendering, while its value is that float widened to a double.
        float f = 1.1f;
        double widened = f;
        String text = Float.toString(f);
        XContentString.UTF8Bytes spelling = SourceBatchEncodeHelper.lexicalForm(text, widened, false, buffer);
        assertNotNull(spelling);
        assertEquals(text, string(spelling));
        // For a token that does parse to the value, the same text is canonical and stores nothing.
        assertNull(SourceBatchEncodeHelper.lexicalForm("1.1", 1.1, true, buffer));
        assertEquals("1.10", string(SourceBatchEncodeHelper.lexicalForm("1.10", 1.1, true, buffer)));
        assertEquals("1.10", string(SourceBatchEncodeHelper.lexicalForm("1.10", 1.1, false, buffer)));
    }

    private static String string(XContentString.UTF8Bytes bytes) {
        return new String(bytes.bytes(), bytes.offset(), bytes.length(), StandardCharsets.UTF_8);
    }

    private boolean isCanonical(String token) {
        byte[] bytes = bytes(token);
        return CanonicalDoubleToken.isCanonical(bytes, 0, bytes.length, Double.parseDouble(token), buffer);
    }

    private static int decide(String token) {
        byte[] bytes = bytes(token);
        return CanonicalDoubleToken.decide(bytes, 0, bytes.length, Double.parseDouble(token));
    }

    private static byte[] bytes(String token) {
        return token.getBytes(StandardCharsets.US_ASCII);
    }

    private static String randomToken(Random random) {
        return switch (random.nextInt(6)) {
            // A rendering of any double: 16 or 17 digits, mostly
            case 0 -> Double.toString(Double.longBitsToDouble(random.nextLong()));
            // A decimal of 1 to 17 digits, plain or scientific, at any scale
            case 1 -> randomDecimal(random).toPlainString();
            case 2 -> {
                String sci = randomDecimal(random).toString();
                yield switch (random.nextInt(4)) {
                    case 0 -> sci;
                    case 1 -> sci.replace("E+", "E");
                    case 2 -> sci.toLowerCase(Locale.ROOT);
                    default -> sci.replace("E+", "e");
                };
            }
            // A rendering of a short value, spelled differently
            case 3 -> {
                String s = Double.toString(Math.pow(10, random.nextInt(40) - 20) * random.nextDouble() * (1 + random.nextInt(999)));
                yield switch (random.nextInt(6)) {
                    case 0 -> s + "0";
                    case 1 -> s.replace("E", "e");
                    case 2 -> s.replace("E", "E+");
                    case 3 -> s.replace("E", "E0");
                    case 4 -> s.contains("E") ? s : "0" + s;
                    default -> s;
                };
            }
            // Amounts: up to 4 decimals
            case 4 -> BigDecimal.valueOf(random.nextInt(1_000_000), 1 + random.nextInt(4)).toPlainString();
            default -> randomFrom(
                random,
                "0.001",
                "0.0010",
                "9999999.999999999",
                "10000000.0",
                "1.0E7",
                "9.999999E6",
                "1.0E-3",
                "1.0E23",
                "9.999999999999999E22",
                "1.7976931348623157E308",
                "4.9E-324",
                "2.2250738585072014E-308",
                "1.0E300",
                "1.0E-300",
                "9.9E-301",
                "123456789012345.6",
                "1234567890123456.0",
                "0.0",
                "-0.0",
                "0.00"
            );
        };
    }

    private static BigDecimal randomDecimal(Random random) {
        int digits = 1 + random.nextInt(17);
        StringBuilder unscaled = new StringBuilder();
        for (int i = 0; i < digits; i++) {
            unscaled.append((char) ('0' + (i == 0 ? 1 + random.nextInt(9) : random.nextInt(10))));
        }
        int scale = random.nextInt(80) - 40 + (random.nextInt(10) == 0 ? random.nextInt(600) - 300 : 0);
        BigDecimal decimal = new BigDecimal(new BigInteger(unscaled.toString()), scale);
        return random.nextBoolean() ? decimal : decimal.negate();
    }

    private static String randomFrom(Random random, String... values) {
        return values[random.nextInt(values.length)];
    }
}
