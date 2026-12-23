/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.test.ESTestCase;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Unit tests for {@link Utf8KeyOrder}. */
public class Utf8KeyOrderTests extends ESTestCase {

    public void testMatchesUtf8ByteOrderAcrossBmpAndSupplementary() {
        // UTF-16 String.compareTo puts U+E000 / U+FFFF AFTER U+1F600 / U+10000 because high surrogates
        // live at 0xD800..0xDBFF. UTF-8 byte order puts all BMP code points before supplementary ones.
        String pua = "\uE000";
        String ffff = "\uFFFF";
        String linearB = "\uD800\uDC00"; // U+10000
        String emoji = "\uD83D\uDE00"; // U+1F600
        String emoji2 = "\uD83D\uDE01"; // U+1F601

        assertTrue("UTF-16 diverges here (sanity check)", pua.compareTo(emoji) > 0);
        assertTrue("U+E000 must sort before U+1F600 in UTF-8 order", Utf8KeyOrder.compare(pua, emoji) < 0);
        assertTrue("U+1F600 must sort after U+E000 in UTF-8 order", Utf8KeyOrder.compare(emoji, pua) > 0);

        assertTrue("UTF-16 diverges here (sanity check)", ffff.compareTo(linearB) > 0);
        assertTrue("U+FFFF must sort before U+10000 in UTF-8 order", Utf8KeyOrder.compare(ffff, linearB) < 0);
        assertTrue("U+10000 must sort after U+FFFF in UTF-8 order", Utf8KeyOrder.compare(linearB, ffff) > 0);

        // Shared high surrogate must still distinguish supplementary code points.
        assertTrue(Utf8KeyOrder.compare(emoji, emoji2) < 0);
        assertTrue(Utf8KeyOrder.compare("k-" + emoji + "-a", "k-" + emoji + "-b") < 0);
        assertTrue(Utf8KeyOrder.compare("k-" + emoji, "k-" + emoji2) < 0);

        List<String> keys = new ArrayList<>(
            List.of("", "a", "a\u007F", "a\u0080", "ab", "a\u00E9", "a" + pua, "a" + ffff, "a" + linearB, "a" + emoji, "a" + emoji2, "b")
        );
        for (String left : keys) {
            assertEquals(0, Utf8KeyOrder.compare(left, left));
            for (String right : keys) {
                int expected = Integer.signum(
                    Arrays.compareUnsigned(left.getBytes(StandardCharsets.UTF_8), right.getBytes(StandardCharsets.UTF_8))
                );
                int actual = Integer.signum(Utf8KeyOrder.compare(left, right));
                assertEquals("mismatch for [" + left + "] vs [" + right + "]", expected, actual);
            }
        }
    }

    public void testPrefixAndLengthOrdering() {
        assertEquals(0, Utf8KeyOrder.compare("", ""));
        assertTrue(Utf8KeyOrder.compare("", "a") < 0);
        assertTrue(Utf8KeyOrder.compare("part-001", "part-0010") < 0);
        assertTrue(Utf8KeyOrder.compare("part-0010", "part-001") > 0);
        assertTrue(Utf8KeyOrder.compare("a", "\uD83D\uDE00") < 0);
        assertTrue(Utf8KeyOrder.compare("\uD83D\uDE00", "a") > 0);
    }

    public void testUnpairedSurrogatesAreDeterministic() {
        String loneHigh = "\uD83D";
        String loneHighA = "\uD83DA";
        String loneLow = "\uDC00";
        String validPair = "\uD83D\uDE00";

        assertEquals(0, Utf8KeyOrder.compare(loneHigh, loneHigh));
        assertTrue(Utf8KeyOrder.compare(loneHigh, loneHighA) < 0);
        assertTrue(Utf8KeyOrder.compare(loneHigh, loneLow) < 0);
        assertTrue(Utf8KeyOrder.compare(loneHigh, validPair) < 0);
        assertTrue(Utf8KeyOrder.compare(validPair, loneHigh) > 0);
        assertTrue(Utf8KeyOrder.compare(loneHighA, validPair) < 0);
    }
}
