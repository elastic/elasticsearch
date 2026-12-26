/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

/**
 * Compares strings in unsigned UTF-8 byte order (equivalently, Unicode code-point order for valid
 * Unicode strings).
 * <p>
 * Object stores such as S3 and GCS order keys by UTF-8 bytes rather than UTF-16 code units. Java's
 * {@link String#compareTo(String)} diverges when a BMP code point in {@code U+E000..U+FFFF} is
 * compared against a supplementary code point in {@code U+10000..U+10FFFF}. This comparator uses a
 * zero-allocation ASCII fast path and falls back to code-point comparison at the first non-ASCII
 * character.
 */
public final class Utf8KeyOrder {

    private Utf8KeyOrder() {}

    /**
     * Compares {@code a} and {@code b} in UTF-8 byte order.
     *
     * @return negative if {@code a < b}, zero if equal, positive if {@code a > b}
     */
    public static int compare(String a, String b) {
        if (a == b) {
            return 0;
        }
        int lenA = a.length();
        int lenB = b.length();
        int minLen = Math.min(lenA, lenB);
        int i = 0;
        while (i < minLen) {
            char ca = a.charAt(i);
            char cb = b.charAt(i);
            if (ca < 0x80 && cb < 0x80) {
                if (ca != cb) {
                    return ca - cb;
                }
                i++;
            } else {
                int cpA = Character.codePointAt(a, i);
                int cpB = Character.codePointAt(b, i);
                if (cpA != cpB) {
                    return Integer.compare(cpA, cpB);
                }
                i += Character.charCount(cpA);
            }
        }
        return Integer.compare(lenA, lenB);
    }
}
