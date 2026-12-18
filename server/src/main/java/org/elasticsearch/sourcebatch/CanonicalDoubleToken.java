/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

/**
 * Tells whether the text of a floating-point token is what {@link Double#toString(double)} renders for its value, so that
 * the encoders know if they have to keep the spelling.
 *
 * <p>Rendering every value is the dominant cost of that question, so most tokens are decided from their text alone:
 * <ul>
 *   <li>A token shaped differently from any rendering is not canonical. A rendering is {@code ddd.ddd} for
 *       {@code 1e-3 <= |v| < 1e7} and {@code d.dddE-n} otherwise, with no leading zero, no trailing zero but a single
 *       {@code .0}, and no {@code +} in the exponent.</li>
 *   <li>A token shaped like a rendering with at most 15 digits is canonical. Distinct decimals of up to 15 digits give
 *       distinct normal doubles, so no shorter decimal can give the same value.</li>
 * </ul>
 * Anything else renders the value and compares.
 */
public final class CanonicalDoubleToken {

    static final int CANONICAL = 1;
    static final int NOT_CANONICAL = 0;
    static final int UNKNOWN = -1;

    /** The most digits for which a decimal is the shortest one that reads back as its value. */
    private static final int MAX_EXACT_DIGITS = 15;
    /** Subnormals and values near the largest double give up the 15-digit guarantee, so they are rendered. */
    private static final double MIN_DECIDED = 1e-300;
    private static final double MAX_DECIDED = 1e300;

    private CanonicalDoubleToken() {}

    /**
     * Whether the {@code len} ASCII bytes of the token at {@code off} are exactly {@code Double.toString(value)}.
     * {@code value} must be the double that the token parses to. {@code buffer} is scratch for a rendering.
     */
    public static boolean isCanonical(byte[] token, int off, int len, double value, StringBuilder buffer) {
        int decided = decide(token, off, len, value);
        if (decided != UNKNOWN) {
            return decided == CANONICAL;
        }
        buffer.setLength(0);
        buffer.append(value);
        if (buffer.length() != len) {
            return false;
        }
        for (int i = 0; i < len; i++) {
            if (buffer.charAt(i) != (char) (token[off + i] & 0xFF)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code text} is short enough for its text to settle anything, which it is not once it has more than 15 digits.
     * Skips copying a long token to bytes only to render it; a long scientific token with few digits is rendered too.
     */
    public static boolean mayDecide(String text) {
        return text.length() <= MAX_EXACT_DIGITS + 1 + (text.startsWith("-") ? 1 : 0);
    }

    /** {@link #CANONICAL} or {@link #NOT_CANONICAL} when the text of the token settles it, else {@link #UNKNOWN}. */
    static int decide(byte[] b, int off, int len, double value) {
        if (len == 0 || Double.isNaN(value) || Double.isInfinite(value)) {
            return UNKNOWN;
        }
        int end = off + len;
        int i = off;
        if (b[i] == '-') {
            i++;
        }
        int intStart = i;
        while (i < end && isDigit(b[i])) {
            i++;
        }
        int intLen = i - intStart;
        if (i == end || b[i] != '.') {
            // A rendering always has a point
            return intLen == 0 ? UNKNOWN : NOT_CANONICAL;
        }
        i++;
        int fracStart = i;
        while (i < end && isDigit(b[i])) {
            i++;
        }
        int fracLen = i - fracStart;
        if (intLen == 0 || fracLen == 0) {
            return UNKNOWN;
        }
        boolean hasExponent = i < end;
        double abs = Math.abs(value);
        if (abs == 0) {
            boolean zero = hasExponent == false && intLen == 1 && fracLen == 1 && b[intStart] == '0' && b[fracStart] == '0';
            return zero ? CANONICAL : NOT_CANONICAL;
        }
        if (abs < MIN_DECIDED || abs > MAX_DECIDED) {
            return UNKNOWN;
        }
        boolean leadingZero = intLen > 1 && b[intStart] == '0';
        boolean trailingZero = fracLen > 1 && b[fracStart + fracLen - 1] == '0';
        if (leadingZero || trailingZero) {
            return NOT_CANONICAL;
        }
        if (abs >= 1e-3 && abs < 1e7) {
            if (hasExponent) {
                return NOT_CANONICAL;
            }
            return intLen + fracLen <= MAX_EXACT_DIGITS ? CANONICAL : UNKNOWN;
        }
        // Scientific: one nonzero digit, a point, the rest, an upper case E and a minus sign only if negative
        if (hasExponent == false || intLen != 1 || b[intStart] == '0' || b[i] != 'E') {
            return NOT_CANONICAL;
        }
        i++;
        if (i < end && b[i] == '-') {
            i++;
        }
        int exponentStart = i;
        while (i < end && isDigit(b[i])) {
            i++;
        }
        int exponentLen = i - exponentStart;
        if (exponentLen == 0) {
            return i < end && b[i] == '+' ? NOT_CANONICAL : UNKNOWN;
        }
        if (i != end) {
            return UNKNOWN;
        }
        if (b[exponentStart] == '0') {
            return NOT_CANONICAL;
        }
        if (exponentLen > 3) {
            return UNKNOWN;
        }
        return 1 + fracLen <= MAX_EXACT_DIGITS ? CANONICAL : UNKNOWN;
    }

    private static boolean isDigit(byte b) {
        return b >= '0' && b <= '9';
    }
}
