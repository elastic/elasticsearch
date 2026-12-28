/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.Utf8KeyOrder;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;

/**
 * Pure planning helpers for parallel key-range listing: computes the warm-start longest common
 * prefix, chooses bounded stride-refined global split probes, widens per-position ASCII alphabets,
 * and interpolates contiguous mixed-radix slice boundaries.
 *
 * <p>Correctness never depends on probe accuracy or alphabet heuristics: emitted boundaries are
 * strictly ascending in {@link Utf8KeyOrder} starting after {@code lastWarmKey}, and callers
 * always append an unbounded upper tail {@code (lastBoundary, null)}.
 */
final class KeyRangeSplitter {

    static final int MAX_UPPER_ANCHOR_PROBES = 16;
    private static final int MAX_MIXED_RADIX_POSITIONS = 12;
    private static final BigInteger MIN_MIXED_RADIX_SPAN = BigInteger.valueOf(1_000_000L);
    private static final int MAX_PROBE_CHAR_EXCLUSIVE = 0x7E;

    private static final char[] DIGITS = range('0', '9');
    private static final char[] ALPHA_SENTINELS_ABOVE_DIGITS = { 'A', 'Z', 'a', 'c', 'f', 'm', 'z' };
    private static final char[] LOWER_HEX = concat(DIGITS, range('a', 'f'));
    private static final char[] UPPER_HEX = concat(DIGITS, range('A', 'F'));
    private static final char[] LOWER_ALPHA = range('a', 'z');
    private static final char[] UPPER_ALPHA = range('A', 'Z');
    private static final char[] ALNUM = concat(DIGITS, concat(UPPER_ALPHA, LOWER_ALPHA));

    private KeyRangeSplitter() {}

    /** Returns the bucket-relative object key for {@code path} (leading {@code /} removed). */
    static String rawKey(StoragePath path) {
        String raw = path.path();
        return raw.startsWith(StoragePath.PATH_SEPARATOR) ? raw.substring(1) : raw;
    }

    /** Returns the bucket-relative listing prefix matching {@code dir} + {@code namePrefix}. */
    static String listingKeyPrefix(StoragePath dir, String namePrefix) {
        String prefix = rawKey(dir);
        if (prefix.isEmpty() == false && prefix.endsWith(StoragePath.PATH_SEPARATOR) == false) {
            prefix += StoragePath.PATH_SEPARATOR;
        }
        return prefix + namePrefix;
    }

    /** Computes the longest common UTF-16 prefix length shared by {@code firstKey} and {@code lastKey}. */
    static int lcpLength(String firstKey, String lastKey) {
        int limit = Math.min(firstKey.length(), lastKey.length());
        int i = 0;
        while (i < limit && firstKey.charAt(i) == lastKey.charAt(i)) {
            i++;
        }
        return i;
    }

    /**
     * Collects candidate split positions in {@code [prefixLen, min(lcpEnd, lastKey.length() - 1)]}
     * where {@code lastKey.charAt(j) < 0x7E}. Non-ASCII characters (including UTF-16 surrogate
     * halves) and {@code >= 0x7E} are skipped so successor probes remain valid 7-bit ASCII.
     */
    static int[] candidatePositions(String lastKey, int prefixLen, int lcpEnd) {
        int maxPos = Math.min(lcpEnd, lastKey.length() - 1);
        int start = Math.max(0, prefixLen);
        if (start > maxPos) {
            return new int[0];
        }
        int[] buf = new int[maxPos - start + 1];
        int count = 0;
        for (int j = start; j <= maxPos; j++) {
            if (lastKey.charAt(j) < MAX_PROBE_CHAR_EXCLUSIVE) {
                buf[count++] = j;
            }
        }
        return count == buf.length ? buf : Arrays.copyOf(buf, count);
    }

    /**
     * Selects at most {@code budget} evenly spaced indices into an array of length {@code size},
     * always including {@code 0} (when {@code budget >= 2}) and {@code size - 1}.
     */
    static int[] strideSampleIndices(int size, int budget) {
        int clampedBudget = Math.max(1, budget);
        if (size <= clampedBudget) {
            int[] all = new int[size];
            for (int i = 0; i < size; i++) {
                all[i] = i;
            }
            return all;
        }
        if (clampedBudget == 1) {
            return new int[] { size - 1 };
        }
        int[] sampled = new int[clampedBudget];
        for (int k = 0; k < clampedBudget; k++) {
            sampled[k] = (int) (((long) k * (size - 1)) / (clampedBudget - 1));
        }
        return sampled;
    }

    /** Returns the exclusive probe bound {@code lastKey[0..j) + (char) (lastKey[j] + 1)}. */
    static String probeBoundAt(String lastKey, int j) {
        return lastKey.substring(0, j) + (char) (lastKey.charAt(j) + 1);
    }

    /**
     * Returns up to {@value #MAX_UPPER_ANCHOR_PROBES} ascending probe characters strictly greater
     * than {@code c0} from the widened alphabet class observed at {@code jStar}.
     */
    static char[] upperAnchorProbes(char c0, List<String> warmKeys, String prefix, int jStar) {
        BitSet observed = observedAsciiAt(warmKeys, prefix, jStar);
        observed.set(c0);
        char[] widened = widenAlphabet(observed);
        if (widened == DIGITS) {
            // When warm keys only show digits at jStar, append hex/alpha sentinels above '9'
            // within the same 16-probe round so UUID and alphanumeric keyspaces discover their
            // true upper bound in 1 RTT without wasting a second round.
            int digitsAbove = '9' - c0;
            char[] combined = new char[digitsAbove + ALPHA_SENTINELS_ABOVE_DIGITS.length];
            int idx = 0;
            for (char c = (char) (c0 + 1); c <= '9'; c++) {
                combined[idx++] = c;
            }
            System.arraycopy(ALPHA_SENTINELS_ABOVE_DIGITS, 0, combined, idx, ALPHA_SENTINELS_ABOVE_DIGITS.length);
            if (combined.length <= MAX_UPPER_ANCHOR_PROBES) {
                return combined;
            }
            int[] indices = strideSampleIndices(combined.length, MAX_UPPER_ANCHOR_PROBES);
            char[] probes = new char[indices.length];
            for (int i = 0; i < indices.length; i++) {
                probes[i] = combined[indices[i]];
            }
            return probes;
        }
        if (widened.length == 0 || widened[widened.length - 1] <= c0) {
            widened = range(c0, (char) (MAX_PROBE_CHAR_EXCLUSIVE - 1));
        }
        int firstAbove = -1;
        for (int i = 0; i < widened.length; i++) {
            if (widened[i] > c0) {
                firstAbove = i;
                break;
            }
        }
        if (firstAbove < 0) {
            return new char[0];
        }
        int available = widened.length - firstAbove;
        if (available <= MAX_UPPER_ANCHOR_PROBES) {
            return Arrays.copyOfRange(widened, firstAbove, widened.length);
        }
        int[] indices = strideSampleIndices(available, MAX_UPPER_ANCHOR_PROBES);
        char[] probes = new char[indices.length];
        for (int i = 0; i < indices.length; i++) {
            probes[i] = widened[firstAbove + indices[i]];
        }
        return probes;
    }

    /**
     * Computes strictly ascending interior split boundaries after {@code lastKey} across
     * {@code [c0, cMax]} at {@code jStar}. Uses per-position widened mixed-radix interpolation
     * across the shared ASCII prefix length {@code [jStar, minLen)} and falls back to
     * single-character tiling at {@code jStar} when only one ASCII position is available.
     */
    static List<String> buildBoundaries(
        String lastKey,
        String prefix,
        int jStar,
        char cMax,
        List<String> warmKeys,
        List<String> witnesses,
        int targetSlices
    ) {
        if (targetSlices <= 1 || jStar >= lastKey.length()) {
            return List.of();
        }
        char c0 = lastKey.charAt(jStar);
        List<String> matchingSamples = collectMatchingSamples(prefix, jStar, warmKeys, witnesses);
        int mixEnd = mixedRadixEnd(lastKey, jStar, matchingSamples);
        if (cMax <= c0 && mixEnd <= jStar + 1) {
            return List.of();
        }
        BitSet obsAtJ = observedAsciiAt(matchingSamples, prefix, jStar);
        obsAtJ.set(c0);
        if (cMax < MAX_PROBE_CHAR_EXCLUSIVE) {
            obsAtJ.set(cMax);
        }
        char[] baseJAlpha = restrictAlphabet(widenAlphabet(obsAtJ), c0, cMax);

        if (mixEnd > jStar && (cMax > c0 || mixEnd > jStar + 1)) {
            return buildMixedRadixBoundaries(lastKey, prefix, jStar, mixEnd, baseJAlpha, matchingSamples, targetSlices);
        }
        return buildSingleCharBoundaries(lastKey, prefix, baseJAlpha, targetSlices);
    }

    /** Extracts raw bucket-relative keys from {@code entries}. */
    static List<String> rawKeys(List<StorageEntry> entries) {
        List<String> keys = new ArrayList<>(entries.size());
        for (StorageEntry entry : entries) {
            keys.add(rawKey(entry.path()));
        }
        return keys;
    }

    /**
     * Computes a split midpoint strictly between {@code cur} (exclusive) and {@code hi} (exclusive
     * when non-null) at the first differing ASCII position. Returns {@code null} when no strictly
     * interior ASCII midpoint exists.
     */
    static String midpointBetween(String cur, String hi, String startAfter, int prefixLen) {
        String candidate = hi != null ? boundedMidpoint(cur, hi) : unboundedMidpoint(cur, startAfter, prefixLen);
        if (candidate == null) {
            return null;
        }
        if (Utf8KeyOrder.compare(candidate, cur) <= 0) {
            return null;
        }
        if (hi != null && Utf8KeyOrder.compare(candidate, hi) >= 0) {
            return null;
        }
        return candidate;
    }

    private static String boundedMidpoint(String cur, String hi) {
        int limit = Math.min(cur.length(), hi.length());
        int p = 0;
        while (p < limit && cur.charAt(p) == hi.charAt(p)) {
            p++;
        }
        if (p < cur.length() && p < hi.length()) {
            char cLo = cur.charAt(p);
            char cHi = hi.charAt(p);
            if (cLo < MAX_PROBE_CHAR_EXCLUSIVE && cHi <= MAX_PROBE_CHAR_EXCLUSIVE && cHi - cLo >= 2) {
                return cur.substring(0, p) + (char) (cLo + (cHi - cLo) / 2);
            }
            if (cLo < MAX_PROBE_CHAR_EXCLUSIVE && cHi - cLo == 1) {
                for (int q = p + 1; q < cur.length(); q++) {
                    char next = stepAsciiChar(cur.charAt(q));
                    if (next != 0) {
                        return cur.substring(0, q) + next;
                    }
                }
                return null;
            }
            return null;
        }
        if (p == cur.length() && hi.length() > p) {
            char cHi = hi.charAt(p);
            if (cHi > ' ' && cHi < MAX_PROBE_CHAR_EXCLUSIVE) {
                char mid = (char) (' ' + (cHi - ' ') / 2);
                if (mid < cHi) {
                    return cur + mid;
                }
            }
            if (cHi > 0x01 && cHi < MAX_PROBE_CHAR_EXCLUSIVE) {
                return cur + (char) (cHi - 1);
            }
        }
        return null;
    }

    private static String unboundedMidpoint(String cur, String startAfter, int prefixLen) {
        int start = Math.max(0, prefixLen);
        int limit = Math.min(cur.length(), startAfter.length());
        int diff = start;
        while (diff < limit && cur.charAt(diff) == startAfter.charAt(diff)) {
            diff++;
        }
        int lastDot = cur.lastIndexOf('.');
        int scanLimit = lastDot > diff ? lastDot : cur.length();
        // Step the most-significant non-saturated position within its character class (skipping any
        // file extension suffix) so tail splits divide the remaining keyspace instead of handing off.
        for (int q = diff; q < scanLimit; q++) {
            char next = stepWithinClass(cur.charAt(q));
            if (next != 0) {
                return cur.substring(0, q) + next;
            }
        }
        // All varying positions before the extension are saturated: carry into the preceding position.
        for (int q = diff - 1; q >= start; q--) {
            char next = stepWithinClass(cur.charAt(q));
            if (next != 0) {
                return cur.substring(0, q) + next;
            }
        }
        if (diff < cur.length()) {
            char next = stepAsciiChar(cur.charAt(diff));
            if (next != 0) {
                return cur.substring(0, diff) + next;
            }
        }
        return null;
    }

    private static char stepWithinClass(char c) {
        if (c >= '0' && c < '9') {
            return (char) (c + Math.max(1, ('9' - c + 1) / 2));
        }
        if (c >= 'a' && c < 'z') {
            return (char) (c + Math.max(1, ('z' - c + 1) / 2));
        }
        if (c >= 'A' && c < 'Z') {
            return (char) (c + Math.max(1, ('Z' - c + 1) / 2));
        }
        return 0;
    }

    private static char stepAsciiChar(char c) {
        if (c >= MAX_PROBE_CHAR_EXCLUSIVE) {
            return 0;
        }
        char inClass = stepWithinClass(c);
        return inClass != 0 ? inClass : (char) (c + 1);
    }

    static List<String> buildSingleCharBoundaries(String lastKey, String prefix, char[] alpha, int targetSlices) {
        if (alpha.length <= 1 || targetSlices <= 1) {
            return List.of();
        }
        List<String> boundaries = new ArrayList<>(Math.min(alpha.length - 1, targetSlices - 1));
        String prev = lastKey;
        if (alpha.length <= targetSlices) {
            // Emit every distinct character above alpha[0] instead of dropping entries to integer division.
            for (int idx = 1; idx < alpha.length; idx++) {
                String candidate = prefix + alpha[idx];
                if (Utf8KeyOrder.compare(candidate, prev) > 0) {
                    boundaries.add(candidate);
                    prev = candidate;
                }
            }
            return boundaries;
        }
        int maxIdx = alpha.length - 1;
        for (int s = 1; s < targetSlices; s++) {
            int idx = (int) (((long) s * maxIdx) / targetSlices);
            if (idx <= 0) {
                continue;
            }
            String candidate = prefix + alpha[idx];
            if (Utf8KeyOrder.compare(candidate, prev) > 0) {
                boundaries.add(candidate);
                prev = candidate;
            }
        }
        return boundaries;
    }

    private static List<String> buildMixedRadixBoundaries(
        String lastKey,
        String prefix,
        int jStar,
        int mixEnd,
        char[] alphaAtJ,
        List<String> matchingSamples,
        int targetSlices
    ) {
        List<char[]> alphabets = new ArrayList<>(mixEnd - jStar);
        alphabets.add(alphaAtJ);
        BigInteger totalRadix = BigInteger.valueOf(alphaAtJ.length);
        BigInteger minSpan = MIN_MIXED_RADIX_SPAN.max(BigInteger.valueOf((long) targetSlices * 64L));

        int hexCheckEnd = Math.min(mixEnd, jStar + 6);
        int hexContext = detectHexContext(alphaAtJ, matchingSamples, prefix, jStar, hexCheckEnd);

        for (int p = jStar + 1; p < mixEnd && totalRadix.compareTo(minSpan) < 0; p++) {
            BitSet obs = observedAsciiAt(matchingSamples, prefix, p);
            char lastCh = lastKey.charAt(p);
            if (lastCh >= MAX_PROBE_CHAR_EXCLUSIVE) {
                break;
            }
            obs.set(lastCh);
            char[] alpha;
            if (obs.cardinality() == 1 && isAsciiAlnum(lastCh) == false) {
                // Only freeze non-alphanumeric separators (e.g. '-', '_', '/', '.') to radix 1;
                // alphanumeric positions often appear constant on warm keys + MaxKeys=1 probes.
                alpha = new char[] { lastCh };
            } else {
                alpha = widenAlphabet(obs);
                if (hexContext > 0 && alpha == DIGITS) {
                    alpha = LOWER_HEX;
                } else if (hexContext < 0 && alpha == DIGITS) {
                    alpha = UPPER_HEX;
                }
            }
            if (alpha.length == 0) {
                break;
            }
            alphabets.add(alpha);
            totalRadix = totalRadix.multiply(BigInteger.valueOf(alpha.length));
        }

        int width = alphabets.size();
        BigInteger loVal = BigInteger.ZERO;
        BigInteger hiVal = BigInteger.ZERO;
        for (int d = 0; d < width; d++) {
            char[] alpha = alphabets.get(d);
            BigInteger radix = BigInteger.valueOf(alpha.length);
            int loDigit = floorIndex(alpha, lastKey.charAt(jStar + d));
            loVal = loVal.multiply(radix).add(BigInteger.valueOf(loDigit));
            hiVal = hiVal.multiply(radix).add(BigInteger.valueOf(alpha.length - 1));
        }

        BigInteger span = hiVal.subtract(loVal);
        if (span.signum() <= 0) {
            return List.of();
        }

        BigInteger divisor = BigInteger.valueOf(targetSlices);
        List<String> boundaries = new ArrayList<>(targetSlices - 1);
        String prev = lastKey;
        char[] decoded = new char[width];
        for (int s = 1; s < targetSlices; s++) {
            BigInteger val = loVal.add(span.multiply(BigInteger.valueOf(s)).divide(divisor));
            BigInteger rem = val;
            for (int d = width - 1; d >= 0; d--) {
                char[] alpha = alphabets.get(d);
                BigInteger[] divRem = rem.divideAndRemainder(BigInteger.valueOf(alpha.length));
                decoded[d] = alpha[divRem[1].intValue()];
                rem = divRem[0];
            }
            String candidate = prefix + new String(decoded);
            if (Utf8KeyOrder.compare(candidate, prev) > 0) {
                boundaries.add(candidate);
                prev = candidate;
            }
        }
        return boundaries;
    }

    private static List<String> collectMatchingSamples(String prefix, int jStar, List<String> warmKeys, List<String> witnesses) {
        List<String> result = new ArrayList<>(warmKeys.size() + witnesses.size());
        for (String key : warmKeys) {
            if (key.length() > jStar && key.startsWith(prefix)) {
                result.add(key);
            }
        }
        for (String key : witnesses) {
            if (key.length() > jStar && key.startsWith(prefix)) {
                result.add(key);
            }
        }
        return result;
    }

    private static int mixedRadixEnd(String lastKey, int jStar, List<String> matchingSamples) {
        int minLen = lastKey.length();
        for (String key : matchingSamples) {
            minLen = Math.min(minLen, key.length());
        }
        int limit = Math.min(minLen, jStar + MAX_MIXED_RADIX_POSITIONS);
        for (int p = jStar; p < limit; p++) {
            if (lastKey.charAt(p) >= MAX_PROBE_CHAR_EXCLUSIVE) {
                return p;
            }
        }
        return limit;
    }

    /**
     * Returns {@code 1} when observed characters across {@code alphaAtJ} and
     * {@code [jStar, hexCheckEnd)} contain digits plus lowercase hex letters (and no non-hex
     * letters), {@code -1} for uppercase hex, and {@code 0} otherwise.
     */
    private static int detectHexContext(char[] alphaAtJ, List<String> matchingSamples, String prefix, int jStar, int hexCheckEnd) {
        boolean hasDigit = false;
        boolean hasLowerHex = false;
        boolean hasUpperHex = false;
        boolean hasOtherAlpha = false;
        for (char c : alphaAtJ) {
            if (c >= '0' && c <= '9') {
                hasDigit = true;
            } else if (c >= 'a' && c <= 'f') {
                hasLowerHex = true;
            } else if (c >= 'A' && c <= 'F') {
                hasUpperHex = true;
            } else if ((c >= 'g' && c <= 'z') || (c >= 'G' && c <= 'Z')) {
                hasOtherAlpha = true;
            }
        }
        for (int p = jStar; p < hexCheckEnd && hasOtherAlpha == false; p++) {
            BitSet obs = observedAsciiAt(matchingSamples, prefix, p);
            for (int c = obs.nextSetBit(0); c >= 0; c = obs.nextSetBit(c + 1)) {
                if (c >= '0' && c <= '9') {
                    hasDigit = true;
                } else if (c >= 'a' && c <= 'f') {
                    hasLowerHex = true;
                } else if (c >= 'A' && c <= 'F') {
                    hasUpperHex = true;
                } else if ((c >= 'g' && c <= 'z') || (c >= 'G' && c <= 'Z')) {
                    hasOtherAlpha = true;
                    break;
                }
            }
        }
        if (hasDigit == false || hasOtherAlpha) {
            return 0;
        }
        if (hasLowerHex && hasUpperHex == false) {
            return 1;
        }
        if (hasUpperHex && hasLowerHex == false) {
            return -1;
        }
        return 0;
    }

    private static boolean isAsciiAlnum(char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    private static BitSet observedAsciiAt(List<String> keys, String prefix, int pos) {
        BitSet observed = new BitSet(MAX_PROBE_CHAR_EXCLUSIVE);
        for (String key : keys) {
            if (key.length() > pos && key.startsWith(prefix)) {
                char c = key.charAt(pos);
                if (c < MAX_PROBE_CHAR_EXCLUSIVE) {
                    observed.set(c);
                }
            }
        }
        return observed;
    }

    static char[] widenAlphabet(BitSet observed) {
        if (observed.isEmpty()) {
            return new char[0];
        }
        boolean allDigits = true;
        boolean allLowerHex = true;
        boolean allUpperHex = true;
        boolean allLowerAlpha = true;
        boolean allUpperAlpha = true;
        boolean allAlnum = true;
        int min = observed.nextSetBit(0);
        int max = min;
        for (int c = min; c >= 0; c = observed.nextSetBit(c + 1)) {
            max = c;
            boolean isDigit = c >= '0' && c <= '9';
            boolean isLower = c >= 'a' && c <= 'z';
            boolean isUpper = c >= 'A' && c <= 'Z';
            if (isDigit == false) {
                allDigits = false;
            }
            if (isDigit == false && (c < 'a' || c > 'f')) {
                allLowerHex = false;
            }
            if (isDigit == false && (c < 'A' || c > 'F')) {
                allUpperHex = false;
            }
            if (isLower == false) {
                allLowerAlpha = false;
            }
            if (isUpper == false) {
                allUpperAlpha = false;
            }
            if (isDigit == false && isLower == false && isUpper == false) {
                allAlnum = false;
            }
        }
        if (allDigits) {
            return DIGITS;
        }
        if (allLowerHex) {
            return LOWER_HEX;
        }
        if (allUpperHex) {
            return UPPER_HEX;
        }
        if (allLowerAlpha) {
            return LOWER_ALPHA;
        }
        if (allUpperAlpha) {
            return UPPER_ALPHA;
        }
        if (allAlnum) {
            return ALNUM;
        }
        return range((char) min, (char) Math.min(max, MAX_PROBE_CHAR_EXCLUSIVE - 1));
    }

    private static char[] restrictAlphabet(char[] alphabet, char lo, char hi) {
        char effectiveHi = hi < lo ? lo : hi;
        char[] buf = new char[alphabet.length + 2];
        int count = 0;
        boolean sawLo = false;
        boolean sawHi = false;
        for (char c : alphabet) {
            if (c < lo) {
                continue;
            }
            if (c > effectiveHi) {
                break;
            }
            if (c == lo) {
                sawLo = true;
            }
            if (c == effectiveHi) {
                sawHi = true;
            }
            buf[count++] = c;
        }
        if (sawLo == false) {
            System.arraycopy(buf, 0, buf, 1, count);
            buf[0] = lo;
            count++;
        }
        if (sawHi == false && effectiveHi > lo) {
            buf[count++] = effectiveHi;
        }
        return count == buf.length ? buf : Arrays.copyOf(buf, count);
    }

    private static int floorIndex(char[] sorted, char target) {
        int idx = Arrays.binarySearch(sorted, target);
        if (idx >= 0) {
            return idx;
        }
        int insertion = -idx - 1;
        return Math.max(0, insertion - 1);
    }

    private static char[] range(char fromInclusive, char toInclusive) {
        int len = toInclusive - fromInclusive + 1;
        char[] out = new char[len];
        for (int i = 0; i < len; i++) {
            out[i] = (char) (fromInclusive + i);
        }
        return out;
    }

    private static char[] concat(char[] a, char[] b) {
        char[] out = new char[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }
}
