/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;

import java.util.Arrays;
import java.util.List;

/**
 * Immutable per-file object version column shared by compact {@link org.elasticsearch.xpack.esql.datasources.spi.FileList}
 * implementations. Packs 32-character ASCII hex MD5 ETags (quoted or unquoted) into 16 raw bytes plus a 1-byte tag,
 * keeping sparse exceptions for mixed-case hex and opaque spellings (multipart {@code "-N"}, weak tags, Azure
 * {@code 0x…}, GCS generations, base64, mismatched quotes, empty strings, and non-ASCII text).
 * <p>
 * Falls back to a raw ordinal {@code String[]} when opaque values dominate or the packed payload cannot fit.
 * {@link #version(int)} always reconstructs the exact original {@code String} contents without interning or caching.
 * <p>
 * Weight accounting policy: {@link #ramBytesUsed()} charges {@link RamUsageEstimator#sizeOf(String)} per ordinal
 * for retained raw/opaque strings. When multiple ordinals reference the same {@code String} instance, this is an
 * intentional conservative per-ordinal upper bound rather than deduplicated object-graph accounting.
 */
final class ListingVersions {

    static final int MD5_BYTES = 16;
    private static final int MD5_HEX_CHARS = MD5_BYTES * 2;
    private static final int MD5_QUOTED_CHARS = MD5_HEX_CHARS + 2;

    private static final byte TAG_NULL = 0;
    private static final byte TAG_OPAQUE = 1;
    private static final byte TAG_LOWER = 2;
    private static final byte TAG_LOWER_QUOTED = 3;
    private static final byte TAG_UPPER = 4;
    private static final byte TAG_UPPER_QUOTED = 5;
    private static final byte TAG_MIXED = 6;
    private static final byte TAG_MIXED_QUOTED = 7;

    private static final char[] LOWER_HEX = "0123456789abcdef".toCharArray();
    private static final char[] UPPER_HEX = "0123456789ABCDEF".toCharArray();

    private static final long SHALLOW_BYTES = RamUsageEstimator.shallowSizeOfInstance(ListingVersions.class);
    private static final long MAX_BYTE_ARRAY_LENGTH = Integer.MAX_VALUE - 8;

    @Nullable
    private final String[] raw;
    @Nullable
    private final byte[] tags;
    @Nullable
    private final byte[] payload;
    @Nullable
    private final int[] opaqueOrdinals;
    @Nullable
    private final String[] opaqueValues;
    @Nullable
    private final int[] mixedOrdinals;
    @Nullable
    private final int[] mixedMasks;
    private final long ramBytesUsed;

    private ListingVersions(String[] raw, long ramBytesUsed) {
        this.raw = raw;
        this.tags = null;
        this.payload = null;
        this.opaqueOrdinals = null;
        this.opaqueValues = null;
        this.mixedOrdinals = null;
        this.mixedMasks = null;
        this.ramBytesUsed = ramBytesUsed;
    }

    private ListingVersions(
        byte[] tags,
        byte[] payload,
        @Nullable int[] opaqueOrdinals,
        @Nullable String[] opaqueValues,
        @Nullable int[] mixedOrdinals,
        @Nullable int[] mixedMasks,
        long ramBytesUsed
    ) {
        this.raw = null;
        this.tags = tags;
        this.payload = payload;
        this.opaqueOrdinals = opaqueOrdinals;
        this.opaqueValues = opaqueValues;
        this.mixedOrdinals = mixedOrdinals;
        this.mixedMasks = mixedMasks;
        this.ramBytesUsed = ramBytesUsed;
    }

    /**
     * Builds an immutable {@link ListingVersions} from {@code files} in ordinal order, or returns {@code null}
     * when every file has a {@code null} version. Runs two passes (size/choose, then allocate/fill) so only the
     * winning representation is ever retained.
     */
    @Nullable
    static ListingVersions from(List<StorageEntry> files) {
        int n = files.size();
        if (n == 0) {
            return null;
        }
        boolean anyVersion = false;
        int opaqueCount = 0;
        int mixedCount = 0;
        long opaqueStringBytes = 0;
        long rawStringBytes = 0;
        for (int i = 0; i < n; i++) {
            String version = files.get(i).version();
            if (version == null) {
                continue;
            }
            anyVersion = true;
            long vBytes = RamUsageEstimator.sizeOf(version);
            rawStringBytes = Math.addExact(rawStringBytes, vBytes);
            byte tag = classify(version);
            if (tag == TAG_OPAQUE) {
                opaqueCount++;
                opaqueStringBytes = Math.addExact(opaqueStringBytes, vBytes);
            } else if (tag == TAG_MIXED || tag == TAG_MIXED_QUOTED) {
                mixedCount++;
            }
        }
        if (anyVersion == false) {
            return null;
        }

        long rawBytes = Math.addExact(Math.addExact(SHALLOW_BYTES, refArrayBytes(n)), rawStringBytes);
        boolean canPack = false;
        long packedBytes = Long.MAX_VALUE;
        int payloadLen = 0;
        try {
            payloadLen = Math.multiplyExact(n, MD5_BYTES);
            if (payloadLen <= MAX_BYTE_ARRAY_LENGTH) {
                long bytes = Math.addExact(SHALLOW_BYTES, byteArrayBytes(n));
                bytes = Math.addExact(bytes, byteArrayBytes(payloadLen));
                if (opaqueCount > 0) {
                    bytes = Math.addExact(bytes, intArrayBytes(opaqueCount));
                    bytes = Math.addExact(bytes, refArrayBytes(opaqueCount));
                    bytes = Math.addExact(bytes, opaqueStringBytes);
                }
                if (mixedCount > 0) {
                    bytes = Math.addExact(bytes, intArrayBytes(mixedCount));
                    bytes = Math.addExact(bytes, intArrayBytes(mixedCount));
                }
                packedBytes = bytes;
                canPack = true;
            }
        } catch (ArithmeticException ignored) {
            canPack = false;
        }

        if (canPack == false || packedBytes >= rawBytes) {
            String[] raw = new String[n];
            for (int i = 0; i < n; i++) {
                raw[i] = files.get(i).version();
            }
            return new ListingVersions(raw, rawBytes);
        }

        byte[] tags = new byte[n];
        byte[] payload = new byte[payloadLen];
        int[] opaqueOrdinals = opaqueCount > 0 ? new int[opaqueCount] : null;
        String[] opaqueValues = opaqueCount > 0 ? new String[opaqueCount] : null;
        int[] mixedOrdinals = mixedCount > 0 ? new int[mixedCount] : null;
        int[] mixedMasks = mixedCount > 0 ? new int[mixedCount] : null;
        int opaquePos = 0;
        int mixedPos = 0;

        for (int i = 0; i < n; i++) {
            String version = files.get(i).version();
            if (version == null) {
                tags[i] = TAG_NULL;
                continue;
            }
            byte tag = classify(version);
            tags[i] = tag;
            if (tag == TAG_OPAQUE) {
                opaqueOrdinals[opaquePos] = i;
                opaqueValues[opaquePos] = version;
                opaquePos++;
                continue;
            }
            int start = isQuotedTag(tag) ? 1 : 0;
            int mask = encodeMd5(version, start, payload, i * MD5_BYTES);
            if (tag == TAG_MIXED || tag == TAG_MIXED_QUOTED) {
                mixedOrdinals[mixedPos] = i;
                mixedMasks[mixedPos] = mask;
                mixedPos++;
            }
        }
        assert opaquePos == opaqueCount && mixedPos == mixedCount;
        return new ListingVersions(tags, payload, opaqueOrdinals, opaqueValues, mixedOrdinals, mixedMasks, packedBytes);
    }

    /** Returns the exact original version string for file ordinal {@code i}, or {@code null}. */
    @Nullable
    String version(int i) {
        if (raw != null) {
            return raw[i];
        }
        byte tag = tags[i];
        if (tag == TAG_NULL) {
            return null;
        }
        if (tag == TAG_OPAQUE) {
            int idx = Arrays.binarySearch(opaqueOrdinals, i);
            assert idx >= 0 : "missing opaque version for ordinal " + i;
            return opaqueValues[idx];
        }
        boolean quoted = isQuotedTag(tag);
        int base = i * MD5_BYTES;
        char[] chars = new char[quoted ? MD5_QUOTED_CHARS : MD5_HEX_CHARS];
        int pos = 0;
        if (quoted) {
            chars[pos++] = '"';
        }
        switch (tag) {
            case TAG_LOWER, TAG_LOWER_QUOTED -> decodeFixedCase(payload, base, chars, pos, LOWER_HEX);
            case TAG_UPPER, TAG_UPPER_QUOTED -> decodeFixedCase(payload, base, chars, pos, UPPER_HEX);
            case TAG_MIXED, TAG_MIXED_QUOTED -> {
                int idx = Arrays.binarySearch(mixedOrdinals, i);
                assert idx >= 0 : "missing mixed-case mask for ordinal " + i;
                decodeMixedCase(payload, base, chars, pos, mixedMasks[idx]);
            }
            default -> throw new AssertionError("unexpected version tag: " + tag);
        }
        if (quoted) {
            chars[MD5_QUOTED_CHARS - 1] = '"';
        }
        return new String(chars);
    }

    /**
     * Validates that every ordinal in this column reproduces {@code files.get(i).version()} exactly
     * without allocating temporary decoded {@code String} or {@code char[]} instances.
     */
    boolean matches(List<StorageEntry> files) {
        int n = files.size();
        if (raw != null) {
            if (raw.length != n) {
                return false;
            }
            for (int i = 0; i < n; i++) {
                String expected = files.get(i).version();
                String actual = raw[i];
                if (expected == null ? actual != null : expected.equals(actual) == false) {
                    return false;
                }
            }
            return true;
        }
        if (tags.length != n) {
            return false;
        }
        int opaquePos = 0;
        int mixedPos = 0;
        for (int i = 0; i < n; i++) {
            String expected = files.get(i).version();
            byte tag = tags[i];
            if (tag == TAG_NULL) {
                if (expected != null) {
                    return false;
                }
                continue;
            }
            if (expected == null) {
                return false;
            }
            if (tag == TAG_OPAQUE) {
                if (opaquePos >= opaqueOrdinals.length
                    || opaqueOrdinals[opaquePos] != i
                    || opaqueValues[opaquePos].equals(expected) == false) {
                    return false;
                }
                opaquePos++;
                continue;
            }
            boolean quoted = isQuotedTag(tag);
            int expectedLen = quoted ? MD5_QUOTED_CHARS : MD5_HEX_CHARS;
            if (expected.length() != expectedLen) {
                return false;
            }
            int pos = 0;
            if (quoted) {
                if (expected.charAt(0) != '"' || expected.charAt(MD5_QUOTED_CHARS - 1) != '"') {
                    return false;
                }
                pos = 1;
            }
            int base = i * MD5_BYTES;
            switch (tag) {
                case TAG_LOWER, TAG_LOWER_QUOTED -> {
                    if (matchesFixedCase(payload, base, expected, pos, LOWER_HEX) == false) {
                        return false;
                    }
                }
                case TAG_UPPER, TAG_UPPER_QUOTED -> {
                    if (matchesFixedCase(payload, base, expected, pos, UPPER_HEX) == false) {
                        return false;
                    }
                }
                case TAG_MIXED, TAG_MIXED_QUOTED -> {
                    if (mixedPos >= mixedOrdinals.length || mixedOrdinals[mixedPos] != i) {
                        return false;
                    }
                    if (matchesMixedCase(payload, base, expected, pos, mixedMasks[mixedPos]) == false) {
                        return false;
                    }
                    mixedPos++;
                }
                default -> throw new AssertionError("unexpected version tag: " + tag);
            }
        }
        int expectedOpaque = opaqueOrdinals != null ? opaqueOrdinals.length : 0;
        int expectedMixed = mixedOrdinals != null ? mixedOrdinals.length : 0;
        return opaquePos == expectedOpaque && mixedPos == expectedMixed;
    }

    /** Cached heap estimate including holder, retained arrays with headers, and per-ordinal opaque/raw strings. */
    long ramBytesUsed() {
        return ramBytesUsed;
    }

    /** Whether this instance uses the packed binary layout rather than the raw {@code String[]} fallback. */
    boolean isPacked() {
        return raw == null;
    }

    /** Whether sparse opaque exception arrays are retained. */
    boolean hasOpaqueExceptions() {
        return opaqueOrdinals != null;
    }

    /** Whether sparse mixed-case exception arrays are retained. */
    boolean hasMixedCaseExceptions() {
        return mixedOrdinals != null;
    }

    // Narrow package-private codec accessors (no mutable array references escape).

    int length() {
        return raw != null ? raw.length : tags.length;
    }

    @Nullable
    String rawAt(int i) {
        return raw[i];
    }

    byte tagAt(int i) {
        return tags[i];
    }

    void copyPayloadBytes(int ordinal, byte[] dst, int dstOffset) {
        System.arraycopy(payload, ordinal * MD5_BYTES, dst, dstOffset, MD5_BYTES);
    }

    int opaqueCount() {
        return opaqueOrdinals != null ? opaqueOrdinals.length : 0;
    }

    int opaqueOrdinalAt(int idx) {
        return opaqueOrdinals[idx];
    }

    String opaqueValueAt(int idx) {
        return opaqueValues[idx];
    }

    int mixedCount() {
        return mixedOrdinals != null ? mixedOrdinals.length : 0;
    }

    int mixedOrdinalAt(int idx) {
        return mixedOrdinals[idx];
    }

    int mixedMaskAt(int idx) {
        return mixedMasks[idx];
    }

    static ListingVersions fromRaw(String[] raw) {
        long stringBytes = 0;
        for (String v : raw) {
            if (v != null) {
                stringBytes = Math.addExact(stringBytes, RamUsageEstimator.sizeOf(v));
            }
        }
        long bytes = Math.addExact(Math.addExact(SHALLOW_BYTES, refArrayBytes(raw.length)), stringBytes);
        return new ListingVersions(raw, bytes);
    }

    static ListingVersions fromPacked(
        byte[] tags,
        byte[] payload,
        @Nullable int[] opaqueOrdinals,
        @Nullable String[] opaqueValues,
        @Nullable int[] mixedOrdinals,
        @Nullable int[] mixedMasks
    ) {
        long bytes = Math.addExact(SHALLOW_BYTES, byteArrayBytes(tags.length));
        bytes = Math.addExact(bytes, byteArrayBytes(payload.length));
        if (opaqueOrdinals != null) {
            bytes = Math.addExact(bytes, intArrayBytes(opaqueOrdinals.length));
            bytes = Math.addExact(bytes, refArrayBytes(opaqueValues.length));
            for (String v : opaqueValues) {
                bytes = Math.addExact(bytes, RamUsageEstimator.sizeOf(v));
            }
        }
        if (mixedOrdinals != null) {
            bytes = Math.addExact(bytes, intArrayBytes(mixedOrdinals.length));
            bytes = Math.addExact(bytes, intArrayBytes(mixedMasks.length));
        }
        return new ListingVersions(tags, payload, opaqueOrdinals, opaqueValues, mixedOrdinals, mixedMasks, bytes);
    }

    private static byte classify(String version) {
        int len = version.length();
        boolean quoted;
        int start;
        if (len == MD5_HEX_CHARS) {
            quoted = false;
            start = 0;
        } else if (len == MD5_QUOTED_CHARS && version.charAt(0) == '"' && version.charAt(MD5_QUOTED_CHARS - 1) == '"') {
            quoted = true;
            start = 1;
        } else {
            return TAG_OPAQUE;
        }
        boolean hasLower = false;
        boolean hasUpper = false;
        for (int j = 0; j < MD5_HEX_CHARS; j++) {
            char c = version.charAt(start + j);
            if (c >= '0' && c <= '9') {
                continue;
            }
            if (c >= 'a' && c <= 'f') {
                hasLower = true;
                continue;
            }
            if (c >= 'A' && c <= 'F') {
                hasUpper = true;
                continue;
            }
            return TAG_OPAQUE;
        }
        if (hasUpper == false) {
            return quoted ? TAG_LOWER_QUOTED : TAG_LOWER;
        }
        if (hasLower == false) {
            return quoted ? TAG_UPPER_QUOTED : TAG_UPPER;
        }
        return quoted ? TAG_MIXED_QUOTED : TAG_MIXED;
    }

    private static int encodeMd5(String version, int start, byte[] payload, int base) {
        int upperMask = 0;
        for (int b = 0; b < MD5_BYTES; b++) {
            int j0 = b * 2;
            char c0 = version.charAt(start + j0);
            char c1 = version.charAt(start + j0 + 1);
            int hi = asciiHexNibble(c0);
            int lo = asciiHexNibble(c1);
            if (c0 >= 'A' && c0 <= 'F') {
                upperMask |= 1 << j0;
            }
            if (c1 >= 'A' && c1 <= 'F') {
                upperMask |= 1 << (j0 + 1);
            }
            payload[base + b] = (byte) ((hi << 4) | lo);
        }
        return upperMask;
    }

    private static int asciiHexNibble(char c) {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'a' && c <= 'f') {
            return c - 'a' + 10;
        }
        if (c >= 'A' && c <= 'F') {
            return c - 'A' + 10;
        }
        throw new AssertionError("expected validated ASCII hex digit, got: " + (int) c);
    }

    private static void decodeFixedCase(byte[] payload, int base, char[] chars, int pos, char[] alphabet) {
        for (int b = 0; b < MD5_BYTES; b++) {
            int value = payload[base + b] & 0xFF;
            chars[pos++] = alphabet[value >>> 4];
            chars[pos++] = alphabet[value & 0x0F];
        }
    }

    private static void decodeMixedCase(byte[] payload, int base, char[] chars, int pos, int upperMask) {
        for (int b = 0; b < MD5_BYTES; b++) {
            int value = payload[base + b] & 0xFF;
            int j0 = b * 2;
            chars[pos++] = ((upperMask & (1 << j0)) != 0 ? UPPER_HEX : LOWER_HEX)[value >>> 4];
            chars[pos++] = ((upperMask & (1 << (j0 + 1))) != 0 ? UPPER_HEX : LOWER_HEX)[value & 0x0F];
        }
    }

    private static boolean matchesFixedCase(byte[] payload, int base, String expected, int pos, char[] alphabet) {
        for (int b = 0; b < MD5_BYTES; b++) {
            int value = payload[base + b] & 0xFF;
            if (expected.charAt(pos++) != alphabet[value >>> 4] || expected.charAt(pos++) != alphabet[value & 0x0F]) {
                return false;
            }
        }
        return true;
    }

    private static boolean matchesMixedCase(byte[] payload, int base, String expected, int pos, int upperMask) {
        for (int b = 0; b < MD5_BYTES; b++) {
            int value = payload[base + b] & 0xFF;
            int j0 = b * 2;
            char c0 = ((upperMask & (1 << j0)) != 0 ? UPPER_HEX : LOWER_HEX)[value >>> 4];
            char c1 = ((upperMask & (1 << (j0 + 1))) != 0 ? UPPER_HEX : LOWER_HEX)[value & 0x0F];
            if (expected.charAt(pos++) != c0 || expected.charAt(pos++) != c1) {
                return false;
            }
        }
        return true;
    }

    private static boolean isQuotedTag(byte tag) {
        return tag == TAG_LOWER_QUOTED || tag == TAG_UPPER_QUOTED || tag == TAG_MIXED_QUOTED;
    }

    private static long byteArrayBytes(long length) {
        return RamUsageEstimator.alignObjectSize(Math.addExact(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER, length));
    }

    private static long intArrayBytes(long length) {
        return RamUsageEstimator.alignObjectSize(
            Math.addExact(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER, Math.multiplyExact(length, Integer.BYTES))
        );
    }

    private static long refArrayBytes(long length) {
        return RamUsageEstimator.alignObjectSize(
            Math.addExact(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER, Math.multiplyExact(length, RamUsageEstimator.NUM_BYTES_OBJECT_REF))
        );
    }
}
