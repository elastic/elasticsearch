/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;

import java.util.Arrays;

/**
 * Strict RFC 4648 §4 decoding of the base64 strings of a pre-parsed value: the standard alphabet only, the length a multiple of
 * four, {@code =} only as trailing padding, and zero padding bits, so each byte sequence has exactly one accepted encoding. The
 * decoded bytes go to a buffer that is reused across calls, so an instance is not thread-safe.
 */
final class StrictBase64 {

    private static final byte[] BASE64_VALUES = new byte[256];
    static {
        Arrays.fill(BASE64_VALUES, (byte) -1);
        String alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        for (int i = 0; i < alphabet.length(); i++) {
            BASE64_VALUES[alphabet.charAt(i)] = (byte) i;
        }
    }

    private final String key;
    private byte[] bytes = new byte[64];
    private int length;

    /**
     * @param key the name of the decoded key, for error messages
     */
    StrictBase64(String key) {
        this.key = key;
    }

    /** The bytes of the last {@link #decode}; only the first {@link #length()} are valid. */
    byte[] bytes() {
        return bytes;
    }

    /** The number of bytes the last {@link #decode} produced. */
    int length() {
        return length;
    }

    /**
     * @throws IllegalArgumentException when {@code base64} is not valid padded base64
     */
    void decode(BytesRef base64) {
        length = 0;
        final int srcLength = base64.length;
        if (srcLength % 4 != 0) {
            throw invalid();
        }
        final int maxLength = srcLength / 4 * 3;
        if (bytes.length < maxLength) {
            bytes = new byte[ArrayUtil.oversize(maxLength, Byte.BYTES)];
        }
        final byte[] src = base64.bytes;
        final int end = base64.offset + srcLength;
        for (int i = base64.offset; i < end; i += 4) {
            final boolean last = i + 4 == end;
            final int v0 = BASE64_VALUES[src[i] & 0xFF];
            final int v1 = BASE64_VALUES[src[i + 1] & 0xFF];
            if (v0 < 0 || v1 < 0) {
                throw invalid();
            }
            bytes[length++] = (byte) (v0 << 2 | v1 >> 4);
            if (last && src[i + 2] == '=') {
                if (src[i + 3] != '=' || (v1 & 0x0F) != 0) {
                    throw invalid();
                }
                return;
            }
            final int v2 = BASE64_VALUES[src[i + 2] & 0xFF];
            if (v2 < 0) {
                throw invalid();
            }
            bytes[length++] = (byte) (v1 << 4 | v2 >> 2);
            if (last && src[i + 3] == '=') {
                if ((v2 & 0x03) != 0) {
                    throw invalid();
                }
                return;
            }
            final int v3 = BASE64_VALUES[src[i + 3] & 0xFF];
            if (v3 < 0) {
                throw invalid();
            }
            bytes[length++] = (byte) (v2 << 6 | v3);
        }
    }

    private IllegalArgumentException invalid() {
        return new IllegalArgumentException("[" + key + "] is not valid padded base64");
    }
}
