/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.common.util.ByteUtils;

import java.nio.charset.StandardCharsets;

/**
 * Computes a template id exactly as {@code pattern_text} does: MurmurHash3 x64-128 with seed 0 over the template's UTF-8 bytes,
 * the first 64 bits written little-endian and encoded as unpadded base64url, which gives {@link #LENGTH} ASCII characters.
 *
 * <p>The id is meant to be computed once, where the message is parsed (for example in an OpenTelemetry processor), and stored
 * as is by Elasticsearch, so both sides must agree byte for byte. An instance reuses its buffers and is not thread-safe.
 */
public final class TemplateId {

    /** The number of characters in an id: 8 bytes in unpadded base64. */
    public static final int LENGTH = 11;

    private final MurmurHash3.Hash128 hash = new MurmurHash3.Hash128();
    private final byte[] h1Bytes = new byte[8];
    private final byte[] id = new byte[LENGTH];

    /**
     * Computes the id of the template held in {@code utf8[offset, offset + length)}. The result is available through
     * {@link #h1()}, {@link #bytes()} and {@link #asString()} until the next call.
     */
    public void compute(byte[] utf8, int offset, int length) {
        MurmurHash3.hash128(utf8, offset, length, 0, hash);
        ByteUtils.writeLongLE(hash.h1, h1Bytes, 0);
        Strings.BASE_64_NO_PADDING_URL_ENCODER.encode(h1Bytes, id);
    }

    /** The first 64 bits of the hash, from which the id is encoded. */
    public long h1() {
        return hash.h1;
    }

    /** The id as {@link #LENGTH} ASCII bytes, in a buffer that the next {@link #compute} call overwrites. */
    public byte[] bytes() {
        return id;
    }

    public String asString() {
        return new String(id, StandardCharsets.ISO_8859_1);
    }

    /** The id of a template given as a string; allocates, so it is meant for tests and reference checks. */
    public static String of(String template) {
        byte[] utf8 = template.getBytes(StandardCharsets.UTF_8);
        TemplateId templateId = new TemplateId();
        templateId.compute(utf8, 0, utf8.length);
        return templateId.asString();
    }
}
