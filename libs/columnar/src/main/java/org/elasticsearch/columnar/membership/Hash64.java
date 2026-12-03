/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.membership;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.StringHelper;

/**
 * The 64-bit hashes a membership filter takes. They are on disk, so they are frozen: a change makes every
 * stored filter wrong. The high 32 bits pick a bucket and the low 32 bits pick the bits set in it.
 */
public final class Hash64 {

    static final int SEED_HIGH = 0x9747b28c;
    static final int SEED_LOW = 0x2c1a6f4d;

    private Hash64() {}

    /** Two seeded murmur3 hashes of the bytes, so one value gives 64 bits. */
    public static long ofBytes(BytesRef value) {
        final long high = StringHelper.murmurhash3_x86_32(value.bytes, value.offset, value.length, SEED_HIGH);
        final long low = StringHelper.murmurhash3_x86_32(value.bytes, value.offset, value.length, SEED_LOW);
        return (high << 32) | (low & 0xFFFFFFFFL);
    }

    /** The splitmix64 finalizer. */
    public static long ofLong(long value) {
        long z = value + 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }
}
