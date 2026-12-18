/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.membership;

/**
 * The geometry of a split-block Bloom filter, as Parquet defines it: a filter is a list of 256-bit buckets, a value
 * sets one bit in each of the eight 32-bit words of one bucket, and a probe reads one bucket. Stored words are
 * little-endian.
 */
final class SplitBlock {

    static final int WORDS = 8;
    static final int BUCKET_BYTES = WORDS * Integer.BYTES;
    static final int BUCKET_BITS = BUCKET_BYTES * Byte.SIZE;

    private static final int[] SALT = { 0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31 };

    private SplitBlock() {}

    /** The bucket of {@code hash} in a filter of {@code buckets} buckets. */
    static int bucket(long hash, int buckets) {
        return (int) (((hash >>> 32) * buckets) >>> 32);
    }

    /** The bits {@code hash} sets in word {@code word} of its bucket. */
    static int mask(long hash, int word) {
        return 1 << (((int) hash * SALT[word]) >>> 27);
    }
}
