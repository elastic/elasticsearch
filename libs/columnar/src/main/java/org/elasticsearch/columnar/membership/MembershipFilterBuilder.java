/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.membership;

import org.apache.lucene.store.DataOutput;

import java.io.IOException;
import java.util.Arrays;

/**
 * Builds one split-block Bloom filter in a fixed number of bytes. A filter that takes more values than its capacity
 * is written with every bit set, which answers "maybe" to every probe: it stays correct and costs one bucket read.
 */
public final class MembershipFilterBuilder {

    /** The bytes of one bucket, which is what a filter is a whole number of. */
    public static final int BUCKET_BYTES = SplitBlock.BUCKET_BYTES;

    /** The most bytes a filter takes. */
    public static final int MAX_FILTER_BYTES = 1 << 20;

    private final int[] words;
    private final int buckets;
    private final long capacity;
    private long added;

    /** The bytes a filter takes for {@code capacity} values at {@code bitsPerValue} bits each: whole buckets, at least one. */
    public static int filterBytes(long capacity, int bitsPerValue) {
        return filterBytes(capacity, bitsPerValue, MAX_FILTER_BYTES);
    }

    /** As {@link #filterBytes(long, int)}, but a filter takes up to {@code maxBytes} bytes, rounded down to whole buckets. */
    public static int filterBytes(long capacity, int bitsPerValue, int maxBytes) {
        if (capacity < 0 || bitsPerValue < 1) {
            throw new IllegalArgumentException("capacity [" + capacity + "] and bits per value [" + bitsPerValue + "] must be positive");
        }
        final long bits = capacity * bitsPerValue;
        final long buckets = Math.max(1, (bits + SplitBlock.BUCKET_BITS - 1) / SplitBlock.BUCKET_BITS);
        return (int) Math.min(buckets * SplitBlock.BUCKET_BYTES, (long) maxBytes / SplitBlock.BUCKET_BYTES * SplitBlock.BUCKET_BYTES);
    }

    /** A builder of filters of {@code filterBytes} bytes, a multiple of the bucket size, that holds {@code capacity} values. */
    public MembershipFilterBuilder(int filterBytes, long capacity) {
        if (filterBytes <= 0 || filterBytes % SplitBlock.BUCKET_BYTES != 0) {
            throw new IllegalArgumentException(
                "a filter takes whole buckets of [" + SplitBlock.BUCKET_BYTES + "] bytes, got " + filterBytes
            );
        }
        this.words = new int[filterBytes / Integer.BYTES];
        this.buckets = filterBytes / SplitBlock.BUCKET_BYTES;
        this.capacity = capacity;
    }

    public int filterBytes() {
        return words.length * Integer.BYTES;
    }

    /** Empties the filter for the next entry. */
    public void reset() {
        Arrays.fill(words, 0);
        added = 0;
    }

    public void add(long hash) {
        if (++added > capacity) {
            return;
        }
        final int base = SplitBlock.bucket(hash, buckets) * SplitBlock.WORDS;
        for (int i = 0; i < SplitBlock.WORDS; i++) {
            words[base + i] |= SplitBlock.mask(hash, i);
        }
    }

    /** Whether the filter took more values than its capacity and so answers "maybe" to everything. */
    public boolean overflowed() {
        return added > capacity;
    }

    public void writeTo(DataOutput out) throws IOException {
        final int fill = overflowed() ? -1 : 0;
        for (int word : words) {
            out.writeInt(word | fill);
        }
    }
}
