/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.membership;

import org.apache.lucene.store.RandomAccessInput;

import java.io.IOException;

/**
 * The hashes of the values a query looks for, with the bits each sets worked out once so that a probe of many
 * filters does no more than read a bucket and compare.
 */
public final class MembershipProbe {

    private final long[] hashes;
    private final int[] masks;

    private MembershipProbe(long[] hashes) {
        this.hashes = hashes;
        this.masks = new int[hashes.length * SplitBlock.WORDS];
        for (int h = 0; h < hashes.length; h++) {
            for (int w = 0; w < SplitBlock.WORDS; w++) {
                masks[h * SplitBlock.WORDS + w] = SplitBlock.mask(hashes[h], w);
            }
        }
    }

    /** A probe for any of {@code hashes}, which are not copied and must not change. */
    public static MembershipProbe of(long... hashes) {
        if (hashes.length == 0) {
            throw new IllegalArgumentException("a probe needs a value");
        }
        return new MembershipProbe(hashes);
    }

    public int size() {
        return hashes.length;
    }

    /**
     * Whether the filter of {@code filterBytes} bytes that starts at {@code offset} may hold any of the values. False
     * means that none of them was added.
     */
    public boolean mayContainAny(RandomAccessInput in, long offset, int filterBytes) throws IOException {
        final int buckets = filterBytes / SplitBlock.BUCKET_BYTES;
        for (int h = 0; h < hashes.length; h++) {
            if (mayContain(in, offset + (long) SplitBlock.bucket(hashes[h], buckets) * SplitBlock.BUCKET_BYTES, h)) {
                return true;
            }
        }
        return false;
    }

    private boolean mayContain(RandomAccessInput in, long bucketOffset, int h) throws IOException {
        final int base = h * SplitBlock.WORDS;
        for (int w = 0; w < SplitBlock.WORDS; w++) {
            if ((in.readInt(bucketOffset + (long) w * Integer.BYTES) & masks[base + w]) != masks[base + w]) {
                return false;
            }
        }
        return true;
    }
}
