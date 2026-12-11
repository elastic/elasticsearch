/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;

import java.util.Arrays;
import java.util.SplittableRandom;

/**
 * Draws one value of each group of values offered to it, every value of a group with the same chance, without knowing
 * how many the group will hold. A fixed position would not do: the first value of a chunk is its smallest where values
 * arrive in sorted batches, and a chunk can close before any position chosen in advance.
 *
 * <p>The same sequence of calls always draws the same values.
 */
final class ProbeSampler {

    private final int maxBytes;
    private final SplittableRandom random = new SplittableRandom(0);
    private final BytesRefBuilder drawn = new BytesRefBuilder();
    private long offered;
    private long nextDrawn = 1;

    /** Keeps at most {@code maxBytes} of a drawn value. */
    ProbeSampler(int maxBytes) {
        this.maxBytes = maxBytes;
    }

    /** Offers a value of the current group. The bytes are copied if kept, so the caller may reuse them. */
    void offer(BytesRef value) {
        if (++offered == nextDrawn) {
            drawn.copyBytes(value.bytes, value.offset, Math.min(value.length, maxBytes));
            // NOTE: the n-th value replaces the kept one with probability 1/n. The chance that no value up to the j-th does
            // is offered/j, so the next one that does is drawn directly, with no random number for the values between.
            nextDrawn = (long) (offered / (1.0 - random.nextDouble())) + 1;
        }
    }

    /** Returns the value drawn from the current group, or null if it was offered none, and starts the next group. */
    byte[] take() {
        final byte[] value = offered == 0 ? null : Arrays.copyOf(drawn.bytes(), drawn.length());
        offered = 0;
        nextDrawn = 1;
        return value;
    }
}
