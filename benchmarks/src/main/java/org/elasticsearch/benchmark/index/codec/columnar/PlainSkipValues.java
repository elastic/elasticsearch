/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.util.BytesRef;

import java.util.Arrays;
import java.util.Locale;
import java.util.Random;

/** How the values of a column are ordered, in the benchmarks that write or merge it. None is sorted as a whole. */
public enum PlainSkipValues {

    /** Every value is unrelated to its neighbours, so no chunk can be ruled out. */
    RANDOM,
    /** Runs of documents share a narrow range of values. */
    CLUSTERED,
    /** Batches that are each sorted and each cover the whole range of values. */
    SORTED_BATCHES,
    /** Values that drift upwards with noise as wide as half the range, so ranges of chunks overlap partly. */
    OVERLAPPING,
    /** {@link #CLUSTERED} behind a prefix longer than the part of a value that bounds can share. */
    LONG_PREFIX;

    private static final int RUN_LENGTH = 20_000;
    private static final int BATCH_LENGTH = 10_000;
    private static final String PREFIX = "p".repeat(300);

    BytesRef[] generate(int count, long seed) {
        final Random random = new Random(seed);
        final long[] numbers = new long[count];
        for (int doc = 0; doc < count; doc++) {
            numbers[doc] = switch (this) {
                case RANDOM, SORTED_BATCHES -> random.nextInt(count);
                case OVERLAPPING -> doc + random.nextInt(Math.max(1, count / 2));
                case CLUSTERED, LONG_PREFIX -> Math.floorMod(doc / RUN_LENGTH * 7919, 50_000) + random.nextInt(8);
            };
        }
        if (this == SORTED_BATCHES) {
            for (int from = 0; from < count; from += BATCH_LENGTH) {
                Arrays.sort(numbers, from, Math.min(count, from + BATCH_LENGTH));
            }
        }
        final String prefix = this == LONG_PREFIX ? PREFIX : "";
        final BytesRef[] values = new BytesRef[count];
        for (int doc = 0; doc < count; doc++) {
            values[doc] = new BytesRef(prefix + String.format(Locale.ROOT, "%012d", numbers[doc]));
        }
        return values;
    }
}
