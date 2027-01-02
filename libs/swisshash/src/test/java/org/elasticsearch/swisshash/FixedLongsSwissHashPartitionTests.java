/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.swisshash;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class FixedLongsSwissHashPartitionTests extends ESTestCase {

    private static final PartitionedHashTable.PartitionSplitter NOOP_SPLITTER = new PartitionedHashTable.PartitionSplitter() {
        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {}

        @Override
        public void release(CircuitBreaker breaker) {}
    };

    public void testSplitAndCombineAcrossWordCountsAndNullModes() {
        for (int wordCount : new int[] { 1, 2, 4, 8 }) {
            for (boolean withNulls : new boolean[] { false, true }) {
                final boolean useLongNulls = wordCount > 4;
                final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(64));
                try (
                    FixedLongsSwissHash src1 = new FixedLongsSwissHash(
                        PageCacheRecycler.NON_RECYCLING_INSTANCE,
                        breaker,
                        wordCount,
                        useLongNulls
                    );
                    FixedLongsSwissHash src2 = new FixedLongsSwissHash(
                        PageCacheRecycler.NON_RECYCLING_INSTANCE,
                        breaker,
                        wordCount,
                        useLongNulls
                    );
                    FixedLongsSwissHash dst = new FixedLongsSwissHash(
                        PageCacheRecycler.NON_RECYCLING_INSTANCE,
                        breaker,
                        wordCount,
                        useLongNulls
                    )
                ) {
                    final long[] key = new long[wordCount];
                    final Map<String, Integer> distinct = new HashMap<>();
                    for (int i = 0; i < 3_000; i++) {
                        for (int w = 0; w < wordCount; w++) {
                            key[w] = (i * 17L + w * 31L) % 900;
                        }
                        final long nm = withNulls && i % 7 == 0 ? (useLongNulls ? 1L << 50 : 1L << 3) : 0L;
                        src1.add(key, 0, nm);
                        distinct.put(keyToken(key, nm), 1);
                        if (i % 2 == 0) {
                            src2.add(key, 0, nm);
                        } else {
                            key[0] += 10_000L;
                            src2.add(key, 0, nm);
                            distinct.put(keyToken(key, nm), 1);
                        }
                    }

                    final PartitionedHashTable.PartitionedHashKeys p1 = src1.splitPartition(breaker, NOOP_SPLITTER);
                    final PartitionedHashTable.PartitionedHashKeys p2 = src2.splitPartition(breaker, NOOP_SPLITTER);
                    int mergedTotal = 0;
                    try {
                        for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                            dst.clear();
                            final int c1 = p1.keysInPartition(p);
                            final int c2 = p2.keysInPartition(p);
                            if (c1 > 0) {
                                final int[] ids1 = new int[c1];
                                assertThat(dst.combinePartition(p1, p, ids1), is(true));
                                p1.releasePartition(breaker, p);
                                assertThat(p1.keysInPartition(p), equalTo(c1));
                            }
                            if (c2 > 0) {
                                final int[] ids2 = new int[c2];
                                // the second source comes back from its encoding, as a spilled partition does
                                final int partition = p;
                                final PartitionedHashTable.PartitionedHashKeys restored = PartitionedHashTestCase.roundTrip(
                                    p2,
                                    p,
                                    in -> FixedLongsSwissHash.readPartitionKeys(in, partition, breaker)
                                );
                                p2.releasePartition(breaker, p);
                                dst.combinePartition(restored, p, ids2);
                                restored.releaseAll(breaker);
                                assertThat(p2.keysInPartition(p), equalTo(c2));
                            }
                            mergedTotal += Math.toIntExact(dst.size());
                        }
                    } finally {
                        p1.releaseAll(breaker);
                        p2.releaseAll(breaker);
                    }
                    assertThat("wordCount=" + wordCount + " withNulls=" + withNulls, mergedTotal, equalTo(distinct.size()));
                }
                assertThat("breaker leaked for wordCount=" + wordCount, breaker.getUsed(), equalTo(0L));
            }
        }
    }

    public void testPartialCombineAndReleaseAllBreakerZero() {
        final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(64));
        try (FixedLongsSwissHash src = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker, 2, false)) {
            for (int i = 0; i < 1_000; i++) {
                src.add2(i, i * 3L, 0L);
            }
            final PartitionedHashTable.PartitionedHashKeys part = src.splitPartition(breaker, NOOP_SPLITTER);
            try (FixedLongsSwissHash dst = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker, 2, false)) {
                for (int p = 0; p < 10; p++) {
                    final int c = part.keysInPartition(p);
                    if (c > 0) {
                        dst.combinePartition(part, p, new int[c]);
                        part.releasePartition(breaker, p);
                    }
                }
            } finally {
                part.releaseAll(breaker);
                // Idempotent double release.
                part.releaseAll(breaker);
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testSplitFailureReleasesTempAndPartialPartitions() {
        final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(4));
        try (FixedLongsSwissHash src = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker, 2, false)) {
            for (int i = 0; i < 5_000; i++) {
                src.add2(i, i * 7L, 0L);
            }
            final long usedBefore = breaker.getUsed();
            // Create a tight breaker just for splitPartition so temp/partition reservation fails cleanly.
            final LimitedBreaker splitBreaker = new LimitedBreaker(
                CircuitBreaker.REQUEST,
                ByteSizeValue.ofBytes(usedBefore > 0 ? 50_000 : 1)
            );
            expectThrows(CircuitBreakingException.class, () -> src.splitPartition(splitBreaker, NOOP_SPLITTER));
            assertThat(splitBreaker.getUsed(), equalTo(0L));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private static String keyToken(long[] key, long nullMask) {
        final StringBuilder sb = new StringBuilder();
        sb.append(nullMask);
        for (long w : key) {
            sb.append(':').append(w);
        }
        return sb.toString();
    }
}
