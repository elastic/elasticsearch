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
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;

public class FixedLongsSwissHashTests extends ESTestCase {

    private static final class WordKey {
        final long[] words;
        final long nullMask;

        WordKey(long[] words, long nullMask) {
            this.words = words.clone();
            this.nullMask = nullMask;
        }

        @Override
        public boolean equals(Object o) {
            if (o instanceof WordKey other) {
                if (nullMask != other.nullMask || words.length != other.words.length) {
                    return false;
                }
                for (int i = 0; i < words.length; i++) {
                    if (words[i] != other.words[i]) {
                        return false;
                    }
                }
                return true;
            }
            return false;
        }

        @Override
        public int hashCode() {
            int h = Long.hashCode(nullMask);
            for (long w : words) {
                h = 31 * h + Long.hashCode(w);
            }
            return h;
        }
    }

    public void testWordCountsRoundTripAndGrow() {
        for (int wordCount : new int[] { 1, 2, 3, 4, 8 }) {
            final boolean useLongNulls = wordCount > 4;
            final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(64));
            try (
                FixedLongsSwissHash hash = new FixedLongsSwissHash(
                    PageCacheRecycler.NON_RECYCLING_INSTANCE,
                    breaker,
                    wordCount,
                    useLongNulls,
                    128
                )
            ) {
                assertThat(hash.wordCount(), equalTo(wordCount));
                assertThat(hash.useLongNullMask(), equalTo(useLongNulls));
                final Map<WordKey, Integer> oracle = new HashMap<>();
                final long[] key = new long[wordCount];
                final long[] out = new long[wordCount];
                final int rows = 5_000;
                for (int i = 0; i < rows; i++) {
                    for (int w = 0; w < wordCount; w++) {
                        key[w] = random().nextInt(300) + (w == 0 ? random().nextInt(4) * 1000L : 0L);
                    }
                    final long nm = i > 50 && random().nextInt(5) == 0 ? (useLongNulls ? 1L << 40 : 1L << 2) : 0L;
                    if (nm != 0L) {
                        key[0] = 0L;
                    }
                    final WordKey wk = new WordKey(key, nm);
                    final int ret = hash.add(key, 0, nm);
                    final Integer prev = oracle.get(wk);
                    if (prev == null) {
                        assertThat(ret, greaterThan(-1));
                        oracle.put(wk, ret);
                    } else {
                        assertThat(ret, equalTo(-1 - prev));
                    }
                }
                assertThat(hash.size(), equalTo((long) oracle.size()));
                assertThat(hash.ramBytesUsed(), greaterThan(0L));

                for (Map.Entry<WordKey, Integer> e : oracle.entrySet()) {
                    final int id = e.getValue();
                    assertThat(hash.find(e.getKey().words, 0, e.getKey().nullMask), equalTo(id));
                    assertThat(
                        hash.findWithHash(
                            e.getKey().words,
                            0,
                            e.getKey().nullMask,
                            FixedLongsSwissHash.hash64(e.getKey().words, 0, wordCount, e.getKey().nullMask)
                        ),
                        equalTo(id)
                    );
                    hash.getKey(id, out, 0);
                    assertArrayEquals(e.getKey().words, out);
                    assertThat(hash.getNullMask(id), equalTo(e.getKey().nullMask));
                }

                // Clear resets state and releases lazy null pages.
                hash.clear();
                assertThat(hash.size(), equalTo(0L));
                assertThat(hash.seenNull(), is(false));
                assertThat(hash.find(key, 0, 0L), equalTo(-1));
            }
            assertThat("breaker leaked for wordCount=" + wordCount, breaker.getUsed(), equalTo(0L));
        }
    }

    public void testRawDoubleBitsDistinctZeroAndNan() {
        final double nan1 = Double.longBitsToDouble(0x7ff8_0000_0000_0001L);
        final double nan2 = Double.longBitsToDouble(0x7ff8_0000_0000_0002L);
        try (
            FixedLongsSwissHash hash = new FixedLongsSwissHash(
                PageCacheRecycler.NON_RECYCLING_INSTANCE,
                NoopCircuitBreaker.INSTANCE,
                2,
                false
            )
        ) {
            final int idPosZero = hash.add2(1L, Double.doubleToRawLongBits(0.0d), 0L);
            final int idNegZero = hash.add2(1L, Double.doubleToRawLongBits(-0.0d), 0L);
            final int idNan1 = hash.add2(1L, Double.doubleToRawLongBits(nan1), 0L);
            final int idNan2 = hash.add2(1L, Double.doubleToRawLongBits(nan2), 0L);
            assertThat(idPosZero, greaterThan(-1));
            assertThat(idNegZero, greaterThan(-1));
            assertThat(idNan1, greaterThan(-1));
            assertThat(idNan2, greaterThan(-1));
            assertThat(hash.size(), equalTo(4L));
            assertThat(hash.add2(1L, Double.doubleToRawLongBits(-0.0d), 0L), equalTo(-1 - idNegZero));
            assertThat(hash.add2(1L, Double.doubleToRawLongBits(nan2), 0L), equalTo(-1 - idNan2));
            assertThat(hash.find2(1L, Double.doubleToRawLongBits(0.0d), 0L), equalTo(idPosZero));
            assertThat(hash.find2(1L, Double.doubleToRawLongBits(-0.0d), 0L), equalTo(idNegZero));
        }
    }

    public void testSeenNullTransitionDoesNotBreakExistingZeroKey() {
        final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(16));
        try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker, 2, true)) {
            final int nonNullZero = hash.add2(0L, 0L, 0L);
            assertThat(hash.seenNull(), is(false));
            assertThat(hash.find2(0L, 0L, 1L), equalTo(-1));
            // Trigger lazy null tracking with a high-bit null mask (> 8 columns).
            final int nullId = hash.add2(0L, 0L, 1L << 45);
            assertThat(hash.seenNull(), is(true));
            assertThat(nullId, greaterThan(-1));
            assertThat(nullId, is(notEqualTo(nonNullZero)));
            assertThat(hash.find2(0L, 0L, 0L), equalTo(nonNullZero));
            assertThat(hash.find2(0L, 0L, 1L << 45), equalTo(nullId));
            assertThat(hash.add2(0L, 0L, 0L), equalTo(-1 - nonNullZero));
            assertThat(hash.getNullMask(nonNullZero), equalTo(0L));
            assertThat(hash.getNullMask(nullId), equalTo(1L << 45));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private static org.hamcrest.Matcher<Integer> notEqualTo(int value) {
        return org.hamcrest.Matchers.not(equalTo(value));
    }

    public void testBulkAdd2AndEnsureCapacity() {
        final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(64));
        try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker, 2, false, 128)) {
            hash.ensureCapacity(10_000);
            final int n = 2_000;
            final long[] w0s = new long[n];
            final long[] w1s = new long[n];
            final int[] ids = new int[n];
            for (int i = 0; i < n; i++) {
                w0s[i] = i % 700;
                w1s[i] = i % 100;
            }
            hash.bulkAdd2(w0s, w1s, ids, n);
            for (int i = 0; i < n; i++) {
                assertThat(hash.find2(w0s[i], w1s[i], 0L), equalTo(ids[i]));
            }
            final int firstSize = (int) hash.size();
            hash.bulkAdd2(w0s, w1s, ids, n);
            assertThat(hash.size(), equalTo((long) firstSize));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testBreakerZeroOnConstructorAndGrowFailure() {
        final LimitedBreaker tiny = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofBytes(64));
        expectThrows(
            CircuitBreakingException.class,
            () -> new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, tiny, 2, false)
        );
        assertThat(tiny.getUsed(), equalTo(0L));

        // Key-capacity failure leaves existing table consistent and breaker balanced on close.
        final LimitedBreaker limited = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofKb(64));
        try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, limited, 2, false)) {
            final int id0 = hash.add2(10L, 20L, 0L);
            assertThat(id0, equalTo(0));
            expectThrows(CircuitBreakingException.class, () -> hash.ensureCapacity(50_000));
            assertThat(hash.find2(10L, 20L, 0L), equalTo(0));
            assertThat(hash.size(), equalTo(1L));
            assertThat(hash.add2(10L, 20L, 0L), lessThan(0));
        }
        assertThat(limited.getUsed(), equalTo(0L));
    }

    public void testSmallCoreToBigCoreFailureRollsBack() {
        final FailingLabelBreaker breaker = new FailingLabelBreaker(ByteSizeValue.ofMb(16));
        try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker, 2, false)) {
            final int initialCount = 100;
            for (int i = 0; i < initialCount; i++) {
                assertThat(hash.add2(i, i * 3L, 0L), equalTo(i));
            }
            // Key pages fit inside the 16 MiB breaker; force the failure specifically on BigCore allocation.
            breaker.failOnLabel = "FixedLongsSwissHash#controlData";
            expectThrows(CircuitBreakingException.class, () -> hash.ensureCapacity(20_000));
            assertThat(breaker.trippedLabel, equalTo("FixedLongsSwissHash#controlData"));

            // Existing SmallCore entries remain intact and duplicates still hit.
            assertThat(hash.size(), equalTo((long) initialCount));
            for (int i = 0; i < initialCount; i++) {
                assertThat(hash.find2(i, i * 3L, 0L), equalTo(i));
                assertThat(hash.add2(i, i * 3L, 0L), lessThan(0));
            }

            // Clearing the fault lets the rolled-back tracking transition cleanly to BigCore.
            breaker.failOnLabel = null;
            hash.ensureCapacity(20_000);
            for (int i = 0; i < initialCount; i++) {
                assertThat(hash.find2(i, i * 3L, 0L), equalTo(i));
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testBigCoreGrowFailureRollsBack() {
        final FailingLabelBreaker breaker = new FailingLabelBreaker(ByteSizeValue.ofMb(16));
        try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker, 2, false)) {
            // Transition cleanly into BigCore first.
            final int initialCount = 5_000;
            hash.ensureCapacity(initialCount);
            for (int i = 0; i < initialCount; i++) {
                assertThat(hash.add2(i, i * 7L, 0L), equalTo(i));
            }
            // Pre-allocate key pages beyond the failing growth target so ensureKeyCapacity succeeds and BigCore.grow trips.
            breaker.failOnLabel = "FixedLongsSwissHash#controlData";
            expectThrows(CircuitBreakingException.class, () -> hash.ensureCapacity(100_000));
            assertThat(breaker.trippedLabel, equalTo("FixedLongsSwissHash#controlData"));

            // Existing BigCore entries remain intact and duplicates still hit.
            assertThat(hash.size(), equalTo((long) initialCount));
            for (int i = 0; i < initialCount; i++) {
                assertThat(hash.find2(i, i * 7L, 0L), equalTo(i));
            }
            assertThat(hash.add2(42L, 42L * 7L, 0L), lessThan(0));

            // Clearing the fault lets BigCore grow cleanly.
            breaker.failOnLabel = null;
            hash.ensureCapacity(100_000);
            for (int i = 0; i < initialCount; i++) {
                assertThat(hash.find2(i, i * 7L, 0L), equalTo(i));
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** Wraps {@link LimitedBreaker} to deterministically fail a single allocation label or enforce a lowered limit. */
    private static final class FailingLabelBreaker extends LimitedBreaker {
        String failOnLabel;
        String trippedLabel;
        long customLimit = Long.MAX_VALUE;

        FailingLabelBreaker(ByteSizeValue max) {
            super(CircuitBreaker.REQUEST, max);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (label != null && label.equals(failOnLabel)) {
                trippedLabel = label;
                throw new CircuitBreakingException("injected failure for " + label, bytes, 0L, Durability.TRANSIENT);
            }
            if (getUsed() + bytes > customLimit) {
                trippedLabel = label;
                throw new CircuitBreakingException("custom limit exceeded for " + label, bytes, customLimit, Durability.TRANSIENT);
            }
            super.addEstimateBytesAndMaybeBreak(bytes, label);
        }
    }

    public void testInvalidWordCountRejected() {
        for (int bad : List.of(0, -1, FixedLongsSwissHash.MAX_WORDS + 1)) {
            expectThrows(
                IllegalArgumentException.class,
                () -> new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, NoopCircuitBreaker.INSTANCE, bad, false)
            );
        }
    }

    public void testAllocatedPageTrackingAdvancesAndResetsOnClear() {
        for (boolean useLongNulls : new boolean[] { false, true }) {
            final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(16));
            try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker, 2, useLongNulls)) {
                assertThat(hash.allocatedKeyPages(), equalTo(1));
                assertThat(hash.allocatedNullPages(), equalTo(0));
                final int entries = FixedLongsSwissHash.ENTRIES_PER_PAGE * 3 + 5;
                final int expectedPages = 4;
                hash.ensureCapacity(entries);
                assertThat(hash.allocatedKeyPages(), equalTo(expectedPages));
                assertThat(hash.allocatedNullPages(), equalTo(0));
                hash.add2(1L, 2L, 1L);
                assertThat(hash.allocatedNullPages(), equalTo(1));
                for (int i = 0; i < entries; i++) {
                    hash.add2(i, i * 3L, 1L);
                }
                assertThat(hash.allocatedKeyPages(), equalTo(expectedPages));
                assertThat(hash.allocatedNullPages(), equalTo(expectedPages));
                hash.clear();
                assertThat(hash.allocatedKeyPages(), equalTo(1));
                assertThat(hash.allocatedNullPages(), equalTo(0));
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    public void testClearReleasesExtraKeyAndNullPagesAndIsReusable() {
        for (boolean useLongNulls : new boolean[] { false, true }) {
            final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(16));
            try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker, 2, useLongNulls)) {
                final long freshKeyPageBytes = hash.keyPagesUsedBytes();
                assertThat(hash.allocatedKeyPages(), equalTo(1));
                assertThat(hash.nullPagesUsedBytes(), equalTo(0L));

                // Fill across many key pages with null tracking enabled.
                final int many = FixedLongsSwissHash.ENTRIES_PER_PAGE * 8 + 13;
                for (int i = 0; i < many; i++) {
                    final long nm = (i % 5 == 0) ? (useLongNulls ? 1L << 40 : 1L << 2) : 0L;
                    hash.add2(i, i * 3L, nm);
                }
                assertThat(hash.allocatedKeyPages(), equalTo(9));
                assertThat(hash.allocatedNullPages(), equalTo(9));
                final long beforeClearBreaker = breaker.getUsed();
                final long expectedReleased = (hash.keyPagesUsedBytes() - freshKeyPageBytes) + hash.nullPagesUsedBytes();
                assertThat(expectedReleased, greaterThan(0L));

                // Clear drops extra key pages and all null pages, returning their exact breaker charge.
                hash.clear();
                assertThat(hash.size(), equalTo(0L));
                assertThat(hash.seenNull(), is(false));
                assertThat(hash.allocatedKeyPages(), equalTo(1));
                assertThat(hash.allocatedNullPages(), equalTo(0));
                assertThat(hash.keyPagesUsedBytes(), equalTo(freshKeyPageBytes));
                assertThat(hash.nullPagesUsedBytes(), equalTo(0L));
                assertThat(breaker.getUsed(), equalTo(beforeClearBreaker - expectedReleased));

                // Reusable after clear (both smaller and larger refills, with and without nulls).
                final int refill = FixedLongsSwissHash.ENTRIES_PER_PAGE * 2 + 7;
                for (int i = 0; i < refill; i++) {
                    final long nm = (i % 3 == 0) ? 1L : 0L;
                    assertThat(hash.add2(100_000L + i, i, nm), equalTo(i));
                }
                assertThat(hash.size(), equalTo((long) refill));
                assertThat(hash.find2(100_000L, 0L, 1L), equalTo(0));
                assertThat(hash.find2(0L, 0L, 0L), equalTo(-1));
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    public void testBulkAddDefersGrowthOnExistingKeys() {
        // Fill 1,700 distinct keys into the 2,048-slot BigCore (nextGrowSize = 1,792).
        // A batch of 128 hits pushes size + length past 1,792, but must not grow or trip the breaker.
        final int initialKeys = 1_700;
        final int batch = 128;

        // 1. bulkAdd2 non-null hits at exact near-threshold breaker limit.
        final FailingLabelBreaker tight2 = new FailingLabelBreaker(ByteSizeValue.ofMb(16));
        try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, tight2, 2, false)) {
            for (int i = 0; i < initialKeys; i++) {
                assertThat(hash.add2(i, i * 11L, 0L), equalTo(i));
            }
            final long beforeBreaker = tight2.getUsed();
            final int beforeCapacity = hash.status().capacity();
            assertThat(beforeCapacity, equalTo(2048));
            tight2.customLimit = beforeBreaker;

            final long[] w0s = new long[batch];
            final long[] w1s = new long[batch];
            final int[] ids = new int[batch];
            for (int i = 0; i < batch; i++) {
                w0s[i] = i;
                w1s[i] = i * 11L;
            }
            hash.bulkAdd2(w0s, w1s, ids, batch);
            assertThat(hash.size(), equalTo((long) initialKeys));
            assertThat(hash.status().capacity(), equalTo(beforeCapacity));
            assertThat(tight2.getUsed(), equalTo(beforeBreaker));
            for (int i = 0; i < batch; i++) {
                assertThat(ids[i], equalTo(i));
            }

            // A mixed batch adding 64 new keys (1,700 + 64 = 1,764 <= 1,792) still fits without growing.
            tight2.customLimit = Long.MAX_VALUE;
            for (int i = 0; i < batch; i++) {
                final boolean isNew = (i % 2 == 1);
                w0s[i] = isNew ? 50_000L + i : i;
                w1s[i] = isNew ? 99_000L + i : i * 11L;
            }
            hash.bulkAdd2(w0s, w1s, ids, batch);
            assertThat(hash.status().capacity(), equalTo(2048));
            assertThat(hash.size(), equalTo((long) (initialKeys + batch / 2)));
            for (int i = 0; i < batch; i++) {
                assertThat(hash.find2(w0s[i], w1s[i], 0L), equalTo(ids[i]));
            }

            // A batch of 128 new keys crosses 1,792 mid-batch and grows cleanly to 4,096.
            for (int i = 0; i < batch; i++) {
                w0s[i] = 150_000L + i;
                w1s[i] = 199_000L + i;
            }
            hash.bulkAdd2(w0s, w1s, ids, batch);
            assertThat(hash.status().capacity(), equalTo(4096));
            assertThat(hash.size(), equalTo((long) (initialKeys + batch / 2 + batch)));
            for (int i = 0; i < batch; i++) {
                assertThat(hash.find2(w0s[i], w1s[i], 0L), equalTo(ids[i]));
            }

            // A batch of hits starting right on nextGrowSize (after filling to 3,584) also must not grow.
            for (int i = (int) hash.size(); i < 3584; i++) {
                hash.add2(200_000L + i, i, 0L);
            }
            final long atThreshold = tight2.getUsed();
            tight2.customLimit = atThreshold;
            for (int i = 0; i < batch; i++) {
                w0s[i] = i;
                w1s[i] = i * 11L;
            }
            hash.bulkAdd2(w0s, w1s, ids, batch);
            assertThat(hash.status().capacity(), equalTo(4096));
            assertThat(tight2.getUsed(), equalTo(atThreshold));
            for (int i = 0; i < batch; i++) {
                assertThat(ids[i], equalTo(i));
            }
        }
        assertThat(tight2.getUsed(), equalTo(0L));

        // 2. bulkAdd (general + nullable) hits must not grow, enable null tracking, or trip breaker.
        for (boolean seedNulls : new boolean[] { false, true }) {
            final FailingLabelBreaker tightN = new FailingLabelBreaker(ByteSizeValue.ofMb(16));
            try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, tightN, 3, false)) {
                final long[] key = new long[3];
                for (int i = 0; i < initialKeys; i++) {
                    key[0] = i;
                    key[1] = i * 7L;
                    key[2] = i * 13L;
                    final long nm = (seedNulls && i % 5 == 0) ? 1L : 0L;
                    assertThat(hash.add(key, 0, nm), equalTo(i));
                }
                final long beforeBreaker = tightN.getUsed();
                final int beforeCapacity = hash.status().capacity();
                final int beforeNullPages = hash.allocatedNullPages();
                assertThat(beforeCapacity, equalTo(2048));
                tightN.customLimit = beforeBreaker;

                final long[] keys = new long[batch * 3];
                final long[] nullMasks = new long[batch];
                final int[] ids = new int[batch];
                for (int i = 0; i < batch; i++) {
                    keys[i * 3] = i;
                    keys[i * 3 + 1] = i * 7L;
                    keys[i * 3 + 2] = i * 13L;
                    nullMasks[i] = (seedNulls && i % 5 == 0) ? 1L : 0L;
                }
                hash.bulkAdd(keys, nullMasks, ids, batch);
                assertThat(hash.size(), equalTo((long) initialKeys));
                assertThat(hash.status().capacity(), equalTo(beforeCapacity));
                assertThat(hash.allocatedNullPages(), equalTo(beforeNullPages));
                assertThat(hash.seenNull(), is(seedNulls));
                assertThat(tightN.getUsed(), equalTo(beforeBreaker));
                for (int i = 0; i < batch; i++) {
                    assertThat(ids[i], equalTo(i));
                }

                // Now add genuinely new keys (including a non-zero null mask) crossing 1,792.
                tightN.customLimit = Long.MAX_VALUE;
                for (int i = 0; i < batch; i++) {
                    keys[i * 3] = 80_000L + i;
                    keys[i * 3 + 1] = i * 5L;
                    keys[i * 3 + 2] = i * 3L;
                    nullMasks[i] = (i == batch - 1) ? 2L : 0L;
                }
                hash.bulkAdd(keys, nullMasks, ids, batch);
                assertThat(hash.status().capacity(), equalTo(4096));
                assertThat(hash.size(), equalTo((long) (initialKeys + batch)));
                assertThat(hash.seenNull(), is(true));
                for (int i = 0; i < batch; i++) {
                    key[0] = keys[i * 3];
                    key[1] = keys[i * 3 + 1];
                    key[2] = keys[i * 3 + 2];
                    assertThat(hash.find(key, 0, nullMasks[i]), equalTo(ids[i]));
                }
            }
            assertThat(tightN.getUsed(), equalTo(0L));
        }
    }

    public void testBulkAddSmallCoreDefersTransitionOnHits() {
        final int smallThreshold = (int) (FixedLongsSwissHash.INITIAL_CAPACITY * FixedLongsSwissHash.SmallCore.FILL_FACTOR);
        final int batch = 32;

        // 1. bulkAdd2 hits right at SmallCore nextGrowSize must not transition to BigCore or trip the breaker.
        final FailingLabelBreaker breaker2 = new FailingLabelBreaker(ByteSizeValue.ofMb(16));
        try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker2, 2, false)) {
            for (int i = 0; i < smallThreshold; i++) {
                assertThat(hash.add2(i, i * 11L, 0L), equalTo(i));
            }
            final long beforeUsed = breaker2.getUsed();
            final int beforeCapacity = hash.status().capacity();
            assertThat(beforeCapacity, equalTo(FixedLongsSwissHash.INITIAL_CAPACITY));
            breaker2.customLimit = beforeUsed;

            final long[] w0s = new long[batch];
            final long[] w1s = new long[batch];
            final int[] ids = new int[batch];
            for (int i = 0; i < batch; i++) {
                w0s[i] = i;
                w1s[i] = i * 11L;
            }
            hash.bulkAdd2(w0s, w1s, ids, batch);
            assertThat(hash.size(), equalTo((long) smallThreshold));
            assertThat(hash.status().capacity(), equalTo(beforeCapacity));
            assertThat(breaker2.getUsed(), equalTo(beforeUsed));
            for (int i = 0; i < batch; i++) {
                assertThat(ids[i], equalTo(i));
            }

            // A single genuinely new key after hits transitions cleanly to BigCore.
            breaker2.customLimit = Long.MAX_VALUE;
            w0s[batch - 1] = 10_000L;
            w1s[batch - 1] = 20_000L;
            hash.bulkAdd2(w0s, w1s, ids, batch);
            assertThat(hash.status().capacity(), equalTo(FixedLongsSwissHash.INITIAL_CAPACITY * 2));
            assertThat(hash.size(), equalTo((long) (smallThreshold + 1)));
            assertThat(hash.find2(10_000L, 20_000L, 0L), equalTo(ids[batch - 1]));
        }
        assertThat(breaker2.getUsed(), equalTo(0L));

        // 2. bulkAdd hits (both without and with seeded nulls) right at SmallCore nextGrowSize must not transition.
        for (boolean seedNulls : new boolean[] { false, true }) {
            final FailingLabelBreaker breakerN = new FailingLabelBreaker(ByteSizeValue.ofMb(16));
            try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breakerN, 3, false)) {
                final long[] key = new long[3];
                for (int i = 0; i < smallThreshold; i++) {
                    key[0] = i;
                    key[1] = i * 7L;
                    key[2] = i * 13L;
                    final long nm = (seedNulls && i % 4 == 0) ? 1L : 0L;
                    assertThat(hash.add(key, 0, nm), equalTo(i));
                }
                final long beforeUsed = breakerN.getUsed();
                final int beforeCapacity = hash.status().capacity();
                final int beforeNullPages = hash.allocatedNullPages();
                assertThat(beforeCapacity, equalTo(FixedLongsSwissHash.INITIAL_CAPACITY));
                breakerN.customLimit = beforeUsed;

                final long[] keys = new long[batch * 3];
                final long[] nullMasks = new long[batch];
                final int[] ids = new int[batch];
                for (int i = 0; i < batch; i++) {
                    keys[i * 3] = i;
                    keys[i * 3 + 1] = i * 7L;
                    keys[i * 3 + 2] = i * 13L;
                    nullMasks[i] = (seedNulls && i % 4 == 0) ? 1L : 0L;
                }
                hash.bulkAdd(keys, nullMasks, ids, batch);
                assertThat(hash.size(), equalTo((long) smallThreshold));
                assertThat(hash.status().capacity(), equalTo(beforeCapacity));
                assertThat(hash.allocatedNullPages(), equalTo(beforeNullPages));
                assertThat(hash.seenNull(), is(seedNulls));
                assertThat(breakerN.getUsed(), equalTo(beforeUsed));
                for (int i = 0; i < batch; i++) {
                    assertThat(ids[i], equalTo(i));
                }

                // A new key with a non-zero null mask transitions cleanly and enables null tracking if not yet enabled.
                breakerN.customLimit = Long.MAX_VALUE;
                keys[(batch - 1) * 3] = 50_000L;
                keys[(batch - 1) * 3 + 1] = 60_000L;
                keys[(batch - 1) * 3 + 2] = 70_000L;
                nullMasks[batch - 1] = 2L;
                hash.bulkAdd(keys, nullMasks, ids, batch);
                assertThat(hash.status().capacity(), equalTo(FixedLongsSwissHash.INITIAL_CAPACITY * 2));
                assertThat(hash.size(), equalTo((long) (smallThreshold + 1)));
                assertThat(hash.seenNull(), is(true));
                assertThat(hash.find(new long[] { 50_000L, 60_000L, 70_000L }, 0, 2L), equalTo(ids[batch - 1]));
            }
            assertThat(breakerN.getUsed(), equalTo(0L));
        }
    }

    public void testBulkAddBreakerTripMidBatchKeepsConsistentState() {
        final int nextGrow = (int) (2048 * FixedLongsSwissHash.BigCore.FILL_FACTOR); // 1,792
        final int preFill = nextGrow - 12; // 1,780
        final int batch = 32;

        // 1. bulkAdd2 crossing nextGrowSize trips on FixedLongsSwissHash#controlData after 12 inserts.
        final FailingLabelBreaker breaker2 = new FailingLabelBreaker(ByteSizeValue.ofMb(16));
        try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker2, 2, false)) {
            for (int i = 0; i < preFill; i++) {
                assertThat(hash.add2(i, i * 11L, 0L), equalTo(i));
            }
            assertThat(hash.status().capacity(), equalTo(2048));

            final long[] w0s = new long[batch];
            final long[] w1s = new long[batch];
            final int[] ids = new int[batch];
            for (int i = 0; i < batch; i++) {
                w0s[i] = 10_000L + i;
                w1s[i] = 20_000L + i;
            }

            breaker2.failOnLabel = "FixedLongsSwissHash#controlData";
            expectThrows(CircuitBreakingException.class, () -> hash.bulkAdd2(w0s, w1s, ids, batch));
            assertThat(hash.status().capacity(), equalTo(2048));
            assertThat(hash.size(), equalTo((long) nextGrow));
            for (int i = 0; i < 12; i++) {
                assertThat(hash.find2(w0s[i], w1s[i], 0L), equalTo(preFill + i));
                assertThat(ids[i], equalTo(preFill + i));
            }
            for (int i = 12; i < batch; i++) {
                assertThat(hash.find2(w0s[i], w1s[i], 0L), equalTo(-1));
            }

            // Clearing the breaker fault and retrying finishes the batch cleanly.
            breaker2.failOnLabel = null;
            hash.bulkAdd2(w0s, w1s, ids, batch);
            assertThat(hash.status().capacity(), equalTo(4096));
            assertThat(hash.size(), equalTo((long) (preFill + batch)));
            for (int i = 0; i < batch; i++) {
                assertThat(hash.find2(w0s[i], w1s[i], 0L), equalTo(preFill + i));
                assertThat(ids[i], equalTo(preFill + i));
            }
        }
        assertThat(breaker2.getUsed(), equalTo(0L));

        // 2. bulkAdd null-enable branch at size == nextGrowSize with first nm != 0 trips before enabling nulls.
        final FailingLabelBreaker breakerN = new FailingLabelBreaker(ByteSizeValue.ofMb(16));
        try (FixedLongsSwissHash hash = new FixedLongsSwissHash(PageCacheRecycler.NON_RECYCLING_INSTANCE, breakerN, 3, false)) {
            final long[] key = new long[3];
            for (int i = 0; i < nextGrow; i++) {
                key[0] = i;
                key[1] = i * 7L;
                key[2] = i * 13L;
                assertThat(hash.add(key, 0, 0L), equalTo(i));
            }
            assertThat(hash.status().capacity(), equalTo(2048));
            assertThat(hash.seenNull(), is(false));

            final long[] keys = new long[batch * 3];
            final long[] nullMasks = new long[batch];
            final int[] ids = new int[batch];
            // Index 0 is an existing non-null hit; index 1 is the first non-zero null mask (triggers grow + enableNullTracking).
            keys[0] = 0L;
            keys[1] = 0L;
            keys[2] = 0L;
            nullMasks[0] = 0L;
            for (int i = 1; i < batch; i++) {
                keys[i * 3] = 50_000L + i;
                keys[i * 3 + 1] = i * 5L;
                keys[i * 3 + 2] = i * 3L;
                nullMasks[i] = (i == 1) ? 2L : 0L;
            }

            breakerN.failOnLabel = "FixedLongsSwissHash#controlData";
            expectThrows(CircuitBreakingException.class, () -> hash.bulkAdd(keys, nullMasks, ids, batch));
            assertThat(hash.status().capacity(), equalTo(2048));
            assertThat(hash.size(), equalTo((long) nextGrow));
            assertThat(hash.seenNull(), is(false));
            assertThat(ids[0], equalTo(0));
            for (int i = 1; i < batch; i++) {
                assertThat(hash.find(keys, i * 3, nullMasks[i]), equalTo(-1));
            }

            breakerN.failOnLabel = null;
            hash.bulkAdd(keys, nullMasks, ids, batch);
            assertThat(hash.status().capacity(), equalTo(4096));
            assertThat(hash.size(), equalTo((long) (nextGrow + batch - 1)));
            assertThat(hash.seenNull(), is(true));
            assertThat(ids[0], equalTo(0));
            for (int i = 1; i < batch; i++) {
                assertThat(hash.find(keys, i * 3, nullMasks[i]), equalTo(ids[i]));
            }
        }
        assertThat(breakerN.getUsed(), equalTo(0L));
    }
}
