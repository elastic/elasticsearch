/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.swisshash;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.common.TriFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

public class LongLongSwissHashTests extends ESTestCase {
    @ParametersFactory
    public static List<Object[]> params() {
        List<Object[]> params = new ArrayList<>();
        for (AddType addType : AddType.values()) {
            params.add(new Object[] { addType, "tiny", 5, 0, 1, 1 });
            params.add(new Object[] { addType, "small", LongLongSwissHash.INITIAL_CAPACITY / 2, 0, 1, 1 });
            params.add(new Object[] { addType, "two key pages", PageCacheRecycler.PAGE_SIZE_IN_BYTES / (Long.BYTES * 2), 1, 2, 1 });
            params.add(new Object[] { addType, "two id pages", PageCacheRecycler.PAGE_SIZE_IN_BYTES / Integer.BYTES, 3, 7, 4 });
            params.add(new Object[] { addType, "many", PageCacheRecycler.PAGE_SIZE_IN_BYTES, 5, 28, 16 });
            params.add(new Object[] { addType, "huge", 100_000, 7, 112, 64 });
        }
        return params;
    }

    private enum AddType {
        SINGLE_VALUE,
    }

    private final AddType addType;
    private final String name;
    private final int count;
    private final int expectedGrowCount;
    private final int expectedKeyPageCount;
    private final int expectedIdPageCount;

    public LongLongSwissHashTests(
        @Name("addType") AddType addType,
        @Name("name") String name,
        @Name("count") int count,
        @Name("expectedGrowCount") int expectedGrowCount,
        @Name("expectedKeyPageCount") int expectedKeyPageCount,
        @Name("expectedIdPageCount") int expectedIdPageCount
    ) {
        this.addType = addType;
        this.name = name;
        this.count = count;
        this.expectedGrowCount = expectedGrowCount;
        this.expectedKeyPageCount = expectedKeyPageCount;
        this.expectedIdPageCount = expectedIdPageCount;
    }

    public void testPackedIdAndHashOffsets() {
        assertEquals(2_147_483_640L, LongLongSwissHash.BigCore.idOffset(268_435_455));
        assertEquals(2_147_483_648L, LongLongSwissHash.BigCore.idOffset(268_435_456));
        assertEquals(4_294_967_288L, LongLongSwissHash.BigCore.idOffset(536_870_911));
        assertEquals(4_294_967_296L, LongLongSwissHash.BigCore.idOffset(536_870_912));
        assertEquals(8_589_934_584L, LongLongSwissHash.BigCore.idOffset(1_073_741_823));
    }

    public void testValues() {
        Set<Long> values1 = randomValues(count);
        Set<Long> values2 = randomValues(count);
        assert values1.size() == values2.size();
        long[] v1 = values1.stream().mapToLong(Long::longValue).toArray();
        long[] v2 = values1.stream().mapToLong(Long::longValue).toArray();

        TestRecycler recycler = new TestRecycler();
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        try (LongLongSwissHash hash = new LongLongSwissHash(recycler, breaker)) {
            assertThat(hash.size(), equalTo(0L));

            switch (addType) {
                case SINGLE_VALUE -> {
                    for (int i = 0; i < v1.length; i++) {
                        assertThat(hash.add(v1[i], v2[i]), equalTo((long) i));
                        assertThat(hash.size(), equalTo(i + 1L));
                        assertThat(hash.getKey1(i), equalTo(v1[i]));
                        assertThat(hash.getKey2(i), equalTo(v2[i]));
                        assertThat(hash.add(v1[i], v2[i]), equalTo(-1L - i));
                        assertThat(hash.size(), equalTo(i + 1L));
                    }
                    for (int i = 0; i < v1.length; i++) {
                        assertThat(hash.add(v1[i], v2[i]), equalTo(-1L - i));
                    }
                    assertThat(hash.size(), equalTo((long) v1.length));
                }
                default -> throw new IllegalArgumentException();
            }
            for (int i = 0; i < v1.length; i++) {
                assertThat(hash.find(v1[i], v2[i]), equalTo((long) i));
            }
            assertThat(hash.size(), equalTo((long) v1.length));

            assertStatus(hash);
            assertThat("Only currently used pages are open", recycler.open, hasSize(expectedKeyPageCount + expectedIdPageCount));

            Long[] iterated1 = new Long[count];
            Long[] iterated2 = new Long[count];
            for (LongLongSwissHash.Itr itr = hash.iterator(); itr.next();) {
                assertThat(iterated1[itr.id()], nullValue());
                assertThat(iterated2[itr.id()], nullValue());
                iterated1[itr.id()] = itr.key1();
                iterated2[itr.id()] = itr.key2();
            }
            for (int i = 0; i < v1.length; i++) {
                assertThat(iterated1[i], equalTo(v1[i]));
                assertThat(iterated2[i], equalTo(v2[i]));
            }
            // values densely pack into the keys array will be store in insertion order
            for (int i = 0; i < v1.length; i++) {
                assertThat(hash.getKey1(i), equalTo(v1[i]));
                assertThat(hash.getKey2(i), equalTo(v2[i]));
            }
        }
        assertThat(recycler.open, hasSize(0));
    }

    public void testBreaker() {
        Set<Long> values = randomValues(count);
        long[] v = values.stream().mapToLong(Long::longValue).toArray();

        TestRecycler recycler = new TestRecycler();
        long breakAt = (expectedIdPageCount + expectedKeyPageCount) * PageCacheRecycler.PAGE_SIZE_IN_BYTES;
        if (expectedGrowCount == 0) {
            breakAt -= 10;
        }
        CircuitBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(breakAt));
        Exception e = expectThrows(CircuitBreakingException.class, () -> {
            try (LongLongSwissHash hash = new LongLongSwissHash(recycler, breaker)) {
                switch (addType) {
                    case SINGLE_VALUE -> {
                        for (int i = 0; i < v.length; i++) {
                            assertThat(hash.add(v[i], v[i]), equalTo((long) i));
                        }
                    }
                    default -> throw new IllegalArgumentException();
                }
            }
        });
        assertThat(e.getMessage(), equalTo("over test limit"));
        assertThat(recycler.open, hasSize(0));
    }

    // High-probability bucket collisions. You just need structural patterns that
    // tend to collide in the bucket selection logic.

    public void testSameBucketCollisionsSmall() {
        testSameBucketCollisionsImpl(1000);
    }

    public void testSameBucketCollisionsBig() {
        testSameBucketCollisionsImpl(10000);
    }

    private void testSameBucketCollisionsImpl(int count) {
        TestRecycler recycler = new TestRecycler();
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        try (LongLongSwissHash hash = new LongLongSwissHash(recycler, breaker)) {
            // mask must match the table mask used by LongLongSwissHash
            int mask = 0xFFFF; // oversized; we only need lower bits locked
            long base = randomLong();

            long[] keys = makeSameBucketKeys(base, mask, count);

            Map<Long, Long> expected = new HashMap<>();
            long key2Delta = randomIntBetween(1, 100); // use a different value for k2
            for (long k : keys) {
                long id = hash.add(k, k + key2Delta);
                expected.put(k, id);
            }

            // Verify lookups
            for (long k : keys) {
                assertThat(hash.find(k, k + key2Delta), equalTo(expected.get(k)));
            }
        }
    }

    public void testSameControlDataCollisionsSmall() {
        testSameControlDataCollisionsImpl(800);
        testSameControlDataCollisionsImpl(1000);
        testSameControlDataCollisionsImpl(1200);
    }

    public void testSameControlDataCollisionsBig() {
        testSameControlDataCollisionsImpl(3000);
        testSameControlDataCollisionsImpl(10000);
        testSameControlDataCollisionsImpl(20000);
    }

    private void testSameControlDataCollisionsImpl(int count) {
        TestRecycler recycler = new TestRecycler();
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        try (LongLongSwissHash hash = new LongLongSwissHash(recycler, breaker)) {
            int control = randomIntBetween(1, 120); // avoid EMPTY/SENTINEL values
            long[] keys = makeSameControlDataKeys(control, count);
            Map<Long, Long> expected = new HashMap<>();
            long key2Delta = randomIntBetween(1, 100); // use a different value for k2
            for (long k : keys) {
                long id = hash.add(k, k + key2Delta);
                expected.put(k, id);
            }

            // All must be findable despite metadata aliasing
            for (long k : keys) {
                assertThat(hash.find(k, k + key2Delta), equalTo(expected.get(k)));
            }

            // Check iteration completeness
            int seen = 0;
            var itr = hash.iterator();
            while (itr.next()) {
                assertTrue(expected.containsKey(itr.key1()));
                seen++;
            }
            assertThat(seen, equalTo(expected.size()));
        }
    }

    public void testEmpty() {
        TestRecycler recycler = new TestRecycler();
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        try (LongLongSwissHash hash = new LongLongSwissHash(recycler, breaker)) {
            assertThat(hash.size(), equalTo(0L));
            assertFalse(hash.iterator().next());
        }
    }

    public void testWorstCaseCollisionClusterSmall() {
        testWorstCaseCollisionClusterImpl(1000);  // small core
    }

    public void testWorstCaseCollisionClusterBig() {
        testWorstCaseCollisionClusterImpl(3000);  // big core
        testWorstCaseCollisionClusterImpl(5000);
        testWorstCaseCollisionClusterImpl(10000);
    }

    private void testWorstCaseCollisionClusterImpl(int count) {
        TestRecycler recycler = new TestRecycler();
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        try (LongLongSwissHash hash = new LongLongSwissHash(recycler, breaker)) {
            // Pick a fixed 7-bit metadata and fixed low bits.
            int control = randomIntBetween(1, 120);
            long fixedBucketBits = randomLong() & 0xFFFF; // lock bucket range

            long[] keys = new long[count];
            for (int i = 0; i < count; i++) {
                long upper = ((long) control) << (64 - 7);
                long mid = ((long) i) << 16;       // differing mid bits
                long lower = fixedBucketBits;
                keys[i] = upper | mid | lower;
            }

            Map<Long, Long> expected = new HashMap<>();
            for (long k : keys) {
                long id = hash.add(k, k);
                expected.put(k, id);
            }

            // Validate correctness
            for (long k : keys) {
                assertThat(hash.find(k, k), equalTo(expected.get(k)));
            }

            // Validate iteration covers all keys
            int total = 0;
            var itr = hash.iterator();
            while (itr.next()) {
                long key = itr.key1();
                assertTrue("Iteration returned unexpected key " + key, expected.containsKey(key));
                total++;
            }
            assertThat(total, equalTo(count));
        }
    }

    public void testBulkAdd() {
        TestRecycler recycler = new TestRecycler();
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        TriFunction<LongLongSwissHash, long[], long[], int[]> addKeys = (hash, k1s, k2s) -> {
            final int[] ids = new int[k1s.length];
            if (hash.supportBulkAdd() && randomBoolean()) {
                hash.bulkAdd(k1s, k2s, ids, ids.length);
            } else {
                for (int i = 0; i < k1s.length; i++) {
                    long id = hash.add(k1s[i], k2s[i]);
                    ids[i] = Math.toIntExact(id >= 0 ? id : -1 - id);
                }
            }
            return ids;
        };
        try (
            var hash1 = new LongLongSwissHash(recycler, breaker, randomIntBetween(1, 4096));
            var hash2 = new LongLongSwissHash(recycler, breaker, randomIntBetween(1, 4096))
        ) {
            int numBlocks = randomIntBetween(1, 10_000);
            for (int i = 0; i < numBlocks; i++) {
                final int positions = between(1, 2048);
                final long[] keys1 = new long[positions];
                boolean collisions = randomBoolean();
                for (int v = 0; v < positions; v++) {
                    keys1[v] = collisions ? randomLongBetween(-100, 100) : randomLong();
                }
                final long[] keys2 = new long[positions];
                for (int v = 0; v < positions; v++) {
                    keys2[v] = randomLongBetween(0, 100);
                }
                var id1s = addKeys.apply(hash1, keys1, keys2);
                var id2s = addKeys.apply(hash2, keys1, keys2);
                assertArrayEquals(id1s, id2s);
            }
        }
    }

    public void testExceedsMaxSize() {
        try (var hash = new LongLongSwissHash(new TestRecycler(), NoopCircuitBreaker.INSTANCE)) {
            int requested = randomIntBetween(LongLongSwissHash.MAX_SIZE + 1, Integer.MAX_VALUE);
            var error = expectThrows(IllegalArgumentException.class, () -> hash.ensureCapacity(requested));
            assertThat(error.getMessage(), equalTo("maximum hash size [939524096] exceeded: requested [" + requested + "]"));
        }
    }

    private long[] makeSameBucketKeys(long base, int mask, int count) {
        long[] result = new long[count];
        for (int i = 0; i < count; i++) {
            // Force same bucket: (hash(x) & mask) = fixed value.
            // Here we simply mutate upper bits while leaving lower bits constant.
            result[i] = (base & mask) | ((long) i << 32);
        }
        return result;
    }

    private long[] makeSameControlDataKeys(int controlValue, int count) {
        long[] result = new long[count];
        for (int i = 0; i < count; i++) {
            long upper = (long) controlValue << (64 - 7);
            long lower = randomLong() & ((1L << (64 - 7)) - 1);
            result[i] = upper | lower;
        }
        return result;
    }

    private void assertStatus(LongLongSwissHash hash) {
        SwissHash.Status status = hash.status();
        assertThat(status.size(), equalTo(count));
        if (expectedGrowCount == 0) {
            assertThat(status.growCount(), equalTo(0));
            assertThat(status.capacity(), equalTo(LongLongSwissHash.INITIAL_CAPACITY));
            assertThat(
                status.nextGrowSize(),
                equalTo((int) (LongLongSwissHash.INITIAL_CAPACITY * LongLongSwissHash.SmallCore.FILL_FACTOR))
            );
        } else {
            assertThat(status.growCount(), equalTo(expectedGrowCount));
            assertThat(status.capacity(), equalTo(LongLongSwissHash.INITIAL_CAPACITY << expectedGrowCount));
            assertThat(
                status.nextGrowSize(),
                equalTo((int) ((LongLongSwissHash.INITIAL_CAPACITY << expectedGrowCount) * LongLongSwissHash.BigCore.FILL_FACTOR))
            );

            SwissHash.BigCoreStatus s = (SwissHash.BigCoreStatus) status;
            assertThat(s.keyPages(), equalTo(expectedKeyPageCount));
            assertThat(s.idPages(), equalTo(expectedIdPageCount));
        }
    }

    private Set<Long> randomValues(int count) {
        Set<Long> values = new HashSet<>();
        while (values.size() < count) {
            values.add(randomLong());
        }
        return values;
    }

    public void testRamBytesUsedIncludesKeyPages() {
        TestRecycler recycler = new TestRecycler();
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        try (LongLongSwissHash hash = new LongLongSwissHash(recycler, breaker)) {
            long smallBytes = hash.ramBytesUsed();
            assertTrue("SmallCore ramBytesUsed must include key page: " + smallBytes, smallBytes >= PageCacheRecycler.PAGE_SIZE_IN_BYTES);
            int target = LongLongSwissHash.INITIAL_CAPACITY * 4;
            for (int i = 0; i < target; i++) {
                hash.add(i, i * 3L);
            }
            long expectedKeyPagesBytes = (long) hash.keyPages().length * PageCacheRecycler.PAGE_SIZE_IN_BYTES;
            assertTrue("expected multiple key pages", hash.keyPages().length > 1);
            assertTrue(
                "BigCore ramBytesUsed (" + hash.ramBytesUsed() + ") must include key pages (" + expectedKeyPagesBytes + ")",
                hash.ramBytesUsed() > expectedKeyPagesBytes
            );
        }
    }

    public void testBulkAddRaw() {
        TestRecycler recycler = new TestRecycler();
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        try (
            LongLongSwissHash bulk = new LongLongSwissHash(recycler, breaker, 64);
            LongLongSwissHash scalar = new LongLongSwissHash(recycler, breaker, 64)
        ) {
            int batchLen = 128;
            long[] k1 = new long[batchLen];
            long[] k2 = new long[batchLen];
            int[] rawIds = new int[batchLen];
            // Covers smallCore fallback, transition to bigCore, crossing bulkThreshold=64, and intra-batch duplicates.
            for (int b = 0; b < 4; b++) {
                for (int i = 0; i < batchLen; i++) {
                    int v = (i % 40 == 0 && i > 0) ? i - 40 : i + b * 64;
                    k1[i] = v & 7;
                    k2[i] = v;
                }
                bulk.bulkAddRaw(k1, k2, rawIds, batchLen);
                for (int i = 0; i < batchLen; i++) {
                    int expected = Math.toIntExact(scalar.add(k1[i], k2[i]));
                    assertThat("batch=" + b + " i=" + i, rawIds[i], equalTo(expected));
                }
            }
            assertThat(bulk.size(), equalTo(scalar.size()));
        }
    }

    /**
     * Proves a duplicate-only 512-key batch crossing {@code nextGrowSize} via {@code size + length}
     * does not grow capacity or trip a tight breaker, while genuine new keys past {@code nextGrowSize}
     * still grow and preserve exact raw signed id parity with scalar {@link LongLongSwissHash#add(long, long)}.
     */
    public void testBulkAddRawDuplicateBatchNearGrowthBoundary() {
        TestRecycler recycler = new TestRecycler();
        long exactBytesAtBoundary;
        int fillSize;
        try (LongLongSwissHash probe = new LongLongSwissHash(recycler, new LimitedBreaker("probe", ByteSizeValue.ofMb(64)), 64)) {
            int i = 0;
            while (probe.status() instanceof SwissHash.SmallCoreStatus || probe.status().nextGrowSize() <= 512) {
                probe.add(i & 7, i);
                i++;
            }
            fillSize = probe.status().nextGrowSize() - 256;
            while (probe.size() < fillSize) {
                probe.add(i & 7, i);
                i++;
            }
            exactBytesAtBoundary = probe.breaker.getUsed();
        }

        // Duplicate-only batch with zero breaker headroom above the already-allocated core.
        final long[] strictLimit = { Long.MAX_VALUE };
        CircuitBreaker tightBreaker = new LimitedBreaker("tight", ByteSizeValue.ofMb(64)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (getUsed() + bytes > strictLimit[0]) {
                    throw new CircuitBreakingException("over tight limit", getUsed() + bytes, strictLimit[0], Durability.TRANSIENT);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        try (
            LongLongSwissHash bulk = new LongLongSwissHash(recycler, tightBreaker, 64);
            LongLongSwissHash scalar = new LongLongSwissHash(recycler, NoopCircuitBreaker.INSTANCE, 64)
        ) {
            for (int i = 0; i < fillSize; i++) {
                bulk.add(i & 7, i);
                scalar.add(i & 7, i);
            }
            int capBefore = bulk.status().capacity();
            int growBefore = bulk.status().growCount();
            int nextGrowBefore = bulk.status().nextGrowSize();
            long usedBefore = tightBreaker.getUsed();
            assertEquals(exactBytesAtBoundary, usedBefore);
            assertTrue("expected size + 512 to cross nextGrowSize", bulk.size() + 512 >= nextGrowBefore);
            strictLimit[0] = usedBefore;

            int batchLen = 512;
            long[] k1 = new long[batchLen];
            long[] k2 = new long[batchLen];
            int[] rawIds = new int[batchLen];
            for (int i = 0; i < batchLen; i++) {
                k1[i] = i & 7;
                k2[i] = i;
            }
            bulk.bulkAddRaw(k1, k2, rawIds, batchLen);
            for (int i = 0; i < batchLen; i++) {
                assertThat("dup i=" + i, rawIds[i], equalTo(Math.toIntExact(scalar.add(k1[i], k2[i]))));
                assertTrue("duplicate must return negative raw id", rawIds[i] < 0);
            }
            assertEquals("capacity must not grow on duplicate-only batch", capBefore, bulk.status().capacity());
            assertEquals("growCount must not change on duplicate-only batch", growBefore, bulk.status().growCount());
            assertEquals("size must not change on duplicate-only batch", fillSize, bulk.size());
            assertEquals("breaker usage must not change on duplicate-only batch", usedBefore, tightBreaker.getUsed());
        }
        assertEquals(0L, tightBreaker.getUsed());

        // Mixed duplicate + genuinely new keys pushing actual size past nextGrowSize must grow and match scalar control.
        CircuitBreaker roomBreaker = new LimitedBreaker("room", ByteSizeValue.ofMb(64));
        try (
            LongLongSwissHash bulk = new LongLongSwissHash(recycler, roomBreaker, 64);
            LongLongSwissHash scalar = new LongLongSwissHash(recycler, NoopCircuitBreaker.INSTANCE, 64)
        ) {
            for (int i = 0; i < fillSize; i++) {
                bulk.add(i & 7, i);
                scalar.add(i & 7, i);
            }
            int growBefore = bulk.status().growCount();
            int capBefore = bulk.status().capacity();
            int batchLen = 512;
            long[] k1 = new long[batchLen];
            long[] k2 = new long[batchLen];
            int[] rawIds = new int[batchLen];
            for (int i = 0; i < batchLen; i++) {
                int v = (i < 200) ? i : fillSize + i;
                k1[i] = v & 7;
                k2[i] = v;
            }
            bulk.bulkAddRaw(k1, k2, rawIds, batchLen);
            for (int i = 0; i < batchLen; i++) {
                assertThat("mixed i=" + i, rawIds[i], equalTo(Math.toIntExact(scalar.add(k1[i], k2[i]))));
            }
            assertEquals(scalar.size(), bulk.size());
            assertTrue("expected genuine growth past nextGrowSize", bulk.status().growCount() > growBefore);
            assertTrue("expected larger capacity after growth", bulk.status().capacity() > capBefore);
        }
        assertEquals(0L, roomBreaker.getUsed());
    }

    static class TestRecycler extends PageCacheRecycler {
        private final List<MyV<?>> open = new ArrayList<>();

        TestRecycler() {
            super(Settings.EMPTY);
        }

        @Override
        public Recycler.V<byte[]> bytePage(boolean clear) {
            return new MyV<>(super.bytePage(clear));
        }

        @Override
        public Recycler.V<Object[]> objectPage() {
            return new MyV<>(super.objectPage());
        }

        class MyV<T> implements Recycler.V<T> {
            private final Recycler.V<T> delegate;

            MyV(Recycler.V<T> delegate) {
                this.delegate = delegate;
                open.add(this);
            }

            @Override
            public T v() {
                return delegate.v();
            }

            @Override
            public boolean isRecycled() {
                return delegate.isRecycled();
            }

            @Override
            public void close() {
                open.remove(this);
                delegate.close();
            }
        }
    }
}
