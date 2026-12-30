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
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.LongStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

public class LongSwissHashTests extends ESTestCase {
    @ParametersFactory
    public static List<Object[]> params() {
        List<Object[]> params = new ArrayList<>();
        for (AddType addType : AddType.values()) {
            params.add(new Object[] { addType, "tiny", 5, 0, 1, 1 });
            params.add(new Object[] { addType, "small", LongSwissHash.INITIAL_CAPACITY / 2, 0, 1, 1 });
            params.add(new Object[] { addType, "two key pages", PageCacheRecycler.PAGE_SIZE_IN_BYTES / Long.BYTES, 1, 2, 1 });
            params.add(new Object[] { addType, "two id pages", PageCacheRecycler.PAGE_SIZE_IN_BYTES / Integer.BYTES, 2, 4, 2 });
            params.add(new Object[] { addType, "many", PageCacheRecycler.PAGE_SIZE_IN_BYTES, 4, 14, 8 });
            params.add(new Object[] { addType, "huge", 100_000, 6, 56, 32 });
        }
        return params;
    }

    private enum AddType {
        SINGLE_VALUE,
        ARRAY
    }

    private final AddType addType;
    private final String name;
    private final int count;
    private final int expectedGrowCount;
    private final int expectedKeyPageCount;
    private final int expectedIdPageCount;

    public LongSwissHashTests(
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

    public void testKeyOffsets() {
        assertEquals(2_147_483_640L, LongSwissHash.keyOffset(268_435_455));
        assertEquals(2_147_483_648L, LongSwissHash.keyOffset(268_435_456));
        assertEquals(4_294_967_288L, LongSwissHash.keyOffset(536_870_911));
        assertEquals(4_294_967_296L, LongSwissHash.keyOffset(536_870_912));
        assertEquals(7_516_192_760L, LongSwissHash.keyOffset(939_524_095));
    }

    public void testIdOffsets() {
        assertEquals(2_147_483_644L, LongSwissHash.BigCore.idOffset(536_870_911));
        assertEquals(2_147_483_648L, LongSwissHash.BigCore.idOffset(536_870_912));
        assertEquals(4_294_967_292L, LongSwissHash.BigCore.idOffset(1_073_741_823));
    }

    public void testValues() {
        Set<Long> values = randomValues(count);
        long[] v = values.stream().mapToLong(Long::longValue).toArray();

        TestRecycler recycler = new TestRecycler();
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        try (LongSwissHash hash = new LongSwissHash(recycler, breaker)) {
            assertThat(hash.size(), equalTo(0L));

            switch (addType) {
                case SINGLE_VALUE -> {
                    for (int i = 0; i < v.length; i++) {
                        assertThat(hash.add(v[i]), equalTo((long) i));
                        assertThat(hash.size(), equalTo(i + 1L));
                        assertThat(hash.get(i), equalTo(v[i]));
                        assertThat(hash.add(v[i]), equalTo(-1L - i));
                        assertThat(hash.size(), equalTo(i + 1L));
                    }
                    for (int i = 0; i < v.length; i++) {
                        assertThat(hash.add(v[i]), equalTo(-1L - i));
                    }
                    assertThat(hash.size(), equalTo((long) v.length));
                }
                case ARRAY -> {
                    long[] target = new long[v.length];
                    hash.add(v, target, v.length);
                    assertThat(target, equalTo(LongStream.range(0, count).toArray()));
                    assertThat(hash.size(), equalTo((long) v.length));
                    Arrays.fill(target, 0);
                    hash.add(v, target, v.length);
                    assertThat(target, equalTo(LongStream.range(0, count).map(i -> -1 - i).toArray()));
                    assertThat(hash.size(), equalTo((long) v.length));
                }
                default -> throw new IllegalArgumentException();
            }
            for (int i = 0; i < v.length; i++) {
                assertThat(hash.find(v[i]), equalTo((long) i));
            }
            assertThat(hash.size(), equalTo((long) v.length));
            assertThat(hash.find(randomValueOtherThanMany(values::contains, ESTestCase::randomLong)), equalTo(-1L));

            assertStatus(hash);
            assertThat("Only currently used pages are open", recycler.open, hasSize(expectedKeyPageCount + expectedIdPageCount));

            Long[] iterated = new Long[count];
            for (LongSwissHash.Itr itr = hash.iterator(); itr.next();) {
                assertThat(iterated[itr.id()], nullValue());
                iterated[itr.id()] = itr.key();
            }
            for (int i = 0; i < v.length; i++) {
                assertThat(iterated[i], equalTo(v[i]));
            }
            // values densely pack into the keys array will be store in insertion order
            for (int i = 0; i < v.length; i++) {
                assertThat(hash.get(i), equalTo(v[i]));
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
            try (LongSwissHash hash = new LongSwissHash(recycler, breaker)) {
                switch (addType) {
                    case SINGLE_VALUE -> {
                        for (int i = 0; i < v.length; i++) {
                            assertThat(hash.add(v[i]), equalTo((long) i));
                        }
                    }
                    case ARRAY -> {
                        long[] target = new long[v.length];
                        hash.add(v, target, v.length);
                    }
                    default -> throw new IllegalArgumentException();
                }
            }
        });
        assertThat(e.getMessage(), equalTo("over test limit"));
        assertThat(recycler.open, hasSize(0));
    }

    /**
     * Drives the batched {@link LongSwissHash#prefetch}/{@link LongSwissHash#addWithHash} loop that
     * {@code LongBlockHash} uses, across the small-core to big-core transition, and asserts it vends
     * the same ids and resolves to the same keys as the scalar {@link LongSwissHash#add}/{@code find}
     * paths. The threshold is lowered so the prefetch path actually engages on a modest table.
     */
    public void testPrefetchPath() {
        int oldThreshold = LongSwissHash.PREFETCH_THRESHOLD;
        LongSwissHash.PREFETCH_THRESHOLD = between(1, 1024);
        try {
            Set<Long> values = randomValues(between(2_000, 8_000)); // exceeds the small core so a big core forms
            long[] keys = values.stream().mapToLong(Long::longValue).toArray();

            TestRecycler recycler = new TestRecycler();
            CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
            try (LongSwissHash hash = new LongSwissHash(recycler, breaker)) {
                assertFalse("empty table is still on the small core", hash.shouldPrefetch());

                int batch = 128;
                int[] batchHashes = new int[batch];
                long[] ids = new long[keys.length];
                boolean reachedPrefetchPath = false;
                for (int off = 0; off < keys.length; off += batch) {
                    int size = Math.min(batch, keys.length - off);
                    if (hash.shouldPrefetch()) {
                        reachedPrefetchPath = true;
                        for (int i = 0; i < size; i++) {
                            batchHashes[i] = LongSwissHash.hash(keys[off + i]);
                            hash.prefetch(batchHashes[i]); // warms cache lines; the return only matters for the JIT
                        }
                        for (int i = 0; i < size; i++) {
                            ids[off + i] = hash.addWithHash(keys[off + i], batchHashes[i]);
                        }
                    } else {
                        for (int i = 0; i < size; i++) {
                            ids[off + i] = hash.add(keys[off + i]);
                        }
                    }
                }

                assertTrue("the big table should have crossed the lowered prefetch threshold", reachedPrefetchPath);
                assertTrue(hash.shouldPrefetch());
                assertThat(hash.size(), equalTo((long) keys.length));

                for (int i = 0; i < keys.length; i++) {
                    assertThat("ids are vended in insertion order", ids[i], equalTo((long) i));
                    assertThat(hash.find(keys[i]), equalTo((long) i));
                    assertThat(hash.get(i), equalTo(keys[i]));
                    assertThat(
                        "re-adding an existing key returns its -1-id encoding",
                        hash.addWithHash(keys[i], LongSwissHash.hash(keys[i])),
                        equalTo(-1 - i)
                    );
                }
            }
            assertThat(recycler.open, hasSize(0));
        } finally {
            LongSwissHash.PREFETCH_THRESHOLD = oldThreshold;
        }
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
        try (LongSwissHash hash = new LongSwissHash(recycler, breaker)) {
            // mask must match the table mask used by LongSwissHash
            int mask = 0xFFFF; // oversized; we only need lower bits locked
            long base = randomLong();

            long[] keys = makeSameBucketKeys(base, mask, count);

            Map<Long, Long> expected = new HashMap<>();
            for (long k : keys) {
                long id = hash.add(k);
                expected.put(k, id);
            }

            // Verify lookups
            for (long k : keys) {
                assertThat(hash.find(k), equalTo(expected.get(k)));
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
        try (LongSwissHash hash = new LongSwissHash(recycler, breaker)) {
            int control = randomIntBetween(1, 120); // avoid EMPTY/SENTINEL values
            long[] keys = makeSameControlDataKeys(control, count);
            Map<Long, Long> expected = new HashMap<>();
            for (long k : keys) {
                long id = hash.add(k);
                expected.put(k, id);
            }

            // All must be findable despite metadata aliasing
            for (long k : keys) {
                assertThat(hash.find(k), equalTo(expected.get(k)));
            }

            // Check iteration completeness
            int seen = 0;
            var itr = hash.iterator();
            while (itr.next()) {
                assertTrue(expected.containsKey(itr.key()));
                seen++;
            }
            assertThat(seen, equalTo(expected.size()));
        }
    }

    public void testEmpty() {
        TestRecycler recycler = new TestRecycler();
        CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
        try (LongSwissHash hash = new LongSwissHash(recycler, breaker)) {
            assertThat(hash.size(), equalTo(0L));
            assertFalse(hash.iterator().next());
        }
    }

    public void testExceedsMaxSize() {
        try (var hash = new LongSwissHash(new TestRecycler(), NoopCircuitBreaker.INSTANCE)) {
            int requested = randomIntBetween(LongSwissHash.MAX_SIZE + 1, Integer.MAX_VALUE);
            var error = expectThrows(IllegalArgumentException.class, () -> hash.ensureCapacity(requested));
            assertThat(error.getMessage(), equalTo("maximum hash size [939524096] exceeded: requested [" + requested + "]"));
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
        try (LongSwissHash hash = new LongSwissHash(recycler, breaker)) {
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
                long id = hash.add(k);
                expected.put(k, id);
            }

            // Validate correctness
            for (long k : keys) {
                assertThat(hash.find(k), equalTo(expected.get(k)));
            }

            // Validate iteration covers all keys
            int total = 0;
            var itr = hash.iterator();
            while (itr.next()) {
                long key = itr.key();
                assertTrue("Iteration returned unexpected key " + key, expected.containsKey(key));
                total++;
            }
            assertThat(total, equalTo(count));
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

    private void assertStatus(LongSwissHash hash) {
        SwissHash.Status status = hash.status();
        assertThat(status.size(), equalTo(count));
        if (expectedGrowCount == 0) {
            assertThat(status.growCount(), equalTo(0));
            assertThat(status.capacity(), equalTo(LongSwissHash.INITIAL_CAPACITY));
            assertThat(status.nextGrowSize(), equalTo((int) (LongSwissHash.INITIAL_CAPACITY * LongSwissHash.SmallCore.FILL_FACTOR)));
        } else {
            assertThat(status.growCount(), equalTo(expectedGrowCount));
            assertThat(status.capacity(), equalTo(LongSwissHash.INITIAL_CAPACITY << expectedGrowCount));
            assertThat(
                status.nextGrowSize(),
                equalTo((int) ((LongSwissHash.INITIAL_CAPACITY << expectedGrowCount) * LongSwissHash.BigCore.FILL_FACTOR))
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

    public void testBulkAddRaw() {
        int oldThreshold = LongSwissHash.PREFETCH_THRESHOLD;
        LongSwissHash.PREFETCH_THRESHOLD = between(1, 512);
        try {
            TestRecycler recycler = new TestRecycler();
            CircuitBreaker bulkBreaker = new LimitedBreaker("bulk", ByteSizeValue.ofMb(16));
            CircuitBreaker scalarBreaker = new LimitedBreaker("scalar", ByteSizeValue.ofMb(16));
            try (
                LongSwissHash bulk = new LongSwissHash(recycler, bulkBreaker);
                LongSwissHash scalar = new LongSwissHash(recycler, scalarBreaker)
            ) {
                int batchLen = 300;
                long[] keys = new long[batchLen];
                int[] rawIds = new int[batchLen];
                // Covers smallCore fallback, transition past PREFETCH_THRESHOLD, multi-chunk prefetch, and intra-batch duplicates.
                for (int b = 0; b < 10; b++) {
                    for (int i = 0; i < batchLen; i++) {
                        long v = (i % 32 == 0 && i > 0) ? (i - 32) + b * 192L : i + b * 192L;
                        keys[i] = v;
                    }
                    bulk.bulkAddRaw(keys, rawIds, batchLen);
                    for (int i = 0; i < batchLen; i++) {
                        int expected = Math.toIntExact(scalar.add(keys[i]));
                        assertThat("batch=" + b + " i=" + i, rawIds[i], equalTo(expected));
                    }
                }
                assertTrue("expected table to cross PREFETCH_THRESHOLD", bulk.shouldPrefetch());
                assertThat(bulk.size(), equalTo(scalar.size()));
                assertThat(
                    "batchHashes must be charged on the breaker once allocated",
                    bulkBreaker.getUsed() - scalarBreaker.getUsed(),
                    equalTo(LongSwissHash.BATCH_HASHES_BYTES)
                );
                assertThat(
                    "batchHashes must be included in ramBytesUsed once allocated",
                    bulk.ramBytesUsed() - scalar.ramBytesUsed(),
                    equalTo(LongSwissHash.BATCH_HASHES_BYTES)
                );
            }
            assertThat("bulk breaker must return to 0 after close", bulkBreaker.getUsed(), equalTo(0L));
            assertThat("scalar breaker must return to 0 after close", scalarBreaker.getUsed(), equalTo(0L));
        } finally {
            LongSwissHash.PREFETCH_THRESHOLD = oldThreshold;
        }
    }

    /**
     * Proves a duplicate-only 512-key batch crossing {@code nextGrowSize} via {@code size + length}
     * does not grow capacity or trip a tight breaker, while genuine new keys past {@code nextGrowSize}
     * still grow and preserve exact raw signed id parity with scalar {@link LongSwissHash#add(long)}.
     */
    public void testBulkAddRawDuplicateBatchNearGrowthBoundary() {
        int oldThreshold = LongSwissHash.PREFETCH_THRESHOLD;
        LongSwissHash.PREFETCH_THRESHOLD = 1;
        try {
            TestRecycler recycler = new TestRecycler();
            long exactBytesAtBoundary;
            int fillSize;
            try (LongSwissHash probe = new LongSwissHash(recycler, new LimitedBreaker("probe", ByteSizeValue.ofMb(64)))) {
                int i = 0;
                while (probe.status() instanceof SwissHash.SmallCoreStatus || probe.status().nextGrowSize() <= 512) {
                    probe.add(i++);
                }
                fillSize = probe.status().nextGrowSize() - 256;
                while (probe.size() < fillSize) {
                    probe.add(i++);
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
                LongSwissHash bulk = new LongSwissHash(recycler, tightBreaker);
                LongSwissHash scalar = new LongSwissHash(recycler, NoopCircuitBreaker.INSTANCE)
            ) {
                for (int i = 0; i < fillSize; i++) {
                    bulk.add(i);
                    scalar.add(i);
                }
                assertTrue("expected prefetch threshold crossed", bulk.shouldPrefetch());
                int capBefore = bulk.status().capacity();
                int growBefore = bulk.status().growCount();
                int nextGrowBefore = bulk.status().nextGrowSize();
                long usedBefore = tightBreaker.getUsed();
                assertEquals(exactBytesAtBoundary, usedBefore);
                assertTrue("expected size + 512 to cross nextGrowSize", bulk.size() + 512 >= nextGrowBefore);
                strictLimit[0] = usedBefore;

                int batchLen = 512;
                long[] keys = new long[batchLen];
                int[] rawIds = new int[batchLen];
                for (int i = 0; i < batchLen; i++) {
                    keys[i] = i;
                }
                bulk.bulkAddRaw(keys, rawIds, batchLen);
                for (int i = 0; i < batchLen; i++) {
                    assertThat("dup i=" + i, rawIds[i], equalTo(Math.toIntExact(scalar.add(keys[i]))));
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
                LongSwissHash bulk = new LongSwissHash(recycler, roomBreaker);
                LongSwissHash scalar = new LongSwissHash(recycler, NoopCircuitBreaker.INSTANCE)
            ) {
                for (int i = 0; i < fillSize; i++) {
                    bulk.add(i);
                    scalar.add(i);
                }
                int growBefore = bulk.status().growCount();
                int capBefore = bulk.status().capacity();
                int batchLen = 512;
                long[] keys = new long[batchLen];
                int[] rawIds = new int[batchLen];
                for (int i = 0; i < batchLen; i++) {
                    keys[i] = (i < 200) ? i : fillSize + i;
                }
                bulk.bulkAddRaw(keys, rawIds, batchLen);
                for (int i = 0; i < batchLen; i++) {
                    assertThat("mixed i=" + i, rawIds[i], equalTo(Math.toIntExact(scalar.add(keys[i]))));
                }
                assertEquals(scalar.size(), bulk.size());
                assertTrue("expected genuine growth past nextGrowSize", bulk.status().growCount() > growBefore);
                assertTrue("expected larger capacity after growth", bulk.status().capacity() > capBefore);
            }
            assertEquals(0L, roomBreaker.getUsed());
        } finally {
            LongSwissHash.PREFETCH_THRESHOLD = oldThreshold;
        }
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
