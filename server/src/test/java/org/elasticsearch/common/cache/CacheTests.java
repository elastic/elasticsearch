/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.cache;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.junit.Before;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;

public class CacheTests extends ESTestCase {
    private int numberOfEntries;

    @Before
    public void initNumberOfEntries() throws Exception {
        numberOfEntries = randomIntBetween(1000, 10000);
        logger.debug("numberOfEntries: {}", numberOfEntries);
    }

    // cache some entries, then randomly lookup keys that do not exist, then check the stats
    public void testCacheStats() {
        AtomicLong evictions = new AtomicLong();
        Set<Integer> keys = new HashSet<>();
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder()
            .setMaximumWeight(numberOfEntries / 2)
            .removalListener(notification -> {
                keys.remove(notification.getKey());
                evictions.incrementAndGet();
            })
            .build();

        for (int i = 0; i < numberOfEntries; i++) {
            // track the keys, which will be removed upon eviction (see the RemovalListener)
            keys.add(i);
            cache.put(i, Integer.toString(i));
        }
        long hits = 0;
        long misses = 0;
        Integer missingKey = 0;
        for (Integer key : keys) {
            --missingKey;
            if (rarely()) {
                misses++;
                cache.get(missingKey);
            } else {
                hits++;
                cache.get(key);
            }
        }
        assertEquals(hits, cache.stats().getHits());
        assertEquals(misses, cache.stats().getMisses());
        assertEquals((long) Math.ceil(numberOfEntries / 2.0), evictions.get());
        assertEquals(evictions.get(), cache.stats().getEvictions());
    }

    // cache some entries in batches of size maximumWeight; for each batch, touch the even entries to affect the
    // ordering; upon the next caching of entries, the entries from the previous batch will be evicted; we can then
    // check that the evicted entries were evicted in LRU order (first the odds in a batch, then the evens in a batch)
    // for each batch
    public void testCacheEvictions() {
        int maximumWeight = randomIntBetween(1, numberOfEntries);
        AtomicLong evictions = new AtomicLong();
        List<Integer> evictedKeys = new ArrayList<>();
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder()
            .setMaximumWeight(maximumWeight)
            .removalListener(notification -> {
                evictions.incrementAndGet();
                evictedKeys.add(notification.getKey());
            })
            .build();
        // cache entries up to numberOfEntries - maximumWeight; all of these entries will ultimately be evicted in
        // batches of size maximumWeight, first the odds in the batch, then the evens in the batch
        List<Integer> expectedEvictions = new ArrayList<>();
        int iterations = (int) Math.ceil((numberOfEntries - maximumWeight) / (1.0 * maximumWeight));
        for (int i = 0; i < iterations; i++) {
            for (int j = i * maximumWeight; j < (i + 1) * maximumWeight && j < numberOfEntries - maximumWeight; j++) {
                cache.put(j, Integer.toString(j));
                if (j % 2 == 1) {
                    expectedEvictions.add(j);
                }
            }
            for (int j = i * maximumWeight; j < (i + 1) * maximumWeight && j < numberOfEntries - maximumWeight; j++) {
                if (j % 2 == 0) {
                    cache.get(j);
                    expectedEvictions.add(j);
                }
            }
        }
        // finish filling the cache
        for (int i = numberOfEntries - maximumWeight; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        assertEquals(numberOfEntries - maximumWeight, evictions.get());
        assertEquals(evictions.get(), cache.stats().getEvictions());

        // assert that the keys were evicted in LRU order
        Set<Integer> keys = new HashSet<>();
        List<Integer> remainingKeys = new ArrayList<>();
        for (Integer key : cache.keys()) {
            keys.add(key);
            remainingKeys.add(key);
        }
        assertEquals(expectedEvictions.size(), evictedKeys.size());
        for (int i = 0; i < expectedEvictions.size(); i++) {
            assertFalse(keys.contains(expectedEvictions.get(i)));
            assertEquals(expectedEvictions.get(i), evictedKeys.get(i));
        }
        for (int i = numberOfEntries - maximumWeight; i < numberOfEntries; i++) {
            assertTrue(keys.contains(i));
            assertEquals(
                numberOfEntries - i + (numberOfEntries - maximumWeight) - 1,
                (int) remainingKeys.get(i - (numberOfEntries - maximumWeight))
            );
        }
    }

    // cache some entries and exceed the maximum weight, then check that the cache has the expected weight and the
    // expected evictions occurred
    public void testWeigher() {
        int maximumWeight = 2 * numberOfEntries;
        int weight = randomIntBetween(2, 10);
        AtomicLong evictions = new AtomicLong();
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder()
            .setMaximumWeight(maximumWeight)
            .weigher((k, v) -> weight)
            .removalListener(notification -> evictions.incrementAndGet())
            .build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        // cache weight should be the largest multiple of weight less than maximumWeight
        assertEquals(weight * (maximumWeight / weight), cache.weight());

        // the number of evicted entries should be the number of entries that fit in the excess weight
        assertEquals((int) Math.ceil((weight - 2) * numberOfEntries / (1.0 * weight)), evictions.get());

        assertEquals(evictions.get(), cache.stats().getEvictions());
    }

    // cache some entries, randomly invalidate some of them, then check that the weight of the cache is correct
    public void testWeight() {
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().weigher((k, v) -> k).build();
        int weight = 0;
        for (int i = 0; i < numberOfEntries; i++) {
            weight += i;
            cache.put(i, Integer.toString(i));
        }
        for (int i = 0; i < numberOfEntries; i++) {
            if (rarely()) {
                weight -= i;
                cache.invalidate(i);
            }
        }
        assertEquals(weight, cache.weight());
    }

    // cache some entries, randomly invalidate some of them, then check that the number of cached entries is correct
    public void testCount() {
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        int count = 0;
        for (int i = 0; i < numberOfEntries; i++) {
            count++;
            cache.put(i, Integer.toString(i));
        }
        for (int i = 0; i < numberOfEntries; i++) {
            if (rarely()) {
                count--;
                cache.invalidate(i);
            }
        }
        assertEquals(count, cache.count());
    }

    // cache some entries, step the clock forward, cache some more entries, step the clock forward and then check that
    // the first batch of cached entries expired and were removed
    public void testExpirationAfterAccess() {
        AtomicLong now = new AtomicLong();
        Cache<Integer, String> cache = new Cache<Integer, String>() {
            @Override
            protected long now() {
                return now.get();
            }
        };
        cache.setExpireAfterAccessNanos(1);
        List<Integer> evictedKeys = new ArrayList<>();
        cache.setRemovalListener(notification -> {
            assertEquals(RemovalNotification.RemovalReason.EVICTED, notification.getRemovalReason());
            evictedKeys.add(notification.getKey());
        });
        now.set(0);
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        now.set(1);
        for (int i = numberOfEntries; i < 2 * numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        now.set(2);
        cache.refresh();
        assertEquals(numberOfEntries, cache.count());
        for (int i = 0; i < evictedKeys.size(); i++) {
            assertEquals(i, (int) evictedKeys.get(i));
        }
        Set<Integer> remainingKeys = new HashSet<>();
        for (Integer key : cache.keys()) {
            remainingKeys.add(key);
        }
        for (int i = numberOfEntries; i < 2 * numberOfEntries; i++) {
            assertTrue(remainingKeys.contains(i));
        }
    }

    public void testSimpleExpireAfterAccess() {
        AtomicLong now = new AtomicLong();
        Cache<Integer, String> cache = new Cache<Integer, String>() {
            @Override
            protected long now() {
                return now.get();
            }
        };
        cache.setExpireAfterAccessNanos(1);
        now.set(0);
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        for (int i = 0; i < numberOfEntries; i++) {
            assertEquals(cache.get(i), Integer.toString(i));
        }
        now.set(2);
        for (int i = 0; i < numberOfEntries; i++) {
            assertNull(cache.get(i));
        }
    }

    public void testExpirationAfterWrite() {
        AtomicLong now = new AtomicLong();
        Cache<Integer, String> cache = new Cache<Integer, String>() {
            @Override
            protected long now() {
                return now.get();
            }
        };
        cache.setExpireAfterWriteNanos(1);
        List<Integer> evictedKeys = new ArrayList<>();
        cache.setRemovalListener(notification -> {
            assertEquals(RemovalNotification.RemovalReason.EVICTED, notification.getRemovalReason());
            evictedKeys.add(notification.getKey());
        });
        now.set(0);
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        now.set(1);
        for (int i = numberOfEntries; i < 2 * numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        now.set(2);
        for (int i = 0; i < numberOfEntries; i++) {
            cache.get(i);
        }
        cache.refresh();
        assertEquals(numberOfEntries, cache.count());
        for (int i = 0; i < evictedKeys.size(); i++) {
            assertEquals(i, (int) evictedKeys.get(i));
        }
        Set<Integer> remainingKeys = new HashSet<>();
        for (Integer key : cache.keys()) {
            remainingKeys.add(key);
        }
        for (int i = numberOfEntries; i < 2 * numberOfEntries; i++) {
            assertTrue(remainingKeys.contains(i));
        }
    }

    public void testComputeIfAbsentAfterExpiration() throws ExecutionException {
        AtomicLong now = new AtomicLong();
        Cache<Integer, String> cache = new Cache<Integer, String>() {
            @Override
            protected long now() {
                return now.get();
            }
        };
        cache.setExpireAfterAccessNanos(1);
        now.set(0);
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i) + "-first");
        }
        now.set(2);
        for (int i = 0; i < numberOfEntries; i++) {
            cache.computeIfAbsent(i, k -> Integer.toString(k) + "-second");
        }
        for (int i = 0; i < numberOfEntries; i++) {
            assertEquals(i + "-second", cache.get(i));
        }
        assertEquals(numberOfEntries, cache.stats().getEvictions());
    }

    public void testComputeIfAbsentDeadlock() throws InterruptedException {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder()
            .setExpireAfterAccess(TimeValue.timeValueNanos(1))
            .build();
        startInParallel(randomIntBetween(2, 32), i -> {
            for (int j = 0; j < numberOfEntries; j++) {
                try {
                    cache.computeIfAbsent(0, k -> Integer.toString(k));
                } catch (final ExecutionException e) {
                    throw new AssertionError(e);
                }
            }
        });
    }

    // randomly promote some entries, step the clock forward, then check that the promoted entries remain and the
    // non-promoted entries were removed
    public void testPromotion() {
        AtomicLong now = new AtomicLong();
        Cache<Integer, String> cache = new Cache<Integer, String>() {
            @Override
            protected long now() {
                return now.get();
            }
        };
        cache.setExpireAfterAccessNanos(1);
        now.set(0);
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        now.set(1);
        Set<Integer> promotedKeys = new HashSet<>();
        for (int i = 0; i < numberOfEntries; i++) {
            if (rarely()) {
                cache.get(i);
                promotedKeys.add(i);
            }
        }
        now.set(2);
        cache.refresh();
        assertEquals(promotedKeys.size(), cache.count());
        for (int i = 0; i < numberOfEntries; i++) {
            if (promotedKeys.contains(i)) {
                assertNotNull(cache.get(i));
            } else {
                assertNull(cache.get(i));
            }
        }
    }

    // randomly invalidate some cached entries, then check that a lookup for each of those and only those keys is null
    public void testInvalidate() {
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        Set<Integer> keys = new HashSet<>();
        for (Integer key : cache.keys()) {
            if (rarely()) {
                cache.invalidate(key);
                keys.add(key);
            }
        }
        for (int i = 0; i < numberOfEntries; i++) {
            if (keys.contains(i)) {
                assertNull(cache.get(i));
            } else {
                assertNotNull(cache.get(i));
            }
        }
    }

    // randomly invalidate some cached entries, then check that we receive invalidate notifications for those and only
    // those entries
    public void testNotificationOnInvalidate() {
        Set<Integer> notifications = new HashSet<>();
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().removalListener(notification -> {
            assertEquals(RemovalNotification.RemovalReason.INVALIDATED, notification.getRemovalReason());
            notifications.add(notification.getKey());
        }).build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        Set<Integer> invalidated = new HashSet<>();
        for (int i = 0; i < numberOfEntries; i++) {
            if (rarely()) {
                cache.invalidate(i);
                invalidated.add(i);
            }
        }
        assertEquals(notifications, invalidated);
    }

    // randomly invalidate some cached entries, then check that a lookup for each of those and only those keys is null
    public void testInvalidateWithValue() {
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        Set<Integer> keys = new HashSet<>();
        for (Integer key : cache.keys()) {
            if (rarely()) {
                if (randomBoolean()) {
                    cache.invalidate(key, key.toString());
                    keys.add(key);
                } else {
                    // invalidate with incorrect value
                    cache.invalidate(key, Integer.toString(key + randomIntBetween(2, 10)));
                }
            }
        }
        for (int i = 0; i < numberOfEntries; i++) {
            if (keys.contains(i)) {
                assertNull(cache.get(i));
            } else {
                assertNotNull(cache.get(i));
            }
        }
    }

    // randomly invalidate some cached entries, then check that we receive invalidate notifications for those and only
    // those entries
    public void testNotificationOnInvalidateWithValue() {
        Set<Integer> notifications = new HashSet<>();
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().removalListener(notification -> {
            assertEquals(RemovalNotification.RemovalReason.INVALIDATED, notification.getRemovalReason());
            notifications.add(notification.getKey());
        }).build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        Set<Integer> invalidated = new HashSet<>();
        for (int i = 0; i < numberOfEntries; i++) {
            if (rarely()) {
                if (randomBoolean()) {
                    cache.invalidate(i, Integer.toString(i));
                    invalidated.add(i);
                } else {
                    // invalidate with incorrect value
                    cache.invalidate(i, Integer.toString(i + randomIntBetween(2, 10)));
                }
            }
        }
        assertEquals(notifications, invalidated);
    }

    // invalidate all cached entries, then check that the cache is empty
    public void testInvalidateAll() {
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        cache.invalidateAll();
        assertEquals(0, cache.count());
        assertEquals(0, cache.weight());
    }

    // invalidate all cached entries, then check that we receive invalidate notifications for all entries
    public void testNotificationOnInvalidateAll() {
        Set<Integer> notifications = new HashSet<>();
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().removalListener(notification -> {
            assertEquals(RemovalNotification.RemovalReason.INVALIDATED, notification.getRemovalReason());
            notifications.add(notification.getKey());
        }).build();
        Set<Integer> invalidated = new HashSet<>();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
            invalidated.add(i);
        }
        cache.invalidateAll();
        assertEquals(invalidated, notifications);
    }

    // invalidate the entries matching a random predicate, then check that exactly those entries are gone and notified
    public void testRemoveIf() {
        Set<Integer> notifications = new HashSet<>();
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().removalListener(notification -> {
            assertEquals(RemovalNotification.RemovalReason.INVALIDATED, notification.getRemovalReason());
            notifications.add(notification.getKey());
        }).build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        final int modulus = randomIntBetween(1, 10);
        Set<Integer> invalidated = new HashSet<>();
        for (int i = 0; i < numberOfEntries; i++) {
            if (i % modulus == 0) {
                invalidated.add(i);
            }
        }
        cache.removeIf(key -> key % modulus == 0);
        assertEquals(invalidated, notifications);
        assertEquals(numberOfEntries - invalidated.size(), cache.count());
        assertEquals(numberOfEntries - invalidated.size(), cache.weight());
        for (int i = 0; i < numberOfEntries; i++) {
            if (invalidated.contains(i)) {
                assertNull(cache.get(i));
            } else {
                assertNotNull(cache.get(i));
            }
        }
    }

    // a predicate that throws part way through must not leave entries removed from a segment but still linked and counted
    public void testRemoveIfWithThrowingPredicate() {
        Set<Integer> notifications = new HashSet<>();
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder()
            .removalListener(notification -> notifications.add(notification.getKey()))
            .build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        // the first tested key matches and the second throws; with far more entries than segments both are in the same segment
        final AtomicInteger calls = new AtomicInteger();
        expectThrows(IllegalStateException.class, () -> cache.removeIf(key -> {
            if (calls.incrementAndGet() == 2) {
                throw new IllegalStateException("poison");
            }
            return true;
        }));
        assertEquals(numberOfEntries, cache.count());
        assertThat(notifications, empty());
        for (int i = 0; i < numberOfEntries; i++) {
            assertNotNull("key [" + i + "] was removed by a removeIf that threw", cache.get(i));
        }
        cache.removeIf(key -> true);
        assertEquals(0, cache.count());
        assertEquals(numberOfEntries, notifications.size());
    }

    // reads promote entries in the LRU list, which must not make removeIf skip any matching entry
    public void testRemoveIfWithConcurrentReads() throws Exception {
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        final int numberOfReaders = randomIntBetween(2, 8);
        final CountDownLatch readersStarted = new CountDownLatch(numberOfReaders);
        final AtomicBoolean done = new AtomicBoolean();
        final List<Thread> readers = new ArrayList<>();
        for (int i = 0; i < numberOfReaders; i++) {
            final Random random = new Random(random().nextLong());
            final Thread reader = new Thread(() -> {
                cache.get(random.nextInt(numberOfEntries));
                readersStarted.countDown();
                while (done.get() == false) {
                    cache.get(random.nextInt(numberOfEntries));
                }
            });
            reader.start();
            readers.add(reader);
        }
        safeAwait(readersStarted);
        try {
            cache.removeIf(key -> key % 2 == 0);
        } finally {
            done.set(true);
            for (Thread reader : readers) {
                reader.join();
            }
        }
        for (int i = 0; i < numberOfEntries; i++) {
            if (i % 2 == 0) {
                assertNull("key [" + i + "] survived removeIf", cache.get(i));
            } else {
                assertNotNull(cache.get(i));
            }
        }
        assertEquals(numberOfEntries / 2, cache.count());
    }

    // randomly replace some entries, increasing the weight by 1 for each replacement, then count that the cache size
    // is correct
    public void testReplaceRecomputesSize() {
        class Value {
            private String value;
            private long weight;

            Value(String value, long weight) {
                this.value = value;
                this.weight = weight;
            }

            @Override
            public boolean equals(Object o) {
                if (this == o) return true;
                if (o == null || getClass() != o.getClass()) return false;

                Value that = (Value) o;

                return value.equals(that.value);
            }

            @Override
            public int hashCode() {
                return value.hashCode();
            }
        }
        Cache<Integer, Value> cache = CacheBuilder.<Integer, Value>builder().weigher((k, s) -> s.weight).build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, new Value(Integer.toString(i), 1));
        }
        assertEquals(numberOfEntries, cache.count());
        assertEquals(numberOfEntries, cache.weight());
        int replaced = 0;
        for (int i = 0; i < numberOfEntries; i++) {
            if (rarely()) {
                replaced++;
                cache.put(i, new Value(Integer.toString(i), 2));
            }
        }
        assertEquals(numberOfEntries, cache.count());
        assertEquals(numberOfEntries + replaced, cache.weight());
    }

    // randomly replace some entries, then check that we received replacement notifications for those and only those
    // entries
    public void testNotificationOnReplace() {
        Set<Integer> notifications = new HashSet<>();
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().removalListener(notification -> {
            assertEquals(RemovalNotification.RemovalReason.REPLACED, notification.getRemovalReason());
            notifications.add(notification.getKey());
        }).build();
        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }
        Set<Integer> replacements = new HashSet<>();
        for (int i = 0; i < numberOfEntries; i++) {
            if (rarely()) {
                cache.put(i, Integer.toString(i) + Integer.toString(i));
                replacements.add(i);
            }
        }
        assertEquals(replacements, notifications);
    }

    public void testComputeIfAbsentLoadsSuccessfully() {
        Map<Integer, Integer> map = new HashMap<>();
        Cache<Integer, Integer> cache = CacheBuilder.<Integer, Integer>builder().build();
        for (int i = 0; i < numberOfEntries; i++) {
            try {
                cache.computeIfAbsent(i, k -> {
                    int value = randomInt();
                    map.put(k, value);
                    return value;
                });
            } catch (ExecutionException e) {
                throw new AssertionError(e);
            }
        }
        for (int i = 0; i < numberOfEntries; i++) {
            assertEquals(map.get(i), cache.get(i));
        }
    }

    public void testComputeIfAbsentCallsOnce() throws InterruptedException {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        AtomicReferenceArray<Object> flags = new AtomicReferenceArray<>(numberOfEntries);
        for (int j = 0; j < numberOfEntries; j++) {
            flags.set(j, false);
        }
        CopyOnWriteArrayList<ExecutionException> failures = new CopyOnWriteArrayList<>();
        startInParallel(randomIntBetween(2, 32), i -> {
            for (int j = 0; j < numberOfEntries; j++) {
                try {
                    cache.computeIfAbsent(j, key -> {
                        assertTrue(flags.compareAndSet(key, false, true));
                        return Integer.toString(key);
                    });
                } catch (ExecutionException e) {
                    failures.add(e);
                    break;
                }
            }
        });
        assertThat(failures, is(empty()));
    }

    public void testComputeIfAbsentThrowsExceptionIfLoaderReturnsANullValue() {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        try {
            cache.computeIfAbsent(1, k -> null);
            fail("expected ExecutionException");
        } catch (ExecutionException e) {
            assertThat(e.getCause(), instanceOf(NullPointerException.class));
        }
    }

    public void testDependentKeyDeadlock() throws InterruptedException {
        class Key {
            private final int key;

            Key(int key) {
                this.key = key;
            }

            @Override
            public boolean equals(Object o) {
                if (this == o) return true;
                if (o == null || getClass() != o.getClass()) return false;

                Key key1 = (Key) o;

                return key == key1.key;

            }

            @Override
            public int hashCode() {
                return key % 2;
            }
        }

        int numberOfThreads = randomIntBetween(2, 32);
        final Cache<Key, Integer> cache = CacheBuilder.<Key, Integer>builder().build();

        CopyOnWriteArrayList<ExecutionException> failures = new CopyOnWriteArrayList<>();
        AtomicBoolean reachedTimeLimit = new AtomicBoolean();

        CyclicBarrier barrier = new CyclicBarrier(1 + numberOfThreads);
        CountDownLatch deadlockLatch = new CountDownLatch(numberOfThreads);
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < numberOfThreads; i++) {
            Thread thread = new Thread(() -> {
                try {
                    safeAwait(barrier);
                    Random random = new Random(random().nextLong());
                    for (int j = 0; j < numberOfEntries && reachedTimeLimit.get() == false; j++) {
                        Key key = new Key(random.nextInt(numberOfEntries));
                        try {
                            cache.computeIfAbsent(key, k -> {
                                if (k.key == 0) {
                                    return 0;
                                } else {
                                    Integer value = cache.get(new Key(k.key / 2));
                                    return value != null ? value : 0;
                                }
                            });
                        } catch (ExecutionException e) {
                            failures.add(e);
                            break;
                        }
                    }
                } finally {
                    // successfully avoided deadlock, release the main thread
                    deadlockLatch.countDown();
                }
            });
            threads.add(thread);
            thread.start();
        }

        AtomicBoolean deadlock = new AtomicBoolean();
        assert deadlock.get() == false;

        // start a watchdog service
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
        scheduler.scheduleAtFixedRate(() -> {
            Set<Long> ids = threads.stream().map(t -> t.getId()).collect(Collectors.toSet());
            ThreadMXBean mxBean = ManagementFactory.getThreadMXBean();
            long[] deadlockedThreads = mxBean.findDeadlockedThreads();
            if (deadlock.get() == false && deadlockedThreads != null) {
                for (long deadlockedThread : deadlockedThreads) {
                    // ensure that we detected deadlock on our threads
                    if (ids.contains(deadlockedThread)) {
                        deadlock.set(true);
                        // release the main test thread to fail the test
                        for (int i = 0; i < numberOfThreads; i++) {
                            deadlockLatch.countDown();
                        }
                        break;
                    }
                }
            }
        }, 1, 1, TimeUnit.SECONDS);

        // everything is setup, release the hounds
        safeAwait(barrier);

        // run the test for a limited amount of time; if threads are still running after that, let them know and exit gracefully
        if (deadlockLatch.await(1, TimeUnit.SECONDS) == false) {
            reachedTimeLimit.set(true);
        }

        // wait for either deadlock to be detected or the threads to terminate (end operations or time limit reached)
        safeAwait(deadlockLatch);

        // shutdown the watchdog service
        scheduler.shutdown();

        assertThat(failures, is(empty()));

        assertFalse("deadlock", deadlock.get());
    }

    public void testCachePollution() throws InterruptedException {
        int numberOfThreads = randomIntBetween(2, 32);
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        startInParallel(numberOfThreads, i -> {
            Random random = new Random(random().nextLong());
            for (int j = 0; j < numberOfEntries; j++) {
                Integer key = random.nextInt(numberOfEntries);
                boolean first;
                boolean second;
                do {
                    first = random.nextBoolean();
                    second = random.nextBoolean();
                } while (first && second);
                if (first) {
                    try {
                        cache.computeIfAbsent(key, k -> {
                            if (random.nextBoolean()) {
                                return Integer.toString(k);
                            } else {
                                throw new Exception("testCachePollution");
                            }
                        });
                    } catch (ExecutionException e) {
                        assertNotNull(e.getCause());
                        assertThat(e.getCause(), instanceOf(Exception.class));
                        assertEquals("testCachePollution", e.getCause().getMessage());
                    }
                } else if (second) {
                    cache.invalidate(key);
                } else {
                    cache.get(key);
                }
            }
        });
    }

    public void testExceptionThrownDuringConcurrentComputeIfAbsent() throws InterruptedException {
        final Cache<String, String> cache = CacheBuilder.<String, String>builder().build();
        final String key = randomAlphaOfLengthBetween(2, 32);
        startInParallel(randomIntBetween(2, 32), i -> {
            for (int j = 0; j < numberOfEntries; j++) {
                try {
                    String value = cache.computeIfAbsent(key, k -> { throw new RuntimeException("failed to load"); });
                    fail("expected exception but got: " + value);
                } catch (ExecutionException e) {
                    assertNotNull(e.getCause());
                    assertThat(e.getCause(), instanceOf(RuntimeException.class));
                    assertEquals(e.getCause().getMessage(), "failed to load");
                }
            }
        });
    }

    // test that the cache is not corrupted under lots of concurrent modifications, even hitting the same key
    // here be dragons: this test did catch one subtle bug during development; do not remove lightly
    public void testTorture() throws InterruptedException {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().setMaximumWeight(1000).weigher((k, v) -> 2).build();
        startInParallel(randomIntBetween(2, 32), i -> {
            Random random = new Random(random().nextLong());
            for (int j = 0; j < numberOfEntries; j++) {
                Integer key = random.nextInt(numberOfEntries);
                cache.put(key, Integer.toString(j));
            }
        });
        cache.refresh();
        assertEquals(500, cache.count());
    }

    public void testRemoveUsingValuesIterator() {
        final List<RemovalNotification<Integer, String>> removalNotifications = new ArrayList<>();
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder()
            .setMaximumWeight(numberOfEntries)
            .removalListener(removalNotifications::add)
            .build();

        for (int i = 0; i < numberOfEntries; i++) {
            cache.put(i, Integer.toString(i));
        }

        assertThat(removalNotifications.size(), is(0));
        final List<String> expectedRemovals = new ArrayList<>();
        Iterator<String> valueIterator = cache.values().iterator();
        while (valueIterator.hasNext()) {
            String value = valueIterator.next();
            if (randomBoolean()) {
                valueIterator.remove();
                expectedRemovals.add(value);
            }
        }

        assertEquals(expectedRemovals.size(), removalNotifications.size());
        for (int i = 0; i < expectedRemovals.size(); i++) {
            assertEquals(expectedRemovals.get(i), removalNotifications.get(i).getValue());
            assertEquals(RemovalNotification.RemovalReason.INVALIDATED, removalNotifications.get(i).getRemovalReason());
        }
    }

    public void testComputeIfAbsentWithoutCancellationRegistrar() throws ExecutionException {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();

        String result = cache.computeIfAbsent(1, k -> "value-" + k, null);
        assertEquals("value-1", result);
        assertEquals("value-1", cache.get(1));
    }

    public void testComputeIfAbsentCancellationOnAlreadyCompletedFuture() throws Exception {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        cache.put(1, "existing-value");

        AtomicBoolean callbackCalled = new AtomicBoolean(false);
        String result = cache.computeIfAbsent(1, k -> "new-value", callback -> {
            callbackCalled.set(true);
            // Even if we call the callback, it shouldn't matter since value exists
            callback.run();
        });

        assertEquals("existing-value", result);
        assertFalse("Cancellation callback should not be registered on already-completed future", callbackCalled.get());
    }

    public void testComputeIfAbsentWithCancellationDuringInitialLookupWait() throws Exception {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();

        CountDownLatch computeStarted = new CountDownLatch(1);
        CountDownLatch cancelTriggered = new CountDownLatch(1);
        CountDownLatch computeComplete = new CountDownLatch(1);

        // Thread 1: Start computing a value but block
        AtomicReference<Exception> threadException = new AtomicReference<>();
        Thread computingThread = new Thread(() -> {
            try {
                cache.computeIfAbsent(1, k -> {
                    computeStarted.countDown();
                    safeAwait(cancelTriggered);
                    return "computed-value";
                });
            } catch (ExecutionException e) {
                threadException.set(e);
            } finally {
                computeComplete.countDown();
            }
        });
        computingThread.start();
        safeAwait(computeStarted);

        // Thread 2: Get the same key with cancellation
        AtomicBoolean wasCancelled = new AtomicBoolean(false);
        AtomicBoolean waitingLoaderInvoked = new AtomicBoolean(false);
        Thread waitingThread = new Thread(() -> {
            try {
                AtomicBoolean cancelled = new AtomicBoolean(false);
                cache.computeIfAbsent(1, k -> {
                    waitingLoaderInvoked.set(true);
                    return "should-not-be-called";
                }, cancellationCallback -> {
                    new Thread(() -> {
                        try {
                            Thread.sleep(50);
                            cancelled.set(true);
                            cancellationCallback.run();
                        } catch (InterruptedException e) {
                            // ignore
                        }
                    }).start();
                });
                fail("Expected TaskCancelledException");
            } catch (TaskCancelledException e) {
                wasCancelled.set(true);
                assertThat(e.getMessage(), containsString("Cache wait cancelled"));
            } catch (ExecutionException e) {
                threadException.set(e);
            }
        });
        waitingThread.start();
        waitingThread.join(5000);

        assertFalse("Waiting thread should have completed", waitingThread.isAlive());
        assertTrue("Waiting thread should have been cancelled", wasCancelled.get());
        assertFalse("Waiting thread must not invoke loader when waiting on existing in-flight computation", waitingLoaderInvoked.get());

        cancelTriggered.countDown();
        safeAwait(computeComplete);
        computingThread.join(5000);

        assertEquals("computed-value", cache.get(1));
        assertNull("No exception should have been thrown by computing thread", threadException.get());
    }

    public void testComputeIfAbsentPropagatesLoaderExceptionToWaitingThreadWithCancellationRegistrar() throws Exception {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();

        CountDownLatch computeStarted = new CountDownLatch(1);
        CountDownLatch allowFailure = new CountDownLatch(1);
        CountDownLatch cancellationRegistered = new CountDownLatch(1);

        AtomicReference<Throwable> computingThreadResult = new AtomicReference<>();
        Thread computingThread = new Thread(() -> {
            try {
                cache.computeIfAbsent(1, k -> {
                    computeStarted.countDown();
                    safeAwait(allowFailure);
                    throw new IllegalStateException("failed to load");
                });
                computingThreadResult.set(new AssertionError("expected ExecutionException"));
            } catch (ExecutionException e) {
                computingThreadResult.set(e);
            }
        });
        computingThread.start();
        safeAwait(computeStarted);

        AtomicReference<Throwable> waitingThreadResult = new AtomicReference<>();
        Thread waitingThread = new Thread(() -> {
            try {
                cache.computeIfAbsent(
                    1,
                    k -> { throw new IllegalStateException("failed to load"); },
                    cancellationCallback -> cancellationRegistered.countDown()
                );
                waitingThreadResult.set(new AssertionError("expected ExecutionException"));
            } catch (ExecutionException | TaskCancelledException e) {
                waitingThreadResult.set(e);
            }
        });
        waitingThread.start();

        safeAwait(cancellationRegistered);
        allowFailure.countDown();

        computingThread.join(5000);
        waitingThread.join(5000);

        assertFalse("Computing thread should have completed", computingThread.isAlive());
        assertFalse("Waiting thread should have completed", waitingThread.isAlive());
        assertThat(computingThreadResult.get(), instanceOf(ExecutionException.class));
        assertThat(computingThreadResult.get().getCause(), instanceOf(IllegalStateException.class));
        assertEquals("failed to load", computingThreadResult.get().getCause().getMessage());

        assertThat(waitingThreadResult.get(), instanceOf(ExecutionException.class));
        assertThat(waitingThreadResult.get().getCause(), instanceOf(IllegalStateException.class));
        assertEquals("failed to load", waitingThreadResult.get().getCause().getMessage());
    }

    public void testConcurrentComputeIfAbsentWithCancellation() throws InterruptedException {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        int numberOfThreads = randomIntBetween(4, 16);
        int keysToCompute = randomIntBetween(10, 50);

        CopyOnWriteArrayList<Exception> failures = new CopyOnWriteArrayList<>();
        AtomicLong cancellations = new AtomicLong();
        AtomicLong successes = new AtomicLong();

        startInParallel(numberOfThreads, threadIndex -> {
            Random random = new Random(random().nextLong());
            for (int j = 0; j < keysToCompute; j++) {
                int key = random.nextInt(keysToCompute);
                try {
                    AtomicBoolean shouldCancel = new AtomicBoolean(random.nextInt(10) == 0); // 10% chance
                    cache.computeIfAbsent(key, k -> {
                        if (random.nextBoolean()) {
                            try {
                                Thread.sleep(random.nextInt(5));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return "value-" + k;
                    }, callback -> {
                        if (shouldCancel.get()) {
                            new Thread(() -> {
                                try {
                                    Thread.sleep(random.nextInt(10));
                                    callback.run();
                                } catch (InterruptedException e) {
                                    // ignore
                                }
                            }).start();
                        }
                    });
                    successes.incrementAndGet();
                } catch (TaskCancelledException e) {
                    cancellations.incrementAndGet();
                } catch (ExecutionException e) {
                    failures.add(e);
                }
            }
        });

        assertThat("No unexpected failures", failures, is(empty()));

        // Verify cache
        for (int key = 0; key < keysToCompute; key++) {
            String value = cache.get(key);
            if (value != null) {
                assertEquals("value-" + key, value);
            }
        }
    }

    public void testNoCancellationRegistrarDoesNotDeadlock() throws Exception {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        var computation = new SlowComputation(cache, 1, "computed-value");

        // thread2: Waits with null cancellationRegistrar — no early-exit path
        CountDownLatch waitingFinished = new CountDownLatch(1);
        AtomicReference<String> waitingResult = new AtomicReference<>();
        AtomicReference<Throwable> waitingError = new AtomicReference<>();
        Thread waitingThread = new Thread(() -> {
            try {
                waitingResult.set(cache.computeIfAbsent(1, k -> "should-not-run", null));
            } catch (ExecutionException | TaskCancelledException e) {
                waitingError.set(e);
            } finally {
                waitingFinished.countDown();
            }
        });
        waitingThread.start();

        // thread1: finish computation
        computation.complete();

        // thread2: no deadlock
        assertTrue("Thread must unblock once future completes (no deadlock)", waitingFinished.await(5, TimeUnit.SECONDS));
        assertNull("No exception expected", waitingError.get());
        assertEquals("computed-value", waitingResult.get());
    }

    public void testBlockOnFutureSynchronousCancellation() throws Exception {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        var computation = new SlowComputation(cache, 1, "computed-value");

        // thread2: Waits with a registrar that fires the cancellation callback
        AtomicReference<Throwable> waitingError = new AtomicReference<>();
        CountDownLatch waitingFinished = new CountDownLatch(1);
        Thread waitingThread = new Thread(() -> {
            try {
                cache.computeIfAbsent(1, k -> "should-not-run", Runnable::run);
                fail("Expected TaskCancelledException");
            } catch (TaskCancelledException | ExecutionException e) {
                waitingError.set(e);
            } finally {
                waitingFinished.countDown();
            }
        });
        waitingThread.start();

        assertTrue("Waiting thread must exit on synchronous cancellation", waitingFinished.await(5, TimeUnit.SECONDS));
        assertThat(waitingError.get(), instanceOf(TaskCancelledException.class));
        assertThat(waitingError.get().getMessage(), containsString("Cache wait cancelled"));

        computation.completeAndJoin();
    }

    public void testBlockOnFutureNullRegistrarNoDeadlockOnLoaderFailure() throws Exception {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();

        CountDownLatch computeStarted = new CountDownLatch(1);
        CountDownLatch allowFailure = new CountDownLatch(1);
        CountDownLatch waitingBlocked = new CountDownLatch(1);

        AtomicReference<Throwable> computingError = new AtomicReference<>();

        // thread1: computing thread throws
        Thread computingThread = new Thread(() -> {
            try {
                cache.computeIfAbsent(1, k -> {
                    computeStarted.countDown();
                    safeAwait(allowFailure);
                    throw new IllegalStateException("loader-failure");
                });
            } catch (ExecutionException e) {
                computingError.set(e);
            }
        });
        computingThread.start();
        safeAwait(computeStarted);

        // thread2: null registrar, blocks until future resolves (or retries on failure)
        AtomicReference<Throwable> waitingError = new AtomicReference<>();
        AtomicReference<String> waitingResult = new AtomicReference<>();
        CountDownLatch waitingFinished = new CountDownLatch(1);
        Thread waitingThread = new Thread(() -> {
            waitingBlocked.countDown();
            try {
                waitingResult.set(cache.computeIfAbsent(1, k -> "retried-value", null));
            } catch (ExecutionException e) {
                waitingError.set(e);
            } finally {
                waitingFinished.countDown();
            }
        });
        waitingThread.start();
        allowFailure.countDown();

        assertTrue("Waiting thread must unblock after loader failure (no deadlock)", waitingFinished.await(5, TimeUnit.SECONDS));
        computingThread.join(5000);

        assertThat(computingError.get(), instanceOf(ExecutionException.class));
        assertThat(computingError.get().getCause(), instanceOf(IllegalStateException.class));
        assertEquals("loader-failure", computingError.get().getCause().getMessage());

        if (waitingError.get() != null) {
            assertThat(waitingError.get(), instanceOf(ExecutionException.class));
            assertThat(waitingError.get().getCause(), instanceOf(IllegalStateException.class));
        } else {
            assertNotNull("Waiting thread must have a result if no exception", waitingResult.get());
        }
    }

    public void testBlockOnFutureInterruptedWhileWaiting() throws Exception {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        var computation = new SlowComputation(cache, 1, "computed-value");

        // thread 2: waits with no cancellationRegistrar, will be interrupted externally
        AtomicBoolean interruptFlagPreserved = new AtomicBoolean(false);
        AtomicBoolean threwIllegalState = new AtomicBoolean(false);
        CountDownLatch waitingStarted = new CountDownLatch(1);
        CountDownLatch waitingFinished = new CountDownLatch(1);
        Thread waitingThread = new Thread(() -> {
            try {
                waitingStarted.countDown();
                cache.computeIfAbsent(1, k -> "should-not-run", null);
            } catch (IllegalStateException e) {
                threwIllegalState.set(true);
                interruptFlagPreserved.set(Thread.currentThread().isInterrupted());
            } catch (ExecutionException e) {
                // unexpected
            } finally {
                waitingFinished.countDown();
            }
        });
        waitingThread.start();
        safeAwait(waitingStarted);
        waitingThread.interrupt();

        assertTrue("Waiting thread must exit after interrupt", waitingFinished.await(5, TimeUnit.SECONDS));
        assertTrue("InterruptedException path must have been taken", threwIllegalState.get());
        assertTrue("Interrupt flag must be preserved", interruptFlagPreserved.get());

        computation.completeAndJoin();
    }

    public void testBlockOnFutureLateRegistrarDoesNotOverrideResult() throws Exception {
        final Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        var computation = new SlowComputation(cache, 1, "computed-value");

        CountDownLatch waitingBlocked = new CountDownLatch(1);
        AtomicReference<Runnable> capturedCancellationCallback = new AtomicReference<>();

        // thread 2: waits and captures the cancellation callback without invoking it yet
        AtomicReference<String> waitingResult = new AtomicReference<>();
        AtomicReference<Throwable> waitingError = new AtomicReference<>();
        CountDownLatch waitingFinished = new CountDownLatch(1);
        Thread waitingThread = new Thread(() -> {
            try {
                waitingResult.set(cache.computeIfAbsent(1, k -> "should-not-run", callback -> {
                    capturedCancellationCallback.set(callback);
                    waitingBlocked.countDown();
                }));
            } catch (TaskCancelledException | ExecutionException e) {
                waitingError.set(e);
            } finally {
                waitingFinished.countDown();
            }
        });
        waitingThread.start();
        safeAwait(waitingBlocked);
        computation.complete();

        assertTrue("Waiting thread must unblock when future completes", waitingFinished.await(5, TimeUnit.SECONDS));
        assertNotNull(capturedCancellationCallback.get());

        assertNull("No exception expected — future completed before cancellation fired", waitingError.get());
        assertEquals("computed-value", waitingResult.get());

        computation.join();
    }

    /**
     * A slow in-flight computation on a background thread. The loader blocks until
     * {@link #complete()} is called, letting tests set up waiting threads first.
     * Construction starts the thread and blocks the caller until the loader is entered.
     */
    private final class SlowComputation {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch allowComplete = new CountDownLatch(1);
        final Thread thread;

        SlowComputation(Cache<Integer, String> cache, int key, String value) {
            thread = new Thread(() -> {
                try {
                    cache.computeIfAbsent(key, k -> {
                        started.countDown();
                        safeAwait(allowComplete);
                        return value;
                    });
                } catch (ExecutionException e) {
                    throw new RuntimeException(e);
                }
            });
            thread.start();
            safeAwait(started);
        }

        void complete() {
            allowComplete.countDown();
        }

        void join() throws InterruptedException {
            thread.join(5000);
        }

        void completeAndJoin() throws InterruptedException {
            complete();
            join();
        }
    }

    // T1
    public void testGetIfCompletedSkipsInFlightLoadWithoutBlocking() throws Exception {
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
        var computation = new SlowComputation(cache, 1, "loaded");
        CountDownLatch probeDone = new CountDownLatch(1);
        AtomicReference<String> probed = new AtomicReference<>("unset");
        Thread probe = new Thread(() -> {
            try {
                probed.set(cache.getIfCompleted(1));
            } finally {
                probeDone.countDown();
            }
        });
        try {
            probe.start();
            assertTrue("in-flight probe must return without waiting for loader", probeDone.await(5, TimeUnit.SECONDS));
            assertNull("in-flight compute must return null immediately", probed.get());
        } finally {
            computation.completeAndJoin();
            probe.join(5000);
        }
        assertEquals("loaded", cache.getIfCompleted(1));
    }

    // T2
    public void testGetIfCompletedIsObservationalNoStatsNoLruNoAccessRenewalNoEvict() {
        AtomicLong now = new AtomicLong();
        List<Integer> evictedKeys = new ArrayList<>();
        Cache<Integer, String> cache = new Cache<>() {
            @Override
            protected long now() {
                return now.get();
            }
        };
        cache.setMaximumWeight(2);
        cache.setExpireAfterAccessNanos(10);
        cache.setRemovalListener(n -> {
            if (n.getRemovalReason() == RemovalNotification.RemovalReason.EVICTED) {
                evictedKeys.add(n.getKey());
            }
        });

        now.set(0);
        cache.put(1, "v1");
        now.set(5);
        cache.put(2, "v2");

        Cache.Stats statsBefore = cache.stats();
        now.set(8);
        assertEquals("v1", cache.getIfCompleted(1));
        assertEquals(statsBefore.getHits(), cache.stats().getHits());
        assertEquals(statsBefore.getMisses(), cache.stats().getMisses());
        assertEquals(statsBefore.getEvictions(), cache.stats().getEvictions());

        // Key 1 must NOT be promoted by getIfCompleted, so inserting key 3 evicts tail key 1
        cache.put(3, "v3");
        assertEquals(List.of(1), evictedKeys);
        assertNull(cache.getIfCompleted(1));
        assertEquals("v2", cache.getIfCompleted(2));
        assertEquals("v3", cache.getIfCompleted(3));

        // Probe must NOT renew accessTime or trigger eviction when expired
        AtomicLong now2 = new AtomicLong();
        Cache<Integer, String> accessCache = new Cache<>() {
            @Override
            protected long now() {
                return now2.get();
            }
        };
        accessCache.setExpireAfterAccessNanos(10);
        now2.set(0);
        accessCache.put(1, "v1");
        now2.set(5);
        accessCache.put(2, "v2");
        now2.set(8);
        assertEquals("v1", accessCache.getIfCompleted(1));
        now2.set(11);
        assertNull(accessCache.getIfCompleted(1));
        assertEquals(2, accessCache.count());
        assertEquals(0L, accessCache.stats().getMisses());
        assertEquals(0L, accessCache.stats().getEvictions());
        accessCache.refresh();
        assertEquals(1, accessCache.count());
        assertNull(accessCache.get(1));
        assertEquals("v2", accessCache.get(2));
    }

    // T3
    public void testGetIfCompletedDoesNotBlockOnHeldLruLockOrInvokeWeigher() throws Exception {
        AtomicBoolean parkWeigher = new AtomicBoolean(false);
        AtomicInteger weigherCalls = new AtomicInteger();
        CountDownLatch weigherEntered = new CountDownLatch(1);
        CountDownLatch allowWeigherProceed = new CountDownLatch(1);

        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().setMaximumWeight(10).weigher((k, v) -> {
            weigherCalls.incrementAndGet();
            if (k == 2 && parkWeigher.get()) {
                weigherEntered.countDown();
                safeAwait(allowWeigherProceed);
            }
            return 1L;
        }).build();

        cache.put(1, "v1");
        weigherCalls.set(0);
        parkWeigher.set(true);
        Thread putThread = new Thread(() -> cache.put(2, "v2"));
        putThread.start();
        safeAwait(weigherEntered);
        try {
            assertEquals("v1", cache.getIfCompleted(1));
            assertEquals("getIfCompleted must make 0 weigher calls", 1, weigherCalls.get());
        } finally {
            allowWeigherProceed.countDown();
            putThread.join(5000);
        }
        assertEquals("v2", cache.getIfCompleted(2));
    }

    // T4 (zero prod hooks: uses forEach re-entrant segment.readLock seam to park cleanupFailedFuture)
    public void testGetIfCompletedTreatsFailedAndCancelledFutureAsMiss() throws Exception {
        for (Exception failure : new Exception[] { new RuntimeException("boom"), new CancellationException("cancelled") }) {
            Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().build();
            int target = 0; // segment 0, HashMap bucket 0
            int sentinel = 65536; // segment 0, HashMap bucket 1 (visited after target in forEach)
            cache.put(sentinel, "s");

            CountDownLatch loaderStarted = new CountDownLatch(1);
            CountDownLatch allowFail = new CountDownLatch(1);
            AtomicReference<Throwable> loaderUnexpected = new AtomicReference<>();
            Thread loaderThread = new Thread(() -> {
                try {
                    cache.computeIfAbsent(target, k -> {
                        loaderStarted.countDown();
                        safeAwait(allowFail);
                        throw failure;
                    });
                    loaderUnexpected.set(new AssertionError("expected ExecutionException"));
                } catch (ExecutionException expected) {
                    assertSame(failure, expected.getCause());
                } catch (Throwable t) {
                    loaderUnexpected.set(t);
                }
            });
            loaderThread.start();
            safeAwait(loaderStarted);

            AtomicReference<String> probed = new AtomicReference<>("unset");
            AtomicReference<Throwable> probeError = new AtomicReference<>();
            cache.forEach((k, v) -> {
                if (k == sentinel) {
                    allowFail.countDown();
                    try {
                        awaitTrue(() -> loaderThread.getState() == Thread.State.WAITING);
                        probed.set(cache.getIfCompleted(target));
                    } catch (Throwable t) {
                        probeError.set(t);
                    }
                }
            });
            loaderThread.join(5000);

            assertNull(loaderUnexpected.get());
            assertNull(probeError.get());
            assertNull("failed/cancelled future before cleanup must return null", probed.get());
            assertNull(cache.getIfCompleted(target));
        }
    }

    // T5
    public void testGetIfCompletedWriteAndAccessExpiryWithoutEviction() {
        AtomicLong nowWrite = new AtomicLong();
        Cache<Integer, String> writeCache = new Cache<>() {
            @Override
            protected long now() {
                return nowWrite.get();
            }
        };
        writeCache.setExpireAfterWriteNanos(5);
        nowWrite.set(0);
        writeCache.put(1, "v1");
        nowWrite.set(6);
        assertNull(writeCache.getIfCompleted(1));
        assertEquals(1, writeCache.count());
        assertEquals(0L, writeCache.stats().getMisses());
        assertEquals(0L, writeCache.stats().getEvictions());

        AtomicLong nowAccess = new AtomicLong();
        Cache<Integer, String> accessCache = new Cache<>() {
            @Override
            protected long now() {
                return nowAccess.get();
            }
        };
        accessCache.setExpireAfterAccessNanos(5);
        nowAccess.set(0);
        accessCache.put(1, "v1");
        nowAccess.set(6);
        assertNull(accessCache.getIfCompleted(1));
        assertEquals(1, accessCache.count());
        assertEquals(0L, accessCache.stats().getMisses());
        assertEquals(0L, accessCache.stats().getEvictions());
    }

    private static void awaitTrue(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (condition.getAsBoolean() == false) {
            if (System.nanoTime() > deadline) {
                fail("timed out waiting for condition");
            }
            Thread.onSpinWait();
        }
    }

    public void testWeightDoesNotObserveTransientDropDuringReplacement() throws Exception {
        AtomicInteger weigherCalls = new AtomicInteger();
        CountDownLatch inReplacementGap = new CountDownLatch(1);
        CountDownLatch releaseReplacementGap = new CountDownLatch(1);
        Cache<String, Long> cache = CacheBuilder.<String, Long>builder().setMaximumWeight(1024).weigher((k, v) -> {
            if (weigherCalls.incrementAndGet() == 3) {
                inReplacementGap.countDown();
                try {
                    if (releaseReplacementGap.await(5, TimeUnit.SECONDS) == false) {
                        throw new AssertionError("timed out waiting to release replacement");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            return v;
        }).build();

        cache.put("k", 100L);
        AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                cache.put("k", 250L);
            } catch (Throwable t) {
                writerFailure.set(t);
            }
        });
        writer.start();

        assertTrue("writer did not enter replacement gap", inReplacementGap.await(5, TimeUnit.SECONDS));

        AtomicLong midReplacement = new AtomicLong(-1L);
        Thread reader = new Thread(() -> midReplacement.set(cache.weight()));
        reader.start();
        reader.join(5000);
        assertFalse("weight() must not block on lruLock during replacement", reader.isAlive());
        assertEquals(100L, midReplacement.get());

        releaseReplacementGap.countDown();
        writer.join(5000);
        assertNull(writerFailure.get());

        AtomicLong afterReplacement = new AtomicLong(-1L);
        Thread afterReader = new Thread(() -> afterReplacement.set(cache.weight()));
        afterReader.start();
        afterReader.join(5000);
        assertEquals(250L, afterReplacement.get());
    }

    public void testWeightInsideForEachWhileLruLockHeld() throws Exception {
        AtomicInteger weigherCalls = new AtomicInteger();
        CountDownLatch inLruLock = new CountDownLatch(1);
        CountDownLatch releaseLruLock = new CountDownLatch(1);
        Cache<String, Long> cache = CacheBuilder.<String, Long>builder().setMaximumWeight(1024).weigher((k, v) -> {
            if (weigherCalls.incrementAndGet() == 3) {
                inLruLock.countDown();
                try {
                    if (releaseLruLock.await(5, TimeUnit.SECONDS) == false) {
                        throw new AssertionError("timed out waiting to release lruLock");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            return v;
        }).build();

        cache.put("k", 100L);
        AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                cache.put("k", 150L);
            } catch (Throwable t) {
                writerFailure.set(t);
            }
        });
        writer.start();

        assertTrue("writer did not acquire lruLock", inLruLock.await(5, TimeUnit.SECONDS));

        AtomicLong insideForEach = new AtomicLong(-1L);
        cache.forEach((k, v) -> insideForEach.set(cache.weight()));
        assertEquals(100L, insideForEach.get());

        releaseLruLock.countDown();
        writer.join(5000);
        assertNull(writerFailure.get());
        assertEquals(150L, cache.weight());
    }

    public void testWeightInsideRemovalListenerDuringTtlExpiryReturnsLiveWeight() {
        AtomicLong now = new AtomicLong();
        List<Long> observedWeights = new ArrayList<>();
        Cache<String, Long> cache = new Cache<>() {
            @Override
            protected long now() {
                return now.get();
            }
        };
        cache.setMaximumWeight(100);
        cache.setExpireAfterWriteNanos(10);
        cache.setWeigher((k, v) -> v);
        cache.setRemovalListener(notification -> observedWeights.add(cache.weight()));

        now.set(0);
        cache.put("a", 60L);
        cache.put("b", 40L);
        assertEquals(100L, cache.weight());

        // Expire both entries at maximumWeight; each removal listener invocation runs under lruLock
        // after unlink decrements live weight, so it must observe post-removal weights rather than 100.
        now.set(11);
        cache.refresh();

        assertEquals(List.of(40L, 0L), observedWeights);
        assertEquals(0L, cache.weight());
    }

    public void testConcurrentPutWithResultReportsSingleInsertion() throws Exception {
        // 1. Force the map-put-before-lruLock interleaving via a blocker holding lruLock inside weigher.
        for (boolean initiallyPresent : new boolean[] { false, true }) {
            CountDownLatch blockerInLruLock = new CountDownLatch(1);
            CountDownLatch releaseBlocker = new CountDownLatch(1);
            Cache<String, Integer> cache = CacheBuilder.<String, Integer>builder().setMaximumWeight(1024).weigher((k, v) -> {
                if ("blocker".equals(k)) {
                    blockerInLruLock.countDown();
                    safeAwait(releaseBlocker);
                }
                return 10L;
            }).build();
            if (initiallyPresent) {
                assertEquals(new Cache.PutResult(true, true), cache.putWithResult("target", 0));
            }

            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread blockerThread = new Thread(() -> {
                try {
                    cache.put("blocker", 99);
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            blockerThread.start();
            assertTrue("blocker did not acquire lruLock", blockerInLruLock.await(5, TimeUnit.SECONDS));

            AtomicInteger insertions = new AtomicInteger();
            Thread writerA = new Thread(() -> {
                try {
                    Cache.PutResult res = cache.putWithResult("target", 1);
                    if (res.wasAbsent() && res.retained()) {
                        insertions.incrementAndGet();
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            Thread writerB = new Thread(() -> {
                try {
                    Cache.PutResult res = cache.putWithResult("target", 2);
                    if (res.wasAbsent() && res.retained()) {
                        insertions.incrementAndGet();
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });

            writerA.start();
            awaitTrue(() -> Integer.valueOf(1).equals(cache.getIfCompleted("target")) && writerA.getState() == Thread.State.WAITING);

            writerB.start();
            awaitTrue(() -> Integer.valueOf(2).equals(cache.getIfCompleted("target")) && writerB.getState() == Thread.State.WAITING);

            releaseBlocker.countDown();
            blockerThread.join(5000);
            writerA.join(5000);
            writerB.join(5000);

            assertNull(failure.get());
            if (initiallyPresent) {
                assertEquals("replacing existing live entry must report 0 insertions", 0, insertions.get());
            } else {
                assertTrue("absent key must report at most 1 insertion, got " + insertions.get(), insertions.get() <= 1);
            }
            assertEquals("superseded entry must not leak into LRU", 2, cache.count());
            assertEquals(20L, cache.weight());
            assertEquals(Integer.valueOf(2), cache.get("target"));
        }

        // 2. Sol R6 #1: 3-writer same-key race where writer A parks in weigher while B and C both publish.
        {
            CountDownLatch aInWeigher = new CountDownLatch(1);
            CountDownLatch releaseAWeigher = new CountDownLatch(1);
            Cache<String, Integer> cache = CacheBuilder.<String, Integer>builder().setMaximumWeight(1024).weigher((k, v) -> {
                if ("target".equals(k) && v == 1) {
                    aInWeigher.countDown();
                    safeAwait(releaseAWeigher);
                }
                return 10L;
            }).build();

            AtomicInteger insertions = new AtomicInteger();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread writerA = new Thread(() -> {
                try {
                    Cache.PutResult res = cache.putWithResult("target", 1);
                    if (res.wasAbsent() && res.retained()) {
                        insertions.incrementAndGet();
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            Thread writerB = new Thread(() -> {
                try {
                    Cache.PutResult res = cache.putWithResult("target", 2);
                    if (res.wasAbsent() && res.retained()) {
                        insertions.incrementAndGet();
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });
            Thread writerC = new Thread(() -> {
                try {
                    Cache.PutResult res = cache.putWithResult("target", 3);
                    if (res.wasAbsent() && res.retained()) {
                        insertions.incrementAndGet();
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });

            writerA.start();
            assertTrue("writerA did not park in weigher", aInWeigher.await(5, TimeUnit.SECONDS));

            writerB.start();
            awaitTrue(() -> Integer.valueOf(2).equals(cache.getIfCompleted("target")) && writerB.getState() == Thread.State.WAITING);

            writerC.start();
            awaitTrue(() -> Integer.valueOf(3).equals(cache.getIfCompleted("target")) && writerC.getState() == Thread.State.WAITING);

            releaseAWeigher.countDown();
            writerA.join(5000);
            writerB.join(5000);
            writerC.join(5000);

            assertNull(failure.get());
            assertTrue("3-writer same-key race must report <= 1 insertion, got " + insertions.get(), insertions.get() <= 1);
            assertEquals(1, cache.count());
            assertEquals(10L, cache.weight());
            assertEquals(Integer.valueOf(3), cache.get("target"));
        }

        // 3. Unbarriered 3-writer parallel race across many iterations.
        for (int iter = 0; iter < 200; iter++) {
            Cache<String, Integer> cache = CacheBuilder.<String, Integer>builder().setMaximumWeight(1024).weigher((k, v) -> 10L).build();
            CyclicBarrier barrier = new CyclicBarrier(3);
            AtomicInteger insertions = new AtomicInteger();
            AtomicReference<Throwable> failure = new AtomicReference<>();

            Runnable writerTask = () -> {
                try {
                    barrier.await(5, TimeUnit.SECONDS);
                    Cache.PutResult res = cache.putWithResult("same-key", 1);
                    if (res.wasAbsent() && res.retained()) {
                        insertions.incrementAndGet();
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            };

            Thread t1 = new Thread(writerTask);
            Thread t2 = new Thread(writerTask);
            Thread t3 = new Thread(writerTask);
            t1.start();
            t2.start();
            t3.start();
            t1.join(5000);
            t2.join(5000);
            t3.join(5000);

            assertNull(failure.get());
            assertTrue("concurrent puts on same key must report at most one insertion, got " + insertions.get(), insertions.get() <= 1);
            assertEquals(1, cache.count());
            assertEquals(10L, cache.weight());
        }
    }

    public void testPutWaitingOnComputeIfAbsentDoesNotDeadlockCrossSegmentGet() throws Exception {
        // Keys 1, 257, 513 map to the same segment (hashCode & 0xff == 1); key 2 maps to segment 2.
        // Maximum weight = 20 forces put(257) to evict 513 (acquiring segment 1 writeLock while holding lruLock).
        Cache<Integer, String> cache = CacheBuilder.<Integer, String>builder().setMaximumWeight(20).weigher((k, v) -> 10L).build();
        cache.put(513, "val-513");
        cache.put(2, "val-2");

        CountDownLatch inLoader = new CountDownLatch(1);
        CountDownLatch allowCrossSegmentGet = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<String> loadedResult = new AtomicReference<>();
        AtomicReference<Cache.PutResult> putAResult = new AtomicReference<>();
        AtomicReference<Cache.PutResult> putCResult = new AtomicReference<>();

        Thread loaderThread = new Thread(() -> {
            try {
                loadedResult.set(cache.computeIfAbsent(1, k -> {
                    inLoader.countDown();
                    safeAwait(allowCrossSegmentGet);
                    // Must acquire lruLock to promote key 2 without deadlocking on concurrent put(1) / put(257).
                    return "loaded-with-" + cache.get(2);
                }));
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        });
        loaderThread.start();
        assertTrue("loader did not start", inLoader.await(5, TimeUnit.SECONDS));

        Thread putAThread = new Thread(() -> {
            try {
                putAResult.set(cache.putWithResult(1, "put-1"));
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        });
        putAThread.start();
        awaitTrue(() -> putAThread.getState() == Thread.State.WAITING);

        // Sol R6 #1: 3rd thread puts C=257 on A's segment (evicting 513 under lruLock) while put(A) waits on A's loader.
        Thread putCThread = new Thread(() -> {
            try {
                putCResult.set(cache.putWithResult(257, "put-257"));
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        });
        putCThread.start();
        putCThread.join(5000);
        assertFalse("putCThread deadlocked against put(A) on same segment", putCThread.isAlive());

        allowCrossSegmentGet.countDown();
        loaderThread.join(5000);
        putAThread.join(5000);

        assertFalse("loaderThread deadlocked", loaderThread.isAlive());
        assertFalse("putAThread deadlocked", putAThread.isAlive());
        assertNull(failure.get());
        assertEquals("loaded-with-val-2", loadedResult.get());
        assertNotNull(putAResult.get());
        assertNotNull(putCResult.get());
        assertTrue(putCResult.get().retained());
        assertEquals("put-1", cache.get(1));
        assertEquals(2, cache.count());
    }

    /**
     * Sol R7 #1 pin: when {@code put(A)} publishes its replacement entry into the segment map and
     * pauses waiting on an older in-flight {@code computeIfAbsent(A)} loader, {@code invalidateAll()}
     * clears the map and must mark the unlinked pending replacement {@code superseded} so neither
     * the old loader nor the resumed {@code put(A)} leaks into LRU count/weight or reports retained.
     */
    public void testInvalidateAllSupersedesPendingPutWaitingOnOldLoader() throws Exception {
        Cache<String, String> cache = CacheBuilder.<String, String>builder().setMaximumWeight(1024).weigher((k, v) -> 10L).build();
        CountDownLatch inLoader = new CountDownLatch(1);
        CountDownLatch releaseLoader = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<Cache.PutResult> putResult = new AtomicReference<>();

        Thread loaderThread = new Thread(() -> {
            try {
                cache.computeIfAbsent("A", k -> {
                    inLoader.countDown();
                    safeAwait(releaseLoader);
                    return "old-loaded";
                });
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        });
        loaderThread.start();
        assertTrue("loader did not start", inLoader.await(5, TimeUnit.SECONDS));

        Thread putThread = new Thread(() -> {
            try {
                putResult.set(cache.putWithResult("A", "new-put"));
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        });
        putThread.start();
        awaitTrue(() -> "new-put".equals(cache.getIfCompleted("A")) && putThread.getState() == Thread.State.WAITING);

        cache.invalidateAll();

        releaseLoader.countDown();
        loaderThread.join(5000);
        putThread.join(5000);

        assertNull(failure.get());
        assertNotNull(putResult.get());
        assertFalse("invalidated pending put must not report retained", putResult.get().retained());
        assertFalse("invalidated pending put must not report live insertion", putResult.get().wasAbsent() && putResult.get().retained());
        assertEquals(0, cache.count());
        assertEquals(0L, cache.weight());
        assertNull(cache.get("A"));
    }

    public void testInvalidateAllRacingComputeIfAbsentNotifiesOnceAndDoesNotPromote() throws Exception {
        List<RemovalNotification<String, String>> notifications = new CopyOnWriteArrayList<>();
        Cache<String, String> cache = CacheBuilder.<String, String>builder().removalListener(notifications::add).build();
        CountDownLatch inLoader = new CountDownLatch(1);
        CountDownLatch releaseLoader = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread loaderThread = new Thread(() -> {
            try {
                cache.computeIfAbsent("A", k -> {
                    inLoader.countDown();
                    safeAwait(releaseLoader);
                    return "loaded-before-invalidate";
                });
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        });
        loaderThread.start();
        assertTrue("loader did not start", inLoader.await(5, TimeUnit.SECONDS));

        Thread waiterThread = new Thread(() -> {
            try {
                cache.computeIfAbsent("A", k -> { throw new AssertionError("waiter must not reload"); });
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        });
        waiterThread.start();
        awaitTrue(() -> waiterThread.getState() == Thread.State.WAITING);

        cache.invalidateAll();
        releaseLoader.countDown();
        loaderThread.join(5000);
        waiterThread.join(5000);

        assertNull(failure.get());
        assertEquals(0, cache.count());
        assertEquals(0L, cache.weight());
        assertNull(cache.get("A"));
        awaitTrue(() -> notifications.size() >= 1);
        assertEquals(1, notifications.size());
        assertEquals("A", notifications.get(0).getKey());
        assertEquals("loaded-before-invalidate", notifications.get(0).getValue());
        assertEquals(RemovalNotification.RemovalReason.INVALIDATED, notifications.get(0).getRemovalReason());
    }
}
