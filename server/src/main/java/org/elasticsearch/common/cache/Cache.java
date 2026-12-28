/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.cache;

import org.elasticsearch.core.Tuple;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.ToLongBiFunction;

/**
 * A simple concurrent cache.
 * <p>
 * Cache is a simple concurrent cache that supports time-based and weight-based evictions, with notifications for all
 * evictions. The design goals for this cache were simplicity and read performance. This means that we are willing to
 * accept reduced write performance in exchange for easy-to-understand code. Cache statistics for hits, misses and
 * evictions are exposed.
 * <p>
 * The design of the cache is relatively simple. The cache is segmented into 256 segments which are backed by HashMaps.
 * Each segment is protected by a re-entrant read/write lock. The read/write locks permit multiple concurrent readers
 * without contention, and the segments gives us write throughput without impacting readers (so readers are blocked only
 * if they are reading a segment that a writer is writing to).
 * <p>
 * The LRU functionality is backed by a single doubly-linked list chaining the entries in order of insertion. This
 * LRU list is protected by a lock that serializes all writes to it. There are opportunities for improvements
 * here if write throughput is a concern.
 * <ol>
 * <li>LRU list mutations could be inserted into a blocking queue that a single thread is reading from
 * and applying to the LRU list.</li>
 * <li>Promotions could be deferred for entries that were "recently" promoted.</li>
 * <li>Locks on the list could be taken per node being modified instead of globally.</li>
 * </ol>
 * <p>
 * Evictions only occur after a mutation to the cache (meaning an entry promotion, a cache insertion, or a manual
 * invalidation) or an explicit call to {@link #refresh()}.
 *
 * @param <K> The type of the keys
 * @param <V> The type of the values
 */
public class Cache<K, V> {
    private static final Logger logger = LogManager.getLogger(Cache.class);

    private final LongAdder hits = new LongAdder();

    private final LongAdder misses = new LongAdder();

    private final LongAdder evictions = new LongAdder();

    // positive if entries have an expiration
    private long expireAfterAccessNanos = -1;

    // true if entries can expire after access
    private boolean entriesExpireAfterAccess;

    // positive if entries have an expiration after write
    private long expireAfterWriteNanos = -1;

    // true if entries can expire after initial insertion
    private boolean entriesExpireAfterWrite;

    // the number of entries in the cache
    private int count = 0;

    // the weight of the entries in the cache (guarded by lruLock)
    private long weight = 0;

    // committed weight snapshot published right before releasing lruLock for lock-free readers
    private volatile long publishedWeight = 0;

    // the maximum weight that this cache supports
    private long maximumWeight = -1;

    // the weigher of entries
    private ToLongBiFunction<K, V> weigher = (k, v) -> 1;

    // the removal callback
    private RemovalListener<K, V> removalListener = notification -> {};

    // use CacheBuilder to construct
    Cache() {}

    void setExpireAfterAccessNanos(long expireAfterAccessNanos) {
        if (expireAfterAccessNanos <= 0) {
            throw new IllegalArgumentException("expireAfterAccessNanos <= 0");
        }
        this.expireAfterAccessNanos = expireAfterAccessNanos;
        this.entriesExpireAfterAccess = true;
    }

    // public for testing
    public long getExpireAfterAccessNanos() {
        return this.expireAfterAccessNanos;
    }

    void setExpireAfterWriteNanos(long expireAfterWriteNanos) {
        if (expireAfterWriteNanos <= 0) {
            throw new IllegalArgumentException("expireAfterWriteNanos <= 0");
        }
        this.expireAfterWriteNanos = expireAfterWriteNanos;
        this.entriesExpireAfterWrite = true;
    }

    // pkg-private for testing
    long getExpireAfterWriteNanos() {
        return this.expireAfterWriteNanos;
    }

    void setMaximumWeight(long maximumWeight) {
        if (maximumWeight < 0) {
            throw new IllegalArgumentException("maximumWeight < 0");
        }
        this.maximumWeight = maximumWeight;
    }

    void setWeigher(ToLongBiFunction<K, V> weigher) {
        Objects.requireNonNull(weigher);
        this.weigher = weigher;
    }

    void setRemovalListener(RemovalListener<K, V> removalListener) {
        Objects.requireNonNull(removalListener);
        this.removalListener = removalListener;
    }

    /**
     * The relative time used to track time-based evictions.
     *
     * @return the current relative time
     */
    protected long now() {
        // System.nanoTime takes non-negligible time, so we only use it if we need it
        // use System.nanoTime because we want relative time, not absolute time
        return entriesExpireAfterAccess || entriesExpireAfterWrite ? System.nanoTime() : 0;
    }

    // the state of an entry in the LRU list
    enum State {
        NEW,
        EXISTING,
        DELETED
    }

    private static final class Entry<K, V> {
        final K key;
        final V value;
        final long writeTime;
        volatile long accessTime;
        Entry<K, V> before;
        Entry<K, V> after;
        volatile Entry<K, V> replacedEntry;
        volatile State state = State.NEW;
        volatile boolean superseded;
        boolean replacedActiveEntry;
        long generation;

        Entry(K key, V value, long writeTime) {
            this.key = key;
            this.value = value;
            this.writeTime = this.accessTime = writeTime;
        }

        Entry(K key, V value, long writeTime, long generation) {
            this(key, value, writeTime);
            this.generation = generation;
        }
    }

    /**
     * A cache segment.
     * <p>
     * A CacheSegment is backed by a HashMap and is protected by a read/write lock.
     */
    private final class CacheSegment {
        // read/write lock protecting mutations to the segment
        final ReadWriteLock segmentLock = new ReentrantReadWriteLock();

        final Lock readLock = segmentLock.readLock();
        final Lock writeLock = segmentLock.writeLock();

        Map<K, CompletableFuture<Entry<K, V>>> map;

        /**
         * get an entry from the segment with cancellation support; expired entries will be returned as null but not removed from the
         * cache until the LRU list is pruned or a manual {@link Cache#refresh()} is performed however a caller can take action using
         * the provided callback
         *
         * @param key                   the key of the entry to get from the cache
         * @param now                   the access time of this entry
         * @param eagerEvict            whether entries should be eagerly evicted on expiration
         * @param cancellationRegistrar if non-null, accepts a Runnable to be called on cancellation
         * @return the entry if there was one, otherwise null
         */
        Entry<K, V> get(K key, long now, boolean eagerEvict, Consumer<Runnable> cancellationRegistrar) {
            CompletableFuture<Entry<K, V>> future;
            readLock.lock();
            try {
                future = map == null ? null : map.get(key);
            } finally {
                readLock.unlock();
            }
            if (future != null) {
                Entry<K, V> entry;
                try {
                    entry = blockOnFuture(future, cancellationRegistrar);
                } catch (ExecutionException e) {
                    misses.increment();
                    return null;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                if (isExpired(entry, now)) {
                    misses.increment();
                    if (eagerEvict) {
                        lruLock.lock();
                        try {
                            evictEntry(entry);
                        } finally {
                            unlockLru();
                        }
                    }
                    return null;
                } else {
                    hits.increment();
                    entry.accessTime = now;
                    return entry;
                }
            } else {
                misses.increment();
                return null;
            }
        }

        V getIfCompleted(K key, long now) {
            CompletableFuture<Entry<K, V>> future;
            readLock.lock();
            try {
                future = map == null ? null : map.get(key);
            } finally {
                readLock.unlock();
            }
            if (future == null || future.isDone() == false || future.isCompletedExceptionally()) {
                return null;
            }
            Entry<K, V> entry = future.getNow(null);
            return entry == null || isExpired(entry, now) ? null : entry.value;
        }

        /**
         * put an entry into the segment
         *
         * @param key   the key of the entry to add to the cache
         * @param value the value of the entry to add to the cache
         * @param now   the access time of this entry
         * @return a tuple of the new entry and the existing entry, if there was one otherwise null
         */
        Tuple<Entry<K, V>, Entry<K, V>> put(K key, V value, long now) {
            Entry<K, V> entry = new Entry<>(key, value, now);
            CompletableFuture<Entry<K, V>> future;
            Entry<K, V> existing = null;
            writeLock.lock();
            try {
                entry.generation = invalidationGeneration;
                if (map == null) {
                    map = new HashMap<>();
                }
                future = map.put(key, CompletableFuture.completedFuture(entry));
                if (future != null) {
                    if (future.isDone()) {
                        try {
                            existing = future.handle((ok, ex) -> ok).get();
                        } catch (ExecutionException | InterruptedException e) {
                            throw new IllegalStateException(e);
                        }
                        if (existing != null) {
                            entry.replacedActiveEntry = isExpired(existing, now) == false;
                            entry.replacedEntry = existing;
                            existing.superseded = true;
                        }
                        future = null;
                    } else {
                        future.whenComplete((loaded, ex) -> {
                            if (loaded != null) {
                                loaded.superseded = true;
                            }
                        });
                    }
                }
            } finally {
                writeLock.unlock();
            }
            if (future != null) {
                // Wait on any in-flight computeIfAbsent loader outside both segment.writeLock and lruLock
                // so a loader accessing another segment cannot deadlock with same-segment operations.
                try {
                    existing = future.handle((ok, ex) -> ok).get();
                } catch (ExecutionException e) {
                    throw new IllegalStateException(e);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                if (existing != null) {
                    entry.replacedActiveEntry = isExpired(existing, now) == false;
                    existing.superseded = true;
                }
            }
            return Tuple.tuple(entry, existing);
        }

        /**
         * remove an entry from the segment
         *
         * @param key       the key of the entry to remove from the cache
         */
        void remove(K key) {
            CompletableFuture<Entry<K, V>> future;
            writeLock.lock();
            try {
                if (map == null) {
                    future = null;
                } else {
                    future = map.remove(key);
                    if (future != null && future.isDone() && future.isCompletedExceptionally() == false) {
                        Entry<K, V> entry = future.getNow(null);
                        if (entry != null) {
                            entry.superseded = true;
                        }
                    }
                    if (map.isEmpty()) {
                        map = null;
                    }
                }
            } finally {
                writeLock.unlock();
            }
            if (future != null) {
                evictions.increment();
                notifyWithInvalidated(future);
            }
        }

        /**
         * remove an entry from the segment iff the future is done and the value is equal to the
         * expected value
         *
         * @param key the key of the entry to remove from the cache
         * @param value the value expected to be associated with the key
         * @param notify whether to trigger a removal notification if the entry has been removed
         */
        void remove(K key, V value, boolean notify) {
            CompletableFuture<Entry<K, V>> future;
            boolean removed = false;
            writeLock.lock();
            try {
                future = map == null ? null : map.get(key);
                try {
                    if (future != null) {
                        if (future.isDone()) {
                            Entry<K, V> entry = future.get();
                            if (Objects.equals(value, entry.value)) {
                                removed = map.remove(key, future);
                                if (removed) {
                                    entry.superseded = true;
                                }
                                if (map.isEmpty()) {
                                    map = null;
                                }
                            }
                        }
                    }
                } catch (ExecutionException | InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            } finally {
                writeLock.unlock();
            }

            if (future != null && removed) {
                evictions.increment();
                if (notify) {
                    notifyWithInvalidated(future);
                }
            }
        }

        void removeEntry(Entry<K, V> expected) {
            boolean removed = false;
            writeLock.lock();
            try {
                if (map != null) {
                    CompletableFuture<Entry<K, V>> future = map.get(expected.key);
                    if (future != null && future.isDone() && future.isCompletedExceptionally() == false) {
                        if (future.getNow(null) == expected) {
                            removed = map.remove(expected.key, future);
                            if (removed) {
                                expected.superseded = true;
                            }
                            if (map.isEmpty()) {
                                map = null;
                            }
                        }
                    }
                }
            } finally {
                writeLock.unlock();
            }
            if (removed) {
                evictions.increment();
            }
        }

        /**
         * remove every entry from the segment whose key matches the predicate
         *
         * @param predicate the predicate that keys of entries to remove must match
         * @return the futures of the removed entries
         */
        List<CompletableFuture<Entry<K, V>>> removeIf(Predicate<K> predicate) {
            writeLock.lock();
            try {
                if (map == null) {
                    return List.of();
                }
                // evaluate the predicate before mutating the map so that a throwing predicate leaves the segment unchanged
                List<K> matchingKeys = new ArrayList<>();
                for (K key : map.keySet()) {
                    if (predicate.test(key)) {
                        matchingKeys.add(key);
                    }
                }
                List<CompletableFuture<Entry<K, V>>> removed = new ArrayList<>(matchingKeys.size());
                for (K key : matchingKeys) {
                    CompletableFuture<Entry<K, V>> removedFuture = map.remove(key);
                    if (removedFuture != null && removedFuture.isDone() && removedFuture.isCompletedExceptionally() == false) {
                        Entry<K, V> entry = removedFuture.getNow(null);
                        if (entry != null) {
                            entry.superseded = true;
                        }
                    }
                    removed.add(removedFuture);
                }
                if (map.isEmpty()) {
                    map = null;
                }
                return removed;
            } finally {
                writeLock.unlock();
            }
        }

        List<Entry<K, V>> clear() {
            if (map == null) {
                return null;
            }
            List<Entry<K, V>> invalidatedNew = null;
            for (CompletableFuture<Entry<K, V>> future : map.values()) {
                if (future != null) {
                    if (future.isDone()) {
                        if (future.isCompletedExceptionally() == false) {
                            Entry<K, V> entry = future.getNow(null);
                            if (entry != null) {
                                entry.superseded = true;
                                if (entry.state == State.NEW) {
                                    entry.state = State.DELETED;
                                    if (invalidatedNew == null) {
                                        invalidatedNew = new ArrayList<>();
                                    }
                                    invalidatedNew.add(entry);
                                }
                            }
                        }
                    } else {
                        future.whenComplete((entry, ex) -> {
                            if (entry != null) {
                                discardInvalidated(entry);
                            }
                        });
                    }
                }
            }
            map = null;
            return invalidatedNew;
        }

    }

    /**
     * Block on a CompletableFuture with cancellation support.
     *
     * @param future                the future to wait on
     * @param cancellationRegistrar if non-null, accepts a Runnable to be called on cancellation
     * @return  the result of the future
     *
     * @throws ExecutionException   if the future completed exceptionally
     * @throws InterruptedException if the thread was interrupted
     */
    private static <T> T blockOnFuture(CompletableFuture<T> future, Consumer<Runnable> cancellationRegistrar) throws ExecutionException,
        InterruptedException {
        if (future.isDone()) {
            return future.get();
        }

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Boolean> futureCompletedFirst = new AtomicReference<>(null);

        future.whenComplete((value, throwable) -> {
            futureCompletedFirst.compareAndSet(null, Boolean.TRUE);
            latch.countDown();
        });

        if (cancellationRegistrar != null) {
            cancellationRegistrar.accept(() -> {
                futureCompletedFirst.compareAndSet(null, Boolean.FALSE);
                latch.countDown();
            });
        }

        latch.await();

        if (Boolean.TRUE.equals(futureCompletedFirst.get())) {
            return future.get();
        } else {
            throw new TaskCancelledException("Cache wait cancelled");
        }
    }

    public static final int NUMBER_OF_SEGMENTS = 256;
    @SuppressWarnings("unchecked")
    private final CacheSegment[] segments = (CacheSegment[]) Array.newInstance(CacheSegment.class, NUMBER_OF_SEGMENTS);

    {
        for (int i = 0; i < segments.length; i++) {
            segments[i] = new CacheSegment();
        }
    }

    Entry<K, V> head;
    Entry<K, V> tail;

    // lock protecting mutations to the LRU list
    private final ReentrantLock lruLock = new ReentrantLock();

    // Incremented by invalidateAll() while holding lruLock and all segment write locks so racing
    // waiters cannot promote a pre-invalidation Entry even before future.whenComplete() runs.
    private volatile long invalidationGeneration;

    /**
     * Returns the value to which the specified key is mapped, or null if this map contains no mapping for the key.
     *
     * @param key the key whose associated value is to be returned
     * @return the value to which the specified key is mapped, or null if this map contains no mapping for the key
     */
    public V get(K key) {
        return get(key, now(), false);
    }

    /**
     * Observationally returns {@code key}'s value if completed and unexpired, or {@code null}. May wait to acquire the
     * segment read lock (including behind a same-segment {@link #put} waiting on a replaced load), but never waits on
     * the sampled future, never acquires the LRU lock, never weighs, never updates stats/LRU/access-time, and never
     * evicts. Hits never pin; do not follow with {@link #get} for non-blocking reads.
     */
    public V getIfCompleted(K key) {
        return getCacheSegment(key).getIfCompleted(key, now());
    }

    private V get(K key, long now, boolean eagerEvict) {
        return get(key, now, eagerEvict, null);
    }

    private V get(K key, long now, boolean eagerEvict, Consumer<Runnable> cancellationRegistrar) {
        CacheSegment segment = getCacheSegment(key);
        Entry<K, V> entry = segment.get(key, now, eagerEvict, cancellationRegistrar);
        if (entry == null) {
            return null;
        } else {
            promote(entry, now);
            return entry.value;
        }
    }

    /**
     * If the specified key is not already associated with a value (or is mapped to null), attempts to compute its
     * value using the given mapping function and enters it into this map unless null. The load method for a given key
     * will be invoked at most once.
     *
     * Use of different {@link CacheLoader} implementations on the same key concurrently may result in only the first
     * loader function being called and the second will be returned the result provided by the first including any exceptions
     * thrown during the execution of the first.
     *
     * @param key    the key whose associated value is to be returned or computed for if non-existent
     * @param loader the function to compute a value given a key
     * @return the current (existing or computed) non-null value associated with the specified key
     * @throws ExecutionException thrown if loader throws an exception or returns a null value
     */
    public V computeIfAbsent(K key, CacheLoader<K, V> loader) throws ExecutionException {
        return computeIfAbsent(key, loader, null);
    }

    /**
     * This variant supports cancellation - if a cancellation callback is provided and triggered while waiting for
     * another thread to compute the value, a TaskCancelledException will be thrown.
     * <p>
     * Waiting can happen at multiple points:
     * <ul>
     * <li>during the initial eager lookup when another thread already has an in-flight computation for the key, and</li>
     * <li>after this thread loses the put-if-absent race and must wait on the winner's computation.</li>
     * </ul>
     *
     * @param cancellationRegistrar if non-null, accepts a Runnable to be called when this wait should be cancelled
     * @throws TaskCancelledException thrown if the operation is cancelled at any cache wait point
     */
    public V computeIfAbsent(K key, CacheLoader<K, V> loader, Consumer<Runnable> cancellationRegistrar) throws ExecutionException {
        long now = now();
        // we have to eagerly evict expired entries or our putIfAbsent call below will fail
        // this can block on an existing in-flight computation and may throw TaskCancelledException
        V value = get(key, now, true, cancellationRegistrar);
        if (value == null) {
            // we need to synchronize loading of a value for a given key; however, holding the segment lock while
            // invoking load can lead to deadlock against another thread due to dependent key loading; therefore, we
            // need a mechanism to ensure that load is invoked at most once, but we are not invoking load while holding
            // the segment lock; to do this, we atomically put a future in the map that can load the value, and then
            // get the value from this future on the thread that won the race to place the future into the segment map
            final CacheSegment segment = getCacheSegment(key);
            CompletableFuture<Entry<K, V>> future;
            CompletableFuture<Entry<K, V>> completableFuture = new CompletableFuture<>();

            final long loadGeneration;
            segment.writeLock.lock();
            try {
                loadGeneration = invalidationGeneration;
                if (segment.map == null) {
                    segment.map = new HashMap<>();
                }
                future = segment.map.putIfAbsent(key, completableFuture);
            } finally {
                segment.writeLock.unlock();
            }

            final boolean isComputing = (future == null);
            if (isComputing) {
                future = completableFuture;
                V loaded;
                try {
                    loaded = loader.load(key);
                } catch (Exception e) {
                    future.completeExceptionally(e);
                    cleanupFailedFuture(segment, key, future);
                    throw new ExecutionException(e);
                }
                if (loaded == null) {
                    NullPointerException npe = new NullPointerException("loader returned a null value");
                    future.completeExceptionally(npe);
                    cleanupFailedFuture(segment, key, future);
                    throw new ExecutionException(npe);
                }
                Entry<K, V> entry = new Entry<>(key, loaded, now, loadGeneration);
                future.complete(entry);
                promote(entry, now);
                return loaded;
            } else {
                try {
                    Entry<K, V> entry = blockOnFuture(future, cancellationRegistrar);
                    if (entry == null) {
                        future.get();
                        throw new IllegalStateException("future completed exceptionally but no exception thrown");
                    }
                    promote(entry, now);
                    return entry.value;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new ExecutionException(e);
                }
            }
        }
        return value;
    }

    /**
     * Clean up a failed future from the segment map.
     */
    private void cleanupFailedFuture(CacheSegment segment, K key, CompletableFuture<Entry<K, V>> future) {
        segment.writeLock.lock();
        try {
            if (segment.map != null) {
                CompletableFuture<Entry<K, V>> current = segment.map.get(key);
                if (current == future) {
                    segment.map.remove(key);
                    if (segment.map.isEmpty()) {
                        segment.map = null;
                    }
                } else if (current != null) {
                    logger.debug("Skipped cleanup for key [{}] because the future was replaced", key);
                }
            }
        } finally {
            segment.writeLock.unlock();
        }
    }

    /**
     * Outcome of an atomic cache write via {@link #putWithResult(Object, Object)}.
     *
     * @param wasAbsent {@code true} if no live (unexpired, existing) entry was present for the key before this write
     * @param retained  {@code true} if the written entry remained resident after admission (not immediately evicted)
     */
    public record PutResult(boolean wasAbsent, boolean retained) {}

    /**
     * Associates the specified value with the specified key in this map. If the map previously contained a mapping for
     * the key, the old value is replaced.
     *
     * @param key   key with which the specified value is to be associated
     * @param value value to be associated with the specified key
     */
    public void put(K key, V value) {
        put(key, value, now());
    }

    /**
     * Associates {@code value} with {@code key}, replacing any existing mapping, and returns whether the key
     * had no live mapping beforehand and the new entry survived immediate admission/eviction.
     */
    public PutResult putWithResult(K key, V value) {
        return put(key, value, now());
    }

    private PutResult put(K key, V value, long now) {
        CacheSegment segment = getCacheSegment(key);
        // Publish and await any replaced in-flight loader outside lruLock so a loader accessing another
        // segment (e.g. Cache#get -> promote) cannot deadlock against this writer.
        Tuple<Entry<K, V>, Entry<K, V>> tuple = segment.put(key, value, now);
        Entry<K, V> entry = tuple.v1();
        Entry<K, V> existing = tuple.v2();
        List<Entry<K, V>> replacedEntries = null;
        Entry<K, V> invalidatedEntry = null;
        PutResult result;
        lruLock.lock();
        try {
            Entry<K, V> prev = existing;
            while (prev != null) {
                Entry<K, V> nextPrev = prev.replacedEntry;
                prev.replacedEntry = null;
                if (prev.state == State.EXISTING) {
                    if (unlink(prev)) {
                        if (replacedEntries == null) {
                            replacedEntries = new ArrayList<>(1);
                        }
                        replacedEntries.add(prev);
                    }
                } else if (prev.state == State.NEW) {
                    // Existing entry was never admitted to the LRU yet; mark DELETED so its pending
                    // promote() cannot link a superseded entry into the LRU list, and notify once.
                    prev.superseded = true;
                    prev.state = State.DELETED;
                    if (replacedEntries == null) {
                        replacedEntries = new ArrayList<>(1);
                    }
                    replacedEntries.add(prev);
                }
                prev = nextPrev;
            }
            entry.replacedEntry = null;
            boolean retained = false;
            if (entry.superseded == false && entry.generation >= invalidationGeneration) {
                promote(entry, now);
                retained = entry.state == State.EXISTING && entry.superseded == false;
            } else if (entry.state == State.NEW) {
                entry.superseded = true;
                entry.state = State.DELETED;
                invalidatedEntry = entry;
            }
            result = new PutResult(entry.replacedActiveEntry == false, retained);
        } finally {
            unlockLru();
        }
        if (replacedEntries != null) {
            for (Entry<K, V> replacedEntry : replacedEntries) {
                removalListener.onRemoval(
                    new RemovalNotification<>(replacedEntry.key, replacedEntry.value, RemovalNotification.RemovalReason.REPLACED)
                );
            }
        }
        if (invalidatedEntry != null) {
            removalListener.onRemoval(
                new RemovalNotification<>(invalidatedEntry.key, invalidatedEntry.value, RemovalNotification.RemovalReason.INVALIDATED)
            );
        }
        return result;
    }

    private void notifyWithInvalidated(CompletableFuture<Entry<K, V>> f) {
        try {
            discardInvalidated(f.get());
        } catch (ExecutionException e) {
            // ok
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private void discardInvalidated(Entry<K, V> entry) {
        if (entry == null) {
            return;
        }
        boolean notify;
        lruLock.lock();
        try {
            entry.superseded = true;
            if (entry.state == State.NEW) {
                entry.state = State.DELETED;
                notify = true;
            } else {
                notify = unlink(entry);
            }
        } finally {
            unlockLru();
        }
        if (notify) {
            removalListener.onRemoval(new RemovalNotification<>(entry.key, entry.value, RemovalNotification.RemovalReason.INVALIDATED));
        }
    }

    /**
     * Invalidate the association for the specified key. A removal notification will be issued for invalidated
     * entries with {@link org.elasticsearch.common.cache.RemovalNotification.RemovalReason} INVALIDATED.
     *
     * @param key the key whose mapping is to be invalidated from the cache
     */
    public void invalidate(K key) {
        CacheSegment segment = getCacheSegment(key);
        segment.remove(key);
    }

    /**
     * Invalidate the entry for the specified key and value. If the value provided is not equal to the value in
     * the cache, no removal will occur. A removal notification will be issued for invalidated
     * entries with {@link org.elasticsearch.common.cache.RemovalNotification.RemovalReason} INVALIDATED.
     *
     * @param key the key whose mapping is to be invalidated from the cache
     * @param value the expected value that should be associated with the key
     */
    public void invalidate(K key, V value) {
        CacheSegment segment = getCacheSegment(key);
        segment.remove(key, value, true);
    }

    /**
     * Invalidate every entry whose key matches the specified predicate. A removal notification will be issued for invalidated
     * entries with {@link org.elasticsearch.common.cache.RemovalNotification.RemovalReason} INVALIDATED.
     * <p>
     * Prefer this to removing entries through {@link #keys()}: that iterator walks the LRU list, which concurrent reads reorder,
     * so it can skip entries. This method instead visits each segment under its write lock, so every entry that is in the cache
     * for the whole call is tested. The predicate runs while a segment lock is held, so it must be cheap and must not access
     * this cache. Like {@link #invalidate(Object)}, this waits for in-flight loads of matching keys to complete.
     *
     * @param predicate the predicate that keys of entries to invalidate must match
     */
    public void removeIf(Predicate<K> predicate) {
        Objects.requireNonNull(predicate);
        for (CacheSegment segment : segments) {
            for (CompletableFuture<Entry<K, V>> future : segment.removeIf(predicate)) {
                evictions.increment();
                notifyWithInvalidated(future);
            }
        }
    }

    /**
     * Invalidate all cache entries. A removal notification will be issued for invalidated entries with
     * {@link org.elasticsearch.common.cache.RemovalNotification.RemovalReason} INVALIDATED.
     */
    public void invalidateAll() {
        Entry<K, V> h;
        List<Entry<K, V>> invalidatedNew = null;

        boolean[] haveSegmentLock = new boolean[NUMBER_OF_SEGMENTS];
        lruLock.lock();
        try {
            try {
                for (int i = 0; i < NUMBER_OF_SEGMENTS; i++) {
                    segments[i].segmentLock.writeLock().lock();
                    haveSegmentLock[i] = true;
                }
                invalidationGeneration++;
                h = head;
                for (CacheSegment segment : segments) {
                    List<Entry<K, V>> segNew = segment.clear();
                    if (segNew != null) {
                        if (invalidatedNew == null) {
                            invalidatedNew = segNew;
                        } else {
                            invalidatedNew.addAll(segNew);
                        }
                    }
                }
                Entry<K, V> current = head;
                while (current != null) {
                    current.superseded = true;
                    current.state = State.DELETED;
                    current = current.after;
                }
                head = tail = null;
                count = 0;
                weight = 0;
            } finally {
                for (int i = NUMBER_OF_SEGMENTS - 1; i >= 0; i--) {
                    if (haveSegmentLock[i]) {
                        segments[i].segmentLock.writeLock().unlock();
                    }
                }
            }
        } finally {
            unlockLru();
        }
        while (h != null) {
            removalListener.onRemoval(new RemovalNotification<>(h.key, h.value, RemovalNotification.RemovalReason.INVALIDATED));
            h = h.after;
        }
        if (invalidatedNew != null) {
            for (Entry<K, V> entry : invalidatedNew) {
                removalListener.onRemoval(new RemovalNotification<>(entry.key, entry.value, RemovalNotification.RemovalReason.INVALIDATED));
            }
        }
    }

    /**
     * Force any outstanding size-based and time-based evictions to occur
     */
    public void refresh() {
        long now = now();
        lruLock.lock();
        try {
            evict(now);
        } finally {
            unlockLru();
        }
    }

    /**
     * The number of entries in the cache.
     *
     * @return the number of entries in the cache
     */
    public int count() {
        return count;
    }

    /**
     * The weight of the entries in the cache. Callers that already hold {@code lruLock} (for example,
     * removal listeners running during eviction) observe the live weight; other callers observe the
     * last published weight snapshot without acquiring {@code lruLock}.
     *
     * @return the weight of the entries in the cache
     */
    public long weight() {
        return lruLock.isHeldByCurrentThread() ? weight : publishedWeight;
    }

    /**
     * An LRU sequencing of the keys in the cache that supports removal. This sequence is not protected from mutations
     * to the cache (except for {@link Iterator#remove()}. The result of iteration under any other mutation is
     * undefined.
     *
     * @return an LRU-ordered {@link Iterable} over the keys in the cache
     */
    public Iterable<K> keys() {
        return () -> new Iterator<>() {
            private final CacheIterator iterator = new CacheIterator(head);

            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public K next() {
                return iterator.next().key;
            }

            @Override
            public void remove() {
                iterator.remove();
            }
        };
    }

    /**
     * An LRU sequencing of the values in the cache. This sequence is not protected from mutations
     * to the cache (except for {@link Iterator#remove()}. The result of iteration under any other mutation is
     * undefined.
     *
     * @return an LRU-ordered {@link Iterable} over the values in the cache
     */
    public Iterable<V> values() {
        return () -> new Iterator<>() {
            private final CacheIterator iterator = new CacheIterator(head);

            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public V next() {
                return iterator.next().value;
            }

            @Override
            public void remove() {
                iterator.remove();
            }
        };
    }

    /**
     * Performs an action for each cache entry in the cache. While iterating over the cache entries this method is protected from mutations
     * that occurs within the same cache segment by acquiring the segment's read lock during all the iteration. As such, the specified
     * consumer should not try to modify the cache. Modifications that occur in already traveled segments won't been seen by the consumer
     * but modification that occur in non yet traveled segments should be.
     *
     * @param consumer the {@link Consumer}
     */
    public void forEach(BiConsumer<K, V> consumer) {
        for (CacheSegment segment : segments) {
            segment.readLock.lock();
            try {
                if (segment.map == null) {
                    continue;
                }
                for (CompletableFuture<Entry<K, V>> future : segment.map.values()) {
                    try {
                        if (future != null && future.isDone()) {
                            final Entry<K, V> entry = future.get();
                            consumer.accept(entry.key, entry.value);
                        }
                    } catch (ExecutionException | InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                }
            } finally {
                segment.readLock.unlock();
            }
        }
    }

    private class CacheIterator implements Iterator<Entry<K, V>> {
        private Entry<K, V> current;
        private Entry<K, V> next;

        CacheIterator(Entry<K, V> head) {
            current = null;
            next = head;
        }

        @Override
        public boolean hasNext() {
            return next != null;
        }

        @Override
        public Entry<K, V> next() {
            current = next;
            next = next.after;
            return current;
        }

        @Override
        public void remove() {
            Entry<K, V> entry = current;
            if (entry != null) {
                CacheSegment segment = getCacheSegment(entry.key);
                segment.removeEntry(entry);
                lruLock.lock();
                try {
                    current = null;
                    delete(entry, RemovalNotification.RemovalReason.INVALIDATED);
                } finally {
                    unlockLru();
                }
            }
        }
    }

    /**
     * The cache statistics tracking hits, misses and evictions. These are taken on a best-effort basis meaning that
     * they could be out-of-date mid-flight.
     *
     * @return the current cache statistics
     */
    public Stats stats() {
        return new Stats(this.hits.sum(), misses.sum(), evictions.sum());
    }

    public static class Stats {
        private final long hits;
        private final long misses;
        private final long evictions;

        public Stats(long hits, long misses, long evictions) {
            this.hits = hits;
            this.misses = misses;
            this.evictions = evictions;
        }

        public long getHits() {
            return hits;
        }

        public long getMisses() {
            return misses;
        }

        public long getEvictions() {
            return evictions;
        }
    }

    private void promote(Entry<K, V> entry, long now) {
        boolean promoted = true;
        boolean notifyInvalidated = false;
        lruLock.lock();
        try {
            if (entry.superseded || entry.generation < invalidationGeneration) {
                entry.superseded = true;
                if (entry.state == State.NEW) {
                    entry.state = State.DELETED;
                    notifyInvalidated = true;
                }
                promoted = false;
            } else {
                switch (entry.state) {
                    case DELETED -> promoted = false;
                    case EXISTING -> relinkAtHead(entry);
                    case NEW -> linkAtHead(entry);
                }
            }
            if (promoted) {
                evict(now);
            }
        } finally {
            unlockLru();
        }
        if (notifyInvalidated) {
            removalListener.onRemoval(new RemovalNotification<>(entry.key, entry.value, RemovalNotification.RemovalReason.INVALIDATED));
        }
    }

    private void unlockLru() {
        if (lruLock.getHoldCount() == 1) {
            publishedWeight = weight;
        }
        lruLock.unlock();
    }

    /**
     * Evicts entries at the LRU tail that are currently expired or over the weight limit.
     */
    public void pruneExpired() {
        lruLock.lock();
        try {
            evict(now());
        } finally {
            unlockLru();
        }
    }

    private void evict(long now) {
        assert lruLock.isHeldByCurrentThread();

        while (tail != null && shouldPrune(tail, now)) {
            evictEntry(tail);
        }
    }

    private void evictEntry(Entry<K, V> entry) {
        assert lruLock.isHeldByCurrentThread();

        CacheSegment segment = getCacheSegment(entry.key);
        if (segment != null) {
            segment.removeEntry(entry);
        }
        delete(entry, RemovalNotification.RemovalReason.EVICTED);
    }

    private void delete(Entry<K, V> entry, RemovalNotification.RemovalReason removalReason) {
        assert lruLock.isHeldByCurrentThread();

        if (unlink(entry)) {
            removalListener.onRemoval(new RemovalNotification<>(entry.key, entry.value, removalReason));
        }
    }

    private boolean shouldPrune(Entry<K, V> entry, long now) {
        return exceedsWeight() || isExpired(entry, now);
    }

    private boolean exceedsWeight() {
        return maximumWeight != -1 && weight > maximumWeight;
    }

    private boolean isExpired(Entry<K, V> entry, long now) {
        return (entriesExpireAfterAccess && now - entry.accessTime > expireAfterAccessNanos)
            || (entriesExpireAfterWrite && now - entry.writeTime > expireAfterWriteNanos);
    }

    private boolean unlink(Entry<K, V> entry) {
        assert lruLock.isHeldByCurrentThread();

        if (entry.state == State.EXISTING) {
            final Entry<K, V> before = entry.before;
            final Entry<K, V> after = entry.after;

            if (before == null) {
                // removing the head
                assert head == entry;
                head = after;
                if (head != null) {
                    head.before = null;
                }
            } else {
                // removing inner element
                before.after = after;
                entry.before = null;
            }

            if (after == null) {
                // removing tail
                assert tail == entry;
                tail = before;
                if (tail != null) {
                    tail.after = null;
                }
            } else {
                // removing inner element
                after.before = before;
                entry.after = null;
            }

            count--;
            weight -= weigher.applyAsLong(entry.key, entry.value);
            entry.state = State.DELETED;
            return true;
        } else {
            return false;
        }
    }

    private void linkAtHead(Entry<K, V> entry) {
        assert lruLock.isHeldByCurrentThread();

        Entry<K, V> h = head;
        entry.before = null;
        entry.after = head;
        head = entry;
        if (h == null) {
            tail = entry;
        } else {
            h.before = entry;
        }

        count++;
        weight += weigher.applyAsLong(entry.key, entry.value);
        entry.state = State.EXISTING;
    }

    private void relinkAtHead(Entry<K, V> entry) {
        assert lruLock.isHeldByCurrentThread();

        if (head != entry) {
            unlink(entry);
            linkAtHead(entry);
        }
    }

    private CacheSegment getCacheSegment(K key) {
        return segments[key.hashCode() & 0xff];
    }
}
