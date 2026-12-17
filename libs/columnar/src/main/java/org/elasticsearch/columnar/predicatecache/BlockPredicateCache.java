/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.predicatecache;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The {@link BlockStates} of the queries run against one segment, least recently used out first. It belongs to the
 * segment's doc values producer and goes with it, so it can never outlive the segment or pin a closed shard.
 *
 * <p>An entry is a few bytes a block and is filled by the scans that use it, so inserting one costs one small array
 * and nothing is computed to build it. That is what lets every query take an entry.
 *
 * <p>The key is whatever stands for the query: it must name the column and the predicate through {@code equals}.
 *
 * <p>Memory is bounded three ways, none of which is the circuit breaker, which a segment's doc values cannot reach: a
 * number of entries, a number of bytes for the segment, and a number of bytes for every segment of the node, which each
 * cache takes its share of as it fills and gives back as it evicts and when it is closed. An entry that does not fit is not
 * made, and a query that cannot have one is run as if there were no cache.
 */
public final class BlockPredicateCache implements Releasable {

    /**
     * 1024 documents a block. Smaller blocks find more to skip where the matches are spread thin, but an entry is dense, two
     * bits a block of the whole segment, so the block size is also what an entry costs: about 48 KiB for a segment of 200
     * million documents at 1024, against 191 KiB at 256. Where the matches are in runs 1024 gives nearly all the gain of the
     * smaller sizes; where they are spread thin it gives less of it.
     */
    public static final int DEFAULT_BLOCK_SHIFT = 10;
    public static final int DEFAULT_MAX_ENTRIES = 128;
    /** What one segment's cache may hold. An entry is a few bytes a block, so this is a good many entries of a large segment. */
    public static final long DEFAULT_MAX_BYTES = 1L << 20;
    /** What every segment's cache may hold together. */
    public static final long DEFAULT_MAX_TOTAL_BYTES = 32L << 20;
    /** What a map entry and a key come to besides the states, which varies with the query and is only estimated. */
    private static final long ENTRY_OVERHEAD_BYTES = 256;
    private static final int MIN_BLOCK_SHIFT = 7;
    private static final int MAX_BLOCK_SHIFT = 20;

    /** What every cache of the node holds, so that they can be held to a ceiling together. */
    private static final AtomicLong totalBytes = new AtomicLong();
    private static volatile long maxTotalBytes = DEFAULT_MAX_TOTAL_BYTES;

    /**
     * The ceiling over every segment's cache. Process-wide, like the caches' count of what they hold, and set by whatever
     * owns the node's settings: a segment is opened by name and cannot be handed it.
     */
    public static void setMaxTotalBytes(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("a ceiling of [" + bytes + "] bytes is not a size");
        }
        maxTotalBytes = bytes;
    }

    /** What every cache of the node holds, as it has charged itself for it. */
    public static long totalRamBytesUsed() {
        return totalBytes.get();
    }

    private static boolean reserve(long bytes) {
        while (true) {
            final long current = totalBytes.get();
            if (current + bytes > maxTotalBytes) {
                return false;
            }
            if (totalBytes.compareAndSet(current, current + bytes)) {
                return true;
            }
        }
    }

    /**
     * The block size a segment's cache is built with, as a shift, or 0 for no cache. Process-wide and set by whatever owns the
     * node's settings, since a segment is opened by name and cannot be handed one: it applies to the segments opened after
     * it is set, and a segment keeps the cache it was opened with. It starts at 0, so a segment opened where nothing has
     * turned the cache on, as by a tool that reads an index without a node, has no cache.
     */
    private static volatile int defaultBlockShift = 0;

    private static int checked(int blockShift) {
        if (blockShift != 0 && (blockShift < MIN_BLOCK_SHIFT || blockShift > MAX_BLOCK_SHIFT)) {
            throw new IllegalArgumentException(
                "block shift [" + blockShift + "] must be 0 or between " + MIN_BLOCK_SHIFT + " and " + MAX_BLOCK_SHIFT
            );
        }
        return blockShift;
    }

    public static void setDefaultBlockShift(int blockShift) {
        defaultBlockShift = checked(blockShift);
    }

    /**
     * The most entries, and the most bytes, a segment's cache is built to hold. Set like {@link #defaultBlockShift}, and like it
     * they apply to the segments opened after they are set.
     */
    private static volatile int defaultMaxEntries = DEFAULT_MAX_ENTRIES;
    private static volatile long defaultMaxBytes = DEFAULT_MAX_BYTES;

    public static void setDefaultMaxEntries(int maxEntries) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("a segment's cache holds at least one entry, not [" + maxEntries + "]");
        }
        defaultMaxEntries = maxEntries;
    }

    public static void setDefaultMaxBytes(long maxBytes) {
        if (maxBytes < 0) {
            throw new IllegalArgumentException("a limit of [" + maxBytes + "] bytes is not a size");
        }
        defaultMaxBytes = maxBytes;
    }

    /** The cache a segment of {@code maxDoc} documents starts with, or null when caching is off. */
    public static BlockPredicateCache createDefault(int maxDoc) {
        final int shift = defaultBlockShift;
        return shift == 0 ? null : new BlockPredicateCache(maxDoc, shift, defaultMaxEntries, defaultMaxBytes);
    }

    private final int maxDoc;
    private final int blockShift;
    private final int maxEntries;
    private final long maxBytes;
    /** Guards the entries and what they are charged; see {@link #states} for why a lookup only tries it. */
    private final ReentrantLock lock = new ReentrantLock();
    /** Least recently used first. A lookup reorders it, so a hit takes the lock as a miss does. */
    private final Map<Object, BlockStates> entries = new LinkedHashMap<>(16, 0.75f, true);
    /** What this cache has charged the node for, which is what it holds. */
    private long bytes;
    private boolean closed;

    public BlockPredicateCache(int maxDoc, int blockShift, int maxEntries, long maxBytes) {
        if (blockShift < MIN_BLOCK_SHIFT || blockShift > MAX_BLOCK_SHIFT) {
            throw new IllegalArgumentException("block shift [" + blockShift + "] out of range");
        }
        this.maxDoc = maxDoc;
        this.blockShift = blockShift;
        this.maxEntries = maxEntries;
        this.maxBytes = maxBytes;
    }

    public BlockPredicateCache(int maxDoc, int blockShift, int maxEntries) {
        this(maxDoc, blockShift, maxEntries, DEFAULT_MAX_BYTES);
    }

    public BlockPredicateCache(int maxDoc) {
        this(maxDoc, DEFAULT_BLOCK_SHIFT, DEFAULT_MAX_ENTRIES);
    }

    /**
     * The states for {@code key}, which are all {@link BlockStates#UNKNOWN} the first time, or null when there are none to
     * have: another search holds the cache's lock, the entry is larger than the cache may hold, nothing is left to evict
     * and the node is at its ceiling, or the cache is closed. The caller then runs its query without the cache.
     *
     * <p>As Lucene's {@code LRUQueryCache} does, a search that finds the lock busy runs without the cache rather than
     * wait for it. A lookup is short, but its key's {@code equals} can be as costly as a large set of terms or a large
     * automaton, and a search must never queue behind the cache.
     */
    @Nullable
    public BlockStates states(Object key) {
        if (lock.tryLock() == false) {
            return null;
        }
        try {
            return statesLocked(key);
        } finally {
            lock.unlock();
        }
    }

    private BlockStates statesLocked(Object key) {
        final BlockStates found = entries.get(key);
        if (found != null) {
            return found;
        }
        if (closed) {
            return null;
        }
        final long entryBytes = BlockStates.ramBytesUsed(BlockStates.blockCount(maxDoc, blockShift)) + ENTRY_OVERHEAD_BYTES;
        if (entryBytes > maxBytes) {
            return null;
        }
        while (entries.isEmpty() == false && (entries.size() >= maxEntries || bytes + entryBytes > maxBytes)) {
            evictEldest();
        }
        // The node's ceiling is shared, so this cache gives up its own least recently used for room before it refuses.
        while (reserve(entryBytes) == false) {
            if (entries.isEmpty()) {
                return null;
            }
            evictEldest();
        }
        bytes += entryBytes;
        final BlockStates created = new BlockStates(maxDoc, blockShift);
        entries.put(key, created);
        return created;
    }

    private void evictEldest() {
        final Iterator<BlockStates> eldest = entries.values().iterator();
        final BlockStates states = eldest.next();
        eldest.remove();
        release(states.ramBytesUsed() + ENTRY_OVERHEAD_BYTES);
    }

    private void release(long entryBytes) {
        bytes -= entryBytes;
        totalBytes.addAndGet(-entryBytes);
    }

    /** Forgets everything, so the next query of each kind starts with every block unknown. */
    public void clear() {
        lock.lock();
        try {
            entries.clear();
            totalBytes.addAndGet(-bytes);
            bytes = 0;
        } finally {
            lock.unlock();
        }
    }

    /** Gives back everything and takes no more entries, as the segment it belongs to is closed. */
    @Override
    public void close() {
        // Waits for the lock, as a lookup does not: what the cache holds must go back.
        lock.lock();
        try {
            clear();
            closed = true;
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return entries.size();
        } finally {
            lock.unlock();
        }
    }

    /** What this cache holds, estimated: the states and a share for the key and the map. */
    public long ramBytesUsed() {
        lock.lock();
        try {
            return bytes;
        } finally {
            lock.unlock();
        }
    }
}
