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

    /** What the caches of this process hold and have done; see {@link BlockPredicateCacheStats}. */
    public static BlockPredicateCacheStats stats() {
        return new BlockPredicateCacheStats(
            Counters.CACHES_OPENED.sum() - Counters.CACHES_CLOSED.sum(),
            Counters.ENTRIES_CREATED.sum() - Counters.ENTRIES_REMOVED.sum(),
            totalBytes.get(),
            Counters.ENTRY_HITS.sum(),
            Counters.ENTRIES_CREATED.sum(),
            Counters.ENTRIES_REFUSED.sum(),
            Counters.EVICTIONS.sum(),
            Counters.QUERIES_WRAPPED.sum(),
            Counters.QUERIES_BYPASSED.sum(),
            Counters.BLOCKS_DECIDED_NONE.sum(),
            Counters.BLOCKS_DECIDED_ALL.sum(),
            Counters.BLOCKS_DECIDED_MIXED.sum(),
            Counters.BLOCKS_SKIPPED.sum(),
            Counters.BLOCKS_EMITTED.sum(),
            Counters.BLOCKS_READ_MIXED.sum(),
            Counters.BLOCKS_READ_UNKNOWN.sum()
        );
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
     * it is set, and a segment keeps the cache it was opened with.
     */
    private static volatile int defaultBlockShift = DEFAULT_BLOCK_SHIFT;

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

    /** The cache a segment of {@code maxDoc} documents starts with, or null when caching is off. */
    public static BlockPredicateCache createDefault(int maxDoc) {
        final int shift = defaultBlockShift;
        return shift == 0 ? null : new BlockPredicateCache(maxDoc, shift, DEFAULT_MAX_ENTRIES);
    }

    private final int maxDoc;
    private final int blockShift;
    private final int maxEntries;
    private final long maxBytes;
    /** Least recently used first. */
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
        Counters.CACHES_OPENED.increment();
    }

    public BlockPredicateCache(int maxDoc, int blockShift, int maxEntries) {
        this(maxDoc, blockShift, maxEntries, DEFAULT_MAX_BYTES);
    }

    public BlockPredicateCache(int maxDoc) {
        this(maxDoc, DEFAULT_BLOCK_SHIFT, DEFAULT_MAX_ENTRIES);
    }

    /**
     * The states for {@code key}, which are all {@link BlockStates#UNKNOWN} the first time, or null when there is no room
     * for them: the entry is larger than the cache may hold, or nothing is left to evict and the node is at its ceiling,
     * or the cache is closed. The caller then runs its query without the cache.
     */
    @Nullable
    public synchronized BlockStates states(Object key) {
        final BlockStates found = entries.get(key);
        if (found != null) {
            Counters.ENTRY_HITS.increment();
            return found;
        }
        if (closed) {
            Counters.ENTRIES_REFUSED.increment();
            return null;
        }
        final long entryBytes = BlockStates.ramBytesUsed(BlockStates.blockCount(maxDoc, blockShift)) + ENTRY_OVERHEAD_BYTES;
        if (entryBytes > maxBytes) {
            Counters.ENTRIES_REFUSED.increment();
            return null;
        }
        while (entries.isEmpty() == false && (entries.size() >= maxEntries || bytes + entryBytes > maxBytes)) {
            evictEldest();
        }
        // The node's ceiling is shared, so this cache gives up its own least recently used for room before it refuses.
        while (reserve(entryBytes) == false) {
            if (entries.isEmpty()) {
                Counters.ENTRIES_REFUSED.increment();
                return null;
            }
            evictEldest();
        }
        bytes += entryBytes;
        final BlockStates created = new BlockStates(maxDoc, blockShift);
        entries.put(key, created);
        Counters.ENTRIES_CREATED.increment();
        return created;
    }

    private void evictEldest() {
        final Iterator<BlockStates> eldest = entries.values().iterator();
        final BlockStates states = eldest.next();
        eldest.remove();
        release(states.ramBytesUsed() + ENTRY_OVERHEAD_BYTES);
        Counters.EVICTIONS.increment();
        Counters.ENTRIES_REMOVED.increment();
    }

    private void release(long entryBytes) {
        bytes -= entryBytes;
        totalBytes.addAndGet(-entryBytes);
    }

    /** Forgets everything, so the next query of each kind starts with every block unknown. */
    public synchronized void clear() {
        Counters.ENTRIES_REMOVED.add(entries.size());
        entries.clear();
        totalBytes.addAndGet(-bytes);
        bytes = 0;
    }

    /** Gives back everything and takes no more entries, as the segment it belongs to is closed. */
    @Override
    public synchronized void close() {
        clear();
        if (closed == false) {
            Counters.CACHES_CLOSED.increment();
        }
        closed = true;
    }

    public synchronized int size() {
        return entries.size();
    }

    /** What this cache holds, estimated: the states and a share for the key and the map. */
    public synchronized long ramBytesUsed() {
        return bytes;
    }
}
