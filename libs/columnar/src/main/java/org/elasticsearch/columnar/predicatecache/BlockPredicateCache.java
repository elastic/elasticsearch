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
     * 256 documents a block. Smaller blocks found more to skip in every benchmarked shape, and blocks of 128 to 512 gave
     * the same gain where the matches are in runs; 256 costs half the memory of 128 for a little less of the gain where
     * they are spread thin.
     */
    public static final int DEFAULT_BLOCK_SHIFT = 8;
    public static final int DEFAULT_MAX_ENTRIES = 128;
    /** What one segment's cache may hold. An entry is a few bytes a block, so this is a good many entries of a large segment. */
    public static final long DEFAULT_MAX_BYTES = 1L << 20;
    /** What every segment's cache may hold together. */
    public static final long DEFAULT_MAX_TOTAL_BYTES = 32L << 20;
    /** What a map entry and a key come to besides the states, which varies with the query and is only estimated. */
    private static final long ENTRY_OVERHEAD_BYTES = 256;
    private static final int MIN_BLOCK_SHIFT = 7;
    private static final int MAX_BLOCK_SHIFT = 20;

    /** Names the block size, as a shift, a node starts with: 0 turns the cache off. */
    public static final String BLOCK_SHIFT_PROPERTY = "es.columnar.predicate_cache.block_shift";
    /** Names the bytes every segment's cache may hold together. */
    public static final String MAX_TOTAL_BYTES_PROPERTY = "es.columnar.predicate_cache.max_total_bytes";

    /** What every cache of the node holds, so that they can be held to a ceiling together. */
    private static final AtomicLong totalBytes = new AtomicLong();
    private static volatile long maxTotalBytes = Long.getLong(MAX_TOTAL_BYTES_PROPERTY, DEFAULT_MAX_TOTAL_BYTES);

    /** A prototype seam, like {@link #setDefaultBlockShift}: the ceiling over every segment's cache. */
    public static void setMaxTotalBytes(long bytes) {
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
     * The block size a segment's cache is built with, as a shift, or 0 for no cache. A prototype seam, set from
     * {@link #BLOCK_SHIFT_PROPERTY} so an experiment can turn the cache off or size it without a build, and by a
     * benchmark, since a segment is opened by name and cannot be handed one. To be replaced by an index setting once
     * a size is chosen.
     */
    private static volatile int defaultBlockShift = checked(Integer.getInteger(BLOCK_SHIFT_PROPERTY, DEFAULT_BLOCK_SHIFT));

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
            return found;
        }
        if (closed) {
            return null;
        }
        final long entryBytes = new BlockStates(maxDoc, blockShift).ramBytesUsed() + ENTRY_OVERHEAD_BYTES;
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
    public synchronized void clear() {
        entries.clear();
        totalBytes.addAndGet(-bytes);
        bytes = 0;
    }

    /** Gives back everything and takes no more entries, as the segment it belongs to is closed. */
    @Override
    public synchronized void close() {
        clear();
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
