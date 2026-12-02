/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.predicatecache;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The {@link BlockStates} of the queries run against one segment, least recently used out first. It belongs to the
 * segment's doc values producer and goes with it, so it can never outlive the segment or pin a closed shard.
 *
 * <p>An entry is a few bytes a block and is filled by the scans that use it, so inserting one costs one small array
 * and nothing is computed to build it. That is what lets every query take an entry.
 *
 * <p>The key is whatever stands for the query: it must name the column and the predicate through {@code equals}.
 */
public final class BlockPredicateCache {

    /**
     * 256 documents a block. Smaller blocks found more to skip in every benchmarked shape, and blocks of 128 to 512 gave
     * the same gain where the matches are in runs; 256 costs half the memory of 128 for a little less of the gain where
     * they are spread thin.
     */
    public static final int DEFAULT_BLOCK_SHIFT = 8;
    public static final int DEFAULT_MAX_ENTRIES = 128;
    private static final int MIN_BLOCK_SHIFT = 7;
    private static final int MAX_BLOCK_SHIFT = 20;

    /** Names the block size, as a shift, a node starts with: 0 turns the cache off. */
    public static final String BLOCK_SHIFT_PROPERTY = "es.columnar.predicate_cache.block_shift";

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
    private final Map<Object, BlockStates> entries;

    public BlockPredicateCache(int maxDoc, int blockShift, int maxEntries) {
        if (blockShift < MIN_BLOCK_SHIFT || blockShift > MAX_BLOCK_SHIFT) {
            throw new IllegalArgumentException("block shift [" + blockShift + "] out of range");
        }
        this.maxDoc = maxDoc;
        this.blockShift = blockShift;
        this.entries = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Object, BlockStates> eldest) {
                return size() > maxEntries;
            }
        };
    }

    public BlockPredicateCache(int maxDoc) {
        this(maxDoc, DEFAULT_BLOCK_SHIFT, DEFAULT_MAX_ENTRIES);
    }

    /** The states for {@code key}, which are all {@link BlockStates#UNKNOWN} the first time. */
    public synchronized BlockStates states(Object key) {
        return entries.computeIfAbsent(key, k -> new BlockStates(maxDoc, blockShift));
    }

    /** Forgets everything, so the next query of each kind starts with every block unknown. */
    public synchronized void clear() {
        entries.clear();
    }

    public synchronized int size() {
        return entries.size();
    }

    public synchronized long ramBytesUsed() {
        long bytes = 0;
        for (BlockStates states : entries.values()) {
            bytes += states.ramBytesUsed();
        }
        return bytes;
    }
}
