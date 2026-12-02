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

    /** 4096 documents a block. */
    public static final int DEFAULT_BLOCK_SHIFT = 12;
    public static final int DEFAULT_MAX_ENTRIES = 128;

    /**
     * The block size a segment's cache is built with, as a shift, or 0 for no cache. A prototype seam so a benchmark
     * can compare block sizes, since a segment is opened by name and cannot be handed one. To be replaced by an index
     * setting once a size is chosen.
     */
    private static volatile int defaultBlockShift = DEFAULT_BLOCK_SHIFT;

    public static void setDefaultBlockShift(int blockShift) {
        defaultBlockShift = blockShift;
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
        if (blockShift < 7 || blockShift > 20) {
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
