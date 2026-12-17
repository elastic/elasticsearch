/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.elasticsearch.columnar.predicatecache.BlockPredicateCache;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

/**
 * What the block predicate cache tests share. A segment's cache is off until a node turns it on, and these tests read through
 * the cache a segment opens with, so each test turns it on and it is turned off after. A cache a test makes is closed after
 * it, since what one holds is charged to the node until it is.
 */
public abstract class BlockPredicateCacheTestCase extends ESTestCase {

    private final List<BlockPredicateCache> caches = new ArrayList<>();

    @Before
    public void turnTheCacheOn() {
        BlockPredicateCache.setDefaultBlockShift(BlockPredicateCache.DEFAULT_BLOCK_SHIFT);
    }

    @After
    public void closeCachesAndTurnTheCacheOff() {
        closeCaches();
        BlockPredicateCache.setDefaultBlockShift(0);
    }

    protected final BlockPredicateCache newCache(int maxDoc, int blockShift, int maxEntries, long maxBytes) {
        final BlockPredicateCache cache = new BlockPredicateCache(maxDoc, blockShift, maxEntries, maxBytes);
        caches.add(cache);
        return cache;
    }

    /** Closes the caches made so far, for a test that checks what closing gives back before this class's teardown runs. */
    protected final void closeCaches() {
        caches.forEach(BlockPredicateCache::close);
        caches.clear();
    }
}
