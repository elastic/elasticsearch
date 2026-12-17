/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.predicatecache;

import java.util.concurrent.atomic.LongAdder;

/**
 * The counts behind {@link BlockPredicateCacheStats}, kept once for the process. Each is a {@link LongAdder}, so that
 * the threads of a search count without meeting: they are bumped once a block or once a query and never for a document.
 */
final class Counters {

    private Counters() {}

    static final LongAdder CACHES_OPENED = new LongAdder();
    static final LongAdder CACHES_CLOSED = new LongAdder();
    static final LongAdder ENTRIES_CREATED = new LongAdder();
    static final LongAdder ENTRIES_REMOVED = new LongAdder();
    static final LongAdder ENTRY_HITS = new LongAdder();
    static final LongAdder ENTRIES_REFUSED = new LongAdder();
    static final LongAdder EVICTIONS = new LongAdder();
    static final LongAdder QUERIES_WRAPPED = new LongAdder();
    static final LongAdder QUERIES_BYPASSED = new LongAdder();
    static final LongAdder BLOCKS_DECIDED_NONE = new LongAdder();
    static final LongAdder BLOCKS_DECIDED_ALL = new LongAdder();
    static final LongAdder BLOCKS_DECIDED_MIXED = new LongAdder();
    static final LongAdder BLOCKS_SKIPPED = new LongAdder();
    static final LongAdder BLOCKS_EMITTED = new LongAdder();
    static final LongAdder BLOCKS_READ_MIXED = new LongAdder();
    static final LongAdder BLOCKS_READ_UNKNOWN = new LongAdder();

    /** A block a scan went through, in the state the cache knew it in. */
    static void visited(byte state) {
        switch (state) {
            case BlockStates.NONE -> BLOCKS_SKIPPED.increment();
            case BlockStates.ALL -> BLOCKS_EMITTED.increment();
            case BlockStates.MIXED -> BLOCKS_READ_MIXED.increment();
            case BlockStates.UNKNOWN -> BLOCKS_READ_UNKNOWN.increment();
            default -> throw new AssertionError("unknown block state [" + state + "]");
        }
    }

    /** A block recorded in the state a scan found it in. */
    static void decided(byte state) {
        switch (state) {
            case BlockStates.NONE -> BLOCKS_DECIDED_NONE.increment();
            case BlockStates.ALL -> BLOCKS_DECIDED_ALL.increment();
            case BlockStates.MIXED -> BLOCKS_DECIDED_MIXED.increment();
            default -> throw new AssertionError("a block is not decided as [" + state + "]");
        }
    }
}
