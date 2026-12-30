/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.search.stats;

import org.apache.lucene.index.LeafReaderContext;

/**
 * Splits the search load of the shards of an index between a fixed set of windows by the segment a search reads. The load and CPU
 * of a shard are the sum of those of its windows, and its stats report the load, CPU and waiting of each. Load that nothing places
 * in a window goes to window 0, so that should be the window of the newest data.
 */
public interface SearchLoadWindows {

    /**
     * The most windows an index can have, as the windows of a search are tracked in a {@code long}.
     */
    int MAX_COUNT = Long.SIZE;

    /**
     * The number of windows, from 1 to {@link #MAX_COUNT}. It doesn't change.
     */
    int count();

    /**
     * The name of {@code window} in the shard stats. Windows with the same name add up across shards.
     */
    default String name(int window) {
        return Integer.toString(window);
    }

    /**
     * The window of {@code leaf} at the time of the call, from 0 to {@link #count()} - 1. A segment can change window as it ages.
     * Called for every segment a search reads, so it should be cheap.
     */
    int windowOf(LeafReaderContext leaf);
}
