/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.common.cache;

/** Replays a fixed LFU policy with periodic aging, independent of the adaptive controller's LRU feedback and policy switches. */
final class FixedLfu {
    private final KeyDirectory directory = new KeyDirectory();
    private final AdaptiveEvictionController.GhostLfu policy;

    FixedLfu(long capacity) {
        policy = new AdaptiveEvictionController.GhostLfu(
            capacity,
            AdaptiveEviction.DEFAULT_SKETCH_WIDTH,
            AdaptiveEviction.DEFAULT_SKETCH_SAMPLE,
            directory
        );
    }

    int access(int key, long weight) {
        final int id = directory.getOrCreate(key);
        policy.ensureCapacity(directory.capacity());
        final int status = policy.access(Integer.toUnsignedLong(key), id, weight, null);
        directory.releaseIfUnheld(id);
        return status;
    }
}
