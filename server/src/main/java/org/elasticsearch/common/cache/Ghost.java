/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.cache;

/**
 * A shadow cache ("ghost"): it replays the accesses of a real cache under one eviction policy, to tell whether that policy would have
 * hit, but holds only the 32-bit hash codes of keys, never keys or values. Its per-key state lives in arrays indexed by the key's
 * {@link KeyDirectory} id, and it holds that id (see {@link KeyDirectory#hold}) for as long as it holds the key. Not thread-safe;
 * guarded by the owning cache's LRU lock.
 */
abstract class Ghost {

    /**
     * Told when a ghost starts or stops holding a key. {@code id} is the key's {@link KeyDirectory} id, or ABSENT if the ghost does
     * not know it.
     */
    interface Membership {
        /** For a ghost whose membership nobody tracks. */
        Membership NOOP = new Membership() {
            @Override
            public void inserted(long fingerprint, int id) {}

            @Override
            public void evicted(long fingerprint, int id) {}
        };

        void inserted(long fingerprint, int id);

        void evicted(long fingerprint, int id);
    }

    /** The key was not held and the ghost did not admit it. */
    static final int REJECTED = 0;
    /** The key was not held; the ghost admitted it (possibly evicting others). */
    static final int ADMITTED = 1;
    /** The key was held. */
    static final int HIT = 2;

    final long maxWeight;

    Ghost(long maxWeight) {
        this.maxWeight = maxWeight;
    }

    /** Makes room for the per-id state of ids below {@code capacity}. */
    void ensureCapacity(int capacity) {}

    /**
     * Replays one access of the key with the given {@link KeyDirectory} id; returns {@link #REJECTED}, {@link #ADMITTED} or
     * {@link #HIT}. {@code listener} must not be null; pass {@link Membership#NOOP} when nobody tracks the membership.
     */
    abstract int access(long fingerprint, int id, long weight, Membership listener);

    /** Whether the ghost holds the key with this {@link KeyDirectory} id. */
    abstract boolean contains(int id);

    /** Verifies internal consistency; for tests. */
    void checkInvariants() {}
}
