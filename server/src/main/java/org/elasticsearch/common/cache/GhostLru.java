/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.cache;

import java.util.Arrays;

/** A shadow cache with plain LRU eviction: a doubly linked list threaded through per-id arrays. */
final class GhostLru extends Ghost {
    private static final int NONE = -1;
    private static final int NOT_HELD = -2;

    private final KeyDirectory directory;
    private int[] weights = new int[0];   // clamped to the int range: no entry weighs that much
    private int[] prev = new int[0];
    private int[] next = new int[0];   // NOT_HELD for a key that is not in the ghost
    private int head = NONE;           // most recently used
    private int tail = NONE;           // least recently used
    private long total;

    GhostLru(long maxWeight, KeyDirectory directory) {
        super(maxWeight);
        this.directory = directory;
    }

    @Override
    void ensureCapacity(int capacity) {
        if (capacity > next.length) {
            final int old = next.length;
            weights = Arrays.copyOf(weights, capacity);
            prev = Arrays.copyOf(prev, capacity);
            next = Arrays.copyOf(next, capacity);
            Arrays.fill(next, old, capacity, NOT_HELD);
        }
    }

    @Override
    boolean contains(long fingerprint, int id) {
        return next[id] != NOT_HELD;
    }

    @Override
    int access(long fp, int id, long weight, Membership listener) {
        if (next[id] != NOT_HELD) {
            if (id != head) {
                unlink(id);
                linkAtHead(id);
            }
            return HIT;
        }
        if (weight > maxWeight) {
            return REJECTED;
        }
        final int clamped = (int) Math.min(weight, Integer.MAX_VALUE);
        weights[id] = clamped;
        linkAtHead(id);
        directory.hold(id);
        total += clamped;
        if (listener != null) {
            listener.inserted(fp, id);
        }
        while (total > maxWeight && tail != NONE) {
            final int eldest = tail;
            unlink(eldest);
            next[eldest] = NOT_HELD;
            total -= weights[eldest];
            if (listener != null) {
                listener.evicted(directory.fingerprint(eldest), eldest);
            }
            directory.drop(eldest);
        }
        return ADMITTED;
    }

    @Override
    void checkInvariants() {
        long sum = 0;
        int count = 0;
        int previous = NONE;
        for (int id = head; id != NONE; id = next[id]) {
            if (prev[id] != previous) {
                throw new AssertionError("lru ghost: broken prev link at id " + id);
            }
            previous = id;
            sum += weights[id];
            if (++count > next.length) {
                throw new AssertionError("lru ghost: cycle");
            }
        }
        if (previous != tail) {
            throw new AssertionError("lru ghost: wrong tail");
        }
        int members = 0;
        for (int id = 0; id < next.length; id++) {
            if (next[id] != NOT_HELD) {
                members++;
            }
        }
        if (members != count) {
            throw new AssertionError("lru ghost: " + members + " members but " + count + " listed");
        }
        if (sum != total || total > maxWeight) {
            throw new AssertionError("lru ghost: total " + total + " but weights sum to " + sum + ", max " + maxWeight);
        }
    }

    private void linkAtHead(int id) {
        prev[id] = NONE;
        next[id] = head;
        if (head != NONE) {
            prev[head] = id;
        } else {
            tail = id;
        }
        head = id;
    }

    private void unlink(int id) {
        final int p = prev[id];
        final int n = next[id];
        if (p != NONE) {
            next[p] = n;
        } else {
            head = n;
        }
        if (n != NONE) {
            prev[n] = p;
        } else {
            tail = p;
        }
    }
}
