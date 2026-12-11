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

/**
 * A shadow cache with LFU eviction and history: frequencies come from a count-min sketch, so a key that was popular before it was
 * evicted is remembered. Held keys are kept in one LRU list per frequency level, so the victim (the least frequent key, the least
 * recently used among those) and every update are O(1) array operations. As in TinyLFU, a new key seen less often than that victim
 * is not admitted. Levels are exact below 16 and powers of two above, where telling a key seen 40 times from one seen 50 times does
 * not matter. A held key's level is the sketch's estimate at its last access, refreshed for all held keys whenever the sketch halves;
 * it is deliberately not re-read at eviction time, which would cost a sketch lookup per victim for counts that only differ because
 * other keys share the key's counters.
 */
final class GhostLfu extends Ghost {
    private static final int NONE = -1;
    private static final int NOT_HELD = -2;
    private static final int LEVELS = 64;

    private final KeyDirectory directory;
    private final FrequencySketch sketch;
    private int[] weights = new int[0];   // clamped to the int range: no entry weighs that much
    private int[] level = new int[0];
    private int[] prev = new int[0];
    private int[] next = new int[0];       // NOT_HELD for a key that is not in the ghost
    private final int[] mru = new int[LEVELS];
    private final int[] lru = new int[LEVELS];
    private long nonEmpty;                 // bit i is set when level i holds a key
    private int held;
    private long total;

    GhostLfu(long maxWeight, int sketchWidth, long sketchSample, KeyDirectory directory) {
        super(maxWeight);
        this.directory = directory;
        this.sketch = new FrequencySketch(sketchWidth, sketchSample);
        Arrays.fill(mru, NONE);
        Arrays.fill(lru, NONE);
    }

    private static int levelOf(int frequency) {
        return frequency < 16 ? frequency : Math.min(LEVELS - 1, 12 + 31 - Integer.numberOfLeadingZeros(frequency));
    }

    @Override
    void ensureCapacity(int capacity) {
        if (capacity > next.length) {
            final int old = next.length;
            weights = Arrays.copyOf(weights, capacity);
            level = Arrays.copyOf(level, capacity);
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
        final int estimate = sketch.incrementAndEstimate(fp);
        if (sketch.wasHalved()) {
            rebuild();
        }
        if (next[id] != NOT_HELD) {
            final int target = levelOf(estimate);
            if (target != level[id] || id != mru[target]) {
                unlink(id);
                linkAtMru(id, target);
            }
            return HIT;
        }
        if (weight > maxWeight) {
            return REJECTED;
        }
        if (held > 0 && total + weight > maxWeight && levelOf(estimate) < Long.numberOfTrailingZeros(nonEmpty)) {
            return REJECTED;
        }
        while (total + weight > maxWeight && held > 0) {
            evictLeastFrequent(listener);
        }
        final int clamped = (int) Math.min(weight, Integer.MAX_VALUE);
        weights[id] = clamped;
        directory.hold(id);
        total += clamped;
        linkAtMru(id, levelOf(estimate));
        if (listener != null) {
            listener.inserted(fp, id);
        }
        return ADMITTED;
    }

    private void evictLeastFrequent(Membership listener) {
        final int id = lru[Long.numberOfTrailingZeros(nonEmpty)];
        unlink(id);
        next[id] = NOT_HELD;
        total -= weights[id];
        if (listener != null) {
            listener.evicted(directory.fingerprint(id), id);
        }
        directory.drop(id);
    }

    /** The number of keys held. */
    int held() {
        return held;
    }

    /** Halves the sketch now instead of at its next periodic halving, because its history has gone stale. */
    void age() {
        sketch.halve();
        rebuild();
    }

    /** After the sketch was halved every level is stale: put every held key on the level of its new estimate, keeping the order. */
    private void rebuild() {
        int count = 0;
        final int[] order = new int[held];   // transient: a rebuild only follows a halving of the sketch
        long bits = nonEmpty;
        while (bits != 0) {
            final int l = Long.numberOfTrailingZeros(bits);
            bits &= bits - 1;
            for (int id = lru[l]; id != NONE; id = prev[id]) {   // from the least to the most recently used
                order[count++] = id;
            }
        }
        Arrays.fill(mru, NONE);
        Arrays.fill(lru, NONE);
        nonEmpty = 0;
        held = 0;
        for (int i = 0; i < count; i++) {
            final int id = order[i];
            linkAtMru(id, levelOf(sketch.estimate(directory.fingerprint(id))));
        }
    }

    @Override
    void checkInvariants() {
        long sum = 0;
        int count = 0;
        for (int l = 0; l < LEVELS; l++) {
            final boolean flagged = (nonEmpty & (1L << l)) != 0;
            if (flagged != (mru[l] != NONE) || (mru[l] != NONE) != (lru[l] != NONE)) {
                throw new AssertionError("lfu ghost: level " + l + " bookkeeping is inconsistent");
            }
            int previous = NONE;
            for (int id = mru[l]; id != NONE; id = next[id]) {
                if (level[id] != l || prev[id] != previous) {
                    throw new AssertionError("lfu ghost: broken link at id " + id + " on level " + l);
                }
                previous = id;
                sum += weights[id];
                if (++count > next.length) {
                    throw new AssertionError("lfu ghost: cycle");
                }
            }
            if (previous != lru[l]) {
                throw new AssertionError("lfu ghost: wrong tail on level " + l);
            }
        }
        int members = 0;
        for (int id = 0; id < next.length; id++) {
            if (next[id] != NOT_HELD) {
                members++;
            }
        }
        if (members != count || count != held) {
            throw new AssertionError("lfu ghost: " + members + " members, " + count + " listed, held=" + held);
        }
        if (sum != total || total > maxWeight) {
            throw new AssertionError("lfu ghost: total " + total + " but weights sum to " + sum + ", max " + maxWeight);
        }
    }

    private void linkAtMru(int id, int target) {
        level[id] = target;
        prev[id] = NONE;
        next[id] = mru[target];
        if (mru[target] != NONE) {
            prev[mru[target]] = id;
        } else {
            lru[target] = id;
            nonEmpty |= 1L << target;
        }
        mru[target] = id;
        held++;
    }

    private void unlink(int id) {
        final int l = level[id];
        final int p = prev[id];
        final int n = next[id];
        if (p != NONE) {
            next[p] = n;
        } else {
            mru[l] = n;
        }
        if (n != NONE) {
            prev[n] = p;
        } else {
            lru[l] = p;
            if (p == NONE) {
                nonEmpty &= ~(1L << l);
            }
        }
        held--;
    }
}
