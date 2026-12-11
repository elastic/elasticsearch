/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.common.cache;

import java.util.SplittableRandom;

/**
 * The state machine behind {@link AdaptiveEviction}. Every method must be called with the owning cache's LRU lock held.
 * <p>
 * Shadow caches ("ghosts") of the same maximum weight replay every access of the real cache; each ghost's miss indicator drives a
 * Hedge weight vector with fixed share. One ghost is "followed". The real cache keeps its normal LRU list, but when it is over
 * weight it evicts, in this order: a just-inserted entry that the followed ghost would not have admitted, the oldest real entry
 * the followed ghost does not hold, and finally the least recently used entry. Changing the followed ghost uses the
 * minimal-switching coupling: stay unless the followed ghost's weight fell, then move with the probability of the fall to a
 * ghost chosen in proportion to the weight increases.
 * <p>
 * This runs on every cache access under the cache's single LRU lock, so its cost is added to every lookup. The LRU and LFU ghosts and
 * the table of real entries therefore keep their per-key state in primitive arrays indexed by a {@link KeyDirectory} id: an access
 * hashes its key once, allocates nothing and boxes nothing.
 */
final class AdaptiveEvictionController<K, V> {

    /**
     * The Hedge weights are updated once per this many accesses, with the summed losses of the block and the fixed share of the block
     * compounded. That is the standard mini-batch (delayed feedback) form of Hedge; it makes the learner react up to
     * {@code UPDATE_BLOCK - 1} requests later, which does not matter for caches that see thousands of requests between traffic changes,
     * and it takes the weight update off most accesses.
     */
    private static final int UPDATE_BLOCK = 4;

    /**
     * The LFU ghost's history goes stale when the popular keys change: it then keeps missing keys the LRU ghost hits until the next
     * periodic halving of its sketch. A one-sided CUSUM of (LFU miss - LRU miss - AGING_SLACK) per access detects that, and the sketch is
     * halved as soon as it exceeds AGING_THRESHOLD. The slack keeps chance streaks from triggering it when both ghosts are about as good.
     * Two agings are at least a quarter as many accesses apart as the LFU ghost holds keys, so that re-levelling those keys costs at most
     * four sketch estimates per access on average, whatever the traffic.
     */
    private static final int AGING_THRESHOLD = 10;
    private static final double AGING_SLACK = 0.03;

    private final KeyDirectory directory = new KeyDirectory();
    private final GhostLfu lfu;
    private final Ghost[] experts;   // {lru, lfu}
    private final String[] names;
    private final double[] weights;
    private final double[] previousWeights;
    private final int[] pendingLoss;
    private final double[] missPowers;
    private double staleness;   // the CUSUM above
    private long lastAging;     // the access count at the last early aging
    private int pending;
    private final double blockAlpha;
    private final SplittableRandom rng;
    private int followed;

    private final RealEntryTable<Cache.Entry<K, V>> real = new RealEntryTable<>(directory);
    private int idCapacity;

    /** Keeps the outside marks of the real entries in step with what the followed ghost admits and evicts. */
    private final Ghost.Membership membership = new Ghost.Membership() {
        @Override
        public void inserted(long fingerprint, int id) {
            final int known = id != KeyDirectory.ABSENT ? id : directory.get((int) fingerprint);
            if (known != KeyDirectory.ABSENT) {
                real.markInside(known);
            }
        }

        @Override
        public void evicted(long fingerprint, int id) {
            final int known = id != KeyDirectory.ABSENT ? id : directory.get((int) fingerprint);
            if (known != KeyDirectory.ABSENT) {
                real.markOutside(known);
            }
        }
    };

    // the id of the entry handled last, so that the eviction and the removal that follow an insertion do not hash the key again
    private Cache.Entry<K, V> lastEntry;
    private int lastId;

    private long accesses;
    private long switches;
    private final long[] followSteps;
    private final long[] expertHits;

    AdaptiveEvictionController(AdaptiveEviction<K> config, long maximumWeight) {
        this.lfu = new GhostLfu(maximumWeight, config.sketchWidth(), config.sketchSample(), directory);
        this.experts = new Ghost[] { new GhostLru(maximumWeight, directory), lfu };
        this.names = new String[] { "lru", "lfu" };
        this.weights = new double[] { 0.5, 0.5 };
        this.previousWeights = new double[experts.length];
        this.pendingLoss = new int[experts.length];
        this.followSteps = new long[experts.length];
        this.expertHits = new long[experts.length];
        this.missPowers = new double[UPDATE_BLOCK + 1];
        for (int k = 0; k <= UPDATE_BLOCK; k++) {
            missPowers[k] = Math.exp(-config.eta() * k);
        }
        // the fixed share of UPDATE_BLOCK consecutive per-request updates, applied once
        this.blockAlpha = 1 - Math.pow(1 - config.alpha(), UPDATE_BLOCK);
        this.rng = new SplittableRandom(config.seed());
        this.followed = 0;
    }

    /**
     * Replays an access. Called after the real cache linked {@code entry} at the head of its LRU list.
     *
     * @param realInsert true if the entry was just inserted (the access is a miss of the real cache), false for a hit
     */
    void onAccess(Cache.Entry<K, V> entry, long weight, boolean realInsert) {
        final int hash = entry.key.hashCode();
        final long fp = hash & 0xFFFFFFFFL;
        final int id = directory.getOrCreate(hash);
        if (id >= idCapacity) {
            idCapacity = directory.capacity();
            real.ensureCapacity(idCapacity);
            for (Ghost g : experts) {
                g.ensureCapacity(idCapacity);
            }
        }
        lastEntry = entry;
        lastId = id;
        accesses++;
        followSteps[followed]++;
        final int n = experts.length;
        int followedStatus = Ghost.REJECTED;
        int lfuExtraMisses = 0;
        for (int i = 0; i < n; i++) {
            final int status = experts[i].access(fp, id, weight, i == followed ? membership : null);
            if (i == followed) {
                followedStatus = status;
            }
            if (status == Ghost.HIT) {
                expertHits[i]++;
            } else {
                pendingLoss[i]++;
                lfuExtraMisses += experts[i] == lfu ? 1 : -1;
            }
        }
        // An entry is outside exactly when the followed ghost does not hold its key. That is kept up to date by the ghost's
        // callbacks, so only an insertion, or a hit on a key the followed ghost rejected, has to say anything here.
        if (realInsert) {
            real.put(id, entry, followedStatus == Ghost.REJECTED);
        } else if (followedStatus == Ghost.REJECTED) {
            real.markOutside(id, entry);
        }
        if (directory.lastCreated()) {
            directory.releaseIfUnheld(id);
        }
        staleness = Math.max(0, staleness + lfuExtraMisses - AGING_SLACK);
        if (staleness > AGING_THRESHOLD && accesses - lastAging >= lfu.held() / 4) {
            staleness = 0;
            lastAging = accesses;
            lfu.age();
        }
        if (++pending == UPDATE_BLOCK) {
            pending = 0;
            updateWeightsAndMaybeSwitch(n);
        }
    }

    private void updateWeightsAndMaybeSwitch(int n) {
        final double[] old = previousWeights;
        System.arraycopy(weights, 0, old, 0, n);
        double sum = 0;
        for (int i = 0; i < n; i++) {
            weights[i] *= missPowers[pendingLoss[i]];
            pendingLoss[i] = 0;
            sum += weights[i];
        }
        final double scale = (1 - blockAlpha) / sum;
        final double share = blockAlpha / n;
        for (int i = 0; i < n; i++) {
            weights[i] = weights[i] * scale + share;
        }
        final int e = followed;
        if (weights[e] < old[e] && rng.nextDouble() < 1 - weights[e] / old[e]) {
            double total = 0;
            for (int i = 0; i < n; i++) {
                total += Math.max(0.0, weights[i] - old[i]);
            }
            if (total > 0) {
                double r = rng.nextDouble() * total;
                double acc = 0;
                for (int i = 0; i < n; i++) {
                    acc += Math.max(0.0, weights[i] - old[i]);
                    if (r <= acc) {
                        followed = i;
                        break;
                    }
                }
                if (followed != e) {
                    switches++;
                    final Ghost g = experts[followed];
                    real.rebuildOutside(id -> g.contains(directory.fingerprint(id), id));
                }
            }
        }
    }

    void onUnlink(Cache.Entry<K, V> entry) {
        final int id = entry == lastEntry ? lastId : directory.get(entry.key.hashCode());
        if (id != KeyDirectory.ABSENT) {
            real.remove(id, entry);
        }
        if (entry == lastEntry) {
            lastEntry = null;   // its id may now be recycled
        }
    }

    /** Forgets the real entries (the cache was emptied); the shadow caches keep modelling the workload. */
    void onClear() {
        real.clear();
        lastEntry = null;
    }

    /**
     * Chooses the entry to evict while the cache is over weight.
     *
     * @param justInserted the entry that triggered this eviction round (or null)
     * @param lruTail      the least recently used entry
     */
    Cache.Entry<K, V> chooseVictim(Cache.Entry<K, V> justInserted, Cache.Entry<K, V> lruTail) {
        if (justInserted != null) {
            final int id = justInserted == lastEntry ? lastId : directory.get(justInserted.key.hashCode());
            if (id != KeyDirectory.ABSENT && real.isOutside(id, justInserted)) {
                lastEntry = justInserted;
                lastId = id;
                return justInserted;
            }
        }
        final int id = real.firstOutside();
        if (id != RealEntryTable.NONE) {
            final Cache.Entry<K, V> victim = real.entry(id);
            lastEntry = victim;
            lastId = id;
            return victim;
        }
        return lruTail;
    }

    /** Verifies that all the bookkeeping agrees with itself; for tests. Must be called with the cache's LRU lock held. */
    void checkInvariants() {
        directory.checkInvariants();
        real.checkInvariants();
        for (Ghost g : experts) {
            g.checkInvariants();
        }
        final Ghost followedGhost = experts[followed];
        for (int id = 0; id < directory.used(); id++) {
            if (directory.isAllocated(id) == false) {
                continue;
            }
            int expectedHolders = real.tracks(id) ? 1 : 0;
            for (Ghost g : experts) {
                if (g.contains(directory.fingerprint(id), id)) {
                    expectedHolders++;
                }
            }
            if (directory.holders(id) != expectedHolders || expectedHolders == 0) {
                throw new AssertionError("id " + id + " has " + directory.holders(id) + " holders but " + expectedHolders + " structures");
            }
            if (real.tracks(id)) {
                final boolean held = followedGhost.contains(directory.fingerprint(id), id);
                if (real.isOutside(id) == held) {
                    throw new AssertionError("id " + id + ": outside=" + real.isOutside(id) + " but followed ghost holds it=" + held);
                }
            }
        }
    }

    AdaptiveEviction.Stats stats() {
        final int n = experts.length;
        double[] share = new double[n];
        double[] hr = new double[n];
        for (int i = 0; i < n; i++) {
            share[i] = accesses == 0 ? 0 : (double) followSteps[i] / accesses;
            hr[i] = accesses == 0 ? 0 : (double) expertHits[i] / accesses;
        }
        return new AdaptiveEviction.Stats(names.clone(), share, hr, switches, accesses);
    }
}
