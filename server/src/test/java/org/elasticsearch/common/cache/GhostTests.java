/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.cache;

import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Tests the shadow caches on their own. Accesses are replayed the way a cache replays them: one {@link KeyDirectory} id per hash code,
 * released again when no shadow cache holds it.
 */
public class GhostTests extends ESTestCase {

    /** The LRU ghost must make exactly the decisions of a reference LRU of the same maximum weight, evictions included. */
    public void testLruMatchesReferenceLru() {
        final long maxWeight = randomFrom(1L, 10L, 100L, 1_000L);
        final int keySpace = randomFrom(5, 50, 2_000);
        final KeyDirectory directory = new KeyDirectory();
        final GhostLru ghost = new GhostLru(maxWeight, directory);
        final LinkedHashMap<Integer, Long> reference = new LinkedHashMap<>(16, 0.75f, true);   // access order, eldest first
        long referenceTotal = 0;
        final List<Long> evicted = new ArrayList<>();
        final Ghost.Membership listener = new Ghost.Membership() {
            @Override
            public void inserted(long fingerprint, int id) {}

            @Override
            public void evicted(long fingerprint, int id) {
                evicted.add(fingerprint);
            }
        };
        for (int i = 0; i < 20_000; i++) {
            final int hash = randomInt(keySpace) * 0x9E3779B9;   // spreads keys over the whole int range, negative ones included
            final long weight = randomLongBetween(1, maxWeight + 1);   // sometimes heavier than the whole cache
            final List<Long> expectedEvicted = new ArrayList<>();
            final int expected;
            if (reference.get(hash) != null) {
                expected = Ghost.HIT;
            } else if (weight > maxWeight) {
                expected = Ghost.REJECTED;
            } else {
                expected = Ghost.ADMITTED;
                reference.put(hash, weight);
                referenceTotal += weight;
                final Iterator<Map.Entry<Integer, Long>> eldest = reference.entrySet().iterator();
                while (referenceTotal > maxWeight) {
                    final Map.Entry<Integer, Long> victim = eldest.next();
                    referenceTotal -= victim.getValue();
                    expectedEvicted.add(victim.getKey() & 0xFFFFFFFFL);
                    eldest.remove();
                }
            }
            evicted.clear();
            assertThat(access(directory, hash, weight, listener, ghost)[0], equalTo(expected));
            assertThat(evicted, equalTo(expectedEvicted));
        }
        checkConsistency(directory, ghost);
        assertThat(directory.size(), equalTo(reference.size()));
        for (int hash : reference.keySet()) {
            assertTrue(holds(directory, ghost, hash));
        }
    }

    /**
     * Popular keys between a stream of keys that are never seen again: LRU keeps losing popular keys to the one-off keys, while the
     * LFU ghost keeps all of them.
     */
    public void testLfuKeepsPopularKeysThatLruLoses() {
        final int popular = 50;
        final long maxWeight = 60;
        final KeyDirectory directory = new KeyDirectory();
        final GhostLru lru = new GhostLru(maxWeight, directory);
        final GhostLfu lfu = new GhostLfu(maxWeight, 1 << 12, 10 << 12, directory);
        int lruHits = 0;
        int lfuHits = 0;
        int oneOff = popular;
        for (int i = 0; i < 20_000; i++) {
            final int key = randomBoolean() ? randomInt(popular - 1) : oneOff++;
            final int[] statuses = access(directory, key, 1, null, lru, lfu);
            lruHits += statuses[0] == Ghost.HIT ? 1 : 0;
            lfuHits += statuses[1] == Ghost.HIT ? 1 : 0;
        }
        for (int key = 0; key < popular; key++) {
            assertTrue("popular key " + key, holds(directory, lfu, key));
        }
        assertThat(lfuHits, greaterThan(lruHits + lruHits / 2));
        checkConsistency(directory, lru, lfu);
    }

    /**
     * As in TinyLFU, the LFU ghost does not admit a new key seen less often than the key it would evict, and admits it once it has been
     * seen as often.
     */
    public void testLfuAdmitsNewKeyOnlyOnceSeenAsOftenAsTheVictim() {
        final KeyDirectory directory = new KeyDirectory();
        final GhostLfu lfu = new GhostLfu(2, 1 << 12, 10 << 12, directory);
        for (int i = 0; i < 5; i++) {
            access(directory, 1, 1, null, lfu);
            access(directory, 2, 1, null, lfu);
        }
        for (int i = 1; i < 5; i++) {
            assertThat("access " + i + " of the new key", access(directory, 3, 1, null, lfu)[0], equalTo(Ghost.REJECTED));
            assertTrue(holds(directory, lfu, 1));
            assertTrue(holds(directory, lfu, 2));
        }
        assertThat(access(directory, 3, 1, null, lfu)[0], equalTo(Ghost.ADMITTED));
        assertTrue(holds(directory, lfu, 3));
        assertFalse("the least recently used of the least frequent keys is evicted", holds(directory, lfu, 1));
        checkConsistency(directory, lfu);
    }

    /**
     * Weighted traffic on an LRU and an LFU ghost that share a key directory, with a sketch that halves every few dozen accesses: both
     * must stay within their maximum weight, reject keys that can never fit, and agree with the directory on who holds which key.
     */
    public void testGhostsStayConsistentWithSharedDirectory() {
        final long maxWeight = randomFrom(1L, 20L, 300L);
        final int keySpace = randomFrom(10, 200, 5_000);
        final KeyDirectory directory = new KeyDirectory();
        final Ghost[] ghosts = { new GhostLru(maxWeight, directory), new GhostLfu(maxWeight, 16, randomLongBetween(20, 200), directory) };
        for (int i = 0; i < 30_000; i++) {
            final int hash = randomInt(keySpace) * 0x9E3779B9;
            final long weight = randomLongBetween(1, maxWeight + 1);
            final boolean[] heldBefore = new boolean[ghosts.length];
            for (int g = 0; g < ghosts.length; g++) {
                heldBefore[g] = holds(directory, ghosts[g], hash);
            }
            final int[] statuses = access(directory, hash, weight, null, ghosts);
            for (int g = 0; g < ghosts.length; g++) {
                if (heldBefore[g]) {
                    assertThat(statuses[g], equalTo(Ghost.HIT));
                } else if (weight > maxWeight) {
                    assertThat(statuses[g], equalTo(Ghost.REJECTED));
                } else if (ghosts[g] instanceof GhostLru) {
                    assertThat(statuses[g], equalTo(Ghost.ADMITTED));
                }
                // the LFU ghost may also reject a key that fits: one seen less often than the key it would evict
                assertThat(holds(directory, ghosts[g], hash), equalTo(statuses[g] != Ghost.REJECTED));
            }
            if (i % 100 == 0) {
                checkConsistency(directory, ghosts);
            }
        }
        checkConsistency(directory, ghosts);
    }

    /** Replays one access of the key with this hash code on every ghost and returns their statuses. */
    private static int[] access(KeyDirectory directory, int hash, long weight, Ghost.Membership listener, Ghost... ghosts) {
        final int id = directory.getOrCreate(hash);
        final int[] statuses = new int[ghosts.length];
        for (int g = 0; g < ghosts.length; g++) {
            ghosts[g].ensureCapacity(directory.capacity());
            statuses[g] = ghosts[g].access(hash & 0xFFFFFFFFL, id, weight, listener);
        }
        if (directory.lastCreated()) {
            directory.releaseIfUnheld(id);
        }
        return statuses;
    }

    private static boolean holds(KeyDirectory directory, Ghost ghost, int hash) {
        final int id = directory.get(hash);
        return id != KeyDirectory.ABSENT && ghost.contains(hash & 0xFFFFFFFFL, id);
    }

    /** Every allocated id must be held by at least one ghost, and its hold count must match the ghosts that hold it. */
    private static void checkConsistency(KeyDirectory directory, Ghost... ghosts) {
        directory.checkInvariants();
        for (Ghost ghost : ghosts) {
            ghost.checkInvariants();
        }
        for (int id = 0; id < directory.used(); id++) {
            if (directory.isAllocated(id)) {
                int holders = 0;
                for (Ghost ghost : ghosts) {
                    holders += ghost.contains(directory.fingerprint(id), id) ? 1 : 0;
                }
                assertThat("holders of id " + id, directory.holders(id), equalTo(holders));
                assertThat("id " + id + " is allocated but held by nobody", holders, greaterThan(0));
            }
        }
    }
}
