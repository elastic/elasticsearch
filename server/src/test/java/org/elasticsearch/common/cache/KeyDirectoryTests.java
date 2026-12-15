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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class KeyDirectoryTests extends ESTestCase {

    /** Holders are counted in a byte; in a cache they are at most the two shadow caches and the table of real entries. */
    private static final int MAX_HOLDERS = 3;

    /**
     * Holds and drops the ids of random hash codes and checks the directory against a map from hash code to holders: a held key keeps
     * its id, a key that nobody holds loses it, and freed ids are reused before new ones are allocated.
     */
    public void testMatchesReferenceUnderChurn() {
        final KeyDirectory directory = new KeyDirectory();
        final int[] hashes = new int[randomFrom(10, 300, 5_000)];
        for (int i = 0; i < hashes.length; i++) {
            hashes[i] = randomInt();
        }
        final Map<Integer, Integer> ids = new HashMap<>();
        final Map<Integer, Integer> holders = new HashMap<>();
        final List<Integer> allocated = new ArrayList<>();
        int mostAllocated = 0;
        for (int i = 0; i < 50_000; i++) {
            final int op = randomInt(9);
            final int hash;
            if (op < 6 || allocated.isEmpty()) {
                hash = hashes[randomInt(hashes.length - 1)];
                final int id = directory.getOrCreate(hash);
                final Integer known = ids.get(hash);
                if (known == null) {
                    assertThat(directory.holders(id), equalTo(0));
                    ids.put(hash, id);
                    holders.put(hash, 0);
                    allocated.add(hash);
                    mostAllocated = Math.max(mostAllocated, allocated.size());
                } else {
                    assertThat(id, equalTo(known.intValue()));
                    assertThat("an id that existed before the lookup is held", directory.holders(id), greaterThan(0));
                }
                if (op < 5 && holders.get(hash) < MAX_HOLDERS) {
                    directory.hold(id);
                    holders.merge(hash, 1, Integer::sum);
                } else {
                    // looked up but not held, as when no shadow cache admits a key: frees the id only if nobody else holds it
                    directory.releaseIfUnheld(id);
                    if (holders.get(hash) == 0) {
                        forget(hash, ids, holders, allocated);
                    }
                }
            } else {
                hash = allocated.get(randomInt(allocated.size() - 1));
                directory.drop(ids.get(hash));
                if (holders.merge(hash, -1, Integer::sum) == 0) {
                    forget(hash, ids, holders, allocated);
                }
            }
            final Integer id = ids.get(hash);
            if (id == null) {
                assertThat(directory.get(hash), equalTo(KeyDirectory.ABSENT));
            } else {
                assertThat(directory.get(hash), equalTo(id.intValue()));
                assertThat(directory.fingerprint(id), equalTo(hash & 0xFFFFFFFFL));
                assertThat(directory.holders(id), equalTo(holders.get(hash)));
            }
            if (i % 1_000 == 0) {
                directory.checkInvariants();
                assertThat(directory.size(), equalTo(ids.size()));
            }
        }
        directory.checkInvariants();
        assertThat(directory.size(), equalTo(ids.size()));
        assertThat("freed ids are reused", directory.used(), lessThanOrEqualTo(mostAllocated));
    }

    private static void forget(int hash, Map<Integer, Integer> ids, Map<Integer, Integer> holders, List<Integer> allocated) {
        ids.remove(hash);
        holders.remove(hash);
        allocated.remove(Integer.valueOf(hash));
    }
}
