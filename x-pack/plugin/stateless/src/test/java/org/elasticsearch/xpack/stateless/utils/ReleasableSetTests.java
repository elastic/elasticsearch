/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.utils;

import org.elasticsearch.test.ESTestCase;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class ReleasableSetTests extends ESTestCase {

    public void testAddRemoveRetain() {
        var set = new ReleasableSet<>(Set.of("a", "b"));
        assertFalse(set.isReleased());
        assertThat(set.addAll(Set.of("c")), equalTo(Set.of("a", "b", "c")));
        assertThat(set.removeAll(Set.of("a", "z")), equalTo(Set.of("b", "c")));
        assertThat(set.retainAll(Set.of("c", "d")), equalTo(Set.of("c")));
        assertThat(set.get(), equalTo(Set.of("c")));
    }

    public void testReleaseIfEmptyOnlyReleasesEmptySet() {
        var set = new ReleasableSet<>(Set.of("a"));
        assertFalse(set.releaseIfEmpty());
        assertFalse(set.isReleased());
        assertThat(set.get(), equalTo(Set.of("a")));

        assertThat(set.removeAll(Set.of("a")), equalTo(Set.of()));
        assertFalse("emptying the set does not release it", set.isReleased());
        assertTrue(set.releaseIfEmpty());
        assertTrue(set.isReleased());
        assertThat(set.get(), nullValue());
    }

    public void testReleasedIsTerminal() {
        var set = new ReleasableSet<String>(Set.of());
        assertTrue(set.releaseIfEmpty());
        assertFalse("only the first release wins", set.releaseIfEmpty());

        assertThat(set.addAll(Set.of("a")), nullValue());
        assertThat(set.removeAll(Set.of("a")), nullValue());
        assertThat(set.retainAll(Set.of("a")), nullValue());
        assertTrue(set.isReleased());
    }

    public void testCreatedAsReleased() {
        var set = ReleasableSet.<String>released();
        assertTrue(set.isReleased());
        assertFalse(set.releaseIfEmpty());
        assertThat(set.addAll(Set.of("a")), nullValue());
    }

    public void testConcurrentRemovalsReleaseExactlyOnce() throws Exception {
        final int holders = randomIntBetween(2, 20);
        final var all = new HashSet<Integer>();
        for (int i = 0; i < holders; i++) {
            all.add(i);
        }
        final var set = new ReleasableSet<>(all);
        final var releases = new AtomicInteger();

        // Each thread removes its own holder, and tries to release, like BlobReference does.
        startInParallel(holders, i -> {
            set.removeAll(Set.of(i));
            if (set.releaseIfEmpty()) {
                releases.incrementAndGet();
            }
        });

        assertThat(releases.get(), equalTo(1));
        assertTrue(set.isReleased());
    }

    public void testConcurrentAddIsNeverLostByRelease() throws Exception {
        final var set = new ReleasableSet<>(Set.<Integer>of());
        final int threads = randomIntBetween(2, 8);
        final var releases = new AtomicInteger();
        final var addsAccepted = new AtomicInteger();

        startInParallel(threads, i -> {
            if (i % 2 == 0) {
                if (set.addAll(Set.of(i)) != null) {
                    addsAccepted.incrementAndGet();
                }
            } else if (set.releaseIfEmpty()) {
                releases.incrementAndGet();
            }
        });

        assertThat(releases.get() <= 1, equalTo(true));
        if (releases.get() == 1) {
            assertTrue(set.isReleased());
        } else {
            assertFalse(set.isReleased());
            assertThat(set.get().size(), equalTo(addsAccepted.get()));
        }
    }
}
