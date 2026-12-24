/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.analysis.common;

import org.apache.lucene.analysis.synonym.SynonymMap;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.sameInstance;

public class SynonymMapCacheTests extends ESTestCase {

    private static SynonymMap newMap() throws IOException {
        return new SynonymMap.Builder().build();
    }

    public void testSameKeyReturnsSameMap() throws Exception {
        SynonymMapCache cache = new SynonymMapCache(true);
        SynonymMap first = cache.getOrBuild("k", SynonymMapCacheTests::newMap);
        assertSame(first, cache.getOrBuild("k", () -> { throw new AssertionError("a live map must not be rebuilt"); }));
        assertNotSame(first, cache.getOrBuild("other", SynonymMapCacheTests::newMap));
    }

    public void testDisabledCacheAlwaysBuilds() throws Exception {
        SynonymMapCache cache = new SynonymMapCache(false);
        assertNotSame(cache.getOrBuild("k", SynonymMapCacheTests::newMap), cache.getOrBuild("k", SynonymMapCacheTests::newMap));
        assertEquals(0, cache.size());
        cache.setEnabled(true);
        assertSame(cache.getOrBuild("k", SynonymMapCacheTests::newMap), cache.getOrBuild("k", SynonymMapCacheTests::newMap));
    }

    /** Callers that arrive while a build is running wait for it rather than build the same map again. */
    public void testConcurrentBuildsOfOneKeyBuildOnce() throws Exception {
        SynonymMapCache cache = new SynonymMapCache(true);
        int threads = between(2, 8);
        AtomicInteger builds = new AtomicInteger();
        CountDownLatch buildStarted = new CountDownLatch(1);
        CountDownLatch releaseBuild = new CountDownLatch(1);
        SynonymMap[] results = new SynonymMap[threads];
        List<Thread> waiters = new ArrayList<>();

        Thread builder = new Thread(() -> results[0] = getOrBuild(cache, () -> {
            builds.incrementAndGet();
            buildStarted.countDown();
            safeAwait(releaseBuild);
            return newMap();
        }));
        builder.start();
        try {
            safeAwait(buildStarted);
            for (int i = 1; i < threads; i++) {
                int slot = i;
                Thread waiter = new Thread(() -> results[slot] = getOrBuild(cache, () -> {
                    builds.incrementAndGet();
                    return newMap();
                }));
                waiters.add(waiter);
                waiter.start();
            }
            // Waiters must join the in-flight build, not arrive after it publishes the map.
            for (Thread waiter : waiters) {
                assertBusy(() -> assertEquals(Thread.State.WAITING, waiter.getState()));
            }
        } finally {
            releaseBuild.countDown();
        }
        builder.join(TimeUnit.SECONDS.toMillis(10));
        for (Thread waiter : waiters) {
            waiter.join(TimeUnit.SECONDS.toMillis(10));
        }

        assertEquals(1, builds.get());
        assertNotNull(results[0]);
        for (SynonymMap result : results) {
            assertThat(result, sameInstance(results[0]));
        }
    }

    /** A failed build is not cached: callers waiting on it get its failure, and the next caller builds afresh. */
    public void testFailedBuildIsNotCached() throws Exception {
        SynonymMapCache cache = new SynonymMapCache(true);
        CountDownLatch buildStarted = new CountDownLatch(1);
        CountDownLatch releaseBuild = new CountDownLatch(1);
        IllegalStateException failure = new IllegalStateException("boom");
        Exception[] seen = new Exception[2];

        Thread builder = new Thread(() -> seen[0] = expectThrows(Exception.class, () -> cache.getOrBuild("k", () -> {
            buildStarted.countDown();
            safeAwait(releaseBuild);
            throw failure;
        })));
        builder.start();
        safeAwait(buildStarted);
        Thread waiter = new Thread(
            () -> seen[1] = expectThrows(Exception.class, () -> cache.getOrBuild("k", SynonymMapCacheTests::newMap))
        );
        waiter.start();
        assertBusy(() -> assertEquals(Thread.State.WAITING, waiter.getState()));
        releaseBuild.countDown();
        builder.join(TimeUnit.SECONDS.toMillis(10));
        waiter.join(TimeUnit.SECONDS.toMillis(10));

        assertSame(failure, seen[0]);
        assertSame(failure, seen[1]);
        assertEquals(0, cache.size());
        SynonymMap rebuilt = cache.getOrBuild("k", SynonymMapCacheTests::newMap);
        assertSame(rebuilt, cache.getOrBuild("k", SynonymMapCacheTests::newMap));
    }

    private static SynonymMap getOrBuild(SynonymMapCache cache, SynonymMapCache.Builder builder) {
        try {
            return cache.getOrBuild("k", builder);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
