/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

public class InFlightCacheTests extends ESTestCase {

    private static InFlightCache<String, String> newCache(WeightedStore<String, String> store, Consumer<String> onPublish) {
        return new InFlightCache<>(store, String::hashCode, l -> l, onPublish);
    }

    private static InFlightCache<String, String> newCache(WeightedStore<String, String> store) {
        return newCache(store, k -> {});
    }

    private static WeightedStore<String, String> newStore() {
        return WeightedStore.of("test", 1024 * 1024L, v -> 64L, null);
    }

    private static void withExec(int threads, CheckedConsumer<ExecutorService, Exception> body) throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(threads);
        try {
            body.accept(exec);
        } finally {
            exec.shutdownNow();
        }
    }

    private static Future<String> parkSync(
        ExecutorService exec,
        InFlightCache<String, String> cache,
        String key,
        CountDownLatch release,
        CheckedSupplier<String, Exception> body
    ) throws InterruptedException {
        CountDownLatch parked = new CountDownLatch(1);
        Future<String> f = exec.submit(() -> cache.getOrLoadSync(key, k -> {
            parked.countDown();
            assertTrue(release.await(10, TimeUnit.SECONDS));
            return body.get();
        }, () -> false));
        assertTrue(parked.await(10, TimeUnit.SECONDS));
        return f;
    }

    /** W1, W6, S0b-4: invalidate and clear detach parked flights without stale republish; 3rd caller joins flight2. */
    public void testInvalidateAndClearDuringParkedLoadPreventStaleRepublishAndAllowFreshLoad() throws Exception {
        WeightedStore<String, String> store = newStore();
        InFlightCache<String, String> cache = newCache(store);
        AtomicInteger loads = new AtomicInteger();
        AtomicReference<ActionListener<String>> parked1 = new AtomicReference<>();
        AtomicReference<ActionListener<String>> parked2 = new AtomicReference<>();
        PlainActionFuture<String> sub1 = new PlainActionFuture<>(), sub2 = new PlainActionFuture<>(), sub3 = new PlainActionFuture<>();

        cache.getOrLoad("k1", l -> {
            loads.incrementAndGet();
            parked1.set(l);
        }, sub1);
        cache.invalidatePartitionIf("k1".hashCode(), "k1"::equals);
        cache.getOrLoad("k1", l -> {
            loads.incrementAndGet();
            parked2.set(l);
        }, sub2);
        parked1.get().onResponse("stale1");
        assertEquals("stale1", sub1.actionGet());
        assertNull("detached flight must not publish", store.cache().getIfCompleted("k1"));

        cache.getOrLoad("k1", l -> {
            loads.incrementAndGet();
            l.onResponse("unexpected3");
        }, sub3);
        assertEquals("third caller must join flight2", 2, loads.get());
        parked2.get().onResponse("fresh2");
        assertEquals("fresh2", sub2.actionGet());
        assertEquals("fresh2", sub3.actionGet());
        assertEquals("fresh2", store.cache().getIfCompleted("k1"));

        AtomicReference<ActionListener<String>> parkedClear = new AtomicReference<>();
        PlainActionFuture<String> subClear = new PlainActionFuture<>();
        cache.getOrLoad("k2", parkedClear::set, subClear);
        cache.clear();
        parkedClear.get().onResponse("stale-clear");
        assertEquals("stale-clear", subClear.actionGet());
        assertNull(store.cache().getIfCompleted("k2"));
    }

    /** W2, S0b-4: failure, null return, and sync throw clean up flight before signaling so onFailure can retry immediately. */
    public void testFailureNullAndSyncThrowCleanUpFlightAndAllowImmediateRetry() throws Exception {
        InFlightCache<String, String> cache = newCache(newStore());
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<ActionListener<String>> flight1 = new AtomicReference<>();
        PlainActionFuture<String> retryFuture = new PlainActionFuture<>();
        cache.getOrLoad("k-fail", l -> {
            calls.incrementAndGet();
            flight1.set(l);
        }, ActionListener.wrap(r -> fail("first must fail"), e -> cache.getOrLoad("k-fail", l -> {
            calls.incrementAndGet();
            l.onResponse("recovered");
        }, retryFuture)));
        flight1.get().onFailure(new IllegalStateException("boom"));
        assertEquals("recovered", retryFuture.actionGet());
        assertEquals(2, calls.get());

        PlainActionFuture<String> nullAsync = new PlainActionFuture<>(), syncThrow = new PlainActionFuture<>();
        cache.getOrLoad("k-null-a", l -> l.onResponse(null), nullAsync);
        expectThrows(NullPointerException.class, nullAsync::actionGet);
        cache.getOrLoad("k-throw", l -> { throw new IllegalStateException("sync-boom"); }, syncThrow);
        expectThrows(IllegalStateException.class, syncThrow::actionGet);
        expectThrows(NullPointerException.class, () -> cache.getOrLoadSync("k-null-s", k -> null, () -> false));

        for (String key : List.of("k-null-a", "k-throw")) {
            PlainActionFuture<String> ok = new PlainActionFuture<>();
            cache.getOrLoad(key, l -> l.onResponse("ok"), ok);
            assertEquals("ok", ok.actionGet());
        }
        assertEquals("ok", cache.getOrLoadSync("k-null-s", k -> "ok", () -> false));
    }

    /** P2#1 regression: publication Error notifies leader and follower, removes flight, and rethrows Error. */
    public void testAsyncPublicationErrorNotifiesAllSubscribersRemovesFlightAndRethrows() throws Exception {
        AtomicBoolean throwError = new AtomicBoolean(true);
        WeightedStore<String, String> store = newStore();
        InFlightCache<String, String> cache = newCache(store, k -> {
            if (throwError.get()) {
                throw new AssertionError("hook-error");
            }
        });
        AtomicReference<ActionListener<String>> parked = new AtomicReference<>();
        PlainActionFuture<String> leader = new PlainActionFuture<>(), follower = new PlainActionFuture<>();
        cache.getOrLoad("k-err", parked::set, leader);
        cache.getOrLoad("k-err", l -> fail("follower must join"), follower);

        expectThrows(AssertionError.class, () -> parked.get().onResponse("v"));
        for (PlainActionFuture<String> f : List.of(leader, follower)) {
            ExecutionException ee = expectThrows(ExecutionException.class, () -> f.get(5, TimeUnit.SECONDS));
            assertTrue(ee.getCause().getCause() instanceof AssertionError);
        }
        throwError.set(false);
        store.cache().invalidate("k-err");
        PlainActionFuture<String> retry = new PlainActionFuture<>();
        cache.getOrLoad("k-err", l -> l.onResponse("ok"), retry);
        assertEquals("ok", retry.actionGet());
    }

    /** W3: sync follower polls cancelled every 50 ms and throws TaskCancelledException while leader stays parked. */
    public void testSyncFollowerCancelsPromptlyWhileSyncLeaderStaysParked() throws Exception {
        WeightedStore<String, String> store = newStore();
        InFlightCache<String, String> cache = newCache(store);
        CountDownLatch release = new CountDownLatch(1);
        withExec(1, exec -> {
            Future<String> leader = parkSync(exec, cache, "k", release, () -> "leader-val");
            AtomicInteger polls = new AtomicInteger();
            expectThrows(TaskCancelledException.class, () -> cache.getOrLoadSync("k", k -> {
                fail("follower must not load");
                return "x";
            }, () -> polls.incrementAndGet() >= 2));
            release.countDown();
            assertEquals("leader-val", leader.get(10, TimeUnit.SECONDS));
            assertEquals("leader-val", store.cache().getIfCompleted("k"));
        });
    }

    /** W5: cancelled leader triggers follower retry on both async and sync rails. */
    public void testLeaderCancelTriggersLiveFollowerRetry() throws Exception {
        InFlightCache<String, String> cache = newCache(newStore());
        AtomicReference<ActionListener<String>> asyncLeader = new AtomicReference<>();
        PlainActionFuture<String> aLeader = new PlainActionFuture<>(), aFollower = new PlainActionFuture<>();
        cache.getOrLoad("ka", asyncLeader::set, aLeader);
        cache.getOrLoad("ka", l -> l.onResponse("a-retry"), aFollower);
        asyncLeader.get().onFailure(new TaskCancelledException("cancelled"));
        expectThrows(TaskCancelledException.class, aLeader::actionGet);
        assertEquals("a-retry", aFollower.actionGet());

        CountDownLatch joined = new CountDownLatch(1), release = new CountDownLatch(1);
        withExec(2, exec -> {
            Future<String> sLeader = parkSync(exec, cache, "ks", release, () -> { throw new TaskCancelledException("sync-cancelled"); });
            AtomicInteger syncCalls = new AtomicInteger();
            Future<String> sFollower = exec.submit(() -> cache.getOrLoadSync("ks", k -> {
                syncCalls.incrementAndGet();
                return "s-retry";
            }, () -> {
                joined.countDown();
                return false;
            }));
            assertTrue(joined.await(10, TimeUnit.SECONDS));
            release.countDown();
            assertEquals("s-retry", sFollower.get(10, TimeUnit.SECONDS));
            assertEquals(1, syncCalls.get());
            assertTrue(
                expectThrows(ExecutionException.class, () -> sLeader.get(10, TimeUnit.SECONDS)).getCause() instanceof TaskCancelledException
            );
        });
    }

    /** P2 regression: sync follower retries on leader's ordinary I/O failure while leader keeps its original failure. */
    public void testSyncFollowerRetriesOnLeaderIoFailureWhileLeaderKeepsFailure() throws Exception {
        InFlightCache<String, String> cache = newCache(newStore());
        CountDownLatch joined = new CountDownLatch(1), release = new CountDownLatch(1);
        withExec(2, exec -> {
            Future<String> leader = parkSync(exec, cache, "k-io", release, () -> { throw new IOException("transient-io"); });
            AtomicInteger followerCalls = new AtomicInteger();
            Future<String> follower = exec.submit(() -> cache.getOrLoadSync("k-io", k -> {
                followerCalls.incrementAndGet();
                return "follower-ok";
            }, () -> {
                joined.countDown();
                return false;
            }));
            assertTrue(joined.await(10, TimeUnit.SECONDS));
            release.countDown();
            assertEquals("follower-ok", follower.get(10, TimeUnit.SECONDS));
            assertEquals(1, followerCalls.get());
            ExecutionException leaderEx = expectThrows(ExecutionException.class, () -> leader.get(10, TimeUnit.SECONDS));
            assertTrue(leaderEx.getCause() instanceof IOException);
        });
    }

    /** R2 P2 regression: sync follower retries at most once on ordinary failure; joining a second failing flight propagates its failure. */
    public void testSyncFollowerReceivesFailureAfterJoiningSecondFailingFlight() throws Exception {
        InFlightCache<String, String> cache = newCache(newStore());
        CountDownLatch joined1 = new CountDownLatch(1), release1 = new CountDownLatch(1);
        CountDownLatch flight2Parked = new CountDownLatch(1), release2 = new CountDownLatch(1);
        AtomicBoolean flight1Released = new AtomicBoolean();
        AtomicInteger afterFlight2ParkedCalls = new AtomicInteger();
        AtomicReference<Thread> followerThread = new AtomicReference<>();
        withExec(3, exec -> {
            Future<String> leader1 = parkSync(exec, cache, "k-fail2", release1, () -> { throw new IOException("fail-1"); });
            AtomicInteger followerCalls = new AtomicInteger();
            Future<String> follower = exec.submit(() -> {
                followerThread.set(Thread.currentThread());
                return cache.getOrLoadSync("k-fail2", k -> {
                    followerCalls.incrementAndGet();
                    return "unexpected-follower-load";
                }, () -> {
                    joined1.countDown();
                    if (flight1Released.get()) {
                        try {
                            assertTrue(flight2Parked.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return false;
                        }
                        afterFlight2ParkedCalls.incrementAndGet();
                    }
                    return false;
                });
            });
            assertTrue(joined1.await(10, TimeUnit.SECONDS));
            flight1Released.set(true);
            release1.countDown();
            assertEquals("fail-1", expectThrows(ExecutionException.class, () -> leader1.get(10, TimeUnit.SECONDS)).getCause().getMessage());

            Future<String> leader2 = parkSync(exec, cache, "k-fail2", release2, () -> { throw new IOException("fail-2"); });
            flight2Parked.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (afterFlight2ParkedCalls.get() < 2
                || followerThread.get() == null
                || followerThread.get().getState() != Thread.State.TIMED_WAITING) {
                assertTrue("follower did not join second failing flight", System.nanoTime() < deadline);
                Thread.onSpinWait();
            }
            release2.countDown();
            assertEquals("fail-2", expectThrows(ExecutionException.class, () -> leader2.get(10, TimeUnit.SECONDS)).getCause().getMessage());
            ExecutionException followerEx = expectThrows(ExecutionException.class, () -> follower.get(10, TimeUnit.SECONDS));
            assertTrue(followerEx.getCause() instanceof IOException);
            assertEquals("fail-2", followerEx.getCause().getMessage());
            assertEquals(0, followerCalls.get());
        });
    }

    /** W7 + addendum runIfIdle + onPublish hook. */
    public void testRunIfIdleAndOfferIfIdleFenceAndOnPublishHook() throws Exception {
        WeightedStore<String, String> store = newStore();
        AtomicInteger hookCalls = new AtomicInteger();
        InFlightCache<String, String> cache = newCache(store, k -> hookCalls.incrementAndGet());
        assertTrue(cache.runIfIdle("k", cache.captureGeneration("k"), () -> true));

        PlainActionFuture<String> asyncWaiter = new PlainActionFuture<>();
        AtomicReference<ActionListener<String>> asyncLeader = new AtomicReference<>();
        cache.getOrLoad("k-a", asyncLeader::set, asyncWaiter);
        assertFalse(cache.runIfIdle("k-a", cache.captureGeneration("k-a"), () -> {
            fail("active async flight");
            return true;
        }));
        asyncLeader.get().onResponse("v-a");
        assertEquals("v-a", asyncWaiter.actionGet());

        CountDownLatch release = new CountDownLatch(1);
        withExec(1, exec -> {
            Future<String> sf = parkSync(exec, cache, "k-s", release, () -> "v-s");
            assertFalse(cache.runIfIdle("k-s", cache.captureGeneration("k-s"), () -> {
                fail("active sync flight");
                return true;
            }));
            release.countDown();
            assertEquals("v-s", sf.get(10, TimeUnit.SECONDS));
        });

        long oldGen = cache.captureGeneration("k-g");
        cache.invalidatePartitionIf("k-g".hashCode(), "k-g"::equals);
        assertFalse(cache.offerIfIdle("k-g", "v", oldGen));

        long idleGen = cache.captureGeneration("k-hook");
        int hooksBefore = hookCalls.get();
        assertTrue(cache.offerIfIdle("k-hook", "v1", idleGen));
        assertEquals(hooksBefore + 1, hookCalls.get());
        assertFalse("existing resident must not be replaced", cache.offerIfIdle("k-hook", "v2", idleGen));
        assertEquals("v1", store.cache().getIfCompleted("k-hook"));
    }

    /** R4, S0b-4: sync callers never wait on an async flight, avoiding pool starvation deadlock. */
    public void testSyncCallsDoNotDeadlockWhenAsyncLeaderOccupiesSharedPool() throws Exception {
        withExec(2, pool -> {
            InFlightCache<String, String> cache = newCache(newStore());
            AtomicReference<ActionListener<String>> asyncListener = new AtomicReference<>();
            PlainActionFuture<String> asyncFuture = new PlainActionFuture<>();
            cache.getOrLoad("shared", asyncListener::set, asyncFuture);
            List<Future<String>> syncFutures = List.of(
                pool.submit(() -> cache.getOrLoadSync("shared", k -> "sync-val", () -> false)),
                pool.submit(() -> cache.getOrLoadSync("shared", k -> "sync-val", () -> false))
            );
            for (Future<String> f : syncFutures) {
                assertEquals("sync-val", f.get(10, TimeUnit.SECONDS));
            }
            pool.execute(() -> asyncListener.get().onResponse("async-val"));
            assertEquals("async-val", asyncFuture.actionGet(10, TimeUnit.SECONDS));
        });
    }

    /** P2#3 regression: raced cache hit after fast-path miss must complete listener outside partition lock. */
    public void testRacedCacheHitCompletesListenerOutsidePartitionLock() throws Exception {
        WeightedStore<String, String> store = newStore();
        InFlightCache<String, String> cache = newCache(store);
        CountDownLatch holdingLock = new CountDownLatch(1), readyToPublish = new CountDownLatch(1);
        AtomicReference<Thread> racerThread = new AtomicReference<>();
        withExec(3, exec -> {
            long gen = cache.captureGeneration("race-key");
            Future<?> holder = exec.submit(() -> assertTrue(cache.runIfIdle("race-key", gen, () -> {
                holdingLock.countDown();
                try {
                    assertTrue(readyToPublish.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                store.put("race-key", "raced-val");
                return true;
            })));
            assertTrue(holdingLock.await(10, TimeUnit.SECONDS));

            PlainActionFuture<String> listenerDone = new PlainActionFuture<>();
            Future<?> racer = exec.submit(() -> {
                racerThread.set(Thread.currentThread());
                cache.getOrLoad("race-key", l -> fail("must hit raced store entry"), ActionListener.wrap(v -> {
                    exec.submit(() -> cache.captureGeneration("race-key")).get(5, TimeUnit.SECONDS);
                    listenerDone.onResponse(v);
                }, listenerDone::onFailure));
            });

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (racerThread.get() == null || racerThread.get().getState() != Thread.State.BLOCKED) {
                assertTrue("racer did not block on partition monitor after fast-path miss", System.nanoTime() < deadline);
                Thread.onSpinWait();
            }
            readyToPublish.countDown();
            holder.get(10, TimeUnit.SECONDS);
            racer.get(10, TimeUnit.SECONDS);
            assertEquals("raced-val", listenerDone.actionGet(10, TimeUnit.SECONDS));
        });
    }

    /** Must-fix (b) regression: sync follower retries without inheriting leader's InterruptedException interrupt flag. */
    public void testSyncFollowerDoesNotInheritLeaderInterruptStatus() throws Exception {
        InFlightCache<String, String> cache = newCache(newStore());
        CountDownLatch joined = new CountDownLatch(1), release = new CountDownLatch(1);
        withExec(2, exec -> {
            Future<String> leader = parkSync(exec, cache, "k-int", release, () -> { throw new InterruptedException("interrupted"); });
            AtomicBoolean interrupted = new AtomicBoolean(true);
            Future<String> follower = exec.submit(() -> {
                try {
                    String result = cache.getOrLoadSync("k-int", k -> "recovered", () -> {
                        joined.countDown();
                        return false;
                    });
                    interrupted.set(Thread.currentThread().isInterrupted());
                    return result;
                } finally {
                    Thread.interrupted();
                }
            });
            assertTrue(joined.await(10, TimeUnit.SECONDS));
            release.countDown();
            assertEquals("recovered", follower.get(10, TimeUnit.SECONDS));
            assertFalse("follower thread must not be interrupted by leader failure", interrupted.get());
            expectThrows(ExecutionException.class, () -> leader.get(10, TimeUnit.SECONDS));
        });
    }

    /** Direct InFlightCache disabled-gate test: cleared + disabled supplier skips flight registration and publication. */
    public void testDisabledSupplierSkipsFlightRegistrationAndPublication() throws Exception {
        WeightedStore<String, String> store = newStore();
        AtomicBoolean enabled = new AtomicBoolean(true);
        InFlightCache<String, String> cache = new InFlightCache<>(store, String::hashCode, l -> l, k -> {}, enabled::get);
        enabled.set(false);
        cache.clear();

        PlainActionFuture<String> asyncFuture = new PlainActionFuture<>();
        cache.getOrLoad("k-disabled-a", l -> l.onResponse("direct-a"), asyncFuture);
        assertEquals("direct-a", asyncFuture.actionGet());
        assertNull(store.cache().getIfCompleted("k-disabled-a"));

        assertEquals("direct-s", cache.getOrLoadSync("k-disabled-s", k -> "direct-s", () -> false));
        assertNull(store.cache().getIfCompleted("k-disabled-s"));

        enabled.set(true);
        AtomicInteger freshLoads = new AtomicInteger();
        assertEquals("cached-s", cache.getOrLoadSync("k-disabled-s", k -> {
            freshLoads.incrementAndGet();
            return "cached-s";
        }, () -> false));
        assertEquals(1, freshLoads.get());
        assertEquals("cached-s", store.cache().getIfCompleted("k-disabled-s"));
    }

    /** P3/P2 regression: disabled bypass and cancelled-leader follower retry convert sync loader throws into listener failure. */
    public void testDisabledBypassCompletesListenerOnSyncLoaderThrow() throws Exception {
        WeightedStore<String, String> store = newStore();
        AtomicBoolean enabled = new AtomicBoolean(false);
        InFlightCache<String, String> cache = new InFlightCache<>(store, String::hashCode, l -> l, k -> {}, enabled::get);

        PlainActionFuture<String> direct = new PlainActionFuture<>();
        cache.getOrLoad("k-direct-throw", l -> { throw new IllegalStateException("direct-sync-boom"); }, direct);
        assertTrue(direct.isDone());
        IllegalStateException directEx = expectThrows(IllegalStateException.class, direct::actionGet);
        assertEquals("direct-sync-boom", directEx.getMessage());

        enabled.set(true);
        AtomicReference<ActionListener<String>> parkedLeader = new AtomicReference<>();
        PlainActionFuture<String> leader = new PlainActionFuture<>();
        PlainActionFuture<String> follower = new PlainActionFuture<>();
        cache.getOrLoad("k-retry-throw", parkedLeader::set, leader);
        cache.getOrLoad("k-retry-throw", l -> { throw new IllegalStateException("retry-sync-boom"); }, follower);

        enabled.set(false);
        cache.clear();
        parkedLeader.get().onFailure(new TaskCancelledException("cancelled"));
        expectThrows(TaskCancelledException.class, leader::actionGet);
        assertTrue("follower must complete on sync throw after disabled retry", follower.isDone());
        IllegalStateException retryEx = expectThrows(IllegalStateException.class, follower::actionGet);
        assertEquals("retry-sync-boom", retryEx.getMessage());
        assertNull(store.cache().getIfCompleted("k-retry-throw"));
    }

    /** P3 regression: disabled bypass propagates listener throws, post-completion throws, and duplicate completions. */
    public void testDisabledBypassPropagatesListenerAndPostCompletionThrows() throws Exception {
        WeightedStore<String, String> store = newStore();
        InFlightCache<String, String> cache = new InFlightCache<>(store, String::hashCode, l -> l, k -> {}, () -> false);

        AtomicBoolean failureCalled = new AtomicBoolean();
        ActionListener<String> throwingListener = new ActionListener<>() {
            @Override
            public void onResponse(String result) {
                throw new IllegalStateException("listener-boom");
            }

            @Override
            public void onFailure(Exception e) {
                failureCalled.set(true);
            }
        };
        AssertionError listenerErr = expectThrows(
            AssertionError.class,
            () -> cache.getOrLoad("k-listener-throw", l -> l.onResponse("ok"), throwingListener)
        );
        assertFalse("listener throw must not fall back to onFailure", failureCalled.get());
        assertEquals("listener-boom", listenerErr.getCause().getCause().getMessage());

        PlainActionFuture<String> postCompleteFuture = new PlainActionFuture<>();
        IllegalStateException postEx = expectThrows(IllegalStateException.class, () -> cache.getOrLoad("k-post-throw", l -> {
            l.onResponse("ok");
            throw new IllegalStateException("post-complete-boom");
        }, postCompleteFuture));
        assertEquals("post-complete-boom", postEx.getMessage());
        assertEquals("ok", postCompleteFuture.actionGet());

        AtomicInteger responseCount = new AtomicInteger();
        AtomicInteger failureCount = new AtomicInteger();
        ActionListener<String> countingListener = ActionListener.wrap(
            r -> responseCount.incrementAndGet(),
            e -> failureCount.incrementAndGet()
        );
        expectThrows(AssertionError.class, () -> cache.getOrLoad("k-dup-complete", l -> {
            l.onResponse("first");
            l.onResponse("second");
        }, countingListener));
        assertEquals(1, responseCount.get());
        assertEquals(0, failureCount.get());
    }

    /** S0b-4 + P3#4 stress: concurrent operations leave zero stranded waiters, leaked flights, or stale residents. */
    public void testConcurrentStressNoStrandedWaitersLeakedFlightsOrStaleGenerations() throws Exception {
        WeightedStore<String, Long> store = WeightedStore.of("stress", 1024 * 1024L, v -> 64L, null);
        InFlightCache<String, Long> cache = new InFlightCache<>(store, String::hashCode, l -> l, k -> {});
        List<String> keys = List.of("k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7");
        AtomicLongArray minAllowedGen = new AtomicLongArray(InFlightCache.NUM_PARTITIONS);
        withExec(6, exec -> {
            List<Future<?>> workers = new ArrayList<>();
            for (int t = 0; t < 6; t++) {
                long seed = randomLong();
                workers.add(exec.submit(() -> {
                    Random r = new Random(seed);
                    for (int i = 0; i < 200; i++) {
                        String key = keys.get(r.nextInt(keys.size()));
                        switch (r.nextInt(4)) {
                            case 0 -> {
                                PlainActionFuture<Long> f = new PlainActionFuture<>();
                                cache.getOrLoad(key, l -> {
                                    long g = cache.captureGeneration(key);
                                    if (r.nextInt(5) == 0) {
                                        l.onFailure(r.nextBoolean() ? new TaskCancelledException("c") : new IllegalStateException("e"));
                                    } else {
                                        l.onResponse(g);
                                    }
                                }, f);
                                try {
                                    f.get(10, TimeUnit.SECONDS);
                                } catch (ExecutionException ee) {
                                    assertTrue(
                                        ee.getCause() instanceof TaskCancelledException || ee.getCause() instanceof IllegalStateException
                                    );
                                }
                            }
                            case 1 -> {
                                try {
                                    cache.getOrLoadSync(key, k -> {
                                        if (r.nextInt(5) == 0) {
                                            throw new IllegalStateException("se");
                                        }
                                        return cache.captureGeneration(k);
                                    }, () -> r.nextInt(10) == 0);
                                } catch (TaskCancelledException | IllegalStateException ignored) {}
                            }
                            case 2 -> {
                                long g = cache.captureGeneration(key);
                                cache.offerIfIdle(key, g, g);
                            }
                            case 3 -> {
                                int p = key.hashCode() & (InFlightCache.NUM_PARTITIONS - 1);
                                cache.invalidatePartitionIf(p, key::equals);
                                minAllowedGen.accumulateAndGet(p, cache.captureGeneration(key), Math::max);
                            }
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> w : workers) {
                w.get(30, TimeUnit.SECONDS);
            }
            for (String key : keys) {
                Long resident = store.cache().getIfCompleted(key);
                if (resident != null) {
                    int p = key.hashCode() & (InFlightCache.NUM_PARTITIONS - 1);
                    assertTrue("stale resident generation " + resident + " < " + minAllowedGen.get(p), resident >= minAllowedGen.get(p));
                }
                store.cache().invalidate(key);
                AtomicBoolean asyncLoaded = new AtomicBoolean(), syncLoaded = new AtomicBoolean();
                PlainActionFuture<Long> asyncProbe = new PlainActionFuture<>();
                cache.getOrLoad(key, l -> {
                    asyncLoaded.set(true);
                    l.onResponse(1L);
                }, asyncProbe);
                assertEquals(Long.valueOf(1L), asyncProbe.get(10, TimeUnit.SECONDS));
                assertTrue("stale async flight leaked for " + key, asyncLoaded.get());
                store.cache().invalidate(key);
                Future<Long> syncProbe = exec.submit(() -> cache.getOrLoadSync(key, k -> {
                    syncLoaded.set(true);
                    return 2L;
                }, () -> false));
                assertEquals(Long.valueOf(2L), syncProbe.get(10, TimeUnit.SECONDS));
                assertTrue("stale sync flight leaked for " + key, syncLoaded.get());
            }
        });
    }

    public void testNonServableEntryIsBypassedAndReplacedOnPublish() throws Exception {
        WeightedStore<String, String> store = newStore();
        InFlightCache<String, String> cache = new InFlightCache<>(
            store,
            String::hashCode,
            l -> l,
            k -> {},
            () -> true,
            v -> v.startsWith("servable:")
        );
        store.put("k", "prefix:1");
        assertEquals("servable:loaded", cache.getOrLoadSync("k", k -> "servable:loaded", () -> false));
        assertEquals("servable:loaded", store.cache().getIfCompleted("k"));
        Map<String, Object> stats = new HashMap<>();
        store.reportInto(stats);
        assertEquals(0L, stats.get("test.hits"));
        assertEquals(1L, stats.get("test.misses"));

        store.put("k-offer", "prefix:2");
        assertTrue(cache.offerIfIdle("k-offer", "servable:offered", cache.captureGeneration("k-offer")));
        assertEquals("servable:offered", store.cache().getIfCompleted("k-offer"));
        assertFalse(cache.offerIfIdle("k-offer", "servable:ignored", cache.captureGeneration("k-offer")));
        assertEquals("servable:offered", store.cache().getIfCompleted("k-offer"));
    }
}
