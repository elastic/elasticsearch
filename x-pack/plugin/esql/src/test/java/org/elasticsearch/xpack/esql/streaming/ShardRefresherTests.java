/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;

public class ShardRefresherTests extends ESTestCase {

    private ThreadPool threadPool;

    @Before
    public void createThreadPool() {
        threadPool = new TestThreadPool(getTestName(), Settings.builder().put("thread_pool.refresh.max", 2).build());
    }

    @After
    public void terminateThreadPool() {
        terminate(threadPool);
    }

    /**
     * Readers that ask while a refresh runs share the next one: it starts after the last of them asked, and covers them all.
     */
    public void testConcurrentRefreshesOfOneShardAreShared() throws Exception {
        ShardId shardId = new ShardId("index", "uuid", 0);
        AtomicInteger refreshes = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ShardRefresher refresher = new ShardRefresher(threadPool, id -> {
            if (refreshes.incrementAndGet() == 1) {
                started.countDown();
                safeAwait(release);
            }
        });

        PlainActionFuture<Void> running = new PlainActionFuture<>();
        refresher.refresh(shardId, running);
        safeAwait(started);

        List<PlainActionFuture<Void>> waiting = new ArrayList<>();
        for (int i = 0; i < between(2, 10); i++) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            refresher.refresh(shardId, future);
            waiting.add(future);
        }
        assertFalse(running.isDone());
        release.countDown();

        running.actionGet();
        waiting.forEach(PlainActionFuture::actionGet);
        // the running one, and one for all that asked meanwhile
        assertThat(refreshes.get(), equalTo(2));
    }

    public void testRefreshesOfOtherShardsAreNotShared() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ShardRefresher refresher = new ShardRefresher(threadPool, id -> {
            if (id.id() == 0) {
                started.countDown();
                safeAwait(release);
            }
        });
        PlainActionFuture<Void> blocked = new PlainActionFuture<>();
        refresher.refresh(new ShardId("index", "uuid", 0), blocked);
        safeAwait(started);

        PlainActionFuture<Void> other = new PlainActionFuture<>();
        refresher.refresh(new ShardId("index", "uuid", 1), other);
        other.actionGet();
        assertFalse(blocked.isDone());

        release.countDown();
        blocked.actionGet();
    }

    public void testReopenedShardDoesNotWaitForRefreshOfClosedShard() throws Exception {
        ShardId shardId = new ShardId("index", "uuid", 0);
        AtomicInteger refreshes = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ShardRefresher refresher = new ShardRefresher(threadPool, id -> {
            if (refreshes.incrementAndGet() == 1) {
                started.countDown();
                safeAwait(release);
            }
        });
        PlainActionFuture<Void> closed = new PlainActionFuture<>();
        refresher.refresh(shardId, closed);
        safeAwait(started);

        refresher.afterIndexShardClosed(shardId, null, Settings.EMPTY);
        PlainActionFuture<Void> reopened = new PlainActionFuture<>();
        refresher.refresh(shardId, reopened);
        reopened.actionGet();
        assertFalse(closed.isDone());

        release.countDown();
        closed.actionGet();
    }

    public void testClosingOneShardKeepsSharingRefreshesOfOthers() throws Exception {
        ShardId running = new ShardId("index", "uuid", 1);
        AtomicInteger refreshes = new AtomicInteger();
        AtomicBoolean released = new AtomicBoolean();
        AtomicBoolean secondStartedAfterRelease = new AtomicBoolean();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ShardRefresher refresher = new ShardRefresher(threadPool, id -> {
            if (refreshes.incrementAndGet() == 1) {
                started.countDown();
                safeAwait(release);
            } else {
                secondStartedAfterRelease.set(released.get());
            }
        });
        PlainActionFuture<Void> first = new PlainActionFuture<>();
        refresher.refresh(running, first);
        safeAwait(started);

        refresher.afterIndexShardClosed(new ShardId("index", "uuid", 0), null, Settings.EMPTY);
        PlainActionFuture<Void> second = new PlainActionFuture<>();
        refresher.refresh(running, second);
        released.set(true);
        release.countDown();

        first.actionGet();
        second.actionGet();
        assertTrue(secondStartedAfterRelease.get());
    }

    public void testFailureIsReported() {
        ShardRefresher refresher = new ShardRefresher(threadPool, id -> { throw new IllegalStateException("boom"); });
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        refresher.refresh(new ShardId("index", "uuid", 0), future);
        expectThrows(IllegalStateException.class, equalTo("boom"), future::actionGet);
    }

    /**
     * The shard is looked up by each refresh, so a refresh never runs on an instance that was replaced after the shard closed.
     */
    public void testEachRefreshLooksTheShardUp() {
        ShardId shardId = new ShardId("index", "uuid", 0);
        AtomicReference<String> shard = new AtomicReference<>("first");
        List<String> refreshed = new ArrayList<>();
        ShardRefresher refresher = new ShardRefresher(threadPool, id -> refreshed.add(shard.get()));

        PlainActionFuture<Void> first = new PlainActionFuture<>();
        refresher.refresh(shardId, first);
        first.actionGet();
        shard.set("second");
        PlainActionFuture<Void> second = new PlainActionFuture<>();
        refresher.refresh(shardId, second);
        second.actionGet();

        assertThat(refreshed, equalTo(List.of("first", "second")));
    }
}
