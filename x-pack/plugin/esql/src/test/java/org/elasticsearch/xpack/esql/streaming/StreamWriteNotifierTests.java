/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class StreamWriteNotifierTests extends ESTestCase {

    private static final TimeValue LONG_WAIT = TimeValue.timeValueMinutes(5);

    private final ShardId shardId = new ShardId("index", "uuid", 0);
    private ThreadPool threadPool;
    private StreamWriteNotifier notifier;

    @Before
    public void createNotifier() {
        threadPool = new TestThreadPool(getTestName());
        notifier = new StreamWriteNotifier(threadPool);
    }

    @After
    public void terminateThreadPool() {
        terminate(threadPool);
    }

    public void testWriteWakesOnlyWaitersOfItsStream() {
        PlainActionFuture<Boolean> first = await("a");
        PlainActionFuture<Boolean> second = await("a");
        PlainActionFuture<Boolean> other = await("b");

        notifier.streamWritten("a");

        assertTrue(first.actionGet());
        assertTrue(second.actionGet());
        assertFalse(other.isDone());
        assertThat(notifier.waiterCount(), equalTo(1));

        notifier.streamWritten("b");
        assertTrue(other.actionGet());
        assertThat(notifier.waiterCount(), equalTo(0));
    }

    public void testWriteBeforeWaitIsNotReported() {
        notifier.streamWritten("a");
        PlainActionFuture<Boolean> future = await("a");
        assertFalse(future.isDone());
        notifier.streamWritten("a");
        assertTrue(future.actionGet());
    }

    public void testTimeoutCompletesWithoutWrite() {
        PlainActionFuture<Boolean> future = new PlainActionFuture<>();
        notifier.awaitWrite(shardId, "a", TimeValue.timeValueMillis(between(0, 20)), future);
        assertFalse(future.actionGet());
        assertThat(notifier.waiterCount(), equalTo(0));
        // nothing is left to wake
        notifier.streamWritten("a");
    }

    public void testClosingShardFailsItsWaitersOnly() {
        ShardId otherShard = new ShardId("index", "uuid", 1);
        PlainActionFuture<Boolean> closing = await("a");
        PlainActionFuture<Boolean> staying = new PlainActionFuture<>();
        notifier.awaitWrite(otherShard, "b", LONG_WAIT, staying);

        notifier.beforeIndexShardClosed(shardId, null, Settings.EMPTY);

        expectThrows(IndexShardClosedException.class, containsString("Closed"), closing::actionGet);
        assertFalse(staying.isDone());
        assertThat(notifier.waiterCount(), equalTo(1));
        notifier.streamWritten("b");
        assertTrue(staying.actionGet());
    }

    public void testWaiterCompletesInTheContextOfItsReader() {
        ThreadContext context = threadPool.getThreadContext();
        AtomicReference<String> header = new AtomicReference<>();
        PlainActionFuture<Boolean> future = new PlainActionFuture<>();
        try (ThreadContext.StoredContext ignored = context.stashContext()) {
            context.putHeader("reader", "header");
            notifier.awaitWrite(shardId, "a", LONG_WAIT, ActionListener.wrap(written -> {
                header.set(context.getHeader("reader"));
                future.onResponse(written);
            }, future::onFailure));
        }

        notifier.streamWritten("a");

        assertTrue(future.actionGet());
        assertThat(header.get(), equalTo("header"));
    }

    private PlainActionFuture<Boolean> await(String streamId) {
        PlainActionFuture<Boolean> future = new PlainActionFuture<>();
        notifier.awaitWrite(shardId, streamId, LONG_WAIT, future);
        return future;
    }
}
