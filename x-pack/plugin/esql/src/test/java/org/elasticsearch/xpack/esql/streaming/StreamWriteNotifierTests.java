/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.engine.IndexOperationBatch;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;
import org.junit.Before;

import java.util.List;
import java.util.concurrent.Executor;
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

    public void testPostIndexWakesWaitersOfItsStream() {
        PlainActionFuture<Boolean> woken = await("a");
        PlainActionFuture<Boolean> other = await("b");

        notifier.postIndex(shardId, indexOperation("a"), new Engine.IndexResult(1, 1, 0, true, "a"));

        assertTrue(woken.actionGet());
        assertFalse(other.isDone());
    }

    public void testPostIndexOfFailedWriteWakesNobody() {
        PlainActionFuture<Boolean> future = await("a");

        notifier.postIndex(shardId, indexOperation("a"), new Engine.IndexResult(new IllegalStateException("failed"), 1, "a"));

        assertFalse(future.isDone());
        assertThat(notifier.waiterCount(), equalTo(1));
    }

    public void testPostIndexBatchWakesWaitersOfSuccessfulWritesOnly() {
        PlainActionFuture<Boolean> written = await("a");
        PlainActionFuture<Boolean> failed = await("b");
        PlainActionFuture<Boolean> alsoWritten = await("c");
        PlainActionFuture<Boolean> notInBatch = await("d");
        IndexOperationBatch batch = EngineTestCase.initFromRequests(
            new IndexRequest[] { indexRequest("a"), indexRequest("b"), indexRequest("c") }
        );

        notifier.postIndexBatch(
            shardId,
            batch,
            List.of(
                new Engine.IndexResult(1, 1, 0, true, "a"),
                new Engine.IndexResult(new IllegalStateException("failed"), 1, "b"),
                new Engine.IndexResult(1, 1, 1, true, "c")
            )
        );

        assertTrue(written.actionGet());
        assertTrue(alsoWritten.actionGet());
        assertFalse(failed.isDone());
        assertFalse(notInBatch.isDone());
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
        notifier.awaitWrite(shardId, "a", TimeValue.timeValueMillis(between(0, 20)), () -> false, future);
        assertFalse(future.actionGet());
        assertThat(notifier.waiterCount(), equalTo(0));
        // nothing is left to wake
        notifier.streamWritten("a");
    }

    public void testWaiterOfAClosedShardFailsAtOnce() {
        PlainActionFuture<Boolean> future = new PlainActionFuture<>();
        notifier.awaitWrite(shardId, "a", LONG_WAIT, () -> true, future);
        expectThrows(IndexShardClosedException.class, containsString("Closed"), future::actionGet);
        assertThat(notifier.waiterCount(), equalTo(0));
    }

    /**
     * A waiter registered after the sweep of beforeIndexShardClosed, while the shard state is not yet closed, is failed by the second
     * sweep of afterIndexShardClosed.
     */
    public void testWaiterRegisteredWhileTheShardClosesIsSweptAfterTheClose() {
        notifier.beforeIndexShardClosed(shardId, null, Settings.EMPTY);
        PlainActionFuture<Boolean> late = await("a");
        assertThat(notifier.waiterCount(), equalTo(1));

        notifier.afterIndexShardClosed(shardId, null, Settings.EMPTY);

        expectThrows(IndexShardClosedException.class, containsString("Closed"), late::actionGet);
        assertThat(notifier.waiterCount(), equalTo(0));
    }

    public void testCancelledWaiterIsRemovedAndNeverCompleted() {
        PlainActionFuture<Boolean> cancelled = new PlainActionFuture<>();
        StreamWriteNotifier.Registration registration = notifier.awaitWrite(shardId, "a", LONG_WAIT, () -> false, cancelled);
        PlainActionFuture<Boolean> staying = await("a");

        registration.cancel();

        assertThat(notifier.waiterCount(), equalTo(1));
        notifier.streamWritten("a");
        assertTrue(staying.actionGet());
        assertFalse(cancelled.isDone());
    }

    public void testWaiterIsNotLeftBehindWhenTimeoutCannotBeScheduled() {
        ThreadPool rejecting = new TestThreadPool(getTestName()) {
            @Override
            public Scheduler.ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                throw new EsRejectedExecutionException("shutting down");
            }
        };
        try {
            StreamWriteNotifier rejectingNotifier = new StreamWriteNotifier(rejecting);
            try {
                rejectingNotifier.awaitWrite(shardId, "a", LONG_WAIT, () -> false, new PlainActionFuture<>());
            } catch (EsRejectedExecutionException e) {
                // reporting the rejection to the caller is fine
            }
            assertThat(rejectingNotifier.waiterCount(), equalTo(0));
        } finally {
            terminate(rejecting);
        }
    }

    public void testClosingShardFailsItsWaitersOnly() {
        ShardId otherShard = new ShardId("index", "uuid", 1);
        PlainActionFuture<Boolean> closing = await("a");
        PlainActionFuture<Boolean> staying = new PlainActionFuture<>();
        notifier.awaitWrite(otherShard, "b", LONG_WAIT, () -> false, staying);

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
            notifier.awaitWrite(shardId, "a", LONG_WAIT, () -> false, ActionListener.wrap(written -> {
                header.set(context.getHeader("reader"));
                future.onResponse(written);
            }, future::onFailure));
        }

        notifier.streamWritten("a");

        assertTrue(future.actionGet());
        assertThat(header.get(), equalTo("header"));
    }

    private static Engine.Index indexOperation(String streamId) {
        return new Engine.Index(Uid.encodeId(streamId), 1, EngineTestCase.createParsedDoc(streamId, streamId));
    }

    private static IndexRequest indexRequest(String streamId) {
        return new IndexRequest("index").id(streamId).routing(streamId).source("{}", XContentType.JSON);
    }

    private PlainActionFuture<Boolean> await(String streamId) {
        PlainActionFuture<Boolean> future = new PlainActionFuture<>();
        notifier.awaitWrite(shardId, streamId, LONG_WAIT, () -> false, future);
        return future;
    }
}
