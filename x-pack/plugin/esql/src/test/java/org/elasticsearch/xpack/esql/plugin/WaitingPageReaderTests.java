/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.PageDocument;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.Response;
import org.elasticsearch.xpack.esql.streaming.ShardRefresher;
import org.elasticsearch.xpack.esql.streaming.StreamWriteNotifier;
import org.junit.After;
import org.junit.Before;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class WaitingPageReaderTests extends ESTestCase {

    private static final TimeValue LONG_WAIT = TimeValue.timeValueMinutes(5);

    private enum Read {
        NOTHING,
        PAGE,
        END
    }

    /**
     * What a read answered with.
     */
    private record Answer(int pages, boolean resultEnded) {
        static final Answer NOTHING = new Answer(0, false);
        static final Answer PAGE = new Answer(1, false);
        static final Answer END = new Answer(0, true);
    }

    private final ShardId shardId = new ShardId("index", "uuid", 0);
    private final String streamId = "stream";
    private ThreadPool threadPool;
    private StreamWriteNotifier notifier;
    private WaitingPageReader reader;

    @Before
    public void createReader() {
        threadPool = new TestThreadPool(getTestName());
        notifier = new StreamWriteNotifier(threadPool);
        // reads run on the thread that asks, so that a wait is registered when the call returns
        reader = new WaitingPageReader(threadPool, notifier, new ShardRefresher(threadPool), EsExecutors.DIRECT_EXECUTOR_SERVICE);
    }

    @After
    public void terminateThreadPool() {
        terminate(threadPool);
    }

    /**
     * A running stream is not refreshed when its current view already has what the reader needs.
     */
    public void testPagesFoundAreAnsweredWithoutRefresh() {
        ScriptedSource source = new ScriptedSource(Read.PAGE);
        assertThat(answer(read(source, randomWait())), equalTo(Answer.PAGE));
        assertThat(source.refreshes.get(), equalTo(0));
        assertThat(source.reads.get(), equalTo(1));
    }

    public void testEndedResultIsAnsweredWithoutRefresh() {
        ScriptedSource source = new ScriptedSource(Read.END);
        assertThat(answer(read(source, randomWait())), equalTo(Answer.END));
        assertThat(source.refreshes.get(), equalTo(0));
    }

    /**
     * Without a wait time, a read that finds nothing refreshes at once and reads again.
     */
    public void testZeroWaitRefreshesOnceAndReadsAgain() {
        ScriptedSource source = new ScriptedSource(Read.NOTHING, Read.PAGE);
        assertThat(answer(read(source, TimeValue.ZERO)), equalTo(Answer.PAGE));
        assertThat(source.refreshes.get(), equalTo(1));
        assertThat(source.reads.get(), equalTo(2));
    }

    public void testZeroWaitAnswersNothingAfterRefresh() {
        ScriptedSource source = new ScriptedSource(Read.NOTHING, Read.NOTHING);
        assertThat(answer(read(source, TimeValue.ZERO)), equalTo(Answer.NOTHING));
        assertThat(source.refreshes.get(), equalTo(1));
        assertThat(source.reads.get(), equalTo(2));
    }

    public void testRefreshBeforeWaitFindsUnrefreshedPages() {
        ScriptedSource source = new ScriptedSource(Read.NOTHING, Read.PAGE);
        assertThat(answer(read(source, LONG_WAIT)), equalTo(Answer.PAGE));
        assertThat(source.refreshes.get(), equalTo(1));
        assertThat(source.reads.get(), equalTo(2));
    }

    /**
     * A reader that finds nothing after its refresh waits for a write of its stream, then refreshes and reads the new pages.
     */
    public void testWaitsForWriteOfItsStream() throws Exception {
        ScriptedSource source = new ScriptedSource(Read.NOTHING, Read.NOTHING, Read.PAGE);
        PlainActionFuture<Response> future = read(source, LONG_WAIT);
        assertBusy(() -> assertThat(source.reads.get(), equalTo(2)));

        notifier.streamWritten("another stream");
        assertFalse(future.isDone());
        assertThat(source.refreshes.get(), equalTo(1));

        // the reader registers after its second read, so write until it answers
        assertBusy(() -> {
            notifier.streamWritten(streamId);
            assertTrue(future.isDone());
        });
        assertThat(answer(future), equalTo(Answer.PAGE));
        assertThat(source.refreshes.get(), equalTo(2));
    }

    /**
     * A write that brings nothing to read, such as the first metadata document, does not end the wait.
     */
    public void testReadFindingNothingAfterWriteKeepsWaiting() throws Exception {
        ScriptedSource source = new ScriptedSource(Read.NOTHING, Read.NOTHING, Read.NOTHING, Read.PAGE);
        PlainActionFuture<Response> future = read(source, LONG_WAIT);
        // a write between a read and the next wait is not seen, so write until the reader answers
        assertBusy(() -> {
            notifier.streamWritten(streamId);
            assertTrue(future.isDone());
        });
        assertThat(answer(future), equalTo(Answer.PAGE));
        assertThat(source.refreshes.get(), greaterThanOrEqualTo(3));
    }

    public void testWriteThatEndsResultAnswersEnd() throws Exception {
        ScriptedSource source = new ScriptedSource(Read.NOTHING, Read.NOTHING, Read.END);
        PlainActionFuture<Response> future = read(source, LONG_WAIT);
        assertBusy(() -> {
            notifier.streamWritten(streamId);
            assertTrue(future.isDone());
        });
        assertThat(answer(future), equalTo(Answer.END));
    }

    /**
     * When the wait time is over the shard is read one last time without a refresh, and the answer may be empty.
     */
    public void testTimeoutAnswersWhatItFindsWithoutAnotherRefresh() {
        ScriptedSource source = new ScriptedSource(Read.NOTHING, Read.NOTHING, Read.NOTHING);
        assertThat(answer(read(source, TimeValue.timeValueMillis(between(1, 50)))), equalTo(Answer.NOTHING));
        assertThat(source.refreshes.get(), equalTo(1));
        assertThat(source.reads.get(), greaterThanOrEqualTo(2));
    }

    public void testShardClosingFailsWaitingRead() throws Exception {
        ScriptedSource source = new ScriptedSource(Read.NOTHING, Read.NOTHING);
        PlainActionFuture<Response> future = read(source, LONG_WAIT);
        assertBusy(() -> {
            notifier.beforeIndexShardClosed(shardId, null, Settings.EMPTY);
            assertTrue(future.isDone());
        });
        expectThrows(IndexShardClosedException.class, containsString("Closed"), future::actionGet);
        assertThat(source.refreshes.get(), equalTo(1));
    }

    public void testReadFailureFailsRead() {
        WaitingPageReader.Source failing = new WaitingPageReader.Source() {
            @Override
            public Response read() {
                throw new IllegalStateException("boom");
            }

            @Override
            public void refresh() {
                fail("nothing was read");
            }
        };
        expectThrows(IllegalStateException.class, equalTo("boom"), () -> read(failing, randomWait()).actionGet());
    }

    private PlainActionFuture<Response> read(WaitingPageReader.Source source, TimeValue wait) {
        PlainActionFuture<Response> future = new PlainActionFuture<>();
        reader.read(shardId, streamId, wait, source, future);
        return future;
    }

    private static TimeValue randomWait() {
        return randomBoolean() ? TimeValue.ZERO : LONG_WAIT;
    }

    private static Answer answer(PlainActionFuture<Response> future) {
        // the reader releases the response once it is handed to the listener, as the transport does after sending it
        Response response = future.actionGet();
        return new Answer(response.pages().size(), response.resultEnded());
    }

    /**
     * Reads the given answers in turn, then the last one again.
     */
    private static class ScriptedSource implements WaitingPageReader.Source {
        private final List<Read> script;
        final AtomicInteger reads = new AtomicInteger();
        final AtomicInteger refreshes = new AtomicInteger();

        ScriptedSource(Read... script) {
            this.script = List.of(script);
        }

        @Override
        public Response read() {
            Read read = script.get(Math.min(reads.getAndIncrement(), script.size() - 1));
            return switch (read) {
                case NOTHING -> new Response(List.of(), false, () -> {});
                case END -> new Response(List.of(), true, () -> {});
                case PAGE -> new Response(
                    List.of(new PageDocument(0, 0, 1, TransportVersion.current(), new BytesArray(new byte[] { 1 }))),
                    false,
                    () -> {}
                );
            };
        }

        @Override
        public void refresh() {
            refreshes.incrementAndGet();
        }
    }
}
