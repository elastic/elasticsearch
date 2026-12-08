/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.Response;
import org.elasticsearch.xpack.esql.streaming.ShardRefresher;
import org.elasticsearch.xpack.esql.streaming.StreamWriteNotifier;

import java.io.IOException;
import java.util.concurrent.Executor;

/**
 * Reads the pages of a stream that may still be running. The stream index is not refreshed while a stream runs, so a read of the
 * current view can find nothing for a stream that has pages. When it does, and the result has not ended, this refreshes the shard and
 * reads again. A reader that may wait first waits for a write of the stream, so it refreshes when there is something to find.
 * <p>
 * A read answers only if it finds pages or the end of the result. An empty read after a wake does not end the wait. When the wait time
 * is over, the last refresh and read answer with what they find, which may be nothing. The client then asks again.
 * <p>
 * A page written after a read but before the reader registers its wait is seen only after the next write of the stream or at the timeout.
 */
final class WaitingPageReader {

    /**
     * The pages of one shard.
     */
    interface Source {
        /**
         * Reads the pages of the current view of the shard.
         */
        Response read() throws IOException;

        /**
         * Makes the writes to the shard visible to {@link #read}.
         */
        void refresh() throws Exception;
    }

    private final ThreadPool threadPool;
    private final StreamWriteNotifier notifier;
    private final ShardRefresher refresher;
    private final Executor readExecutor;

    WaitingPageReader(ThreadPool threadPool, StreamWriteNotifier notifier, ShardRefresher refresher, Executor readExecutor) {
        this.threadPool = threadPool;
        this.notifier = notifier;
        this.refresher = refresher;
        this.readExecutor = readExecutor;
    }

    /**
     * Answers with the pages found, waiting up to {@code waitTimeout} for them. Without a wait time, an empty read refreshes the shard
     * and reads once more.
     */
    void read(ShardId shardId, String streamId, TimeValue waitTimeout, Source source, ActionListener<Response> listener) {
        readExecutor.execute(ActionRunnable.wrap(listener, l -> {
            Response response = source.read();
            if (isAnswer(response)) {
                ActionListener.respondAndRelease(l, response);
                return;
            }
            response.decRef();
            long deadline = threadPool.relativeTimeInMillis() + waitTimeout.millis();
            awaitWrite(shardId, streamId, deadline, source, l);
        }));
    }

    private void awaitWrite(ShardId shardId, String streamId, long deadline, Source source, ActionListener<Response> listener) {
        long remaining = deadline - threadPool.relativeTimeInMillis();
        if (remaining <= 0) {
            refreshAndRead(shardId, streamId, deadline, true, source, listener);
            return;
        }
        notifier.awaitWrite(
            shardId,
            streamId,
            TimeValue.timeValueMillis(remaining),
            listener.delegateFailureAndWrap((l, written) -> refreshAndRead(shardId, streamId, deadline, written == false, source, l))
        );
    }

    private void refreshAndRead(
        ShardId shardId,
        String streamId,
        long deadline,
        boolean lastRead,
        Source source,
        ActionListener<Response> listener
    ) {
        refresher.refresh(shardId, source::refresh, listener.delegateFailureAndWrap((l, ignored) -> {
            // the refresh ends on its own thread pool
            readExecutor.execute(ActionRunnable.wrap(l, l2 -> {
                Response response = source.read();
                if (lastRead || isAnswer(response)) {
                    ActionListener.respondAndRelease(l2, response);
                } else {
                    response.decRef();
                    awaitWrite(shardId, streamId, deadline, source, l2);
                }
            }));
        }));
    }

    private static boolean isAnswer(Response response) {
        return response.pages().isEmpty() == false || response.resultEnded();
    }
}
