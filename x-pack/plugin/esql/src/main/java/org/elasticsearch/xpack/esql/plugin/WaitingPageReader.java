/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.Response;
import org.elasticsearch.xpack.esql.streaming.ShardRefresher;
import org.elasticsearch.xpack.esql.streaming.StreamWriteNotifier;

import java.io.IOException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * Reads the pages of a stream that may still be running. The stream index is not refreshed while a stream runs, so a read of the
 * current view can find nothing for a stream that has pages. When it does, the result has not ended, and the caller allows it, this
 * refreshes the shard and reads again. A reader with wait time registers for the writes of the stream before that refresh, so a write
 * that the read misses still wakes the reader, which then refreshes and reads again.
 * <p>
 * A read answers only if it finds pages or the end of the result. An empty read after a wake does not end the wait. When the wait time
 * is over, the answer is what the last read finds, which may be nothing. The client then asks again.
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
    }

    static final int MAX_WAITING_READS = 1000;

    private final ThreadPool threadPool;
    private final StreamWriteNotifier notifier;
    private final ShardRefresher refresher;
    private final Executor readExecutor;
    private final int maxWaitingReads;
    private final AtomicInteger waitingReads = new AtomicInteger();

    WaitingPageReader(
        ThreadPool threadPool,
        StreamWriteNotifier notifier,
        ShardRefresher refresher,
        Executor readExecutor,
        int maxWaitingReads
    ) {
        this.threadPool = threadPool;
        this.notifier = notifier;
        this.refresher = refresher;
        this.readExecutor = readExecutor;
        this.maxWaitingReads = maxWaitingReads;
    }

    /**
     * Answers with the pages found, waiting up to {@code waitTimeout} for them. If {@code refreshIfEmpty}, an empty read refreshes the
     * shard and reads once more before any wait.
     */
    void read(
        CancellableTask task,
        ShardId shardId,
        String streamId,
        TimeValue waitTimeout,
        boolean refreshIfEmpty,
        BooleanSupplier shardClosed,
        Source source,
        ActionListener<Response> listener
    ) {
        readExecutor.execute(ActionRunnable.wrap(listener, l -> {
            Response response = source.read();
            if (isAnswer(response) || refreshIfEmpty == false) {
                ActionListener.respondAndRelease(l, response);
                return;
            }
            response.decRef();
            if (waitTimeout.millis() == 0) {
                refreshAndRespond(shardId, source, l);
            } else if (waitingReads.incrementAndGet() > maxWaitingReads) {
                waitingReads.decrementAndGet();
                l.onFailure(new EsRejectedExecutionException("too many reads wait for stream pages on this node", false));
            } else {
                ActionListener.run(ActionListener.runAfter(l, waitingReads::decrementAndGet), waiting -> {
                    long deadline = threadPool.relativeTimeInMillis() + waitTimeout.millis();
                    WaitCancellation cancellation = new WaitCancellation(task);
                    task.addListener(cancellation::cancel);
                    refreshAndRead(shardId, streamId, deadline, shardClosed, source, cancellation, waiting);
                });
            }
        }));
    }

    int waitingReads() {
        return waitingReads.get();
    }

    private void refreshAndRead(
        ShardId shardId,
        String streamId,
        long deadline,
        BooleanSupplier shardClosed,
        Source source,
        WaitCancellation cancellation,
        ActionListener<Response> listener
    ) {
        long remaining = deadline - threadPool.relativeTimeInMillis();
        if (remaining <= 0) {
            refreshAndRespond(shardId, source, listener);
            return;
        }
        SubscribableListener<Boolean> written = new SubscribableListener<>();
        StreamWriteNotifier.Registration registration = notifier.awaitWrite(
            shardId,
            streamId,
            TimeValue.timeValueMillis(remaining),
            shardClosed,
            written
        );
        cancellation.track(registration, written);
        ActionListener<Response> cancelling = listener.delegateResponse((l, e) -> {
            registration.cancel();
            l.onFailure(e);
        });
        refresher.refresh(shardId, cancelling.delegateFailureAndWrap((l, ignored) -> {
            // the refresh ends on its own thread pool
            readExecutor.execute(ActionRunnable.wrap(l, l2 -> {
                Response response = source.read();
                if (isAnswer(response)) {
                    registration.cancel();
                    ActionListener.respondAndRelease(l2, response);
                    return;
                }
                response.decRef();
                written.addListener(l2.delegateFailureAndWrap((l3, wasWritten) -> {
                    if (wasWritten) {
                        refreshAndRead(shardId, streamId, deadline, shardClosed, source, cancellation, listener);
                    } else {
                        readAndRespond(source, l3);
                    }
                }));
            }));
        }));
    }

    private void refreshAndRespond(ShardId shardId, Source source, ActionListener<Response> listener) {
        refresher.refresh(shardId, listener.delegateFailureAndWrap((l, ignored) -> readAndRespond(source, l)));
    }

    private void readAndRespond(Source source, ActionListener<Response> listener) {
        readExecutor.execute(ActionRunnable.wrap(listener, l -> ActionListener.respondAndRelease(l, source.read())));
    }

    private static boolean isAnswer(Response response) {
        return response.pages().isEmpty() == false || response.resultEnded();
    }

    private static final class WaitCancellation {
        private final CancellableTask task;
        private StreamWriteNotifier.Registration registration;
        private SubscribableListener<Boolean> written;
        private boolean cancelled;

        WaitCancellation(CancellableTask task) {
            this.task = task;
        }

        void track(StreamWriteNotifier.Registration registration, SubscribableListener<Boolean> written) {
            synchronized (this) {
                if (cancelled == false) {
                    this.registration = registration;
                    this.written = written;
                    return;
                }
            }
            stop(registration, written);
        }

        void cancel() {
            StreamWriteNotifier.Registration registration;
            SubscribableListener<Boolean> written;
            synchronized (this) {
                cancelled = true;
                registration = this.registration;
                written = this.written;
            }
            if (registration != null) {
                stop(registration, written);
            }
        }

        private void stop(StreamWriteNotifier.Registration registration, SubscribableListener<Boolean> written) {
            registration.cancel();
            task.notifyIfCancelled(written);
        }
    }
}
