/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;

import java.util.Objects;

import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;

/**
 * Deletes a stored ES|QL stream, the counterpart of {@code DeleteAsyncResultsService}. It cancels the stream task if it runs on this
 * node, waits for the writer to finish, then deletes what is stored.
 * <p>
 * It does not check who the caller is, so it must not be reachable from an action yet.
 * <p>
 * Unlike the async service, it does not turn every failure into a {@code 404}: a client would read that as "gone" while the stream
 * may still be stored.
 */
public class DeleteStreamResultsService {

    private static final Logger logger = LogManager.getLogger(DeleteStreamResultsService.class);

    /** How long a delete waits for the writer before it fails with a {@code 409}. */
    static final TimeValue WRITER_TIMEOUT = TimeValue.timeValueSeconds(30);

    private final CancelStreamTaskService cancelService;
    private final SystemIndexStreamReader reader;
    private final SystemIndexStreamDeleter deleter;
    private final ThreadPool threadPool;
    private final TimeValue writerTimeout;

    /**
     * @param cancelService finds the stream task in the project of the request, and cancels it
     * @param client        reads and deletes the stored stream. Not scoped to a project: the request context carries the project
     *                      already, and the resolver refuses to enter a project twice.
     * @param threadPool    runs the timeout of the wait for the writer
     */
    public DeleteStreamResultsService(CancelStreamTaskService cancelService, Client client, ThreadPool threadPool) {
        this(cancelService, client, threadPool, WRITER_TIMEOUT);
    }

    DeleteStreamResultsService(CancelStreamTaskService cancelService, Client client, ThreadPool threadPool, TimeValue writerTimeout) {
        this.cancelService = Objects.requireNonNull(cancelService);
        Client storeClient = new OriginSettingClient(client, ESQL_ORIGIN);
        this.reader = new SystemIndexStreamReader(storeClient);
        this.deleter = new SystemIndexStreamDeleter(storeClient);
        this.threadPool = Objects.requireNonNull(threadPool);
        this.writerTimeout = writerTimeout;
    }

    /**
     * Deletes the stream, after cancelling its stream task if it runs on this node.
     *
     * @param streamId    the stream to delete. Its task id names the node this must run on.
     * @param forceDelete tombstone a {@code RUNNING} stream that has no stream task here, instead of failing with a {@code 409}. Only
     *                    for a stream whose node has left, so that nothing writes it any more.
     * @param listener    gets {@link AcknowledgedResponse#TRUE}. It fails with a {@code 404} if the stream is not stored or has
     *                    expired, and with a {@code 409} if it may still be written.
     */
    public void delete(StreamId streamId, boolean forceDelete, ActionListener<AcknowledgedResponse> listener) {
        final String id = streamId.encoded();
        final ActionListener<AcknowledgedResponse> answer = listener.delegateResponse((l, e) -> l.onFailure(asFailure(id, e)));
        // Looked up before the cancel: the task leaves the task manager when it ends. A stream task of another project is not found.
        final EsqlStreamQueryRequestTask task = cancelService.findStreamTask(streamId);
        if (task == null) {
            deleteStoredStream(id, false, false, forceDelete, answer);
            return;
        }
        // The writer is waited for even if the cancel did nothing: a stream task that just ended may still be storing its final status.
        cancelService.cancel(
            task,
            answer.delegateFailureAndWrap(
                (l, cancelledRunningStreamTask) -> waitForWriter(
                    id,
                    task,
                    l.delegateFailureAndWrap((ll, ignored) -> deleteStoredStream(id, cancelledRunningStreamTask, true, forceDelete, ll))
                )
            )
        );
    }

    private void waitForWriter(String id, EsqlStreamQueryRequestTask task, ActionListener<Void> listener) {
        // null: no writer was started, and none will be, see EsqlStreamQueryRequestTask#writerCompletion
        final SubscribableListener<Void> writerCompletion = task.writerCompletion();
        if (writerCompletion == null) {
            listener.onResponse(null);
            return;
        }
        // Only the final status has the number of pages: a delete before it could only tombstone the stream and leave its pages.
        final SubscribableListener<Void> finished = new SubscribableListener<>();
        writerCompletion.addListener(finished);
        finished.addTimeout(writerTimeout, threadPool, threadPool.generic());
        // The writer completes this in the context of the POST. The delete goes on in the context of its caller, without the response
        // headers of the POST, such as its warnings. Only the timeout fails it.
        finished.addListener(
            new ContextPreservingActionListener<>(
                threadPool.getThreadContext().newRestorableContext(false),
                listener.delegateResponse(
                    (l, e) -> l.onFailure(
                        new ElasticsearchStatusException(
                            "stream [{}] is still being stored [{}] after its stream task ended, try again",
                            RestStatus.CONFLICT,
                            id,
                            writerTimeout
                        )
                    )
                )
            )
        );
    }

    /**
     * @param cancelled  this delete cancelled the stream task
     * @param writerDone a stream task was found here and its writer writes nothing more
     */
    private void deleteStoredStream(
        String id,
        boolean cancelled,
        boolean writerDone,
        boolean forceDelete,
        ActionListener<AcknowledgedResponse> listener
    ) {
        getStreamMetadata(id, listener.delegateFailureAndWrap((l, metadata) -> {
            if (metadata == null) {
                nothingLeft(id, cancelled, l);
                return;
            }
            final boolean running = metadata.status() == StreamMetadata.Status.RUNNING;
            // The writer failed and dropped its final status. Nothing writes the stream any more, so it is tombstoned with force.
            if (writerDone && running) {
                logger.warn("stream [{}] has no final status after its writer finished, deleting it anyway", id);
            }
            deleter.delete(id, writerDone ? running : forceDelete, l.delegateFailureAndWrap((ll, deleted) -> {
                if (deleted) {
                    ll.onResponse(AcknowledgedResponse.TRUE);
                } else {
                    // the stream has expired, or another delete got there first
                    nothingLeft(id, cancelled, ll);
                }
            }));
        }));
    }

    private static void nothingLeft(String id, boolean cancelled, ActionListener<AcknowledgedResponse> listener) {
        // After a cancel, stopping the stream is what the caller asked for. Otherwise this delete did nothing.
        if (cancelled) {
            listener.onResponse(AcknowledgedResponse.TRUE);
        } else {
            listener.onFailure(new ResourceNotFoundException(id));
        }
    }

    private void getStreamMetadata(String id, ActionListener<StreamMetadata> listener) {
        reader.getStreamMetadata(id, listener.delegateResponse((l, e) -> {
            if (e instanceof ResourceNotFoundException) {
                l.onResponse(null);
            } else {
                l.onFailure(e);
            }
        }));
    }

    private static Exception asFailure(String id, Exception e) {
        // Any not-found is the same 404. Other failures are kept, and the server's own are logged.
        final RestStatus status = ExceptionsHelper.status(ExceptionsHelper.unwrapCause(e));
        if (status == RestStatus.NOT_FOUND) {
            return new ResourceNotFoundException(id);
        }
        if (status.getStatus() >= 500) {
            logger.warn(() -> Strings.format("failed to delete stream [%s]", id), e);
        }
        return e;
    }
}
