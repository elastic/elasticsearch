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
 * Deletes a stored ES|QL stream, the counterpart of {@code DeleteAsyncResultsService}: cancels its stream task if it runs on this node,
 * waits for the writer to store the final status, then deletes what is stored.
 * <p>
 * It does not check who the caller is, so it must not be reachable from an action yet.
 * <p>
 * Unlike the async service, a failure is reported as it is and not as a {@code 404}, which a client would read as "gone" while the
 * stream may still be stored.
 */
public class DeleteStreamResultsService {

    private static final Logger logger = LogManager.getLogger(DeleteStreamResultsService.class);

    /** How long a delete waits for the writer after the stream task has ended, before it fails with a {@code 409}. */
    static final TimeValue WRITER_TIMEOUT = TimeValue.timeValueSeconds(30);

    private final CancelStreamTaskService cancelService;
    private final SystemIndexStreamReader reader;
    private final SystemIndexStreamDeleter deleter;
    private final ThreadPool threadPool;
    private final TimeValue writerTimeout;

    /**
     * @param cancelService finds the stream task in the project of the request, and cancels it
     * @param client        reads and deletes the stored stream. It is not scoped to a project: the context of the request carries the
     *                      project already, and the resolver refuses to enter a project twice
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
     * @param streamId    the stream to delete. Its task id names the node this must run on
     * @param forceDelete delete a {@code RUNNING} stream that has no stream task here, instead of answering {@code 409}. Only for a
     *                    stream whose node has left, so that nothing writes it any more
     * @param listener    gets {@link AcknowledgedResponse#TRUE}, a {@code 404} when nothing is stored under the id, a {@code 409} when
     *                    the stream may still be written, or the failure of the read, the cancel or the delete
     */
    public void delete(StreamId streamId, boolean forceDelete, ActionListener<AcknowledgedResponse> listener) {
        final String id = streamId.encoded();
        final ActionListener<AcknowledgedResponse> answer = listener.delegateResponse((l, e) -> l.onFailure(asFailure(id, e)));
        // Looked up before the cancel, because the task leaves the task manager when it ends. A stream task of another project is not
        // found, so it is neither cancelled nor waited for.
        final EsqlStreamQueryRequestTask task = cancelService.findStreamTask(streamId);
        if (task == null) {
            deleteStoredStream(id, false, false, forceDelete, answer);
            return;
        }
        // Also when the stream task was not cancelled: its stored status is final already, or it ended on its own right before the
        // cancel, and then its writer may still be storing the final status.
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
        // A writer can only start while the task runs, and a task that is still running here has a final status, so a writer. So null
        // means that nothing will be written.
        final SubscribableListener<Void> writerCompletion = task.writerCompletion();
        if (writerCompletion == null) {
            listener.onResponse(null);
            return;
        }
        // The writer stores the final status after the stream task has ended, and that write would bring a deleted stream back.
        final SubscribableListener<Void> finished = new SubscribableListener<>();
        writerCompletion.addListener(finished);
        finished.addTimeout(writerTimeout, threadPool, threadPool.generic());
        // The writer completes it in the context of the POST. The delete goes on in the context of its caller, without the response
        // headers of the completing thread, such as the warnings of the POST. Only the timeout fails it, and then nothing is deleted.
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

    // cancelled: this delete cancelled the stream task. writerDone: a stream task was found here and its writer writes nothing more.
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
            // RUNNING after the writer is done: it failed and dropped its final status. Nothing writes the stream, so it is deleted
            // anyway, whether this delete cancelled the stream task or the task ended on its own.
            if (writerDone && running) {
                logger.warn("stream [{}] has no final status after its writer finished, deleting it anyway", id);
            }
            deleter.delete(metadata, writerDone ? running : forceDelete, l.delegateFailureAndWrap((ll, deleted) -> {
                if (deleted) {
                    ll.onResponse(AcknowledgedResponse.TRUE);
                } else {
                    // Another delete removed the stream between the read of its metadata and this delete.
                    nothingLeft(id, cancelled, ll);
                }
            }));
        }));
    }

    private static void nothingLeft(String id, boolean cancelled, ActionListener<AcknowledgedResponse> listener) {
        // After a cancel, stopping the stream is what the caller asked for. Otherwise this delete did nothing, as a second delete does.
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
        // Any not-found is the same 404. Other failures are kept, and logged unless the client can act on them.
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
