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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;

import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;

/**
 * Deletes a stored ES|QL stream, the counterpart of {@code DeleteAsyncResultsService}. It cancels the stream task if it runs on this
 * node, waits for the writer to finish, then deletes what is stored.
 * <p>
 * Only the user who started the stream, or a user with the {@code cancel_task} privilege, may delete it, as in the async delete. Anyone
 * else gets the same {@code 404} as for a stream that is not stored.
 * <p>
 * A stream that is still {@code RUNNING} when it is deleted, with force or after its writer failed, is only tombstoned, as it has no
 * number of pages yet: readers no longer find it, and the reaper of expired streams removes what is stored.
 * <p>
 * Unlike the async service, it does not turn every failure into a {@code 404}. Before the caller is known to be allowed, every failure
 * of the check is a {@code 404}, so the caller learns nothing about the stream. After that, a {@code 404} says that nothing is stored
 * under the id now, and other failures are passed on: a delete that comes before the first write of the stream can be repeated.
 */
public class DeleteStreamResultsService {

    private static final Logger logger = LogManager.getLogger(DeleteStreamResultsService.class);

    /** How long a delete waits for the writer before it fails with a {@code 408}. */
    static final TimeValue WRITER_TIMEOUT = TimeValue.timeValueSeconds(30);

    private final CancelStreamTaskService cancelService;
    private final StreamSearchSecurity security;
    private final SystemIndexStreamReader reader;
    private final SystemIndexStreamDeleter deleter;
    private final ThreadPool threadPool;
    private final TimeValue writerTimeout;

    /**
     * @param cancelService finds the stream task in the project of the request, and cancels it
     * @param security      checks that the caller may delete the stream
     * @param client        reads and deletes the stored stream. Not scoped to a project: the request context carries the project
     *                      already, and the resolver refuses to enter a project twice.
     * @param threadPool    runs the timeout of the wait for the writer
     */
    public DeleteStreamResultsService(
        CancelStreamTaskService cancelService,
        StreamSearchSecurity security,
        Client client,
        ThreadPool threadPool
    ) {
        this(cancelService, security, client, threadPool, WRITER_TIMEOUT);
    }

    DeleteStreamResultsService(
        CancelStreamTaskService cancelService,
        StreamSearchSecurity security,
        Client client,
        ThreadPool threadPool,
        TimeValue writerTimeout
    ) {
        this.cancelService = Objects.requireNonNull(cancelService);
        this.security = Objects.requireNonNull(security);
        this.reader = new SystemIndexStreamReader(new OriginSettingClient(client, ESQL_ORIGIN));
        this.deleter = new SystemIndexStreamDeleter(new OriginSettingClient(client, ESQL_ORIGIN));
        this.threadPool = Objects.requireNonNull(threadPool);
        this.writerTimeout = writerTimeout;
    }

    /**
     * Deletes the stream, after cancelling its stream task if it runs on this node. Nothing is cancelled or deleted for a caller that
     * may not delete the stream.
     *
     * @param streamId    the stream to delete. Its task id names the node this must run on.
     * @param forceDelete delete the stream whatever its status, instead of failing with a {@code 409} or a {@code 408}: a
     *                    {@code RUNNING} stream that has no stream task here is tombstoned, and so is one whose writer is not done
     *                    when the wait for it gives up. For a stream that nothing writes any more: its writer failed, or its node has
     *                    left or restarted. The caller decides that: {@code TransportEsqlStreamDeleteAction} only sets it for a node
     *                    that has left the cluster, see the TODO there for a node that restarted.
     * @param listener    gets {@link AcknowledgedResponse#TRUE}. It fails with a {@code 404} if the caller may not delete the stream, or
     *                    the stream is not stored or has expired, unless this delete cancelled its stream task and the writer is done:
     *                    stopping the stream is then acknowledged. It fails with a {@code 409} if the stream is still {@code RUNNING}
     *                    and has no stream task here, and with a {@code 408} if its writer is not done when the wait for it gives up.
     */
    public void delete(StreamId streamId, boolean forceDelete, ActionListener<AcknowledgedResponse> listener) {
        final String id = streamId.encoded();
        final ActionListener<AcknowledgedResponse> answer = listener.delegateResponse((l, e) -> {
            logFailure(id, e);
            l.onFailure(e);
        });
        // The lookup runs this callback again, with "no privilege", if it throws: a failure is passed to the listener here instead, which
        // completes it once.
        security.currentUserHasCancelTaskPrivilege(hasCancelTaskPrivilege -> ActionListener.run(answer, l -> {
            final EsqlStreamQueryRequestTask task = cancelService.findStreamTask(streamId);
            if (hasCancelTaskPrivilege) {
                deleteStream(streamId, task, forceDelete, l);
            } else {
                checkOwner(id, task, l.delegateFailureAndWrap((l2, owner) -> deleteStream(streamId, task, forceDelete, l2)));
            }
        }));
    }

    /**
     * Completes if the current user started the stream, and otherwise fails with a {@link ResourceNotFoundException}. A caller who is not
     * the owner, a stream that is not stored and a failed check all give that same failure, as in the async delete.
     * <p>
     * The owner is read from the stream task if it runs here, which works before the writer has stored the stream, and from the stored
     * metadata otherwise.
     */
    private void checkOwner(String id, @Nullable EsqlStreamQueryRequestTask task, ActionListener<Void> listener) {
        if (task != null) {
            boolean isOwner;
            try {
                final Map<String, String> originHeaders = task.originHeaders();
                isOwner = originHeaders != null && security.currentUserHasAccessToStreamWithHeaders(originHeaders);
            } catch (Exception e) {
                logger.warn(() -> Strings.format("failed to check the owner of the stream task of stream [%s]", id), e);
                isOwner = false;
            }
            if (isOwner) {
                listener.onResponse(null);
            } else {
                listener.onFailure(new ResourceNotFoundException(id));
            }
            return;
        }
        reader.getStreamMetadata(id, ActionListener.wrap(metadata -> {
            // no expiry check: the check only decides who may ask. The deleter reads the stream too, and finds an expired one not stored.
            security.getStreamForDeleteAndCheckAuthentication(id, metadata);
            listener.onResponse(null);
        }, e -> {
            if ((ExceptionsHelper.unwrapCause(e) instanceof ResourceNotFoundException) == false) {
                logger.warn(() -> Strings.format("failed to check the owner of the stored stream [%s]", id), e);
            }
            listener.onFailure(new ResourceNotFoundException(id));
        }));
    }

    private void deleteStream(
        StreamId streamId,
        @Nullable EsqlStreamQueryRequestTask task,
        boolean forceDelete,
        ActionListener<AcknowledgedResponse> answer
    ) {
        final String id = streamId.encoded();
        if (task == null) {
            // without a stream task here, the caller decides whether a RUNNING stream is tombstoned
            deleteStoredStream(id, forceDelete, false, answer);
            return;
        }
        // The writer is waited for even if the cancel did nothing: a stream task that just ended may still be storing its final status.
        SubscribableListener.<Boolean>newForked(l -> cancelService.cancel(task, l))
            // Stopped: the stream task was cancelled and its writer is done, so nothing more is stored for the stream.
            .<Boolean>andThen((l, cancelled) -> waitForWriter(id, task, forceDelete, l.map(writerDone -> cancelled && writerDone)))
            // With force: nothing writes the stream once its writer is done, so one that a failed writer left RUNNING is tombstoned. So
            // is one whose writer was not done when a forced delete gave up waiting.
            .<AcknowledgedResponse>andThen((l, stopped) -> deleteStoredStream(id, true, stopped, l))
            .addListener(answer);
    }

    /**
     * @param forceDelete go on when the wait gives up, instead of failing with a {@code 408}: the stream is then tombstoned, and what
     *                    its writer still stores is left for the reaper
     * @param listener    gets whether the writer is done, or was never started. It gets {@code false} when a forced delete gave up
     *                    waiting.
     */
    private void waitForWriter(String id, EsqlStreamQueryRequestTask task, boolean forceDelete, ActionListener<Boolean> listener) {
        // null: no writer was started, and none will be, see EsqlStreamQueryRequestTask#writerCompletion
        final SubscribableListener<Void> writerCompletion = task.writerCompletion();
        if (writerCompletion == null) {
            listener.onResponse(true);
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
                listener.delegateResponse((l, e) -> {
                    if (forceDelete) {
                        l.onResponse(false);
                    } else {
                        l.onFailure(
                            new ElasticsearchStatusException(
                                "stream [{}] is still being stored [{}] after its stream task ended, try again",
                                RestStatus.REQUEST_TIMEOUT,
                                id,
                                writerTimeout
                            )
                        );
                    }
                }).<Void>map(ignored -> true)
            )
        );
    }

    /**
     * @param force   tombstone the stream if it is {@code RUNNING}, instead of failing with a {@code 409}
     * @param stopped this delete cancelled the stream task, and the writer of the stream is done
     */
    private void deleteStoredStream(String id, boolean force, boolean stopped, ActionListener<AcknowledgedResponse> listener) {
        deleter.delete(id, force, listener.delegateFailureAndWrap((l, deleted) -> {
            // Not deleted: the stream is not stored, has expired, or another delete got there first. After a cancel that is no failure,
            // as stopping the stream is what the caller asked for. Unless the writer is not done: its first write may still arrive and
            // make the stream readable, so the delete is not acknowledged and can be repeated.
            if (deleted || stopped) {
                l.onResponse(AcknowledgedResponse.TRUE);
            } else {
                l.onFailure(new ResourceNotFoundException(id));
            }
        }));
    }

    private static void logFailure(String id, Exception e) {
        // Failures are passed on as they are, also a 404 of the store: it is not the 404 of a stream that is not stored. The server's
        // own are logged.
        if (ExceptionsHelper.status(ExceptionsHelper.unwrapCause(e)).getStatus() >= 500) {
            logger.warn(() -> Strings.format("failed to delete stream [%s]", id), e);
        }
    }
}
