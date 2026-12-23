/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;

import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;

/**
 * Cancels the stream task of a stream that is still running on this node, the first step of deleting a stream. The stream task is the
 * task of {@code POST /_query/stream}: it runs the query and stores its results into {@code .esql-stream-results}.
 * <p>
 * Only a user with the {@code cancel_task} privilege or the owner of the stream (the user who sent the POST) may cancel it, as in the
 * async delete. Anyone else gets a {@link ResourceNotFoundException}, whether or not the stream exists.
 * <p>
 * The task is found by the whole stream id, only in the project of the request (the task manager serves every project of the node), and
 * is cancelled only if the stored status of the stream is {@code RUNNING}. A stream whose metadata is not indexed yet counts as running:
 * the POST returns the stream id before the writer has indexed it.
 * <p>
 * The service does not store the status of the stream. The writer is cancelled with the stream task and stores {@code CANCELED} itself,
 * after the task has ended: the stored status may still be {@code RUNNING} for a moment after this service answers, and stays so if that
 * write fails.
 * <p>
 * This service does not wait for the writer. {@link DeleteStreamResultsService} does, before it deletes the stream.
 */
public class CancelStreamTaskService {

    private static final Logger logger = LogManager.getLogger(CancelStreamTaskService.class);

    private static final String CANCEL_REASON = "cancelled by user";

    private final StreamSearchSecurity security;
    private final TaskManager taskManager;
    private final SystemIndexStreamReader reader;
    private final ThreadContext threadContext;
    private final ProjectResolver projectResolver;

    /**
     * @param security        checks the caller
     * @param taskManager     finds and cancels the stream task. A stream of another node has no task here
     * @param client          the stored metadata is read with it, with the ESQL origin. It is not scoped to a project: the context of the
     *                        request carries the project already, and the resolver refuses to enter a project twice
     * @param projectResolver gives the project of the request, to compare it with the project of the stream task
     */
    public CancelStreamTaskService(StreamSearchSecurity security, TaskManager taskManager, Client client, ProjectResolver projectResolver) {
        this.security = Objects.requireNonNull(security);
        this.taskManager = Objects.requireNonNull(taskManager);
        this.reader = new SystemIndexStreamReader(new OriginSettingClient(client, ESQL_ORIGIN));
        this.threadContext = client.threadPool().getThreadContext();
        this.projectResolver = Objects.requireNonNull(projectResolver);
    }

    /**
     * Completes the listener with {@code true} when the stream task was cancelled and has ended, that is, when it is no longer registered
     * with the task manager. A task that something else has already cancelled, such as the tasks API or the closed connection of the
     * POST, is waited for too: it may not have stopped yet.
     * <p>
     * A caller that is neither the owner nor has the {@code cancel_task} privilege gets a {@link ResourceNotFoundException}. With no stream
     * task here, the owner is read from the stored metadata, and a failure to read it gives the same not found.
     * <p>
     * The listener gets {@code false} when nothing was cancelled: the stream has no stream task on this node in the project of the
     * request (it ended, or its node has left the cluster or restarted), it has a final status already, or its task ended on its own
     * before the cancel reached it.
     * <p>
     * A failure to read the stored status, or to cancel, is passed on and logged, and nothing is cancelled when the status cannot be read.
     * This includes the moment after the first stream was started, when the stream index is created by the first write and its shard may
     * not have started yet: the caller retries. A missing metadata document in an existing index is not such a failure, the stream is
     * cancelled.
     */
    public void cancel(StreamId streamId, ActionListener<Boolean> listener) {
        final String id = streamId.encoded();
        security.currentUserHasCancelTaskPrivilege(hasCancelTaskPrivilege -> {
            final EsqlStreamQueryRequestTask task = findStreamTask(streamId);
            if (task == null) {
                if (hasCancelTaskPrivilege) {
                    listener.onResponse(false);
                } else {
                    checkStoredStreamOwner(id, listener);
                }
                return;
            }
            if (hasCancelTaskPrivilege == false) {
                final boolean isOwner;
                try {
                    // A task that has no origin headers yet has not started its action: nobody was given its id, so nobody owns it.
                    Map<String, String> originHeaders = task.originHeaders();
                    isOwner = originHeaders != null && security.currentUserHasAccessToStreamWithHeaders(originHeaders);
                } catch (Exception e) {
                    // The authentication of the task could not be read.
                    logger.warn(() -> Strings.format("failed to check the access to the stream task of stream [%s]", id), e);
                    listener.onFailure(e);
                    return;
                }
                if (isOwner == false) {
                    listener.onFailure(new ResourceNotFoundException(id));
                    return;
                }
            }
            cancel(task, listener);
        });
    }

    private void checkStoredStreamOwner(String id, ActionListener<Boolean> listener) {
        reader.getStreamMetadata(id, ActionListener.wrap(stored -> {
            security.getStreamForDeleteAndCheckAuthentication(id, stored);
            listener.onResponse(false);
        }, e -> {
            if (e instanceof ResourceNotFoundException) {
                listener.onFailure(e);
                return;
            }
            // This caller is not known to own the stream, so a failure that only an existing stream has (its document cannot be parsed)
            // must not tell it apart from an unknown one. The async delete does the same for every failure of this read.
            logger.warn(() -> Strings.format("failed to check the owner of the stored stream [%s]", id), e);
            listener.onFailure(new ResourceNotFoundException(id));
        }));
    }

    void cancel(EsqlStreamQueryRequestTask task, ActionListener<Boolean> listener) {
        final String id = task.streamId().encoded();
        SubscribableListener.<Boolean>newForked(
            isRunning -> reader.getStreamMetadata(
                id,
                ActionListener.wrap(stored -> isRunning.onResponse(stored.status() == StreamMetadata.Status.RUNNING), e -> {
                    if (e instanceof ResourceNotFoundException) {
                        // The stream task is running, only its metadata is not indexed yet: the POST returns the stream id before the
                        // writer has stored it. The stream still has to be cancelled.
                        isRunning.onResponse(true);
                    } else {
                        // The status is unknown, and a stream with a final status must not be cancelled: the caller may retry.
                        logger.warn(() -> Strings.format("failed to read the status of stream [%s] before cancelling it", id), e);
                        isRunning.onFailure(e);
                    }
                })
            )
        ).<Boolean>andThen((cancelled, running) -> {
            if (running) {
                cancelAndWait(task, id, cancelled);
            } else {
                cancelled.onResponse(false);
            }
        }).addListener(listener);
    }

    private void cancelAndWait(EsqlStreamQueryRequestTask task, String id, ActionListener<Boolean> listener) {
        // The task manager completes this listener in the context of the caller, but with the response headers of the thread that ended
        // the task added, such as the warnings of the POST. They are not for the caller: its context is restored without them.
        final Supplier<ThreadContext.StoredContext> contextOfTheCaller = threadContext.newRestorableContext(false);
        taskManager.cancelTaskAndDescendants(
            task,
            CANCEL_REASON,
            true,
            new ContextPreservingActionListener<>(
                contextOfTheCaller,
                ActionListener.wrap(ignored -> listener.onResponse(task.isCancelled()), e -> {
                    logger.warn(() -> Strings.format("failed to cancel the stream task of stream [%s]", id), e);
                    listener.onFailure(e);
                })
            )
        );
    }

    @Nullable
    EsqlStreamQueryRequestTask findStreamTask(StreamId streamId) {
        final ProjectId requestProject = projectResolver.supportsMultipleProjects() ? projectResolver.getProjectId() : null;
        Task task = taskManager.getTask(streamId.taskId().getId());
        if (task instanceof EsqlStreamQueryRequestTask streamTask && streamTask.streamId().equals(streamId)) {
            // The task manager is node-wide: a stream task of another project is not found. As in the tasks API, a task that has no
            // project header belongs to the default project.
            String taskProject = streamTask.getProjectId();
            if (requestProject == null || requestProject.equals(taskProject == null ? ProjectId.DEFAULT : ProjectId.fromId(taskProject))) {
                return streamTask;
            }
        }
        return null;
    }
}
