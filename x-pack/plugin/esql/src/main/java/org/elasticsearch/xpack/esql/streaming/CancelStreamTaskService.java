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

import java.util.Objects;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;

/**
 * Cancels the stream task of a stream that is still running on this node, the first step of deleting a stream. The stream task is the
 * task of {@code POST /_query/stream}: it runs the query and stores its results into {@code .esql-stream-results}.
 * <p>
 * The task is found by the whole stream id, only in the project of the request (the task manager serves every project of the node), and
 * is cancelled only if the stored status of the stream is {@code RUNNING}. A stream whose metadata is not indexed yet counts as running:
 * the POST returns the stream id before the writer has indexed it.
 * <p>
 * The service does not store the status of the stream. The writer is cancelled with the stream task and stores {@code CANCELED} itself,
 * after the task has ended: the stored status may still be {@code RUNNING} for a moment after this service answers, and stays so if that
 * write fails.
 * <p>
 * TODO: wait for the writer to finish and mark the stream status. It is deferred until deleting a stream from storage is wired, which
 *  needs it: {@link SystemIndexStreamDeleter} refuses to delete a stream that is still {@code RUNNING}.
 * <p>
 * TODO: the caller is not checked yet. As in the async delete, only a user with the {@code cancel_task} privilege or the owner of the
 *  stream may cancel it. The owner is the user who sent the POST: it is read from the origin headers of the stream task, or from the stored
 *  metadata when no stream task is running here. Any other caller must get a {@link org.elasticsearch.ResourceNotFoundException}, whether
 *  or not the stream exists. Until then this service must not be reachable from a REST or transport action.
 */
public class CancelStreamTaskService {

    private static final Logger logger = LogManager.getLogger(CancelStreamTaskService.class);

    private static final String CANCEL_REASON = "cancelled by user";

    private final TaskManager taskManager;
    private final SystemIndexStreamReader reader;
    private final ThreadContext threadContext;
    private final ProjectResolver projectResolver;

    /**
     * @param taskManager     finds and cancels the stream task. A stream of another node has no task here
     * @param client          the stored metadata is read with it, with the ESQL origin. It is not scoped to a project: the context of the
     *                        request carries the project already, and the resolver refuses to enter a project twice
     * @param projectResolver gives the project of the request, to compare it with the project of the stream task
     */
    public CancelStreamTaskService(TaskManager taskManager, Client client, ProjectResolver projectResolver) {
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
        final EsqlStreamQueryRequestTask task = findStreamTask(streamId);
        if (task == null) {
            listener.onResponse(false);
            return;
        }
        cancel(task, listener);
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
