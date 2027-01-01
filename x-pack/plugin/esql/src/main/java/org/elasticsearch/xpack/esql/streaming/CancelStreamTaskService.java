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
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;

import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;

/**
 * Cancels a stream task on this node. The stream task is the task of {@code POST /_query/stream}: it runs the query and stores its results
 * into {@code .esql-stream-results}.
 * <p>
 * The task is found by the whole stream id, only in the project of the request (the task manager serves every project of the node), and
 * is cancelled only if the stored status of the stream is {@code RUNNING}. A stream whose metadata is not indexed yet counts as running:
 * the POST returns the stream id before the writer has indexed it.
 * <p>
 * Only the writer knows the final page count. {@link #cancelStream} verifies the writer's final status without deleting pages.
 * {@link DeleteStreamResultsService} shares the authorization and task cancellation logic but controls its own writer timeout.
 */
public class CancelStreamTaskService {

    private static final Logger logger = LogManager.getLogger(CancelStreamTaskService.class);

    private static final String CANCEL_REASON = "cancelled by user";
    private static final TimeValue CANCEL_TIMEOUT = TimeValue.timeValueSeconds(30);

    private final TaskManager taskManager;
    private final SystemIndexStreamReader reader;
    private final ThreadContext threadContext;
    private final ProjectResolver projectResolver;
    private final ThreadPool scheduler;
    private final LongSupplier currentTimeMillis;

    /**
     * @param taskManager     finds and cancels the stream task. A stream of another node has no task here
     * @param client          the stored metadata is read with it, with the ESQL origin. It is not scoped to a project: the context of the
     *                        request carries the project already, and the resolver refuses to enter a project twice
     * @param projectResolver gives the project of the request, to compare it with the project of the stream task
     */
    public CancelStreamTaskService(TaskManager taskManager, Client client, ProjectResolver projectResolver) {
        this(taskManager, client, projectResolver, client.threadPool(), System::currentTimeMillis);
    }

    /**
     * @param scheduler         runs the deadline of {@link #cancelStream}
     * @param currentTimeMillis the clock a stored expiration is compared with, the one of {@link SystemIndexStreamDeleter}
     */
    CancelStreamTaskService(
        TaskManager taskManager,
        Client client,
        ProjectResolver projectResolver,
        ThreadPool scheduler,
        LongSupplier currentTimeMillis
    ) {
        this.taskManager = Objects.requireNonNull(taskManager);
        this.reader = new SystemIndexStreamReader(new OriginSettingClient(client, ESQL_ORIGIN));
        this.threadContext = client.threadPool().getThreadContext();
        this.projectResolver = Objects.requireNonNull(projectResolver);
        this.scheduler = scheduler;
        this.currentTimeMillis = Objects.requireNonNull(currentTimeMillis);
    }

    /**
     * Runs on the coordinator, or locally if it has left. Acknowledges any terminal status, including natural completion. Expiry hides
     * stored results but does not prevent stopping a live query.
     * <p>
     * Without a stream task there is no writer to wait for, so the acknowledgement rests on one realtime read. Just after the task ends,
     * that read can find the final status on the primary while a replica still has {@code RUNNING}.
     */
    public void cancelStream(StreamId streamId, StreamSearchSecurity security, ActionListener<AcknowledgedResponse> listener) {
        final String id = streamId.encoded();
        authorize(streamId, security, listener.delegateFailureAndWrap((answer, authorized) -> {
            final EsqlStreamQueryRequestTask task = authorized.task();
            if (task == null) {
                final ActionListener<StreamMetadata> stored = answer.map(metadata -> {
                    // as a reader does: a stream is expired when its expiration is before the time of the read
                    if (metadata.expiration() != null && metadata.expiration().toEpochMilli() < currentTimeMillis.getAsLong()) {
                        throw new ResourceNotFoundException(id);
                    }
                    return acknowledge(metadata);
                });
                if (authorized.metadata() == null) {
                    // cancel_task bypasses ownership, not expiry or status checks.
                    reader.getStreamMetadata(id, stored);
                } else {
                    stored.onResponse(authorized.metadata());
                }
            } else if (task.writerCompletion() == null) {
                // A stored stream attaches its writer before publishing the id. A store:none task has no writer.
                answer.onFailure(new ResourceNotFoundException(id));
            } else {
                isRunning(task, answer.delegateFailureAndWrap((l, running) -> waitAndVerify(task, running, l)));
            }
        }));
    }

    /**
     * Cancels the local task without checking ownership or waiting for its writer. Use {@link #cancelStream} for the cancel endpoint.
     * The caller is not checked here: this must not be reachable from a REST or transport action that has not checked it, see
     * {@link #authorize}.
     * <p>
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
    public void cancelTask(StreamId streamId, ActionListener<Boolean> listener) {
        final EsqlStreamQueryRequestTask task = findStreamTask(streamId);
        if (task == null) {
            listener.onResponse(false);
            return;
        }
        cancelTask(task, listener);
    }

    void cancelTask(EsqlStreamQueryRequestTask task, ActionListener<Boolean> listener) {
        final ActionListener<Boolean> status = listener.delegateFailureAndWrap((cancelled, running) -> {
            if (running) {
                cancelAndWait(task, cancelled);
            } else {
                cancelled.onResponse(false);
            }
        });
        ActionListener.run(status, l -> isRunning(task, l));
    }

    /**
     * Retains the exact task or metadata used for authorization. Both are absent if a privileged caller finds no task.
     */
    record AuthorizedStream(@Nullable EsqlStreamQueryRequestTask task, @Nullable StreamMetadata metadata) {}

    /**
     * Requires ownership or {@code cancel_task}. Checks stored ownership only when no live task exists. Ownership failures return 404 to
     * avoid revealing the stream. Subsequent status read failures propagate.
     */
    void authorize(StreamId streamId, StreamSearchSecurity security, ActionListener<AuthorizedStream> listener) {
        // A throwing callback would make the privilege lookup invoke it again with false.
        security.currentUserHasCancelTaskPrivilege(privileged -> ActionListener.run(listener, l -> {
            final EsqlStreamQueryRequestTask task = findStreamTask(streamId);
            final String id = streamId.encoded();
            if (privileged) {
                l.onResponse(new AuthorizedStream(task, null));
            } else if (task != null) {
                final Map<String, String> headers = task.originHeaders();
                final boolean owner;
                try {
                    owner = headers != null && security.currentUserHasAccessToStreamWithHeaders(headers);
                } catch (Exception e) {
                    logger.warn(() -> Strings.format("failed to check the owner of the stream task of stream [%s]", id), e);
                    l.onFailure(new ResourceNotFoundException(id));
                    return;
                }
                if (owner) {
                    l.onResponse(new AuthorizedStream(task, null));
                } else {
                    l.onFailure(new ResourceNotFoundException(id));
                }
            } else {
                reader.getStreamMetadata(id, ActionListener.wrap(metadata -> {
                    security.getStreamForDeleteAndCheckAuthentication(id, metadata);
                    l.onResponse(new AuthorizedStream(null, metadata));
                }, e -> {
                    if (ExceptionsHelper.unwrapCause(e) instanceof ResourceNotFoundException == false) {
                        logger.warn(() -> Strings.format("failed to check the owner of the stored stream [%s]", id), e);
                    }
                    l.onFailure(new ResourceNotFoundException(id));
                }));
            }
        }));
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

    /** Missing metadata counts as running; other read failures prevent cancellation. */
    void isRunning(EsqlStreamQueryRequestTask task, ActionListener<Boolean> listener) {
        final String id = task.streamId().encoded();
        reader.getStreamMetadata(
            id,
            ActionListener.wrap(stored -> listener.onResponse(stored.status() == StreamMetadata.Status.RUNNING), e -> {
                if (e instanceof ResourceNotFoundException) {
                    // The stream task is running, only its metadata is not indexed yet: the POST returns the stream id before the
                    // writer has stored it. The stream still has to be cancelled.
                    listener.onResponse(true);
                } else {
                    // The status is unknown, and a stream with a final status must not be cancelled: the caller may retry.
                    logger.warn(() -> Strings.format("failed to read the status of stream [%s] before cancelling it", id), e);
                    listener.onFailure(e);
                }
            })
        );
    }

    /** One deadline covers task removal and writer completion, excluding metadata reads. Transport timeouts propagate unchanged. */
    private void waitAndVerify(EsqlStreamQueryRequestTask task, boolean running, ActionListener<AcknowledgedResponse> listener) {
        final String id = task.streamId().encoded();
        final SubscribableListener<Void> finished = new SubscribableListener<>();
        final Scheduler.Cancellable timer = scheduler.schedule(
            () -> finished.onFailure(
                new ElasticsearchStatusException(
                    "timed out waiting [{}] for stream [{}] to stop, try again",
                    RestStatus.REQUEST_TIMEOUT,
                    CANCEL_TIMEOUT,
                    id
                )
            ),
            CANCEL_TIMEOUT,
            scheduler.generic()
        );
        // A failed writer also completes, so verify the stored status before acknowledging.
        finished.addListener(
            ActionListener.runBefore(
                listener.delegateFailureAndWrap(
                    (answer, ignored) -> reader.getStreamMetadata(id, answer.map(CancelStreamTaskService::acknowledge))
                ),
                timer::cancel
            )
        );
        final ActionListener<Boolean> stopped = finished.delegateFailureAndWrap((done, cancelled) -> {
            // Even after natural completion, wait for pending writes unless the deadline has passed.
            if (finished.isDone() == false) {
                waitForWriter(task, done);
            }
        });
        if (running) {
            ActionListener.run(stopped, l -> cancelAndWait(task, l));
        } else {
            // A realtime GET can see the final status before the write is acknowledged. Wait only for the writer.
            stopped.onResponse(false);
        }
    }

    /** Cancels the running task and its descendants, then waits for task removal. */
    private void cancelAndWait(EsqlStreamQueryRequestTask task, ActionListener<Boolean> listener) {
        final String id = task.streamId().encoded();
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

    /** Resume in the caller's project without copying the writer's response headers. */
    void waitForWriter(EsqlStreamQueryRequestTask task, ActionListener<Void> listener) {
        final SubscribableListener<Void> completion = task.writerCompletion();
        if (completion == null) {
            // After task removal a missing writer can no longer start.
            listener.onResponse(null);
        } else {
            completion.addListener(new ContextPreservingActionListener<>(threadContext.newRestorableContext(false), listener));
        }
    }

    private static AcknowledgedResponse acknowledge(StreamMetadata metadata) {
        return switch (metadata.status()) {
            case COMPLETE, FAILED, CANCELED -> AcknowledgedResponse.TRUE;
            // The writer may still be storing the final status or may have failed to store it.
            case RUNNING -> throw new ElasticsearchStatusException(
                "stream [{}] has no final status yet, try again",
                RestStatus.CONFLICT,
                metadata.streamId()
            );
        };
    }
}
