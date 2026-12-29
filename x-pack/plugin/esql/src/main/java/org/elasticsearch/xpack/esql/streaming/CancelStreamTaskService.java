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
import java.util.function.Supplier;

import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;

/**
 * Cancels a stream task that is still running on this node, for both cancellation and deletion. The stream task is the
 * task of {@code POST /_query/stream}: it runs the query and stores its results into {@code .esql-stream-results}.
 * <p>
 * The task is found by the whole stream id, only in the project of the request (the task manager serves every project of the node), and
 * is cancelled only if the stored status of the stream is {@code RUNNING}. A stream whose metadata is not indexed yet counts as running:
 * the POST returns the stream id before the writer has indexed it.
 * <p>
 * Only the writer knows how many pages it stored, so only it can finalize the stream. The task can end before the writer stores
 * {@code CANCELED}. {@link #cancelStream} verifies the final status without deleting pages. {@link DeleteStreamResultsService}
 * shares authorization and task cancellation but applies its own writer timeout and deletion policy.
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

    /**
     * @param taskManager     finds and cancels the stream task. A stream of another node has no task here
     * @param client          the stored metadata is read with it, with the ESQL origin. It is not scoped to a project: the context of the
     *                        request carries the project already, and the resolver refuses to enter a project twice
     * @param projectResolver gives the project of the request, to compare it with the project of the stream task
     */
    public CancelStreamTaskService(TaskManager taskManager, Client client, ProjectResolver projectResolver) {
        this(taskManager, client, projectResolver, client.threadPool());
    }

    CancelStreamTaskService(TaskManager taskManager, Client client, ProjectResolver projectResolver, ThreadPool scheduler) {
        this.taskManager = Objects.requireNonNull(taskManager);
        this.reader = new SystemIndexStreamReader(new OriginSettingClient(client, ESQL_ORIGIN));
        this.threadContext = client.threadPool().getThreadContext();
        this.projectResolver = Objects.requireNonNull(projectResolver);
        this.scheduler = scheduler;
    }

    /**
     * Stop a stored stream without deleting its pages. Run on the node named by the stream id, or on the receiving node if that
     * node left. Expiry hides a stored result, but the owner must still be able to stop a live query that outlives its keep-alive.
     * Acknowledgement means we observed a final status, not necessarily that cancellation beat natural completion.
     */
    public void cancelStream(StreamId streamId, StreamSearchSecurity security, ActionListener<AcknowledgedResponse> listener) {
        final String id = streamId.encoded();
        authorize(streamId, security, listener.delegateFailureAndWrap((answer, authorized) -> {
            final EsqlStreamQueryRequestTask task = authorized.task();
            if (task == null) {
                final ActionListener<StreamMetadata> stored = answer.map(metadata -> {
                    if (metadata.expiration() != null && metadata.expiration().toEpochMilli() < System.currentTimeMillis()) {
                        throw new ResourceNotFoundException(id);
                    }
                    return acknowledge(metadata);
                });
                if (authorized.metadata() == null) {
                    // A privileged caller skipped the stored owner check, not the check for expiry and a final status.
                    reader.getStreamMetadata(id, stored);
                } else {
                    stored.onResponse(authorized.metadata());
                }
            } else if (task.writerCompletion() == null) {
                // Even store:none has an internal id. A stored stream attaches its writer before publishing the id.
                answer.onFailure(new ResourceNotFoundException(id));
            } else {
                isRunning(task, answer.delegateFailureAndWrap((l, running) -> waitAndVerify(task, running, l)));
            }
        }));
    }

    private void waitAndVerify(EsqlStreamQueryRequestTask task, boolean running, ActionListener<AcknowledgedResponse> listener) {
        final String id = task.streamId().encoded();
        // One deadline for task removal AND writer completion. Use a distinct timeout failure: a transport failure during
        // cancellation, even a transport timeout, must reach the caller unchanged.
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
        // A writer failure also completes writerCompletion. Verify the result, outside the deadline, before acknowledging.
        finished.addListener(
            ActionListener.runBefore(
                listener.delegateFailureAndWrap(
                    (answer, ignored) -> reader.getStreamMetadata(id, answer.map(CancelStreamTaskService::acknowledge))
                ),
                timer::cancel
            )
        );
        final ActionListener<Boolean> stopped = finished.delegateFailureAndWrap((done, cancelled) -> {
            // Even a naturally completed query can still have a pending write.
            if (finished.isDone() == false) {
                waitForWriter(task, done);
            }
        });
        if (running) {
            ActionListener.run(stopped, l -> cancelAndWait(task, l));
        } else {
            // A realtime GET can see the final status before the update is acknowledged. Wait for the writer, but don't
            // signal the task or wait for it to unregister: we acknowledge the stored result, not task removal.
            stopped.onResponse(false);
        }
    }

    private static AcknowledgedResponse acknowledge(StreamMetadata metadata) {
        return switch (metadata.status()) {
            case COMPLETE, FAILED, CANCELED -> AcknowledgedResponse.TRUE;
            case RUNNING -> throw new ElasticsearchStatusException(
                "stream [{}] has no final status yet, try again",
                RestStatus.CONFLICT,
                metadata.streamId()
            );
        };
    }

    /**
     * Keep the exact task we authorized across asynchronous reads. If there was no task, reuse the metadata read to check ownership.
     * Both are absent only for a privileged caller with no task: DELETE can go straight to the deleter in that case.
     */
    record AuthorizedStream(@Nullable EsqlStreamQueryRequestTask task, @Nullable StreamMetadata metadata) {}

    /**
     * Only the creator or a caller with cancel_task may stop a stream. The task carries the owner before the first write. Expiry
     * affects access to the stored result, not the right to stop a live task, so callers check expiry on the no-task path.
     * A failed metadata read during the ownership check returns 404 to avoid disclosing the stream. Once authorized by
     * the live task's headers or by cancel_task, the caller receives status read failures unchanged.
     */
    void authorize(StreamId streamId, StreamSearchSecurity security, ActionListener<AuthorizedStream> listener) {
        // The privilege lookup calls the consumer again with false if it throws. Complete the listener once instead.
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

    /**
     * Low-level task cancellation only: does not authorize the caller or wait for the writer. Use {@link #cancelStream} for the POST.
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

    /** Check before starting the cancellation deadline. Only an actual missing stream counts as a pending first write. */
    void isRunning(EsqlStreamQueryRequestTask task, ActionListener<Boolean> listener) {
        final String id = task.streamId().encoded();
        reader.getStreamMetadata(
            id,
            ActionListener.wrap(stored -> listener.onResponse(stored.status() == StreamMetadata.Status.RUNNING), e -> {
                if (e instanceof ResourceNotFoundException) {
                    // The POST returns the stream id before the writer has stored it. The stream still has to be cancelled.
                    listener.onResponse(true);
                } else {
                    // The status is unknown, and a stream with a final status must not be cancelled: the caller may retry.
                    logger.warn(() -> Strings.format("failed to read the status of stream [%s] before cancelling it", id), e);
                    listener.onFailure(e);
                }
            })
        );
    }

    /** Only for an authorized task whose stream passed the running check. */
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

    /** The writer completes in the context of the POST. Resume in the caller's project, without the POST's warnings. */
    void waitForWriter(EsqlStreamQueryRequestTask task, ActionListener<Void> listener) {
        final SubscribableListener<Void> completion = task.writerCompletion();
        if (completion == null) {
            // After task removal a missing writer can no longer start.
            listener.onResponse(null);
        } else {
            completion.addListener(new ContextPreservingActionListener<>(threadContext.newRestorableContext(false), listener));
        }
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
