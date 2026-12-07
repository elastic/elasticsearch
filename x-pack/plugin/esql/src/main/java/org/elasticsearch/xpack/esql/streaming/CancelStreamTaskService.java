/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;

import java.util.Objects;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;

/**
 * Cancels the stream task of a stream that is still running on this node and marks the stored stream as cancelled, the first step of
 * deleting a stream, as the async delete first cancels the task of an async search. The stream task is the task of
 * {@code POST /_query/stream}: it runs the query and stores its results into {@code .esql-stream-results}.
 * <p>
 * The steps:
 * <ol>
 * <li>The stream task is found by the whole stream id. The task manager serves every project of the node, so only a stream task of the
 * project of the request is found.
 * <li>The task is cancelled only if the stream is {@code RUNNING}. A stream whose metadata is not stored yet counts as running, because
 * the response returns the stream id before the writer has indexed the metadata.
 * <li>The service waits until the task has ended: cancelling only asks it to stop.
 * <li>The metadata is read again, and if the stream is still {@code RUNNING} it is replaced by the same metadata with the status
 * {@code CANCELED}. A final status that the writer stored in the meantime is kept. Nothing is marked when no metadata is stored: the
 * writer stores it, with its final status. The stream then has a final status, which {@link SystemIndexStreamDeleter} needs: it refuses
 * to delete a stream that is still {@code RUNNING}.
 * </ol>
 * A final status does not tell that the writer has finished. The writer is cancelled with the stream task, but it indexes asynchronously,
 * so it may still have writes in flight: the pages it accepted before the cancel (it adds no new ones), and its own final status, an
 * index request that replaces whatever is stored, the status marked here included. Nothing in the index says that these writes are done.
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
    private final Client client;
    private final ProjectResolver projectResolver;

    /**
     * @param taskManager     finds and cancels the stream task. A stream of another node has no task here
     * @param client          reads and marks the stored metadata of the stream, with the ESQL origin
     * @param projectResolver gives the project of the request, to compare it with the project of the stream task
     */
    public CancelStreamTaskService(TaskManager taskManager, Client client, ProjectResolver projectResolver) {
        this.taskManager = Objects.requireNonNull(taskManager);
        this.client = Objects.requireNonNull(client);
        this.projectResolver = Objects.requireNonNull(projectResolver);
    }

    /**
     * Runs the steps of the class comment. The task has ended when it is no longer registered with the task manager. The service also
     * waits for a task that something else has already cancelled, such as the tasks API or the closed connection of the POST: that task
     * may not have stopped yet either.
     * <p>
     * The listener gets {@code true} when the stream task was cancelled and has ended. It gets {@code false} when nothing was cancelled:
     * the stream has no stream task on this node in the project of the request (it ended, or its node has left the cluster or restarted),
     * or it has a final status already. A failure to cancel, or to write the metadata, is passed on and logged; the task has been
     * cancelled in the second case.
     * <p>
     * A status that cannot be read counts as {@code RUNNING}, and the task is cancelled. If the read that follows to mark the stream
     * fails too, its failure is passed on and nothing is marked.
     */
    public void cancel(StreamId streamId, ActionListener<Boolean> listener) {
        final String id = streamId.encoded();
        // The request runs in a project already: its context carries the project header, which this client keeps. A client of the project
        // of the descriptor would enter the project scope a second time, which the resolver refuses.
        final Client storeClient = new OriginSettingClient(client, ESQL_ORIGIN);
        final ProjectId requestProject = projectResolver.supportsMultipleProjects() ? projectResolver.getProjectId() : null;
        final EsqlStreamQueryRequestTask task = findStreamTask(streamId, requestProject);
        if (task == null) {
            listener.onResponse(false);
            return;
        }
        new SystemIndexStreamReader(storeClient).findVersionedStreamMetadata(id, ActionListener.wrap(stored -> {
            if (stored != null && stored.metadata().status() != StreamMetadata.Status.RUNNING) {
                listener.onResponse(false);
            } else {
                cancelAndMark(task, storeClient, id, listener);
            }
        }, e -> {
            logger.debug(() -> Strings.format("failed to read the status of stream [%s] before cancelling it", id), e);
            cancelAndMark(task, storeClient, id, listener);
        }));
    }

    private void cancelAndMark(EsqlStreamQueryRequestTask task, Client storeClient, String id, ActionListener<Boolean> listener) {
        // The task manager completes this listener in the context of the caller, but with the response headers of the thread that ended
        // the task added, such as the warnings of the POST. They are not for the caller: its context is restored without them.
        final Supplier<ThreadContext.StoredContext> contextOfTheCaller = client.threadPool().getThreadContext().newRestorableContext(false);
        taskManager.cancelTaskAndDescendants(
            task,
            CANCEL_REASON,
            true,
            new ContextPreservingActionListener<>(
                contextOfTheCaller,
                ActionListener.wrap(ignored -> markCanceled(storeClient, id, listener), e -> {
                    logger.warn(() -> Strings.format("failed to cancel the stream task of stream [%s]", id), e);
                    listener.onFailure(e);
                })
            )
        );
    }

    /**
     * Replaces the metadata of the stream by the same metadata with the status {@code CANCELED} if it is still {@code RUNNING}, and
     * completes the listener with {@code true}, also when nothing was marked because there is a final status already, or no metadata.
     * <p>
     * The replace is conditional on the document being the version that was read, which Elasticsearch identifies by two numbers of the
     * document: its sequence number ({@code _seq_no}) and its primary term ({@code _primary_term}). The sequence number is not the page
     * sequence of the stream ({@code seq}, which is -1 for the metadata and 0, 1, 2... for the pages): the primary shard assigns it again
     * on every write of the document, so it changes when the writer rewrites the metadata. The primary term counts the primaries the shard
     * has had: it grows each time a replica is promoted to primary. A sequence number is unique only within one primary term, because
     * after a failover the new primary may assign the same number to another write. Together the two tell an exact version of the document.
     */
    private void markCanceled(Client storeClient, String id, ActionListener<Boolean> listener) {
        ActionListener<Boolean> logged = listener.delegateResponse((l, e) -> {
            logger.warn(() -> Strings.format("failed to mark the stream [%s] as cancelled", id), e);
            l.onFailure(e);
        });
        new SystemIndexStreamReader(storeClient).findVersionedStreamMetadata(id, logged.delegateFailureAndWrap((l, stored) -> {
            if (stored == null || stored.metadata().status() != StreamMetadata.Status.RUNNING) {
                l.onResponse(true);
                return;
            }
            final IndexRequest replace = StreamMetadataDocument.indexRequest(stored.metadata().canceled())
                .setIfSeqNo(stored.seqNo())
                .setIfPrimaryTerm(stored.primaryTerm())
                // as the writer does for a final status: searches read the stream too, and the index is not refreshed on a schedule
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            storeClient.index(replace, ActionListener.wrap(ignored -> l.onResponse(true), e -> {
                // the writer stored its final status after the read: that is the status of the stream
                if (ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException) {
                    l.onResponse(true);
                } else {
                    l.onFailure(e);
                }
            }));
        }));
    }

    @Nullable
    private EsqlStreamQueryRequestTask findStreamTask(StreamId streamId, @Nullable ProjectId requestProject) {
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
