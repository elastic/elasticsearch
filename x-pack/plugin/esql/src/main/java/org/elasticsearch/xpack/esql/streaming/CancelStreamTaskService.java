/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;

import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;

/**
 * Cancels the stream task of a stream that is still running on this node and marks the stored stream as cancelled, the first step of
 * deleting a stream, as the async delete first cancels the task of an async search. The stream task is the task of
 * {@code POST /_query/stream}: it runs the query and stores its results into {@code .esql-stream-results}.
 * <p>
 * The caller is checked first, as in the async delete: with the {@code cancel_task} privilege, or as the owner. The owner is the user who
 * sent the POST: it is read from the stream task, or from the stored metadata when no stream task is running here. Any other caller gets
 * a not found, whether or not the stream exists, so an answer of {@code false} is given to those who are allowed to know it.
 * <p>
 * The steps:
 * <ol>
 * <li>The task is cancelled only if the stream is {@code RUNNING}. A stream whose metadata is not stored yet counts as running, because
 * the response returns the stream id before the writer has indexed the metadata.
 * <li>The service waits until the task has ended: cancelling only asks it to stop.
 * <li>The metadata is read again, and if the stream is still {@code RUNNING} it is replaced by the same metadata with the status
 * {@code CANCELED}, only if the document still has the sequence number and primary term that were read. A final status that the writer
 * stored in the meantime is kept. Nothing is marked when no metadata is stored: the writer stores it, with its final status. The stream
 * then has a final status, which {@link SystemIndexStreamDeleter} needs: it refuses to delete a stream that is still {@code RUNNING}.
 * </ol>
 * A final status does not tell that the writer has finished. The writer is cancelled with the stream task, but it indexes asynchronously,
 * so it may still have writes in flight: the pages it accepted before the cancel (it adds no new ones), and its own final status, an
 * index request that replaces whatever is stored, the status marked here included. Nothing in the index says that these writes are done.
 */
public class CancelStreamTaskService {

    private static final Logger logger = LogManager.getLogger(CancelStreamTaskService.class);

    private static final String CANCEL_REASON = "cancelled by user";

    private final StreamSearchSecurity security;
    private final TaskManager taskManager;
    private final Client client;
    private final ProjectResolver projectResolver;

    /**
     * @param security    checks the caller: the owner of the stream task, or a user with the {@code cancel_task} privilege
     * @param taskManager the task manager of this node, which finds and cancels the stream task. A stream of another node has no task here
     * @param client      the client of the node. Each call reads and marks the metadata of the stream with it, with the ESQL origin. It
     *                    runs in the project of the request, whose context carries the project header, so it is not made a project client
     * @param projectResolver gives the project of the caller, to compare it with the project of the stream task: the task manager
     *                    serves every project of the node, so a stream task of another project is not found, as for the task API
     */
    public CancelStreamTaskService(StreamSearchSecurity security, TaskManager taskManager, Client client, ProjectResolver projectResolver) {
        this.security = Objects.requireNonNull(security);
        this.taskManager = Objects.requireNonNull(taskManager);
        this.client = Objects.requireNonNull(client);
        this.projectResolver = Objects.requireNonNull(projectResolver);
    }

    /**
     * Cancels the stream task of the stream if the stream is {@code RUNNING}, waits until the task has ended and marks the stored stream as
     * cancelled, see the class comment. The task has ended when it is no longer registered with the task manager. The wait also happens
     * if something else has already cancelled the task, such as the tasks API or the closed connection of the POST: that task may not have
     * stopped yet either.
     * <p>
     * The listener gets {@code true} when the stream task was cancelled and has ended. It gets {@code false} when nothing was cancelled:
     * the stream has no stream task on this node (it ended, or its node has left the cluster or restarted), or it has a final status
     * already. {@code false} is given only to a caller with the {@code cancel_task} privilege or the owner of the stream. Any other caller
     * gets a {@link ResourceNotFoundException} with the id as its message, also for a stream that is not stored. For a stream that has no
     * stream task here, the owner is read from the stored metadata, and a failure to read it is logged and answered with the same not
     * found. A stream task of another project is not found. A failure to cancel, or to write the metadata, is passed on and logged; the
     * task has been cancelled in the second case.
     * <p>
     * A status that cannot be read counts as {@code RUNNING}, and the task is cancelled. The metadata is read again to mark the stream, and
     * if that read fails too, its failure is passed on and nothing is marked.
     */
    public void cancel(StreamId streamId, ActionListener<Boolean> listener) {
        final String id = streamId.encoded();
        // The request runs in a project already: its context carries the project header, which this client keeps. A client of the project
        // of the descriptor would enter the project scope a second time, which the resolver refuses.
        final Client storeClient = new OriginSettingClient(client, ESQL_ORIGIN);
        // resolved before the asynchronous privilege lookup: the project comes from the context of the request
        final ProjectId requestProject = projectResolver.supportsMultipleProjects() ? projectResolver.getProjectId() : null;
        security.currentUserHasCancelTaskPrivilege(hasCancelTaskPrivilege -> {
            final EsqlStreamQueryRequestTask task = findStreamTask(streamId, requestProject);
            if (task == null) {
                if (hasCancelTaskPrivilege) {
                    listener.onResponse(false);
                } else {
                    checkStoredStreamOwner(storeClient, id, listener);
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
            readStoredMetadata(storeClient, id, ActionListener.wrap(stored -> {
                if (stored != null && stored.metadata().status() != StreamMetadata.Status.RUNNING) {
                    listener.onResponse(false);
                } else {
                    cancelAndMark(task, storeClient, id, listener);
                }
            }, e -> {
                logger.debug(() -> Strings.format("failed to read the status of stream [%s] before cancelling it", id), e);
                cancelAndMark(task, storeClient, id, listener);
            }));
        });
    }

    /**
     * Completes with {@code false}, as there is no stream task to cancel, if the current user owns the stored stream. The owner of a stream
     * that is not stored is nobody, so that stream is not found, as it is for the async delete of a result that is not stored.
     */
    private void checkStoredStreamOwner(Client storeClient, String id, ActionListener<Boolean> listener) {
        readStoredMetadata(storeClient, id, ActionListener.wrap(stored -> {
            security.getStreamForDeleteAndCheckAuthentication(id, stored == null ? null : stored.metadata());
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

    private void cancelAndMark(EsqlStreamQueryRequestTask task, Client storeClient, String id, ActionListener<Boolean> listener) {
        taskManager.cancelTaskAndDescendants(
            task,
            CANCEL_REASON,
            true,
            ActionListener.wrap(ignored -> markCanceled(storeClient, id, listener), e -> {
                logger.warn(() -> Strings.format("failed to cancel the stream task of stream [%s]", id), e);
                listener.onFailure(e);
            })
        );
    }

    /**
     * Replaces the metadata of the stream by the same metadata with the status {@code CANCELED} if it is still {@code RUNNING}, and
     * completes the listener with {@code true}, also when nothing was marked because the stream has a final status already, or none is
     * stored yet.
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
        readStoredMetadata(storeClient, id, logged.delegateFailureAndWrap((l, stored) -> {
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

    /** The metadata document of a stream as it was read, with the sequence number and primary term that tell whether it has changed. */
    private record StoredMetadata(StreamMetadata metadata, long seqNo, long primaryTerm) {}

    private void readStoredMetadata(Client storeClient, String id, ActionListener<StoredMetadata> listener) {
        storeClient.prepareGet(INDEX, id).setRouting(id).execute(ActionListener.wrap(get -> {
            // a document that cannot be parsed fails the read, as an unreadable one does
            listener.onResponse(
                get.isExists()
                    ? new StoredMetadata(StreamMetadataDocument.fromSource(get.getSourceAsMap()), get.getSeqNo(), get.getPrimaryTerm())
                    : null
            );
        }, e -> {
            if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                listener.onResponse(null);
            } else {
                listener.onFailure(e);
            }
        }));
    }

    @Nullable
    private EsqlStreamQueryRequestTask findStreamTask(StreamId streamId, @Nullable ProjectId requestProject) {
        Task task = taskManager.getTask(streamId.taskId().getId());
        if (task instanceof EsqlStreamQueryRequestTask streamTask && streamTask.streamId().equals(streamId)) {
            // The task manager is node-wide: a stream task of another project is not found, whatever privilege the caller has there. As
            // in the tasks API, a task that has no project header belongs to the default project.
            String taskProject = streamTask.getProjectId();
            if (requestProject == null || requestProject.equals(taskProject == null ? ProjectId.DEFAULT : ProjectId.fromId(taskProject))) {
                return streamTask;
            }
        }
        return null;
    }
}
