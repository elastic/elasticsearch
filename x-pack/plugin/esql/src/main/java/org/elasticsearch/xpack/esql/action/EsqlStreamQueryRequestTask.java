/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.plugin.EsqlQueryStatus;
import org.elasticsearch.xpack.esql.streaming.StreamId;

import java.util.Map;
import java.util.Objects;

/**
 * The task of a stream query, {@code POST /_query/stream}. It is the one task of the query. It also knows which stream it runs and who
 * started it, the way the task of an async query knows its execution id and its origin headers ({@code StoredAsyncTask}).
 * <p>
 * A delete or cancel of a stream needs both. It finds the task from the {@link TaskId} in the stream id, and that names a node and a task
 * number only: task numbers start again when a node restarts, so the task with that number may run another stream. The {@link #streamId()}
 * tells them apart. And a stream whose metadata is not stored yet has no stored owner, so the delete or cancel checks the caller against
 * the {@link #originHeaders()} of the task.
 */
public class EsqlStreamQueryRequestTask extends CancellableTask {

    private final Status status;
    private final StreamId streamId;
    private volatile Map<String, String> originHeaders;
    private volatile SubscribableListener<Void> writerCompletion;

    /**
     * @param query        the query, which is the description of the task
     * @param id           the number of the task on this node
     * @param type         how the request arrived, as the tasks API shows it
     * @param action       the name of the action the task runs, which is the one of the stream POST
     * @param parentTaskId the task that started this one, or {@link TaskId#EMPTY_TASK_ID}
     * @param headers      the request headers that are kept on a task, such as the opaque id. They do not hold the
     *                     authentication: the owner is in {@link #originHeaders()}
     * @param status       what the tasks API shows for this task. It holds an {@code AsyncExecutionId}, as the status of every ES|QL
     *                     query does, also of one that is not async: it is the query id that {@code GET /_query/queries} returns and
     *                     that {@code GET /_query/queries/{id}} takes. It names no document and it is not the stream id, which is
     *                     a second id of the same task
     * @param streamId     the id of the stream this query runs, whose task id names this task
     */
    public EsqlStreamQueryRequestTask(
        String query,
        long id,
        String type,
        String action,
        TaskId parentTaskId,
        Map<String, String> headers,
        EsqlQueryStatus status,
        StreamId streamId
    ) {
        super(id, type, action, query, parentTaskId, headers);
        this.status = status;
        this.streamId = Objects.requireNonNull(streamId);
    }

    /**
     * The id of the stream this query runs. It is the id the stream is stored under, if it is stored, and the id the response returns.
     * Every stream query has one, also a query whose stream is not stored.
     */
    public StreamId streamId() {
        return streamId;
    }

    /**
     * The security headers of the user who started the query, or {@code null} for the short time between the creation of the task and the
     * start of the action, which sets them. They are empty when security is off.
     */
    @Nullable
    public Map<String, String> originHeaders() {
        return originHeaders;
    }

    /**
     * Sets the security headers of the user who started the query. The task is created without them, because the request that creates it
     * has no access to the thread context they are read from.
     */
    public void setOriginHeaders(Map<String, String> originHeaders) {
        assert this.originHeaders == null : "the origin headers of a stream query are set once";
        this.originHeaders = Map.copyOf(originHeaders);
    }

    @Override
    public Status getStatus() {
        return status;
    }

    /**
     * The completion of the writer that stores this stream: it completes once the writer writes nothing more, because it has written its
     * final status and every copy, primary or replica, has it, or because it has failed. It does not say which: what is stored tells.
     * It is {@code null} when no writer was started: the stream stores nothing, or it has not started, or it ended before it started.
     * <p>
     * This task ends before its writer does, so a delete of the stored stream waits for this. A writer can only start while this task
     * runs, so once the task has ended, {@code null} means that nothing will be written.
     */
    @Nullable
    public SubscribableListener<Void> writerCompletion() {
        return writerCompletion;
    }

    /**
     * Called when the writer that stores this stream is created.
     *
     * @param writerCompletion completes when the writer has finished or failed, see {@link #writerCompletion()}
     */
    public void writerStarted(SubscribableListener<Void> writerCompletion) {
        assert this.writerCompletion == null : "a stream has one writer";
        this.writerCompletion = Objects.requireNonNull(writerCompletion);
    }
}
