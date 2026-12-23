/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.streaming.StreamId;

import java.io.IOException;
import java.util.Map;

/**
 * A local-only wrapper around {@link EsqlQueryRequest} that carries an
 * {@link EsqlStreamListener} for the streaming endpoint.
 *
 * The listener is started once analysis is complete and compute is about to start, delivering
 * the schema and pages to the REST layer before the transport action's own response arrives.
 * This keeps the transport task alive until the stream ends, so task cancellation works correctly, as does
 * {@link org.elasticsearch.rest.action.RestCancellableNodeClient}, which cancels the query on a disconnect with
 * {@code store: none}. With the other modes see {@link RestEsqlStreamQueryAction}.
 */
public class EsqlStreamQueryRequest extends EsqlQueryRequest {

    private final StreamListenerSubscriber streamSubscriber;
    private final boolean dropNullColumns;
    private final boolean unlimitedResults;

    public EsqlStreamQueryRequest(EsqlQueryRequest source, EsqlStreamListener streamListener, boolean dropNullColumns) {
        this(source, streamListener, dropNullColumns, false);
    }

    public EsqlStreamQueryRequest(
        EsqlQueryRequest source,
        EsqlStreamListener streamListener,
        boolean dropNullColumns,
        boolean unlimitedResults
    ) {
        super(source);
        this.streamSubscriber = new StreamListenerSubscriber(streamListener);
        this.dropNullColumns = dropNullColumns;
        this.unlimitedResults = unlimitedResults;
    }

    public StreamListenerSubscriber streamSubscriber() {
        return streamSubscriber;
    }

    public boolean dropNullColumns() {
        return dropNullColumns;
    }

    /**
     * Whether the query runs without an implicit {@code LIMIT}, because the rows go to the client as they are produced.
     * A REST stream with {@code store} {@code none} is then bounded by its {@code max_rows} and {@code max_bytes}.
     * An internal stream is bounded only by the {@code LIMIT} of the query and by the demand and cancellation of its listener.
     */
    @Override
    public boolean unlimitedResults() {
        return unlimitedResults;
    }

    @Override
    public final void writeTo(StreamOutput out) throws IOException {
        TransportAction.localOnly();
    }

    /**
     * Creates the task of the stream query, which holds the id of the stream it runs. The id is made here, from the id of the task,
     * as the execution id of an async query is made when its task is created.
     */
    @Override
    public Task createTask(TaskId taskId, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
        return new EsqlStreamQueryRequestTask(
            queryDescription(),
            taskId.getId(),
            type,
            action,
            parentTaskId,
            headers,
            newTaskStatus(taskId),
            StreamId.newStreamId(taskId)
        );
    }
}
