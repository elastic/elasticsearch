/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.streaming.StreamId;

import java.io.IOException;
import java.util.Map;
import java.util.function.Consumer;

/**
 * A local-only wrapper around {@link EsqlQueryRequest} that carries a
 * {@link EsqlStreamQueryAction.ResultStream} listener for the streaming endpoint.
 *
 * The listener is called once analysis is complete and compute is about to start, delivering
 * the schema and publisher to the REST layer before the transport action's own response arrives.
 * This keeps the transport task alive for the full duration of compute, so task cancellation works correctly, as does
 * {@link org.elasticsearch.rest.action.RestCancellableNodeClient}, which cancels the query on a disconnect with
 * {@code store: none}. With the other modes see {@link RestEsqlStreamQueryAction}.
 */
public class EsqlStreamQueryRequest extends EsqlQueryRequest {

    private final ActionListener<EsqlStreamQueryAction.ResultStream> resultStreamListener;
    private final boolean dropNullColumns;
    private final boolean unlimitedResults;
    private final Consumer<PageStreamPublisher.StreamFooter> preHeaderFailureFooterConsumer;

    EsqlStreamQueryRequest(
        EsqlQueryRequest source,
        ActionListener<EsqlStreamQueryAction.ResultStream> resultStreamListener,
        boolean dropNullColumns
    ) {
        this(source, resultStreamListener, dropNullColumns, false, footer -> {});
    }

    EsqlStreamQueryRequest(
        EsqlQueryRequest source,
        ActionListener<EsqlStreamQueryAction.ResultStream> resultStreamListener,
        boolean dropNullColumns,
        Consumer<PageStreamPublisher.StreamFooter> preHeaderFailureFooterConsumer
    ) {
        this(source, resultStreamListener, dropNullColumns, false, preHeaderFailureFooterConsumer);
    }

    EsqlStreamQueryRequest(
        EsqlQueryRequest source,
        ActionListener<EsqlStreamQueryAction.ResultStream> resultStreamListener,
        boolean dropNullColumns,
        boolean unlimitedResults,
        Consumer<PageStreamPublisher.StreamFooter> preHeaderFailureFooterConsumer
    ) {
        super(source);
        this.resultStreamListener = resultStreamListener;
        this.dropNullColumns = dropNullColumns;
        this.unlimitedResults = unlimitedResults;
        this.preHeaderFailureFooterConsumer = preHeaderFailureFooterConsumer;
    }

    public ActionListener<EsqlStreamQueryAction.ResultStream> resultStreamListener() {
        return resultStreamListener;
    }

    public Consumer<PageStreamPublisher.StreamFooter> preHeaderFailureFooterConsumer() {
        return preHeaderFailureFooterConsumer;
    }

    public boolean dropNullColumns() {
        return dropNullColumns;
    }

    /**
     * Whether the stream keeps no pages ({@code store} {@code none}), so the rows go to the client as they are produced and the
     * stream's own {@code max_rows} and {@code max_bytes} are the only bounds on them.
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
