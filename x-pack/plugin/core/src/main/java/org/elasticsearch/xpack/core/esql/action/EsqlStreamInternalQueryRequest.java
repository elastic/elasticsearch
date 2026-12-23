/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.esql.action;

import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.CompositeIndicesRequest;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.ExecutionMetadata;

import java.io.IOException;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class EsqlStreamInternalQueryRequest extends ActionRequest implements CompositeIndicesRequest {

    private final String query;
    private final QueryBuilder filter;
    private final List<EsqlQueryParam> params;
    private final ZoneId timeZone;
    private final boolean allowPartialResults;
    private final ExecutionMetadata executionMetadata;
    private final String projectRouting;
    private final EsqlStreamResponseListener streamListener;

    public EsqlStreamInternalQueryRequest(
        String query,
        @Nullable QueryBuilder filter,
        List<EsqlQueryParam> params,
        @Nullable ZoneId timeZone,
        boolean allowPartialResults,
        ExecutionMetadata executionMetadata,
        @Nullable String projectRouting,
        EsqlStreamResponseListener streamListener
    ) {
        this.query = Objects.requireNonNull(query, "query");
        this.filter = filter;
        this.params = Objects.requireNonNull(params, "params");
        this.timeZone = timeZone;
        this.allowPartialResults = allowPartialResults;
        this.executionMetadata = Objects.requireNonNull(executionMetadata, "executionMetadata");
        this.projectRouting = projectRouting;
        this.streamListener = Objects.requireNonNull(streamListener, "streamListener");
    }

    public String query() {
        return query;
    }

    @Nullable
    public QueryBuilder filter() {
        return filter;
    }

    public List<EsqlQueryParam> params() {
        return params;
    }

    @Nullable
    public ZoneId timeZone() {
        return timeZone;
    }

    public boolean allowPartialResults() {
        return allowPartialResults;
    }

    public ExecutionMetadata executionMetadata() {
        return executionMetadata;
    }

    @Nullable
    public String projectRouting() {
        return projectRouting;
    }

    public EsqlStreamResponseListener streamListener() {
        return streamListener;
    }

    @Override
    public ActionRequestValidationException validate() {
        return null;
    }

    @Override
    public Task createTask(TaskId taskId, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
        return new CancellableTask(taskId.getId(), type, action, query, parentTaskId, headers);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        TransportAction.localOnly();
    }
}
