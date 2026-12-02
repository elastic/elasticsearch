/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.logging.activity.QueryCaptureContextBuilder;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.session.Result;

import java.util.function.Supplier;

/**
 * {@link QueryCaptureContextBuilder} for streaming ES|QL queries ({@code POST /_query/stream}).
 * Because the response type is {@link ActionResponse.Empty} and carries no query data, this builder
 * holds the collaborators it needs: {@link EsqlExecutionInfo}, {@link PageStreamPublisher}, and a
 * {@link Supplier} of the final {@link Result} populated once the query completes.
 */
public class EsqlStreamCaptureContextBuilder extends QueryCaptureContextBuilder<
    EsqlCaptureContext,
    EsqlQueryRequest,
    ActionResponse.Empty> {

    private final EsqlExecutionInfo executionInfo;
    private final PageStreamPublisher publisher;
    private final Supplier<Result> resultSupplier;

    public EsqlStreamCaptureContextBuilder(
        Task task,
        EsqlQueryRequest request,
        EsqlExecutionInfo executionInfo,
        PageStreamPublisher publisher,
        Supplier<Result> resultSupplier
    ) {
        super(task, request);
        this.executionInfo = executionInfo;
        this.publisher = publisher;
        this.resultSupplier = resultSupplier;
    }

    @Override
    public EsqlCaptureContext build(ActionResponse.Empty empty) {
        long tookInNanos = executionInfo.overallTook() != null ? executionInfo.overallTook().nanos() : elapsed();
        Result result = resultSupplier.get();
        if (result == null) {
            return new EsqlCaptureContext(task, request, tookInNanos);
        }
        return new EsqlStreamCaptureContext(task, request, tookInNanos, executionInfo, publisher, result);
    }

    @Override
    public EsqlCaptureContext build(Exception e) {
        // what metering is given for the failure, see TransportEsqlStreamQueryAction.workDoneBeforeFailure
        Result result = resultSupplier.get();
        DriverCompletionInfo work = result != null ? result.completionInfo() : executionInfo.failedWork();
        return new EsqlCaptureContext(task, request, elapsed(), e, executionInfo, work);
    }
}
