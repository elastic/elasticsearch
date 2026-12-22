/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.ExecutionMetadata;
import org.elasticsearch.xpack.core.esql.action.EsqlStreamInternalQueryAction;
import org.elasticsearch.xpack.core.esql.action.EsqlStreamInternalQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequestBuilder;
import org.elasticsearch.xpack.esql.action.EsqlStreamListenerAdapter;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequest;
import org.elasticsearch.xpack.esql.plan.QuerySettings;

public class TransportEsqlStreamInternalQueryAction extends TransportAction<EsqlStreamInternalQueryRequest, ActionResponse.Empty> {

    private final TransportService transportService;
    private final Client client;

    @Inject
    public TransportEsqlStreamInternalQueryAction(TransportService transportService, ActionFilters actionFilters, Client client) {
        super(EsqlStreamInternalQueryAction.NAME, actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.transportService = transportService;
        this.client = client;
    }

    @Override
    protected void doExecute(Task task, EsqlStreamInternalQueryRequest request, ActionListener<ActionResponse.Empty> listener) {
        EsqlQueryRequest esqlRequest = EsqlQueryRequest.syncEsqlQueryRequest(request.query());
        esqlRequest.filter(request.filter());
        esqlRequest.params(EsqlQueryRequestBuilder.toQueryParams(request.params()));
        if (request.timeZone() != null) {
            esqlRequest.set(QuerySettings.TIME_ZONE, request.timeZone());
        }
        esqlRequest.allowPartialResults(request.allowPartialResults());
        esqlRequest.includeCCSMetadata(request.executionMetadata() == ExecutionMetadata.CCS_ONLY ? Boolean.TRUE : null);
        esqlRequest.includeExecutionMetadata(request.executionMetadata() == ExecutionMetadata.ALWAYS ? Boolean.TRUE : null);
        if (request.projectRouting() != null) {
            esqlRequest.set(QuerySettings.PROJECT_ROUTING, request.projectRouting());
        }
        EsqlStreamQueryRequest streamRequest = new EsqlStreamQueryRequest(
            esqlRequest,
            new EsqlStreamListenerAdapter(request.streamListener()),
            false,
            true
        );
        streamRequest.setParentTask(transportService.getLocalNode().getId(), task.getId());
        client.execute(EsqlStreamQueryAction.INSTANCE, streamRequest, listener.map(ignored -> ActionResponse.Empty.INSTANCE));
    }
}
