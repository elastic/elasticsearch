/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.AI_INDEX_ID_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.scopeFilter;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

public class TransportMemoryExistsAction extends HandledTransportAction<MemoryExistsAction.Request, MemoryExistsAction.Response> {

    private final Client client;

    @Inject
    public TransportMemoryExistsAction(TransportService transportService, ActionFilters actionFilters, Client client) {
        super(
            MemoryExistsAction.NAME,
            transportService,
            actionFilters,
            MemoryExistsAction.Request::new,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
    }

    @Override
    protected void doExecute(Task task, MemoryExistsAction.Request request, ActionListener<MemoryExistsAction.Response> listener) {
        SearchRequest searchRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        )
            .allowPartialSearchResults(false)
            .source(
                new SearchSourceBuilder().query(
                    scopeFilter(request.space(), request.userId()).filter(QueryBuilders.termQuery(AI_INDEX_ID_FIELD, request.aiIndexId()))
                ).size(0).terminateAfter(1).trackTotalHitsUpTo(1)
            );
        client.search(
            searchRequest,
            listener.map(response -> new MemoryExistsAction.Response(response.getHits().getTotalHits().value() > 0))
        );
    }
}
