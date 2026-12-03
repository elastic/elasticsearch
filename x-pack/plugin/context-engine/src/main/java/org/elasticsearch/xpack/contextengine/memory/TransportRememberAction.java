/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.AI_INDEX_ID_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ATTRIBUTES;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.CONTENT;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.DELETED_AT_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SESSION_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.TIMESTAMP_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.USER_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.scopeFilter;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

public class TransportRememberAction extends HandledTransportAction<RememberAction.Request, RememberAction.Response> {

    private final Client client;

    @Inject
    public TransportRememberAction(TransportService transportService, ActionFilters actionFilters, Client client) {
        super(RememberAction.NAME, transportService, actionFilters, RememberAction.Request::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
    }

    @Override
    protected void doExecute(Task task, RememberAction.Request request, ActionListener<RememberAction.Response> responseListener) {
        ActionListener<RememberAction.Response> listener = SessionMemoryFields.dependencyFailureListener(responseListener);
        String id = request.id();
        if (id == null) {
            write(request, UUID.randomUUID().toString(), MemoryItemResult.CREATED, listener);
            return;
        }
        // A failed shard could hold the newest revision, a tombstone included, so a partial result is an error rather than an older answer.
        SearchRequest searchRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        )
            .allowPartialSearchResults(false)
            .source(
                new SearchSourceBuilder().query(scopeFilter(request.space(), request.userId()).filter(QueryBuilders.termQuery("id", id)))
                    .sort(TIMESTAMP_FIELD, SortOrder.DESC)
                    .size(1)
            );
        client.search(searchRequest, listener.delegateFailureAndWrap((l, response) -> {
            SearchHit[] hits = response.getHits().getHits();
            if (hits.length == 0 || hits[0].getSourceAsMap().get(DELETED_AT_FIELD) != null) {
                l.onFailure(new ResourceNotFoundException("session memory [{}] not found", id));
                return;
            }
            write(request, id, MemoryItemResult.UPDATED, l);
        }));
    }

    private void write(RememberAction.Request request, String id, String result, ActionListener<RememberAction.Response> listener) {
        Map<String, Object> document = new HashMap<>();
        document.put(TIMESTAMP_FIELD, DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(System.currentTimeMillis()));
        document.put(ID.getPreferredName(), id);
        document.put(SPACE.getPreferredName(), request.space());
        document.put(SESSION_ID.getPreferredName(), request.sessionId());
        document.put(USER_ID.getPreferredName(), request.userId());
        document.put(AI_INDEX_ID_FIELD, request.aiIndexIds());
        document.put(CONTENT.getPreferredName(), request.content());
        document.put(ATTRIBUTES.getPreferredName(), request.attributes());
        IndexRequest indexRequest = new IndexRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).opType(DocWriteRequest.OpType.CREATE)
            .setRequireDataStream(true)
            .setRefreshPolicy(request.refreshPolicy())
            .source(document);
        client.index(indexRequest, listener.map(response -> new RememberAction.Response(id, result)));
    }
}
