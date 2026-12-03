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
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.collapse.CollapseBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.DELETED_AT_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.TIMESTAMP_FIELD;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

public class TransportGetMemoriesAction extends HandledTransportAction<GetMemoriesAction.Request, MemoryListResponse> {

    private final Client client;

    @Inject
    public TransportGetMemoriesAction(TransportService transportService, ActionFilters actionFilters, Client client) {
        super(GetMemoriesAction.NAME, transportService, actionFilters, GetMemoriesAction.Request::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
    }

    @Override
    protected void doExecute(Task task, GetMemoriesAction.Request request, ActionListener<MemoryListResponse> listener) {
        List<String> ids = request.uniqueIds();
        SearchRequest searchRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        )
            .allowPartialSearchResults(false)
            .source(
                new SearchSourceBuilder().query(
                    QueryBuilders.boolQuery()
                        .filter(QueryBuilders.termQuery(SPACE.getPreferredName(), request.space()))
                        .filter(QueryBuilders.termsQuery(ID.getPreferredName(), ids))
                ).collapse(new CollapseBuilder(ID.getPreferredName())).sort(TIMESTAMP_FIELD, SortOrder.DESC).size(ids.size())
            );
        client.search(searchRequest, listener.map(response -> {
            Map<String, Map<String, Object>> latestById = new HashMap<>();
            for (SearchHit hit : response.getHits().getHits()) {
                Map<String, Object> revision = hit.getSourceAsMap();
                latestById.put((String) revision.get(ID.getPreferredName()), revision);
            }
            return toResponse(request.aiIndexId(), ids, latestById);
        }));
    }

    /** Returns the memories in the order given, leaving out one that is missing, forgotten, or no longer lists the AI index. */
    static MemoryListResponse toResponse(String aiIndexId, List<String> ids, Map<String, Map<String, Object>> latestById) {
        List<Map<String, Object>> memories = new ArrayList<>();
        for (String id : ids) {
            Map<String, Object> revision = latestById.get(id);
            if (revision != null
                && revision.get(DELETED_AT_FIELD) == null
                && TransportReadRevisedMemoriesAction.listsAiIndex(revision, aiIndexId)) {
                memories.add(TransportReadRevisedMemoriesAction.toMemory(revision));
            }
        }
        return new MemoryListResponse(memories, null);
    }
}
