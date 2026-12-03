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
import org.elasticsearch.index.query.BoolQueryBuilder;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

public class TransportReadRevisedMemoriesAction extends HandledTransportAction<ReadRevisedMemoriesAction.Request, MemoryListResponse> {

    static final String REVISED_AT = "revised_at";
    static final String AI_INDEX_IDS = "ai_index_ids";

    private final Client client;

    @Inject
    public TransportReadRevisedMemoriesAction(TransportService transportService, ActionFilters actionFilters, Client client) {
        super(
            ReadRevisedMemoriesAction.NAME,
            transportService,
            actionFilters,
            ReadRevisedMemoriesAction.Request::new,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
    }

    @Override
    protected void doExecute(Task task, ReadRevisedMemoriesAction.Request request, ActionListener<MemoryListResponse> listener) {
        BoolQueryBuilder afterCursor = QueryBuilders.boolQuery()
            .should(QueryBuilders.rangeQuery(TIMESTAMP_FIELD).gt(request.since()))
            .minimumShouldMatch(1);
        if (request.after() != null) {
            afterCursor.should(
                QueryBuilders.boolQuery()
                    .filter(QueryBuilders.termQuery(TIMESTAMP_FIELD, request.since()))
                    .filter(QueryBuilders.rangeQuery(ID.getPreferredName()).gt(request.after()))
            );
        }
        SearchRequest revisedRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        )
            .allowPartialSearchResults(false)
            .source(
                new SearchSourceBuilder().query(
                    QueryBuilders.boolQuery()
                        .filter(QueryBuilders.termQuery(SPACE.getPreferredName(), request.space()))
                        .filter(QueryBuilders.termQuery(AI_INDEX_ID_FIELD, request.aiIndexId()))
                        .filter(afterCursor)
                )
                    .size(request.size())
                    .sort(TIMESTAMP_FIELD, SortOrder.ASC)
                    .sort(ID.getPreferredName(), SortOrder.ASC)
                    .collapse(new CollapseBuilder(ID.getPreferredName()))
                    .fetchSource(new String[] { TIMESTAMP_FIELD, ID.getPreferredName() }, null)
            );
        client.search(revisedRequest, listener.delegateFailureAndWrap((l, response) -> {
            List<Map<String, Object>> candidates = new ArrayList<>();
            for (SearchHit hit : response.getHits().getHits()) {
                candidates.add(hit.getSourceAsMap());
            }
            if (candidates.isEmpty()) {
                l.onResponse(new MemoryListResponse(List.of(), null));
                return;
            }
            readLatestRevisions(request, candidates, l);
        }));
    }

    private void readLatestRevisions(
        ReadRevisedMemoriesAction.Request request,
        List<Map<String, Object>> candidates,
        ActionListener<MemoryListResponse> listener
    ) {
        List<Object> ids = candidates.stream().map(candidate -> candidate.get(ID.getPreferredName())).toList();
        SearchRequest latestRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        )
            .allowPartialSearchResults(false)
            .source(
                new SearchSourceBuilder().query(
                    QueryBuilders.boolQuery()
                        .filter(QueryBuilders.termQuery(SPACE.getPreferredName(), request.space()))
                        .filter(QueryBuilders.termsQuery(ID.getPreferredName(), ids))
                ).collapse(new CollapseBuilder(ID.getPreferredName())).sort(TIMESTAMP_FIELD, SortOrder.DESC).size(candidates.size())
            );
        client.search(latestRequest, listener.map(response -> {
            Map<String, Map<String, Object>> latestById = new HashMap<>();
            for (SearchHit hit : response.getHits().getHits()) {
                Map<String, Object> revision = hit.getSourceAsMap();
                latestById.put((String) revision.get(ID.getPreferredName()), revision);
            }
            return toResponse(request.aiIndexId(), request.size(), candidates, latestById);
        }));
    }

    /**
     * Returns the latest revision of each candidate, in candidate order. A memory is left out when that revision is a tombstone, no longer
     * lists the AI index, or was written past this read's cursor, so that the read which reaches that revision returns it instead.
     */
    static MemoryListResponse toResponse(
        String aiIndexId,
        int size,
        List<Map<String, Object>> candidates,
        Map<String, Map<String, Object>> latestById
    ) {
        Map<String, Object> next = null;
        if (candidates.size() == size) {
            Map<String, Object> last = candidates.get(candidates.size() - 1);
            next = new LinkedHashMap<>();
            next.put(REVISED_AT, last.get(TIMESTAMP_FIELD));
            next.put(ID.getPreferredName(), last.get(ID.getPreferredName()));
        }
        List<Map<String, Object>> memories = new ArrayList<>();
        for (Map<String, Object> candidate : candidates) {
            Map<String, Object> revision = latestById.get(candidate.get(ID.getPreferredName()));
            if (revision == null || revision.get(DELETED_AT_FIELD) != null || listsAiIndex(revision, aiIndexId) == false) {
                continue;
            }
            String id = (String) revision.get(ID.getPreferredName());
            String revisedAt = (String) revision.get(TIMESTAMP_FIELD);
            if (next != null) {
                int byTime = revisedAt.compareTo((String) next.get(REVISED_AT));
                if (byTime > 0 || (byTime == 0 && id.compareTo((String) next.get(ID.getPreferredName())) > 0)) {
                    continue;
                }
            }
            Map<String, Object> memory = toMemory(revision);
            memories.add(memory);
        }
        return new MemoryListResponse(memories, next);
    }

    static Map<String, Object> toMemory(Map<String, Object> revision) {
        Map<String, Object> memory = new LinkedHashMap<>();
        memory.put(ID.getPreferredName(), revision.get(ID.getPreferredName()));
        memory.put(SESSION_ID.getPreferredName(), revision.get(SESSION_ID.getPreferredName()));
        memory.put(USER_ID.getPreferredName(), revision.get(USER_ID.getPreferredName()));
        memory.put(AI_INDEX_IDS, revision.get(AI_INDEX_ID_FIELD));
        memory.put(CONTENT.getPreferredName(), revision.get(CONTENT.getPreferredName()));
        Object attributes = revision.get(ATTRIBUTES.getPreferredName());
        memory.put(ATTRIBUTES.getPreferredName(), attributes == null ? Map.of() : attributes);
        memory.put(REVISED_AT, revision.get(TIMESTAMP_FIELD));
        return memory;
    }

    static boolean listsAiIndex(Map<String, Object> revision, String aiIndexId) {
        Object aiIndexIds = revision.get(AI_INDEX_ID_FIELD);
        return aiIndexIds instanceof List<?> list ? list.contains(aiIndexId) : aiIndexId.equals(aiIndexIds);
    }
}
