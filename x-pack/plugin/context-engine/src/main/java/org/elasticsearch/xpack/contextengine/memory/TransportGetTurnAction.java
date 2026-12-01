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
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_AT;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_ID;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_SEQ;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_TURN_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.AI_INDEX_ID_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SESSION_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.TIMESTAMP_FIELD;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

public class TransportGetTurnAction extends HandledTransportAction<GetTurnAction.Request, MemoryListResponse> {

    private static final Comparator<Map<String, Object>> BY_SAVED_AT = Comparator.comparingLong(event -> millis(event, TIMESTAMP_FIELD));
    private static final Comparator<Map<String, Object>> BY_CREATED_AT = Comparator.<Map<String, Object>>comparingLong(
        event -> millis(event, EVENT_AT)
    ).thenComparing(BY_SAVED_AT);

    private final Client client;

    @Inject
    public TransportGetTurnAction(TransportService transportService, ActionFilters actionFilters, Client client) {
        super(GetTurnAction.NAME, transportService, actionFilters, GetTurnAction.Request::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
    }

    @Override
    protected void doExecute(Task task, GetTurnAction.Request request, ActionListener<MemoryListResponse> listener) {
        SearchRequest searchRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        )
            .allowPartialSearchResults(false)
            .source(
                new SearchSourceBuilder().query(
                    QueryBuilders.boolQuery()
                        .filter(QueryBuilders.termQuery(SPACE.getPreferredName(), request.space()))
                        .filter(QueryBuilders.termQuery(AI_INDEX_ID_FIELD, request.aiIndexId()))
                        .filter(QueryBuilders.termQuery(SESSION_ID.getPreferredName(), request.sessionId()))
                        .filter(QueryBuilders.termQuery(EVENT_TURN_ID, request.turnId()))
                ).size(request.size()).sort(TIMESTAMP_FIELD, SortOrder.ASC)
            );
        client.search(searchRequest, listener.map(response -> {
            List<Map<String, Object>> events = new ArrayList<>();
            for (SearchHit hit : response.getHits().getHits()) {
                events.add(hit.getSourceAsMap());
            }
            return new MemoryListResponse(inCreationOrder(withoutResent(events)), null);
        }));
    }

    /** Keeps the copy of each event that was saved first. */
    static List<Map<String, Object>> withoutResent(List<Map<String, Object>> events) {
        List<Map<String, Object>> sorted = new ArrayList<>(events);
        sorted.sort(BY_SAVED_AT);
        Set<Object> seen = new HashSet<>();
        sorted.removeIf(event -> seen.add(event.get(EVENT_ID)) == false);
        return sorted;
    }

    /** Orders by {@code seq} when every event has one, else by when the agent created the events. */
    static List<Map<String, Object>> inCreationOrder(List<Map<String, Object>> events) {
        List<Map<String, Object>> sorted = new ArrayList<>(events);
        if (sorted.stream().allMatch(event -> event.get(EVENT_SEQ) != null)) {
            sorted.sort(
                Comparator.<Map<String, Object>>comparingLong(event -> ((Number) event.get(EVENT_SEQ)).longValue())
                    .thenComparing(BY_CREATED_AT)
            );
        } else {
            sorted.sort(BY_CREATED_AT);
        }
        return sorted;
    }

    private static long millis(Map<String, Object> event, String field) {
        return DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.parseMillis((String) event.get(field));
    }
}
