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
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_ID;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_TURN_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.AI_INDEX_ID_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SESSION_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.TIMESTAMP_FIELD;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

public class TransportListEventsAction extends HandledTransportAction<ListEventsAction.Request, MemoryListResponse> {

    private final Client client;

    @Inject
    public TransportListEventsAction(TransportService transportService, ActionFilters actionFilters, Client client) {
        super(ListEventsAction.NAME, transportService, actionFilters, ListEventsAction.Request::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
    }

    @Override
    protected void doExecute(Task task, ListEventsAction.Request request, ActionListener<MemoryListResponse> listener) {
        boolean after = request.afterSessionId() != null;
        // Events of one save share a time, so a read that continues starts at that time and the session and event id order the rest.
        RangeQueryBuilder window = QueryBuilders.rangeQuery(TIMESTAMP_FIELD).lte(request.until());
        window = after ? window.gte(request.since()) : window.gt(request.since());
        SearchSourceBuilder source = new SearchSourceBuilder().query(
            QueryBuilders.boolQuery()
                .filter(QueryBuilders.termQuery(SPACE.getPreferredName(), request.space()))
                .filter(QueryBuilders.termQuery(AI_INDEX_ID_FIELD, request.aiIndexId()))
                .filter(window)
        )
            .size(request.size())
            .sort(TIMESTAMP_FIELD, SortOrder.ASC)
            .sort(SESSION_ID.getPreferredName(), SortOrder.ASC)
            .sort(EVENT_ID, SortOrder.ASC)
            .fetchSource(new String[] { TIMESTAMP_FIELD, SESSION_ID.getPreferredName(), EVENT_TURN_ID, EVENT_ID }, null);
        if (after) {
            source.searchAfter(
                new Object[] {
                    DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.parseMillis(request.since()),
                    request.afterSessionId(),
                    request.afterEventId() }
            );
        }
        SearchRequest searchRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        ).allowPartialSearchResults(false).source(source);
        client.search(searchRequest, listener.map(response -> {
            List<Map<String, Object>> positions = new ArrayList<>();
            for (SearchHit hit : response.getHits().getHits()) {
                Map<String, Object> event = hit.getSourceAsMap();
                Map<String, Object> position = new LinkedHashMap<>();
                position.put("saved_at", event.get(TIMESTAMP_FIELD));
                position.put(SESSION_ID.getPreferredName(), event.get(SESSION_ID.getPreferredName()));
                position.put("event_id", event.get(EVENT_ID));
                position.put(EVENT_TURN_ID, event.get(EVENT_TURN_ID));
                positions.add(position);
            }
            return new MemoryListResponse(positions, null);
        }));
    }
}
