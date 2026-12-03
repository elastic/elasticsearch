/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_AT;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_CONTENT;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_ID;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_SEQ;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_STATUS;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_TOOL_CALLS;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_TOOL_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_TURN_ID;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.EVENT_TYPE;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.TOOL_CALL_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.TYPE_ASSISTANT;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.TYPE_META;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.TYPE_REASONING;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.TYPE_TOOL;
import static org.elasticsearch.xpack.contextengine.memory.SaveEventAction.TYPE_USER;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.AI_INDEX_ID_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SESSION_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.TIMESTAMP_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.USER_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.failureMessage;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

public class TransportSaveEventAction extends HandledTransportAction<SaveEventAction.Request, SaveEventAction.Response> {

    private static final String RAW_FIELD = "raw";
    private static final String UNKNOWN_STATUS = "unknown";

    private final Client client;

    @Inject
    public TransportSaveEventAction(TransportService transportService, ActionFilters actionFilters, Client client) {
        super(SaveEventAction.NAME, transportService, actionFilters, SaveEventAction.Request::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
    }

    @Override
    protected void doExecute(Task task, SaveEventAction.Request request, ActionListener<SaveEventAction.Response> listener) {
        String timestamp = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(System.currentTimeMillis());
        BulkRequest bulkRequest = new BulkRequest().setRefreshPolicy(request.refreshPolicy());
        for (Map<String, Object> event : request.events()) {
            bulkRequest.add(
                new IndexRequest(CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME).opType(DocWriteRequest.OpType.CREATE)
                    .setRequireDataStream(true)
                    .source(toDocument(request, event, timestamp))
            );
        }
        // The bulk API reports a rejected event in its item instead of throwing, and keeps the order.
        client.bulk(bulkRequest, listener.map(response -> {
            BulkItemResponse[] items = response.getItems();
            List<MemoryItemResult> results = new ArrayList<>(items.length);
            for (int i = 0; i < items.length; i++) {
                String id = (String) request.events().get(i).get(EVENT_ID);
                results.add(
                    items[i].isFailed()
                        ? MemoryItemResult.failed(id, failureMessage(items[i].getFailure()))
                        : new MemoryItemResult(id, MemoryItemResult.CREATED)
                );
            }
            return new SaveEventAction.Response(results);
        }));
    }

    static Map<String, Object> toDocument(SaveEventAction.Request request, Map<String, Object> event, String timestamp) {
        Map<String, Object> document = new HashMap<>();
        document.put(TIMESTAMP_FIELD, timestamp);
        document.put(EVENT_AT, event.get(EVENT_AT));
        document.put(EVENT_ID, event.get(EVENT_ID));
        if (event.get(EVENT_SEQ) != null) {
            document.put(EVENT_SEQ, event.get(EVENT_SEQ));
        }
        document.put(SPACE.getPreferredName(), request.space());
        document.put(AI_INDEX_ID_FIELD, request.aiIndexIds());
        document.put(SESSION_ID.getPreferredName(), request.sessionId());
        document.put(EVENT_TURN_ID, event.get(EVENT_TURN_ID));
        document.put(USER_ID.getPreferredName(), request.userId());
        String type = (String) event.get(EVENT_TYPE);
        document.put(EVENT_TYPE, type);
        switch (type) {
            case TYPE_USER -> document.put(EVENT_CONTENT, event.get(EVENT_CONTENT));
            case TYPE_ASSISTANT -> {
                if (event.get(EVENT_CONTENT) != null) {
                    document.put(EVENT_CONTENT, event.get(EVENT_CONTENT));
                }
                Set<Object> toolNames = new LinkedHashSet<>();
                if (event.get(EVENT_TOOL_CALLS) instanceof List<?> toolCalls) {
                    for (Object toolCall : toolCalls) {
                        toolNames.add(((Map<?, ?>) toolCall).get(TOOL_CALL_NAME));
                    }
                }
                if (toolNames.isEmpty() == false) {
                    document.put(EVENT_TOOL_NAME, List.copyOf(toolNames));
                }
            }
            case TYPE_TOOL -> {
                document.put(EVENT_TOOL_NAME, event.get(EVENT_TOOL_NAME));
                document.put(EVENT_STATUS, event.get(EVENT_STATUS) == null ? UNKNOWN_STATUS : event.get(EVENT_STATUS));
            }
            case TYPE_REASONING, TYPE_META -> {
            }
            default -> throw new IllegalArgumentException("Unsupported session event type [" + type + "]");
        }
        document.put(RAW_FIELD, event);
        return document;
    }
}
