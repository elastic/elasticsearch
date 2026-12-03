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
import org.elasticsearch.search.collapse.CollapseBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.AI_INDEX_ID_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.DELETED_AT_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SESSION_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.TIMESTAMP_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.USER_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.failureMessage;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.scopeFilter;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

public class TransportForgetAction extends HandledTransportAction<ForgetAction.Request, ForgetAction.Response> {

    private final Client client;

    @Inject
    public TransportForgetAction(TransportService transportService, ActionFilters actionFilters, Client client) {
        super(ForgetAction.NAME, transportService, actionFilters, ForgetAction.Request::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
    }

    @Override
    protected void doExecute(Task task, ForgetAction.Request request, ActionListener<ForgetAction.Response> listener) {
        List<String> ids = request.uniqueIds();
        // Collapse to the latest revision of each memory before looking at tombstones. Filtering out tombstones in the query instead
        // would surface an older revision of a forgotten memory.
        SearchRequest searchRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        )
            .allowPartialSearchResults(false)
            .source(
                new SearchSourceBuilder().query(
                    scopeFilter(request.space(), request.userId()).filter(QueryBuilders.termsQuery(ID.getPreferredName(), ids))
                ).collapse(new CollapseBuilder(ID.getPreferredName())).sort(TIMESTAMP_FIELD, SortOrder.DESC).size(ids.size())
            );
        client.search(searchRequest, listener.delegateFailureAndWrap((l, response) -> {
            Map<String, Map<String, Object>> latestById = new HashMap<>();
            for (SearchHit hit : response.getHits().getHits()) {
                Map<String, Object> latest = hit.getSourceAsMap();
                latestById.put((String) latest.get(ID.getPreferredName()), latest);
            }
            writeTombstones(request, ids, latestById, l);
        }));
    }

    private void writeTombstones(
        ForgetAction.Request request,
        List<String> ids,
        Map<String, Map<String, Object>> latestById,
        ActionListener<ForgetAction.Response> listener
    ) {
        String timestamp = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(System.currentTimeMillis());
        List<String> tombstoned = new ArrayList<>();
        BulkRequest bulkRequest = new BulkRequest().setRefreshPolicy(request.refreshPolicy());
        for (String id : ids) {
            Map<String, Object> latest = latestById.get(id);
            if (latest == null || latest.get(DELETED_AT_FIELD) != null) {
                continue;
            }
            Map<String, Object> tombstone = new HashMap<>();
            tombstone.put(TIMESTAMP_FIELD, timestamp);
            tombstone.put(ID.getPreferredName(), id);
            tombstone.put(SPACE.getPreferredName(), latest.get(SPACE.getPreferredName()));
            tombstone.put(SESSION_ID.getPreferredName(), latest.get(SESSION_ID.getPreferredName()));
            tombstone.put(USER_ID.getPreferredName(), latest.get(USER_ID.getPreferredName()));
            tombstone.put(AI_INDEX_ID_FIELD, latest.get(AI_INDEX_ID_FIELD));
            tombstone.put(DELETED_AT_FIELD, timestamp);
            tombstoned.add(id);
            bulkRequest.add(
                new IndexRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).opType(DocWriteRequest.OpType.CREATE)
                    .setRequireDataStream(true)
                    .source(tombstone)
            );
        }
        if (tombstoned.isEmpty()) {
            listener.onResponse(new ForgetAction.Response(toResults(ids, latestById, Map.of())));
            return;
        }
        // The bulk API reports a rejected tombstone in its item instead of throwing, and keeps the order.
        client.bulk(bulkRequest, listener.map(response -> {
            Map<String, String> errorsById = new HashMap<>();
            BulkItemResponse[] items = response.getItems();
            for (int i = 0; i < items.length; i++) {
                if (items[i].isFailed()) {
                    errorsById.put(tombstoned.get(i), failureMessage(items[i].getFailure()));
                }
            }
            return new ForgetAction.Response(toResults(ids, latestById, errorsById));
        }));
    }

    private static List<MemoryItemResult> toResults(
        List<String> ids,
        Map<String, Map<String, Object>> latestById,
        Map<String, String> errorsById
    ) {
        List<MemoryItemResult> results = new ArrayList<>(ids.size());
        for (String id : ids) {
            Map<String, Object> latest = latestById.get(id);
            if (errorsById.containsKey(id)) {
                results.add(MemoryItemResult.failed(id, errorsById.get(id)));
            } else if (latest == null) {
                results.add(new MemoryItemResult(id, MemoryItemResult.NOT_FOUND));
            } else if (latest.get(DELETED_AT_FIELD) != null) {
                results.add(new MemoryItemResult(id, MemoryItemResult.ALREADY_FORGOTTEN));
            } else {
                results.add(new MemoryItemResult(id, MemoryItemResult.FORGOTTEN));
            }
        }
        return results;
    }
}
