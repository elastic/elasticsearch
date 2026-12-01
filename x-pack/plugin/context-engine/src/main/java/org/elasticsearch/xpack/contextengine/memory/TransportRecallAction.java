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
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.ContextEnginePlugin.CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ATTRIBUTES;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.CONTENT;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.DELETED_AT_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SEMANTIC_CONTENT_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SESSION_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.TIMESTAMP_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.scopeFilter;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

/**
 * Recalls from the session memory and session events data streams. Entries that name an AI index are accepted and return nothing, because
 * the AI index registry is not in Elasticsearch.
 */
public class TransportRecallAction extends HandledTransportAction<RecallAction.Request, RecallAction.Response> {

    static final int CANDIDATE_LIMIT = 100;

    private final Client client;
    private final ThreadPool threadPool;

    @Inject
    public TransportRecallAction(TransportService transportService, ActionFilters actionFilters, Client client, ThreadPool threadPool) {
        super(RecallAction.NAME, transportService, actionFilters, RecallAction.Request::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
        this.threadPool = threadPool;
    }

    @Override
    protected void doExecute(Task task, RecallAction.Request request, ActionListener<RecallAction.Response> listener) {
        long startedAt = threadPool.rawRelativeTimeInMillis();
        List<String> dataStreams = new ArrayList<>();
        if (request.include().contains(RecallAction.SESSION_MEMORY)) {
            dataStreams.add(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME);
        }
        if (request.include().contains(RecallAction.SESSION_EVENTS)) {
            dataStreams.add(CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME);
        }
        if (dataStreams.isEmpty()) {
            listener.onResponse(new RecallAction.Response(took(startedAt), List.of()));
            return;
        }
        BoolQueryBuilder query = scopeFilter(request.space(), request.userId()).should(
            QueryBuilders.matchQuery(CONTENT.getPreferredName(), request.query())
        ).should(QueryBuilders.matchQuery(SEMANTIC_CONTENT_FIELD, request.query())).minimumShouldMatch(1);
        if (request.sessionIds().isEmpty() == false) {
            query.filter(QueryBuilders.termsQuery(SESSION_ID.getPreferredName(), request.sessionIds()));
        }
        SearchRequest searchRequest = new SearchRequest(dataStreams.toArray(String[]::new)).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        ).source(new SearchSourceBuilder().query(query).size(CANDIDATE_LIMIT));
        client.search(searchRequest, listener.delegateFailureAndWrap((l, response) -> {
            List<Candidate> candidates = new ArrayList<>();
            Set<String> memoryIds = new HashSet<>();
            for (SearchHit hit : response.getHits().getHits()) {
                Map<String, Object> source = hit.getSourceAsMap();
                boolean memory = hit.getIndex().contains(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME);
                candidates.add(new Candidate(memory, source));
                if (memory) {
                    memoryIds.add((String) source.get(ID.getPreferredName()));
                }
            }
            if (memoryIds.isEmpty()) {
                l.onResponse(new RecallAction.Response(took(startedAt), toResults(candidates, Map.of())));
                return;
            }
            findLatestRevisions(
                request,
                memoryIds,
                l.map(latest -> new RecallAction.Response(took(startedAt), toResults(candidates, latest)))
            );
        }));
    }

    /**
     * Maps each memory id to the timestamp of its latest revision, leaving out forgotten memories. A candidate is only recalled when it is
     * that revision, so neither a revised nor a forgotten memory surfaces through an older revision.
     */
    private void findLatestRevisions(RecallAction.Request request, Set<String> memoryIds, ActionListener<Map<String, Object>> listener) {
        SearchRequest searchRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        )
            .allowPartialSearchResults(false)
            .source(
                new SearchSourceBuilder().query(
                    scopeFilter(request.space(), request.userId()).filter(QueryBuilders.termsQuery(ID.getPreferredName(), memoryIds))
                ).collapse(new CollapseBuilder(ID.getPreferredName())).sort(TIMESTAMP_FIELD, SortOrder.DESC).size(memoryIds.size())
            );
        client.search(searchRequest, listener.map(response -> {
            Map<String, Object> latest = new HashMap<>();
            for (SearchHit hit : response.getHits().getHits()) {
                Map<String, Object> source = hit.getSourceAsMap();
                if (source.get(DELETED_AT_FIELD) == null) {
                    latest.put((String) source.get(ID.getPreferredName()), source.get(TIMESTAMP_FIELD));
                }
            }
            return latest;
        }));
    }

    private static List<RecallAction.Result> toResults(List<Candidate> candidates, Map<String, Object> latestMemoryRevisions) {
        List<RecallAction.Result> results = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (Candidate candidate : candidates) {
            Map<String, Object> source = candidate.source();
            String id = (String) source.get(ID.getPreferredName());
            String content = (String) source.get(CONTENT.getPreferredName());
            if (candidate.memory()) {
                Object timestamp = source.get(TIMESTAMP_FIELD);
                if (timestamp.equals(latestMemoryRevisions.get(id)) && seen.add(RecallAction.SESSION_MEMORY + ":" + id)) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> attributes = (Map<String, Object>) source.get(ATTRIBUTES.getPreferredName());
                    results.add(
                        new RecallAction.Result(
                            id,
                            RecallAction.SESSION_MEMORY,
                            (String) timestamp,
                            content,
                            attributes == null || attributes.isEmpty() ? null : attributes
                        )
                    );
                }
            } else if (seen.add(RecallAction.SESSION_EVENTS + ":" + source.get(SESSION_ID.getPreferredName()) + ":" + id)) {
                Map<String, Object> attributes = new LinkedHashMap<>();
                attributes.put(SESSION_ID.getPreferredName(), source.get(SESSION_ID.getPreferredName()));
                attributes.put(SaveEventAction.EVENT_TURN_ID, source.get(SaveEventAction.EVENT_TURN_ID));
                attributes.put(SaveEventAction.EVENT_TYPE, source.get(SaveEventAction.EVENT_TYPE));
                results.add(
                    new RecallAction.Result(
                        id,
                        RecallAction.SESSION_EVENTS,
                        (String) source.get(SaveEventAction.EVENT_AT),
                        content,
                        attributes
                    )
                );
            }
        }
        return results;
    }

    private long took(long startedAt) {
        return Math.max(0, threadPool.rawRelativeTimeInMillis() - startedAt);
    }

    private record Candidate(boolean memory, Map<String, Object> source) {}
}
