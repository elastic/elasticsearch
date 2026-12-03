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
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.collapse.CollapseBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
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
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.TIMESTAMP_FIELD;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.USER_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.scopeFilter;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

/**
 * Recalls session memories and session events with the searches Kibana's session memory and session events services run. Entries that
 * name an AI index are accepted and return nothing, because Kibana searches AI indices.
 */
public class TransportRecallAction extends HandledTransportAction<RecallAction.Request, RecallAction.Response> {

    static final int SIZE = 100;
    static final int OVERFETCH_FACTOR = 2;
    static final int MAX_SEARCH_SIZE = 1000;
    static final List<String> SEARCHABLE_EVENT_TYPES = List.of(SaveEventAction.TYPE_USER, SaveEventAction.TYPE_ASSISTANT);
    static final List<String> EVENT_SOURCE_FIELDS = List.of(
        SaveEventAction.EVENT_ID,
        "session_id",
        SaveEventAction.EVENT_TURN_ID,
        "user_id",
        "ai_index_id",
        SaveEventAction.EVENT_TYPE,
        "content",
        SaveEventAction.EVENT_AT
    );

    private final Client client;
    private final ThreadPool threadPool;
    private final NamedXContentRegistry xContentRegistry;

    @Inject
    public TransportRecallAction(
        TransportService transportService,
        ActionFilters actionFilters,
        Client client,
        ThreadPool threadPool,
        NamedXContentRegistry xContentRegistry
    ) {
        super(RecallAction.NAME, transportService, actionFilters, RecallAction.Request::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
        this.threadPool = threadPool;
        this.xContentRegistry = xContentRegistry;
    }

    @Override
    protected void doExecute(Task task, RecallAction.Request request, ActionListener<RecallAction.Response> listener) {
        long startedAt = threadPool.rawRelativeTimeInMillis();
        Set<String> sessionIds = new LinkedHashSet<>(request.sessionIds());
        recallMemories(
            request,
            sessionIds,
            listener.delegateFailureAndWrap((l, memories) -> recallEvents(request, sessionIds, l.map(events -> {
                List<RecallAction.Result> results = new ArrayList<>(memories);
                results.addAll(events);
                return new RecallAction.Response(took(startedAt), results);
            })))
        );
    }

    private void recallMemories(RecallAction.Request request, Set<String> sessionIds, ActionListener<List<RecallAction.Result>> listener) {
        if (request.include().contains(RecallAction.SESSION_MEMORY) == false) {
            listener.onResponse(List.of());
            return;
        }
        int fetchSize = Math.min(SIZE * OVERFETCH_FACTOR, MAX_SEARCH_SIZE);
        SearchRequest rankedRequest;
        try {
            rankedRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).indicesOptions(
                IndicesOptions.lenientExpandOpen()
            )
                .allowPartialSearchResults(false)
                .source(rankedSource(request, sessionIds, fetchSize, List.of(ID.getPreferredName()), List.of()));
        } catch (IOException e) {
            listener.onFailure(e);
            return;
        }
        client.search(rankedRequest, listener.delegateFailureAndWrap((l, response) -> {
            List<RankedHit> rankedHits = new ArrayList<>();
            Set<String> candidateIds = new LinkedHashSet<>();
            for (SearchHit hit : response.getHits().getHits()) {
                if (hit.getSourceAsMap().get(ID.getPreferredName()) instanceof String id && id.isEmpty() == false) {
                    rankedHits.add(new RankedHit(hit.getId(), id));
                    candidateIds.add(id);
                }
            }
            if (candidateIds.isEmpty()) {
                l.onResponse(List.of());
                return;
            }
            findLatestRevisions(request, candidateIds, l.map(latestById -> toResults(rankedHits, latestById, sessionIds)));
        }));
    }

    private void recallEvents(RecallAction.Request request, Set<String> sessionIds, ActionListener<List<RecallAction.Result>> listener) {
        if (request.include().contains(RecallAction.SESSION_EVENTS) == false) {
            listener.onResponse(List.of());
            return;
        }
        SearchRequest rankedRequest;
        try {
            rankedRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME).indicesOptions(
                IndicesOptions.lenientExpandOpen()
            ).allowPartialSearchResults(false).source(rankedSource(request, sessionIds, SIZE, EVENT_SOURCE_FIELDS, SEARCHABLE_EVENT_TYPES));
        } catch (IOException e) {
            listener.onFailure(e);
            return;
        }
        client.search(rankedRequest, listener.map(response -> {
            List<Map<String, Object>> hits = new ArrayList<>();
            for (SearchHit hit : response.getHits().getHits()) {
                hits.add(hit.getSourceAsMap());
            }
            return toEventResults(hits);
        }));
    }

    /**
     * A hybrid search over the lexical and the semantic content field, written as JSON because the RRF retriever lives in another plugin.
     */
    SearchSourceBuilder rankedSource(
        RecallAction.Request request,
        Set<String> sessionIds,
        int fetchSize,
        List<String> sourceFields,
        List<String> eventTypes
    ) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        builder.field("size", fetchSize);
        builder.field("_source", sourceFields);
        builder.startObject("retriever").startObject("rrf");
        builder.startArray("retrievers");
        for (String field : List.of(CONTENT.getPreferredName(), SEMANTIC_CONTENT_FIELD)) {
            builder.startObject().startObject("standard").startObject("query").startObject("match");
            builder.field(field, request.query());
            builder.endObject().endObject().endObject().endObject();
        }
        builder.endArray();
        builder.startArray("filter");
        builder.startObject().startObject("term").field(SPACE.getPreferredName(), request.space()).endObject().endObject();
        builder.startObject().startObject("term").field(USER_ID.getPreferredName(), request.userId()).endObject().endObject();
        if (eventTypes.isEmpty() == false) {
            builder.startObject().startObject("terms").field(SaveEventAction.EVENT_TYPE, eventTypes).endObject().endObject();
        }
        if (sessionIds.isEmpty() == false) {
            builder.startObject().startObject("terms").field(SESSION_ID.getPreferredName(), sessionIds).endObject().endObject();
        }
        builder.endArray();
        builder.field("rank_window_size", fetchSize);
        builder.endObject().endObject();
        builder.endObject();
        try (
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(XContentParserConfiguration.EMPTY.withRegistry(xContentRegistry), BytesReference.bytes(builder).streamInput())
        ) {
            return new SearchSourceBuilder().parseXContent(parser, true, nodeFeature -> true);
        }
    }

    /**
     * Finds the latest revision of each candidate. The session filter is left out on purpose, so a newer revision or tombstone written
     * under another session still supersedes an older revision from the requested session.
     */
    private void findLatestRevisions(
        RecallAction.Request request,
        Set<String> candidateIds,
        ActionListener<Map<String, LatestRevision>> listener
    ) {
        SearchRequest searchRequest = new SearchRequest(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME).indicesOptions(
            IndicesOptions.lenientExpandOpen()
        )
            .allowPartialSearchResults(false)
            .source(
                new SearchSourceBuilder().query(
                    scopeFilter(request.space(), request.userId()).filter(QueryBuilders.termsQuery(ID.getPreferredName(), candidateIds))
                ).collapse(new CollapseBuilder(ID.getPreferredName())).sort(TIMESTAMP_FIELD, SortOrder.DESC).size(candidateIds.size())
            );
        client.search(searchRequest, listener.map(response -> {
            Map<String, LatestRevision> latestById = new HashMap<>();
            for (SearchHit hit : response.getHits().getHits()) {
                Map<String, Object> revision = hit.getSourceAsMap();
                latestById.put((String) revision.get(ID.getPreferredName()), new LatestRevision(hit.getId(), revision));
            }
            return latestById;
        }));
    }

    /**
     * Keeps a ranked hit only when it is the latest revision of its memory, that revision is not a tombstone, and it is still in a
     * requested session. Rank order is preserved.
     */
    static List<RecallAction.Result> toResults(List<RankedHit> rankedHits, Map<String, LatestRevision> latestById, Set<String> sessionIds) {
        List<RecallAction.Result> results = new ArrayList<>();
        Set<String> seenIds = new HashSet<>();
        for (RankedHit hit : rankedHits) {
            if (results.size() == SIZE) {
                break;
            }
            LatestRevision latest = latestById.get(hit.id());
            if (seenIds.contains(hit.id()) || latest == null || latest.docId().equals(hit.docId()) == false) {
                continue;
            }
            Map<String, Object> revision = latest.revision();
            String sessionId = (String) revision.get(SESSION_ID.getPreferredName());
            if (revision.get(DELETED_AT_FIELD) != null || (sessionIds.isEmpty() == false && sessionIds.contains(sessionId) == false)) {
                continue;
            }
            seenIds.add(hit.id());
            @SuppressWarnings("unchecked")
            Map<String, String> attributes = (Map<String, String>) revision.get(ATTRIBUTES.getPreferredName());
            results.add(
                new RecallAction.Result(
                    hit.id(),
                    sessionId,
                    RecallAction.SESSION_MEMORY,
                    (String) revision.get(TIMESTAMP_FIELD),
                    (String) revision.get(CONTENT.getPreferredName()),
                    attributes == null || attributes.isEmpty() ? null : attributes
                )
            );
        }
        return results;
    }

    /**
     * Keeps the user and assistant events that have every field recall returns, in rank order, and drops resent copies of an event of the
     * same session.
     */
    static List<RecallAction.Result> toEventResults(List<Map<String, Object>> hits) {
        List<RecallAction.Result> results = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (Map<String, Object> event : hits) {
            if (results.size() == SIZE) {
                break;
            }
            String role = text(event, SaveEventAction.EVENT_TYPE);
            String id = text(event, SaveEventAction.EVENT_ID);
            String sessionId = text(event, SESSION_ID.getPreferredName());
            String content = text(event, CONTENT.getPreferredName());
            String eventAt = text(event, SaveEventAction.EVENT_AT);
            if (role == null
                || SEARCHABLE_EVENT_TYPES.contains(role) == false
                || id == null
                || sessionId == null
                || content == null
                || eventAt == null
                || text(event, SaveEventAction.EVENT_TURN_ID) == null
                || text(event, USER_ID.getPreferredName()) == null
                || seen.add(sessionId + "\u0000" + id) == false) {
                continue;
            }
            results.add(new RecallAction.Result(id, sessionId, RecallAction.SESSION_EVENTS, eventAt, role, content, null));
        }
        return results;
    }

    private static String text(Map<String, Object> source, String field) {
        return source.get(field) instanceof String value && value.isBlank() == false ? value : null;
    }

    private long took(long startedAt) {
        return Math.max(0, threadPool.rawRelativeTimeInMillis() - startedAt);
    }

    record RankedHit(String docId, String id) {}

    record LatestRevision(String docId, Map<String, Object> revision) {}
}
