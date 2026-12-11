/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.MultiSearchRequest;
import org.elasticsearch.action.search.MultiSearchResponse;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesReference;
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
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.contextengine.ContextEnginePlugin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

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
 * Recalls from session memory, session events and AI indices. Session memory and session events are searched as the plugin. AI indices
 * are searched as the caller, so the caller's index privileges and document and field level security apply. Each search fuses and
 * reranks its candidates, and the two reranked lists are merged by score and returned most relevant first.
 */
public class TransportRecallAction extends HandledTransportAction<RecallAction.Request, RecallAction.Response> {

    static final int SIZE = 100;
    static final int MAX_AI_INDICES = 1000;
    static final List<String> SEARCHABLE_EVENT_TYPES = List.of(SaveEventAction.TYPE_USER, SaveEventAction.TYPE_ASSISTANT);

    /** The AI index registry that Kibana writes. */
    static final String AI_INDEX_REGISTRY = ".contextengine-ai-indices";
    static final String AI_INDEX_SEMANTIC_CONTENT_FIELD = "content.semantic";
    static final String SESSION_BACKING_INDEX_PREFIX = ".ds-.context-engine-session-";
    private static final Pattern BACKING_INDEX_PATTERN = Pattern.compile("^\\.ds-(.+)-\\d{4}\\.\\d{2}\\.\\d{2}-\\d+$");

    private final Client client;
    private final Client originClient;
    private final ThreadPool threadPool;
    private final NamedXContentRegistry xContentRegistry;
    private final String rerankInferenceId;

    @Inject
    public TransportRecallAction(
        TransportService transportService,
        ActionFilters actionFilters,
        Client client,
        ThreadPool threadPool,
        NamedXContentRegistry xContentRegistry,
        ClusterService clusterService
    ) {
        super(RecallAction.NAME, transportService, actionFilters, RecallAction.Request::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.client = client;
        this.originClient = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
        this.threadPool = threadPool;
        this.xContentRegistry = xContentRegistry;
        this.rerankInferenceId = ContextEnginePlugin.RECALL_RERANK_INFERENCE_ID.exists(clusterService.getSettings())
            ? ContextEnginePlugin.RECALL_RERANK_INFERENCE_ID.get(clusterService.getSettings())
            : null;
    }

    /** An AI index and where its documents are stored. */
    record AiIndex(String id, boolean dataStream, String dest) {}

    /** One hit of a reranked search, with the store it came from. */
    record Hit(String index, String docId, float score, Map<String, Object> source) {}

    record LatestRevision(String docId, Map<String, Object> revision) {}

    /** The hits of one search and the latest revisions of the documents they belong to. */
    record Found(List<Hit> hits, Map<String, Map<String, LatestRevision>> latest) {}

    @Override
    protected void doExecute(Task task, RecallAction.Request request, ActionListener<RecallAction.Response> responseListener) {
        ActionListener<RecallAction.Response> listener = SessionMemoryFields.dependencyFailureListener(responseListener);
        long startedAt = threadPool.rawRelativeTimeInMillis();
        resolveAiIndices(request, listener.delegateFailureAndWrap((l, aiIndices) -> {
            boolean memory = request.include().contains(RecallAction.SESSION_MEMORY);
            boolean events = request.include().contains(RecallAction.SESSION_EVENTS);
            Set<String> sessionIds = new LinkedHashSet<>(request.sessionIds());
            SubscribableListener<Found> sessions = SubscribableListener.newForked(
                sl -> search(originClient, request, sessionIds, memory, events, List.of(), sl)
            );
            SubscribableListener<Found> ai = SubscribableListener.newForked(
                sl -> search(client, request, sessionIds, false, false, aiIndices, sl)
            );
            sessions.addListener(l.delegateFailureAndWrap((l2, fromSessions) -> ai.addListener(l2.map(fromAi -> {
                Map<String, Map<String, LatestRevision>> latest = new HashMap<>(fromSessions.latest());
                latest.putAll(fromAi.latest());
                List<Hit> hits = merge(fromSessions.hits(), fromAi.hits());
                return new RecallAction.Response(took(startedAt), toResults(hits, aiIndices, latest, sessionIds));
            }))));
        }));
    }

    /**
     * Runs the reranked search over the given stores with the given client, then finds the latest revisions of its hits with the same
     * client. An AI index the caller cannot read is left out of the search.
     */
    private void search(
        Client searchClient,
        RecallAction.Request request,
        Set<String> sessionIds,
        boolean memory,
        boolean events,
        List<AiIndex> aiIndices,
        ActionListener<Found> listener
    ) throws IOException {
        List<String> indices = new ArrayList<>();
        if (memory) {
            indices.add(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME);
        }
        if (events) {
            indices.add(CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME);
        }
        aiIndices.forEach(aiIndex -> indices.add(aiIndex.dest()));
        if (indices.isEmpty()) {
            listener.onResponse(new Found(List.of(), Map.of()));
            return;
        }
        SearchRequest searchRequest = new SearchRequest(indices.toArray(String[]::new)).indicesOptions(IndicesOptions.lenientExpandOpen())
            .allowPartialSearchResults(false)
            .source(rerankedSource(request, sessionIds, memory, events, aiIndices.isEmpty() == false));
        searchClient.search(searchRequest, listener.delegateFailureAndWrap((l, response) -> {
            List<Hit> hits = new ArrayList<>();
            for (SearchHit hit : response.getHits().getHits()) {
                hits.add(new Hit(hit.getIndex(), hit.getId(), hit.getScore(), hit.getSourceAsMap()));
            }
            findLatestRevisions(searchClient, request, hits, aiIndices, l.map(latest -> new Found(hits, latest)));
        }));
    }

    /**
     * Merges the hits of the two searches into one list, best score first. Both searches rerank with the same model against the same
     * query, and the reranker scores each document on its own, so the scores of the two lists compare directly.
     */
    static List<Hit> merge(List<Hit> sessionHits, List<Hit> aiHits) {
        return Stream.concat(sessionHits.stream(), aiHits.stream())
            .sorted(Comparator.comparingDouble(Hit::score).reversed())
            .limit(SIZE)
            .toList();
    }

    /**
     * Looks up the AI indices named in the request in the registry of the space. An AI index whose destination is an index pattern is
     * left out, and so is a second AI index with the same destination.
     */
    private void resolveAiIndices(RecallAction.Request request, ActionListener<List<AiIndex>> listener) {
        boolean all = false;
        Set<String> ids = new LinkedHashSet<>();
        for (String entry : request.include()) {
            if (entry.startsWith(RecallAction.AI_INDEX_PREFIX)) {
                String id = entry.substring(RecallAction.AI_INDEX_PREFIX.length());
                all |= "*".equals(id);
                ids.add(id);
            }
        }
        if (ids.isEmpty()) {
            listener.onResponse(List.of());
            return;
        }
        BoolQueryBuilder query = QueryBuilders.boolQuery().filter(QueryBuilders.termQuery(SPACE.getPreferredName(), request.space()));
        if (all == false) {
            query.filter(QueryBuilders.termsQuery(ID.getPreferredName(), ids));
        }
        SearchRequest registryRequest = new SearchRequest(AI_INDEX_REGISTRY).indicesOptions(IndicesOptions.lenientExpandOpen())
            .source(new SearchSourceBuilder().query(query).size(MAX_AI_INDICES).sort(ID.getPreferredName(), SortOrder.ASC));
        originClient.search(registryRequest, listener.map(response -> {
            Map<String, AiIndex> byDest = new LinkedHashMap<>();
            for (SearchHit hit : response.getHits().getHits()) {
                Map<String, Object> record = hit.getSourceAsMap();
                if (record.get("dest") instanceof Map<?, ?> dest
                    && dest.get("value") instanceof String value
                    && record.get(ID.getPreferredName()) instanceof String id
                    && value.contains("*") == false
                    && value.contains(",") == false) {
                    byDest.putIfAbsent(value, new AiIndex(id, "data_stream".equals(dest.get("type")), value));
                }
            }
            return List.copyOf(byDest.values());
        }));
    }

    /**
     * One search over the given stores. The lexical and the two semantic matches are fused with RRF, and the fused candidates are
     * reranked against the query. Written as JSON because the retrievers live in other plugins.
     */
    SearchSourceBuilder rerankedSource(
        RecallAction.Request request,
        Set<String> sessionIds,
        boolean memory,
        boolean events,
        boolean aiIndices
    ) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        builder.field("size", SIZE);
        builder.startObject("retriever").startObject("text_similarity_reranker");
        builder.startObject("retriever").startObject("rrf");
        builder.startArray("retrievers");
        for (String field : List.of(CONTENT.getPreferredName(), SEMANTIC_CONTENT_FIELD, AI_INDEX_SEMANTIC_CONTENT_FIELD)) {
            builder.startObject().startObject("standard").startObject("query").startObject("match");
            builder.field(field, request.query());
            builder.endObject().endObject().endObject().endObject();
        }
        builder.endArray();
        builder.startArray("filter").value(storeFilter(request, sessionIds, memory, events, aiIndices)).endArray();
        builder.field("rank_window_size", SIZE);
        builder.endObject().endObject();
        builder.field("field", CONTENT.getPreferredName());
        builder.field("inference_text", request.query());
        if (rerankInferenceId != null) {
            builder.field("inference_id", rerankInferenceId);
        }
        builder.field("rank_window_size", SIZE);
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
     * Each store has its own filter, told apart by index name. Session memory and session events are filtered on the space, the user
     * and the sessions. AI index documents are filtered the way Kibana filters them: visible in the space, owned by the user or by
     * nobody, active, and not expired.
     */
    static BoolQueryBuilder storeFilter(
        RecallAction.Request request,
        Set<String> sessionIds,
        boolean memory,
        boolean events,
        boolean aiIndices
    ) {
        BoolQueryBuilder stores = QueryBuilders.boolQuery().minimumShouldMatch(1);
        if (memory) {
            stores.should(sessionFilter(request, sessionIds, CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME));
        }
        if (events) {
            stores.should(
                sessionFilter(request, sessionIds, CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME).filter(
                    QueryBuilders.termsQuery(SaveEventAction.EVENT_TYPE, SEARCHABLE_EVENT_TYPES)
                )
            );
        }
        if (aiIndices) {
            String privileges = "permissions.kibana.privileges";
            stores.should(
                QueryBuilders.boolQuery()
                    .mustNot(QueryBuilders.prefixQuery("_index", SESSION_BACKING_INDEX_PREFIX))
                    .filter(
                        QueryBuilders.boolQuery()
                            .minimumShouldMatch(1)
                            .should(
                                QueryBuilders.boolQuery()
                                    .mustNot(
                                        QueryBuilders.nestedQuery(privileges, QueryBuilders.matchAllQuery(), ScoreMode.None)
                                            .ignoreUnmapped(true)
                                    )
                            )
                            .should(
                                QueryBuilders.nestedQuery(
                                    privileges,
                                    QueryBuilders.termsQuery(privileges + ".space", request.space(), "*"),
                                    ScoreMode.None
                                ).ignoreUnmapped(true)
                            )
                    )
                    .filter(
                        QueryBuilders.boolQuery()
                            .minimumShouldMatch(1)
                            .should(QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery(USER_ID.getPreferredName())))
                            .should(QueryBuilders.termQuery(USER_ID.getPreferredName(), request.userId()))
                    )
                    .filter(
                        QueryBuilders.boolQuery()
                            .minimumShouldMatch(1)
                            .should(QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery("governance.lifecycle.status")))
                            .should(QueryBuilders.termQuery("governance.lifecycle.status", "active"))
                    )
                    .filter(
                        QueryBuilders.boolQuery()
                            .minimumShouldMatch(1)
                            .should(QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery("expires_at")))
                            .should(QueryBuilders.rangeQuery("expires_at").gt("now"))
                    )
            );
        }
        return stores;
    }

    private static BoolQueryBuilder sessionFilter(RecallAction.Request request, Set<String> sessionIds, String dataStream) {
        BoolQueryBuilder filter = scopeFilter(request.space(), request.userId()).filter(
            QueryBuilders.prefixQuery("_index", ".ds-" + dataStream)
        );
        if (sessionIds.isEmpty() == false) {
            filter.filter(QueryBuilders.termsQuery(SESSION_ID.getPreferredName(), sessionIds));
        }
        return filter;
    }

    /**
     * Finds the latest revision of every memory and of every document of an AI index that is a data stream, where each write is a new
     * revision. The key is the store, then the id. The session filter is left out on purpose, so a newer revision or tombstone written
     * under another session still supersedes an older revision from the requested session.
     */
    private void findLatestRevisions(
        Client searchClient,
        RecallAction.Request request,
        List<Hit> hits,
        List<AiIndex> aiIndices,
        ActionListener<Map<String, Map<String, LatestRevision>>> listener
    ) {
        Map<String, Set<String>> idsByStore = new LinkedHashMap<>();
        for (Hit hit : hits) {
            String store = revisionedStore(hit.index(), aiIndices);
            String id = documentId(hit);
            if (store != null && id != null) {
                idsByStore.computeIfAbsent(store, key -> new LinkedHashSet<>()).add(id);
            }
        }
        if (idsByStore.isEmpty()) {
            listener.onResponse(Map.of());
            return;
        }
        List<String> stores = List.copyOf(idsByStore.keySet());
        MultiSearchRequest multiSearchRequest = new MultiSearchRequest();
        for (String store : stores) {
            Set<String> ids = idsByStore.get(store);
            BoolQueryBuilder query = CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME.equals(store)
                ? scopeFilter(request.space(), request.userId())
                : QueryBuilders.boolQuery();
            multiSearchRequest.add(
                new SearchRequest(store).indicesOptions(IndicesOptions.lenientExpandOpen())
                    .allowPartialSearchResults(false)
                    .source(
                        new SearchSourceBuilder().query(query.filter(QueryBuilders.termsQuery(ID.getPreferredName(), ids)))
                            .collapse(new CollapseBuilder(ID.getPreferredName()))
                            .sort(TIMESTAMP_FIELD, SortOrder.DESC)
                            .size(ids.size())
                    )
            );
        }
        searchClient.multiSearch(multiSearchRequest, listener.map(response -> {
            Map<String, Map<String, LatestRevision>> latest = new HashMap<>();
            MultiSearchResponse.Item[] items = response.getResponses();
            for (int i = 0; i < items.length; i++) {
                if (items[i].isFailure()) {
                    throw items[i].getFailure();
                }
                Map<String, LatestRevision> latestById = new HashMap<>();
                for (SearchHit hit : items[i].getResponse().getHits().getHits()) {
                    Map<String, Object> revision = hit.getSourceAsMap();
                    latestById.put((String) revision.get(ID.getPreferredName()), new LatestRevision(hit.getId(), revision));
                }
                latest.put(stores.get(i), latestById);
            }
            return latest;
        }));
    }

    /** The data stream a hit has revisions in, or null when the store keeps one document per id. */
    static String revisionedStore(String index, List<AiIndex> aiIndices) {
        if (index.startsWith(".ds-" + CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME)) {
            return CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME;
        }
        AiIndex aiIndex = aiIndexOf(index, aiIndices);
        return aiIndex != null && aiIndex.dataStream() ? aiIndex.dest() : null;
    }

    static AiIndex aiIndexOf(String index, List<AiIndex> aiIndices) {
        Matcher backingIndex = BACKING_INDEX_PATTERN.matcher(index);
        String dataStream = backingIndex.matches() ? backingIndex.group(1) : null;
        for (AiIndex aiIndex : aiIndices) {
            if (aiIndex.dataStream() ? aiIndex.dest().equals(dataStream) : aiIndex.dest().equals(index)) {
                return aiIndex;
            }
        }
        return null;
    }

    private static String documentId(Hit hit) {
        return text(hit.source(), ID.getPreferredName());
    }

    /**
     * Turns the reranked hits into results, in rank order. A memory or a data stream AI index document is kept only when the hit is its
     * latest revision. A forgotten memory, a memory that moved out of the requested sessions, a resent copy of an event, and a hit
     * without content are dropped.
     */
    static List<RecallAction.Result> toResults(
        List<Hit> hits,
        List<AiIndex> aiIndices,
        Map<String, Map<String, LatestRevision>> latest,
        Set<String> sessionIds
    ) {
        List<RecallAction.Result> results = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (Hit hit : hits) {
            Map<String, Object> source = hit.source();
            String content = text(source, CONTENT.getPreferredName());
            if (content == null) {
                continue;
            }
            if (hit.index().startsWith(".ds-" + CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME)) {
                String id = documentId(hit);
                LatestRevision revision = id == null
                    ? null
                    : latest.getOrDefault(CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME, Map.of()).get(id);
                if (revision == null || revision.docId().equals(hit.docId()) == false || source.get(DELETED_AT_FIELD) != null) {
                    continue;
                }
                String sessionId = (String) source.get(SESSION_ID.getPreferredName());
                if (sessionIds.isEmpty() == false && sessionIds.contains(sessionId) == false) {
                    continue;
                }
                results.add(
                    new RecallAction.Result(
                        id,
                        sessionId,
                        RecallAction.SESSION_MEMORY,
                        (String) source.get(TIMESTAMP_FIELD),
                        null,
                        content,
                        attributes(source)
                    )
                );
            } else if (hit.index().startsWith(".ds-" + CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME)) {
                String id = documentId(hit);
                String sessionId = text(source, SESSION_ID.getPreferredName());
                String role = text(source, SaveEventAction.EVENT_TYPE);
                String eventAt = text(source, SaveEventAction.EVENT_AT);
                if (id == null
                    || sessionId == null
                    || role == null
                    || eventAt == null
                    || SEARCHABLE_EVENT_TYPES.contains(role) == false
                    || seen.add(sessionId + "\u0000" + id) == false) {
                    continue;
                }
                results.add(new RecallAction.Result(id, sessionId, RecallAction.SESSION_EVENTS, eventAt, role, content, null));
            } else {
                AiIndex aiIndex = aiIndexOf(hit.index(), aiIndices);
                if (aiIndex == null) {
                    continue;
                }
                String id = documentId(hit);
                if (aiIndex.dataStream()) {
                    LatestRevision revision = id == null ? null : latest.getOrDefault(aiIndex.dest(), Map.of()).get(id);
                    if (id != null && (revision == null || revision.docId().equals(hit.docId()) == false)) {
                        continue;
                    }
                }
                String date = text(source, "updated_at");
                results.add(
                    new RecallAction.Result(
                        id == null ? hit.docId() : id,
                        null,
                        RecallAction.AI_INDEX_PREFIX + aiIndex.id(),
                        date == null ? text(source, TIMESTAMP_FIELD) : date,
                        null,
                        content,
                        attributes(source)
                    )
                );
            }
        }
        return results;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> attributes(Map<String, Object> source) {
        return source.get(ATTRIBUTES.getPreferredName()) instanceof Map<?, ?> attributes && attributes.isEmpty() == false
            ? (Map<String, Object>) attributes
            : null;
    }

    private static String text(Map<String, Object> source, String field) {
        return source.get(field) instanceof String value && value.isBlank() == false ? value : null;
    }

    private long took(long startedAt) {
        return Math.max(0, threadPool.rawRelativeTimeInMillis() - startedAt);
    }
}
