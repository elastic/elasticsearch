/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.logging.activity.QueryCaptureContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.search.scheduling.SearchMemoryMetrics;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.xcontent.ToXContent;

import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

public class SearchCaptureContext extends QueryCaptureContext {
    public static final String TYPE = "dsl";
    private final SearchRequest request;
    private final @Nullable SearchSourceBuilder rewrittenSource;
    private final @Nullable SearchResponse response;
    private final NamedWriteableRegistry namedWriteableRegistry;
    // What the shards reported before the search failed, as it has no response
    private final DirectoryMetrics failedDirectoryMetrics;
    // Cached index names
    private String[] indexNames = null;

    SearchCaptureContext(
        Task task,
        NamedWriteableRegistry namedWriteableRegistry,
        SearchRequest request,
        @Nullable SearchSourceBuilder rewrittenSource,
        @Nullable SearchResponse response,
        long tookInNanos,
        Exception error
    ) {
        super(task, TYPE, tookInNanos, error);
        this.request = request;
        this.rewrittenSource = rewrittenSource;
        this.response = response;
        this.namedWriteableRegistry = namedWriteableRegistry;
        this.failedDirectoryMetrics = response == null && task instanceof SearchTask searchTask
            ? searchTask.directoryMetricsSoFar()
            : DirectoryMetrics.EMPTY;
    }

    SearchCaptureContext(
        Task task,
        NamedWriteableRegistry namedWriteableRegistry,
        SearchRequest request,
        long tookInNanos,
        Exception error
    ) {
        this(task, namedWriteableRegistry, request, null, null, tookInNanos, error);
    }

    /**
     * The source of the request as the user sent it.
     * Unlike {@link #getRewrittenSource()} which may have been modified by the rewrite.
     */
    @Nullable
    public SearchSourceBuilder getRequestSource() {
        return request.source();
    }

    /**
     * The request as it was received, before it was rewritten.
     */
    public SearchRequest getRequest() {
        return request;
    }

    /**
     * The response, or {@code null} if the search failed. It is ref-counted and may be released once the sinks have handled
     * the context, so whatever a sink needs of it is copied while handling it.
     */
    @Nullable
    public SearchResponse getResponse() {
        return response;
    }

    /**
     * The task of the search, or {@code null} if it does not run as a {@link SearchTask}.
     */
    @Nullable
    SearchTask searchTask() {
        return getTask() instanceof SearchTask searchTask ? searchTask : null;
    }

    /**
     * The source after coordinator rewrite, including inference results held by semantic query builders and vectors computed
     * from query vector builders. If rewriting changed nothing it is the same object as {@link #getRequestSource()}.
     * Consumers must treat the source as read-only.
     */
    @Nullable
    public SearchSourceBuilder getRewrittenSource() {
        return rewrittenSource;
    }

    /** The user's query (see {@link #getRequestSource()}) rendered with {@code params}, which select how float vectors are written. */
    @Override
    public String getQuery(ToXContent.Params params) {
        var source = getRequestSource();
        if (source == null) {
            return "{}";
        } else {
            return source.toString(params);
        }
    }

    @Override
    public int getResultCount() {
        if (response == null || response.getHits() == null || response.getHits().getHits() == null) {
            return 0;
        }
        return response.getHits().getHits().length;
    }

    TotalHits getTotalHits() {
        if (response == null || response.getHits() == null) {
            return null;
        }
        return response.getHits().getTotalHits();
    }

    String[] getIndexNames() {
        if (indexNames == null) {
            indexNames = indexNames(request, namedWriteableRegistry);
        }
        return indexNames;
    }

    /** The indices a search targets: those of its point in time, if it has one. */
    static String[] indexNames(SearchRequest request, NamedWriteableRegistry namedWriteableRegistry) {
        if (request.pointInTimeBuilder() == null) {
            return request.indices();
        }
        return request.pointInTimeBuilder().getSearchContextId(namedWriteableRegistry).getActualIndices();
    }

    @Override
    public boolean isTimedOut() {
        return response != null && response.isTimedOut();
    }

    @Override
    public boolean isCancelled() {
        return getTask() instanceof SearchTask searchTask ? searchTask.isCancelledByCaller() : super.isCancelled();
    }

    @Override
    public String[] getIndices() {
        return getIndexNames();
    }

    public boolean hasAggregations() {
        return response != null && response.hasAggregations();
    }

    /**
     * The search load, CPU time and waiting of the search, or {@code null} if it reported none.
     */
    @Nullable
    SearchLoadMetrics getSearchLoad() {
        return directoryMetrics().metrics(SearchLoadMetrics.NAME) instanceof SearchLoadMetrics metrics ? metrics : null;
    }

    /**
     * The peak memory of the search, or {@code null} if it reported none.
     */
    @Nullable
    SearchMemoryMetrics getSearchMemory() {
        return directoryMetrics().metrics(SearchMemoryMetrics.NAME) instanceof SearchMemoryMetrics metrics ? metrics : null;
    }

    DirectoryMetrics directoryMetrics() {
        return response == null ? failedDirectoryMetrics : response.getDirectoryMetrics();
    }

    @Override
    public Optional<ShardInfo> shardInfo() {
        return Optional.ofNullable(response)
            .map(response -> new ShardInfo(response.getSuccessfulShards(), response.getSkippedShards(), response.getFailedShards()));
    }

    // CCS stuff

    /**
     * Non-null alias means the request is from a remote cluster.
     */
    public boolean isFromRemote() {
        return request.getLocalClusterAlias() != null;
    }

    @Override
    public Map<String, String> getClusters() {
        if (response == null) {
            return Map.of();
        }
        var clusters = response.getClusters();
        return clusters.getClusterAliases()
            .stream()
            .collect(Collectors.toMap(Function.identity(), alias -> clusters.getCluster(alias).getStatus().toString()));
    }
}
