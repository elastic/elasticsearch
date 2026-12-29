/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.lucene.util.CollectionUtil;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.RemoteClusterActionType;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver.ResolvedExpression;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.logging.activity.QueryCaptureContext;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.node.ResponseCollectorService;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/**
 * An internal search shards API performs the can_match phase and returns target shards of indices that might match a query.
 */
public class TransportSearchShardsAction extends TransportAction<SearchShardsRequest, SearchShardsResponse> {

    public static final String NAME = "indices:admin/search/search_shards";
    public static final ActionType<SearchShardsResponse> TYPE = new ActionType<>(NAME);
    public static final RemoteClusterActionType<SearchShardsResponse> REMOTE_TYPE = new RemoteClusterActionType<>(
        NAME,
        SearchShardsResponse::new
    );
    private final TransportService transportService;
    private final TransportSearchAction transportSearchAction;
    private final SearchService searchService;
    private final RemoteClusterService remoteClusterService;
    private final ClusterService clusterService;
    private final SearchTransportService searchTransportService;
    private final ProjectResolver projectResolver;
    private final IndexNameExpressionResolver indexNameExpressionResolver;
    private final ThreadPool threadPool;
    private final SearchResponseMetrics searchResponseMetrics;
    private final ResponseCollectorService responseCollectorService;

    @Inject
    @SuppressWarnings("this-escape")
    public TransportSearchShardsAction(
        TransportService transportService,
        SearchService searchService,
        ActionFilters actionFilters,
        ClusterService clusterService,
        TransportSearchAction transportSearchAction,
        SearchTransportService searchTransportService,
        ProjectResolver projectResolver,
        IndexNameExpressionResolver indexNameExpressionResolver,
        SearchResponseMetrics searchResponseMetrics,
        ResponseCollectorService responseCollectorService
    ) {
        super(
            TYPE.name(),
            actionFilters,
            transportService.getTaskManager(),
            transportService.getThreadPool().executor(ThreadPool.Names.SEARCH_COORDINATION)
        );
        transportService.registerRequestHandler(
            TYPE.name(),
            transportService.getThreadPool().executor(ThreadPool.Names.SEARCH_COORDINATION),
            false,
            true,
            SearchShardsRequest::new,
            (request, channel, task) -> {
                request.setIncludeSkippedShardsInIterators(
                    channel.getVersion().supports(SearchShardsResponse.SEARCH_SHARDS_NUM_SKIPPED2) == false
                );
                executeDirect(task, request, new ChannelActionListener<>(channel));
            }
        );
        this.transportService = transportService;
        this.transportSearchAction = transportSearchAction;
        this.searchService = searchService;
        this.remoteClusterService = transportService.getRemoteClusterService();
        this.clusterService = clusterService;
        this.searchTransportService = searchTransportService;
        this.projectResolver = projectResolver;
        this.indexNameExpressionResolver = indexNameExpressionResolver;
        this.threadPool = transportService.getThreadPool();
        this.searchResponseMetrics = searchResponseMetrics;
        this.responseCollectorService = responseCollectorService;
    }

    @Override
    protected void doExecute(Task task, SearchShardsRequest searchShardsRequest, ActionListener<SearchShardsResponse> listener) {
        searchShards(task, searchShardsRequest, listener);
    }

    /**
     * Notes that this method does not perform authorization for the search shards action.
     * Callers must ensure that the request was properly authorized before calling this method.
     */
    public void searchShards(Task task, SearchShardsRequest searchShardsRequest, ActionListener<SearchShardsResponse> listener) {
        searchShards(task, searchShardsRequest, responseCollectorService, searchTransportService::getPendingSearchRequests, listener);
    }

    /**
     * Like {@link #searchShards(Task, SearchShardsRequest, ActionListener)}, but adaptive replica selection ranks the copies of
     * each shard by {@code collector} and {@code pendingRequests} instead of by the statistics of {@code _search}. For callers
     * whose requests to the data nodes are not {@code _search} requests, so the statistics of {@code _search} never see their load.
     * It doesn't authorize the request either.
     *
     * @param pendingRequests supplies the requests in flight per node id, a copy that the ranking changes
     */
    public void searchShards(
        Task task,
        SearchShardsRequest searchShardsRequest,
        ResponseCollectorService collector,
        Supplier<Map<String, Long>> pendingRequests,
        ActionListener<SearchShardsResponse> listener
    ) {
        final long relativeStartNanos = System.nanoTime();
        SearchRequest original = new SearchRequest(searchShardsRequest.indices()).indicesOptions(searchShardsRequest.indicesOptions())
            .routing(searchShardsRequest.routing())
            .setRoutingFromSlice(searchShardsRequest.isRoutingFromSlice())
            .preference(searchShardsRequest.preference())
            .allowPartialSearchResults(searchShardsRequest.allowPartialSearchResults());
        if (searchShardsRequest.query() != null) {
            original.source(new SearchSourceBuilder().query(searchShardsRequest.query()));
        }
        final TransportSearchAction.SearchTimeProvider timeProvider = new TransportSearchAction.SearchTimeProvider(
            original.getOrCreateAbsoluteStartMillis(),
            relativeStartNanos,
            System::nanoTime
        );

        final ClusterState clusterState = clusterService.state();
        final ProjectState project = projectResolver.getProjectState(clusterState);
        final ResolvedIndices resolvedIndices = ResolvedIndices.resolveWithIndicesRequest(
            searchShardsRequest,
            project.metadata(),
            indexNameExpressionResolver,
            remoteClusterService,
            timeProvider.absoluteStartMillis()
        );
        if (resolvedIndices.getRemoteClusterIndices().isEmpty() == false) {
            throw new UnsupportedOperationException("search_shards API doesn't support remote indices " + searchShardsRequest);
        }

        // Set CCS minimize round-trips to null since search shards requests are guaranteed to only reference local indices
        final QueryRewriteContext rewriteContext = searchService.getRewriteContext(
            timeProvider::absoluteStartMillis,
            clusterState.getMinTransportVersion(),
            searchShardsRequest.clusterAlias(),
            resolvedIndices,
            null,
            null
        );
        Rewriteable.rewriteAndFetch(
            original,
            rewriteContext,
            threadPool.executor(ThreadPool.Names.SEARCH_COORDINATION),
            rewriteContext.holdLookupsUntilCompleted(listener).delegateFailureAndWrap((delegate, searchRequest) -> {
                Index[] concreteIndices = resolvedIndices.getConcreteLocalIndices();
                TransportSearchAction.validateAndResolveSearchSliceRouting(
                    searchRequest,
                    resolvedIndices.getConcreteLocalIndicesMetadata(),
                    searchRequest.indices()
                );
                final Set<ResolvedExpression> indicesAndAliases = indexNameExpressionResolver.resolveExpressionsIgnoringRemotes(
                    project.metadata(),
                    searchRequest.indices()
                );
                final Map<String, AliasFilter> aliasFilters = transportSearchAction.buildIndexAliasFilters(
                    project,
                    indicesAndAliases,
                    concreteIndices
                );
                String[] concreteIndexNames = Arrays.stream(concreteIndices).map(Index::getName).toArray(String[]::new);
                List<SearchShardIterator> shardIts = transportSearchAction.getLocalShardsIterator(
                    project,
                    searchRequest,
                    searchShardsRequest.clusterAlias(),
                    indicesAndAliases,
                    concreteIndexNames,
                    collector,
                    pendingRequests.get(),
                    false
                );
                if (SearchService.canRewriteToMatchNone(searchRequest.source()) == false) {
                    CollectionUtil.timSort(shardIts);
                    delegate.onResponse(
                        new SearchShardsResponse(
                            toGroups(shardIts),
                            0,
                            project.cluster().nodes().getAllNodes(),
                            aliasFilters,
                            searchShardsRequest.getResolvedIndexExpressions()
                        )
                    );
                } else {
                    // system searches are not recorded, as in TransportSearchAction
                    final Map<String, Object> searchRequestAttributes = QueryCaptureContext.isSystemSearch(
                        searchRequest.indices(),
                        indexNameExpressionResolver.getSystemNamePredicate()
                    ) ? null : SearchRequestAttributesExtractor.extractAttributes(searchRequest, concreteIndexNames);
                    CanMatchPreFilterSearchPhase.execute(logger, searchTransportService, (clusterAlias, node) -> {
                        assert Objects.equals(clusterAlias, searchShardsRequest.clusterAlias());
                        return transportService.getConnection(project.cluster().nodes().get(node));
                    },
                        aliasFilters,
                        Map.of(),
                        threadPool.executor(ThreadPool.Names.SEARCH_COORDINATION),
                        searchRequest,
                        shardIts,
                        timeProvider,
                        (SearchTask) task,
                        false,
                        searchService.getCoordinatorRewriteContextProvider(timeProvider::absoluteStartMillis),
                        searchResponseMetrics,
                        searchRequestAttributes,
                        searchShardsRequest.includeSkippedShardsInIterators(),
                        clusterState
                    )
                        .addListener(
                            delegate.map(
                                canMatchResult -> new SearchShardsResponse(
                                    toGroups(canMatchResult.iterators()),
                                    CollectionUtils.sumIntValues(canMatchResult.skippedByClusterAlias()),
                                    project.cluster().nodes().getAllNodes(),
                                    aliasFilters,
                                    searchShardsRequest.getResolvedIndexExpressions()
                                )
                            )
                        );
                }
            })
        );
    }

    private static List<SearchShardsGroup> toGroups(List<SearchShardIterator> shardIts) {
        List<SearchShardsGroup> groups = new ArrayList<>(shardIts.size());
        for (SearchShardIterator shardIt : shardIts) {
            groups.add(
                new SearchShardsGroup(shardIt.shardId(), shardIt.getTargetNodeIds(), shardIt.skip(), shardIt.getSplitShardCountSummary())
            );
        }
        return groups;
    }
}
