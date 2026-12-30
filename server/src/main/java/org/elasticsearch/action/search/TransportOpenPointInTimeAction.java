/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.ResolvedIndexExpression;
import org.elasticsearch.action.ResolvedIndexExpressions;
import org.elasticsearch.action.admin.indices.resolve.ResolveIndexAction;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.GroupedActionListener;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.crossproject.CrossProjectIndexResolutionValidator;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.crossproject.SearchPlanningPhaseResolutionResult;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportActionProxy;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Executor;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

import static org.elasticsearch.search.crossproject.CrossProjectIndexResolutionValidator.indicesOptionsForCrossProjectFanout;
import static org.elasticsearch.transport.RemoteClusterAware.buildRemoteIndexName;

public class TransportOpenPointInTimeAction extends HandledTransportAction<OpenPointInTimeRequest, OpenPointInTimeResponse> {

    private static final Logger logger = LogManager.getLogger(TransportOpenPointInTimeAction.class);

    public static final String OPEN_SHARD_READER_CONTEXT_NAME = "indices:data/read/open_reader_context";
    public static final ActionType<OpenPointInTimeResponse> TYPE = new ActionType<>("indices:data/read/open_point_in_time");

    private final TransportSearchAction transportSearchAction;
    private final SearchTransportService searchTransportService;
    private final NamedWriteableRegistry namedWriteableRegistry;
    private final TransportService transportService;
    private final SearchService searchService;
    private final SearchResponseMetrics searchResponseMetrics;
    private final CrossProjectModeDecider crossProjectModeDecider;
    private final TimeValue forceConnectTimeoutSecs;

    @Inject
    public TransportOpenPointInTimeAction(
        TransportService transportService,
        SearchService searchService,
        ActionFilters actionFilters,
        TransportSearchAction transportSearchAction,
        SearchTransportService searchTransportService,
        NamedWriteableRegistry namedWriteableRegistry,
        ClusterService clusterService,
        SearchResponseMetrics searchResponseMetrics,
        CrossProjectModeDecider crossProjectModeDecider
    ) {
        super(TYPE.name(), transportService, actionFilters, OpenPointInTimeRequest::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.transportService = transportService;
        this.transportSearchAction = transportSearchAction;
        this.searchService = searchService;
        this.searchTransportService = searchTransportService;
        this.namedWriteableRegistry = namedWriteableRegistry;
        this.searchResponseMetrics = searchResponseMetrics;
        this.crossProjectModeDecider = crossProjectModeDecider;
        this.forceConnectTimeoutSecs = clusterService.getSettings()
            .getAsTime("search.ccs.force_connect_timeout", TimeValue.timeValueSeconds(3L));
        transportService.registerRequestHandler(
            OPEN_SHARD_READER_CONTEXT_NAME,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            ShardOpenReaderRequest::new,
            new ShardOpenReaderRequestHandler()
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            OPEN_SHARD_READER_CONTEXT_NAME,
            false,
            ShardOpenReaderResponse::new,
            namedWriteableRegistry
        );
    }

    @Override
    protected void doExecute(Task task, OpenPointInTimeRequest request, ActionListener<OpenPointInTimeResponse> listener) {
        final boolean resolveCrossProject = crossProjectModeDecider.resolvesCrossProject(request);
        if (resolveCrossProject) {
            executeOpenPitCrossProject((SearchTask) task, request, listener);
        } else {
            executeOpenPit((SearchTask) task, request, listener);
        }
    }

    private void executeOpenPitCrossProject(
        SearchTask task,
        OpenPointInTimeRequest request,
        ActionListener<OpenPointInTimeResponse> listener
    ) {
        String[] indices = request.indices();
        IndicesOptions originalIndicesOptions = request.indicesOptions();
        // in CPS before executing the open pit request we need to get index resolution and possibly throw based on merged project view
        // rules. This should happen only if either ignore_unavailable or allow_no_indices is set to false (strict).
        // If instead both are true we can continue with the "normal" pit execution.
        if (originalIndicesOptions.ignoreUnavailable() && originalIndicesOptions.allowNoIndices()) {
            // lenient indicesOptions thus execute standard pit
            executeOpenPit(task, request, listener);
            return;
        }

        // ResolvedIndexExpression for the origin cluster (only) as determined by the Security Action Filter
        final ResolvedIndexExpressions localResolvedIndexExpressions = request.getResolvedIndexExpressions();

        RemoteClusterService remoteClusterService = searchTransportService.getRemoteClusterService();
        final Map<String, OriginalIndices> indicesPerCluster = remoteClusterService.groupIndices(
            indicesOptionsForCrossProjectFanout(originalIndicesOptions),
            indices
        );
        // local indices resolution was already taken care of by the Security Action Filter
        indicesPerCluster.remove(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);

        if (indicesPerCluster.isEmpty()) {
            // for CPS requests that are targeting origin only, could be because of project_routing or other reasons, execute standard pit.
            // Without a security filter there is no local resolution to validate; a null list would throw inside the validator.
            if (localResolvedIndexExpressions != null) {
                final Exception ex = CrossProjectIndexResolutionValidator.validate(
                    originalIndicesOptions,
                    request.getProjectRouting(),
                    localResolvedIndexExpressions,
                    Map.of(),
                    Map.of()
                );
                if (ex != null) {
                    listener.onFailure(ex);
                    return;
                }
            }
            executeOpenPit(task, request, listener);
            return;
        }

        // CPS
        final int linkedProjectsToQuery = indicesPerCluster.size();
        ActionListener<Collection<Map.Entry<String, SearchPlanningPhaseResolutionResult>>> responsesListener = listener
            .delegateFailureAndWrap((l, responses) -> {
                Map<String, ResolvedIndexExpressions> resolvedRemoteExpressions = new HashMap<>();
                Map<String, Exception> remoteExceptions = new HashMap<>();

                for (var entry : responses) {
                    if (entry.getValue().response() instanceof ResolveIndexAction.Response response) {
                        resolvedRemoteExpressions.put(entry.getKey(), response.getResolvedIndexExpressions());
                    } else {
                        remoteExceptions.put(entry.getKey(), entry.getValue().error());
                    }
                }
                final Exception ex = CrossProjectIndexResolutionValidator.validate(
                    originalIndicesOptions,
                    request.getProjectRouting(),
                    localResolvedIndexExpressions,
                    resolvedRemoteExpressions,
                    remoteExceptions
                );
                if (ex != null) {
                    listener.onFailure(ex);
                    return;
                }
                Set<String> collectedIndices = new HashSet<>(indices.length);

                for (Map.Entry<String, ResolvedIndexExpressions> resolvedRemoteExpressionEntry : resolvedRemoteExpressions.entrySet()) {
                    String remoteAlias = resolvedRemoteExpressionEntry.getKey();
                    for (ResolvedIndexExpression expression : resolvedRemoteExpressionEntry.getValue().expressions()) {
                        ResolvedIndexExpression.LocalExpressions oneRemoteExpression = expression.localExpressions();
                        if (false == oneRemoteExpression.indices().isEmpty()
                            && oneRemoteExpression
                                .localIndexResolutionResult() == ResolvedIndexExpression.LocalIndexResolutionResult.SUCCESS) {
                            collectedIndices.addAll(
                                oneRemoteExpression.indices()
                                    .stream()
                                    .map(i -> buildRemoteIndexName(remoteAlias, i))
                                    .collect(Collectors.toSet())
                            );
                        }
                    }
                }
                if (localResolvedIndexExpressions != null) { // this should never be null in CPS
                    collectedIndices.addAll(localResolvedIndexExpressions.getLocalIndicesList());
                }
                List<String> pitIndices = new ArrayList<>(collectedIndices);
                // A failed project's expressions keep their order: an exclusion only applies to the expressions before it.
                for (String remoteAlias : remoteExceptions.keySet()) {
                    for (String index : indicesPerCluster.get(remoteAlias).indices()) {
                        pitIndices.add(buildRemoteIndexName(remoteAlias, index));
                    }
                }
                request.indices(pitIndices.toArray(String[]::new));
                executeOpenPit(task, request, listener);
            });
        ActionListener<Map.Entry<String, SearchPlanningPhaseResolutionResult>> groupedListener = new GroupedActionListener<>(
            linkedProjectsToQuery,
            responsesListener
        );

        // make CPS calls
        for (Map.Entry<String, OriginalIndices> remoteClusterIndices : indicesPerCluster.entrySet()) {
            String clusterAlias = remoteClusterIndices.getKey();
            OriginalIndices originalIndices = remoteClusterIndices.getValue();
            IndicesOptions relaxedFanoutIdxOptions = originalIndices.indicesOptions(); // from indicesOptionsForCrossProjectFanout
            ResolveIndexAction.Request remoteRequest = new ResolveIndexAction.Request(originalIndices.indices(), relaxedFanoutIdxOptions);

            SubscribableListener<Transport.Connection> connectionListener = new SubscribableListener<>();
            connectionListener.addTimeout(forceConnectTimeoutSecs, transportService.getThreadPool(), EsExecutors.DIRECT_EXECUTOR_SERVICE);

            connectionListener.addListener(groupedListener.delegateResponse((l, failure) -> {
                logger.info("failed to resolve indices on remote cluster [" + clusterAlias + "]", failure);
                l.onResponse(Map.entry(clusterAlias, new SearchPlanningPhaseResolutionResult(null, failure)));
            })
                .delegateFailure(
                    (delegate, connection) -> transportService.sendRequest(
                        connection,
                        ResolveIndexAction.REMOTE_TYPE.name(),
                        remoteRequest,
                        TransportRequestOptions.EMPTY,
                        new ActionListenerResponseHandler<>(groupedListener.delegateResponse((l, failure) -> {
                            logger.info("Error occurred on remote cluster [" + clusterAlias + "]", failure);
                            delegate.onResponse(Map.entry(clusterAlias, new SearchPlanningPhaseResolutionResult(null, failure)));
                        })
                            .map(
                                resolveIndexResponse -> Map.entry(
                                    clusterAlias,
                                    new SearchPlanningPhaseResolutionResult(resolveIndexResponse, null)
                                )
                            ), ResolveIndexAction.Response::new, EsExecutors.DIRECT_EXECUTOR_SERVICE)
                    )
                ));

            remoteClusterService.maybeEnsureConnectedAndGetConnection(clusterAlias, true, connectionListener);
        }
    }

    private void executeOpenPit(SearchTask task, OpenPointInTimeRequest request, ActionListener<OpenPointInTimeResponse> listener) {
        final SearchRequest searchRequest = new SearchRequest().indices(request.indices())
            .indicesOptions(request.indicesOptions())
            .preference(request.preference())
            .allowPartialSearchResults(request.allowPartialSearchResults())
            .source(new SearchSourceBuilder().query(request.indexFilter()))
            .routing(request.routing())
            .setRoutingFromSlice(request.isRoutingFromSlice());
        searchRequest.setMaxConcurrentShardRequests(request.maxConcurrentShardRequests());
        searchRequest.setCcsMinimizeRoundtrips(false);

        transportSearchAction.executeOpenPit(task, searchRequest, listener.map(r -> {
            assert r.pointInTimeId() != null : r;
            return new OpenPointInTimeResponse(
                r.pointInTimeId(),
                r.getTotalShards(),
                r.getSuccessfulShards(),
                r.getFailedShards(),
                r.getSkippedShards(),
                r.getClusters()
            );
        }), searchListener -> new OpenPointInTimePhase(request, searchListener));
    }

    private final class OpenPointInTimePhase implements TransportSearchAction.SearchPhaseProvider {
        private final OpenPointInTimeRequest pitRequest;
        private final ActionListener<SearchResponse> listener;

        OpenPointInTimePhase(OpenPointInTimeRequest pitRequest, ActionListener<SearchResponse> listener) {
            this.pitRequest = pitRequest;
            this.listener = listener;
        }

        @Override
        public void runNewSearchPhase(
            SearchTask task,
            SearchRequest searchRequest,
            Executor executor,
            List<SearchShardIterator> shardIterators,
            Map<String, Integer> skippedByClusterAlias,
            TransportSearchAction.SearchTimeProvider timeProvider,
            BiFunction<String, String, Transport.Connection> connectionLookup,
            ClusterState clusterState,
            Map<String, AliasFilter> aliasFilter,
            Map<String, Float> concreteIndexBoosts,
            boolean preFilter,
            ThreadPool threadPool,
            SearchResponse.Clusters clusters,
            Map<String, Object> searchRequestAttributes
        ) {
            // Note: remote shards are prefiltered via can match as part of search shards. They don't need additional pre-filtering and
            // that is signaled to the local can match through the SearchShardIterator#prefiltered flag. Local shards do need to go
            // through the local can match phase.
            if (SearchService.canRewriteToMatchNone(searchRequest.source())) {
                CanMatchPreFilterSearchPhase.execute(
                    logger,
                    searchTransportService,
                    connectionLookup,
                    aliasFilter,
                    concreteIndexBoosts,
                    threadPool.executor(ThreadPool.Names.SEARCH_COORDINATION),
                    searchRequest,
                    shardIterators,
                    timeProvider,
                    task,
                    false,
                    searchService.getCoordinatorRewriteContextProvider(timeProvider::absoluteStartMillis),
                    searchResponseMetrics,
                    searchRequestAttributes,
                    false,
                    clusterState
                ).addListener(listener.delegateFailureAndWrap((searchResponseActionListener, canMatchResult) -> {
                    skippedByClusterAlias.forEach(
                        (cluster, count) -> canMatchResult.skippedByClusterAlias().merge(cluster, count, Integer::sum)
                    );

                    runOpenPointInTimePhase(
                        task,
                        searchRequest,
                        executor,
                        canMatchResult.iterators(),
                        canMatchResult.skippedByClusterAlias(),
                        timeProvider,
                        connectionLookup,
                        clusterState,
                        aliasFilter,
                        concreteIndexBoosts,
                        clusters,
                        searchRequestAttributes
                    );
                }));
            } else {
                runOpenPointInTimePhase(
                    task,
                    searchRequest,
                    executor,
                    shardIterators,
                    skippedByClusterAlias,
                    timeProvider,
                    connectionLookup,
                    clusterState,
                    aliasFilter,
                    concreteIndexBoosts,
                    clusters,
                    searchRequestAttributes
                );
            }
        }

        void runOpenPointInTimePhase(
            SearchTask task,
            SearchRequest searchRequest,
            Executor executor,
            List<SearchShardIterator> shardIterators,
            Map<String, Integer> skippedByClusterAlias,
            TransportSearchAction.SearchTimeProvider timeProvider,
            BiFunction<String, String, Transport.Connection> connectionLookup,
            ClusterState clusterState,
            Map<String, AliasFilter> aliasFilter,
            Map<String, Float> concreteIndexBoosts,
            SearchResponse.Clusters clusters,
            Map<String, Object> searchRequestAttributes
        ) {
            assert searchRequest.getMaxConcurrentShardRequests() == pitRequest.maxConcurrentShardRequests()
                : searchRequest.getMaxConcurrentShardRequests() + " != " + pitRequest.maxConcurrentShardRequests();
            TransportVersion minTransportVersion = clusterState.getMinTransportVersion();
            final Map<String, RemoteNames> remoteNames = remoteNames(pitRequest, shardIterators);
            new AbstractSearchAsyncAction<>(
                "open_pit",
                logger,
                namedWriteableRegistry,
                searchTransportService,
                searchService.getBigArrays(),
                connectionLookup,
                aliasFilter,
                concreteIndexBoosts,
                executor,
                searchRequest,
                listener,
                shardIterators,
                skippedByClusterAlias,
                timeProvider,
                clusterState,
                task,
                new ArraySearchPhaseResults<>(shardIterators.size()),
                searchService.getCircuitBreaker(),
                searchRequest.getMaxConcurrentShardRequests(),
                clusters,
                searchResponseMetrics,
                searchRequestAttributes,
                false
            ) {
                @Override
                public void sendSearchResponse(SearchResponseSections internalSearchResponse, AtomicArray<SearchPhaseResult> queryResults) {
                    finalizeClusterStatuses(clusters, shardsIts, skippedByClusterAlias, buildShardFailures(), timeProvider);
                    super.sendSearchResponse(internalSearchResponse, queryResults);
                }

                @Override
                protected void executePhaseOnShard(
                    SearchShardIterator shardIt,
                    Transport.Connection connection,
                    SearchActionListener<SearchPhaseResult> phaseListener
                ) {
                    transportService.sendChildRequest(
                        connection,
                        OPEN_SHARD_READER_CONTEXT_NAME,
                        new ShardOpenReaderRequest(
                            shardIt.shardId(),
                            namesToOpen(shardIt, remoteNames),
                            pitRequest.keepAlive(),
                            shardIt.getSplitShardCountSummary()
                        ),
                        task,
                        new ActionListenerResponseHandler<>(
                            phaseListener,
                            ShardOpenReaderResponse::new,
                            TransportResponseHandler.TRANSPORT_WORKER
                        )
                    );
                }

                @Override
                protected SearchPhase getNextPhase() {
                    return new SearchPhase(getName()) {
                        @Override
                        protected void run() {
                            sendSearchResponse(SearchResponseSections.EMPTY_WITH_TOTAL_HITS, results.getAtomicArray());
                        }
                    };
                }

                @Override
                protected BytesReference buildSearchContextId(List<ShardSearchFailure> failures) {
                    return SearchContextId.encode(results.getAtomicArray().asList(), aliasFilter, minTransportVersion, failures);
                }
            }.start();
        }

        /**
         * Finalizes per-cluster statuses in {@code clusters} after all shard-level PIT open requests complete.
         * <p>
         * {@link CCSSingleCoordinatorSearchProgressListener} drives the same finalization for {@code _search}
         * (minimize_roundtrips=false), but its callbacks ({@code onListShards}, {@code onQueryResult},
         * {@code onFinalReduce}) are never invoked for PIT open because the anonymous
         * {@link AbstractSearchAsyncAction} uses {@link ArraySearchPhaseResults} and has no reduce step.
         * This method performs an equivalent one-shot update once all shards have responded.
         */
        private static void finalizeClusterStatuses(
            SearchResponse.Clusters clusters,
            List<SearchShardIterator> shardsIts,
            Map<String, Integer> skippedByClusterAlias,
            List<ShardSearchFailure> shardFailures,
            TransportSearchAction.SearchTimeProvider timeProvider
        ) {
            if (clusters.hasClusterObjects() == false) {
                return;
            }
            Map<String, Integer> totalByCluster = new HashMap<>();
            for (SearchShardIterator shardIt : shardsIts) {
                String alias = shardIt.getClusterAlias() != null ? shardIt.getClusterAlias() : RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
                totalByCluster.merge(alias, 1, Integer::sum);
            }
            skippedByClusterAlias.forEach((alias, count) -> totalByCluster.merge(alias, count, Integer::sum));

            Map<String, Integer> failedByCluster = new HashMap<>();
            Map<String, List<ShardSearchFailure>> failuresByCluster = new HashMap<>();
            for (ShardSearchFailure failure : shardFailures) {
                SearchShardTarget shard = failure.shard();
                String alias = (shard == null || shard.getClusterAlias() == null)
                    ? RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY
                    : shard.getClusterAlias();
                failedByCluster.merge(alias, 1, Integer::sum);
                failuresByCluster.computeIfAbsent(alias, k -> new ArrayList<>()).add(failure);
            }

            long tookInMillis = timeProvider.buildTookInMillis();
            for (String alias : totalByCluster.keySet()) {
                clusters.swapCluster(alias, (k, v) -> {
                    if (v == null || v.getStatus() != SearchResponse.Cluster.Status.RUNNING) {
                        return v;
                    }
                    int total = totalByCluster.get(alias);
                    int failed = failedByCluster.getOrDefault(alias, 0);
                    int skipped = skippedByClusterAlias.getOrDefault(alias, 0);
                    int successful = total - failed;
                    SearchResponse.Cluster.Status status;
                    if (failed == 0) {
                        status = SearchResponse.Cluster.Status.SUCCESSFUL;
                    } else if (successful == skipped) {
                        // all non-skipped shards failed
                        status = v.isSkipUnavailable() ? SearchResponse.Cluster.Status.SKIPPED : SearchResponse.Cluster.Status.FAILED;
                    } else {
                        status = SearchResponse.Cluster.Status.PARTIAL;
                    }
                    SearchResponse.Cluster.Builder builder = new SearchResponse.Cluster.Builder(v).setStatus(status)
                        .setTotalShards(total)
                        .setSuccessfulShards(successful)
                        .setSkippedShards(skipped)
                        .setFailedShards(failed)
                        .setTook(new TimeValue(tookInMillis));
                    List<ShardSearchFailure> clusterFailures = failuresByCluster.get(alias);
                    if (clusterFailures != null) {
                        builder.setFailures(clusterFailures);
                    }
                    return builder.build();
                });
            }
        }
    }

    /**
     * The names a request opens the shards of one remote cluster with. Each of them is authorized there, since the cluster listed
     * its shards for them.
     *
     * @param requested  every name in the request
     * @param notAnIndex the ones that aren't the index of a listed shard, so the aliases and data streams
     */
    record RemoteNames(Set<String> requested, String[] notAnIndex) {}

    /**
     * The names of {@code request} on each remote cluster, by its alias. A cluster is missing if the names could stand for something
     * the user can't read, or for more than the listed shards. Its shards then open under the name of their index.
     */
    static Map<String, RemoteNames> remoteNames(OpenPointInTimeRequest request, List<SearchShardIterator> shards) {
        if (request.indicesOptions().ignoreUnavailable()) {
            // a cluster leaves out a name the user may not read, and a request that names it again is denied
            return Map.of();
        }
        final Map<String, Set<String>> requested = new HashMap<>();
        for (String expression : request.indices()) {
            final var qualified = RemoteClusterAware.splitIndexName(expression);
            if (qualified.clusterAlias() == null) {
                continue;
            }
            if (isPlainName(qualified.clusterAlias()) == false) {
                // it can stand for any cluster
                return Map.of();
            }
            requested.computeIfAbsent(qualified.clusterAlias(), cluster -> new HashSet<>()).add(qualified.indexExpression());
        }
        requested.values().removeIf(names -> names.stream().allMatch(TransportOpenPointInTimeAction::isPlainName) == false);
        if (requested.isEmpty()) {
            return Map.of();
        }
        final Map<String, Set<String>> notAnIndex = new HashMap<>();
        requested.forEach((cluster, names) -> notAnIndex.put(cluster, new TreeSet<>(names)));
        for (SearchShardIterator shard : shards) {
            final Set<String> names = shard.getClusterAlias() == null ? null : notAnIndex.get(shard.getClusterAlias());
            if (names != null) {
                names.remove(shard.shardId().getIndexName());
            }
        }
        final Map<String, RemoteNames> remoteNames = new HashMap<>();
        for (Map.Entry<String, Set<String>> names : requested.entrySet()) {
            final String[] others = notAnIndex.get(names.getKey()).toArray(String[]::new);
            remoteNames.put(names.getKey(), new RemoteNames(names.getValue(), others));
        }
        return remoteNames;
    }

    /**
     * Whether {@code name} is only a name, without a wildcard, an exclusion, date math or a selector.
     */
    private static boolean isPlainName(String name) {
        return Regex.isSimpleMatchPattern(name) == false
            && Metadata.ALL.equals(name) == false
            && name.startsWith("-") == false
            && name.startsWith("<") == false
            && name.contains(IndexNameExpressionResolver.SelectorResolver.SELECTOR_SEPARATOR) == false;
    }

    /**
     * The names to open the reader of {@code shard} under. A shard of a remote cluster comes with the name of its index, unless an
     * alias with a filter leads to it: the cluster doesn't report an alias without one. A user whose privileges come through such an
     * alias can't name the index, so the aliases and data streams of the request stand for it.
     * <p>
     * That is safe here, because opening a reader returns no document. A search names the index, since the names it uses decide its
     * document and field level security.
     */
    static OriginalIndices namesToOpen(SearchShardIterator shard, Map<String, RemoteNames> remoteNames) {
        final OriginalIndices original = shard.getOriginalIndices();
        final RemoteNames names = shard.getClusterAlias() == null ? null : remoteNames.get(shard.getClusterAlias());
        final String index = shard.shardId().getIndexName();
        if (names == null
            || names.requested().contains(index)
            || names.notAnIndex().length == 0
            || Arrays.equals(original.indices(), new String[] { index }) == false) {
            return original;
        }
        return new OriginalIndices(names.notAnIndex(), original.indicesOptions());
    }

    private static final class ShardOpenReaderRequest extends AbstractTransportRequest implements IndicesRequest {
        private static final TransportVersion SPLIT_SHARD_COUNT_SUMMARY = TransportVersion.fromName(
            "open_reader_split_shard_count_summary"
        );

        final ShardId shardId;
        final OriginalIndices originalIndices;
        final TimeValue keepAlive;
        final SplitShardCountSummary splitShardCountSummary;

        ShardOpenReaderRequest(
            ShardId shardId,
            OriginalIndices originalIndices,
            TimeValue keepAlive,
            SplitShardCountSummary splitShardCountSummary
        ) {
            this.shardId = shardId;
            this.originalIndices = originalIndices;
            this.keepAlive = keepAlive;
            this.splitShardCountSummary = splitShardCountSummary;
        }

        ShardOpenReaderRequest(StreamInput in) throws IOException {
            super(in);
            shardId = new ShardId(in);
            originalIndices = OriginalIndices.readOriginalIndices(in);
            keepAlive = in.readTimeValue();
            if (in.getTransportVersion().supports(SPLIT_SHARD_COUNT_SUMMARY)) {
                this.splitShardCountSummary = new SplitShardCountSummary(in);
            } else {
                this.splitShardCountSummary = SplitShardCountSummary.UNSET;
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            shardId.writeTo(out);
            OriginalIndices.writeOriginalIndices(originalIndices, out);
            out.writeTimeValue(keepAlive);
            if (out.getTransportVersion().supports(SPLIT_SHARD_COUNT_SUMMARY)) {
                splitShardCountSummary.writeTo(out);
            }
        }

        public ShardId getShardId() {
            return shardId;
        }

        @Override
        public String[] indices() {
            return originalIndices.indices();
        }

        @Override
        public IndicesOptions indicesOptions() {
            return originalIndices.indicesOptions();
        }

        public SplitShardCountSummary splitShardCountSummary() {
            return splitShardCountSummary;
        }
    }

    private static final class ShardOpenReaderResponse extends SearchPhaseResult {
        ShardOpenReaderResponse(ShardSearchContextId contextId) {
            this.contextId = contextId;
        }

        ShardOpenReaderResponse(StreamInput in) throws IOException {
            contextId = new ShardSearchContextId(in);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            contextId.writeTo(out);
        }
    }

    private class ShardOpenReaderRequestHandler implements TransportRequestHandler<ShardOpenReaderRequest> {
        @Override
        public void messageReceived(ShardOpenReaderRequest request, TransportChannel channel, Task task) {
            searchService.openReaderContext(
                request.getShardId(),
                request.keepAlive,
                task,
                request.splitShardCountSummary,
                new ChannelActionListener<>(channel).map(ShardOpenReaderResponse::new)
            );
        }
    }
}
