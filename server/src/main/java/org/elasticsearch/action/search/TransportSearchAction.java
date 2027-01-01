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
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DelegatingActionListener;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.RemoteClusterActionType;
import org.elasticsearch.action.ResolvedIndexExpression;
import org.elasticsearch.action.ResolvedIndexExpressions;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.admin.cluster.shards.ClusterSearchShardsRequest;
import org.elasticsearch.action.admin.cluster.shards.ClusterSearchShardsResponse;
import org.elasticsearch.action.admin.cluster.shards.TransportClusterSearchShardsAction;
import org.elasticsearch.action.admin.cluster.stats.CCSUsage;
import org.elasticsearch.action.admin.cluster.stats.CCSUsageTelemetry;
import org.elasticsearch.action.admin.indices.resolve.ResolveIndexAction;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.GroupedActionListener;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.master.MasterNodeRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver.ResolvedExpression;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.OperationRouting;
import org.elasticsearch.cluster.routing.SearchShardRouting;
import org.elasticsearch.cluster.routing.ShardIterator;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.logging.activity.ActivityLogWriterProvider;
import org.elasticsearch.common.logging.activity.QueryCaptureContext;
import org.elasticsearch.common.logging.activity.QueryInterceptor;
import org.elasticsearch.common.logging.activity.QueryLogger;
import org.elasticsearch.common.logging.activity.QueryMetrics;
import org.elasticsearch.common.logging.activity.QuerySinkRegistry;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.util.ArrayUtils;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.CountDown;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.ActionLoggingFieldsProvider;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.query.LookupReservation;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.indices.ExecutorSelector;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.node.ResponseCollectorService;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.aggregations.AggregationReduceContext;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.crossproject.CrossProjectIndexResolutionValidator;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.crossproject.ProjectRoutingRequestInfo;
import org.elasticsearch.search.crossproject.ProjectRoutingResolver;
import org.elasticsearch.search.crossproject.SearchPlanningPhaseResolutionResult;
import org.elasticsearch.search.crossproject.TargetProjects;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.profile.SearchProfileResults;
import org.elasticsearch.search.profile.SearchProfileShardResult;
import org.elasticsearch.search.scheduling.CoordinatorQueryLoad;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.search.scheduling.SearchMemoryMetrics;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.usage.UsageService;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.elasticsearch.action.search.AbstractSearchAsyncAction.ALL_SHARDS_FAILED_DUE_TO_INTERNAL_CANCEL;
import static org.elasticsearch.action.search.SearchType.DFS_QUERY_THEN_FETCH;
import static org.elasticsearch.action.search.SearchType.QUERY_THEN_FETCH;
import static org.elasticsearch.action.search.TransportSearchHelper.checkCCSVersionCompatibility;
import static org.elasticsearch.search.crossproject.CrossProjectIndexResolutionValidator.indicesOptionsForCrossProjectFanout;
import static org.elasticsearch.search.sort.FieldSortBuilder.hasPrimaryFieldSort;
import static org.elasticsearch.threadpool.ThreadPool.Names.SYSTEM_CRITICAL_READ;
import static org.elasticsearch.threadpool.ThreadPool.Names.SYSTEM_READ;

public class TransportSearchAction extends HandledTransportAction<SearchRequest, SearchResponse> {

    public static final String NAME = "indices:data/read/search";
    public static final ActionType<SearchResponse> TYPE = new ActionType<>(NAME);
    public static final RemoteClusterActionType<SearchResponse> REMOTE_TYPE = new RemoteClusterActionType<>(NAME, SearchResponse::new);
    private static final Logger logger = LogManager.getLogger(TransportSearchAction.class);
    private static final DeprecationLogger DEPRECATION_LOGGER = DeprecationLogger.getLogger(TransportSearchAction.class);
    public static final String FROZEN_INDICES_DEPRECATION_MESSAGE = "Searching frozen indices [{}] is deprecated."
        + " Consider cold or frozen tiers in place of frozen indices. The frozen feature will be removed in a feature release.";

    /** The maximum number of shards for a single search request. */
    public static final Setting<Long> SHARD_COUNT_LIMIT_SETTING = Setting.longSetting(
        "action.search.shard_count.limit",
        Long.MAX_VALUE,
        1L,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Integer> DEFAULT_PRE_FILTER_SHARD_SIZE = Setting.intSetting(
        "action.search.pre_filter_shard_size.default",
        SearchRequest.DEFAULT_PRE_FILTER_SHARD_SIZE,
        1,
        Property.NodeScope
    );

    private final ThreadPool threadPool;
    private final ClusterService clusterService;
    private final TransportService transportService;
    private final SearchTransportService searchTransportService;
    private final RemoteClusterService remoteClusterService;
    private final SearchPhaseController searchPhaseController;
    private final SearchService searchService;
    private final ProjectResolver projectResolver;
    private final ResponseCollectorService responseCollectorService;
    private final IndexNameExpressionResolver indexNameExpressionResolver;
    private final NamedWriteableRegistry namedWriteableRegistry;
    private final CircuitBreaker circuitBreaker;
    private final ExecutorSelector executorSelector;
    private final int defaultPreFilterShardSize;
    private final boolean ccsCheckCompatibility;
    private final SearchResponseMetrics searchResponseMetrics;
    private final Client client;
    private final UsageService usageService;
    private final boolean collectCCSTelemetry;
    private final TimeValue forceConnectTimeoutSecs;
    private final CrossProjectModeDecider crossProjectModeDecider;
    private final QueryInterceptor<SearchCaptureContext> queryInterceptor;
    private final Predicate<String> systemNamePredicate;

    @Inject
    public TransportSearchAction(
        ThreadPool threadPool,
        CircuitBreakerService circuitBreakerService,
        TransportService transportService,
        SearchService searchService,
        ResponseCollectorService responseCollectorService,
        SearchTransportService searchTransportService,
        SearchPhaseController searchPhaseController,
        ClusterService clusterService,
        ActionFilters actionFilters,
        ProjectResolver projectResolver,
        IndexNameExpressionResolver indexNameExpressionResolver,
        NamedWriteableRegistry namedWriteableRegistry,
        ExecutorSelector executorSelector,
        SearchResponseMetrics searchResponseMetrics,
        QueryMetrics queryMetrics,
        Client client,
        UsageService usageService,
        QuerySinkRegistry querySinkRegistry,
        ActionLoggingFieldsProvider fieldProvider,
        ActivityLogWriterProvider logWriterProvider,
        CrossProjectModeDecider crossProjectModeDecider
    ) {
        // Charges a response sent to another node, such as a CCS search with minimize_roundtrips, until it is written.
        super(
            TYPE.name(),
            true,
            transportService,
            actionFilters,
            SearchRequest::new,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            circuitBreakerService.getBreaker(CircuitBreaker.REQUEST)
        );
        this.threadPool = threadPool;
        this.circuitBreaker = circuitBreakerService.getBreaker(CircuitBreaker.REQUEST);
        this.searchPhaseController = searchPhaseController;
        this.searchTransportService = searchTransportService;
        this.remoteClusterService = searchTransportService.getRemoteClusterService();
        SearchTransportService.registerRequestHandler(
            transportService,
            searchService,
            namedWriteableRegistry,
            clusterService.getSettings()
        );
        SearchQueryThenFetchAsyncAction.registerNodeSearchAction(
            searchTransportService,
            searchService,
            searchPhaseController,
            namedWriteableRegistry
        );
        this.clusterService = clusterService;
        this.transportService = transportService;
        this.searchService = searchService;
        this.projectResolver = projectResolver;
        this.responseCollectorService = responseCollectorService;
        this.indexNameExpressionResolver = indexNameExpressionResolver;
        this.namedWriteableRegistry = namedWriteableRegistry;
        this.executorSelector = executorSelector;
        var settings = clusterService.getSettings();
        this.defaultPreFilterShardSize = DEFAULT_PRE_FILTER_SHARD_SIZE.get(settings);
        this.ccsCheckCompatibility = SearchService.CCS_VERSION_CHECK_SETTING.get(settings);
        this.collectCCSTelemetry = SearchService.CCS_COLLECT_TELEMETRY.get(settings);
        this.searchResponseMetrics = searchResponseMetrics;
        this.client = client;
        this.usageService = usageService;
        this.forceConnectTimeoutSecs = settings.getAsTime("search.ccs.force_connect_timeout", null);
        this.crossProjectModeDecider = crossProjectModeDecider;
        this.systemNamePredicate = indexNameExpressionResolver.getSystemNamePredicate();
        var queryLogger = new QueryLogger<>(
            clusterService.getClusterSettings(),
            new SearchLogProducer(),
            logWriterProvider,
            fieldProvider,
            systemNamePredicate
        );
        this.queryInterceptor = querySinkRegistry.createInterceptor(
            List.of(queryLogger, new SearchMetricsSink(searchResponseMetrics, queryMetrics, systemNamePredicate))
        );
    }

    private Map<String, OriginalIndices> buildPerIndexOriginalIndices(
        ProjectState projectState,
        Set<ResolvedExpression> indicesAndAliases,
        String[] indices,
        IndicesOptions indicesOptions
    ) {
        Map<String, OriginalIndices> res = Maps.newMapWithExpectedSize(indices.length);
        var blocks = projectState.blocks();
        var projectId = projectState.projectId();
        // optimization: mostly we do not have any blocks so there's no point in the expensive per-index checking
        boolean hasBlocks = blocks.global(projectId).isEmpty() == false || blocks.indices(projectState.projectId()).isEmpty() == false;
        // Get a distinct set of index abstraction names present from the resolved expressions to help with the reverse resolution from
        // concrete index to the expression that produced it.
        Set<String> indicesAndAliasesResources = indicesAndAliases.stream().map(ResolvedExpression::resource).collect(Collectors.toSet());
        for (String index : indices) {
            if (hasBlocks) {
                blocks.indexBlockedRaiseException(projectId, ClusterBlockLevel.READ, index);
            }

            String[] aliases = indexNameExpressionResolver.allIndexAliases(projectState.metadata(), index, indicesAndAliases);
            String[] finalIndices = Strings.EMPTY_ARRAY;
            if (aliases == null
                || aliases.length == 0
                || indicesAndAliasesResources.contains(index)
                || hasDataStreamRef(projectState.metadata(), indicesAndAliasesResources, index)) {
                finalIndices = new String[] { index };
            }
            if (aliases != null) {
                finalIndices = finalIndices.length == 0 ? aliases : ArrayUtils.concat(finalIndices, aliases);
            }
            res.put(index, new OriginalIndices(finalIndices, indicesOptions));
        }
        return res;
    }

    private static boolean hasDataStreamRef(ProjectMetadata project, Set<String> indicesAndAliases, String index) {
        IndexAbstraction ret = project.getIndicesLookup().get(index);
        if (ret == null || ret.getParentDataStream() == null) {
            return false;
        }
        return indicesAndAliases.contains(ret.getParentDataStream().getName());
    }

    Map<String, AliasFilter> buildIndexAliasFilters(
        ProjectState projectState,
        Set<ResolvedExpression> indicesAndAliases,
        Index[] concreteIndices
    ) {
        final Map<String, AliasFilter> aliasFilterMap = new HashMap<>();
        for (Index index : concreteIndices) {
            projectState.blocks().indexBlockedRaiseException(projectState.projectId(), ClusterBlockLevel.READ, index.getName());
            AliasFilter aliasFilter = searchService.buildAliasFilter(projectState, index.getName(), indicesAndAliases);
            assert aliasFilter != null;
            aliasFilterMap.put(index.getUUID(), aliasFilter);
        }
        return aliasFilterMap;
    }

    /**
     * Validates the slice/routing combination of a search request. A {@code _slice} is accepted even when none of the targeted
     * indices is slice-enabled: indices without slices hold no document of any slice, so they contribute no hits.
     */
    static String validateAndResolveSearchSliceRouting(
        SearchRequest searchRequest,
        Map<Index, IndexMetadata> concreteLocalIndicesMetadata,
        String[] requestedIndices
    ) {
        final boolean fromSlice = searchRequest.isRoutingFromSlice();
        final String requestedSlice = fromSlice ? searchRequest.searchSlice() : null;
        final boolean anySliceEnabled = concreteLocalIndicesMetadata.values()
            .stream()
            .anyMatch(metadata -> IndexSettings.SLICE_ENABLED.get(metadata.getSettings()));
        final String target = requestedIndices.length == 0
            ? concreteLocalIndicesMetadata.keySet().stream().map(Index::getName).collect(Collectors.joining(","))
            : Strings.arrayToCommaDelimitedString(requestedIndices);
        SliceIndexing.validateAndResolveSliceRoutingRequirement(
            anySliceEnabled,
            fromSlice,
            searchRequest.routing(),
            requestedSlice,
            "search request",
            target
        );
        return requestedSlice;
    }

    private Map<String, Float> resolveIndexBoosts(SearchRequest searchRequest, ClusterState clusterState) {
        if (searchRequest.source() == null) {
            return Collections.emptyMap();
        }

        SearchSourceBuilder source = searchRequest.source();
        if (source.indexBoosts() == null) {
            return Collections.emptyMap();
        }

        Map<String, Float> concreteIndexBoosts = new HashMap<>();
        for (SearchSourceBuilder.IndexBoost ib : source.indexBoosts()) {
            Index[] concreteIndices = indexNameExpressionResolver.concreteIndices(
                clusterState,
                searchRequest.indicesOptions(),
                ib.getIndex()
            );

            for (Index concreteIndex : concreteIndices) {
                concreteIndexBoosts.putIfAbsent(concreteIndex.getUUID(), ib.getBoost());
            }
        }
        return Collections.unmodifiableMap(concreteIndexBoosts);
    }

    /**
     * Search operations need two clocks. One clock is to fulfill real clock needs (e.g., resolving
     * "now" to an index name). Another clock is needed for measuring how long a search operation
     * took. These two uses are at odds with each other. There are many issues with using a real
     * clock for measuring how long an operation took (they often lack precision, they are subject
     * to moving backwards due to NTP and other such complexities, etc.). There are also issues with
     * using a relative clock for reporting real time. Thus, we simply separate these two uses.
     */
    public record SearchTimeProvider(long absoluteStartMillis, long relativeStartNanos, LongSupplier relativeCurrentNanosProvider) {

        /**
         * Instantiates a new search time provider. The absolute start time is the real clock time
         * used for resolving index expressions that include dates. The relative start time is the
         * start of the search operation according to a relative clock. The total time the search
         * operation took can be measured against the provided relative clock and the relative start
         * time.
         *
         * @param absoluteStartMillis          the absolute start time in milliseconds since the epoch
         * @param relativeStartNanos           the relative start time in nanoseconds
         * @param relativeCurrentNanosProvider provides the current relative time
         */
        public SearchTimeProvider {}

        public long buildTookInMillis() {
            return TimeUnit.NANOSECONDS.toMillis(relativeCurrentNanosProvider.getAsLong() - relativeStartNanos);
        }
    }

    @Override
    protected void doExecute(Task task, SearchRequest searchRequest, ActionListener<SearchResponse> listener) {
        var captureContextBuilder = new SearchCaptureContextBuilder(task, namedWriteableRegistry, searchRequest);
        QueryScheduler.QueryPart coordination = searchService.coordinate(task);
        // Close before the caller listener. A multi-search starts its next item from that listener.
        var coordinatedListener = ActionListener.releaseBefore(
            coordination,
            ActionListener.runBefore(listener, ((SearchTask) task)::completeCoordinatorLoad)
        );
        queryInterceptor.wrapAndRun(
            coordinatedListener,
            captureContextBuilder,
            l -> executeCoordinated((SearchTask) task, searchRequest, l, coordination, captureContextBuilder::setRewrittenSource)
        );
    }

    private void executeCoordinated(
        SearchTask task,
        SearchRequest searchRequest,
        ActionListener<SearchResponse> listener,
        QueryScheduler.QueryPart coordination,
        Consumer<SearchSourceBuilder> onRewritten
    ) {
        ActionListener.run(
            listener.<SearchResponse>map(response -> withPeakMemory(response, coordination)),
            inner -> executeRequest(
                task,
                searchRequest,
                inner,
                responseListener -> new AsyncSearchActionProvider(responseListener, coordination),
                true,
                coordination.breaker(),
                onRewritten
            )
        );
    }

    /**
     * Adds the peak of the query on this node, which also counts the shards it searched, to {@code response}.
     */
    private static SearchResponse withPeakMemory(SearchResponse response, QueryScheduler.QueryPart coordination) {
        response.setDirectoryMetrics(response.getDirectoryMetrics().merge(SearchMemoryMetrics.directoryMetricsOf(coordination)));
        return response;
    }

    void executeOpenPit(
        SearchTask task,
        SearchRequest original,
        ActionListener<SearchResponse> originalListener,
        Function<ActionListener<SearchResponse>, SearchPhaseProvider> searchPhaseProvider
    ) {
        // Open point in time does not coordinate, so there is no query breaker. It does not minimize roundtrips.
        executeRequest(task, original, originalListener, searchPhaseProvider, false, circuitBreaker, source -> {});
    }

    private void executeRequest(
        SearchTask task,
        SearchRequest original,
        ActionListener<SearchResponse> originalListener,
        Function<ActionListener<SearchResponse>, SearchPhaseProvider> searchPhaseProvider,
        boolean collectSearchTelemetry,
        CircuitBreaker coordinationBreaker,
        Consumer<SearchSourceBuilder> onRewritten
    ) {
        boolean resolvesCrossProject = crossProjectModeDecider.resolvesCrossProject(original);
        final long relativeStartNanos = System.nanoTime();
        final SearchTimeProvider timeProvider = new SearchTimeProvider(
            original.getOrCreateAbsoluteStartMillis(),
            relativeStartNanos,
            System::nanoTime
        );

        final ClusterState clusterState = clusterService.state();
        clusterState.blocks().globalBlockedRaiseException(projectResolver.getProjectId(), ClusterBlockLevel.READ);

        ProjectState projectState = projectResolver.getProjectState(clusterState);
        final ResolvedIndices resolvedIndices;

        /*
         * If this search request is originating from a search endpoint that is CPS compatible, and,
         * CPS is enabled, i.e. resolvesCrossProject() returns true, we need to modify and relax the
         * indices options. This is to:
         *   a) Prevent the downstream code from throwing an error if an index is not found since in
         *      CPS, an index can exist anywhere.
         *   b) Prevent the linked projects from re-interpreting the index expressions as CPS expressions
         *      and rather treat them as canonical/standard ones.
         */
        IndicesOptions resolutionIdxOpts = resolvesCrossProject
            ? indicesOptionsForCrossProjectFanout(original.indicesOptions())
            : original.indicesOptions();

        if (original.pointInTimeBuilder() != null) {
            resolvedIndices = ResolvedIndices.resolveWithPIT(
                original.pointInTimeBuilder(),
                resolutionIdxOpts,
                projectState.metadata(),
                namedWriteableRegistry
            );
        } else {
            resolvedIndices = ResolvedIndices.resolveWithIndexNamesAndOptions(
                original.indices(),
                resolutionIdxOpts,
                projectState.metadata(),
                indexNameExpressionResolver,
                remoteClusterService,
                timeProvider.absoluteStartMillis()
            );
            frozenIndexCheck(resolvedIndices);
        }

        final SearchSourceBuilder source = original.source();
        if (shouldOpenPIT(source)) {
            // disabling shard reordering for request
            original.setPreFilterShardSize(Integer.MAX_VALUE);
            openPIT(
                client,
                original,
                searchService.getDefaultKeepAliveInMillis(),
                originalListener.delegateFailureAndWrap((delegate, resp) -> {
                    // We set the keep alive to -1 to indicate that we don't need the pit id in the response.
                    // This is needed since we delete the pit prior to sending the response so the id doesn't exist anymore.
                    // The point in time carries the slice of the request to the searches a compound retriever runs on it.
                    source.pointInTimeBuilder(
                        new PointInTimeBuilder(resp.getPointInTimeId()).setKeepAlive(TimeValue.MINUS_ONE)
                            .setSearchSlice(original.isRoutingFromSlice() ? original.searchSlice() : null)
                    );
                    var pitListener = new ActionListener<SearchResponse>() {
                        @Override
                        public void onResponse(SearchResponse response) {
                            // we need to close the PIT first so we delay the release of the response to after the closing
                            response.incRef();
                            closePIT(
                                client,
                                original.source().pointInTimeBuilder(),
                                () -> ActionListener.respondAndRelease(delegate, response)
                            );
                        }

                        @Override
                        public void onFailure(Exception e) {
                            closePIT(client, original.source().pointInTimeBuilder(), () -> delegate.onFailure(e));
                        }
                    };
                    executeRequest(task, original, pitListener, searchPhaseProvider, true, coordinationBreaker, onRewritten);
                })
            );
            return;
        }

        final boolean isExplain = source != null && source.explain() != null && source.explain();
        final boolean isProfile = source != null && source.profile();
        final boolean allowPartialSearchResults = original.allowPartialSearchResults() != null
            ? original.allowPartialSearchResults()
            : searchService.defaultAllowPartialSearchResults();
        // A compound retriever reads the slice for its inner searches from the point in time. Unless the point in time already
        // has the slice of this request, it gets a copy that does, so that the builder of the caller is left alone.
        final PointInTimeBuilder pointInTime = original.pointInTimeBuilder();
        final String searchSlice = original.searchSlice();
        final PointInTimeBuilder rewritePointInTime = pointInTime == null
            || searchSlice == null
            || searchSlice.equals(pointInTime.getSearchSlice())
                ? pointInTime
                : new PointInTimeBuilder(pointInTime.getEncodedId()).setKeepAlive(pointInTime.getKeepAlive()).setSearchSlice(searchSlice);
        final QueryRewriteContext rewriteContext = searchService.getRewriteContext(
            timeProvider::absoluteStartMillis,
            clusterState.getMinTransportVersion(),
            original.getLocalClusterAlias(),
            resolvedIndices,
            rewritePointInTime,
            shouldMinimizeRoundtrips(original),
            isExplain,
            isProfile,
            allowPartialSearchResults
        );
        rewriteContext.setParentTask(new TaskId(clusterService.localNode().getId(), task.getId()));
        rewriteContext.setCancellationCheck(task::ensureNotCancelled);

        // The values that the lookups of the query resolve are part of the rewritten request, so they stay charged until the search
        // responds.
        final ActionListener<SearchResponse> responseListener = rewriteContext.holdLookupsUntilCompleted(originalListener);

        // Searches run during the rewrite, such as those of compound retrievers, record their phase failures on the rewrite context.
        final ActionListener<SearchResponse> listenerWithRewriteFailures = responseListener.delegateFailureAndWrap((l, response) -> {
            final var rewriteFailures = rewriteContext.phaseFailures();
            if (rewriteFailures.isEmpty()) {
                l.onResponse(response);
            } else {
                ActionListener.respondAndRelease(l, response.withAdditionalPhaseFailures(rewriteFailures));
            }
        });
        ActionListener<SearchRequest> rewriteListener = listenerWithRewriteFailures.delegateFailureAndWrap((delegate, rewritten) -> {
            // Each request that carries the rewritten query to another node holds a copy of the values that its lookups resolved, and
            // the copy is gone once the request is sent. So the search charges its requests while it sends them, and the reservation
            // keeps only the values themselves charged until the search responds. A search that expands the collapsed hits of such a
            // search carries the same values, and its request is marked so that it charges them in the same way, see
            // SearchRequest#setChargeQueryRequestsWhileSent.
            final LookupReservation lookups = rewriteContext.lookupReservation();
            if ((lookups != null && lookups.chargeCopiesWhenSent()) || original.chargeQueryRequestsWhileSent()) {
                task.setChargeQueryRequestsWhileSent();
            }
            // Semantic query builders now hold inference results, before shard rewrites turn them into native vector queries.
            onRewritten.accept(rewritten.source());
            if (ccsCheckCompatibility) {
                checkCCSVersionCompatibility(rewritten);
            }

            final ActionListener<SearchResponse> searchResponseActionListener;
            if (collectSearchTelemetry) {
                // recorded by SearchMetricsSink when the search completes
                task.setMetricAttributes(
                    SearchRequestAttributesExtractor.extractAttributes(
                        original,
                        Arrays.stream(resolvedIndices.getConcreteLocalIndices()).map(Index::getName).toArray(String[]::new)
                    ),
                    timeProvider.absoluteStartMillis()
                );
                if (collectCCSTelemetry == false || resolvedIndices.getRemoteClusterIndices().isEmpty()) {
                    searchResponseActionListener = delegate;
                } else {
                    CCSUsage.Builder usageBuilder = new CCSUsage.Builder();
                    usageBuilder.setRemotesCount(resolvedIndices.getRemoteClusterIndices().size());
                    usageBuilder.setClientFromTask(task);
                    if (task.isAsync()) {
                        usageBuilder.setFeature(CCSUsageTelemetry.ASYNC_FEATURE);
                    }
                    if (original.pointInTimeBuilder() != null) {
                        usageBuilder.setFeature(CCSUsageTelemetry.PIT_FEATURE);
                    }
                    // Check if any of the index patterns are wildcard patterns
                    var localIndices = resolvedIndices.getLocalIndices();
                    if (localIndices != null && Arrays.stream(localIndices.indices()).anyMatch(Regex::isSimpleMatchPattern)) {
                        usageBuilder.setFeature(CCSUsageTelemetry.WILDCARD_FEATURE);
                    }
                    if (resolvedIndices.getRemoteClusterIndices()
                        .values()
                        .stream()
                        .anyMatch(indices -> Arrays.stream(indices.indices()).anyMatch(Regex::isSimpleMatchPattern))) {
                        usageBuilder.setFeature(CCSUsageTelemetry.WILDCARD_FEATURE);
                    }
                    if (shouldMinimizeRoundtrips(rewritten)) {
                        usageBuilder.setFeature(CCSUsageTelemetry.MRT_FEATURE);
                    }
                    searchResponseActionListener = new CCSTelemetryListener(delegate, usageService, usageBuilder);
                }
            } else {
                searchResponseActionListener = delegate;
            }

            // CPS project routing telemetry — queries counts all searches while the project has links;
            // queries_project_routing and sub-counters only increment for requests that carry a project_routing expression.
            // PIT opens (collectSearchTelemetry=false) are excluded — they are resource allocation, not queries.
            if (collectSearchTelemetry) {
                TargetProjects targetProjects = rewritten.getResolvedTargetProjects();
                boolean hasLinkedProjects = targetProjects != null && targetProjects.hasLinkedProjects();
                if (hasLinkedProjects) {
                    // Non-null routingInfo signals to the holder that this request carried a project_routing expression,
                    // triggering queries_project_routing and its sub-counters in addition to queries.
                    String projectRouting = rewritten.getProjectRouting();
                    ProjectRoutingRequestInfo routingInfo = Strings.isNullOrEmpty(projectRouting) == false
                        ? (targetProjects.projectRoutingRequestInfo() != null
                            ? targetProjects.projectRoutingRequestInfo()
                            : ProjectRoutingRequestInfo.NONE)
                        : null;
                    usageService.getProjectRoutingUsageHolder().recordSearch(routingInfo, hasLinkedProjects);
                }
            }

            if (resolvedIndices.getRemoteClusterIndices().isEmpty()) {
                if (resolvesCrossProject && rewritten.getResolvedIndexExpressions() != null) {
                    ElasticsearchException ex = CrossProjectIndexResolutionValidator.validate(
                        original.indicesOptions(),
                        rewritten.getProjectRouting(),
                        rewritten.getResolvedIndexExpressions(),
                        Map.of(),
                        Map.of()
                    );
                    if (ex != null) {
                        searchResponseActionListener.onFailure(ex);
                        return;
                    }
                }
                executeLocalSearch(
                    task,
                    timeProvider,
                    rewritten,
                    resolvedIndices,
                    projectState,
                    SearchResponse.Clusters.EMPTY,
                    searchPhaseProvider.apply(searchResponseActionListener)
                );
            } else {
                final TaskId parentTaskId = task.taskInfo(clusterService.localNode().getId(), false).taskId();
                if (rewritten.allowPartialSearchResults() == null) {
                    rewritten.allowPartialSearchResults(searchService.defaultAllowPartialSearchResults());
                }
                if (shouldMinimizeRoundtrips(rewritten)) {
                    collectRemoteResolvedIndices(
                        parentTaskId,
                        resolvesCrossProject,
                        rewritten,
                        resolutionIdxOpts,
                        resolvedIndices,
                        searchResponseActionListener.delegateFailureAndWrap((searchListener, replacedIndices) -> {
                            if (replacedIndices.getRemoteClusterIndices().isEmpty()) {
                                // if the original resolvedIndices had remote clusters, but the replacedIndices no longer does, then we
                                // treat this like a local search. If there is no local index, then executeLocalSearch will return an
                                // empty result.
                                executeLocalSearch(
                                    task,
                                    timeProvider,
                                    rewritten,
                                    replacedIndices,
                                    projectState,
                                    SearchResponse.Clusters.EMPTY,
                                    searchPhaseProvider.apply(searchResponseActionListener)
                                );
                            } else {
                                final var aggregationReduceContextBuilder = rewritten.source() != null
                                    && rewritten.source().aggregations() != null
                                        ? searchService.aggReduceContextBuilder(task::isCancelled, rewritten.source().aggregations())
                                        : null;
                                var clusters = new SearchResponse.Clusters(
                                    replacedIndices.getLocalIndices(),
                                    replacedIndices.getRemoteClusterIndices(),
                                    true,
                                    (clusterAlias) -> remoteClusterService.shouldSkipOnFailure(
                                        clusterAlias,
                                        rewritten.allowPartialSearchResults()
                                    ),
                                    crossProjectModeDecider.crossProjectEnabled()
                                        ? ProjectRoutingResolver.ORIGIN
                                        : SearchResponse.LOCAL_CLUSTER_NAME_REPRESENTATION
                                );
                                if (replacedIndices.getLocalIndices() == null) {
                                    // Notify the progress listener that a CCS with minimize_roundtrips is happening remote-only (no local
                                    // shards)
                                    task.getProgressListener()
                                        .notifyListShards(Collections.emptyList(), Collections.emptyMap(), clusters, false, timeProvider);
                                }
                                // A multi-search keeps the merged response charged after the search completes, on the node's
                                // breaker, so it charges that breaker from the start.
                                CircuitBreaker responseBreaker = rewritten.bufferSubSearchResponseForMultiSearch()
                                    ? circuitBreaker
                                    : coordinationBreaker;
                                ccsRemoteReduce(
                                    task,
                                    parentTaskId,
                                    rewritten,
                                    replacedIndices,
                                    clusters,
                                    timeProvider,
                                    aggregationReduceContextBuilder,
                                    remoteClusterService,
                                    threadPool,
                                    searchListener,
                                    (r, l) -> executeLocalSearch(
                                        task,
                                        timeProvider,
                                        r,
                                        replacedIndices,
                                        projectState,
                                        clusters,
                                        searchPhaseProvider.apply(l)
                                    ),
                                    transportService,
                                    forceConnectTimeoutSecs,
                                    responseBreaker,
                                    searchTransportService.queryRequestOptions(task)
                                );
                            }
                        })
                    );
                } else {
                    final SearchContextId searchContext = resolvedIndices.getSearchContextId();
                    SearchResponse.Clusters clusters = new SearchResponse.Clusters(
                        resolvedIndices.getLocalIndices(),
                        resolvedIndices.getRemoteClusterIndices(),
                        false,
                        (clusterAlias) -> remoteClusterService.shouldSkipOnFailure(clusterAlias, rewritten.allowPartialSearchResults()),
                        crossProjectModeDecider.crossProjectEnabled()
                            ? ProjectRoutingResolver.ORIGIN
                            : SearchResponse.LOCAL_CLUSTER_NAME_REPRESENTATION
                    );
                    collectSearchShards(
                        parentTaskId,
                        rewritten.indicesOptions(),
                        rewritten.preference(),
                        rewritten.routing(),
                        rewritten.isRoutingFromSlice(),
                        rewritten.source() != null ? rewritten.source().query() : null,
                        Objects.requireNonNullElse(rewritten.allowPartialSearchResults(), searchService.defaultAllowPartialSearchResults()),
                        searchContext,
                        resolvedIndices.getRemoteClusterIndices(),
                        clusters,
                        timeProvider,
                        transportService,
                        searchResponseActionListener.delegateFailureAndWrap((finalDelegate, searchShardsResponses) -> {
                            SearchResponse.Clusters participatingProjects = clusters;
                            if (resolvesCrossProject && rewritten.getResolvedIndexExpressions() != null) {
                                participatingProjects = reconcileProjects(
                                    rewritten.getResolvedIndexExpressions(),
                                    searchShardsResponses,
                                    participatingProjects
                                );
                            }

                            final BiFunction<String, String, DiscoveryNode> clusterNodeLookup = getRemoteClusterNodeLookup(
                                searchShardsResponses
                            );
                            final Map<String, AliasFilter> remoteAliasFilters;
                            final List<SearchShardIterator> remoteShardIterators;
                            final Map<String, Integer> numSkippedShards = new HashMap<>();
                            searchShardsResponses.forEach(
                                (clusterName, response) -> numSkippedShards.put(clusterName, response.getNumSkippedShards())
                            );
                            // reconcileProjects may have excluded clusters that had no matching shards (empty groups).
                            // Remove those clusters from numSkippedShards so that skippedByClusterAlias passed to
                            // the search phase only covers clusters that are actually in participatingProjects.
                            // Without this, CCSSingleCoordinatorSearchProgressListener.onListShards would encounter
                            // cluster aliases absent from the Clusters map, causing a NullPointerException that
                            // silently aborts the loop and leaves all clusters stuck in RUNNING state.
                            numSkippedShards.keySet().retainAll(participatingProjects.getClusterAliases());
                            if (searchContext != null) {
                                remoteAliasFilters = searchContext.aliasFilter();
                                remoteShardIterators = getRemoteShardsIteratorFromPointInTime(
                                    searchShardsResponses,
                                    searchContext,
                                    rewritten.pointInTimeBuilder().getKeepAlive(),
                                    resolvedIndices.getRemoteClusterIndices()
                                );
                            } else {
                                remoteAliasFilters = new HashMap<>();
                                for (SearchShardsResponse searchShardsResponse : searchShardsResponses.values()) {
                                    remoteAliasFilters.putAll(searchShardsResponse.getAliasFilters());
                                }
                                remoteShardIterators = getRemoteShardsIterator(
                                    searchShardsResponses,
                                    resolvedIndices.getRemoteClusterIndices(),
                                    remoteAliasFilters
                                );
                            }
                            executeSearch(
                                task,
                                timeProvider,
                                rewritten,
                                resolvedIndices,
                                remoteShardIterators,
                                numSkippedShards,
                                clusterNodeLookup,
                                projectState,
                                remoteAliasFilters,
                                participatingProjects,
                                searchPhaseProvider.apply(finalDelegate)
                            );
                        }),
                        forceConnectTimeoutSecs,
                        resolvesCrossProject,
                        rewritten.getResolvedIndexExpressions(),
                        rewritten.getProjectRouting(),
                        searchTransportService.queryRequestOptions(task)
                    );
                }
            }
        });

        // fail as soon as the search is cancelled, without waiting for the async actions of the rewrite to complete
        final SubscribableListener<SearchRequest> rewriteResult = new SubscribableListener<>();
        task.addListener(() -> rewriteResult.onFailure(new TaskCancelledException(task.getReasonCancelled())));
        Rewriteable.rewriteAndFetch(original, rewriteContext, rewriteResult);
        // subscribe after the rewrite so that a rewrite that completes synchronously continues on this thread without forking,
        // and in the thread context of the search since the cancellation may complete the rewrite from another context
        rewriteResult.addListener(
            rewriteListener,
            threadPool.executor(ThreadPool.Names.SEARCH_COORDINATION),
            threadPool.getThreadContext()
        );
    }

    /**
     * Returns true if the provided source needs to open a shared point in time prior to executing the request.
     */
    private boolean shouldOpenPIT(SearchSourceBuilder source) {
        if (source == null) {
            return false;
        }
        if (source.pointInTimeBuilder() != null) {
            return false;
        }
        var retriever = source.retriever();
        return retriever != null && retriever.isCompound();
    }

    static void openPIT(Client client, SearchRequest request, long keepAliveMillis, ActionListener<OpenPointInTimeResponse> listener) {
        ResolvedIndexExpressions resolvedIndexExpressions = request.getResolvedIndexExpressions();

        String[] indices;
        /*
         * At this point, request.indices() holds indices that are already expanded/rewritten by the Security Action Filter (SAF).
         * Using these indices again for the PIT request would make it look as if the qualified index expression(s) were
         * specified by the user. They then show up in `ResolvedIndexExpressions`, which can trip the subsequent
         * `CrossProjectIndexResolutionValidator#validate()` since the PIT request is CPS compatible and goes through the
         * SAF. To prevent that from happening, we negate the previous SAF action by using the indices that the user originally
         * specified.
         *
         * However, if `resolvedIndexExpressions` is `null`, it means that we're not in a CPS environment. In that case,
         * we can go ahead and use the request's indices directly.
         */
        if (resolvedIndexExpressions == null) {
            indices = request.indices();
        } else {
            indices = resolvedIndexExpressions.expressions().stream().map(ResolvedIndexExpression::original).toArray(String[]::new);
        }

        OpenPointInTimeRequest pitReq = new OpenPointInTimeRequest(indices).indicesOptions(request.indicesOptions())
            .preference(request.preference())
            .keepAlive(TimeValue.timeValueMillis(keepAliveMillis));
        pitReq.routing(request.routing()).setRoutingFromSlice(request.isRoutingFromSlice());
        pitReq.projectRouting(request.getProjectRouting());

        client.execute(TransportOpenPointInTimeAction.TYPE, pitReq, listener);
    }

    static void closePIT(Client client, PointInTimeBuilder pit, Runnable next) {
        client.execute(
            TransportClosePointInTimeAction.TYPE,
            new ClosePointInTimeRequest(pit.getEncodedId()),
            ActionListener.runAfter(new ActionListener<>() {
                @Override
                public void onResponse(ClosePointInTimeResponse closePointInTimeResponse) {}

                @Override
                public void onFailure(Exception e) {}
            }, next)
        );
    }

    static void adjustSearchType(SearchRequest searchRequest, boolean singleShard) {
        // if there's a kNN search, always use DFS_QUERY_THEN_FETCH
        if (searchRequest.hasKnnSearch()) {
            searchRequest.searchType(DFS_QUERY_THEN_FETCH);
            return;
        }

        // if there's only suggest, disable request cache and always use QUERY_THEN_FETCH
        if (searchRequest.isSuggestOnly()) {
            searchRequest.requestCache(false);
            searchRequest.searchType(QUERY_THEN_FETCH);
            return;
        }

        // optimize search type for cases where there is only one shard group to search on
        if (singleShard) {
            // if we only have one group, then we always want Q_T_F, no need for DFS, and no need to do THEN since we hit one shard
            searchRequest.searchType(QUERY_THEN_FETCH);
        }
    }

    public static boolean shouldMinimizeRoundtrips(SearchRequest searchRequest) {
        if (searchRequest.isCcsMinimizeRoundtrips() == false) {
            return false;
        }
        if (searchRequest.scroll() != null) {
            return false;
        }
        if (searchRequest.pointInTimeBuilder() != null) {
            return false;
        }
        if (searchRequest.searchType() == DFS_QUERY_THEN_FETCH) {
            return false;
        }
        if (searchRequest.hasKnnSearch()) {
            return false;
        }
        SearchSourceBuilder source = searchRequest.source();
        return source == null
            || source.collapse() == null
            || source.collapse().getInnerHits() == null
            || source.collapse().getInnerHits().isEmpty();
    }

    /**
     * Return a subscribable listener with optional timeout depending on force reconnect setting is registered or
     * not.
     * @param forceConnectTimeoutSecs Timeout in seconds that determines how long we'll wait to establish a connection
     *                                to a remote.
     * @param threadPool The thread pool that'll be used for the timeout.
     * @param timeoutExecutor The executor that should be used for the timeout.
     * @return SubscribableListener A listener with optionally added timeout.
     */
    private static SubscribableListener<Transport.Connection> getListenerWithOptionalTimeout(
        TimeValue forceConnectTimeoutSecs,
        ThreadPool threadPool,
        Executor timeoutExecutor
    ) {
        var subscribableListener = new SubscribableListener<Transport.Connection>();
        if (forceConnectTimeoutSecs != null) {
            subscribableListener.addTimeout(forceConnectTimeoutSecs, threadPool, timeoutExecutor);
        }

        return subscribableListener;
    }

    /**
     * The default disconnected strategy for Elasticsearch is RECONNECT_UNLESS_SKIP_UNAVAILABLE. So we either force
     * connect if required (like in CPS) or when skip unavailable is false for a cluster.
     * @param forceConnectTimeoutSecs The timeout value from the force connect setting.
     *                                If it is set, use it as it takes precedence.
     * @param skipUnavailable The usual skip unavailable setting.
     * @return boolean If we should always force reconnect.
     */
    private static boolean shouldEstablishConnection(TimeValue forceConnectTimeoutSecs, boolean skipUnavailable) {
        return forceConnectTimeoutSecs != null || skipUnavailable == false;
    }

    /**
     * Handles ccs_minimize_roundtrips=true
     */
    static void ccsRemoteReduce(
        SearchTask task,
        TaskId parentTaskId,
        SearchRequest searchRequest,
        ResolvedIndices resolvedIndices,
        SearchResponse.Clusters clusters,
        SearchTimeProvider timeProvider,
        AggregationReduceContext.Builder aggReduceContextBuilder,
        RemoteClusterService remoteClusterService,
        ThreadPool threadPool,
        ActionListener<SearchResponse> listener,
        BiConsumer<SearchRequest, ActionListener<SearchResponse>> localSearchConsumer,
        TransportService transportService,
        TimeValue forceConnectTimeoutSecs,
        CircuitBreaker circuitBreaker,
        TransportRequestOptions remoteRequestOptions
    ) {
        final var remoteClientResponseExecutor = threadPool.executor(ThreadPool.Names.SEARCH_COORDINATION);
        if (resolvedIndices.getLocalIndices() == null && resolvedIndices.getRemoteClusterIndices().size() == 1) {
            SearchCoordinatorContext searchCoordinatorContext = SearchCoordinatorContext.snapshotProfileCoordinatorMetadata(searchRequest);
            // if we are searching against a single remote cluster, we simply forward the original search request to such cluster
            // and we directly perform final reduction in the remote cluster
            Map.Entry<String, OriginalIndices> entry = resolvedIndices.getRemoteClusterIndices().entrySet().iterator().next();
            String clusterAlias = entry.getKey();
            boolean shouldSkipOnFailure = remoteClusterService.shouldSkipOnFailure(clusterAlias, searchRequest.allowPartialSearchResults());
            OriginalIndices indices = entry.getValue();
            SearchRequest ccsSearchRequest = SearchRequest.subSearchRequest(
                parentTaskId,
                searchRequest,
                indices.indices(),
                indices.indicesOptions(),
                clusterAlias,
                timeProvider.absoluteStartMillis(),
                true
            );

            var connectionListener = getListenerWithOptionalTimeout(forceConnectTimeoutSecs, threadPool, remoteClientResponseExecutor);
            var searchListener = new ActionListener<SearchResponse>() {
                @Override
                public void onResponse(SearchResponse searchResponse) {
                    // overwrite the existing cluster entry with the updated one
                    ccsClusterInfoUpdate(searchResponse, clusters, clusterAlias, shouldSkipOnFailure);
                    SearchProfileResults profile = getSearchProfileResults(searchResponse, searchCoordinatorContext);

                    SearchResponse mergedResponse = new SearchResponse(
                        searchResponse.getHits(),
                        searchResponse.getAggregations(),
                        searchResponse.getSuggest(),
                        searchResponse.isTimedOut(),
                        searchResponse.isTerminatedEarly(),
                        profile,
                        searchResponse.getNumReducePhases(),
                        searchResponse.getScrollId(),
                        searchResponse.getTotalShards(),
                        searchResponse.getSuccessfulShards(),
                        searchResponse.getSkippedShards(),
                        timeProvider.buildTookInMillis(),
                        searchResponse.getShardFailures(),
                        searchResponse.getPhaseFailures(),
                        clusters,
                        searchResponse.pointInTimeId(),
                        null,
                        null
                    );
                    // propagate the directory metrics reported by the remote cluster so the header reflects the remote's bytes read
                    mergedResponse.setDirectoryMetrics(searchResponse.getDirectoryMetrics());
                    try {
                        // The hits stay on this node until the response is written.
                        mergedResponse.adoptCoordinatorFetchCharge(chargeRemoteHits(mergedResponse.getHits(), circuitBreaker));
                    } catch (CircuitBreakingException e) {
                        // Same as in createCCSListener: not the cluster's failure, so the search fails even if it could be skipped.
                        mergedResponse.decRef();
                        listener.onFailure(e);
                        return;
                    }
                    ActionListener.respondAndRelease(listener, mergedResponse);
                }

                @Override
                public void onFailure(Exception e) {
                    ShardSearchFailure failure = new ShardSearchFailure(e);
                    boolean skip = shouldSkipOnFailure && isTripOnThisNode(e) == false;
                    logCCSError(failure, clusterAlias, skip);
                    ccsClusterInfoUpdate(failure, clusters, clusterAlias, skip);
                    if (skip) {
                        ActionListener.respondAndRelease(
                            listener,
                            SearchResponse.emptyResponseBuilder().tookInMillis(timeProvider.buildTookInMillis()).clusters(clusters).build()
                        );
                    } else {
                        listener.onFailure(wrapRemoteClusterFailure(clusterAlias, e));
                    }
                }
            };

            connectionListener.addListener(
                searchListener.delegateFailure(
                    (responseListener, connection) -> transportService.sendRequest(
                        connection,
                        TransportSearchAction.TYPE.name(),
                        ccsSearchRequest,
                        remoteRequestOptions,
                        new RemoteResponseHandler(responseListener, remoteClientResponseExecutor, circuitBreaker)
                    )
                )
            );

            remoteClusterService.maybeEnsureConnectedAndGetConnection(
                clusterAlias,
                shouldEstablishConnection(forceConnectTimeoutSecs, shouldSkipOnFailure),
                connectionListener
            );
        } else {
            SearchCoordinatorContext searchCoordinatorContext = SearchCoordinatorContext.snapshotProfileCoordinatorMetadata(searchRequest);
            SearchResponseMerger searchResponseMerger = createSearchResponseMerger(
                searchRequest.source(),
                timeProvider,
                aggReduceContextBuilder,
                searchCoordinatorContext,
                circuitBreaker
            );
            // The shared source is widened for outgoing subsearches, so snapshot mergers must reuse the requested page.
            final int originalFrom = searchResponseMerger.from;
            final int originalSize = searchResponseMerger.size;
            final int originalTrackTotalHitsUpTo = searchResponseMerger.trackTotalHitsUpTo;
            // Partial results merge responses that searchResponseMerger already holds and charges, so their merger gets no breaker.
            task.setSearchResponseMergerSupplier(
                () -> new SearchResponseMerger(
                    originalFrom,
                    originalSize,
                    originalTrackTotalHitsUpTo,
                    timeProvider,
                    aggReduceContextBuilder,
                    searchCoordinatorContext,
                    null
                )
            );
            final AtomicReference<Exception> exceptions = new AtomicReference<>();
            int totalClusters = resolvedIndices.getRemoteClusterIndices().size() + (resolvedIndices.getLocalIndices() == null ? 0 : 1);
            final CountDown countDown = new CountDown(totalClusters);
            for (Map.Entry<String, OriginalIndices> entry : resolvedIndices.getRemoteClusterIndices().entrySet()) {
                String clusterAlias = entry.getKey();
                boolean shouldSkipOnFailure = remoteClusterService.shouldSkipOnFailure(
                    clusterAlias,
                    searchRequest.allowPartialSearchResults()
                );
                OriginalIndices indices = entry.getValue();
                SearchRequest ccsSearchRequest = SearchRequest.subSearchRequest(
                    parentTaskId,
                    searchRequest,
                    indices.indices(),
                    indices.indicesOptions(),
                    clusterAlias,
                    timeProvider.absoluteStartMillis(),
                    false
                );
                ActionListener<SearchResponse> ccsListener = createCCSListener(
                    clusterAlias,
                    shouldSkipOnFailure,
                    countDown,
                    exceptions,
                    searchResponseMerger,
                    clusters,
                    task.getProgressListener(),
                    listener
                );

                SubscribableListener<Transport.Connection> connectionListener = getListenerWithOptionalTimeout(
                    forceConnectTimeoutSecs,
                    threadPool,
                    remoteClientResponseExecutor
                );

                connectionListener.addListener(
                    ccsListener.delegateFailure(
                        (responseListener, connection) -> transportService.sendRequest(
                            connection,
                            TransportSearchAction.REMOTE_TYPE.name(),
                            ccsSearchRequest,
                            remoteRequestOptions,
                            new RemoteResponseHandler(responseListener, remoteClientResponseExecutor, circuitBreaker)
                        )
                    )
                );

                remoteClusterService.maybeEnsureConnectedAndGetConnection(
                    clusterAlias,
                    shouldEstablishConnection(forceConnectTimeoutSecs, shouldSkipOnFailure),
                    connectionListener
                );
            }
            if (resolvedIndices.getLocalIndices() != null) {
                ActionListener<SearchResponse> ccsListener = createCCSListener(
                    RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
                    false,
                    countDown,
                    exceptions,
                    searchResponseMerger,
                    clusters,
                    task.getProgressListener(),
                    listener
                );
                SearchRequest ccsLocalSearchRequest = SearchRequest.subSearchRequest(
                    parentTaskId,
                    searchRequest,
                    resolvedIndices.getLocalIndices().indices(),
                    resolvedIndices.getLocalIndices().indicesOptions(),
                    RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
                    timeProvider.absoluteStartMillis(),
                    false
                );
                // Avoid CB leak in local request
                ccsLocalSearchRequest.setBufferSubSearchResponseForMultiSearch(false);
                localSearchConsumer.accept(ccsLocalSearchRequest, ccsListener);
            }
        }
    }

    /**
     * Charges the hits of a single remote cluster's response, which this node keeps until the response is written, as
     * {@link SearchResponseMerger} does for several clusters. Only hits are charged.
     *
     * @return the charge, to release with the response that keeps the hits, or {@code null} if there are none
     * @throws CircuitBreakingException if this node cannot hold the hits
     */
    @Nullable
    static Releasable chargeRemoteHits(SearchHits hits, CircuitBreaker circuitBreaker) {
        long bytes = SearchResponseMerger.estimateHitBytes(hits.getHits(), Set.of());
        if (bytes == 0L) {
            return null;
        }
        circuitBreaker.addEstimateBytesAndMaybeBreak(bytes, SearchResponseMerger.BREAKER_LABEL);
        return Releasables.assertOnce(() -> circuitBreaker.addWithoutBreaking(-bytes, SearchResponseMerger.BREAKER_LABEL));
    }

    /**
     * Charges a remote cluster's response while it arrives, and the hits read from it while its bytes are still on the heap. The listener
     * charges what it keeps once it has the response.
     * <p>
     * Each hit is charged once it is read, together with its inner hits. Until then it is on the heap uncharged, which matters most for a
     * hit with many large inner hits. A {@code _source} is a slice of the response and isn't charged again. Hits in aggregations and
     * suggestions are not charged while they are read.
     * <p>
     * Only a trip charged through the reservation reaches the listener as itself. Any other trip raised while reading arrives wrapped and
     * counts as the cluster's failure, see {@link #isTripOnThisNode}.
     */
    static final class RemoteResponseHandler extends ReservingResponseHandler<SearchResponse> {
        RemoteResponseHandler(ActionListener<? super SearchResponse> listener, Executor executor, CircuitBreaker circuitBreaker) {
            super(listener, SearchResponse::new, executor, circuitBreaker, SearchResponseMerger.BREAKER_LABEL);
        }

        @Override
        public SearchResponse read(StreamInput in) throws IOException {
            return super.read(reservation.chargeDecoded(in));
        }

        @Override
        public void handleResponse(SearchResponse response) {
            // Released first, since the listener charges the same hits and would otherwise have to fit them twice.
            reservation.releaseDecoded();
            super.handleResponse(response);
        }

        @Override
        public void handleException(TransportException e) {
            // Also called when reading the response fails, which releases what was read.
            reservation.releaseDecoded();
            super.handleException(e);
        }
    }

    /**
     * Reads a remote cluster's search shards response. A trip on this node while the request is written reaches the listener as the
     * {@link CircuitBreakingException} itself rather than wrapped in a transport exception, as with {@link RemoteResponseHandler}, so that
     * it fails the search even if the cluster can be skipped, see {@link #isTripOnThisNode}.
     */
    static final class SearchShardsResponseHandler extends ActionListenerResponseHandler<SearchShardsResponse> {
        SearchShardsResponseHandler(ActionListener<? super SearchShardsResponse> listener, Executor executor) {
            super(listener, SearchShardsResponse::new, executor);
        }

        @Override
        public void handleException(TransportException e) {
            if (ShardResponseReservation.sendTrip(e) instanceof CircuitBreakingException breakerTrip) {
                listener.onFailure(breakerTrip);
            } else {
                super.handleException(e);
            }
        }
    }

    /**
     * Whether {@code e} is a circuit breaker trip on this node. Unlike a failure of the remote cluster, which arrives wrapped in a
     * transport exception, a 429 included, it fails the search even if the cluster can be skipped.
     */
    static boolean isTripOnThisNode(Exception e) {
        return e instanceof CircuitBreakingException;
    }

    static SearchProfileResults getSearchProfileResults(SearchResponse searchResponse, SearchCoordinatorContext searchCoordinatorContext) {
        Map<String, SearchProfileShardResult> profileResults = searchResponse.getSearchProfileShardResults();
        SearchProfileResults profile = profileResults == null || profileResults.isEmpty() ? null : new SearchProfileResults(profileResults);

        if (profile != null) {
            profile.setOriginalSource(searchCoordinatorContext.originalSource());
            profile.setRequestIndices(searchCoordinatorContext.requestIndices());
        }
        return profile;
    }

    static SearchResponseMerger createSearchResponseMerger(
        SearchSourceBuilder source,
        SearchTimeProvider timeProvider,
        AggregationReduceContext.Builder aggReduceContextBuilder,
        SearchCoordinatorContext searchCoordinatorContext,
        @Nullable CircuitBreaker circuitBreaker
    ) {
        final int from;
        final int size;
        final int trackTotalHitsUpTo;
        if (source == null) {
            from = SearchService.DEFAULT_FROM;
            size = SearchService.DEFAULT_SIZE;
            trackTotalHitsUpTo = SearchContext.DEFAULT_TRACK_TOTAL_HITS_UP_TO;
        } else {
            from = source.from() == -1 ? SearchService.DEFAULT_FROM : source.from();
            size = source.size() == -1 ? SearchService.DEFAULT_SIZE : source.size();
            trackTotalHitsUpTo = source.trackTotalHitsUpTo() == null
                ? SearchContext.DEFAULT_TRACK_TOTAL_HITS_UP_TO
                : source.trackTotalHitsUpTo();
            // here we modify the original source so we can re-use it by setting it to each outgoing search request
            source.from(0);
            source.size(from + size);
        }
        return new SearchResponseMerger(
            from,
            size,
            trackTotalHitsUpTo,
            timeProvider,
            aggReduceContextBuilder,
            searchCoordinatorContext,
            circuitBreaker
        );
    }

    /**
     * Reconciliation is only done when Cross Project Search is enabled and requests originate from a CPS
     * compatible endpoints. Outside CPS, we're sure of projects involved and their corresponding indices.
     * However, in CPS, it may be possible that indices can exist anywhere:
     * <ul>
     *     <li>Only on the origin</li>
     *     <li>Only on the linked project(s)</li>
     *     <li>Both on the origin and the linked project(s), and,</li>
     *     <li>Nowhere</li>
     * </ul>
     *
     * Therefore, we only need to include the details of those projects hosting our indices and participating
     * in the search. Otherwise, we risk unnecessarily including them in the execution metadata and marking
     * their statuses as "successful", potentially misleading users into believing that they returned results
     * and participated in the search.
     *
     * Note that this code runs after the SearchShards API's responses have been pieced back and the CPS index
     * validation is complete.
     * @param originResolvedIdxExpressions The resolution result from origin's Security Action Filter.
     * @param shardResponses Responses pieced back from SearchShards API.
     * @param projects The clusters originally in scope for the query.
     * @return A new Clusters object containing only the Search-participating projects.
     */
    static SearchResponse.Clusters reconcileProjects(
        ResolvedIndexExpressions originResolvedIdxExpressions,
        Map<String, SearchShardsResponse> shardResponses,
        SearchResponse.Clusters projects
    ) {
        /*
         * We only fire a SearchShards API call for a project if it needs to be searched. This can either mean that it was
         * part of the search due to the flatworld behaviour, or that it was targeted specifically. If it returns an
         * empty response, it's because the project does not host any of our specified indices.
         */
        Set<String> linkedProjectsWithResponses = shardResponses.entrySet()
            .stream()
            .filter(ssr -> ssr.getValue().getGroups().isEmpty() == false)
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());

        boolean shouldIncludeOrigin = originResolvedIdxExpressions.expressions()
            .stream()
            .anyMatch(
                expr -> expr.localExpressions().localIndexResolutionResult() == ResolvedIndexExpression.LocalIndexResolutionResult.SUCCESS
            );

        Map<String, SearchResponse.Cluster> reconciledMap = new HashMap<>();
        for (String project : projects.getClusterAliases()) {
            SearchResponse.Cluster computedProjectInfo = projects.getCluster(project);
            /*
             * Selection criteria for a `project` to be included in the metadata:
             *   - This is the origin project, and there was a "success"ful resolution by the Security Action Filter,
             *   - This is a linked project with a non-empty response from SearchShards API, or,
             *   - There was an issue with this project, so let's carry over the failures and reporting them.
             */
            boolean shouldAdd = false;
            if (shouldIncludeOrigin && project.equals(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY)) {
                shouldAdd = true;
            } else if (linkedProjectsWithResponses.contains(project)) {
                shouldAdd = true;
            } else if (computedProjectInfo.getFailures().isEmpty() == false) {
                shouldAdd = true;
            }

            if (shouldAdd) {
                reconciledMap.put(project, computedProjectInfo);
            }
        }

        /*
         * We don't show any metadata in the response if there are no linked projects to search.
         * In that case, it's alright to return `Clusters.EMPTY` and is in fact what we do in
         * stateful, i.e. outside CPS.
         */
        if (reconciledMap.isEmpty()
            || (reconciledMap.size() == 1 && reconciledMap.get(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY) != null)) {
            return SearchResponse.Clusters.EMPTY;
        }

        return new SearchResponse.Clusters(reconciledMap, false);
    }

    /**
     * Only used for ccs_minimize_roundtrips=true pathway
     * If Cross-Project Search (CPS) is enabled, then this method will fan out to the linked projects to resolve and validate their indices.
     */
    void collectRemoteResolvedIndices(
        TaskId parentTaskId,
        boolean resolvesCrossProject,
        SearchRequest rewritten,
        IndicesOptions resolutionIdxOpts,
        ResolvedIndices originalResolvedIndices,
        ActionListener<ResolvedIndices> listener
    ) {
        if (resolvesCrossProject) {
            var numProjectsToResolve = originalResolvedIndices.getRemoteClusterIndices().size();
            assert numProjectsToResolve > 0 : "At least one index is required to resolve cross project indices";
            assert rewritten.getResolvedIndexExpressions() != null : "ResolvedIndexExpressions must be set when cross project is enabled";

            ActionListener<Collection<Map.Entry<String, SearchPlanningPhaseResolutionResult>>> responsesByProjectListener = listener
                .delegateFailureAndWrap(
                    (l, responsesByProject) -> mergeResolvedIndices(
                        originalResolvedIndices,
                        responsesByProject,
                        rewritten,
                        resolutionIdxOpts,
                        l
                    )
                );

            ActionListener<Map.Entry<String, SearchPlanningPhaseResolutionResult>> resolveIndexFanOutListener;
            if (numProjectsToResolve > 1) {
                resolveIndexFanOutListener = new GroupedActionListener<>(numProjectsToResolve, responsesByProjectListener);
            } else {
                resolveIndexFanOutListener = responsesByProjectListener.map(Collections::singleton);
            }

            originalResolvedIndices.getRemoteClusterIndices()
                .forEach(
                    (projectName, projectIndices) -> resolveRemoteCrossProjectIndex(
                        parentTaskId,
                        rewritten,
                        resolutionIdxOpts,
                        projectName,
                        projectIndices,
                        resolveIndexFanOutListener
                    )
                );
        } else {
            listener.onResponse(originalResolvedIndices);
        }
    }

    /**
     * Only used for ccs_minimize_roundtrips=true pathway
     */
    private static void mergeResolvedIndices(
        ResolvedIndices originalResolvedIndices,
        Collection<Map.Entry<String, SearchPlanningPhaseResolutionResult>> responsesByProject,
        SearchRequest rewritten,
        IndicesOptions resolutionIdxOpts,
        ActionListener<ResolvedIndices> listener
    ) {
        Map<String, Exception> remoteExceptions = new HashMap<>();
        HashMap<String, ResolvedIndexExpressions> resolvedExpressions = new HashMap<>();

        for (Map.Entry<String, SearchPlanningPhaseResolutionResult> entry : responsesByProject) {
            String projectName = entry.getKey();
            SearchPlanningPhaseResolutionResult result = entry.getValue();

            if (result.response() instanceof ResolveIndexAction.Response response) {
                // There was a valid, non-null response from the _resolve/index API for this linked project.
                resolvedExpressions.put(projectName, response.getResolvedIndexExpressions());
            } else if (result.error() != null) {
                // There was an error communicating with the linked project and the error was already logged.
                remoteExceptions.put(projectName, result.error());
            }
        }

        /*
         * Projects that do not host the indices participating in a search should not appear in
         * the search response's metadata. For MRT=false, this is handled by reconcileProjects().
         * For MRT=true, we handle it here.
         */
        boolean includeOriginProjectInMetadata = rewritten.getResolvedIndexExpressions()
            .expressions()
            .stream()
            .anyMatch(e -> e.localExpressions().localIndexResolutionResult() == ResolvedIndexExpression.LocalIndexResolutionResult.SUCCESS);

        ElasticsearchException ex = CrossProjectIndexResolutionValidator.validate(
            rewritten.indicesOptions(),
            rewritten.getProjectRouting(),
            rewritten.getResolvedIndexExpressions(),
            resolvedExpressions,
            remoteExceptions
        );

        if (ex != null) {
            listener.onFailure(ex);
        } else {
            HashMap<String, OriginalIndices> participatingLinkedProjects = new HashMap<>();
            for (var entry : resolvedExpressions.entrySet()) {
                boolean hasAnyResolvedIndices = entry.getValue().expressions().stream().anyMatch(expression -> {
                    var localExpressions = expression.localExpressions();
                    return localExpressions.localIndexResolutionResult() == ResolvedIndexExpression.LocalIndexResolutionResult.SUCCESS
                        && localExpressions.indices().isEmpty() == false;
                });
                if (hasAnyResolvedIndices) {
                    participatingLinkedProjects.put(entry.getKey(), originalResolvedIndices.getRemoteClusterIndices().get(entry.getKey()));
                }
            }

            /*
             * Because we're considering unresponsive projects as participating and instantiating a `Clusters` object based
             * on this info, we can track future connection errors (when fanning out a search op) and display them in the
             * search response's metadata section.
             */
            for (String unresponsiveProject : remoteExceptions.keySet()) {
                participatingLinkedProjects.put(
                    unresponsiveProject,
                    originalResolvedIndices.getRemoteClusterIndices().get(unresponsiveProject)
                );
            }

            listener.onResponse(
                new ResolvedIndices(
                    participatingLinkedProjects,
                    includeOriginProjectInMetadata ? originalResolvedIndices.getLocalIndices() : null,
                    originalResolvedIndices.getConcreteLocalIndicesMetadata()
                )
            );
        }
    }

    /**
     * Only used for ccs_minimize_roundtrips=true pathway
     */
    private void resolveRemoteCrossProjectIndex(
        TaskId parentTaskId,
        SearchRequest rewritten,
        IndicesOptions resolutionIdxOpts,
        String projectName,
        OriginalIndices projectIndices,
        ActionListener<Map.Entry<String, SearchPlanningPhaseResolutionResult>> listener
    ) {
        SubscribableListener<Transport.Connection> connectionListener = getListenerWithOptionalTimeout(
            forceConnectTimeoutSecs,
            threadPool,
            threadPool.executor(ThreadPool.Names.SEARCH_COORDINATION)
        );

        ResolveIndexAction.Request resolveIndexRequest = new ResolveIndexAction.Request(projectIndices.indices(), resolutionIdxOpts);
        resolveIndexRequest.setParentTask(parentTaskId);

        connectionListener.addListener(listener.delegateResponse((l, error) -> {
            logger.debug("Failed to communicate with the linked project [{}], error: {}", projectName, error);
            l.onResponse(Map.entry(projectName, new SearchPlanningPhaseResolutionResult(null, error)));
        })
            .delegateFailure(
                (delegate, connection) -> transportService.sendRequest(
                    connection,
                    ResolveIndexAction.REMOTE_TYPE.name(),
                    resolveIndexRequest,
                    TransportRequestOptions.EMPTY,
                    new ActionListenerResponseHandler<>(
                        delegate.map(response -> Map.entry(projectName, new SearchPlanningPhaseResolutionResult(response, null))),
                        ResolveIndexAction.Response::new,
                        threadPool.executor(ThreadPool.Names.SEARCH_COORDINATION)
                    )
                )
            ));

        remoteClusterService.maybeEnsureConnectedAndGetConnection(
            projectName,
            shouldEstablishConnection(
                forceConnectTimeoutSecs,
                remoteClusterService.shouldSkipOnFailure(projectName, rewritten.allowPartialSearchResults())
            ),
            connectionListener
        );
    }

    /**
     * Collect remote search shards that we need to search for potential matches.
     * Used for ccs_minimize_roundtrips=false
     */
    static void collectSearchShards(
        TaskId parentTaskId,
        IndicesOptions originalIdxOpts,
        String preference,
        String routing,
        boolean routingFromSlice,
        QueryBuilder query,
        boolean allowPartialResults,
        SearchContextId searchContext,
        Map<String, OriginalIndices> remoteIndicesByCluster,
        SearchResponse.Clusters clusters,
        SearchTimeProvider timeProvider,
        TransportService transportService,
        ActionListener<Map<String, SearchShardsResponse>> listener,
        TimeValue forceConnectTimeoutSecs,
        boolean resolvesCrossProject,
        ResolvedIndexExpressions originResolvedIdxExpressions,
        String projectRouting,
        TransportRequestOptions remoteRequestOptions
    ) {
        RemoteClusterService remoteClusterService = transportService.getRemoteClusterService();
        final CountDown responsesCountDown = new CountDown(remoteIndicesByCluster.size());
        final Map<String, SearchShardsResponse> searchShardsResponses = new ConcurrentHashMap<>();
        final Map<String, Exception> remoteExceptions = new ConcurrentHashMap<>();
        final AtomicReference<Exception> exceptions = new AtomicReference<>();
        for (Map.Entry<String, OriginalIndices> entry : remoteIndicesByCluster.entrySet()) {
            final String clusterAlias = entry.getKey();
            boolean shouldSkipOnFailure = remoteClusterService.shouldSkipOnFailure(clusterAlias, allowPartialResults);
            CCSActionListener<SearchShardsResponse, Map<String, SearchShardsResponse>> singleListener = new CCSActionListener<>(
                clusterAlias,
                shouldSkipOnFailure,
                responsesCountDown,
                exceptions,
                remoteExceptions,
                clusters,
                listener
            ) {
                @Override
                void innerOnResponse(SearchShardsResponse searchShardsResponse) {
                    assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.SEARCH_COORDINATION);
                    searchShardsResponses.put(clusterAlias, searchShardsResponse);
                }

                @Override
                Map<String, SearchShardsResponse> createFinalResponse() {
                    if (resolvesCrossProject && originResolvedIdxExpressions != null) {
                        Map<String, ResolvedIndexExpressions> resolvedIndexExpressions = new HashMap<>();
                        for (Map.Entry<String, SearchShardsResponse> entry : searchShardsResponses.entrySet()) {
                            if (entry.getValue().getResolvedIndexExpressions() == null) {
                                throw new IllegalArgumentException(
                                    "Failed to get resolved index expressions for cluster [" + entry.getKey() + "]"
                                );
                            }
                            resolvedIndexExpressions.put(entry.getKey(), entry.getValue().getResolvedIndexExpressions());
                        }
                        // We do not use the relaxed index options here when validating indices' existence.
                        ElasticsearchException validationEx = CrossProjectIndexResolutionValidator.validate(
                            originalIdxOpts,
                            projectRouting,
                            originResolvedIdxExpressions,
                            resolvedIndexExpressions,
                            remoteExceptions
                        );
                        if (validationEx != null) {
                            throw validationEx;
                        }
                    }
                    return searchShardsResponses;
                }
            };

            var threadPool = transportService.getThreadPool();
            var connectionListener = getListenerWithOptionalTimeout(
                forceConnectTimeoutSecs,
                threadPool,
                threadPool.executor(ThreadPool.Names.SEARCH_COORDINATION)
            );

            connectionListener.addListener(singleListener.delegateFailure((responseListener, connection) -> {
                /*
                 * It may be possible that indices do not exist on the project that SearchShards API is targeting.
                 * In such cases, it throws an error because it calls the index resolution APIs underneath. We relax
                 * the index options to prevent this from happening, iff this is a CPS request and CPS is enabled.
                 * Also, it's fine to pass in these relaxed options to it because SearchShardsRequest#allowsCrossProject()
                 * returns false anyway and the index rewriting does not happen downstream.
                 */
                IndicesOptions searchShardsIdxOpts = resolvesCrossProject
                    ? indicesOptionsForCrossProjectFanout(originalIdxOpts)
                    : originalIdxOpts;

                final String[] indices = entry.getValue().indices();
                final Executor responseExecutor = transportService.getThreadPool().executor(ThreadPool.Names.SEARCH_COORDINATION);
                // TODO: support point-in-time
                if (searchContext == null) {
                    SearchShardsRequest searchShardsRequest = new SearchShardsRequest(
                        indices,
                        searchShardsIdxOpts,
                        query,
                        routing,
                        routingFromSlice,
                        preference,
                        allowPartialResults,
                        clusterAlias
                    );

                    searchShardsRequest.setParentTask(parentTaskId);
                    transportService.sendRequest(
                        connection,
                        TransportSearchShardsAction.TYPE.name(),
                        searchShardsRequest,
                        remoteRequestOptions,
                        new SearchShardsResponseHandler(responseListener, responseExecutor)
                    );
                } else {
                    // does not do a can-match
                    ClusterSearchShardsRequest searchShardsRequest = new ClusterSearchShardsRequest(
                        MasterNodeRequest.INFINITE_MASTER_NODE_TIMEOUT,
                        indices
                    ).indicesOptions(searchShardsIdxOpts)
                        .local(true)
                        .preference(preference)
                        .routing(routing)
                        .setRoutingFromSlice(routingFromSlice);

                    searchShardsRequest.setParentTask(parentTaskId);
                    transportService.sendRequest(
                        connection,
                        TransportClusterSearchShardsAction.TYPE.name(),
                        searchShardsRequest,
                        TransportRequestOptions.EMPTY,
                        new ActionListenerResponseHandler<>(
                            singleListener.map(SearchShardsResponse::fromLegacyResponse),
                            ClusterSearchShardsResponse::new,
                            responseExecutor
                        )
                    );
                }
            }));

            remoteClusterService.maybeEnsureConnectedAndGetConnection(
                clusterAlias,
                shouldEstablishConnection(forceConnectTimeoutSecs, shouldSkipOnFailure),
                connectionListener
            );
        }
    }

    /**
     * Only used for ccs_minimize_roundtrips=true pathway
     */
    static ActionListener<SearchResponse> createCCSListener(
        String clusterAlias,
        boolean shouldSkipOnFailure,
        CountDown countDown,
        AtomicReference<Exception> exceptions,
        SearchResponseMerger searchResponseMerger,
        SearchResponse.Clusters clusters,
        SearchProgressListener progressListener,
        ActionListener<SearchResponse> originalListener
    ) {
        return new CCSActionListener<>(
            clusterAlias,
            shouldSkipOnFailure,
            countDown,
            exceptions,
            new HashMap<>(),
            clusters,
            ActionListener.releaseAfter(originalListener, searchResponseMerger)
        ) {
            @Override
            void innerOnResponse(SearchResponse searchResponse) {
                // The cluster answered, so it is marked successful even if this node then has no room for its response.
                ccsClusterInfoUpdate(searchResponse, clusters, clusterAlias, shouldSkipOnFailure);
                if (searchTripped()) {
                    // The search has tripped, so holding the response would be for nothing.
                    return;
                }
                try {
                    searchResponseMerger.add(searchResponse);
                } catch (CircuitBreakingException e) {
                    // This node cannot hold the response, which is not a failure of the cluster that sent it, so it fails the search
                    // even if the cluster could be skipped.
                    failSearch(e);
                    return;
                }
                progressListener.notifyClusterResponseMinimizeRoundtrips(clusterAlias, searchResponse);
            }

            @Override
            SearchResponse createFinalResponse() {
                return searchResponseMerger.getMergedResponse(clusters);
            }

            @Override
            protected void releaseResponse(SearchResponse searchResponse) {
                searchResponse.decRef();
            }
        };
    }

    /**
     * Creates a new Cluster object using shouldSkipOnFailure flag to set Status then swaps it in the clusters CHM at key clusterAlias but
     * does <b>not</b> append any exception to the list of shard failures. Used when all shards fail due to an internal cancel, since we
     * don't want to include exceptions due to the internal cancel in the response.
     */
    static void ccsClusterInfoUpdateInternalCancel(SearchResponse.Clusters clusters, String clusterAlias, boolean shouldSkipOnFailure) {
        clusters.swapCluster(clusterAlias, (k, v) -> {
            SearchResponse.Cluster.Status status;
            if (shouldSkipOnFailure) {
                status = SearchResponse.Cluster.Status.SKIPPED;
            } else {
                status = SearchResponse.Cluster.Status.FAILED;
            }
            return new SearchResponse.Cluster.Builder(v).setStatus(status).build();
        });
    }

    /**
     * Creates a new Cluster object using the {@link ShardSearchFailure} info and shouldSkipOnFailure
     * flag to set Status. Then it swaps it in the clusters CHM at key clusterAlias
     */
    static void ccsClusterInfoUpdate(
        ShardSearchFailure failure,
        SearchResponse.Clusters clusters,
        String clusterAlias,
        boolean shouldSkipOnFailure
    ) {
        clusters.swapCluster(clusterAlias, (k, v) -> {
            SearchResponse.Cluster.Status status;
            if (shouldSkipOnFailure) {
                status = SearchResponse.Cluster.Status.SKIPPED;
            } else {
                status = SearchResponse.Cluster.Status.FAILED;
            }
            return new SearchResponse.Cluster.Builder(v).setStatus(status)
                .setFailures(CollectionUtils.appendToCopy(v.getFailures(), failure))
                .build();
        });
    }

    /**
     * Helper method common to multiple ccs_minimize_roundtrips=true code paths.
     * Used to update a specific SearchResponse.Cluster object state based upon
     * the SearchResponse coming from the cluster coordinator the search was performed on.
     * @param searchResponse SearchResponse from cluster sub-search
     * @param clusters Clusters that the search was executed on
     * @param clusterAlias Alias of the cluster to be updated
     */
    private static void ccsClusterInfoUpdate(
        SearchResponse searchResponse,
        SearchResponse.Clusters clusters,
        String clusterAlias,
        boolean shouldSkipOnFailure
    ) {
        /*
         * Cluster Status logic:
         * 1) FAILED if total_shards > 0 && all shards failed && shouldSkipOnFailure=false
         * 2) SKIPPED if total_shards > 0 && all shards failed && shouldSkipOnFailure=true
         * 3) PARTIAL if it timed out
         * 4) PARTIAL if it at least one of the shards succeeded but not all
         * 5) SUCCESSFUL if no shards failed (and did not time out)
         */
        clusters.swapCluster(clusterAlias, (k, v) -> {
            SearchResponse.Cluster.Status status;
            int totalShards = searchResponse.getTotalShards();
            if (totalShards > 0 && searchResponse.getFailedShards() >= totalShards) {
                if (shouldSkipOnFailure) {
                    status = SearchResponse.Cluster.Status.SKIPPED;
                } else {
                    status = SearchResponse.Cluster.Status.FAILED;
                }
            } else if (searchResponse.isTimedOut()) {
                status = SearchResponse.Cluster.Status.PARTIAL;
            } else if (searchResponse.getFailedShards() > 0) {
                status = SearchResponse.Cluster.Status.PARTIAL;
            } else {
                status = SearchResponse.Cluster.Status.SUCCESSFUL;
            }
            return new SearchResponse.Cluster.Builder(v).setStatus(status)
                .setTotalShards(totalShards)
                .setSuccessfulShards(searchResponse.getSuccessfulShards())
                .setSkippedShards(searchResponse.getSkippedShards())
                .setFailedShards(searchResponse.getFailedShards())
                .setFailures(searchResponse.getShardFailures())
                .setTook(searchResponse.getTook())
                .setTimedOut(searchResponse.isTimedOut())
                .build();
        });
    }

    void executeLocalSearch(
        Task task,
        SearchTimeProvider timeProvider,
        SearchRequest searchRequest,
        ResolvedIndices resolvedIndices,
        ProjectState projectState,
        SearchResponse.Clusters clusterInfo,
        SearchPhaseProvider searchPhaseProvider
    ) {
        executeSearch(
            (SearchTask) task,
            timeProvider,
            searchRequest,
            resolvedIndices,
            Collections.emptyList(),
            Collections.emptyMap(),
            (clusterName, nodeId) -> null,
            projectState,
            Collections.emptyMap(),
            clusterInfo,
            searchPhaseProvider
        );
    }

    static BiFunction<String, String, DiscoveryNode> getRemoteClusterNodeLookup(Map<String, SearchShardsResponse> searchShardsResp) {
        Map<String, Map<String, DiscoveryNode>> clusterToNode = new HashMap<>();
        for (Map.Entry<String, SearchShardsResponse> entry : searchShardsResp.entrySet()) {
            String clusterAlias = entry.getKey();
            for (DiscoveryNode remoteNode : entry.getValue().getNodes()) {
                clusterToNode.computeIfAbsent(clusterAlias, k -> new HashMap<>()).put(remoteNode.getId(), remoteNode);
            }
        }
        return (clusterAlias, nodeId) -> {
            Map<String, DiscoveryNode> clusterNodes = clusterToNode.get(clusterAlias);
            if (clusterNodes == null) {
                throw new IllegalArgumentException("unknown remote cluster: " + clusterAlias);
            }
            return clusterNodes.get(nodeId);
        };
    }

    /**
     * Produce a list of {@link SearchShardIterator}s from the set of responses from remote clusters.
     * Used for ccs_minimize_roundtrips=false.
     */
    static List<SearchShardIterator> getRemoteShardsIterator(
        Map<String, SearchShardsResponse> searchShardsResponses,
        Map<String, OriginalIndices> remoteIndicesByCluster,
        Map<String, AliasFilter> aliasFilterMap
    ) {
        final List<SearchShardIterator> remoteShardIterators = new ArrayList<>();
        for (Map.Entry<String, SearchShardsResponse> entry : searchShardsResponses.entrySet()) {
            for (SearchShardsGroup searchShardsGroup : entry.getValue().getGroups()) {
                // add the cluster name to the remote index names for indices disambiguation
                // this ends up in the hits returned with the search response
                ShardId shardId = searchShardsGroup.shardId();
                AliasFilter aliasFilter = aliasFilterMap.get(shardId.getIndex().getUUID());
                String[] aliases = aliasFilter.getAliases();
                String clusterAlias = entry.getKey();
                String[] finalIndices = aliases.length == 0 ? new String[] { shardId.getIndexName() } : aliases;
                final OriginalIndices originalIndices = remoteIndicesByCluster.get(clusterAlias);
                assert originalIndices != null : "original indices are null for clusterAlias: " + clusterAlias;
                SearchShardIterator shardIterator = new SearchShardIterator(
                    clusterAlias,
                    shardId,
                    searchShardsGroup.allocatedNodes(),
                    new OriginalIndices(finalIndices, originalIndices.indicesOptions()),
                    null,
                    null,
                    searchShardsGroup.preFiltered(),
                    searchShardsGroup.skipped(),
                    searchShardsGroup.splitShardCountSummary()
                );
                remoteShardIterators.add(shardIterator);
            }
        }
        return remoteShardIterators;
    }

    static List<SearchShardIterator> getRemoteShardsIteratorFromPointInTime(
        Map<String, SearchShardsResponse> searchShardsResponses,
        SearchContextId searchContextId,
        TimeValue searchContextKeepAlive,
        Map<String, OriginalIndices> remoteClusterIndices
    ) {
        final List<SearchShardIterator> remoteShardIterators = new ArrayList<>();
        for (Map.Entry<String, SearchShardsResponse> entry : searchShardsResponses.entrySet()) {
            for (SearchShardsGroup group : entry.getValue().getGroups()) {
                final ShardId shardId = group.shardId();
                final SearchContextIdForNode perNode = searchContextId.shards().get(shardId);
                if (perNode == null) {
                    // the shard was skipped after can match, hence it is not even part of the pit id
                    continue;
                }
                final String clusterAlias = entry.getKey();
                assert clusterAlias.equals(perNode.getClusterAlias()) : clusterAlias + " != " + perNode.getClusterAlias();
                final List<String> targetNodes = new ArrayList<>(group.allocatedNodes().size());
                if (perNode.getNode() != null) {
                    // If the shard was available when the PIT was created, it's included.
                    // Otherwise, we add the shard iterator without a target node, allowing a partial search failure to
                    // be thrown when a search phase attempts to access it.
                    targetNodes.add(perNode.getNode());
                    ShardSearchContextId shardSearchContextId = perNode.getSearchContextId();
                    if (shardSearchContextId != null && shardSearchContextId.isRetryable()) {
                        for (String node : group.allocatedNodes()) {
                            if (node.equals(perNode.getNode()) == false) {
                                targetNodes.add(node);
                            }
                        }
                    }
                }
                assert remoteClusterIndices.get(clusterAlias) != null : "original indices are null for clusterAlias: " + clusterAlias;
                final OriginalIndices finalIndices = new OriginalIndices(
                    new String[] { shardId.getIndexName() },
                    remoteClusterIndices.get(clusterAlias).indicesOptions()
                );
                SearchShardIterator shardIterator = new SearchShardIterator(
                    clusterAlias,
                    shardId,
                    targetNodes,
                    finalIndices,
                    perNode.getSearchContextId(),
                    searchContextKeepAlive,
                    false,
                    false,
                    // This parameter is specific to the resharding feature.
                    // Resharding is currently not supported with CCS.
                    SplitShardCountSummary.UNSET
                );
                remoteShardIterators.add(shardIterator);
            }
        }
        assert checkAllRemotePITShardsWereReturnedBySearchShards(searchContextId.shards(), searchShardsResponses)
            : "search shards did not return remote shards that PIT included: " + searchContextId.shards();
        return remoteShardIterators;
    }

    private static boolean checkAllRemotePITShardsWereReturnedBySearchShards(
        Map<ShardId, SearchContextIdForNode> searchContextIdShards,
        Map<String, SearchShardsResponse> searchShardsResponses
    ) {
        Map<ShardId, SearchContextIdForNode> searchContextIdForNodeMap = new HashMap<>(searchContextIdShards);
        for (SearchShardsResponse searchShardsResponse : searchShardsResponses.values()) {
            for (SearchShardsGroup group : searchShardsResponse.getGroups()) {
                searchContextIdForNodeMap.remove(group.shardId());
            }
        }
        return searchContextIdForNodeMap.values()
            .stream()
            .allMatch(searchContextIdForNode -> searchContextIdForNode.getClusterAlias() == null);
    }

    /**
     * If any of the indices we are searching are frozen, issue deprecation warning.
     */
    void frozenIndexCheck(ResolvedIndices resolvedIndices) {
        List<String> frozenIndices = new ArrayList<>();
        Map<Index, IndexMetadata> indexMetadataMap = resolvedIndices.getConcreteLocalIndicesMetadata();
        for (var entry : indexMetadataMap.entrySet()) {
            if (entry.getValue().getSettings().getAsBoolean("index.frozen", false)) {
                frozenIndices.add(entry.getKey().getName());
            }
        }

        if (frozenIndices.isEmpty() == false) {
            DEPRECATION_LOGGER.warn(
                DeprecationCategory.INDICES,
                "search-frozen-indices",
                FROZEN_INDICES_DEPRECATION_MESSAGE,
                String.join(",", frozenIndices)
            );
        }
    }

    /**
     * Execute search locally and for all given remote shards.
     * Used when minimize_roundtrips=false or for local search.
     */
    private void executeSearch(
        SearchTask task,
        SearchTimeProvider timeProvider,
        SearchRequest searchRequest,
        ResolvedIndices resolvedIndices,
        List<SearchShardIterator> remoteShardIterators,
        Map<String, Integer> numSkippedShards,
        BiFunction<String, String, DiscoveryNode> remoteConnections,
        ProjectState projectState,
        Map<String, AliasFilter> remoteAliasMap,
        SearchResponse.Clusters clusters,
        SearchPhaseProvider searchPhaseProvider
    ) {
        if (searchRequest.allowPartialSearchResults() == null) {
            // No user preference defined in search request - apply cluster service default
            searchRequest.allowPartialSearchResults(searchService.defaultAllowPartialSearchResults());
        }
        validateAndResolveSearchSliceRouting(searchRequest, resolvedIndices.getConcreteLocalIndicesMetadata(), searchRequest.indices());

        // TODO: I think startTime() should become part of ActionRequest and that should be used both for index name
        // date math expressions and $now in scripts. This way all apis will deal with now in the same way instead
        // of just for the _search api
        final List<SearchShardIterator> localShardIterators;
        final Map<String, AliasFilter> aliasFilter;

        final String[] concreteLocalIndices;
        if (resolvedIndices.getSearchContextId() != null) {
            assert searchRequest.pointInTimeBuilder() != null;
            aliasFilter = resolvedIndices.getSearchContextId().aliasFilter();
            concreteLocalIndices = resolvedIndices.getLocalIndices() == null ? new String[0] : resolvedIndices.getLocalIndices().indices();
            localShardIterators = getLocalShardsIteratorFromPointInTime(
                projectState,
                searchRequest.indicesOptions(),
                searchRequest.getLocalClusterAlias(),
                resolvedIndices.getSearchContextId(),
                searchRequest.pointInTimeBuilder().getKeepAlive(),
                searchRequest.allowPartialSearchResults()
            );
        } else {
            final Index[] indices = resolvedIndices.getConcreteLocalIndices();
            concreteLocalIndices = Arrays.stream(indices).map(Index::getName).toArray(String[]::new);
            final Set<ResolvedExpression> indicesAndAliases = indexNameExpressionResolver.resolveExpressionsIgnoringRemotes(
                projectState.metadata(),
                searchRequest.indices()
            );
            aliasFilter = buildIndexAliasFilters(projectState, indicesAndAliases, indices);
            aliasFilter.putAll(remoteAliasMap);
            localShardIterators = getLocalShardsIterator(
                projectState,
                searchRequest,
                searchRequest.getLocalClusterAlias(),
                indicesAndAliases,
                concreteLocalIndices,
                responseCollectorService,
                searchTransportService.getPendingSearchRequests(),
                false
            );

            // localShardIterators is empty since there are no matching indices. In such cases,
            // we update the local cluster's status from RUNNING to SUCCESSFUL right away. Before
            // we attempt to do that, we must ensure that the local cluster was specified in the user's
            // search request. This is done by trying to fetch the local cluster via getCluster() and
            // checking for a non-null return value. If the local cluster was never specified, its status
            // update can be skipped.
            if (localShardIterators.isEmpty()
                && clusters != SearchResponse.Clusters.EMPTY
                && clusters.getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY) != null) {
                var skipped = numSkippedShards.getOrDefault(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, 0);
                clusters.swapCluster(
                    RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
                    (alias, v) -> new SearchResponse.Cluster.Builder(v).setStatus(SearchResponse.Cluster.Status.SUCCESSFUL)
                        .setTotalShards(skipped)
                        .setSuccessfulShards(skipped)
                        .setSkippedShards(skipped)
                        .setFailedShards(0)
                        .setFailures(Collections.emptyList())
                        .setTook(TimeValue.timeValueMillis(0))
                        .setTimedOut(false)
                        .build()
                );
            }
        }
        final List<SearchShardIterator> shardIterators = mergeShardsIterators(localShardIterators, remoteShardIterators);

        failIfOverShardCountLimit(clusterService, shardIterators.size());

        if (searchRequest.getWaitForCheckpoints().isEmpty() == false) {
            if (remoteShardIterators.isEmpty() == false) {
                throw new IllegalArgumentException("Cannot use wait_for_checkpoints parameter with cross-cluster searches.");
            } else {
                validateAndResolveWaitForCheckpoint(projectState, indexNameExpressionResolver, searchRequest, concreteLocalIndices);
            }
        }

        Map<String, Float> concreteIndexBoosts = resolveIndexBoosts(searchRequest, projectState.cluster());

        adjustSearchType(searchRequest, shardIterators.size() == 1);

        final DiscoveryNodes nodes = projectState.cluster().nodes();
        BiFunction<String, String, Transport.Connection> connectionLookup = buildConnectionLookup(
            searchRequest.getLocalClusterAlias(),
            nodes::get,
            remoteConnections,
            searchTransportService::getConnection
        );
        final Executor asyncSearchExecutor = asyncSearchExecutor(concreteLocalIndices);
        final int numShardIterators = localShardIterators.size() + remoteShardIterators.size();
        final int numSkippedTotal = CollectionUtils.sumIntValues(numSkippedShards);
        final boolean preFilterSearchShards = shouldPreFilterSearchShards(
            projectState,
            searchRequest,
            concreteLocalIndices,
            numShardIterators + numSkippedTotal,
            defaultPreFilterShardSize
        );
        // CanMatch will sort iterators after coordinator filtering. If filtering isn't done, we need to sort before the next phase
        final List<SearchShardIterator> iteratorsForSearchPhase;
        if (preFilterSearchShards == false) {
            shardIterators.sort(SearchShardIterator::compareTo);
            // Remote search_shards can return shards with skip=true (can-match). Exclude them from the query phase
            // and merge their counts into numSkippedShards so the phase only receives shards that must be queried.
            iteratorsForSearchPhase = new ArrayList<>(shardIterators.size());
            for (SearchShardIterator it : shardIterators) {
                if (it.skip()) {
                    numSkippedShards.merge(
                        Objects.requireNonNullElse(it.getClusterAlias(), RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY),
                        1,
                        Integer::sum
                    );
                } else {
                    iteratorsForSearchPhase.add(it);
                }
            }
        } else {
            iteratorsForSearchPhase = shardIterators;
        }

        // system searches are not recorded, as in SearchMetricsSink
        final Map<String, Object> searchRequestAttributes = QueryCaptureContext.isSystemSearch(
            SearchCaptureContext.indexNames(searchRequest, namedWriteableRegistry),
            systemNamePredicate
        ) ? null : SearchRequestAttributesExtractor.extractAttributes(searchRequest, concreteLocalIndices);
        searchPhaseProvider.runNewSearchPhase(
            task,
            searchRequest,
            asyncSearchExecutor,
            iteratorsForSearchPhase,
            numSkippedShards,
            timeProvider,
            connectionLookup,
            projectState.cluster(),
            Collections.unmodifiableMap(aliasFilter),
            concreteIndexBoosts,
            preFilterSearchShards,
            threadPool,
            clusters,
            searchRequestAttributes
        );
    }

    Executor asyncSearchExecutor(final String[] indices) {
        boolean seenSystem = false;
        boolean seenCritical = false;
        for (String index : indices) {
            final String executorName = executorSelector.executorForSearch(index);
            switch (executorName) {
                case SYSTEM_READ -> seenSystem = true;
                case SYSTEM_CRITICAL_READ -> seenCritical = true;
                default -> {
                    return threadPool.executor(executorName);
                }
            }
        }
        final String executor;
        if (seenSystem == false && seenCritical) {
            executor = SYSTEM_CRITICAL_READ;
        } else if (seenSystem) {
            executor = SYSTEM_READ;
        } else {
            executor = ThreadPool.Names.SEARCH;
        }
        return threadPool.executor(executor);
    }

    static BiFunction<String, String, Transport.Connection> buildConnectionLookup(
        String requestClusterAlias,
        Function<String, DiscoveryNode> localNodes,
        BiFunction<String, String, DiscoveryNode> remoteNodes,
        BiFunction<String, DiscoveryNode, Transport.Connection> nodeToConnection
    ) {
        return (clusterAlias, nodeId) -> {
            final DiscoveryNode discoveryNode;
            final boolean remoteCluster;
            if (clusterAlias == null || requestClusterAlias != null) {
                assert requestClusterAlias == null || requestClusterAlias.equals(clusterAlias);
                discoveryNode = localNodes.apply(nodeId);
                remoteCluster = false;
            } else {
                discoveryNode = remoteNodes.apply(clusterAlias, nodeId);
                remoteCluster = true;
            }
            if (discoveryNode == null) {
                throw new IllegalStateException("no node found for id: " + nodeId);
            }
            return nodeToConnection.apply(remoteCluster ? clusterAlias : null, discoveryNode);
        };
    }

    static boolean shouldPreFilterSearchShards(
        ProjectState projectState,
        SearchRequest searchRequest,
        String[] indices,
        int numShards,
        int defaultPreFilterShardSize
    ) {
        if (searchRequest.searchType() != QUERY_THEN_FETCH) {
            // we can't do this for DFS it needs to fan out to all shards all the time
            return false;
        }
        SearchSourceBuilder source = searchRequest.source();
        Integer preFilterShardSize = searchRequest.getPreFilterShardSize();
        if (preFilterShardSize == null) {
            if (hasReadOnlyIndices(indices, projectState) || hasPrimaryFieldSort(source)) {
                preFilterShardSize = 1;
            } else {
                preFilterShardSize = defaultPreFilterShardSize;
            }
        }
        return preFilterShardSize < numShards && (SearchService.canRewriteToMatchNone(source) || hasPrimaryFieldSort(source));
    }

    private static boolean hasReadOnlyIndices(String[] indices, ProjectState projectState) {
        var blocks = projectState.blocks();
        if (blocks.global(projectState.projectId()).isEmpty() && blocks.indices(projectState.projectId()).isEmpty()) {
            // short circuit optimization because block check below is relatively expensive for many indices
            return false;
        }
        for (String index : indices) {
            ClusterBlockException writeBlock = blocks.indexBlockedException(projectState.projectId(), ClusterBlockLevel.WRITE, index);
            if (writeBlock != null) {
                return true;
            }
        }
        return false;
    }

    // package private for testing
    static List<SearchShardIterator> mergeShardsIterators(
        List<SearchShardIterator> localShardIterators,
        List<SearchShardIterator> remoteShardIterators
    ) {
        final List<SearchShardIterator> shards;
        if (remoteShardIterators.isEmpty()) {
            shards = localShardIterators;
        } else {
            shards = CollectionUtils.concatLists(remoteShardIterators, localShardIterators);
        }
        return shards;
    }

    interface SearchPhaseProvider {
        void runNewSearchPhase(
            SearchTask task,
            SearchRequest searchRequest,
            Executor executor,
            List<SearchShardIterator> shardIterators,
            Map<String, Integer> skippedByClusterAlias,
            SearchTimeProvider timeProvider,
            BiFunction<String, String, Transport.Connection> connectionLookup,
            ClusterState clusterState,
            Map<String, AliasFilter> aliasFilter,
            Map<String, Float> concreteIndexBoosts,
            boolean preFilter,
            ThreadPool threadPool,
            SearchResponse.Clusters clusters,
            Map<String, Object> searchRequestAttributes
        );
    }

    private class AsyncSearchActionProvider implements SearchPhaseProvider {
        private final ActionListener<SearchResponse> listener;
        private final QueryScheduler.QueryPart coordination;

        AsyncSearchActionProvider(ActionListener<SearchResponse> listener, QueryScheduler.QueryPart coordination) {
            this.listener = listener;
            this.coordination = coordination;
        }

        @Override
        public void runNewSearchPhase(
            SearchTask task,
            SearchRequest searchRequest,
            Executor executor,
            List<SearchShardIterator> shardIterators,
            Map<String, Integer> skippedByClusterAlias,
            SearchTimeProvider timeProvider,
            BiFunction<String, String, Transport.Connection> connectionLookup,
            ClusterState clusterState,
            Map<String, AliasFilter> aliasFilter,
            Map<String, Float> concreteIndexBoosts,
            boolean preFilter,
            ThreadPool threadPool,
            SearchResponse.Clusters clusters,
            Map<String, Object> searchRequestAttributes
        ) {
            // system searches have no attributes and are not measured. The shards that can_match skips are not read
            if (searchRequestAttributes != null) {
                List<ShardId> localShards = coordinatorShards(shardIterators, searchRequest.getLocalClusterAlias());
                task.coordinatorLoadIfUnset(() -> new CoordinatorQueryLoad(searchService.coordinatorSearchLoad()))
                    .setShards(localShards, (int) shardIterators.stream().filter(it -> it.skip() == false).count() - localShards.size());
            }
            if (preFilter) {
                // only for aggs we need to contact shards even if there are no matches
                boolean requireAtLeastOneMatch = searchRequest.source() != null && searchRequest.source().aggregations() != null;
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
                    requireAtLeastOneMatch,
                    searchService.getCoordinatorRewriteContextProvider(timeProvider::absoluteStartMillis),
                    searchResponseMetrics,
                    searchRequestAttributes,
                    false,
                    clusterState
                ).addListener(listener.delegateFailureAndWrap((l, canMatchResult) -> {
                    skippedByClusterAlias.forEach(
                        (cluster, count) -> canMatchResult.skippedByClusterAlias().merge(cluster, count, Integer::sum)
                    );
                    runNewSearchPhase(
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
                        false,
                        threadPool,
                        clusters,
                        searchRequestAttributes
                    );
                }));
                return;
            }
            // for synchronous CCS minimize_roundtrips=false, use the CCSSingleCoordinatorSearchProgressListener
            // (AsyncSearchTask will not return SearchProgressListener.NOOP, since it uses its own progress listener
            // which delegates to CCSSingleCoordinatorSearchProgressListener when minimizing roundtrips)
            if (clusters.isCcsMinimizeRoundtrips() == false
                && clusters.hasRemoteClusters()
                && task.getProgressListener() == SearchProgressListener.NOOP) {
                task.setProgressListener(new CCSSingleCoordinatorSearchProgressListener());
            }
            // the time the query waits for its coordination tasks goes to its indices
            final CoordinatorQueryLoad coordinatorLoad = task.coordinatorLoad();
            final Executor coordinatorExecutor = coordinatorLoad == null
                ? executor
                : searchService.coordinatorExecutor(task, executor, coordinatorLoad);
            // the results charge the query's breaker. A multi-search keeps the results it buffers charged after the search
            // completes, on the node's breaker, so they charge that breaker from the start.
            final SearchPhaseResults<SearchPhaseResult> queryResultConsumer = searchPhaseController.newSearchPhaseResults(
                coordinatorExecutor,
                searchRequest.bufferSubSearchResponseForMultiSearch() ? circuitBreaker : coordination.breaker(),
                task::isCancelled,
                task.getProgressListener(),
                searchRequest,
                shardIterators.size(),
                exc -> searchTransportService.cancelSearchTask(task, "failed to merge result [" + exc.getMessage() + "]")
            );
            if (queryResultConsumer instanceof QueryPhaseResultConsumer consumer && coordinatorLoad != null) {
                consumer.coordinatorLoad(coordinatorLoad);
            }
            boolean success = false;
            try {
                final AbstractSearchAsyncAction<?> searchPhase;
                if (searchRequest.searchType() == DFS_QUERY_THEN_FETCH) {
                    searchPhase = new SearchDfsQueryThenFetchAsyncAction(
                        logger,
                        namedWriteableRegistry,
                        searchTransportService,
                        searchService.getBigArrays(),
                        connectionLookup,
                        aliasFilter,
                        concreteIndexBoosts,
                        coordinatorExecutor,
                        queryResultConsumer,
                        circuitBreaker,
                        searchRequest,
                        this.listener,
                        shardIterators,
                        skippedByClusterAlias,
                        timeProvider,
                        clusterState,
                        task,
                        clusters,
                        client,
                        searchResponseMetrics,
                        searchRequestAttributes,
                        searchService.isPitRelocationEnabled()
                    );
                } else {
                    assert searchRequest.searchType() == QUERY_THEN_FETCH : searchRequest.searchType();
                    searchPhase = new SearchQueryThenFetchAsyncAction(
                        logger,
                        namedWriteableRegistry,
                        searchTransportService,
                        searchService.getBigArrays(),
                        connectionLookup,
                        aliasFilter,
                        concreteIndexBoosts,
                        coordinatorExecutor,
                        queryResultConsumer,
                        circuitBreaker,
                        searchRequest,
                        this.listener,
                        shardIterators,
                        skippedByClusterAlias,
                        timeProvider,
                        clusterState,
                        task,
                        clusters,
                        client,
                        searchService.batchQueryPhase(),
                        searchService.isPitRelocationEnabled(),
                        searchResponseMetrics,
                        searchRequestAttributes
                    );
                }
                success = true;
                searchPhase.start();
            } finally {
                if (success == false) {
                    queryResultConsumer.close();
                }
            }
        }
    }

    private static void validateAndResolveWaitForCheckpoint(
        ProjectState projectState,
        IndexNameExpressionResolver resolver,
        SearchRequest searchRequest,
        String[] concreteLocalIndices
    ) {
        HashSet<String> searchedIndices = new HashSet<>(Arrays.asList(concreteLocalIndices));
        Map<String, long[]> newWaitForCheckpoints = Maps.newMapWithExpectedSize(searchRequest.getWaitForCheckpoints().size());
        for (Map.Entry<String, long[]> waitForCheckpointIndex : searchRequest.getWaitForCheckpoints().entrySet()) {
            long[] checkpoints = waitForCheckpointIndex.getValue();
            int checkpointsProvided = checkpoints.length;
            String target = waitForCheckpointIndex.getKey();
            Index resolved;
            try {
                resolved = resolver.concreteSingleIndex(projectState.cluster(), new IndicesRequest() {
                    @Override
                    public String[] indices() {
                        return new String[] { target };
                    }

                    @Override
                    public IndicesOptions indicesOptions() {
                        return IndicesOptions.strictSingleIndexNoExpandForbidClosed();
                    }
                });
            } catch (Exception e) {
                throw new IllegalArgumentException(
                    "Failed to resolve wait_for_checkpoints target ["
                        + target
                        + "]. Configured target "
                        + "must resolve to a single open index.",
                    e
                );
            }
            String index = resolved.getName();
            IndexMetadata indexMetadata = projectState.metadata().index(index);
            if (searchedIndices.contains(index) == false) {
                throw new IllegalArgumentException(
                    "Target configured with wait_for_checkpoints must be a concrete index resolved in "
                        + "this search. Target ["
                        + target
                        + "] is not a concrete index resolved in this search."
                );
            } else if (indexMetadata == null) {
                throw new IllegalArgumentException("Cannot find index configured for wait_for_checkpoints parameter [" + index + "].");
            } else if (indexMetadata.getNumberOfShards() != checkpointsProvided) {
                throw new IllegalArgumentException(
                    "Target configured with wait_for_checkpoints must search the same number of shards as "
                        + "checkpoints provided. ["
                        + checkpointsProvided
                        + "] checkpoints provided. Target ["
                        + target
                        + "] which resolved to "
                        + "index ["
                        + index
                        + "] has "
                        + "["
                        + indexMetadata.getNumberOfShards()
                        + "] shards."
                );
            }
            newWaitForCheckpoints.put(index, checkpoints);
        }
        searchRequest.setWaitForCheckpoints(Collections.unmodifiableMap(newWaitForCheckpoints));
    }

    private static void failIfOverShardCountLimit(ClusterService clusterService, int shardCount) {
        final long shardCountLimit = clusterService.getClusterSettings().get(SHARD_COUNT_LIMIT_SETTING);
        if (shardCount > shardCountLimit) {
            throw new IllegalArgumentException(
                "Trying to query "
                    + shardCount
                    + " shards, which is over the limit of "
                    + shardCountLimit
                    + ". This limit exists because querying many shards at the same time can make the "
                    + "job of the coordinating node very CPU and/or memory intensive. It is usually a better idea to "
                    + "have a smaller number of larger shards. Update ["
                    + SHARD_COUNT_LIMIT_SETTING.getKey()
                    + "] to a greater value if you really want to query that many shards at the same time."
            );
        }
    }

    /**
     * {@link ActionListener} suitable for collecting cross-cluster responses.
     * @param <Response> Response type we're getting as intermediate per-cluster results.
     * @param <FinalResponse> Response type that the final listener expects.
     */
    abstract static class CCSActionListener<Response, FinalResponse> implements ActionListener<Response> {
        protected final String clusterAlias;
        protected final boolean skipOnFailure;
        private final CountDown countDown;
        private final AtomicReference<Exception> exceptions;
        private final Map<String, Exception> remoteExceptions;
        protected final SearchResponse.Clusters clusters;
        private final ActionListener<FinalResponse> originalListener;

        /**
         * Used by both minimize_roundtrips true and false
         */
        CCSActionListener(
            String clusterAlias,
            boolean skipOnFailure,
            CountDown countDown,
            AtomicReference<Exception> exceptions,
            Map<String, Exception> remoteExceptions,
            SearchResponse.Clusters clusters,
            ActionListener<FinalResponse> originalListener
        ) {
            this.clusterAlias = clusterAlias;
            this.skipOnFailure = skipOnFailure;
            this.countDown = countDown;
            this.exceptions = exceptions;
            this.remoteExceptions = remoteExceptions;
            this.clusters = clusters;
            this.originalListener = originalListener;
        }

        @Override
        public final void onResponse(Response response) {
            innerOnResponse(response);
            maybeFinish();
        }

        /**
         * Specific listener type will implement this method to process its specific partial response.
         */
        abstract void innerOnResponse(Response response);

        @Override
        public final void onFailure(Exception e) {
            ShardSearchFailure f = new ShardSearchFailure(e);
            var isTaskCancelled = ExceptionsHelper.isTaskCancelledException(e);
            var skip = skipOnFailure && isTaskCancelled == false && isTripOnThisNode(e) == false;
            logCCSError(f, clusterAlias, skip);
            remoteExceptions.put(clusterAlias, e);
            SearchResponse.Cluster cluster = clusters.getCluster(clusterAlias);
            // If all shards failed due the search being cancelled internally, do not include the placeholder exception in the response
            if (ALL_SHARDS_FAILED_DUE_TO_INTERNAL_CANCEL.equals(ExceptionsHelper.unwrapCause(e).getMessage())) {
                if (cluster != null) {
                    ccsClusterInfoUpdateInternalCancel(clusters, clusterAlias, skipOnFailure);
                }
                maybeFinish();
                return;
            }
            if (skip) {
                if (cluster != null) {
                    ccsClusterInfoUpdate(f, clusters, clusterAlias, true);
                }
            } else {
                if (cluster != null) {
                    ccsClusterInfoUpdate(f, clusters, clusterAlias, false);
                }
                Exception exception = e;
                if (RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(clusterAlias) == false && isTaskCancelled == false) {
                    exception = wrapRemoteClusterFailure(clusterAlias, e);
                }
                failSearch(exception);
            }
            maybeFinish();
        }

        /**
         * Makes the search fail with {@code exception} once every cluster has answered, whatever the other clusters return. A circuit
         * breaker trip on this node stays the primary failure, so the search fails with a 429 even if other clusters fail after it.
         */
        protected final void failSearch(Exception exception) {
            if (exceptions.compareAndSet(null, exception) == false) {
                exceptions.accumulateAndGet(exception, (previous, current) -> {
                    if (isTripOnThisNode(previous)) {
                        previous.addSuppressed(current);
                        return previous;
                    }
                    current.addSuppressed(previous);
                    return current;
                });
            }
        }

        /**
         * Whether a circuit breaker on this node has failed the search, see {@link #failSearch}.
         */
        protected final boolean searchTripped() {
            return isTripOnThisNode(exceptions.get());
        }

        private void maybeFinish() {
            if (countDown.countDown()) {
                Exception exception = exceptions.get();
                if (exception == null) {
                    FinalResponse response;
                    try {
                        response = createFinalResponse();
                    } catch (Exception e) {
                        originalListener.onFailure(e);
                        return;
                    }
                    try {
                        originalListener.onResponse(response);
                    } finally {
                        releaseResponse(response);
                    }
                } else {
                    originalListener.onFailure(exceptions.get());
                }
            }
        }

        protected void releaseResponse(FinalResponse response) {}

        abstract FinalResponse createFinalResponse();
    }

    /**
     * In order to gather data on what types of CCS errors happen in the field, we will log
     * them using the ShardSearchFailure XContent (JSON), which supplies information about underlying
     * causes of shard failures.
     * @param f ShardSearchFailure to log
     * @param clusterAlias cluster on which the failure occurred
     * @param shouldSkipOnFailure whether the cluster is skipped for this failure
     */
    private static void logCCSError(ShardSearchFailure f, String clusterAlias, boolean shouldSkipOnFailure) {
        String errorInfo;
        try {
            errorInfo = Strings.toString(f.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS));
        } catch (IOException ex) {
            // use the toString as a fallback if for some reason the XContent conversion to JSON fails
            errorInfo = f.toString();
        }
        logger.debug(
            "CCS remote cluster failure. Cluster [{}]. shouldSkipOnFailure: [{}]. Error: {}",
            clusterAlias,
            shouldSkipOnFailure,
            errorInfo
        );
    }

    /** A trip on this node is not the remote cluster's failure, so it is reported as is. */
    private static Exception wrapRemoteClusterFailure(String clusterAlias, Exception e) {
        return isTripOnThisNode(e)
            ? e
            : new RemoteTransportException("error while communicating with remote cluster [" + clusterAlias + "]", e);
    }

    static List<SearchShardIterator> getLocalShardsIteratorFromPointInTime(
        ProjectState projectState,
        IndicesOptions indicesOptions,
        String localClusterAlias,
        SearchContextId searchContext,
        TimeValue keepAlive,
        boolean allowPartialSearchResults
    ) {
        final Set<String> missingNodes = new HashSet<>();
        final List<SearchShardIterator> iterators = new ArrayList<>(searchContext.shards().size());
        for (Map.Entry<ShardId, SearchContextIdForNode> entry : searchContext.shards().entrySet()) {
            final SearchContextIdForNode perNode = entry.getValue();
            if (Strings.isEmpty(perNode.getClusterAlias())) {
                final ShardId shardId = entry.getKey();
                final List<String> targetNodes = new ArrayList<>(2);
                boolean nodeWasMissing = false;
                if (perNode.getNode() != null) {
                    // If the shard was available when the PIT was created, it's included.
                    // Otherwise, we add the shard iterator without a target node, allowing a partial search failure to
                    // be thrown when a search phase attempts to access it.
                    try {
                        final ShardIterator shards = OperationRouting.getShards(projectState.routingTable(), shardId);
                        // Prefer executing shard requests on nodes that are part of PIT first.
                        if (projectState.cluster().nodes().nodeExists(perNode.getNode())) {
                            targetNodes.add(perNode.getNode());
                        } else {
                            logger.debug(
                                "Node [{}] referenced in PIT context id [{}] no longer exists.",
                                perNode.getNode(),
                                perNode.getSearchContextId()
                            );
                            nodeWasMissing = true;
                        }
                        ShardSearchContextId shardSearchContextId = perNode.getSearchContextId();
                        if (shardSearchContextId.isRetryable()) {
                            for (ShardRouting shard : shards) {
                                if (shard.isSearchable() && shard.currentNodeId().equals(perNode.getNode()) == false) {
                                    targetNodes.add(shard.currentNodeId());
                                }
                            }
                        }
                        logger.trace("PIT retryable - adding shard copy on nodes [{}]", targetNodes);
                    } catch (IndexNotFoundException | ShardNotFoundException e) {
                        // We can hit these exceptions if the index was deleted after creating PIT or the cluster state on
                        // this coordinating node is outdated. It's fine to ignore these extra "retry-able" target shards
                        // when allowPartialSearchResults is false
                        if (allowPartialSearchResults == false) {
                            throw e;
                        }
                    }
                }

                // Only track as missing if the original node is gone AND there are no fallback nodes.
                // For retryable PITs (e.g., relocated PITs in serverless), fallback nodes will be
                // populated above, allowing the search to proceed and the PIT ID to be rewritten.
                if (nodeWasMissing && targetNodes.isEmpty()) {
                    missingNodes.add(perNode.getNode());
                }

                OriginalIndices finalIndices = new OriginalIndices(new String[] { shardId.getIndexName() }, indicesOptions);
                final IndexMetadata indexMetadata = projectState.metadata().index(shardId.getIndex());
                // A deleted index has no target nodes, so this iterator is never sent and IRRELEVANT is never serialized.
                final SplitShardCountSummary splitShardCountSummary = indexMetadata == null
                    ? SplitShardCountSummary.IRRELEVANT
                    : SplitShardCountSummary.forSearch(indexMetadata, shardId.id());
                iterators.add(
                    new SearchShardIterator(
                        localClusterAlias,
                        shardId,
                        targetNodes,
                        finalIndices,
                        perNode.getSearchContextId(),
                        keepAlive,
                        false,
                        false,
                        // This parameter is specific to the resharding feature.
                        // It is used when creating a searcher to apply filtering needed to have correct search results
                        // while resharding is in progress.
                        // In context of PIT the searcher is reused or can be recreated only in read-only scenarios.
                        // If a searcher is reused, this value won't be used
                        // (it was calculated and used when PIT was created).
                        // If the search is recreated via PIT relocation, the summary is supplied through OpenPITReshardingState.
                        splitShardCountSummary
                    )
                );
            }
        }

        if (missingNodes.isEmpty() == false && allowPartialSearchResults == false) {
            throw new SearchContextMissingNodesException(SearchContextMissingNodesException.ContextType.PIT, missingNodes);
        }

        return iterators;
    }

    /**
     * Create a list of {@link SearchShardIterator}s for the local indices we are searching.
     * This resolves aliases and index expressions.
     *
     * @param collector       the statistics that adaptive replica selection ranks the copies of each shard by
     * @param pendingRequests the requests in flight per node id, a copy that the ranking changes
     */
    List<SearchShardIterator> getLocalShardsIterator(
        ProjectState projectState,
        SearchRequest searchRequest,
        String clusterAlias,
        Set<ResolvedExpression> indicesAndAliases,
        String[] concreteIndices,
        ResponseCollectorService collector,
        Map<String, Long> pendingRequests,
        boolean shouldSort
    ) {
        concreteIndices = ignoreBlockedIndices(projectState, concreteIndices);
        concreteIndices = ignoreIndicesWithoutSlices(projectState, searchRequest, concreteIndices);
        var routingMap = indexNameExpressionResolver.resolveSearchRouting(
            projectState.metadata(),
            searchRequest.routing(),
            searchRequest.indices()
        );
        List<SearchShardRouting> shardRoutings = clusterService.operationRouting()
            .searchShards(projectState, concreteIndices, routingMap, searchRequest.preference(), collector, pendingRequests, shouldSort);
        final Map<String, OriginalIndices> originalIndices = buildPerIndexOriginalIndices(
            projectState,
            indicesAndAliases,
            concreteIndices,
            searchRequest.indicesOptions()
        );
        SearchShardIterator[] list = new SearchShardIterator[shardRoutings.size()];
        int i = 0;
        for (SearchShardRouting shardRouting : shardRoutings) {
            final ShardId shardId = shardRouting.shardId();
            OriginalIndices finalIndices = originalIndices.get(shardId.getIndex().getName());
            assert finalIndices != null;
            list[i++] = new SearchShardIterator(
                clusterAlias,
                shardId,
                shardRouting.getShardRoutings(),
                finalIndices,
                shardRouting.splitShardCountSummary()
            );
        }
        // the returned list must support in-place sorting, so this is the most memory efficient we can do here
        return Arrays.asList(list);
    }

    /**
     * The shards of this cluster that a search reads. A shard belongs to this cluster when it has no cluster alias, or the alias this
     * cluster has in the search that sent it a sub-request.
     */
    static List<ShardId> coordinatorShards(List<SearchShardIterator> shardIterators, @Nullable String localClusterAlias) {
        List<ShardId> shards = new ArrayList<>(shardIterators.size());
        for (SearchShardIterator shardIterator : shardIterators) {
            String clusterAlias = shardIterator.getClusterAlias();
            if (shardIterator.skip() == false && (clusterAlias == null || clusterAlias.equals(localClusterAlias))) {
                shards.add(shardIterator.shardId());
            }
        }
        return shards;
    }

    /**
     * Indices without slices hold no document of any slice, so a request that names slices does not search them.
     */
    static String[] ignoreIndicesWithoutSlices(ProjectState projectState, SearchRequest searchRequest, String[] concreteIndices) {
        if (searchRequest.isRoutingFromSlice() == false || searchRequest.routing() == null) {
            return concreteIndices;
        }
        final ProjectMetadata project = projectState.metadata();
        return Arrays.stream(concreteIndices)
            .filter(index -> IndexSettings.SLICE_ENABLED.get(project.index(index).getSettings()))
            .toArray(String[]::new);
    }

    static String[] ignoreBlockedIndices(ProjectState projectState, String[] concreteIndices) {
        // optimization: mostly we do not have any blocks so there's no point in the expensive per-index checking
        boolean hasIndexBlocks = projectState.blocks().indices(projectState.projectId()).isEmpty() == false;
        if (hasIndexBlocks) {
            return Arrays.stream(concreteIndices).filter(index -> isBlockedForSearch(projectState, index) == false).toArray(String[]::new);
        }
        return concreteIndices;

    }

    /**
     * The master removes {@link IndexMetadata#INDEX_REFRESH_BLOCK} once the index is {@link IndexRoutingTable#readyForSearch()}, but it
     * applies that cluster state after the other nodes do. A {@code refresh=true} write can therefore return before this node sees the
     * block removed, so the block alone must not hide an index whose search shards are already active.
     */
    private static boolean isBlockedForSearch(ProjectState projectState, String index) {
        if (projectState.blocks().hasIndexBlock(projectState.projectId(), index, IndexMetadata.INDEX_REFRESH_BLOCK) == false) {
            return false;
        }
        IndexRoutingTable indexRoutingTable = projectState.routingTable().index(index);
        return indexRoutingTable == null || indexRoutingTable.readyForSearch() == false;
    }

    /**
     * Records the cross-cluster search usage of a search.
     */
    private static class CCSTelemetryListener extends DelegatingActionListener<SearchResponse, SearchResponse> {
        private final CCSUsage.Builder usageBuilder;
        private final UsageService usageService;

        CCSTelemetryListener(ActionListener<SearchResponse> listener, UsageService usageService, CCSUsage.Builder usageBuilder) {
            super(listener);
            this.usageService = usageService;
            this.usageBuilder = usageBuilder;
        }

        @Override
        public void onResponse(SearchResponse searchResponse) {
            try {
                extractCCSTelemetry(searchResponse);
                recordTelemetry();
            } catch (Exception e) {
                onFailure(e);
                return;
            }
            // This is last because we want to collect telemetry before returning the response.
            delegate.onResponse(searchResponse);
        }

        @Override
        public void onFailure(Exception e) {
            usageBuilder.setFailure(e);
            recordTelemetry();
            super.onFailure(e);
        }

        private void recordTelemetry() {
            usageService.getCcsUsageHolder().updateUsage(usageBuilder.build());
        }

        /**
         * Extract telemetry data from the search response.
         * @param searchResponse The final response from the search.
         */
        private void extractCCSTelemetry(SearchResponse searchResponse) {
            usageBuilder.took(searchResponse.getTookInMillis());
            for (String clusterAlias : searchResponse.getClusters().getClusterAliases()) {
                SearchResponse.Cluster cluster = searchResponse.getClusters().getCluster(clusterAlias);
                if (cluster.getStatus() == SearchResponse.Cluster.Status.SKIPPED) {
                    usageBuilder.skippedRemote(clusterAlias);
                } else {
                    usageBuilder.perClusterUsage(clusterAlias, cluster.getTook());
                }
            }
        }
    }
}
