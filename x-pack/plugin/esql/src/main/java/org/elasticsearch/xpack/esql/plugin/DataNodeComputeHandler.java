/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.RefCountingRunnable;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.query.SharedSortBound;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.compute.operator.exchange.DetachingExchangeSink;
import org.elasticsearch.compute.operator.exchange.ExchangeResponse;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.compute.operator.exchange.ExchangeSink;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkHandler;
import org.elasticsearch.compute.operator.exchange.ExchangeSourceHandler;
import org.elasticsearch.compute.operator.exchange.LocalExchange;
import org.elasticsearch.compute.operator.exchange.RemoteSink;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Predicates;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.datasources.DatasetConfigResolver;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceAuthorizer;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceDatasets;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.fetch.FetchContextTracker;
import org.elasticsearch.xpack.esql.fetch.NodeFetchContexts;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.FetchOperatorProvider;
import org.elasticsearch.xpack.esql.planner.PlanConcurrencyCalculator;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Handles computes within a single cluster by dispatching {@link DataNodeRequest} to data nodes
 * and executing these computes on the data nodes.
 */
final class DataNodeComputeHandler implements TransportRequestHandler<DataNodeRequest> {

    private static final TransportVersion ESQL_RETRY_ON_SHARD_LEVEL_FAILURE = TransportVersion.fromName(
        "esql_retry_on_shard_level_failure"
    );

    private final ComputeService computeService;
    private final SearchService searchService;
    private final ClusterService clusterService;
    private final ProjectResolver projectResolver;
    private final TransportService transportService;
    private final ExchangeService exchangeService;
    private final Executor searchExecutor;
    private final ThreadPool threadPool;
    /**
     * Resolved once: {@link Federation#FEDERATION_ENABLED} is node scoped and takes effect only after a restart, so
     * every external request on this node gets the same answer.
     */
    private final boolean federationAvailable;
    /**
     * Decides whether a received plan may read the datasets it names, before anything is planned or rebound; see
     * {@link #messageReceived}.
     */
    private final ExternalSourceAuthorizer externalSourceAuthorizer;
    /** {@link ExternalSourceSettings#WORKER_READY_TIMEOUT}, tracked live; see {@link #waitUntilReady}. */
    private final AtomicReference<TimeValue> workerReadyTimeout = new AtomicReference<>();

    DataNodeComputeHandler(
        ComputeService computeService,
        ClusterService clusterService,
        ProjectResolver projectResolver,
        SearchService searchService,
        TransportService transportService,
        ExchangeService exchangeService,
        Executor searchExecutor,
        Client client
    ) {
        this.computeService = computeService;
        this.clusterService = clusterService;
        this.projectResolver = projectResolver;
        this.searchService = searchService;
        this.transportService = transportService;
        this.exchangeService = exchangeService;
        this.searchExecutor = searchExecutor;
        this.threadPool = transportService.getThreadPool();
        this.federationAvailable = Federation.isAvailable(clusterService.getSettings());
        this.externalSourceAuthorizer = new ExternalSourceAuthorizer(
            client,
            threadPool.getThreadContext(),
            searchExecutor,
            Build.current().isSnapshot()
        );
        // Seeded from the node settings when federation is unregistered (the key is unknown to ClusterSettings then) and
        // watched otherwise, like the other dynamic external-source settings in EsqlPlugin.
        clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(ExternalSourceSettings.WORKER_READY_TIMEOUT, workerReadyTimeout::set);
        transportService.registerRequestHandler(ComputeService.DATA_ACTION_NAME, searchExecutor, DataNodeRequest::new, this);
    }

    /**
     * Makes sure the sink for {@code childSessionId} will exist on the target node before the data node request runs: created
     * right here when the target is this node, by the data node request itself when the target supports that (the fetches
     * then wait for it, see {@link ExchangeService#SINK_CREATED_BY_DATA_REQUEST}), and through a round trip otherwise.
     */
    private void openExchange(
        boolean targetIsLocalNode,
        boolean sinkCreatedByCompute,
        Transport.Connection connection,
        String childSessionId,
        int exchangeBuffer,
        ActionListener<Void> listener
    ) {
        if (targetIsLocalNode) {
            ActionListener.completeWith(listener, () -> {
                exchangeService.createSinkHandler(childSessionId, exchangeBuffer);
                return null;
            });
            return;
        }
        if (sinkCreatedByCompute) {
            listener.onResponse(null);
            return;
        }
        ExchangeService.openExchange(transportService, connection, childSessionId, exchangeBuffer, searchExecutor, listener);
    }

    private static boolean sinkCreatedByCompute(Transport.Connection connection) {
        return connection.getTransportVersion().supports(ExchangeService.SINK_CREATED_BY_DATA_REQUEST);
    }

    void startComputeOnDataNodes(
        String sessionId,
        String clusterAlias,
        CancellableTask parentTask,
        EsqlFlags flags,
        Configuration configuration,
        PhysicalPlan dataNodePlan,
        Set<String> concreteIndices,
        OriginalIndices originalIndices,
        ExchangeSourceHandler exchangeSource,
        // Non-null when documents leave the data nodes: each data node keeps the fetch contexts of the rows that left it
        @Nullable FetchContextTracker fetchContexts,
        Runnable runOnTaskFailure,
        Consumer<DriverCompletionInfo> onFailureUsage,
        ActionListener<ComputeResponse> outListener
    ) {
        // the keep-alive of _search, like a scroll
        final TimeValue readerContextKeepAlive = fetchContexts == null
            ? null
            : TimeValue.timeValueMillis(searchService.getDefaultKeepAliveInMillis());
        Integer maxConcurrentNodesPerCluster = PlanConcurrencyCalculator.INSTANCE.calculateNodesConcurrency(dataNodePlan, configuration);
        final boolean writesInto = writesInto(dataNodePlan);

        new DataNodeRequestSender(
            clusterService,
            projectResolver,
            transportService,
            searchExecutor,
            parentTask,
            originalIndices,
            PlannerUtils.canMatchFilter(flags, configuration, clusterService.state().getMinTransportVersion(), dataNodePlan),
            PlannerUtils.sliceSelection(dataNodePlan),
            clusterAlias,
            configuration.allowPartialResults(),
            maxConcurrentNodesPerCluster == null ? -1 : maxConcurrentNodesPerCluster,
            configuration.pragmas().unavailableShardResolutionAttempts()
        ) {
            @Override
            protected void sendRequest(
                DiscoveryNode node,
                List<DataNodeRequest.Shard> shards,
                Map<Index, AliasFilter> aliasFilters,
                NodeListener nodeListener
            ) {
                if (exchangeSource.isFinished()) {
                    nodeListener.onSkip();
                    return;
                }

                final AtomicLong pagesFetched = new AtomicLong();
                final AtomicBoolean requestSent = new AtomicBoolean();
                // Set once the open succeeded, to what the failure of the data node request, if any, says about the node. A failure
                // of the open reaches the listener as the transport delivered it and is classified there. One of the compute comes
                // out of a ComputeListener, unwrapped and possibly another one than the request's, so it is classified on arrival.
                final AtomicReference<DataNodeRequestSender.NodeFailure> computeNodeFailure = new AtomicReference<>();
                // The first failure of a page fetch that is one of the node's own, see recordingFetchFailure
                final AtomicReference<Exception> independentFetchFailure = new AtomicReference<>();
                var listener = nodeRequestListener(
                    nodeListener,
                    pagesFetched,
                    writesInto,
                    requestSent,
                    computeNodeFailure,
                    independentFetchFailure
                );
                final Transport.Connection connection;
                try {
                    connection = transportService.getConnection(node);
                } catch (Exception e) {
                    listener.onFailure(e);
                    return;
                }
                var queryPragmas = configuration.pragmas();
                var childSessionId = computeService.newChildSession(sessionId);
                // For each target node, first open a remote exchange on the remote node, then link the exchange source to
                // the new remote exchange sink, and initialize the computation on the target node via data-node-request.
                // When the target node is this node the sink is created in-process instead of over the transport, unless the
                // single-node optimizations are turned off by pragma.
                final boolean inProcessExchange = queryPragmas.singleNodeOptimizations()
                    && transportService.getLocalNode().getId().equals(connection.getNode().getId());
                final boolean sinkCreatedByCompute = inProcessExchange == false
                    && queryPragmas.openExchangeBeforeDataRequest() == false
                    && sinkCreatedByCompute(connection);
                openExchange(
                    inProcessExchange,
                    sinkCreatedByCompute,
                    connection,
                    childSessionId,
                    queryPragmas.exchangeBufferSize(),
                    listener.delegateFailureAndWrap((l, unused) -> {
                        computeNodeFailure.set(DataNodeRequestSender.NodeFailure.OTHER);
                        final Runnable onGroupFailure;
                        final CancellableTask groupTask;
                        if (configuration.allowPartialResults()) {
                            try {
                                groupTask = computeService.createGroupTask(
                                    parentTask,
                                    () -> "compute group: data-node [" + node.getName() + "], shards [" + shards + "]",
                                    connection,
                                    childSessionId
                                );
                            } catch (TaskCancelledException e) {
                                l.onFailure(e);
                                return;
                            }
                            onGroupFailure = computeService.cancelQueryOnFailure(groupTask);
                            l = ActionListener.runAfter(l, () -> transportService.getTaskManager().unregister(groupTask));
                        } else {
                            groupTask = parentTask;
                            onGroupFailure = runOnTaskFailure;
                        }
                        final AtomicReference<DataNodeComputeResponse> nodeResponseRef = new AtomicReference<>();
                        try (var computeListener = new ComputeListener(onGroupFailure, l.map(ignored -> nodeResponseRef.get()))) {
                            final boolean sameNodeAsCoordinator = transportService.getLocalNode()
                                .getId()
                                .equals(connection.getNode().getId());
                            boolean enableReduceNodeLateMaterialization = EsqlCapabilities.Cap.ENABLE_REDUCE_NODE_LATE_MATERIALIZATION
                                .isEnabled();
                            var dataNodeRequest = new DataNodeRequest(
                                childSessionId,
                                computeService.queryId(parentTask),
                                configuration,
                                clusterAlias,
                                shards,
                                aliasFilters,
                                dataNodePlan,
                                originalIndices.indices(),
                                originalIndices.indicesOptions(),
                                // If the coordinator and data node are the same, we don't need to run the node-level reduction (except for
                                // TopN late materialization, listed below), as the node-reduce driver would end up doing the exact same
                                // work as the final driver.
                                queryPragmas.nodeLevelReduction() && sameNodeAsCoordinator == false,
                                queryPragmas.nodeLevelReduction() && enableReduceNodeLateMaterialization,
                                sameNodeAsCoordinator && queryPragmas.singleNodeOptimizations() && Strings.isEmpty(clusterAlias),
                                List.of(),
                                0L,
                                readerContextKeepAlive
                            );
                            ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
                            final var sinkPart = computeService.remoteSinkPart(computeService.queryId(parentTask), groupTask);
                            final var remoteSink = computeService.newRemoteSink(
                                groupTask,
                                childSessionId,
                                connection,
                                sinkPart,
                                queryPragmas.singleNodeOptimizations(),
                                sinkCreatedByCompute
                            );
                            final ActionListener<DataNodeComputeResponse> dataNodeListener = ComputeService.finishRemoteSinkIfNotSent(
                                remoteSink,
                                computeListener.acquireCompute().map(r -> {
                                    nodeResponseRef.set(r);
                                    if (r.pagesSent() >= 0) {
                                        // The data node has sent everything: the sink can finish once those pages are here,
                                        // without the extra fetch that would otherwise report it finished.
                                        remoteSink.allPagesSent(r.pagesSent());
                                    }
                                    return r.completionInfo();
                                })
                            );
                            sendDataNodeRequest(
                                transportService,
                                connection,
                                dataNodeRequest,
                                groupTask,
                                computeService.planRequestOptions(),
                                requestSent,
                                new ActionListenerResponseHandler<>(
                                    classifyingDataRequestFailure(
                                        dataNodeListener,
                                        computeNodeFailure,
                                        configuration.allowPartialResults()
                                    ),
                                    in -> new DataNodeComputeResponse(in, threadContext),
                                    searchExecutor
                                )
                            );
                            exchangeSource.addRemoteSink(
                                recordingFetchFailure(remoteSink, independentFetchFailure),
                                configuration.allowPartialResults() == false,
                                page -> {
                                    pagesFetched.incrementAndGet();
                                    if (fetchContexts != null) {
                                        // before the exchange buffers the page, so the execution learns of the contexts it names
                                        fetchContexts.track(page);
                                    }
                                },
                                queryPragmas.concurrentExchangeClients(),
                                ActionListener.releaseAfter(computeListener.acquireAvoid(), sinkPart)
                            );
                        }
                    })
                );
            }
        }.startComputeOnDataNodes(
            concreteIndices,
            runOnTaskFailure,
            onFailureUsage,
            ActionListener.releaseAfter(outListener, exchangeSource.addEmptySink())
        );
    }

    void startExternalComputeOnDataNodes(
        String sessionId,
        CancellableTask parentTask,
        EsqlFlags flags,
        Configuration configuration,
        ExchangeSinkExec dataNodePlan,
        ExternalDistributionPlan distributionPlan,
        ExchangeSourceHandler exchangeSource,
        Runnable runOnTaskFailure,
        ComputeListener parentComputeListener
    ) {
        var queryPragmas = configuration.pragmas();
        boolean allowPartial = configuration.allowPartialResults();

        final var keepAlive = new ExchangeSourceLinkKeepAlive(exchangeSource);
        try {
            ExternalDispatchResolution beforeReassign = resolveExternalAssignments(
                distributionPlan.nodeAssignments(),
                nodeId -> clusterService.state().nodes().get(nodeId),
                transportService::getConnection
            );
            ExternalDispatchResolution resolution = reassignUnreachableSplits(beforeReassign);
            if (resolution.resolved().isEmpty()) {
                if (resolution.unresolved().isEmpty() == false) {
                    LOGGER.warn(
                        "external splits on [{}] unreachable nodes (0 reachable): [{}]",
                        resolution.unresolved().size(),
                        unresolvedNodeSummary(resolution.unresolved())
                    );
                    parentComputeListener.acquireCompute().onFailure(allExternalWorkersFailed(resolution.unresolved()));
                } else {
                    parentComputeListener.acquireCompute().onResponse(DriverCompletionInfo.EMPTY);
                }
                return;
            }
            if (beforeReassign.unresolved().isEmpty() == false) {
                LOGGER.debug(
                    () -> Strings.format(
                        "reassigned external splits from [%s] unreachable nodes onto [%s] reachable nodes: [%s]",
                        beforeReassign.unresolved().size(),
                        resolution.resolved().size(),
                        unresolvedNodeSummary(beforeReassign.unresolved())
                    )
                );
            }

            // The version the splits were planned under: a worker that has applied a lower version and cannot bind a dataset
            // of the plan is behind rather than missing it, and waits for the state (see DataNodeRequest).
            final long requiredClusterStateVersion = clusterService.state().version();
            final List<ExternalDispatchResolution.ResolvedExternalNode> workers = resolution.resolved();
            for (int i = 0; i < workers.size(); i++) {
                ExternalDispatchResolution.ResolvedExternalNode target = workers.get(i);
                final int targetIndex = i;
                DiscoveryNode node = target.node();
                Transport.Connection connection = target.connection();
                List<ExternalSplit> nodeSplits = target.splits();

                var childSessionId = computeService.newChildSession(sessionId);
                keepAlive.track();
                final AtomicBoolean nodeDone = new AtomicBoolean(false);
                final Runnable finishNode = () -> {
                    if (nodeDone.compareAndSet(false, true)) {
                        keepAlive.done();
                    }
                };
                ActionListener<Void> openExchangeListener = parentComputeListener.acquireAvoid().delegateFailureAndWrap((l, unused) -> {
                    l = ActionListener.runAfter(l, finishNode);
                    // The node the splits currently run on: the target, or the worker of the latest hop of their walk.
                    final AtomicReference<DiscoveryNode> currentNode = new AtomicReference<>(node);
                    final Runnable onGroupFailure;
                    final CancellableTask groupTask;
                    if (allowPartial) {
                        try {
                            groupTask = computeService.createGroupTask(
                                parentTask,
                                () -> "compute group: external data-node ["
                                    + currentNode.get().getName()
                                    + "], splits ["
                                    + nodeSplits.size()
                                    + "]",
                                connection,
                                childSessionId
                            );
                        } catch (TaskCancelledException e) {
                            l.onFailure(e);
                            return;
                        }
                        onGroupFailure = computeService.cancelQueryOnFailure(groupTask);
                        l = ActionListener.runAfter(l, () -> transportService.getTaskManager().unregister(groupTask));
                    } else {
                        groupTask = parentTask;
                        onGroupFailure = runOnTaskFailure;
                    }
                    // Mirror the indexed path (startComputeOnDataNodes): forward the inner
                    // ComputeListener's accumulated DriverCompletionInfo (driver + plan profiles)
                    // into a dedicated parentComputeListener.acquireCompute() slot.
                    final ComputeCompletionListener profileSlot = parentComputeListener.acquireCompute();
                    final ActionListener<Void> outerL = l;
                    // What the group did before it failed, which the failure cannot carry: set just before the failure is delivered.
                    final AtomicReference<DriverCompletionInfo> failedUsage = new AtomicReference<>(DriverCompletionInfo.EMPTY);
                    try (var computeListener = new ComputeListener(onGroupFailure, ActionListener.wrap(info -> {
                        try {
                            profileSlot.onResponse(info);
                        } finally {
                            outerL.onResponse(null);
                        }
                    }, e -> {
                        try {
                            profileSlot.onFailure(e, failedUsage.get());
                        } finally {
                            outerL.onFailure(e);
                        }
                    }), failedUsage::set)) {
                        final ExternalSplitWalk walk = new ExternalSplitWalk(
                            sessionId,
                            computeService.queryId(parentTask),
                            workers,
                            targetIndex,
                            configuration,
                            dataNodePlan,
                            requiredClusterStateVersion,
                            groupTask,
                            exchangeSource,
                            computeListener,
                            currentNode
                        );
                        ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
                        var sinkPart = computeService.remoteSinkPart(computeService.queryId(parentTask), groupTask);
                        var remoteSink = computeService.newRemoteSink(
                            groupTask,
                            childSessionId,
                            connection,
                            sinkPart,
                            queryPragmas.singleNodeOptimizations(),
                            false
                        );
                        transportService.sendChildRequest(
                            connection,
                            ComputeService.DATA_ACTION_NAME,
                            walk.request(childSessionId),
                            groupTask,
                            computeService.planRequestOptions(),
                            new ActionListenerResponseHandler<>(
                                ComputeService.finishRemoteSinkIfNotSent(remoteSink, walk.attemptListener(0)),
                                in -> new DataNodeComputeResponse(in, threadContext),
                                searchExecutor
                            )
                        );
                        // failFast would abort the shared exchange before a hop can attach a replacement sink
                        exchangeSource.addRemoteSink(
                            remoteSink,
                            false,
                            walk::pageFetched,
                            queryPragmas.concurrentExchangeClients(),
                            ActionListener.releaseAfter(walk.sinkListener(0, computeListener.acquireAvoid()), sinkPart)
                        );
                    }
                });
                ActionListener<Void> openExchangeListenerWithNodeCompletion = ActionListener.wrap(r -> {
                    try {
                        openExchangeListener.onResponse(r);
                    } catch (Exception e) {
                        try {
                            openExchangeListener.onFailure(e);
                        } finally {
                            finishNode.run();
                        }
                    }
                }, e -> {
                    try {
                        openExchangeListener.onFailure(e);
                    } finally {
                        finishNode.run();
                    }
                });
                try {
                    ExchangeService.openExchange(
                        transportService,
                        connection,
                        childSessionId,
                        queryPragmas.exchangeBufferSize(),
                        searchExecutor,
                        openExchangeListenerWithNodeCompletion
                    );
                } catch (Exception e) {
                    openExchangeListenerWithNodeCompletion.onFailure(e);
                    return;
                }
            }
        } finally {
            keepAlive.done();
        }
    }

    /**
     * Result of looking up each assigned worker at dispatch. {@code unresolved} is every
     * assignment whose node is gone from cluster state or whose connection cannot be opened.
     */
    record ExternalDispatchResolution(List<ResolvedExternalNode> resolved, List<UnresolvedExternalNode> unresolved) {
        record ResolvedExternalNode(DiscoveryNode node, Transport.Connection connection, List<ExternalSplit> splits) {}

        record UnresolvedExternalNode(String nodeId, List<ExternalSplit> splits, Exception error) {}
    }

    /**
     * Looks up a transport connection for a resolved worker. Exists so
     * {@link TransportService#getConnection} can throw and so tests can inject failures.
     */
    @FunctionalInterface
    interface ExternalNodeConnectionLookup {
        Transport.Connection get(DiscoveryNode node) throws Exception;
    }

    /**
     * Resolves each assignment to a live node and connection. An empty assignment that
     * connects is kept as a target so later reassignment can place orphans on it. An
     * empty assignment that fails to resolve is dropped: it has no splits to move.
     * Non-empty failures stay on {@code unresolved}; this step does not move splits.
     */
    static ExternalDispatchResolution resolveExternalAssignments(
        Map<String, List<ExternalSplit>> nodeAssignments,
        Function<String, DiscoveryNode> nodes,
        ExternalNodeConnectionLookup connections
    ) {
        List<ExternalDispatchResolution.ResolvedExternalNode> resolved = new ArrayList<>();
        List<ExternalDispatchResolution.UnresolvedExternalNode> unresolved = new ArrayList<>();
        for (Map.Entry<String, List<ExternalSplit>> entry : nodeAssignments.entrySet()) {
            String nodeId = entry.getKey();
            List<ExternalSplit> nodeSplits = entry.getValue();
            DiscoveryNode node = nodes.apply(nodeId);
            if (node == null) {
                if (nodeSplits.isEmpty() == false) {
                    unresolved.add(
                        new ExternalDispatchResolution.UnresolvedExternalNode(
                            nodeId,
                            nodeSplits,
                            new IllegalStateException(
                                "node [" + nodeId + "] assigned [" + nodeSplits.size() + "] external splits not found in cluster state"
                            )
                        )
                    );
                }
                continue;
            }
            try {
                resolved.add(new ExternalDispatchResolution.ResolvedExternalNode(node, connections.get(node), nodeSplits));
            } catch (Exception e) {
                if (nodeSplits.isEmpty() == false) {
                    unresolved.add(new ExternalDispatchResolution.UnresolvedExternalNode(nodeId, nodeSplits, e));
                }
            }
        }
        return new ExternalDispatchResolution(List.copyOf(resolved), List.copyOf(unresolved));
    }

    /**
     * Moves splits from unresolved workers onto resolved workers, appending round-robin
     * in resolved-node order. Resolved workers that still have no splits after that are
     * dropped so the dispatcher only sends work. When no worker resolved, the input is
     * returned unchanged so the dispatcher can fail the query.
     */
    static ExternalDispatchResolution reassignUnreachableSplits(ExternalDispatchResolution resolution) {
        if (resolution.resolved().isEmpty()) {
            return resolution;
        }
        if (resolution.unresolved().isEmpty()) {
            return withoutEmptyResolved(resolution);
        }
        List<List<ExternalSplit>> expanded = new ArrayList<>(resolution.resolved().size());
        for (ExternalDispatchResolution.ResolvedExternalNode resolved : resolution.resolved()) {
            expanded.add(new ArrayList<>(resolved.splits()));
        }
        int next = 0;
        for (ExternalDispatchResolution.UnresolvedExternalNode unresolved : resolution.unresolved()) {
            for (ExternalSplit split : unresolved.splits()) {
                expanded.get(next % expanded.size()).add(split);
                next++;
            }
        }
        List<ExternalDispatchResolution.ResolvedExternalNode> reassigned = new ArrayList<>(resolution.resolved().size());
        for (int i = 0; i < resolution.resolved().size(); i++) {
            ExternalDispatchResolution.ResolvedExternalNode original = resolution.resolved().get(i);
            reassigned.add(
                new ExternalDispatchResolution.ResolvedExternalNode(original.node(), original.connection(), List.copyOf(expanded.get(i)))
            );
        }
        return withoutEmptyResolved(new ExternalDispatchResolution(List.copyOf(reassigned), List.of()));
    }

    private static ExternalDispatchResolution withoutEmptyResolved(ExternalDispatchResolution resolution) {
        List<ExternalDispatchResolution.ResolvedExternalNode> kept = new ArrayList<>(resolution.resolved().size());
        for (ExternalDispatchResolution.ResolvedExternalNode resolved : resolution.resolved()) {
            if (resolved.splits().isEmpty() == false) {
                kept.add(resolved);
            }
        }
        if (kept.size() == resolution.resolved().size()) {
            return resolution;
        }
        return new ExternalDispatchResolution(List.copyOf(kept), resolution.unresolved());
    }

    /**
     * Failure when every assigned worker with splits was unreachable. The first
     * per-node error is the cause; the rest are suppressed. The message does not
     * mention partial results: none of the work can run.
     */
    static IllegalStateException allExternalWorkersFailed(List<ExternalDispatchResolution.UnresolvedExternalNode> unresolved) {
        ExternalDispatchResolution.UnresolvedExternalNode first = unresolved.getFirst();
        IllegalStateException failure = new IllegalStateException(
            "all [" + unresolved.size() + "] nodes assigned external splits failed",
            first.error()
        );
        for (int i = 1; i < unresolved.size(); i++) {
            failure.addSuppressed(unresolved.get(i).error());
        }
        return failure;
    }

    private static String unresolvedNodeSummary(List<ExternalDispatchResolution.UnresolvedExternalNode> unresolved) {
        StringBuilder summary = new StringBuilder();
        for (ExternalDispatchResolution.UnresolvedExternalNode node : unresolved) {
            if (summary.isEmpty() == false) {
                summary.append(',');
            }
            summary.append(node.nodeId()).append('=').append(node.splits().size());
        }
        return summary.toString();
    }

    /**
     * The worker attempt {@code hop} of a walk runs on: {@code hop} places after the walk's original
     * target ({@code resolved.get(index)}) in resolved order, wrapping around, so a walk visits every
     * other worker once. "Next after", not "first other": the distribution strategies offset concurrent
     * leaves (UNION, FORK) so they do not all start on the first node, and one leaving node must not
     * undo that by sending every leaf's splits to the same worker. {@code null} once the walk is
     * exhausted, and for a lone worker, which has nowhere to hand the splits. The strategies keep no
     * locality or per-node statistics, so any resolved worker can run any split.
     */
    @Nullable
    static ExternalDispatchResolution.ResolvedExternalNode nextWorker(
        List<ExternalDispatchResolution.ResolvedExternalNode> resolved,
        int index,
        int hop
    ) {
        if (hop <= 0 || hop >= resolved.size()) {
            return null;
        }
        return resolved.get((index + hop) % resolved.size());
    }

    /**
     * A worker failure another resolved worker can take over: the node left or disconnected after
     * its request was sent. Cancellation and circuit breaks are query-wide and are not retried.
     */
    static boolean isRetryableExternalWorkerFailure(Exception failure) {
        if (ExceptionsHelper.unwrap(failure, TaskCancelledException.class) != null) {
            return false;
        }
        if (ExceptionsHelper.unwrap(failure, CircuitBreakingException.class) != null) {
            return false;
        }
        return ExceptionsHelper.unwrap(failure, ConnectTransportException.class) != null
            || ExceptionsHelper.unwrap(failure, NodeClosedException.class) != null;
    }

    static boolean writesInto(PhysicalPlan plan) {
        return plan.anyMatch(p -> p instanceof FragmentExec f && f.fragment().anyMatch(Into.class::isInstance));
    }

    /**
     * Whether a data node whose request failed may hold results of the query already, so that another copy of its shards must not be
     * asked. A node that was sent an INTO may have written rows before it failed, without a page for the coordinator to have
     * fetched, and another copy of the shard would write the same rows again.
     */
    static boolean mayHaveReceivedData(long pagesFetched, boolean writesInto, boolean requestSent) {
        return pagesFetched > 0 || (writesInto && requestSent);
    }

    /**
     * Sends the data node request, marking it as sent before it leaves: from then on the node may have run the plan, and a failure
     * of the request must find it {@link #mayHaveReceivedData marked} whenever it is reported.
     */
    static void sendDataNodeRequest(
        TransportService transportService,
        Transport.Connection connection,
        DataNodeRequest request,
        Task parentTask,
        TransportRequestOptions options,
        AtomicBoolean requestSent,
        TransportResponseHandler<DataNodeComputeResponse> handler
    ) {
        requestSent.set(true);
        transportService.sendChildRequest(connection, ComputeService.DATA_ACTION_NAME, request, parentTask, options, handler);
    }

    /**
     * Wraps the listener of the data node request so that a failure of the request is classified as the transport delivered it,
     * before it goes on into a {@link ComputeListener}; {@link #nodeRequestListener} reads the result.
     */
    static <T> ActionListener<T> classifyingDataRequestFailure(
        ActionListener<T> listener,
        AtomicReference<DataNodeRequestSender.NodeFailure> computeNodeFailure,
        boolean allowPartialResults
    ) {
        return listener.delegateResponse((l, e) -> {
            computeNodeFailure.set(DataNodeRequestSender.classifyDataRequestFailure(e, allowPartialResults));
            l.onFailure(e);
        });
    }

    /**
     * Wraps the remote sink of a data node so that the first failure of a page fetch that is one of the node's own is recorded, as
     * the transport delivered it, before it goes on into the exchange source; {@link #nodeRequestListener} reads the result. The
     * exchange source hands on one failure of all its fetches, and a {@link ComputeListener} then picks between that one and the
     * failure of the data node request, so what a fetch said cannot be read from the failure that comes out.
     */
    static RemoteSink recordingFetchFailure(RemoteSink remoteSink, AtomicReference<Exception> independentFetchFailure) {
        return new RemoteSink() {
            @Override
            public void fetchPageAsync(boolean allSourcesFinished, ActionListener<ExchangeResponse> listener) {
                remoteSink.fetchPageAsync(allSourcesFinished, listener.delegateResponse((l, e) -> {
                    if (isIndependentFetchFailure(e)) {
                        independentFetchFailure.compareAndSet(null, e);
                    }
                    l.onFailure(e);
                }));
            }

            @Override
            public void close(ActionListener<Void> listener) {
                remoteSink.close(listener);
            }
        };
    }

    /**
     * Whether the failure of a page fetch, as the transport delivered it, is one of the data node's own. It is not if the
     * connection to the node was lost, or if the fetch was cancelled, which is what the failure of the data node request does to
     * the fetches of its exchange: either follows from that failure and says nothing more than it does.
     */
    static boolean isIndependentFetchFailure(Exception e) {
        return DataNodeRequestSender.classifyNodeFailure(e) != DataNodeRequestSender.NodeFailure.UNREACHABLE
            && ExceptionsHelper.unwrap(e, TaskCancelledException.class) == null;
    }

    /**
     * The listener of the shard path for the request to one data node. On failure it tells the sender whether the node
     * {@link #mayHaveReceivedData may hold results already}, and what the failure says about the node.
     *
     * @param pagesFetched            the pages fetched from the node so far
     * @param requestSent             whether the data node request was sent
     * @param computeNodeFailure      empty until the exchange was opened: the failure is then the one of the open, as the transport
     *                                delivered it, and the sender classifies it. Afterwards, what the failure of the data node
     *                                request, if any, said about the node: the failure that arrives here went through a
     *                                {@link ComputeListener}, which unwraps it and may pick another one, so it cannot be classified
     *                                any more.
     * @param independentFetchFailure a failure of a page fetch that was one of the node's own, see {@link #recordingFetchFailure}.
     *                                With one, a data node request that lost its connection does not make the node count as
     *                                unreachable: the node failed for a reason of its own as well, and the shards are retried as
     *                                that failure allows and report it.
     */
    static ActionListener<DataNodeComputeResponse> nodeRequestListener(
        DataNodeRequestSender.NodeListener nodeListener,
        AtomicLong pagesFetched,
        boolean writesInto,
        AtomicBoolean requestSent,
        AtomicReference<DataNodeRequestSender.NodeFailure> computeNodeFailure,
        AtomicReference<Exception> independentFetchFailure
    ) {
        return ActionListener.wrap(nodeListener::onResponse, e -> {
            final boolean receivedData = mayHaveReceivedData(pagesFetched.get(), writesInto, requestSent.get());
            final DataNodeRequestSender.NodeFailure nodeFailure = computeNodeFailure.get();
            if (nodeFailure == null) {
                nodeListener.onFailure(e, receivedData);
                return;
            }
            final Exception fetchFailure = independentFetchFailure.get();
            if (nodeFailure == DataNodeRequestSender.NodeFailure.UNREACHABLE && fetchFailure != null) {
                // If the compute listener picked the lost connection, the failure of the fetch is the one to go by
                final Exception failure = e instanceof ConnectTransportException ? fetchFailure : e;
                nodeListener.onFailure(failure, receivedData, DataNodeRequestSender.NodeFailure.OTHER);
            } else {
                nodeListener.onFailure(e, receivedData, nodeFailure);
            }
        });
    }

    /**
     * Whether the walk should send this worker's splits to the next resolved worker. Pages already
     * fetched from this walk cannot be replayed, so a failure after the first page is terminal.
     */
    static boolean shouldRerouteExternalWorker(Exception failure, long pagesFetched, boolean hasNextWorker, boolean writesInto) {
        return hasNextWorker && pagesFetched == 0 && writesInto == false && isRetryableExternalWorkerFailure(failure);
    }

    /**
     * Terminal failure when a worker left or disconnected after dispatch and every other resolved worker
     * also failed to take those splits. Distinct from {@link #allExternalWorkersFailed}, which is the
     * pre-send case where no worker could be contacted at all.
     */
    static IllegalStateException remainingExternalWorkersFailed(Exception last) {
        return new IllegalStateException("external worker failed after dispatch and no remaining worker could take its splits", last);
    }

    private static DataNodeRequest externalRequest(
        String sessionId,
        TaskId queryId,
        Configuration configuration,
        ExchangeSinkExec dataNodePlan,
        List<ExternalSplit> splits,
        long requiredClusterStateVersion
    ) {
        return new DataNodeRequest(
            sessionId,
            queryId,
            configuration,
            "",
            List.of(),
            Map.of(),
            dataNodePlan,
            new String[0],
            IndicesOptions.STRICT_EXPAND_OPEN,
            configuration.pragmas().nodeLevelReduction(),
            false,
            false,
            splits,
            requiredClusterStateVersion,
            null
        );
    }

    /**
     * The walk one worker's external splits take across the resolved workers when that worker
     * leaves or disconnects after its request was sent and before it streamed a page. Attempt 0
     * is the original target; each worker that fails before streaming hands the splits to the next
     * in resolved order ({@link #nextWorker}), under the same group task and into the same exchange
     * source. Pages already fetched from this walk cannot be replayed, so a failure after the first
     * page is terminal. A hop's exchange is opened with a plain request, not a child of the task, so
     * a hop that races a cancellation can still open an exchange that is only reaped later, as any
     * attempt's can.
     *
     * <p>Two slots of the inner {@link ComputeListener} are acquired up front, while it is still open:
     * the response slot, completed by whichever attempt answers last, and the walk ref, a spare slot
     * held until then. The listener's refs can be acquired after its try block closes as long as one
     * is outstanding, which is what the walk ref is for: every hop acquires its own sink slot. The two
     * also hold the {@code ExchangeSourceLinkKeepAlive} ({@code finishNode} runs when the inner
     * listener completes), so the exchange source stays open across the hops; without that, a failed
     * worker's empty-finished sink could be the source's last and finish it before the next hop's sink
     * is added. A disconnected worker fails on both the data-action response and its remote sink; both
     * channels decide the hop here, before any {@link ComputeListener} slot sees the failure, so the
     * group-failure hook does not cancel the query the hop saves. An attempt succeeds only when both
     * channels succeed: a data-action response with pages still unfetched must not end the walk, or a
     * later disconnect could not hop. A hop is decided only after the sink has drained, so a page still
     * queued on {@code searchExecutor} cannot be added after the same splits were sent to the next worker.
     */
    private final class ExternalSplitWalk {
        private final String sessionId;
        private final TaskId queryId;
        private final List<ExternalDispatchResolution.ResolvedExternalNode> workers;
        private final int targetIndex;
        private final Configuration configuration;
        private final ExchangeSinkExec dataNodePlan;
        private final long requiredClusterStateVersion;
        private final CancellableTask groupTask;
        private final ExchangeSourceHandler exchangeSource;
        private final ComputeListener computeListener;
        /** The node the splits currently run on, for the group task's description. */
        private final AtomicReference<DiscoveryNode> currentNode;
        private final AtomicLong pagesFetched = new AtomicLong();
        private final ComputeCompletionListener response;
        /** What the attempts that failed did before they failed, as their workers reported it: see {@link FailedComputeUsageHeader}. */
        private final DriverCompletionInfo.AtomicAccumulator failedUsage = new DriverCompletionInfo.AtomicAccumulator();
        @Nullable
        private final ActionListener<Void> walkRef;
        /** Set once the walk's outcome is decided; a failure that arrives after that must not hop on a closed listener. */
        private final AtomicBoolean ended = new AtomicBoolean();
        /**
         * The attempt currently in flight. Hopping from attempt {@code n} CASes this from {@code n} to {@code n + 1}
         * so the data-action and sink channels of one attempt hop once.
         */
        private final AtomicInteger claimedAttempt = new AtomicInteger(0);
        /** Guarded by {@code this}: both channels of {@link #claimedAttempt} must succeed before the walk ends. */
        private DriverCompletionInfo pendingInfo;
        private boolean dataActionOk;
        private boolean sinkOk;
        /**
         * Retryable data-action failure of the current attempt, or {@code null}. Hop waits for the sink to drain
         * concurrent fetches; a never-sent request that closed the sink empty must still hop, not succeed empty.
         */
        private Exception dataActionFailure;

        ExternalSplitWalk(
            String sessionId,
            TaskId queryId,
            List<ExternalDispatchResolution.ResolvedExternalNode> workers,
            int targetIndex,
            Configuration configuration,
            ExchangeSinkExec dataNodePlan,
            long requiredClusterStateVersion,
            CancellableTask groupTask,
            ExchangeSourceHandler exchangeSource,
            ComputeListener computeListener,
            AtomicReference<DiscoveryNode> currentNode
        ) {
            this.sessionId = sessionId;
            this.queryId = queryId;
            this.workers = workers;
            this.targetIndex = targetIndex;
            this.configuration = configuration;
            this.dataNodePlan = dataNodePlan;
            this.requiredClusterStateVersion = requiredClusterStateVersion;
            this.groupTask = groupTask;
            this.exchangeSource = exchangeSource;
            this.computeListener = computeListener;
            this.currentNode = currentNode;
            // Each completed exactly once, whichever step of whichever attempt ends the walk, and a step that throws after
            // the attempt's response handler was registered must not complete them a second time.
            this.response = ComputeCompletionListener.notifyOnce(computeListener.acquireCompute());
            this.walkRef = workers.size() < 2 ? null : ActionListener.notifyOnce(computeListener.acquireAvoid());
        }

        private ExternalDispatchResolution.ResolvedExternalNode worker(int hop) {
            return workers.get((targetIndex + hop) % workers.size());
        }

        private List<ExternalSplit> splits() {
            return worker(0).splits();
        }

        DataNodeRequest request(String childSessionId) {
            return externalRequest(childSessionId, queryId, configuration, dataNodePlan, splits(), requiredClusterStateVersion);
        }

        void pageFetched() {
            synchronized (this) {
                pagesFetched.incrementAndGet();
            }
        }

        /**
         * The response listener of attempt {@code attempt}. The hop is not decided here: a data-action disconnect
         * can race a page already received but still queued on {@code searchExecutor}, so rerouting waits for the
         * sink to drain concurrent fetches. A failure with pages already fetched cannot be replayed and fails the
         * query. Success of this channel does not end the walk: both channels of the attempt must succeed. A throw
         * out of the hop (a listener that cannot be acquired, say) fails the walk rather than escaping the transport
         * thread with the slots uncompleted, which would hang the query.
         */
        ActionListener<DataNodeComputeResponse> attemptListener(int attempt) {
            return ActionListener.wrap(r -> onDataActionSuccess(attempt, r.completionInfo()), e -> {
                // What the worker did before it failed travels in a response header. Take it off the context first, so that it
                // never reaches the client, whatever becomes of the failure.
                failedUsage.accumulate(FailedComputeUsageHeader.take(transportService.getThreadPool().getThreadContext()));
                boolean drain = false;
                boolean succeedWithPages = false;
                DriverCompletionInfo info = null;
                synchronized (this) {
                    if (ended.get() || claimedAttempt.get() != attempt) {
                        return;
                    }
                    if (isRetryableExternalWorkerFailure(e) == false) {
                        // fall through to fail
                    } else if (pagesFetched.get() > 0) {
                        if (sinkOk) {
                            ended.set(true);
                            succeedWithPages = true;
                            info = pendingInfo != null ? pendingInfo : DriverCompletionInfo.EMPTY;
                        }
                    } else {
                        dataActionFailure = e;
                        if (sinkOk) {
                            drain = true;
                        } else {
                            return;
                        }
                    }
                }
                if (succeedWithPages) {
                    finishSuccess(info);
                    return;
                }
                if (drain) {
                    rerouteOrFail(attempt, e);
                    return;
                }
                fail(wrapTerminal(attempt, e));
            });
        }

        /**
         * The remote-sink listener of attempt {@code attempt}. Concurrent fetchers have drained by the time this
         * fires, so a hop here cannot race a queued page. Swallowing a retryable failure (or the twin of one already
         * hopped) keeps the inner {@link ComputeListener} open for the replacement sink. A terminal failure also ends
         * the walk: failing only {@code slot} would leave {@code response} and {@code walkRef} outstanding.
         */
        ActionListener<Void> sinkListener(int attempt, ActionListener<Void> slot) {
            return ActionListener.wrap(unused -> {
                onSinkSuccess(attempt);
                slot.onResponse(null);
            }, e -> {
                if (abandonAttempt(attempt, e)) {
                    slot.onResponse(null);
                } else {
                    try {
                        fail(wrapTerminal(attempt, e));
                    } finally {
                        slot.onFailure(e);
                    }
                }
            });
        }

        /**
         * {@code true} when this failure must not complete the walk: we hopped, or the other channel of this attempt
         * already hopped, so the failure is the twin disconnect.
         */
        private boolean abandonAttempt(int attempt, Exception e) {
            if (tryHop(attempt, e)) {
                return true;
            }
            return ended.get() == false && claimedAttempt.get() > attempt;
        }

        private boolean tryHop(int attempt, Exception e) {
            if (claimHop(attempt, e) == false) {
                return false;
            }
            try {
                hop(attempt + 1, e);
            } catch (Exception hopFailure) {
                hopFailure.addSuppressed(e);
                fail(hopFailure);
            }
            return true;
        }

        private synchronized boolean claimHop(int attempt, Exception e) {
            if (ended.get()) {
                return false;
            }
            if (shouldRerouteExternalWorker(
                e,
                pagesFetched.get(),
                nextWorker(workers, targetIndex, attempt + 1) != null,
                writesInto(dataNodePlan)
            ) == false) {
                return false;
            }
            if (claimedAttempt.get() != attempt) {
                return false;
            }
            claimedAttempt.set(attempt + 1);
            dataActionOk = false;
            sinkOk = false;
            dataActionFailure = null;
            pendingInfo = null;
            return true;
        }

        private void rerouteOrFail(int attempt, Exception e) {
            if (tryHop(attempt, e)) {
                return;
            }
            fail(wrapTerminal(attempt, e));
        }

        private Exception wrapTerminal(int attempt, Exception e) {
            if (isRetryableExternalWorkerFailure(e) && nextWorker(workers, targetIndex, attempt + 1) == null) {
                return remainingExternalWorkersFailed(e);
            }
            return e;
        }

        private void onDataActionSuccess(int attempt, DriverCompletionInfo info) {
            boolean complete;
            synchronized (this) {
                if (ended.get() || claimedAttempt.get() != attempt) {
                    return;
                }
                pendingInfo = info;
                dataActionOk = true;
                complete = sinkOk;
                if (complete) {
                    ended.set(true);
                }
            }
            if (complete) {
                finishSuccess(info);
            }
        }

        private void onSinkSuccess(int attempt) {
            boolean complete = false;
            boolean drain = false;
            Exception cause = null;
            DriverCompletionInfo info = null;
            synchronized (this) {
                if (ended.get() || claimedAttempt.get() != attempt) {
                    return;
                }
                sinkOk = true;
                if (dataActionOk) {
                    ended.set(true);
                    complete = true;
                    info = pendingInfo;
                } else if (dataActionFailure != null) {
                    if (pagesFetched.get() > 0) {
                        ended.set(true);
                        complete = true;
                        info = pendingInfo != null ? pendingInfo : DriverCompletionInfo.EMPTY;
                    } else {
                        drain = true;
                        cause = dataActionFailure;
                    }
                }
            }
            if (complete) {
                finishSuccess(info);
            } else if (drain) {
                rerouteOrFail(attempt, cause);
            }
        }

        private void finishSuccess(DriverCompletionInfo info) {
            try {
                response.onResponse(info);
            } finally {
                endWalk();
            }
        }

        private void fail(Exception e) {
            synchronized (this) {
                if (ended.compareAndSet(false, true) == false) {
                    return;
                }
            }
            try {
                response.onFailure(e, failedUsage.finish());
            } finally {
                endWalk();
            }
        }

        private void endWalk() {
            ended.set(true);
            if (walkRef != null) {
                walkRef.onResponse(null);
            }
        }

        /** Sends the splits the worker of attempt {@code attempt - 1} could not run to the worker of attempt {@code attempt}. */
        private void hop(int attempt, Exception cause) {
            final DiscoveryNode previous = worker(attempt - 1).node();
            final ExternalDispatchResolution.ResolvedExternalNode next = worker(attempt);
            currentNode.set(next.node());
            // This hop's sink slot, acquired while the walk ref keeps the inner ComputeListener open, and completed exactly
            // once: by the remote sink, or here when nothing was sent and no sink was added.
            final ActionListener<Void> sink = ActionListener.notifyOnce(computeListener.acquireAvoid());
            final var queryPragmas = configuration.pragmas();
            final String childSessionId = computeService.newChildSession(sessionId);
            final ActionListener<Void> opened = ActionListener.wrap(unused -> {
                ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
                var sinkPart = computeService.remoteSinkPart(queryId, groupTask);
                var remoteSink = computeService.newRemoteSink(
                    groupTask,
                    childSessionId,
                    next.connection(),
                    sinkPart,
                    queryPragmas.singleNodeOptimizations(),
                    false
                );
                transportService.sendChildRequest(
                    next.connection(),
                    ComputeService.DATA_ACTION_NAME,
                    request(childSessionId),
                    groupTask,
                    computeService.planRequestOptions(),
                    new ActionListenerResponseHandler<>(
                        ComputeService.finishRemoteSinkIfNotSent(remoteSink, attemptListener(attempt)),
                        in -> new DataNodeComputeResponse(in, threadContext),
                        searchExecutor
                    )
                );
                // failFast would abort the shared exchange before a further hop can attach a replacement sink
                exchangeSource.addRemoteSink(
                    remoteSink,
                    false,
                    this::pageFetched,
                    queryPragmas.concurrentExchangeClients(),
                    ActionListener.releaseAfter(sinkListener(attempt, sink), sinkPart)
                );
            }, e -> {
                if (abandonAttempt(attempt, e)) {
                    sink.onResponse(null);
                    return;
                }
                try {
                    fail(wrapTerminal(attempt, e));
                } finally {
                    sink.onResponse(null);
                }
            });
            try {
                logReroutedWorker(previous, next.node(), splits().size(), attempt, workers.size() - 1, childSessionId);
                ExchangeService.openExchange(
                    transportService,
                    next.connection(),
                    childSessionId,
                    queryPragmas.exchangeBufferSize(),
                    searchExecutor,
                    opened
                );
            } catch (Exception e) {
                opened.onFailure(e);
            }
        }
    }

    /**
     * One DEBUG line per hop. A disconnect hop is the leave-after-dispatch case.
     */
    private void logReroutedWorker(DiscoveryNode previous, DiscoveryNode next, int splits, int hop, int hops, String sessionId) {
        LOGGER.debug(
            "external worker [{}] failed before streaming; rerouting [{}] splits to [{}] on hop [{}/{}], session [{}]",
            previous.getName(),
            splits,
            next.getName(),
            hop,
            hops,
            sessionId
        );
    }

    private static final Logger LOGGER = LogManager.getLogger(DataNodeComputeHandler.class);
    /** {@link ClusterStateObserver} takes a log4j logger; same name as {@link #LOGGER}, so it is configured together with it. */
    private static final org.apache.logging.log4j.Logger OBSERVER_LOGGER = org.apache.logging.log4j.LogManager.getLogger(
        DataNodeComputeHandler.class
    );

    /**
     * Keeps an {@link ExchangeSourceHandler} from completing while external distribution is being wired up.
     * <p>
     * The external distribution path links sinks asynchronously (after {@code openExchange} completes).
     * We hold an "empty sink" reference across that async gap so the coordinator does not observe an
     * exchange that finishes before data-node tasks have registered their remote sinks.
     */
    private static final class ExchangeSourceLinkKeepAlive {
        private final Releasable keepAlive;
        private final AtomicInteger pending = new AtomicInteger(1);
        private final AtomicBoolean closed = new AtomicBoolean(false);

        ExchangeSourceLinkKeepAlive(ExchangeSourceHandler exchangeSource) {
            this.keepAlive = exchangeSource.addEmptySink();
        }

        void track() {
            pending.incrementAndGet();
        }

        void done() {
            if (pending.decrementAndGet() == 0) {
                close();
            }
        }

        private void close() {
            if (closed.compareAndSet(false, true)) {
                keepAlive.close();
            }
        }
    }

    private class DataNodeRequestExecutor {
        private final EsqlFlags flags;
        private final DataNodeRequest request;
        private final CancellableTask parentTask;
        private final LocalExchange internalExchange;
        private final ExchangeSinkHandler externalSink;
        private final String externalId;
        private final ComputeListener computeListener;
        private final int maxConcurrentShards;
        private final ExchangeSink blockingSink; // block until we have completed on all shards or the coordinator has enough data
        private final boolean failFastOnShardFailure;
        private final boolean singleNodeOptimizations;
        private final Map<ShardId, Exception> shardLevelFailures;
        private final AcquiredSearchContexts searchContexts;
        @Nullable
        private final NodeFetchContexts fetchContexts;
        private final PlanTimeProfile planTimeProfile;
        private final List<DataNodeRequest.Shard> shards;
        @Nullable
        private final SharedSortBound sortBound;

        DataNodeRequestExecutor(
            EsqlFlags flags,
            DataNodeRequest request,
            CancellableTask parentTask,
            LocalExchange internalExchange,
            ExchangeSinkHandler externalSink,
            String externalId,
            int maxConcurrentShards,
            boolean failFastOnShardFailure,
            boolean singleNodeOptimizations,
            Map<ShardId, Exception> shardLevelFailures,
            ComputeListener computeListener,
            AcquiredSearchContexts searchContexts,
            @Nullable NodeFetchContexts fetchContexts,
            @Nullable SharedSortBound sortBound
        ) {
            assert (internalExchange == null) != (externalSink == null) : "exactly one exchange must be provided";
            this.flags = flags;
            this.request = request;
            this.parentTask = parentTask;
            this.internalExchange = internalExchange;
            this.externalSink = externalSink;
            this.externalId = externalId;
            this.computeListener = computeListener;
            this.maxConcurrentShards = maxConcurrentShards;
            this.failFastOnShardFailure = failFastOnShardFailure;
            this.singleNodeOptimizations = singleNodeOptimizations;
            this.shardLevelFailures = shardLevelFailures;
            this.searchContexts = searchContexts;
            this.fetchContexts = fetchContexts;
            // the sinks read the contexts above
            this.blockingSink = exchangeSink(() -> {});
            this.planTimeProfile = new PlanTimeProfile();
            this.sortBound = sortBound;
            boolean ascending = ShardTimestampOrder.ascending(request.plan());
            this.shards = ShardTimestampOrder.order(
                request.shards(),
                shardId -> ShardTimestampOrder.key(searchService.getIndicesService(), shardId, ascending),
                ascending
            );
        }

        void start() {
            runBatch(0);
        }

        private ExchangeSink exchangeSink(Runnable onPageAdded) {
            return internalExchange != null
                ? internalExchange.exchangeSink(onPageAdded)
                : leavingTheNode(externalSink.createExchangeSink(onPageAdded), searchContexts, fetchContexts);
        }

        private boolean exchangeFinished() {
            return internalExchange != null ? internalExchange.isFinished() : externalSink.isFinished();
        }

        private void runBatch(int startBatchIndex) {
            final Configuration configuration = request.configuration();
            final String clusterAlias = request.clusterAlias();
            final var sessionId = request.sessionId();
            final int endBatchIndex = Math.min(startBatchIndex + maxConcurrentShards, shards.size());
            final AtomicInteger pagesProduced = new AtomicInteger();
            List<DataNodeRequest.Shard> batch = shards.subList(startBatchIndex, endBatchIndex);
            // acquiring the search contexts of the batch is work of its compute
            QueryLoad batchLoad = new QueryLoad();
            ComputeCompletionListener batchListener = new ComputeCompletionListener() {
                final ComputeCompletionListener ref = computeListener.acquireCompute();

                @Override
                public void onResponse(DriverCompletionInfo info) {
                    try {
                        onBatchCompleted(endBatchIndex);
                    } finally {
                        ref.onResponse(info);
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    // no driver ran, so the batch only did what it charged to its load
                    onFailure(e, batchUsage(batchLoad));
                }

                @Override
                public void onFailure(Exception e, DriverCompletionInfo usage) {
                    if (pagesProduced.get() == 0 && failFastOnShardFailure == false) {
                        for (DataNodeRequest.Shard shard : batch) {
                            addShardLevelFailure(shard.shardId(), e);
                        }
                        // The rows behind a bound offered by this batch are never delivered
                        if (sortBound != null) {
                            sortBound.invalidate();
                        }
                        // none of its pages are returned, so it did not approximate them
                        onResponse(usage.withoutApproximationApplied());
                    } else {
                        // TODO: add these to fatal failures so we can continue processing other shards.
                        try {
                            if (internalExchange != null) {
                                internalExchange.finish(true);
                            } else {
                                exchangeService.finishSinkHandler(externalId, e);
                            }
                        } finally {
                            ref.onFailure(e, usage);
                        }
                    }
                }
            };
            acquireSearchContexts(
                clusterAlias,
                batch,
                configuration,
                request.aliasFilters(),
                PlannerUtils.sliceSelection(request.plan()),
                batchLoad,
                ActionListener.wrap(acquiredSearchContexts -> {
                    assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.SEARCH);
                    if (acquiredSearchContexts.isEmpty()) {
                        batchListener.onResponse(batchUsage(batchLoad));
                        return;
                    }
                    var computeContext = new ComputeContext(
                        sessionId,
                        request.queryId(),
                        ComputeService.DATA_DESCRIPTION,
                        clusterAlias,
                        flags,
                        acquiredSearchContexts,
                        configuration,
                        configuration.newFoldContext(),
                        null,
                        () -> exchangeSink(pagesProduced::incrementAndGet),
                        singleNodeOptimizations,
                        sortBound,
                        null,
                        FetchOperatorProvider.UNSUPPORTED,
                        null,
                        batchLoad
                    );
                    computeService.runCompute(
                        parentTask,
                        computeContext,
                        request.plan(),
                        computeService.plannerSettings().get(),
                        LocalPhysicalOptimization.ENABLED,
                        planTimeProfile,
                        batchListener
                    );
                }, batchListener::onFailure)
            );
        }

        /**
         * What a batch that ran no driver did: the load it charged, including the task running it so far.
         */
        private static DriverCompletionInfo batchUsage(QueryLoad batchLoad) {
            QueryLoad.Charging running = QueryLoad.Charging.running();
            if (running != null && running.load() == batchLoad) {
                TaskLoadAttribution.chargeSoFar(running, System.nanoTime());
            }
            return DriverCompletionInfo.excludingProfiles(List.of(), 0L, batchLoad, false);
        }

        private void acquireSearchContexts(
            String clusterAlias,
            List<DataNodeRequest.Shard> shards,
            Configuration configuration,
            Map<Index, AliasFilter> aliasFilters,
            SliceSelection slices,
            QueryLoad load,
            ActionListener<IndexedByShardId<ComputeSearchContext>> listener
        ) {
            final List<Tuple<IndexShard, SplitShardCountSummary>> targetShards = new ArrayList<>();
            for (DataNodeRequest.Shard shard : shards) {
                try {
                    var indexShard = searchService.getIndicesService()
                        .indexServiceSafe(shard.shardId().getIndex())
                        .getShard(shard.shardId().id());
                    targetShards.add(new Tuple<>(indexShard, shard.splitShardCountSummary()));
                } catch (Exception e) {
                    if (addShardLevelFailure(shard.shardId(), e) == false) {
                        listener.onFailure(e);
                        return;
                    }
                }
            }
            final var doAcquire = ActionRunnable.supply(listener, () -> {
                // acquiring the search contexts and planning the batch with them is work for its shards, also when the task
                // that completed the previous batch runs it
                TaskLoadAttribution.retarget(load.charging(shardsLoad(shards)), System.nanoTime());
                var newContexts = new ArrayList<SearchContext>();
                for (Tuple<IndexShard, SplitShardCountSummary> targetShard : targetShards) {
                    SearchContext context = null;
                    IndexShard indexShard = targetShard.v1();
                    try {
                        var aliasFilter = aliasFilters.getOrDefault(indexShard.shardId().getIndex(), AliasFilter.EMPTY);
                        var shardRequest = new ShardSearchRequest(
                            indexShard.shardId(),
                            configuration.absoluteStartedTimeInMillis(),
                            aliasFilter,
                            clusterAlias,
                            targetShard.v2()
                        );
                        if (fetchContexts != null) {
                            // a registered context that the fetch phase can find again after the response
                            context = fetchContexts.open(shardRequest, searchService.queryPart(request.queryId(), parentTask));
                        } else {
                            // TODO: `searchService.createSearchContext` allows opening search contexts without limits,
                            // we need to limit the number of active search contexts here or in SearchService
                            context = searchService.createSearchContext(
                                shardRequest,
                                SearchService.NO_TIMEOUT,
                                searchService.queryPart(request.queryId(), parentTask)
                            );
                        }
                        // The slices the plan reads, for the field mappers that build its queries.
                        context.getSearchExecutionContext().setSliceSelection(slices);
                        context.preProcess();
                        newContexts.add(context);
                    } catch (Exception e) {
                        // opening a context can also fail with an IOException, which must close the contexts opened so far
                        IOUtils.close(context);
                        if (addShardLevelFailure(indexShard.shardId(), e) == false) {
                            IOUtils.closeWhileHandlingException(newContexts);
                            throw e;
                        }
                    }
                }
                return searchContexts.newSubRangeView(newContexts);
            });
            final AtomicBoolean waitedForRefreshes = new AtomicBoolean();
            try (RefCountingRunnable refs = new RefCountingRunnable(() -> {
                if (waitedForRefreshes.get()) {
                    searchExecutor.execute(doAcquire);
                } else {
                    doAcquire.run();
                }
            })) {
                for (Tuple<IndexShard, SplitShardCountSummary> targetShard : targetShards) {
                    final Releasable ref = refs.acquire();
                    targetShard.v1().ensureShardSearchActive(await -> {
                        try (ref) {
                            if (await) {
                                waitedForRefreshes.set(true);
                            }
                        }
                    });
                }
            }
        }

        private void onBatchCompleted(int lastBatchIndex) {
            if (lastBatchIndex < shards.size() && exchangeFinished() == false) {
                runBatch(lastBatchIndex);
            } else {
                // don't return until all pages have been consumed
                if (internalExchange != null) {
                    internalExchange.addCompletionListener(computeListener.acquireAvoid());
                } else {
                    externalSink.addCompletionListener(
                        ActionListener.runBefore(computeListener.acquireAvoid(), () -> exchangeService.finishSinkHandler(externalId, null))
                    );
                }
                blockingSink.finish();
            }
        }

        private boolean addShardLevelFailure(ShardId shardId, Exception e) {
            if (failFastOnShardFailure) {
                return false;
            }
            shardLevelFailures.put(shardId, e);
            return true;
        }

    }

    private void runComputeOnDataNode(
        CancellableTask task,
        String externalId,
        ReductionPlan reductionPlan,
        DataNodeRequest request,
        boolean failFastOnShardFailure,
        AcquiredSearchContexts searchContexts,
        @Nullable NodeFetchContexts fetchContexts,
        PlannerSettings plannerSettings,
        PlanTimeProfile planTimeProfile,
        ActionListener<DataNodeComputeResponse> listener
    ) {
        final Map<ShardId, Exception> shardLevelFailures = new HashMap<>();
        // Resolve before the compute listener. A sources-finished exchange completes this request with an empty
        // result; opening the listener first would also complete it when that early return skips every acquire.
        final ExchangeSinkHandler externalSink = sinkToRun(externalId, request.pragmas().exchangeBufferSize(), listener);
        if (externalSink == null) {
            return;
        }
        if (fetchContexts != null) {
            // the coordinator never hears of the contexts of the pages the sink discards on stop, cancellation or failure
            externalSink.setOnPageDiscarded(fetchContexts::discarded);
        }
        // Shared by the batches of shards, and released once all of them are done
        final int sortKeys = ShardTimestampOrder.sharedSortKeys(request.plan());
        final SharedSortBound sortBound = sortKeys > 0 ? new SharedSortBound(sortKeys) : null;
        try (
            ComputeListener computeListener = new ComputeListener(
                computeService.cancelQueryOnFailure(task),
                // The sink is drained by the time this fires (see the completion listeners below), so the count is final.
                ActionListener.runAfter(
                    listener.map(profiles -> new DataNodeComputeResponse(profiles, shardLevelFailures, externalSink.pagesAdded())),
                    () -> Releasables.close(sortBound)
                )
            )
        ) {
            var parentListener = computeListener.acquireAvoid();
            final boolean runNodeReduce = reductionPlan.isPassThrough() == false;
            final LocalExchange internalExchange = runNodeReduce ? new LocalExchange(request.pragmas().exchangeBufferSize()) : null;
            try {
                assert request.singleNodeOptimizations() == false
                    || task.getParentTaskId().getNodeId().equals(transportService.getLocalNode().getId())
                    : "single node optimizations enabled but wrong parent task: " + task + " vs " + transportService.getLocalNode().getId();
                // run compute with target shards
                task.addListener(() -> {
                    exchangeService.finishSinkHandler(externalId, new TaskCancelledException(task.getReasonCancelled()));
                    if (internalExchange != null) {
                        internalExchange.finish(true);
                    }
                });
                EsqlFlags flags = computeService.createFlags();
                int maxConcurrentShards = request.pragmas().maxConcurrentShardsPerNode();
                DataNodeRequestExecutor dataNodeRequestExecutor = new DataNodeRequestExecutor(
                    flags,
                    request,
                    task,
                    internalExchange,
                    runNodeReduce ? null : externalSink,
                    externalId,
                    maxConcurrentShards,
                    failFastOnShardFailure,
                    request.singleNodeOptimizations(),
                    shardLevelFailures,
                    computeListener,
                    searchContexts,
                    fetchContexts,
                    sortBound
                );
                dataNodeRequestExecutor.start();
                if (runNodeReduce == false) {
                    parentListener.onResponse(null);
                    return;
                }
                // run the node-level reduction
                var reductionListener = computeListener.acquireCompute();
                computeService.runCompute(
                    task,
                    new ComputeContext(
                        request.sessionId(),
                        request.queryId(),
                        ComputeService.REDUCE_DESCRIPTION,
                        request.clusterAlias(),
                        flags,
                        searchContexts.globalView(),
                        request.configuration(),
                        new FoldContext(request.pragmas().foldLimit().getBytes()),
                        internalExchange::exchangeSource,
                        () -> leavingTheNode(externalSink.createExchangeSink(() -> {}), searchContexts, fetchContexts),
                        request.singleNodeOptimizations(),
                        null,
                        reduceLoad(request.shards(), searchContexts),
                        FetchOperatorProvider.UNSUPPORTED,
                        null,
                        new QueryLoad()
                    ),
                    reductionPlan.nodeReducePlan(),
                    plannerSettings,
                    // Local physical optimization is aimed at data nodes. For node-reduce-level reduction we precompute the final physical
                    // plan and pass it in reducePlan. We don't need any additional optimizations.
                    LocalPhysicalOptimization.DISABLED,
                    planTimeProfile,
                    ActionListener.wrap(resp -> {
                        // don't return until all pages are fetched
                        externalSink.addCompletionListener(ActionListener.running(() -> {
                            exchangeService.finishSinkHandler(externalId, null);
                            reductionListener.onResponse(resp);
                        }));
                    }, e -> {
                        LOGGER.debug("Error in node-level reduction", e);
                        exchangeService.finishSinkHandler(externalId, e);
                        reductionListener.onFailure(e);
                    })
                );
                parentListener.onResponse(null);
            } catch (Exception e) {
                exchangeService.finishSinkHandler(externalId, e);
                if (internalExchange != null) {
                    internalExchange.finish(true);
                }
                parentListener.onFailure(e);
            }
        }
    }

    /**
     * Charges the time of tasks equally to {@code shards}.
     */
    private TaskLoadAttribution.Target shardsLoad(List<DataNodeRequest.Shard> shards) {
        return searchService.searchLoad(shards.stream().map(DataNodeRequest.Shard::shardId).toList());
    }

    /**
     * The query of a data-node request: its {@link DataNodeRequest#queryId()}, or its parent task if the sender does not
     * send one.
     */
    static TaskId queryId(DataNodeRequest request, Task task) {
        return request.queryId().isSet() ? request.queryId() : task.getParentTaskId();
    }

    /**
     * Charges the time of the node-level reduce to {@code shards}, by the rows their sources emitted since the previous task.
     */
    private TaskLoadAttribution.Target reduceLoad(List<DataNodeRequest.Shard> shards, AcquiredSearchContexts searchContexts) {
        List<ShardId> shardIds = shards.stream().map(DataNodeRequest.Shard::shardId).toList();
        return searchService.searchLoad(shardIds, searchContexts::rowsEmitted);
    }

    /**
     * A plan that names an external dataset is authorized for the request's credential before any branch below runs,
     * so neither the planning nor the rebind ({@link DatasetConfigResolver}) ever sees a dataset the caller may not
     * read. The security filter authorized this action on the wire-supplied {@code indices()} only, which says nothing
     * about the datasets inside the plan; see {@link ExternalSourceAuthorizer}. Both request shapes a coordinator
     * sends, external splits without shards and shards with a plan that also reads a dataset, are authorized by the
     * same rule; a plan with an external node but neither shards nor splits has no legitimate sender and is refused,
     * as is any external node under a cross-cluster-access authentication. A plan without an external node, the
     * common case, pays nothing: no round-trip, no thread hop.
     * <p>
     * An external-only request (splits, no shards) is also checked for this node's readiness to serve it: unlike a shard,
     * routed only once its node reported it started, external splits are routed by role, and this node may not have
     * applied the state the coordinator planned from yet. Three sites decide "not ready", with one outcome
     * ({@link #notReady}): the entry check on {@link ClusterState#clusterRecovered} below, the authorizer refusing a
     * dataset while this node's state is older than the coordinator's, and the rebind refusing one for the same reason
     * ({@link #planAndRunExternal}).
     */
    @Override
    public void messageReceived(DataNodeRequest request, TransportChannel channel, Task task) {
        receive(request, channel, task, null);
    }

    /**
     * {@link #messageReceived} with the request's wait budget: {@code null} until the request first waits for cluster
     * state, then the one {@link ReadyDeadline} every later wait of the same request draws on.
     */
    private void receive(DataNodeRequest request, TransportChannel channel, Task task, @Nullable ReadyDeadline deadline) {
        ActionListener<DataNodeComputeResponse> channelListener = new ChannelActionListener<>(channel);
        // Old coordinators receive warnings as transport response headers rather than the ESQL_DRIVER_WARNINGS
        // wire field. Emit them here — before the channel serialises its ThreadContext — so they are included.
        final ActionListener<DataNodeComputeResponse> listener = channel.getVersion().supports(DriverCompletionInfo.ESQL_DRIVER_WARNINGS)
            ? channelListener
            : channelListener.map(resp -> {
                resp.completionInfo().warnings().forEach(HeaderWarning::addWarning);
                return resp;
            });
        final CancellableTask cancellableTask = (CancellableTask) task;
        final TransportVersion channelVersion = channel.getVersion();
        if (request.isExternalOnly()) {
            // Before the dataset fast path (an unnamed snapshot-only EXTERNAL source has no dataset and would skip the
            // authorizer) and before the authorizer, whose local action would otherwise park on the not-recovered block
            // for up to its master timeout. The block is this node's own, cleared by the first state it applies; it says
            // nothing about shards, so it is the right signal for a node that holds none.
            final ClusterState state = clusterService.state();
            if (state.clusterRecovered() == false) {
                notReady(
                    request,
                    cancellableTask,
                    listener,
                    state,
                    ClusterState::clusterRecovered,
                    "no cluster state applied yet",
                    deadline,
                    d -> receive(request, channel, task, d)
                );
                return;
            }
        }
        ExternalSourceDatasets datasets = ExternalSourceDatasets.of(request.plan());
        if (datasets.isEmpty()) {
            startCompute(request, channelVersion, cancellableTask, listener, deadline);
            return;
        }
        final Exception refusal;
        if (request.externalSplits().isEmpty() && request.shards().isEmpty()) {
            refusal = ExternalSourceAuthorizer.unexpectedShape("a data node request with neither shards nor external splits");
        } else if (externalSourceAuthorizer.isCrossClusterAccess()) {
            refusal = ExternalSourceAuthorizer.notLocal();
        } else {
            refusal = null;
        }
        if (refusal != null) {
            failWithoutStarting(request, listener, refusal);
            return;
        }
        // A throw out of startCompute lands in failWithoutStarting; the channel must not be answered a second time if
        // the compute had already been started and answered it.
        authorizeAndStart(request, channelVersion, cancellableTask, datasets, ActionListener.notifyOnce(listener), deadline);
    }

    private void authorizeAndStart(
        DataNodeRequest request,
        TransportVersion channelVersion,
        CancellableTask task,
        ExternalSourceDatasets datasets,
        ActionListener<DataNodeComputeResponse> listener,
        @Nullable ReadyDeadline deadline
    ) {
        // Sampled before the round-trip. The authorizer answers from this node's applied state, which is this one or a
        // newer one; comparing a state sampled afterwards could call a refusal computed on the older state "not lag".
        final ClusterState state = clusterService.state();
        externalSourceAuthorizer.authorize(
            datasets,
            new TaskId(clusterService.localNode().getId(), task.getId()),
            ActionListener.wrap(ignored -> startCompute(request, channelVersion, task, listener, deadline), e -> {
                if (request.isExternalOnly() && isDatasetRefusalWhileBehind(e, request, state)) {
                    // The authorizer resolves names against this node's own project metadata, so a dataset registered
                    // in a state this node has not applied yet is refused here, before the rebind ever runs.
                    notReady(
                        request,
                        task,
                        listener,
                        state,
                        s -> s.version() >= request.requiredClusterStateVersion(),
                        "behind the cluster state the query was planned from",
                        deadline,
                        d -> authorizeAndStart(request, channelVersion, task, datasets, listener, d)
                    );
                    return;
                }
                failWithoutStarting(request, listener, e);
            })
        );
    }

    private void startCompute(
        DataNodeRequest request,
        TransportVersion channelVersion,
        CancellableTask task,
        ActionListener<DataNodeComputeResponse> listener,
        @Nullable ReadyDeadline deadline
    ) {
        Configuration configuration = request.configuration();
        PlanTimeProfile planTimeProfile = null;
        if (configuration.profile()) {
            planTimeProfile = new PlanTimeProfile();
        }

        if (request.externalSplits().isEmpty() == false && request.shards().isEmpty()) {
            handleExternalSourceRequest(request, task, listener, planTimeProfile, deadline);
            return;
        }

        ReductionPlan reductionPlan;
        if (request.plan() instanceof ExchangeSinkExec plan) {
            try {
                validateFetchContexts(plan, request);
            } catch (Exception e) {
                failWithoutStarting(request, listener, e);
                return;
            }
            reductionPlan = ComputeService.reductionPlan(
                computeService.plannerSettings().get(),
                computeService.createFlags(),
                configuration,
                configuration.newFoldContext(),
                plan,
                request.runNodeLevelReduction(),
                request.reductionLateMaterialization(),
                planTimeProfile
            );
        } else {
            listener.onFailure(new IllegalStateException("expected exchange sink for a remote compute; got " + request.plan()));
            return;
        }
        final String sessionId = request.sessionId();
        request = new DataNodeRequest(
            sessionId + "[n]", // internal session
            queryId(request, task),
            request.configuration(),
            request.clusterAlias(),
            request.shards(),
            request.aliasFilters(),
            request.plan(),
            request.indices(),
            request.indicesOptions(),
            request.runNodeLevelReduction(),
            request.reductionLateMaterialization(),
            request.singleNodeOptimizations(),
            request.externalSplits(),
            request.requiredClusterStateVersion(),
            request.readerContextKeepAlive()
        );
        // the sender doesn't support retry on shard failures, so we need to fail fast here. Also when writing, since the other
        // shards would otherwise keep writing for a query that is bound to fail.
        final boolean failFastOnShardFailures = supportShardLevelRetryFailure(channelVersion) == false || writesInto(request.plan());
        final NodeFetchContexts fetchContexts = request.keepFetchContexts() ? newFetchContexts(task, request) : null;
        var computeSearchContexts = new AcquiredSearchContexts(request.shards().size());
        runComputeOnDataNode(
            task,
            sessionId,
            reductionPlan,
            request.withPlan(reductionPlan.dataNodePlan()),
            failFastOnShardFailures,
            computeSearchContexts,
            fetchContexts,
            computeService.plannerSettings().get(),
            planTimeProfile,
            // the search contexts of the query phase close before the fetch contexts free the ones no row reads
            ActionListener.releaseAfter(listener, Releasables.wrap(computeSearchContexts, fetchContexts))
        );
    }

    private NodeFetchContexts newFetchContexts(Task task, DataNodeRequest request) {
        TimeValue keepAlive = readerContextKeepAlive(request, clusterService.getClusterSettings());
        return new NodeFetchContexts(searchService, task, keepAlive);
    }

    /**
     * The keep-alive of the fetch contexts of {@code request}: the keep-alive of the request, but at most
     * {@code search.max_keep_alive} of this node, which can be shorter than the one of the coordinator. {@code _search}
     * rejects a longer keep-alive, but here the coordinator picked it, not the user.
     */
    static TimeValue readerContextKeepAlive(DataNodeRequest request, ClusterSettings clusterSettings) {
        TimeValue maxKeepAlive = clusterSettings.get(SearchService.MAX_KEEPALIVE_SETTING);
        TimeValue requested = request.readerContextKeepAlive();
        return requested.compareTo(maxKeepAlive) <= 0 ? requested : maxKeepAlive;
    }

    /**
     * Resolves the sink of this request: the one the coordinator opened before the request, or one created here when
     * the coordinator left that to the request (see {@link ExchangeService#SINK_CREATED_BY_DATA_REQUEST}). When the
     * coordinator has since finished that exchange, completes {@code listener} with an empty result so a
     * {@link ResourceNotFoundException} cannot replace the query's own error. When a cancelled fetch removed the sink, fails
     * {@code listener} with the cancellation: the coordinator may still count on the results of this request, and must not
     * take it as done. Returns {@code null} when {@code listener} has already been completed.
     */
    private ExchangeSinkHandler sinkToRun(String sessionId, int exchangeBuffer, ActionListener<DataNodeComputeResponse> listener) {
        final ExchangeSinkHandler sink;
        try {
            sink = exchangeService.createSinkHandlerIfNotFinished(sessionId, exchangeBuffer);
        } catch (ResourceNotFoundException | TaskCancelledException e) {
            listener.onFailure(e);
            return null;
        }
        if (sink == null) {
            listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()));
            return null;
        }
        return sink;
    }

    /**
     * Documents that leave the node must name contexts that the fetch phase finds again.
     */
    static void validateFetchContexts(PhysicalPlan plan, DataNodeRequest request) {
        if (request.keepFetchContexts() == false && plan.output().stream().anyMatch(EsQueryExec::isDocAttribute)) {
            throw new IllegalStateException("documents can only leave their node for a fetch, but the request kept no fetch contexts");
        }
    }

    /**
     * The sink of the pages that leave this node. A query with a fetch phase sends {@code _doc} to the coordinator, which
     * loads the other columns of the winners later, so the documents get the origin of their shard. Asking for the origin
     * makes the node keep the reader context after the request, unless the sink discards the page.
     */
    private static ExchangeSink leavingTheNode(
        ExchangeSink sink,
        AcquiredSearchContexts searchContexts,
        @Nullable NodeFetchContexts fetchContexts
    ) {
        if (fetchContexts == null) {
            return sink;
        }
        IndexedByShardId<ComputeSearchContext> contexts = searchContexts.globalView();
        return new DetachingExchangeSink(sink, slot -> fetchContexts.originOf(contexts.get(slot).searchContext()));
    }

    /**
     * Rejects a request that never got as far as building a driver. The coordinator opened the exchange before
     * sending the request, so a sink handler is already registered here; it has to be failed explicitly or the
     * coordinator's exchange source only learns of the refusal through task cancellation and this node holds an
     * unfinished sink until the inactive-sinks reaper runs. A no-op on the sink side when none is registered.
     */
    private void failWithoutStarting(DataNodeRequest request, ActionListener<?> listener, Exception failure) {
        exchangeService.finishSinkHandler(request.sessionId(), failure);
        listener.onFailure(failure);
    }

    /**
     * This node cannot serve the request's external splits yet: it has not applied the cluster state they were planned
     * from, so the datasets, credentials or settings the plan relies on are not here. It waits for the state, bounded
     * ({@link #waitUntilReady}), the way a primary parks a write on the cluster state.
     *
     * @param observed the state the decision was made on; the wait observes from it, so a state applied in between is
     *                 not missed
     * @param ready    satisfied by a state this node can serve the request from
     * @param deadline the request's wait budget so far, {@code null} if it has not waited yet; one budget covers every
     *                 wait of a request, since a node that has just applied its first state can find itself behind a
     *                 dataset change right after, and the bound promised to the operator is one, not one per step
     * @param retry    re-runs the step that found this node not ready, on the search pool, once {@code ready} holds,
     *                 handing it the budget to carry on
     */
    private void notReady(
        DataNodeRequest request,
        CancellableTask task,
        ActionListener<DataNodeComputeResponse> listener,
        ClusterState observed,
        Predicate<ClusterState> ready,
        String why,
        @Nullable ReadyDeadline deadline,
        Consumer<ReadyDeadline> retry
    ) {
        if (task.isCancelled()) {
            failWithoutStarting(request, listener, new TaskCancelledException(task.getReasonCancelled()));
            return;
        }
        waitUntilReady(request, task, listener, observed, ready, why, deadline != null ? deadline : new ReadyDeadline(), retry);
    }

    /**
     * The one bound on all the waits of a request, taken from {@link ExternalSourceSettings#WORKER_READY_TIMEOUT} when the
     * request first waits; a later wait of the same request gets what is left.
     */
    private final class ReadyDeadline {
        private final TimeValue total = workerReadyTimeout.get();
        private final long deadlineMillis = threadPool.relativeTimeInMillis() + total.millis();

        TimeValue remaining() {
            return TimeValue.timeValueMillis(Math.max(0L, deadlineMillis - threadPool.relativeTimeInMillis()));
        }
    }

    /**
     * Parks the request until this node has applied a state that satisfies {@code ready}, then re-runs {@code retry} on the
     * search pool: the observer delivers a new state on the cluster applier thread (or on the caller's, when the sampled
     * state already qualifies), and neither may run the request. Bounded by {@link ExternalSourceSettings#WORKER_READY_TIMEOUT},
     * after which the request fails with the retryable {@link ExternalException.Condition#WORKER_NOT_READY}; the caller's
     * own retry is then the right thing. A cancellation or the node closing during the wait fails it the same way the
     * request would have failed before starting. Exactly one of the four outcomes runs ({@link Predicates#once}); not
     * {@code notifyOnce}, because the ready outcome continues the request rather than completing the listener.
     */
    private void waitUntilReady(
        DataNodeRequest request,
        CancellableTask task,
        ActionListener<DataNodeComputeResponse> listener,
        ClusterState observed,
        Predicate<ClusterState> ready,
        String why,
        ReadyDeadline deadline,
        Consumer<ReadyDeadline> retry
    ) {
        final TimeValue timeout = deadline.remaining();
        final ActionListener<DataNodeComputeResponse> retryListener = listener.delegateResponse(
            (l, e) -> failWithoutStarting(request, l, e)
        );
        if (timeout.millis() <= 0) {
            // A spent budget (or a setting of 0) is not consulted by the observer, which times out before sampling the
            // state. The state may have arrived since the decision was made: a refusal computed on an older sample must
            // not fail a request the current state can serve.
            if (ready.test(clusterService.state())) {
                searchExecutor.execute(ActionRunnable.wrap(retryListener, l -> retry.accept(deadline)));
            } else {
                failWithoutStarting(request, listener, workerNotReady("waited [" + deadline.total + "]"));
            }
            return;
        }
        LOGGER.debug(
            "waiting up to [{}] for the cluster state before running [{}] external splits on [{}], session [{}]: {}",
            timeout,
            request.externalSplits().size(),
            transportService.getLocalNode().getName(),
            request.sessionId(),
            why
        );
        final ClusterStateObserver observer = new ClusterStateObserver(
            observed,
            clusterService,
            timeout,
            OBSERVER_LOGGER,
            threadPool.getThreadContext()
        );
        final BooleanSupplier first = Predicates.once();
        final Runnable onTimeout = () -> {
            if (first.getAsBoolean()) {
                failWithoutStarting(request, listener, workerNotReady("waited [" + deadline.total + "]"));
            }
        };
        try {
            // The observer registers its listener, and schedules its own timeout, from a task on the cluster applier
            // thread: the very thread that is busy on a node that lags. A bound that cannot fire while that thread is busy
            // is no bound, so the timeout is also scheduled here, off the applier. Whichever of the two fires first wins;
            // the observer's own timeout is kept so it unregisters its listener.
            final Scheduler.Cancellable timeoutGuard = threadPool.schedule(onTimeout, timeout, threadPool.generic());
            task.addListener(() -> {
                if (first.getAsBoolean()) {
                    timeoutGuard.cancel();
                    failWithoutStarting(request, listener, new TaskCancelledException(task.getReasonCancelled()));
                }
            });
            observer.waitForNextChange(new ClusterStateObserver.Listener() {
                @Override
                public void onNewClusterState(ClusterState state) {
                    if (first.getAsBoolean()) {
                        timeoutGuard.cancel();
                        // wrap, not run: the continuation answers the listener itself, run would answer it again with null.
                        searchExecutor.execute(ActionRunnable.wrap(retryListener, l -> retry.accept(deadline)));
                    }
                }

                @Override
                public void onClusterServiceClose() {
                    if (first.getAsBoolean()) {
                        timeoutGuard.cancel();
                        failWithoutStarting(request, listener, new NodeClosedException(clusterService.localNode()));
                    }
                }

                @Override
                public void onTimeout(TimeValue elapsed) {
                    onTimeout.run();
                }
            }, state -> task.isCancelled() || ready.test(state));
        } catch (Exception e) {
            // A node shutting down rejects the scheduling; at the authorizer site a throw would otherwise escape its
            // listener without answering the channel.
            if (first.getAsBoolean()) {
                failWithoutStarting(request, listener, e);
            }
        }
    }

    /** The retryable refusal of a worker that has not applied the cluster state the query was planned from. */
    static ExternalUnavailableException workerNotReady(String detail) {
        return new ExternalUnavailableException(ExternalException.Condition.WORKER_NOT_READY, detail, "");
    }

    /**
     * Whether a dataset refusal was decided on a state older than the one the coordinator planned from, in which case the
     * dataset may be registered in a state this node has not applied yet and the refusal must not be surfaced as is.
     * Consulted only on such a refusal, so an unrelated one-state lag costs nothing. Compares the <em>applied</em> state:
     * applied versions never go backwards on a node, unlike accepted ones across terms. A version of {@code 0} is an old
     * coordinator that sent none; a fresh node's initial state is version 0 too, so it is never "at or above".
     * <p>
     * A refusal is any {@link ElasticsearchStatusException} with status 400 out of the authorizer or the rebind: that is
     * the type and status both raise their binding refusals with ({@link DatasetConfigResolver#notRegistered}, a changed
     * definition, a split outside the resource) and neither raises anything else of that type (a block, a timeout, a
     * cancellation or a rejection come as their own types). A 400 that is not a binding refusal, on a node that is behind,
     * costs one wait, after which the same 400 is reported.
     */
    static boolean isDatasetRefusalWhileBehind(Exception failure, DataNodeRequest request, ClusterState applied) {
        return request.requiredClusterStateVersion() > 0
            && applied.version() < request.requiredClusterStateVersion()
            && failure instanceof ElasticsearchStatusException statusException
            && statusException.status() == RestStatus.BAD_REQUEST;
    }

    /**
     * Diagnoses an old coordinator placing external scan work on an index node during a rolling
     * upgrade. Deliberately does not reject: rejecting without reassignment would fail the query
     * or return partial results, and rolling-upgrade tests run with assertions enabled.
     * A coordinator's own self-assignment is suppressed so it does not duplicate the coordinator warning.
     */
    static void warnIfRemoteIndexWorker(DiscoveryNode localNode, String parentNodeId) {
        if (localNode.hasRole(DiscoveryNodeRole.INDEX_ROLE.roleName()) == false) {
            return;
        }
        // An unset parent task carries the empty node id of TaskId.EMPTY_TASK_ID, which names no coordinator
        // and so cannot be attributed to an old one.
        if (parentNodeId.isEmpty() || parentNodeId.equals(localNode.getId())) {
            return;
        }
        LOGGER.warn(
            "index node [{}] received external ES|QL scan work from coordinator [{}]; expected only during a mixed-version transition",
            localNode.getId(),
            parentNodeId
        );
    }

    private void handleExternalSourceRequest(
        DataNodeRequest request,
        CancellableTask task,
        ActionListener<DataNodeComputeResponse> listener,
        PlanTimeProfile planTimeProfile,
        @Nullable ReadyDeadline deadline
    ) {
        warnIfRemoteIndexWorker(clusterService.localNode(), task.getParentTaskId().getNodeId());
        // Federation gate for the whole external request, not just the operators it ends up building. The backstop in
        // LocalExecutionPlanner.planExternalSource only fires for a plan that still contains an ExternalSourceExec, and
        // localPlan() below can consume it: PushStatsToExternalSource answers an ungrouped COUNT/MIN/MAX from the split
        // stats the coordinator discovered and leaves a LocalSourceExec behind. Refusing on entry means a node without
        // federation serves no external data whatever the aggregate shape.
        if (federationAvailable == false) {
            failWithoutStarting(request, listener, Federation.notAvailableException());
            return;
        }
        if (request.plan() instanceof ExchangeSinkExec == false) {
            failWithoutStarting(
                request,
                listener,
                new IllegalStateException("expected exchange sink for external compute; got " + request.plan())
            );
            return;
        }
        final String sessionId = request.sessionId();
        final ExchangeSinkHandler externalSink = sinkToRun(sessionId, request.pragmas().exchangeBufferSize(), listener);
        if (externalSink == null) {
            return;
        }
        // Cancellation during local planning has to drop the sink the coordinator already opened. Registered
        // before localPlan so a cancel in that window does not wait for the inactive-sink reaper.
        task.addListener(() -> exchangeService.finishSinkHandler(sessionId, new TaskCancelledException(task.getReasonCancelled())));
        planAndRunExternal(request, task, listener, planTimeProfile, externalSink, deadline);
    }

    /**
     * The part of {@link #handleExternalSourceRequest} after the sink is resolved and the cancellation listener registered:
     * local planning, which rebinds the plan's datasets to this node's definitions, and the compute. Re-entered by itself
     * when the rebind refused a dataset while this node was behind the coordinator's cluster state; by then a newer state
     * has been applied.
     */
    private void planAndRunExternal(
        DataNodeRequest request,
        CancellableTask task,
        ActionListener<DataNodeComputeResponse> listener,
        PlanTimeProfile planTimeProfile,
        ExchangeSinkHandler externalSink,
        @Nullable ReadyDeadline deadline
    ) {
        ExchangeSinkExec sinkExec = (ExchangeSinkExec) request.plan();
        Configuration configuration = request.configuration();
        final String sessionId = request.sessionId();
        EsqlFlags flags = computeService.createFlags();
        PlannerSettings plannerSettings = computeService.plannerSettings().get();
        if (task.isCancelled()) {
            listener.onFailure(new TaskCancelledException(task.getReasonCancelled()));
            return;
        }

        // Run localPlan() to expand FragmentExec(ExternalRelation) -> ExternalSourceExec
        // This runs LocalLogicalPlanOptimizer, LocalMapper, and LocalPhysicalPlanOptimizer
        // (including filter pushdown via FormatReader.filterPushdownSupport())
        // Splits are injected before physical optimization so rules like PushStatsToExternalSource see them, and
        // every external source is rebound to this node's own dataset definition (DatasetConfigResolver): the plan
        // came over the wire and does not get to choose what is read or with which credentials.
        // Kept outside the ComputeListener below: a throw before any acquire, followed by close(), would
        // complete the request successfully and leave the sink registered when sourcesFinished was never sent.
        // One state object serves the rebind and, on a refusal, the version comparison: a second sample could be newer
        // and call a refusal computed on the older state "not lag".
        final ClusterState state = clusterService.state();
        final PhysicalPlan planWithSplits;
        try {
            planWithSplits = PlannerUtils.localPlan(
                plannerSettings,
                flags,
                configuration,
                configuration.newFoldContext(),
                sinkExec,
                SearchStats.EMPTY,
                computeService.formatReaderRegistry(),
                request.externalSplits(),
                planTimeProfile,
                DatasetConfigResolver.forProduction(projectResolver.getProjectMetadata(state))
            );
        } catch (Exception e) {
            if (isDatasetRefusalWhileBehind(e, request, state)) {
                // A definition changed between the coordinator's planning and this node's state, or a dataset the
                // authorizer let through is gone from this node's older state. Not the WARN below: under query load every
                // request of the second a node lags would log a stack trace for a condition that resolves itself.
                LOGGER.debug("external source plan refused on a cluster state older than the coordinator's, session [{}]", sessionId, e);
                notReady(
                    request,
                    task,
                    listener,
                    state,
                    s -> s.version() >= request.requiredClusterStateVersion(),
                    "behind the cluster state the query was planned from",
                    deadline,
                    d -> planAndRunExternal(request, task, listener, planTimeProfile, externalSink, d)
                );
                return;
            }
            LOGGER.warn(
                "failed to plan external source compute on data node [{}], session [{}]",
                transportService.getLocalNode().getName(),
                sessionId,
                e
            );
            failWithoutStarting(request, listener, e);
            return;
        }
        if (task.isCancelled()) {
            listener.onFailure(new TaskCancelledException(task.getReasonCancelled()));
            return;
        }

        final ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
        try (
            ComputeListener computeListener = new ComputeListener(
                computeService.cancelQueryOnFailure(task),
                listener.map(profiles -> new DataNodeComputeResponse(profiles, Map.of())),
                // Called just before the failure is delivered, on the thread that delivers it: the header is sent with that response.
                usage -> FailedComputeUsageHeader.write(threadContext, usage)
            )
        ) {
            var parentListener = computeListener.acquireAvoid();
            final ComputeCompletionListener driverCompletionListener = ComputeCompletionListener.notifyOnce(
                computeListener.acquireCompute()
            );
            try {
                String internalSessionId = sessionId + "[n]";
                var computeContext = new ComputeContext(
                    internalSessionId,
                    queryId(request, task),
                    ComputeService.DATA_DESCRIPTION,
                    request.clusterAlias(),
                    flags,
                    EmptyIndexedByShardId.instance(),
                    configuration,
                    configuration.newFoldContext(),
                    null,
                    () -> externalSink.createExchangeSink(() -> {}),
                    false,
                    ComputeService.datasetLoad(projectResolver.getProjectId(), sinkExec)
                );
                computeService.runCompute(
                    task,
                    computeContext,
                    planWithSplits,
                    plannerSettings,
                    LocalPhysicalOptimization.DISABLED,
                    planTimeProfile,
                    new ComputeCompletionListener() {
                        @Override
                        public void onResponse(DriverCompletionInfo resp) {
                            try {
                                // don't return until all pages are fetched
                                externalSink.addCompletionListener(ActionListener.running(() -> {
                                    exchangeService.finishSinkHandler(sessionId, null);
                                    driverCompletionListener.onResponse(resp);
                                }));
                            } catch (Exception e) {
                                onFailure(e, DriverCompletionInfo.EMPTY);
                            }
                        }

                        @Override
                        public void onFailure(Exception e, DriverCompletionInfo usage) {
                            LOGGER.warn(
                                "external source compute failed on data node [{}] with {} splits, session [{}]",
                                transportService.getLocalNode().getName(),
                                request.externalSplits().size(),
                                sessionId,
                                e
                            );
                            exchangeService.finishSinkHandler(sessionId, e);
                            driverCompletionListener.onFailure(e, usage);
                        }
                    }
                );
                parentListener.onResponse(null);
            } catch (Exception e) {
                LOGGER.warn(
                    "failed to start external source compute on data node [{}], session [{}]",
                    transportService.getLocalNode().getName(),
                    sessionId,
                    e
                );
                exchangeService.finishSinkHandler(sessionId, e);
                driverCompletionListener.onFailure(e);
                parentListener.onFailure(e);
            }
        }
    }

    static boolean supportShardLevelRetryFailure(TransportVersion transportVersion) {
        return transportVersion.supports(ESQL_RETRY_ON_SHARD_LEVEL_FAILURE);
    }
}
