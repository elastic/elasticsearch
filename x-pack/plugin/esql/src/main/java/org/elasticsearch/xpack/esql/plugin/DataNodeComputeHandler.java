/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.search.SearchType;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.RefCountingRunnable;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.DocOrigin;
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
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.search.SearchContextMissingException;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ReaderContext;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterPortSettings;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.datasources.DynamicSplitSourceRef;
import org.elasticsearch.xpack.esql.datasources.ExternalSliceQueue;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.elasticsearch.xpack.esql.datasources.ReceivedExternalPlans;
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
import org.elasticsearch.xpack.esql.planner.ExternalReadEstimate;
import org.elasticsearch.xpack.esql.planner.FetchOperatorProvider;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner;
import org.elasticsearch.xpack.esql.planner.PlanConcurrencyCalculator;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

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
    private final ReplicaSelectionStats replicaSelectionStats;
    /**
     * Resolved once: {@link Federation#FEDERATION_ENABLED} is node scoped and takes effect only after a restart, so
     * every external request on this node gets the same answer.
     */
    private final boolean federationAvailable;
    /** {@link ExternalSourceSettings#WORKER_READY_TIMEOUT}, tracked live; see {@link #awaitFirstClusterState}. */
    private final AtomicReference<TimeValue> workerReadyTimeout = new AtomicReference<>();
    private final AtomicReference<TimeValue> shardRoutingWaitTimeout = new AtomicReference<>();
    private final AtomicBoolean dataNodeAdmissionEnabled = new AtomicBoolean();
    private final AtomicReference<TimeValue> dataNodeAdmissionTimeout = new AtomicReference<>();
    private final ShardResolutionMetrics shardResolutionMetrics;

    DataNodeComputeHandler(
        ComputeService computeService,
        ClusterService clusterService,
        ProjectResolver projectResolver,
        SearchService searchService,
        TransportService transportService,
        ExchangeService exchangeService,
        Executor searchExecutor,
        ReplicaSelectionStats replicaSelectionStats
    ) {
        this.computeService = computeService;
        this.clusterService = clusterService;
        this.projectResolver = projectResolver;
        this.searchService = searchService;
        this.transportService = transportService;
        this.exchangeService = exchangeService;
        this.searchExecutor = searchExecutor;
        this.threadPool = transportService.getThreadPool();
        this.replicaSelectionStats = replicaSelectionStats;
        this.shardResolutionMetrics = new ShardResolutionMetrics(transportService.getTelemetryProvider().getMeterRegistry());
        this.federationAvailable = Federation.isAvailable(clusterService.getSettings());
        // Seeded from the node settings when federation is unregistered (the key is unknown to ClusterSettings then) and
        // watched otherwise, like the other dynamic external-source settings in EsqlPlugin.
        clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(ExternalSourceSettings.WORKER_READY_TIMEOUT, workerReadyTimeout::set);
        clusterService.getClusterSettings().initializeAndWatch(EsqlPlugin.SHARD_ROUTING_WAIT_TIMEOUT, shardRoutingWaitTimeout::set);
        clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(ExternalSourceSettings.ADMISSION_DATA_NODE_ENABLED, dataNodeAdmissionEnabled::set);
        clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(ExternalSourceSettings.ADMISSION_DATA_NODE_TIMEOUT, dataNodeAdmissionTimeout::set);
        transportService.registerRequestHandler(ComputeService.DATA_ACTION_NAME, searchExecutor, DataNodeRequest::new, this);
    }

    /**
     * The reader {@code readerId} if this node holds it, or {@code null} if it has to reopen it.
     */
    @Nullable
    private ReaderContext heldReader(ShardSearchContextId readerId, ShardSearchRequest request) {
        try {
            return searchService.findReaderContext(readerId, request, request.shardId());
        } catch (SearchContextMissingException e) {
            return null;
        }
    }

    /**
     * The request for a shard's reader in the query's snapshot.
     */
    private static ShardSearchRequest snapshotShardRequest(
        DataNodeRequest.Shard shard,
        AliasFilter aliasFilter,
        String clusterAlias,
        Configuration configuration
    ) {
        return new ShardSearchRequest(
            OriginalIndices.NONE,
            shard.shardId(),
            -1,
            -1,
            SearchType.QUERY_THEN_FETCH,
            null,
            null,
            aliasFilter,
            1.0f,
            true,
            null,
            configuration.absoluteStartedTimeInMillis(),
            clusterAlias,
            shard.readerId(),
            null,
            SequenceNumbers.UNASSIGNED_SEQ_NO,
            SearchService.NO_TIMEOUT,
            false,
            shard.splitShardCountSummary(),
            null,
            true
        );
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
        // Non-null when the query reads a snapshot: the readers it holds on this cluster
        @Nullable SnapshotReaders snapshot,
        Runnable runOnTaskFailure,
        Consumer<DriverCompletionInfo> onFailureUsage,
        ActionListener<ComputeResponse> outListener
    ) {
        assert snapshot == null || fetchContexts == null
            : "the fetch phase reads the readers of the query's snapshot, not contexts of its own";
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
            snapshot,
            clusterAlias,
            configuration.allowPartialResults(),
            maxConcurrentNodesPerCluster == null ? -1 : maxConcurrentNodesPerCluster,
            configuration.pragmas().unavailableShardResolutionAttempts(),
            shardRoutingWaitTimeout.get(),
            shardResolutionMetrics,
            replicaSelectionStats
        ) {
            @Override
            boolean isQueryFinished() {
                // A query whose inputs were stopped is winding down: it takes what the nodes that run it finish with, and no more
                return exchangeSource.isFinished() || exchangeSource.inputsStopped();
            }

            @Override
            void addQueryFinishedListener(ActionListener<Void> listener) {
                ActionListener<Void> once = ActionListener.notifyOnce(listener);
                exchangeSource.addCompletionListener(once);
                exchangeSource.addInputsStoppedListener(once);
            }

            @Override
            protected void sendRequest(
                DiscoveryNode node,
                List<DataNodeRequest.Shard> shards,
                Map<Index, AliasFilter> aliasFilters,
                NodeListener nodeListener
            ) {
                if (exchangeSource.isFinished() || exchangeSource.inputsStopped()) {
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
                // A node that is shutting down may refuse the open, and this sender then retries the shards elsewhere.
                ExchangeService.openExchange(
                    transportService,
                    connection,
                    childSessionId,
                    queryPragmas.exchangeBufferSize(),
                    ExchangeService.OpenKind.SHARD_BOUND,
                    searchExecutor,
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
                                readerContextKeepAlive,
                                null
                            );
                            ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
                            final var sinkPart = computeService.remoteSinkPart(computeService.queryId(parentTask), groupTask);
                            final var remoteSink = computeService.newRemoteSink(groupTask, childSessionId, connection, sinkPart);
                            final ActionListener<DataNodeComputeResponse> dataNodeListener = ComputeService.finishRemoteSinkIfNotSent(
                                remoteSink,
                                computeListener.acquireCompute().map(r -> {
                                    nodeResponseRef.set(r);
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
                                        reportingFailedPeakMemory(threadContext, nodeListener, dataNodeListener),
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
        TransportVersion plannedFor,
        ExchangeSourceHandler exchangeSource,
        Runnable runOnTaskFailure,
        ComputeListener parentComputeListener,
        @Nullable DynamicSplitSourceRef dynamicSplitSourceRef,
        @Nullable Releasable initialSplitsReservation
    ) {
        final var keepAlive = new ExchangeSourceLinkKeepAlive(exchangeSource);
        final Releasable releaseReservationOnce = initialSplitsReservation == null
            ? null
            : Releasables.releaseOnce(() -> Releasables.closeExpectNoException(initialSplitsReservation));
        final RefCountingRunnable initialSplitsHold = releaseReservationOnce == null
            ? null
            : new RefCountingRunnable(releaseReservationOnce::close);
        try {
            if (releaseReservationOnce != null) {
                // Release promptly on task cancellation or exchange teardown even if a parked openExchange has not responded.
                parentTask.addListener(() -> Releasables.closeExpectNoException(releaseReservationOnce));
                exchangeSource.addCompletionListener(
                    ActionListener.running(() -> Releasables.closeExpectNoException(releaseReservationOnce))
                );
            }
            ExternalDispatchResolution beforeReassign = resolveExternalAssignments(
                distributionPlan.nodeAssignments(),
                nodeId -> clusterService.state().nodes().get(nodeId),
                transportService::getConnection
            );
            boolean dynamicSplitSource = dynamicSplitSourceRef != null;
            ExternalDispatchResolution initialResolution = reassignUnreachableSplits(
                beforeReassign,
                ComputeService.hasListingContinuation(dataNodePlan),
                dynamicSplitSource
            );
            if (dynamicSplitSource
                && initialResolution.resolved().isEmpty()
                && initialResolution.unresolved().isEmpty()
                && distributionPlan.nodeAssignments().isEmpty() == false) {
                String missingNodeId = distributionPlan.nodeAssignments().keySet().iterator().next();
                initialResolution = new ExternalDispatchResolution(
                    List.of(),
                    List.of(
                        new ExternalDispatchResolution.UnresolvedExternalNode(
                            missingNodeId,
                            List.of(),
                            new IllegalStateException(
                                "node [" + missingNodeId + "] assigned dynamic external split pull unavailable at dispatch"
                            )
                        )
                    )
                );
            }
            final ExternalDispatchResolution resolution = initialResolution;
            if (resolution.resolved().isEmpty() && resolution.unresolved().isEmpty()) {
                parentComputeListener.acquireCompute().onResponse(DriverCompletionInfo.EMPTY);
                return;
            }
            if (resolution.resolved().isEmpty()) {
                LOGGER.debug(
                    () -> Strings.format(
                        "no worker reachable at dispatch: the splits of [%s] unreachable nodes wait for one: [%s]",
                        resolution.unresolved().size(),
                        unresolvedNodeSummary(resolution.unresolved())
                    )
                );
            } else if (beforeReassign.unresolved().isEmpty() == false) {
                LOGGER.debug(
                    () -> Strings.format(
                        "reassigned external splits from [%s] unreachable nodes onto [%s] reachable nodes: [%s]",
                        beforeReassign.unresolved().size(),
                        resolution.resolved().size(),
                        unresolvedNodeSummary(beforeReassign.unresolved())
                    )
                );
            }

            final ExternalDispatch dispatch = new ExternalDispatch(
                sessionId,
                parentTask,
                configuration,
                dataNodePlan,
                writesInto(dataNodePlan),
                // The version the splits were planned under. A current worker executes the carried read without it; an older
                // worker still rebinds the dataset from its own state and uses it to tell lag from a missing dataset.
                clusterService.state().version(),
                // Carried from planning, not read again: an older node that joined since lowers the cluster's minimum
                plannedFor,
                exchangeSource,
                ConcurrentCollections.newConcurrentSet(),
                dynamicSplitSource == false
                    && assignedToLocalNodeAlone(distributionPlan.nodeAssignments(), transportService.getLocalNode().getId()),
                dynamicSplitSourceRef
            );
            final List<ExternalWalkSeed> seeds = externalWalkSeeds(resolution);
            for (int i = 0; i < seeds.size(); i++) {
                ExternalWalkSeed seed = seeds.get(i);
                keepAlive.track();
                // Retain the first-page breaker reservation while any walk still holds initial splits not yet handed to a worker.
                final Releasable walkInitialSplitsHold = initialSplitsHold == null || seed.splits().isEmpty()
                    ? null
                    : Releasables.releaseOnce(initialSplitsHold.acquire());
                final ActionListener<Void> walkDone;
                try {
                    walkDone = ActionListener.notifyOnce(ActionListener.runAfter(parentComputeListener.acquireAvoid(), () -> {
                        try {
                            Releasables.closeExpectNoException(walkInitialSplitsHold);
                        } finally {
                            keepAlive.done();
                        }
                    }));
                } catch (Throwable t) {
                    try {
                        Releasables.closeWhileHandlingException(walkInitialSplitsHold);
                    } finally {
                        keepAlive.done();
                    }
                    throw t;
                }
                try {
                    startExternalWalk(dispatch, i, seed, runOnTaskFailure, parentComputeListener, walkDone, walkInitialSplitsHold);
                } catch (Exception e) {
                    walkDone.onFailure(e);
                } catch (Throwable t) {
                    try {
                        walkDone.onFailure(new RuntimeException(t));
                    } finally {
                        Releasables.closeWhileHandlingException(walkInitialSplitsHold);
                    }
                    throw t;
                }
            }
        } finally {
            try {
                Releasables.close(initialSplitsHold);
            } finally {
                keepAlive.done();
            }
        }
    }

    /**
     * Registers the group task of one walk, before its first open, and starts the walk. The inner listener, the profile slot and
     * the unregistration of the group task are acquired here, while {@code parentComputeListener} is open, and released by the
     * walk's one completion.
     */
    private void startExternalWalk(
        ExternalDispatch dispatch,
        int index,
        ExternalWalkSeed seed,
        Runnable runOnTaskFailure,
        ComputeListener parentComputeListener,
        ActionListener<Void> walkDone,
        @Nullable Releasable initialSplitsHold
    ) {
        // The node the splits currently run on, for the group task's description: empty until a worker is chosen.
        final AtomicReference<DiscoveryNode> currentNode = new AtomicReference<>();
        ActionListener<Void> l = walkDone;
        final Runnable onGroupFailure;
        final CancellableTask groupTask;
        if (dispatch.configuration().allowPartialResults()) {
            final int splitCount = seed.splits().size();
            try {
                groupTask = computeService.createGroupTask(
                    dispatch.parentTask(),
                    () -> "compute group: external data-node ["
                        + Optional.ofNullable(currentNode.get()).map(DiscoveryNode::getName).orElse("unassigned")
                        + "], splits ["
                        + splitCount
                        + "]"
                );
            } catch (TaskCancelledException e) {
                l.onFailure(e);
                return;
            }
            onGroupFailure = computeService.cancelQueryOnFailure(groupTask);
            l = ActionListener.runAfter(l, () -> transportService.getTaskManager().unregister(groupTask));
        } else {
            groupTask = dispatch.parentTask();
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
            new ExternalSplitWalk(dispatch, index, seed, groupTask, computeListener, currentNode, initialSplitsHold).start();
        }
    }

    /**
     * Target worker in an {@link ExternalWorkerRoute}, carrying only node identity and transport
     * connection so route entries never retain any walk's {@link ExternalSplit} payloads.
     */
    record ExternalWorkerTarget(DiscoveryNode node, Transport.Connection connection) {}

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
     * Reassigns splits of unresolved workers round-robin onto resolved workers. Empty resolved
     * entries are dropped unless {@code dynamicSplitSource} is true (each live worker still
     * pulls from the coordinator broker) or {@code pagedListing} is true and dropping would
     * leave no resolved workers for a 0-split page-1 continuation.
     */
    static ExternalDispatchResolution reassignUnreachableSplits(
        ExternalDispatchResolution resolution,
        boolean pagedListing,
        boolean dynamicSplitSource
    ) {
        if (resolution.resolved().isEmpty()) {
            return resolution;
        }
        final ExternalDispatchResolution reassigned;
        if (resolution.unresolved().isEmpty()) {
            reassigned = resolution;
        } else {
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
            List<ExternalDispatchResolution.ResolvedExternalNode> updated = new ArrayList<>(resolution.resolved().size());
            for (int i = 0; i < resolution.resolved().size(); i++) {
                ExternalDispatchResolution.ResolvedExternalNode original = resolution.resolved().get(i);
                updated.add(
                    new ExternalDispatchResolution.ResolvedExternalNode(
                        original.node(),
                        original.connection(),
                        List.copyOf(expanded.get(i))
                    )
                );
            }
            reassigned = new ExternalDispatchResolution(List.copyOf(updated), List.of());
        }
        if (dynamicSplitSource) {
            return reassigned;
        }
        ExternalDispatchResolution pruned = withoutEmptyResolved(reassigned);
        if (pagedListing && pruned.resolved().isEmpty() && resolution.resolved().isEmpty() == false) {
            return resolution;
        }
        return pruned;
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
     * The splits of one walk and where it starts. With workers resolved at dispatch there is one walk per worker, whose route
     * starts on it and goes on through the others in resolved order. With none, there is one walk per unresolved assignment, with an
     * empty route and that assignment's failure, so that each takes the workers the cluster gains and keeps the grouping the strategy
     * chose.
     *
     * @param workers the workers resolved at dispatch, one list shared by the seeds of the dispatch
     * @param first   the position in {@code workers} of the worker this walk starts on
     */
    record ExternalWalkSeed(List<ExternalSplit> splits, List<ExternalWorkerTarget> workers, int first, @Nullable Exception cause) {}

    static List<ExternalWalkSeed> externalWalkSeeds(ExternalDispatchResolution resolution) {
        final List<ExternalDispatchResolution.ResolvedExternalNode> resolved = resolution.resolved();
        final List<ExternalWalkSeed> seeds = new ArrayList<>();
        if (resolved.isEmpty()) {
            for (ExternalDispatchResolution.UnresolvedExternalNode unresolved : resolution.unresolved()) {
                seeds.add(new ExternalWalkSeed(unresolved.splits(), List.of(), 0, unresolved.error()));
            }
            return seeds;
        }
        final List<ExternalWorkerTarget> workers = resolved.stream()
            .map(node -> new ExternalWorkerTarget(node.node(), node.connection()))
            .toList();
        for (int i = 0; i < resolved.size(); i++) {
            // "Next after", not "first other": the distribution strategies offset concurrent leaves (UNION, FORK) so they do not all
            // start on the first node, and one leaving node must not undo that by sending every leaf's splits to the same worker.
            seeds.add(new ExternalWalkSeed(resolved.get(i).splits(), workers, i, null));
        }
        return seeds;
    }

    /**
     * Whether the non-empty assignments of a dispatch are all on {@code localNodeId}: a scan placed on the coordinator, which a walk
     * never moves elsewhere. A strategy can list a node with no splits, so the empty assignments do not count.
     */
    static boolean assignedToLocalNodeAlone(Map<String, List<ExternalSplit>> nodeAssignments, String localNodeId) {
        for (Map.Entry<String, List<ExternalSplit>> assignment : nodeAssignments.entrySet()) {
            if (assignment.getValue().isEmpty() == false && assignment.getKey().equals(localNodeId) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * The workers one walk tries, in order, and how far it got. It starts as the workers of its {@link ExternalWalkSeed} and is
     * extended from the cluster state when it runs out. A node is in a route once: nodes are told apart by ephemeral id, so a node
     * restarted under its id is a new node, and a walk that extends its route only with nodes it has not had ends.
     *
     * <p>The workers of the seed are read in place, from the walk's own start on and wrapping around: the walks of a dispatch share
     * that list, and a walk that never runs out of it allocates nothing per worker.
     */
    static final class ExternalWorkerRoute {
        private List<ExternalWorkerTarget> initial;
        private final int first;
        /** The workers that extensions added, after those of {@link #initial}. */
        private final List<ExternalWorkerTarget> added = new ArrayList<>(0);
        /** The ephemeral ids of every worker of the route, made by the first extension. */
        @Nullable
        private Set<String> had;
        private int cursor;

        /**
         * @param initial distinct workers, not copied
         * @param first   the position in {@code initial} the route starts at
         */
        ExternalWorkerRoute(List<ExternalWorkerTarget> initial, int first) {
            this.initial = initial;
            this.first = first;
        }

        private ExternalWorkerTarget get(int i) {
            return i < initial.size() ? initial.get((first + i) % initial.size()) : added.get(i - initial.size());
        }

        /** Takes the next worker that has not refused an open, or returns {@code null} at the end of the route. */
        @Nullable
        ExternalWorkerTarget next(Set<String> refusers) {
            while (cursor < size()) {
                final ExternalWorkerTarget worker = get(cursor++);
                if (refusers.contains(worker.node().getEphemeralId()) == false) {
                    return worker;
                }
            }
            return null;
        }

        boolean hasNext(Set<String> refusers) {
            for (int i = cursor; i < size(); i++) {
                if (refusers.contains(get(i).node().getEphemeralId()) == false) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Appends the {@code candidates} the route has not had, in node-id order rotated by {@code rotation}, so that concurrent walks
         * do not all go to the same node. Left out are the refusers, a node whose connection cannot be looked up, which a later
         * extension tries again, and one whose connection is below {@code minTransportVersion}, the version the splits were shaped
         * for. Returns how many were added.
         */
        int extend(
            Collection<DiscoveryNode> candidates,
            ExternalNodeConnectionLookup connections,
            TransportVersion minTransportVersion,
            Set<String> refusers,
            int rotation
        ) {
            if (had == null) {
                had = new HashSet<>();
                for (ExternalWorkerTarget worker : initial) {
                    had.add(worker.node().getEphemeralId());
                }
            }
            final List<DiscoveryNode> sorted = new ArrayList<>(candidates);
            sorted.sort(Comparator.comparing(DiscoveryNode::getId));
            final int before = added.size();
            for (int i = 0; i < sorted.size(); i++) {
                final DiscoveryNode node = sorted.get((rotation + i) % sorted.size());
                if (had.contains(node.getEphemeralId()) || refusers.contains(node.getEphemeralId())) {
                    continue;
                }
                final Transport.Connection connection;
                try {
                    connection = connections.get(node);
                } catch (Exception e) {
                    LOGGER.debug(() -> Strings.format("not routing external splits to [%s]: no connection", node.getName()), e);
                    continue;
                }
                if (connection.getTransportVersion().compareTo(minTransportVersion) < 0) {
                    continue;
                }
                had.add(node.getEphemeralId());
                added.add(new ExternalWorkerTarget(node, connection));
            }
            return added.size() - before;
        }

        int size() {
            return initial.size() + added.size();
        }

        void clearInitial() {
            initial = List.of();
        }

        List<ExternalWorkerTarget> initialForTest() {
            return initial;
        }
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
     * Takes the usage of a failed data node request off the thread context, where its response header put it, so that it never
     * reaches the client, and reports its peak memory to {@code nodeListener} before {@code listener} fails.
     */
    static <T> ActionListener<T> reportingFailedPeakMemory(
        ThreadContext threadContext,
        DataNodeRequestSender.NodeListener nodeListener,
        ActionListener<T> listener
    ) {
        return listener.delegateResponse((l, e) -> {
            try {
                nodeListener.onFailedPeakMemory(FailedComputeUsageHeader.take(threadContext).peakMemoryBytes());
            } finally {
                l.onFailure(e);
            }
        });
    }

    /** What the id of the session that a data node runs its drivers in adds to the id of the exchange that they fill. */
    private static final String INTERNAL_SESSION_SUFFIX = "[n]";

    /** The id of the exchange that the drivers of {@code sessionId} fill on a data node, which is what its coordinator knows it by. */
    static String exchangeIdOf(String sessionId) {
        return sessionId.endsWith(INTERNAL_SESSION_SUFFIX)
            ? sessionId.substring(0, sessionId.length() - INTERNAL_SESSION_SUFFIX.length())
            : sessionId;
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
            public void stopInputs(ActionListener<Boolean> listener) {
                remoteSink.stopInputs(listener);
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
     * Whether the walk should send this worker's splits to another worker. Pages already fetched from this walk cannot be replayed,
     * and a worker that was sent an INTO may have written rows, so either is terminal. Before the data node request was sent the only
     * failure is the open's, read as the transport delivered it: the walk moves on when the worker could not be reached or refused
     * the open because it shuts down, see {@link DataNodeRequestSender#classifyNodeFailure}. Afterwards the walk moves on when the
     * worker left or disconnected.
     */
    static boolean shouldRerouteExternalWorker(Exception failure, long pagesFetched, boolean writesInto, boolean requestSent) {
        if (mayHaveReceivedData(pagesFetched, writesInto, requestSent)) {
            return false;
        }
        return requestSent
            ? isRetryableExternalWorkerFailure(failure)
            : DataNodeRequestSender.classifyNodeFailure(failure) != DataNodeRequestSender.NodeFailure.OTHER;
    }

    /**
     * What a walk fails with when its wait for a worker failed with {@code e}, given {@code cause}, the failure that made it move
     * on. The bound running out names the splits; this node stopping gives the failure the walk had; a cancellation stays a
     * cancellation.
     */
    static Exception externalWaitFailure(Exception e, @Nullable Exception cause, int splits, TimeValue bound) {
        if (e instanceof ExternalUnavailableException unavailable
            && unavailable.condition() == ExternalException.Condition.WORKER_NOT_READY) {
            return externalSplitsNotTaken(splits, bound, cause);
        }
        if (e instanceof NodeClosedException && cause != null) {
            return cause;
        }
        if (cause != null && e != cause) {
            e.addSuppressed(cause);
        }
        return e;
    }

    /**
     * The retryable failure of a walk whose splits no worker took, each of its waits bounded by {@code bound}: a cluster without a
     * worker for a moment is what a client should retry. The failure of the last worker tried, if any, is suppressed on it.
     */
    static ExternalUnavailableException externalSplitsNotTaken(int splits, TimeValue bound, @Nullable Exception last) {
        final ExternalUnavailableException failure = workerNotReady(
            "no worker took [" + splits + "] external splits; waited up to [" + bound + "] for one"
        );
        if (last != null) {
            failure.addSuppressed(last);
        }
        return failure;
    }

    private static DataNodeRequest externalRequest(
        String sessionId,
        TaskId queryId,
        Configuration configuration,
        ExchangeSinkExec dataNodePlan,
        List<ExternalSplit> splits,
        long requiredClusterStateVersion,
        @Nullable DynamicSplitSourceRef dynamicSplitSourceRef,
        boolean sameNodeAsCoordinator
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
            configuration.pragmas().nodeLevelReduction() && sameNodeAsCoordinator == false,
            false,
            sameNodeAsCoordinator && configuration.pragmas().singleNodeOptimizations(),
            splits,
            requiredClusterStateVersion,
            null,
            dynamicSplitSourceRef
        );
    }

    /**
     * What the walks of one dispatch share.
     *
     * @param minTransportVersion the minimum transport version of the cluster when the splits were planned, which they were shaped
     *                            for: a worker below it is not added to a route
     * @param refusers            the ephemeral ids of the workers that refused an open of this dispatch because they shut down, see
     *                            {@link ExchangeService#closeAdmission}: every walk of the dispatch skips them from then on
     * @param localOnly           whether the scan was placed on the coordinator, see {@link #assignedToLocalNodeAlone}: its route
     *                            is never extended
     */
    record ExternalDispatch(
        String sessionId,
        CancellableTask parentTask,
        Configuration configuration,
        ExchangeSinkExec dataNodePlan,
        boolean writesInto,
        long requiredClusterStateVersion,
        TransportVersion minTransportVersion,
        ExchangeSourceHandler exchangeSource,
        Set<String> refusers,
        boolean localOnly,
        @Nullable DynamicSplitSourceRef dynamicSplitSourceRef
    ) {}

    /**
     * The walk one group of external splits takes across workers, from the first open to the one that runs them. Each attempt opens
     * an exchange on the next worker of the {@link ExternalWorkerRoute route}, sends the data node request and adds the remote sink,
     * under the same group task and into the same exchange source. A worker that cannot be reached for the open, or that fails before
     * it streamed a page, hands the splits on. Pages already fetched from this walk cannot be replayed, so a failure after the first
     * page is terminal.
     *
     * <p>When the route runs out the walk ends quietly if the query needs no more results, and fails on a node that is stopping or for
     * a scan placed on the coordinator. Otherwise it extends the route with the ready workers of the current cluster state it has not
     * had, and when there is none waits for one, bounded by {@link ExternalSourceSettings#WORKER_READY_TIMEOUT}, on the query's task:
     * the group task is not cancelled whenever the query is. A wait that runs out fails the walk with
     * {@link #externalSplitsNotTaken}. Each wait either adds a node or fails, and a node is tried once, so the walk ends.
     *
     * <p>Two slots of the inner {@link ComputeListener} are acquired up front, while it is still open: the response slot, completed
     * by whichever attempt answers last, and the walk ref, a spare slot held until then. The listener's refs can be acquired after its
     * try block closes as long as one is outstanding, which is what the walk ref is for: every attempt acquires its own sink slot. The
     * two also hold the {@code ExchangeSourceLinkKeepAlive} (released when the inner listener completes), so the exchange source stays
     * open across the attempts and the waits; without that, a failed worker's empty-finished sink could be the source's last and
     * finish it before the next attempt's sink is added. A disconnected worker fails on both the data-action response and its remote
     * sink; both channels decide the hop here, before any {@link ComputeListener} slot sees the failure, so the group-failure hook
     * does not cancel the query the hop saves. An attempt succeeds only when both channels succeed: a data-action response with pages
     * still unfetched must not end the walk, or a later disconnect could not hop. A hop is decided only after the sink has drained, so
     * a page still queued on {@code searchExecutor} cannot be added after the same splits were sent to the next worker.
     *
     * <p>An exchange is opened with a plain request, not a child of the task. When the query is cancelled between an open's reply and
     * the data node request, the request fails to send if its parent task is banned, and {@link ComputeService#finishRemoteSinkIfNotSent}
     * closes the sink; otherwise the request is sent, and the sink ends through the exchange.
     */
    final class ExternalSplitWalk {
        private final ExternalDispatch dispatch;
        /** The position of the walk in its dispatch, which rotates the workers an extension adds. */
        private final int index;
        private List<ExternalSplit> splits;
        @Nullable
        private final Exception initialCause;
        private final ExternalWorkerRoute route; // guarded by this
        private final CancellableTask groupTask;
        private final ComputeListener computeListener;
        /** The node the splits currently run on, for the group task's description. */
        private final AtomicReference<DiscoveryNode> currentNode;
        @Nullable
        private final Releasable initialSplitsHold;
        private final AtomicLong pagesFetched = new AtomicLong();
        private final ComputeCompletionListener response;
        /** What the attempts that failed did before they failed, as their workers reported it: see {@link FailedComputeUsageHeader}. */
        private final DriverCompletionInfo.AtomicAccumulator failedUsage = new DriverCompletionInfo.AtomicAccumulator();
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
        /** Whether the data node request of the current attempt was sent, see {@link #mayHaveReceivedData}. */
        private AtomicBoolean requestSent = new AtomicBoolean();

        ExternalSplitWalk(
            ExternalDispatch dispatch,
            int index,
            ExternalWalkSeed seed,
            CancellableTask groupTask,
            ComputeListener computeListener,
            AtomicReference<DiscoveryNode> currentNode,
            @Nullable Releasable initialSplitsHold
        ) {
            this.dispatch = dispatch;
            this.index = index;
            this.splits = seed.splits();
            this.initialCause = seed.cause();
            this.route = new ExternalWorkerRoute(seed.workers(), seed.first());
            this.groupTask = groupTask;
            this.computeListener = computeListener;
            this.currentNode = currentNode;
            this.initialSplitsHold = initialSplitsHold;
            // Each completed exactly once, whichever step of whichever attempt ends the walk, and a step that throws after
            // the attempt's response handler was registered must not complete them a second time.
            this.response = ComputeCompletionListener.notifyOnce(computeListener.acquireCompute());
            this.walkRef = ActionListener.notifyOnce(computeListener.acquireAvoid());
        }

        /** Runs attempt 0. A throw fails the walk, as a throw out of a hop does, rather than escape with the slots held. */
        void start() {
            try {
                advance(0, initialCause);
            } catch (Exception e) {
                fail(e);
            } catch (Throwable t) {
                failThrowable(t);
                throw t;
            }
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
                fail(e);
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
                try {
                    if (abandonAttempt(attempt, e)) {
                        slot.onResponse(null);
                    } else {
                        try {
                            fail(e);
                        } finally {
                            slot.onFailure(e);
                        }
                    }
                } catch (Throwable t) {
                    try {
                        failThrowable(t);
                    } finally {
                        slot.onFailure(t instanceof Exception ex ? ex : new RuntimeException(t));
                    }
                    throw t;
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
                advance(attempt + 1, e);
            } catch (Exception hopFailure) {
                hopFailure.addSuppressed(e);
                fail(hopFailure);
            } catch (Throwable t) {
                failThrowable(t);
                throw t;
            }
            return true;
        }

        private synchronized boolean claimHop(int attempt, Exception e) {
            if (ended.get() || claimedAttempt.get() != attempt) {
                return false;
            }
            // Dynamic split sources have no replay ledger: once DataNodeRequest is sent, the worker may
            // have pulled splits from the coordinator broker, so any failure after send is terminal.
            if (shouldRerouteExternalWorker(
                e,
                pagesFetched.get(),
                dispatch.writesInto() || dispatch.dynamicSplitSourceRef() != null,
                requestSent.get()
            ) == false) {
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
            fail(e);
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

        /** Ends the walk without results and without a failure: the query needs no more results. */
        private void endQuietly() {
            synchronized (this) {
                if (ended.compareAndSet(false, true) == false) {
                    return;
                }
            }
            finishSuccess(DriverCompletionInfo.EMPTY);
        }

        private void failThrowable(Throwable t) {
            try {
                releaseInitialSplitsHold(true);
            } finally {
                fail(t instanceof Exception e ? e : new RuntimeException(t));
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
            dropDynamicSeedReferences();
            ended.set(true);
            walkRef.onResponse(null);
        }

        /**
         * Drops coordinator seed split and worker route references on dynamic walks once initial
         * splits have been handed to a worker or the walk ends; static walks keep them for hops.
         */
        private void dropDynamicSeedReferences() {
            if (dispatch.dynamicSplitSourceRef() == null) {
                return;
            }
            synchronized (this) {
                splits = List.of();
                route.clearInitial();
            }
        }

        private void releaseInitialSplitsHold(boolean handlingException) {
            dropDynamicSeedReferences();
            if (handlingException) {
                Releasables.closeWhileHandlingException(initialSplitsHold);
            } else {
                Releasables.closeExpectNoException(initialSplitsHold);
            }
        }

        List<ExternalSplit> splitsForTest() {
            synchronized (this) {
                return splits;
            }
        }

        ExternalWorkerRoute routeForTest() {
            return route;
        }

        /**
         * Runs attempt {@code attempt} on the next worker of the route, or looks for one when the route has run out. {@code cause} is
         * the failure that made the walk move on, {@code null} for attempt 0 on a worker resolved at dispatch.
         */
        private void advance(int attempt, @Nullable Exception cause) {
            if (dispatch.exchangeSource().isFinished() || dispatch.exchangeSource().inputsStopped()) {
                // the query needs no more results, as the shard path skips a node then
                endQuietly();
                return;
            }
            final ExternalWorkerTarget next;
            synchronized (this) {
                next = route.next(dispatch.refusers());
            }
            if (next != null) {
                runAttempt(attempt, next, cause);
                return;
            }
            if (dispatch.localOnly() || isStopping()) {
                // A scan placed on the coordinator stays there, and a node that is stopping takes on no new worker
                fail(cause != null ? cause : new NodeClosedException(transportService.getLocalNode()));
                return;
            }
            final int added;
            synchronized (this) {
                added = extendRoute();
            }
            if (added > 0) {
                LOGGER.debug(
                    "extended the route of [{}] external splits by [{}] workers, session [{}]",
                    splits.size(),
                    added,
                    dispatch.sessionId()
                );
                advance(attempt, cause);
                return;
            }
            awaitWorker(attempt, cause);
        }

        private boolean isStopping() {
            return transportService.lifecycleState() != Lifecycle.State.STARTED
                || clusterService.lifecycleState() != Lifecycle.State.STARTED;
        }

        /** Guarded by {@code this}. */
        private int extendRoute() {
            return route.extend(
                computeService.readyExternalWorkers(),
                transportService::getConnection,
                dispatch.minTransportVersion(),
                dispatch.refusers(),
                index
            );
        }

        /**
         * Waits for a worker that can take the splits, and then goes on with attempt {@code attempt}. The condition is made under the
         * walk's lock, but it is evaluated from several threads and can run once more after the outcome: it then at most appends a
         * worker the walk has not had, which stays in the route as a valid candidate. The source's completion evaluates it again, so
         * a query that needs no more results ends the wait at once.
         */
        private void awaitWorker(int attempt, @Nullable Exception cause) {
            final Runnable recheck = computeService.awaitExternalWorker(() -> {
                try {
                    synchronized (this) {
                        return route.hasNext(dispatch.refusers()) || extendRoute() > 0 || dispatch.exchangeSource().isFinished();
                    }
                } catch (Throwable t) {
                    failThrowable(t);
                    throw t;
                }
            },
                dispatch.parentTask(),
                "running [" + splits.size() + "] external splits that no known worker took, session [" + dispatch.sessionId() + "]",
                ActionListener.wrap(ignored -> {
                    try {
                        advance(attempt, cause);
                    } catch (Exception e) {
                        fail(e);
                    } catch (Throwable t) {
                        failThrowable(t);
                        throw t;
                    }
                }, e -> {
                    try {
                        fail(externalWaitFailure(e, cause, splits.size(), workerReadyTimeout.get()));
                    } catch (Throwable t) {
                        failThrowable(t);
                        throw t;
                    }
                })
            );
            dispatch.exchangeSource().addCompletionListener(ActionListener.running(recheck));
        }

        /**
         * Opens the exchange of attempt {@code attempt} on {@code worker}, then sends the data node request and adds the remote sink.
         * A failed open is decided as any failure of the attempt.
         */
        private void runAttempt(int attempt, ExternalWorkerTarget worker, @Nullable Exception cause) {
            final DiscoveryNode previous = currentNode.getAndSet(worker.node());
            final String childSessionId = computeService.newChildSession(dispatch.sessionId());
            final boolean previousSent;
            synchronized (this) {
                previousSent = requestSent.get();
                requestSent = new AtomicBoolean();
            }
            // This attempt's sink slot, acquired while the walk ref keeps the inner ComputeListener open, and completed exactly
            // once: by the remote sink, or here when nothing was sent and no sink was added.
            final ActionListener<Void> sink = ActionListener.notifyOnce(computeListener.acquireAvoid());
            final ActionListener<Void> opened = ActionListener.wrap(unused -> {
                try {
                    onOpened(attempt, worker, childSessionId, sink);
                } catch (Throwable t) {
                    try {
                        failThrowable(t);
                    } finally {
                        sink.onResponse(null);
                    }
                    throw t;
                }
            }, e -> {
                try {
                    if (DataNodeRequestSender.classifyNodeFailure(e) == DataNodeRequestSender.NodeFailure.REFUSED) {
                        // before the hop, so that the route skips it
                        dispatch.refusers().add(worker.node().getEphemeralId());
                    }
                    if (abandonAttempt(attempt, e)) {
                        sink.onResponse(null);
                        return;
                    }
                    try {
                        fail(e);
                    } finally {
                        sink.onResponse(null);
                    }
                } catch (Throwable t) {
                    try {
                        failThrowable(t);
                    } finally {
                        sink.onResponse(null);
                    }
                    throw t;
                }
            });
            try {
                if (cause != null) {
                    logReroutedWorker(previous, previousSent, cause, worker.node(), splits.size(), attempt, dispatch.sessionId());
                }
                // An open to this node carries no kind, so that it is admitted and not recorded on a node that shuts down: the scan
                // belongs to a query this node coordinates, and it was placed here.
                final boolean local = worker.node().getId().equals(transportService.getLocalNode().getId());
                ExchangeService.openExchange(
                    transportService,
                    worker.connection(),
                    childSessionId,
                    dispatch.configuration().pragmas().exchangeBufferSize(),
                    local ? null : ExchangeService.OpenKind.DATA_FEDERATION,
                    searchExecutor,
                    opened
                );
            } catch (Exception e) {
                opened.onFailure(e);
            } catch (Throwable t) {
                try {
                    failThrowable(t);
                } finally {
                    sink.onResponse(null);
                }
                throw t;
            }
        }

        private void onOpened(int attempt, ExternalWorkerTarget worker, String childSessionId, ActionListener<Void> sink) {
            QueryScheduler.QueryPart sinkPartToCloseOnError = null;
            RemoteSink remoteSinkToCloseOnError = null;
            boolean remoteSinkAdded = false;
            try {
                final var queryPragmas = dispatch.configuration().pragmas();
                final TaskId queryId = computeService.queryId(dispatch.parentTask());
                final QueryScheduler.QueryPart sinkPart;
                final RemoteSink remoteSink;
                final AtomicBoolean sent;
                final DataNodeRequest request;
                try {
                    final boolean sameNodeAsCoordinator = worker.node().getId().equals(transportService.getLocalNode().getId());
                    request = externalRequest(
                        childSessionId,
                        queryId,
                        dispatch.configuration(),
                        dispatch.dataNodePlan(),
                        splits,
                        dispatch.requiredClusterStateVersion(),
                        dispatch.dynamicSplitSourceRef(),
                        sameNodeAsCoordinator
                    );
                    sinkPart = computeService.remoteSinkPart(queryId, groupTask);
                    sinkPartToCloseOnError = sinkPart;
                    remoteSink = computeService.newRemoteSink(groupTask, childSessionId, worker.connection(), sinkPart);
                    remoteSinkToCloseOnError = remoteSink;
                    synchronized (this) {
                        sent = requestSent;
                    }
                } catch (Exception e) {
                    QueryScheduler.QueryPart sinkPartToClose = sinkPartToCloseOnError;
                    RemoteSink remoteSinkToClose = remoteSinkToCloseOnError;
                    sinkPartToCloseOnError = null;
                    remoteSinkToCloseOnError = null;
                    try {
                        // Nothing else finishes the sink just opened, so the cleanup goes before the walk is failed.
                        if (remoteSinkToClose != null) {
                            remoteSinkToClose.close(ActionListener.noop());
                        } else {
                            exchangeService.finishUnusedRemoteSink(transportService, worker.connection(), childSessionId);
                        }
                    } finally {
                        try {
                            Releasables.closeWhileHandlingException(sinkPartToClose);
                        } finally {
                            try {
                                releaseInitialSplitsHold(true);
                            } finally {
                                try {
                                    fail(e);
                                } finally {
                                    sink.onResponse(null);
                                }
                            }
                        }
                    }
                    return;
                }
                ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
                try {
                    sendDataNodeRequest(
                        transportService,
                        worker.connection(),
                        request,
                        groupTask,
                        computeService.planRequestOptions(),
                        sent,
                        new ActionListenerResponseHandler<>(
                            ComputeService.finishRemoteSinkIfNotSent(remoteSink, attemptListener(attempt)),
                            in -> new DataNodeComputeResponse(in, threadContext),
                            searchExecutor
                        )
                    );
                } finally {
                    releaseInitialSplitsHold(false);
                }
                QueryScheduler.QueryPart ownedSinkPart = sinkPart;
                sinkPartToCloseOnError = null;
                remoteSinkToCloseOnError = null;
                // failFast would abort the shared exchange before a further hop can attach a replacement sink
                dispatch.exchangeSource()
                    .addRemoteSink(
                        remoteSink,
                        false,
                        this::pageFetched,
                        queryPragmas.concurrentExchangeClients(),
                        ActionListener.releaseAfter(sinkListener(attempt, sink), ownedSinkPart)
                    );
                remoteSinkAdded = true;
            } catch (Throwable t) {
                try {
                    if (remoteSinkAdded == false) {
                        try {
                            if (remoteSinkToCloseOnError != null) {
                                remoteSinkToCloseOnError.close(ActionListener.noop());
                            } else {
                                exchangeService.finishUnusedRemoteSink(transportService, worker.connection(), childSessionId);
                            }
                        } finally {
                            try {
                                Releasables.closeWhileHandlingException(sinkPartToCloseOnError);
                            } finally {
                                try {
                                    failThrowable(t);
                                } finally {
                                    sink.onResponse(null);
                                }
                            }
                        }
                    } else {
                        failThrowable(t);
                    }
                } finally {
                    releaseInitialSplitsHold(true);
                }
                throw t;
            }
        }
    }

    /**
     * One DEBUG line per hop. A worker that failed after its data node request was sent is the leave-after-dispatch case.
     *
     * @param previous the worker of the attempt before, {@code null} when no worker resolved at dispatch
     */
    private static void logReroutedWorker(
        @Nullable DiscoveryNode previous,
        boolean previousSent,
        Exception cause,
        DiscoveryNode next,
        int splits,
        int attempt,
        String sessionId
    ) {
        if (previous == null) {
            LOGGER.debug(
                "sending [{}] external splits that no worker took at dispatch to [{}], session [{}]",
                splits,
                next.getName(),
                sessionId
            );
            return;
        }
        LOGGER.debug(
            "external worker [{}] {}; rerouting [{}] splits to [{}] on attempt [{}], session [{}]",
            previous.getName(),
            previousSent ? "failed before streaming"
                : DataNodeRequestSender.classifyNodeFailure(cause) == DataNodeRequestSender.NodeFailure.REFUSED ? "refused the open"
                : "could not be reached",
            splits,
            next.getName(),
            attempt,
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
                : leavingTheNode(externalSink.createExchangeSink(onPageAdded), searchContexts, fetchContexts, request.readsSnapshot());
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
            // keeps the query tracked while the batch opens its search contexts, so a batch that fails before any driver ran
            // still reports what they charged
            QueryScheduler.QueryPart batchPart = searchService.queryPart(request.queryId(), parentTask);
            ComputeCompletionListener batchListener = new ComputeCompletionListener() {
                final ComputeCompletionListener ref = computeListener.acquireCompute();

                @Override
                public void onResponse(DriverCompletionInfo info) {
                    batchPart.close();
                    try {
                        onBatchCompleted(endBatchIndex);
                    } finally {
                        ref.onResponse(info);
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    // no driver ran, so the batch only did what it charged to its load and to the query
                    onFailure(e, batchUsage(batchLoad, batchPart));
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
                        batchPart.close();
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
                        batchListener.onResponse(batchUsage(batchLoad, batchPart));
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
                        batchLoad,
                        null,
                        null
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
         * What a batch that ran no driver did: the load it charged, including the task running it so far, and the peak memory of
         * the query, which covers its search contexts.
         */
        private static DriverCompletionInfo batchUsage(QueryLoad batchLoad, QueryScheduler.QueryPart batchPart) {
            ComputeService.chargeRunningSoFar(batchLoad);
            return DriverCompletionInfo.excludingProfiles(List.of(), 0L, batchLoad, batchPart.peakMemoryBytes(), false);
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
            final List<Tuple<IndexShard, DataNodeRequest.Shard>> targetShards = new ArrayList<>();
            for (DataNodeRequest.Shard shard : shards) {
                try {
                    var indexShard = searchService.getIndicesService()
                        .indexServiceSafe(shard.shardId().getIndex())
                        .getShard(shard.shardId().id());
                    targetShards.add(new Tuple<>(indexShard, shard));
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
                for (Tuple<IndexShard, DataNodeRequest.Shard> targetShard : targetShards) {
                    SearchContext context = null;
                    IndexShard indexShard = targetShard.v1();
                    ShardSearchContextId readerId = targetShard.v2().readerId();
                    try {
                        var aliasFilter = aliasFilters.getOrDefault(indexShard.shardId().getIndex(), AliasFilter.EMPTY);
                        var shardRequest = readerId == null
                            ? new ShardSearchRequest(
                                indexShard.shardId(),
                                configuration.absoluteStartedTimeInMillis(),
                                aliasFilter,
                                clusterAlias,
                                targetShard.v2().splitShardCountSummary()
                            )
                            : snapshotShardRequest(targetShard.v2(), aliasFilter, clusterAlias, configuration);
                        if (readerId != null) {
                            // the reader of the query's snapshot, which its owner keeps alive
                            // a reader this copy reopens is freed after this read: the snapshot only closes the ones it holds
                            ReaderContext held = heldReader(readerId, shardRequest);
                            boolean reopened = held == null;
                            ReaderContext readerContext = reopened
                                ? searchService.createOrGetReaderContext(shardRequest, parentTask)
                                : held;
                            Releasable free = reopened || readerContext.singleSession()
                                ? () -> searchService.freeReaderContext(readerContext.id())
                                : () -> {};
                            try {
                                context = searchService.createSearchContext(
                                    readerContext,
                                    shardRequest,
                                    SearchService.NO_TIMEOUT,
                                    searchService.queryPart(request.queryId(), parentTask)
                                );
                            } catch (Exception e) {
                                free.close();
                                throw e;
                            }
                            context.addReleasable(free);
                        } else if (fetchContexts != null) {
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
                for (Tuple<IndexShard, DataNodeRequest.Shard> targetShard : targetShards) {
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
        final ExchangeSinkHandler externalSink = sinkToRun(externalId, listener);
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
                ActionListener.runAfter(
                    listener.map(profiles -> new DataNodeComputeResponse(profiles, shardLevelFailures)),
                    () -> Releasables.close(sortBound)
                ),
                // Called just before the failure is delivered, on the thread that delivers it: the header is sent with that response.
                usage -> FailedComputeUsageHeader.write(transportService.getThreadPool().getThreadContext(), usage)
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
                // planned before anything is started, so a failure here leaves nothing to complete
                PhysicalPlan nodeReducePlan = runNodeReduce ? nodeReducePlan(request, reductionPlan, plannerSettings, flags) : null;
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
                        () -> leavingTheNode(
                            externalSink.createExchangeSink(() -> {}),
                            searchContexts,
                            fetchContexts,
                            request.readsSnapshot()
                        ),
                        request.singleNodeOptimizations(),
                        null,
                        reduceLoad(request.shards(), searchContexts),
                        FetchOperatorProvider.UNSUPPORTED,
                        null,
                        new QueryLoad(),
                        null,
                        null
                    ),
                    nodeReducePlan,
                    plannerSettings,
                    // Local physical optimization is aimed at data nodes. For node-reduce-level reduction we precompute the final physical
                    // plan and pass it in reducePlan. We don't need any additional optimizations.
                    LocalPhysicalOptimization.DISABLED,
                    planTimeProfile,
                    nodeReduceListener(
                        reductionListener,
                        externalSink::addCompletionListener,
                        e -> exchangeService.finishSinkHandler(externalId, e)
                    )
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
     * The plan of the node reduce driver, with the calls it evaluates for the rows of the node computed in the field loaders. The
     * driver reads the fields of rows from any shard of the request, so the choice follows the mappings of all its indices, which
     * are known before any shard is searched.
     */
    private PhysicalPlan nodeReducePlan(
        DataNodeRequest request,
        ReductionPlan reductionPlan,
        PlannerSettings plannerSettings,
        EsqlFlags flags
    ) {
        PhysicalPlan plan = reductionPlan.nodeReducePlan();
        if (request.pragmas().evaluateOnDataNodes() == false) {
            return plan;
        }
        Map<Index, SearchExecutionContext> contexts = new LinkedHashMap<>();
        try {
            for (DataNodeRequest.Shard shard : request.shards()) {
                Index index = shard.shardId().getIndex();
                if (contexts.containsKey(index) == false) {
                    IndexService indexService = searchService.getIndicesService().indexServiceSafe(index);
                    contexts.put(
                        index,
                        indexService.newSearchExecutionContext(
                            shard.shardId().id(),
                            0,
                            null,
                            System::currentTimeMillis,
                            request.clusterAlias(),
                            Map.of(),
                            null,
                            null
                        )
                    );
                }
            }
        } catch (RuntimeException e) {
            // an index that is gone or closed fails its own shards later, and until then the calls are evaluated
            return plan;
        }
        Configuration configuration = request.configuration();
        return PlannerUtils.pushToFieldLoading(
            plannerSettings,
            flags,
            configuration,
            configuration.newFoldContext(),
            plan,
            reductionPlan.dataNodePlan().child() instanceof FragmentExec fragment ? fragment.estimatedRowSize() : 0,
            SearchContextStats.from(new ArrayList<>(contexts.values()))
        );
    }

    /**
     * Completes {@code reduction} with the outcome of the node-level reduction, with what it did also when it fails.
     *
     * @param onPagesFetched adds a listener that completes once all the pages of the node are fetched
     * @param finishSink     finishes the sink of the node, with the failure if there is one
     */
    static ComputeCompletionListener nodeReduceListener(
        ComputeCompletionListener reduction,
        Consumer<ActionListener<Void>> onPagesFetched,
        Consumer<Exception> finishSink
    ) {
        return new ComputeCompletionListener() {
            @Override
            public void onResponse(DriverCompletionInfo info) {
                try {
                    // don't return until all pages are fetched
                    onPagesFetched.accept(ActionListener.running(() -> {
                        finishSink.accept(null);
                        reduction.onResponse(info);
                    }));
                } catch (Exception e) {
                    onFailure(e, info);
                }
            }

            @Override
            public void onFailure(Exception e, DriverCompletionInfo usage) {
                LOGGER.debug("Error in node-level reduction", e);
                finishSink.accept(e);
                reduction.onFailure(e, usage);
            }
        };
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
     * A plan that reads external data is refused when it comes in through the remote-cluster port ({@link #viaRemoteClusterPort}) or in a
     * shape no coordinator sends; see {@link ReceivedExternalPlans} for why any other sender is trusted. Empty shards and
     * empty splits are allowed when the plan still holds a paged listing (0-split page 1 must hop to refill). A plan
     * without an external node, the common case, skips both checks.
     * <p>
     * Every request, external or not, removes and fails its exchange sink as well as failing its listener if starting it
     * throws ({@link #start}), rather than leaving the sink for the inactive-sink reaper.
     * <p>
     * An external-only request (splits, no shards), and a 0-split paged listing, then waits for this node's first applied
     * cluster state ({@link #awaitFirstClusterState}): unlike a shard, routed only once its node reported it started,
     * external splits are routed by role, and decrypting a stored secret needs the project key that state carries.
     */
    @Override
    public void messageReceived(DataNodeRequest request, TransportChannel channel, Task task) {
        ActionListener<DataNodeComputeResponse> channelListener = new ChannelActionListener<DataNodeComputeResponse>(channel).map(
            replicaSelectionStats::withLocalLoad
        );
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
        final boolean pagedEmptyExternal = isPagedEmptyExternal(request);
        final Exception refusal = externalRequestRefusal(request, channel.getProfileName(), threadPool.getThreadContext());
        if (refusal != null) {
            failWithoutStarting(request, listener, refusal);
            return;
        }
        final Runnable start = () -> start(request, channelVersion, cancellableTask, listener);
        if (request.isExternalOnly() || pagedEmptyExternal) {
            // The block is this node's own, cleared by the first state it applies; it says nothing about shards, so it
            // is the right signal for a node that holds none.
            final ClusterState state = clusterService.state();
            if (state.clusterRecovered() == false) {
                awaitFirstClusterState(request, cancellableTask, listener, state, start);
                return;
            }
        }
        start.run();
    }

    static boolean isPagedEmptyExternal(DataNodeRequest request) {
        return request.shards().isEmpty()
            && request.externalSplits().isEmpty()
            && (ComputeService.hasPagedListing(request.plan()) || request.dynamicSplitSourceRef() != null);
    }

    @Nullable
    static Exception externalRequestRefusal(DataNodeRequest request, String profileName, ThreadContext threadContext) {
        if (ReceivedExternalPlans.readsExternalData(request.plan()) == false) {
            return null;
        }
        if (request.externalSplits().isEmpty() && request.shards().isEmpty() && isPagedEmptyExternal(request) == false) {
            return ReceivedExternalPlans.unexpectedShapeRefusal("a data node request with neither shards nor external splits");
        }
        if (viaRemoteClusterPort(profileName, threadContext)) {
            return ReceivedExternalPlans.remoteClusterRefusal();
        }
        return null;
    }

    /**
     * Whether a data node request came in through the remote-cluster server port: it arrived on that port, whoever the
     * caller claims to be (a linked serverless project calls in there as a user, not as a cross-cluster subject), or it
     * carries a cross-cluster-access authentication, which only that port's authenticator creates, so the request came in
     * there and was relayed. A coordinator sends this request only over this cluster's own connections, so either one
     * means the plan was not built here. A remote cluster connected with certificates uses the ordinary transport port and
     * is trusted like a node of this cluster, so it is not caught here.
     *
     * @param profileName   the transport profile the request arrived on
     * @param threadContext the request's thread context, read for its authentication; none is there with security off
     */
    static boolean viaRemoteClusterPort(String profileName, ThreadContext threadContext) {
        if (RemoteClusterPortSettings.REMOTE_CLUSTER_PROFILE.equals(profileName)) {
            return true;
        }
        Authentication authentication = new SecurityContext(Settings.EMPTY, threadContext).getAuthentication();
        return authentication != null && authentication.isCrossClusterAccess();
    }

    /**
     * A throw out of {@link #startCompute} lands in {@link #failWithoutStarting}, which also fails the sink the coordinator
     * opened; the channel must not be answered a second time if the compute had already been started and answered it.
     */
    private void start(
        DataNodeRequest request,
        TransportVersion channelVersion,
        CancellableTask task,
        ActionListener<DataNodeComputeResponse> listener
    ) {
        final ActionListener<DataNodeComputeResponse> once = ActionListener.notifyOnce(listener);
        try {
            startCompute(request, channelVersion, task, once);
        } catch (Exception e) {
            failWithoutStarting(request, once, e);
        }
    }

    private void startCompute(
        DataNodeRequest request,
        TransportVersion channelVersion,
        CancellableTask task,
        ActionListener<DataNodeComputeResponse> listener
    ) {
        Configuration configuration = request.configuration();
        PlanTimeProfile planTimeProfile = null;
        if (configuration.profile()) {
            planTimeProfile = new PlanTimeProfile();
        }

        if (request.shards().isEmpty()
            && ComputeService.isExternalSourceCompute(request.externalSplits(), request.plan(), request.dynamicSplitSourceRef())) {
            handleExternalSourceRequest(request, task, listener, planTimeProfile);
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
            sessionId + INTERNAL_SESSION_SUFFIX, // internal session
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
            request.readerContextKeepAlive(),
            request.dynamicSplitSourceRef()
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
     * Resolves the sink the coordinator opened before this request. When the coordinator has since finished
     * that exchange, completes {@code listener} with an empty result so a {@link ResourceNotFoundException}
     * cannot replace the query's own error. When a cancelled fetch removed the sink, fails {@code listener} with the
     * cancellation: the coordinator may still count on the results of this request, and must not take it as done.
     * Returns {@code null} when {@code listener} has already been completed.
     */
    private ExchangeSinkHandler sinkToRun(String sessionId, ActionListener<DataNodeComputeResponse> listener) {
        final ExchangeSinkHandler sink;
        try {
            sink = exchangeService.getSinkHandlerIfOpen(sessionId);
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
     * Documents that leave the node must name readers that the fetch phase finds again: the fetch contexts the request
     * keeps, or the readers of the query's snapshot.
     */
    static void validateFetchContexts(PhysicalPlan plan, DataNodeRequest request) {
        if (request.keepFetchContexts() || request.readsSnapshot()) {
            return;
        }
        if (plan.output().stream().anyMatch(EsQueryExec::isDocAttribute)) {
            throw new IllegalStateException(
                "documents can only leave their node for a fetch, but the request kept no fetch contexts and reads no snapshot"
            );
        }
    }

    /**
     * The sink of the pages that leave this node. A query with a fetch phase sends {@code _doc} to the coordinator, which
     * loads the other columns of the winners later, so the documents get the origin of their shard.
     * <p>
     * With fetch contexts, asking for the origin makes the node keep the reader context after the request, unless the
     * sink discards the page. A request that reads the query's snapshot keeps nothing: the origin names the snapshot's
     * reader, which the snapshot keeps open until the query ends. A page without documents passes through unchanged.
     */
    private static ExchangeSink leavingTheNode(
        ExchangeSink sink,
        AcquiredSearchContexts searchContexts,
        @Nullable NodeFetchContexts fetchContexts,
        boolean readsSnapshot
    ) {
        IndexedByShardId<ComputeSearchContext> contexts = searchContexts.globalView();
        if (fetchContexts != null) {
            return new DetachingExchangeSink(sink, slot -> fetchContexts.originOf(contexts.get(slot).searchContext()));
        }
        if (readsSnapshot) {
            return new DetachingExchangeSink(sink, slot -> {
                SearchContext searchContext = contexts.get(slot).searchContext();
                return snapshotOrigin(searchContext.shardTarget(), searchContext.request());
            });
        }
        return sink;
    }

    /**
     * The origin of the rows a shard read from the query's snapshot. It names the snapshot's reader, from the shard's request,
     * and not the reader context the rows were read through: a copy that no longer holds the snapshot's reader reopens it
     * under another id and frees it after the read. The fetch phase then reopens the snapshot's reader the same way.
     */
    static DocOrigin snapshotOrigin(SearchShardTarget target, ShardSearchRequest request) {
        ShardSearchContextId readerId = request.readerId();
        if (readerId == null) {
            throw new IllegalStateException("shard " + target.getShardId() + " doesn't read the query's snapshot");
        }
        String clusterAlias = target.getClusterAlias() == null ? RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY : target.getClusterAlias();
        return new DocOrigin(clusterAlias, target.getNodeId(), target.getShardId(), readerId);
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
     * Parks an external-only request until this node has applied its first cluster state, which carries the settings and
     * the project encryption key the read relies on, the way a primary parks a write on the cluster state; then runs
     * {@code onReady} on the search pool. The observer delivers the state on the cluster applier thread (or on the
     * caller's, when the sampled state already qualifies), and neither may run the request. Bounded by
     * {@link ExternalSourceSettings#WORKER_READY_TIMEOUT}, after which the request fails with the retryable
     * {@link ExternalException.Condition#WORKER_NOT_READY}; the caller's own retry is then the right thing. A cancellation
     * or the node closing during the wait fails it the same way the request would have failed before starting. Exactly
     * one of the four outcomes runs ({@link Predicates#once}); not {@code notifyOnce}, because the ready outcome continues
     * the request rather than completing the listener.
     *
     * @param observed the state the decision was made on; the wait observes from it, so a state applied in between is
     *                 not missed
     */
    private void awaitFirstClusterState(
        DataNodeRequest request,
        CancellableTask task,
        ActionListener<DataNodeComputeResponse> listener,
        ClusterState observed,
        Runnable onReady
    ) {
        if (task.isCancelled()) {
            failWithoutStarting(request, listener, new TaskCancelledException(task.getReasonCancelled()));
            return;
        }
        final TimeValue timeout = workerReadyTimeout.get();
        final ActionListener<DataNodeComputeResponse> retryListener = listener.delegateResponse(
            (l, e) -> failWithoutStarting(request, l, e)
        );
        if (timeout.millis() <= 0) {
            // A setting of 0 is not consulted by the observer, which times out before sampling the state. The state may
            // have arrived since the decision was made: a refusal computed on an older sample must not fail a request the
            // current state can serve.
            if (clusterService.state().clusterRecovered()) {
                searchExecutor.execute(ActionRunnable.wrap(retryListener, l -> onReady.run()));
            } else {
                failWithoutStarting(request, listener, workerNotReady("waited [" + timeout + "]"));
            }
            return;
        }
        LOGGER.debug(
            "waiting up to [{}] for the cluster state before running [{}] external splits on [{}], session [{}]",
            timeout,
            request.externalSplits().size(),
            transportService.getLocalNode().getName(),
            request.sessionId()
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
                failWithoutStarting(request, listener, workerNotReady("waited [" + timeout + "]"));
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
                        searchExecutor.execute(ActionRunnable.wrap(retryListener, l -> onReady.run()));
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
            }, state -> task.isCancelled() || state.clusterRecovered());
        } catch (Exception e) {
            // A node shutting down rejects the scheduling; a throw here would otherwise escape the listener without
            // answering the channel.
            if (first.getAsBoolean()) {
                failWithoutStarting(request, listener, e);
            }
        }
    }

    /** The retryable refusal of a worker that has not yet applied its first cluster state. */
    static ExternalUnavailableException workerNotReady(String detail) {
        return new ExternalUnavailableException(ExternalException.Condition.WORKER_NOT_READY, detail, "");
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
        PlanTimeProfile planTimeProfile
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
        final ExchangeSinkHandler externalSink = sinkToRun(sessionId, listener);
        if (externalSink == null) {
            return;
        }
        // Cancellation during local planning has to drop the sink the coordinator already opened. Registered
        // before localPlan so a cancel in that window does not wait for the inactive-sink reaper.
        task.addListener(() -> exchangeService.finishSinkHandler(sessionId, new TaskCancelledException(task.getReasonCancelled())));
        ExchangeSinkExec sinkExec = (ExchangeSinkExec) request.plan();
        Configuration configuration = request.configuration();
        EsqlFlags flags = computeService.createFlags();
        PlannerSettings plannerSettings = computeService.plannerSettings().get();
        if (task.isCancelled()) {
            listener.onFailure(new TaskCancelledException(task.getReasonCancelled()));
            return;
        }

        // Run localPlan() to expand FragmentExec(ExternalRelation) -> ExternalSourceExec
        // This runs LocalLogicalPlanOptimizer, LocalMapper, and LocalPhysicalPlanOptimizer
        // (including filter pushdown via FormatReader.filterPushdownSupport())
        // Splits are injected before physical optimization so rules like PushStatsToExternalSource see them.
        // Kept outside the ComputeListener below: a throw before any acquire, followed by close(), would
        // complete the request successfully and leave the sink registered when sourcesFinished was never sent.
        try {
            ComputeService.requirePagedListingHasContinuation(sinkExec);
        } catch (IllegalStateException e) {
            failWithoutStarting(request, listener, e);
            return;
        }
        final boolean hasDynamicSplitSource = request.dynamicSplitSourceRef() != null;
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
                hasDynamicSplitSource
            );
        } catch (Exception e) {
            LOGGER.warn(
                "failed to plan external source compute on data node [{}], session [{}]",
                transportService.getLocalNode().getName(),
                sessionId,
                e
            );
            failWithoutStarting(request, listener, e);
            return;
        }
        try {
            ComputeService.requireListingContinuationAfterLocalPlan(sinkExec, planWithSplits);
        } catch (IllegalStateException e) {
            failWithoutStarting(request, listener, e);
            return;
        }
        if (task.isCancelled()) {
            listener.onFailure(new TaskCancelledException(task.getReasonCancelled()));
            return;
        }

        final long estimatedBytes = dataNodeAdmissionEnabled.get()
            && configuration.explainOnly() == false
            && searchService.queryScheduler().hasMemoryLimit()
                ? ExternalReadEstimate.of(planWithSplits, configuration.pragmas(), clusterService.getSettings(), hasDynamicSplitSource)
                : 0L;
        if (estimatedBytes <= 0L) {
            startExternalCompute(
                request,
                task,
                listener,
                planTimeProfile,
                sessionId,
                externalSink,
                sinkExec,
                configuration,
                flags,
                plannerSettings,
                planWithSplits,
                null
            );
            return;
        }

        final var admitResult = new SubscribableListener<QueryScheduler.QueryPart>();
        final Scheduler.Cancellable admitHandle = searchService.queryScheduler()
            .admitAsync(queryId(request, task), task, estimatedBytes, dataNodeAdmissionTimeout.get(), admitResult);
        subscribeAdmitWithSinkFinish(
            externalSink,
            admitHandle,
            admitResult,
            searchExecutor,
            threadPool.getThreadContext(),
            task,
            ActionListener.wrap(
                admittedPart -> startExternalCompute(
                    request,
                    task,
                    listener,
                    planTimeProfile,
                    sessionId,
                    externalSink,
                    sinkExec,
                    configuration,
                    flags,
                    plannerSettings,
                    planWithSplits,
                    admittedPart
                ),
                e -> failWithoutStarting(request, listener, e)
            ),
            () -> {
                exchangeService.finishSinkHandler(sessionId, null);
                listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()));
            },
            e -> failWithoutStarting(request, listener, e)
        );
    }

    /**
     * Subscribes to both {@code admitResult} and {@code externalSink} completion while waiting for memory admission.
     * A graceful exchange finish (such as async STOP or an already-satisfied downstream LIMIT) aborts the wait and
     * runs {@code onGracefulFinish} with no rows instead of waiting for the admission timeout and failing with 429.
     */
    static void subscribeAdmitWithSinkFinish(
        ExchangeSinkHandler externalSink,
        Scheduler.Cancellable admitHandle,
        SubscribableListener<QueryScheduler.QueryPart> admitResult,
        Executor searchExecutor,
        ThreadContext threadContext,
        CancellableTask task,
        ActionListener<QueryScheduler.QueryPart> onAdmitted,
        Runnable onGracefulFinish,
        Consumer<Exception> onFailed
    ) {
        final AtomicBoolean computeStarted = new AtomicBoolean();
        externalSink.addCompletionListener(ActionListener.wrap(ignored -> {
            if (computeStarted.get() == false) {
                admitHandle.cancel();
            }
        }, e -> {
            if (computeStarted.get() == false) {
                admitHandle.cancel();
            }
        }));
        subscribeAdmitListener(admitResult, searchExecutor, threadContext, task, ActionListener.wrap(admittedPart -> {
            computeStarted.set(true);
            if (externalSink.isFinishedGracefully()) {
                admittedPart.close();
                onGracefulFinish.run();
                return;
            }
            Exception failure = externalSink.failure();
            if (failure != null) {
                admittedPart.close();
                onFailed.accept(failure);
                return;
            }
            onAdmitted.onResponse(admittedPart);
        }, onFailed::accept), e -> {
            if (task.isCancelled()) {
                onFailed.accept(new TaskCancelledException(task.getReasonCancelled()));
                return;
            }
            if (externalSink.isFinishedGracefully()) {
                onGracefulFinish.run();
                return;
            }
            Exception failure = externalSink.failure();
            onFailed.accept(failure != null ? failure : e);
        });
    }

    /**
     * Subscribes to {@code admitResult} so inline grants run on the caller's search thread while
     * queued grants restore {@code threadContext} and fork onto {@code searchExecutor}.
     */
    static void subscribeAdmitListener(
        SubscribableListener<QueryScheduler.QueryPart> admitResult,
        Executor searchExecutor,
        ThreadContext threadContext,
        CancellableTask task,
        ActionListener<QueryScheduler.QueryPart> onAdmitted,
        Consumer<Exception> onFailed
    ) {
        // Inline grants run on the caller's search thread; queued grants run on a releasing thread and must fork.
        if (admitResult.isDone()) {
            admitResult.addListener(ActionListener.wrap(admittedPart -> {
                if (task.isCancelled()) {
                    admittedPart.close();
                    onFailed.accept(new TaskCancelledException(task.getReasonCancelled()));
                    return;
                }
                onAdmitted.onResponse(admittedPart);
            }, onFailed::accept));
            return;
        }
        admitResult.addListener(ActionListener.wrap(admittedPart -> {
            try {
                searchExecutor.execute(threadContext.preserveContext(new AbstractRunnable() {
                    @Override
                    protected void doRun() {
                        if (task.isCancelled()) {
                            admittedPart.close();
                            onFailed.accept(new TaskCancelledException(task.getReasonCancelled()));
                            return;
                        }
                        onAdmitted.onResponse(admittedPart);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        admittedPart.close();
                        onFailed.accept(e);
                    }
                }));
            } catch (Exception e) {
                admittedPart.close();
                onFailed.accept(e);
            }
        }, onFailed::accept), EsExecutors.DIRECT_EXECUTOR_SERVICE, threadContext);
    }

    void startExternalCompute(
        DataNodeRequest request,
        CancellableTask task,
        ActionListener<DataNodeComputeResponse> listener,
        PlanTimeProfile planTimeProfile,
        String sessionId,
        ExchangeSinkHandler externalSink,
        ExchangeSinkExec sinkExec,
        Configuration configuration,
        EsqlFlags flags,
        PlannerSettings plannerSettings,
        PhysicalPlan planWithSplits,
        @Nullable QueryScheduler.QueryPart admittedPart
    ) {
        assert request.singleNodeOptimizations() == false
            || task.getParentTaskId().getNodeId().equals(transportService.getLocalNode().getId())
            : "single node optimizations enabled but wrong parent task: " + task + " vs " + transportService.getLocalNode().getId();
        final ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
        TopKWorkerRelay topKWorkerRelay = null;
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
                String internalSessionId = sessionId + INTERNAL_SESSION_SUFFIX;
                final DynamicSplitSourceRef splitSourceRef = request.dynamicSplitSourceRef();
                LocalExecutionPlanner.RemoteSplitSource remoteSplitSource = null;
                if (splitSourceRef != null) {
                    if (splitSourceRef.topKBoundRelayEnabled()
                        && TopKBoundRelay.isWorkerEnabled(
                            plannerSettings.crossNodeTopKBoundEnabled(),
                            configuration.allowPartialResults()
                        )) {
                        topKWorkerRelay = new TopKWorkerRelay();
                    }
                    final TopKWorkerRelay relay = topKWorkerRelay;
                    Supplier<ThreadContext.StoredContext> restorable = threadContext.newRestorableContext(true);
                    LocalExecutionPlanner.RemoteSplitPuller puller = (ref, isCancelled, pullListener) -> {
                        if (task.isCancelled() || isCancelled.getAsBoolean()) {
                            pullListener.onFailure(new TaskCancelledException(task.getReasonCancelled()));
                            return;
                        }
                        DiscoveryNode coordinatorNode = clusterService.state().nodes().get(ref.coordinatorNodeId());
                        if (coordinatorNode == null) {
                            pullListener.onFailure(
                                new IllegalStateException("coordinator node [" + ref.coordinatorNodeId() + "] is not in cluster state")
                            );
                            return;
                        }
                        TopKRelayBound localBound = relay != null ? relay.copyLocalBound() : null;
                        try (ThreadContext.StoredContext ignored = restorable.get()) {
                            transportService.sendChildRequest(
                                coordinatorNode,
                                ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
                                new NextExternalSplitsRequest(ref.sessionId(), sessionId, ref.batchSize(), localBound),
                                task,
                                TransportRequestOptions.EMPTY,
                                new ActionListenerResponseHandler<>(ActionListener.wrap(resp -> {
                                    if (relay != null && resp.topKBound() != null) {
                                        relay.offerRemote(resp.topKBound());
                                    }
                                    pullListener.onResponse(new ExternalSliceQueue.RemoteBatch(resp.splits(), resp.eof(), resp.warnings()));
                                }, pullListener::onFailure), NextExternalSplitsResponse::new, searchExecutor)
                            );
                        } catch (Exception e) {
                            pullListener.onFailure(e);
                        }
                    };
                    remoteSplitSource = new LocalExecutionPlanner.RemoteSplitSource(splitSourceRef, puller, relay);
                }
                final TopKWorkerRelay relayToClose = topKWorkerRelay;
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
                    request.singleNodeOptimizations(),
                    null,
                    ComputeService.datasetLoad(projectResolver.getProjectId(), sinkExec),
                    FetchOperatorProvider.UNSUPPORTED,
                    null,
                    new QueryLoad(),
                    null,
                    remoteSplitSource
                );
                computeService.runCompute(
                    task,
                    computeContext,
                    planWithSplits,
                    plannerSettings,
                    LocalPhysicalOptimization.DISABLED,
                    List.of(),
                    planTimeProfile,
                    admittedPart,
                    new ComputeCompletionListener() {
                        @Override
                        public void onResponse(DriverCompletionInfo resp) {
                            Releasables.closeExpectNoException(relayToClose);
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
                            Releasables.closeExpectNoException(relayToClose);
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
                Releasables.closeExpectNoException(topKWorkerRelay);
                if (admittedPart != null) {
                    admittedPart.close();
                }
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
        } catch (Throwable t) {
            Releasables.closeExpectNoException(topKWorkerRelay);
            // Close admittedPart if ComputeListener setup or an Error exits before runCompute takes ownership; close() is idempotent.
            if (admittedPart != null) {
                admittedPart.close();
            }
            throw t;
        }
    }

    static boolean supportShardLevelRetryFailure(TransportVersion transportVersion) {
        return transportVersion.supports(ESQL_RETRY_ON_SHARD_LEVEL_FAILURE);
    }
}
