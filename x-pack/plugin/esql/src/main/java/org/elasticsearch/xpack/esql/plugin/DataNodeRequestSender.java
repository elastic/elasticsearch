/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.search.SearchShardsGroup;
import org.elasticsearch.action.search.SearchShardsRequest;
import org.elasticsearch.action.search.SearchShardsResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.FailureCollector;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.SendRequestTransportException;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.transport.Transports;
import org.elasticsearch.xpack.esql.action.EsqlSearchShardsAction;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

import static java.util.HashMap.newHashMap;
import static org.elasticsearch.core.TimeValue.timeValueNanos;

/**
 * Handles computes within a single cluster by dispatching {@link DataNodeRequest} to data nodes
 * and executing these computes on the data nodes.
 */
abstract class DataNodeRequestSender {

    private static final Logger LOGGER = LogManager.getLogger(DataNodeRequestSender.class);

    /**
     * Query order according to the
     * <a href="https://www.elastic.co/guide/en/elasticsearch/reference/current/node-roles-overview.html">node roles</a>.
     */
    private static final List<String> NODE_QUERY_ORDER = List.of(
        DiscoveryNodeRole.SEARCH_ROLE.roleName(),
        DiscoveryNodeRole.DATA_CONTENT_NODE_ROLE.roleName(),
        DiscoveryNodeRole.DATA_HOT_NODE_ROLE.roleName(),
        DiscoveryNodeRole.DATA_WARM_NODE_ROLE.roleName(),
        DiscoveryNodeRole.DATA_COLD_NODE_ROLE.roleName(),
        DiscoveryNodeRole.DATA_FROZEN_NODE_ROLE.roleName()
    );

    private final ClusterService clusterService;
    private final ProjectResolver projectResolver;
    private final TransportService transportService;
    private final Executor searchExecutor;
    private final CancellableTask rootTask;
    /**
     * The project of the query, read once from the thread that builds the sender, which carries the query's context. Every routing
     * lookup made later takes this id, since the responses that trigger them arrive on threads that do not carry that context.
     */
    private final ProjectId projectId;

    private final String clusterAlias;
    private final OriginalIndices originalIndices;
    private final QueryBuilder requestFilter;
    private final SliceSelection slices;

    private final boolean allowPartialResults;
    private final Semaphore concurrentRequests;
    private final ReentrantLock sendingLock = new ReentrantLock();
    private final Queue<ShardId> pendingShardIds = ConcurrentCollections.newQueue();
    private final Map<DiscoveryNode, Semaphore> nodePermits = new HashMap<>();
    private final Map<ShardId, ShardFailure> shardFailures = ConcurrentCollections.newConcurrentMap();
    /**
     * For each shard, the nodes that were {@link NodeFailure#UNREACHABLE unreachable} for a request that held it. Such a node is
     * left out when that shard is resolved again, also where the routing still places a copy on it: nothing waits between two
     * passes, so a request to a node that is still not connected fails at once, and asking it again in every pass would only use up
     * the resolution attempts that other shards need. The node is not left out for other shards, since a lost connection may be
     * transient.
     */
    private final Map<ShardId, Set<DiscoveryNode>> unreachableNodes = ConcurrentCollections.newConcurrentMap();
    /**
     * The copies of a shard that a request failed on, by allocation id. Only a shard that failed as unavailable is resolved again, so
     * only those entries are read. The value says whether the routing showed the copy active when the request was sent: a copy tried
     * while it was the target of a relocation is untried again once it is active. The latest send wins: for one allocation id the
     * routing only goes from relocation target to active, and the sender keeps one request per node outstanding, so a later send
     * shows the copy at least as active as an earlier one.
     * <p>
     * Copies are told apart by allocation id and not by node, so that a shard that comes back on a node that failed it before, under
     * a new allocation, is tried there again, while the same copy is not asked twice under unchanged routing.
     * <p>
     * Concurrent: written by response handlers outside {@link #sendingLock}, read by the sending loop.
     */
    private final Map<ShardId, Map<String, Boolean>> triedCopies = ConcurrentCollections.newConcurrentMap();
    private final AtomicInteger skippedShards = new AtomicInteger();
    private final AtomicBoolean changed = new AtomicBoolean();
    private boolean reportedFailure = false; // guarded by sendingLock
    private final AtomicInteger remainingUnavailableShardResolutionAttempts;
    private final ShardResolutionMetrics metrics;
    private boolean attemptsExhaustedCounted = false; // guarded by sendingLock
    private final ReplicaSelectionStats replicaSelectionStats;

    DataNodeRequestSender(
        ClusterService clusterService,
        ProjectResolver projectResolver,
        TransportService transportService,
        Executor searchExecutor,
        CancellableTask rootTask,
        OriginalIndices originalIndices,
        QueryBuilder requestFilter,
        SliceSelection slices,
        String clusterAlias,
        boolean allowPartialResults,
        int concurrentRequests,
        int unavailableShardResolutionAttempts,
        ShardResolutionMetrics metrics,
        ReplicaSelectionStats replicaSelectionStats
    ) {
        this.clusterService = clusterService;
        this.projectResolver = projectResolver;
        this.projectId = projectResolver.getProjectId();
        this.transportService = transportService;
        this.searchExecutor = searchExecutor;
        this.rootTask = rootTask;
        this.originalIndices = originalIndices;
        this.requestFilter = requestFilter;
        this.slices = slices;
        this.clusterAlias = clusterAlias;
        this.allowPartialResults = allowPartialResults;
        this.concurrentRequests = concurrentRequests > 0 ? new Semaphore(concurrentRequests) : null;
        this.remainingUnavailableShardResolutionAttempts = new AtomicInteger(
            unavailableShardResolutionAttempts >= 0 ? unavailableShardResolutionAttempts : Integer.MAX_VALUE
        );
        this.metrics = metrics;
        this.replicaSelectionStats = replicaSelectionStats;
    }

    /**
     * @param onFailureUsage told what the requests that succeeded, and the ones that failed saying what they did, used when the compute
     *                       fails, which the failure cannot carry; see {@link ComputeListener}
     */
    final void startComputeOnDataNodes(
        Set<String> concreteIndices,
        Runnable runOnTaskFailure,
        Consumer<DriverCompletionInfo> onFailureUsage,
        ActionListener<ComputeResponse> listener
    ) {
        assert ThreadPool.assertCurrentThreadPool(
            ThreadPool.Names.SYSTEM_READ,
            ThreadPool.Names.SEARCH,
            ThreadPool.Names.SEARCH_COORDINATION,
            // Reached downstream of ComputeService.execute(), which itself may be invoked on the external blob-store
            // pool after ExternalSourceResolver completes on that pool.
            EsqlPlugin.externalBlobStorePool()
        );
        final long startTimeInNanos = System.nanoTime();
        searchShards(concreteIndices, ActionListener.wrap(targetShards -> {
            try (var computeListener = new ComputeListener(runOnTaskFailure, listener.map(completionInfo -> {
                final int totalSkipShards = targetShards.skippedShards() + skippedShards.get();
                final int failedShards = shardFailures.size();
                final int successfulShards = targetShards.totalShards() - totalSkipShards - failedShards;
                return new ComputeResponse(
                    completionInfo,
                    timeValueNanos(System.nanoTime() - startTimeInNanos),
                    targetShards.totalShards(),
                    successfulShards,
                    totalSkipShards,
                    failedShards,
                    selectFailures()
                );
            }), onFailureUsage)) {
                pendingShardIds.addAll(order(targetShards));
                trySendingRequestsForPendingShards(targetShards, computeListener);
            }
        }, listener::onFailure));
    }

    private static List<ShardId> order(TargetShards targetShards) {
        var computedNodeOrder = new HashMap<DiscoveryNode, Integer>();
        var ordered = new ArrayList<>(targetShards.shards.keySet());
        ordered.sort(Comparator.comparingInt(shardId -> nodesOrder(targetShards.getShard(shardId).remainingNodes, computedNodeOrder)));
        return ordered;
    }

    private static int nodesOrder(List<DiscoveryNode> nodes, Map<DiscoveryNode, Integer> computedNodeOrder) {
        if (nodes.isEmpty()) {
            return Integer.MAX_VALUE;
        }
        var order = 0;
        for (var node : nodes) {
            order = Math.max(order, computedNodeOrder.computeIfAbsent(node, DataNodeRequestSender::nodeOrder));
        }
        return order;
    }

    private static int nodeOrder(DiscoveryNode node) {
        for (int i = 0; i < NODE_QUERY_ORDER.size(); i++) {
            if (node.hasRole(NODE_QUERY_ORDER.get(i))) {
                return i;
            }
        }
        return Integer.MAX_VALUE;
    }

    private void trySendingRequestsForPendingShards(TargetShards targetShards, ComputeListener computeListener) {
        assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.SEARCH)
            || (rootTask.isCancelled() && Transports.isTransportThread(Thread.currentThread()));
        changed.set(true);
        if (sendingLock.isHeldByCurrentThread()) {
            // A request completed while it was being sent, e.g. because its node is not connected. The loop that is sending, further
            // up this stack, reads the flag once it has released the lock and runs another pass, and it holds a reference of the
            // compute listener until then. Entering the loop from here would nest one pass per request that fails this way.
            return;
        }
        final ActionListener<Void> listener = computeListener.acquireAvoid();
        try {
            while (sendingLock.tryLock()) {
                try {
                    if (changed.compareAndSet(true, false)) {
                        if (reportedFailure) {
                            reportFailures(computeListener);
                        } else {
                            failOrSendPendingShards(targetShards, computeListener);
                        }
                    }
                } finally {
                    sendingLock.unlock();
                }
                // recheck after releasing the lock as another response might have set changed, but failed to acquire the lock
                if (changed.get() == false) {
                    break;
                }
            }
        } finally {
            listener.onResponse(null);
        }
    }

    /**
     * Fails the pending shards that have no copy left to try, and then either reports the failures, if one of them fails the query,
     * or sends the next node requests.
     * <p>
     * Only runs until a failure is reported. Nothing is sent after that, and later passes only report the failures that arrived since.
     * Reporting a failure forgets it, so a shard it left pending without copies would look here as if it never had any, and fail with
     * "no shard copies found". That failure would win over the cancellation that usually follows the first failure.
     */
    private void failOrSendPendingShards(TargetShards targetShards, ComputeListener computeListener) {
        assert sendingLock.isHeldByCurrentThread();
        assert reportedFailure == false;
        var pendingRetries = new HashSet<ShardId>();
        for (ShardId shardId : pendingShardIds) {
            if (targetShards.getShard(shardId).remainingNodes.isEmpty()) {
                if (isRetryableFailure(shardFailures.get(shardId))) {
                    pendingRetries.add(shardId);
                }
            }
        }
        if (pendingRetries.isEmpty() == false) {
            resolveAgain(targetShards, pendingRetries);
        }
        for (ShardId shardId : pendingShardIds) {
            if (targetShards.getShard(shardId).remainingNodes.isEmpty()
                && (isRetryableFailure(shardFailures.get(shardId)) == false || pendingRetries.contains(shardId))) {
                shardFailures.compute(
                    shardId,
                    (k, v) -> new ShardFailure(
                        true,
                        false,
                        v == null ? new NoShardAvailableActionException(shardId, "no shard copies found") : v.failure
                    )
                );
            }
        }
        if (allowPartialResults == false && shardFailures.values().stream().anyMatch(shardFailure -> shardFailure.fatal)) {
            reportedFailure = true;
            reportFailures(computeListener);
        } else {
            for (NodeRequest request : selectNodeRequests(targetShards)) {
                sendOneNodeRequest(targetShards, computeListener, request);
            }
        }
    }

    /**
     * Resolves again the shards that have no copy left to try and whose failures allow it, on the routing this node has, and gives
     * each the copies that were not {@link #triedCopies tried}, relocation targets included, so that a retry follows a shard that
     * is moving. A shard whose copies have all been tried gets the active ones again, as it always did: nothing waits for newer
     * routing, so a stall is retried on what the routing lists. None of these is a node that was {@link #unreachableNodes
     * unreachable} for this shard. A shard that gets none is failed by the caller in the same pass, with the failure it has.
     * <p>
     * No shard gets a copy once the resolution attempts are spent: the query has resolved its shards as often as it is allowed to.
     * The first time this is found, the sender is counted in {@link ShardResolutionMetrics#attemptsExhausted()}.
     * None gets one once the query is cancelled either: nothing is started on another node for the cancellation to stop.
     * <p>
     * The pass is charged against the resolution attempts once, if it gave a copy to a shard.
     */
    private void resolveAgain(TargetShards targetShards, Set<ShardId> pendingRetries) {
        assert sendingLock.isHeldByCurrentThread();
        if (rootTask.isCancelled()) {
            return;
        }
        if (remainingUnavailableShardResolutionAttempts.get() <= 0) {
            countAttemptsExhausted();
            return;
        }
        boolean charged = false;
        for (var entry : resolveShards(pendingRetries).entrySet()) {
            final ShardId shardId = entry.getKey();
            final List<ShardCopy> copies = entry.getValue();
            final Set<DiscoveryNode> unreachable = unreachableNodes.getOrDefault(shardId, Set.of());
            List<DiscoveryNode> nodes = reachable(untriedCopies(copies, triedCopies.getOrDefault(shardId, Map.of())), unreachable);
            if (nodes.isEmpty()) {
                nodes = reachable(activeCopies(copies), unreachable);
            }
            targetShards.getShard(shardId).remainingNodes.addAll(nodes);
            charged |= nodes.isEmpty() == false;
        }
        if (charged) {
            remainingUnavailableShardResolutionAttempts.decrementAndGet();
        }
    }

    private void countAttemptsExhausted() {
        assert sendingLock.isHeldByCurrentThread();
        if (attemptsExhaustedCounted == false) {
            attemptsExhaustedCounted = true;
            metrics.attemptsExhausted();
        }
    }

    private void reportFailures(ComputeListener computeListener) {
        assert sendingLock.isHeldByCurrentThread();
        assert reportedFailure;
        Iterator<ShardFailure> it = shardFailures.values().iterator();
        Set<Exception> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        while (it.hasNext()) {
            ShardFailure failure = it.next();
            if (seen.add(failure.failure)) {
                computeListener.acquireAvoid().onFailure(failure.failure);
            }
            it.remove();
        }
    }

    private List<ShardSearchFailure> selectFailures() {
        assert reportedFailure == false;
        final List<ShardSearchFailure> failures = new ArrayList<>();
        final Set<Exception> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Map.Entry<ShardId, ShardFailure> e : shardFailures.entrySet()) {
            final ShardFailure failure = e.getValue();
            if (ExceptionsHelper.unwrap(failure.failure(), TaskCancelledException.class) != null) {
                continue;
            }
            if (seen.add(failure.failure) && failures.size() < 5) {
                failures.add(new ShardSearchFailure(failure.failure, new SearchShardTarget(null, e.getKey(), clusterAlias)));
            }
        }
        // pick any cancellation exception
        if (failures.isEmpty() && shardFailures.isEmpty() == false) {
            final ShardFailure any = shardFailures.values().iterator().next();
            failures.add(new ShardSearchFailure(any.failure));
        }
        return failures;
    }

    private void sendOneNodeRequest(TargetShards targetShards, ComputeListener computeListener, NodeRequest request) {
        assert sendingLock.isHeldByCurrentThread();
        // The copy each shard is sent to is read from one applied state now: by the time the request fails, the routing may show
        // another copy on the node, or this one started.
        final ClusterState applied = clusterService.state();
        final Map<ShardId, SentCopy> sent = new HashMap<>();
        for (DataNodeRequest.Shard shard : request.shards) {
            SentCopy copy = sentCopy(applied, shard.shardId(), request.node);
            if (copy != null) {
                sent.put(shard.shardId(), copy);
            }
        }
        final ActionListener<DriverCompletionInfo> listener = computeListener.acquireCompute();
        final String nodeId = request.node.getId();
        final long startNanos = System.nanoTime();
        replicaSelectionStats.onRequestSent(nodeId);
        sendRequest(request.node, request.shards, request.aliasFilters, new NodeListener() {

            void onAfterRequest() {
                replicaSelectionStats.onRequestCompleted(nodeId);
                nodePermits.get(request.node).release();
                if (concurrentRequests != null) {
                    concurrentRequests.release();
                }
                trySendingRequestsForPendingShards(targetShards, computeListener);
            }

            @Override
            public void onResponse(DataNodeComputeResponse response) {
                try {
                    // ranks the copies for the queries that start from now on
                    replicaSelectionStats.onResponse(nodeId, response, System.nanoTime() - startNanos);
                    // remove failures of successful shards
                    for (var shard : request.shards) {
                        ShardId shardId = shard.shardId();
                        if (response.shardLevelFailures().containsKey(shardId) == false) {
                            shardFailures.remove(shardId);
                        }
                    }
                    for (var entry : response.shardLevelFailures().entrySet()) {
                        final ShardId shardId = entry.getKey();
                        // The node answered, so a failure of one of its shards says nothing about the node, whatever its type.
                        trackShardLevelFailure(shardId, false, entry.getValue(), sent.get(shardId), NodeFailure.OTHER);
                        pendingShardIds.add(shardId);
                    }
                    onAfterRequest();
                } catch (Exception ex) {
                    expectNoFailure("expect no failure while handling data node response", ex);
                    listener.onFailure(ex);
                    return;
                }
                listener.onResponse(response.completionInfo());
            }

            @Override
            public void onFailure(Exception e, boolean receivedData, NodeFailure nodeFailure) {
                try {
                    for (var shard : request.shards) {
                        ShardId shardId = shard.shardId();
                        if (nodeFailure == NodeFailure.UNREACHABLE) {
                            unreachableNodes.computeIfAbsent(shardId, k -> ConcurrentCollections.newConcurrentSet()).add(request.node);
                        }
                        trackShardLevelFailure(shardId, receivedData, e, sent.get(shardId), nodeFailure);
                        pendingShardIds.add(shardId);
                    }
                    onAfterRequest();
                } catch (Exception ex) {
                    expectNoFailure("expect no failure while handling failure of data node request", ex);
                    listener.onFailure(ex);
                    return;
                }
                listener.onResponse(DriverCompletionInfo.EMPTY);
            }

            @Override
            public void onFailedPeakMemory(long peakMemoryBytes) {
                computeListener.acquireCompute().onResponse(DriverCompletionInfo.EMPTY.withPeakMemory(peakMemoryBytes));
            }

            @Override
            public void onSkip() {
                skippedShards.incrementAndGet();
                if (rootTask.isCancelled()) {
                    onFailure(new TaskCancelledException("null"), true);
                } else {
                    onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()));
                }
            }

            private void expectNoFailure(String message, Exception e) {
                LOGGER.error(message, e);
                assert false : new AssertionError(message, e);
            }
        });
    }

    abstract void sendRequest(
        DiscoveryNode node,
        List<DataNodeRequest.Shard> shards,
        Map<Index, AliasFilter> aliasFilters,
        NodeListener nodeListener
    );

    interface NodeListener {
        void onResponse(DataNodeComputeResponse response);

        /**
         * Fails the request with a failure as the transport delivered it, which is what {@link #classifyNodeFailure} needs.
         */
        default void onFailure(Exception e, boolean receivedData) {
            onFailure(e, receivedData, classifyNodeFailure(e));
        }

        /**
         * Fails the request with a failure that may not be the one the transport delivered, e.g. because a {@link ComputeListener}
         * unwrapped it or picked it among several.
         *
         * @param nodeFailure what the failure of the request, as the transport delivered it, said about the node
         */
        void onFailure(Exception e, boolean receivedData, NodeFailure nodeFailure);

        /**
         * Reports the peak memory of a request that failed, before its {@link #onFailure}. Its other usage isn't reported, as its
         * shards may be retried and their documents would count twice.
         */
        default void onFailedPeakMemory(long peakMemoryBytes) {}

        void onSkip();
    }

    /**
     * What a failed request says about the node it was sent to, see {@link #classifyNodeFailure}.
     */
    enum NodeFailure {
        /** The node could not be reached. */
        UNREACHABLE,
        /** Anything else, which says nothing about whether the node is available. */
        OTHER
    }

    private static Exception unwrapFailure(ShardId shardId, Exception e) {
        e = e instanceof TransportException te ? FailureCollector.unwrapTransportException(te) : e;
        if (TransportActions.isShardNotAvailableException(e)) {
            var ex = NoShardAvailableActionException.forOnShardFailureWrapper(e.getMessage());
            ex.setShard(shardId);
            return ex;
        } else {
            return e;
        }
    }

    /**
     * Tells whether the target node could not be reached. Another copy of the shards may then serve them, so the shards are resolved
     * again, and the node is left out of what these shards resolve to.
     * <p>
     * This only works on the failure as the transport delivered it, before {@link #unwrapFailure} or a {@link ComputeListener} took the
     * wrapper off. A {@link ConnectTransportException} that the target sends back, inside a {@code RemoteTransportException}, is
     * about a connection of the target to some other node, so it does not count; unwrapped, it would look like a lost connection to
     * the target.
     * <p>
     * A request that could not be sent arrives inside a {@link SendRequestTransportException}, around the reason it was not sent: the
     * target could not be reached if that reason is a {@link ConnectTransportException}. A coordinator that is itself closing fails
     * its pending requests inside the same wrapper, around a failure of its own, which says nothing about the target.
     */
    static NodeFailure classifyNodeFailure(Exception e) {
        if (e instanceof ConnectTransportException
            || (e instanceof SendRequestTransportException && e.getCause() instanceof ConnectTransportException)) {
            return NodeFailure.UNREACHABLE;
        }
        return NodeFailure.OTHER;
    }

    /**
     * For the failure of the data node request. Without partial results no failure of this request says anything about the node: it
     * has cancelled the query already, through the {@link ComputeListener} of the request, and resolving the shards again would only
     * start work on another node that the cancellation then has to stop.
     */
    static NodeFailure classifyDataRequestFailure(Exception e, boolean allowPartialResults) {
        return allowPartialResults ? classifyNodeFailure(e) : NodeFailure.OTHER;
    }

    /**
     * @param sentCopy the copy the failed request went to, or {@code null} if the routing showed none on its node
     */
    private void trackShardLevelFailure(
        ShardId shardId,
        boolean fatal,
        Exception originalEx,
        @Nullable SentCopy sentCopy,
        NodeFailure nodeFailure
    ) {
        final Exception e = unwrapFailure(shardId, originalEx);
        final boolean isTaskCanceledException = ExceptionsHelper.unwrap(e, TaskCancelledException.class) != null;
        final boolean isCircuitBreakerException = ExceptionsHelper.unwrap(e, CircuitBreakingException.class) != null;
        final boolean resolvable = switch (nodeFailure) {
            case UNREACHABLE -> true;
            case OTHER -> e instanceof NoShardAvailableActionException;
        };
        if (sentCopy != null) {
            triedCopies.computeIfAbsent(shardId, ignored -> ConcurrentCollections.newConcurrentMap())
                .put(sentCopy.allocationId, sentCopy.active);
        }
        // A node that could not be reached, without holding results, sends the shard elsewhere, and the failure of an earlier copy
        // says more than this one. If the node may hold results the shard fails here, with this failure.
        final boolean retriedElsewhere = nodeFailure == NodeFailure.UNREACHABLE && fatal == false;
        shardFailures.compute(shardId, (k, current) -> {
            boolean mergedFatal = fatal || isTaskCanceledException || isCircuitBreakerException;
            return current == null
                ? new ShardFailure(mergedFatal, resolvable, e)
                : new ShardFailure(
                    mergedFatal || current.fatal,
                    // a shard is resolved again only if every failure seen for it allows that
                    resolvable && current.resolvable,
                    // Retain only one meaningful exception and avoid suppressing previous failures to minimize memory usage,
                    // especially when handling many shards.
                    isTaskCanceledException || e instanceof NoShardAvailableActionException || retriedElsewhere ? current.failure : e
                );
        });
    }

    /**
     * Result from {@link #searchShards(Set, ActionListener)} where can_match is performed to
     * determine what shards can be skipped and which target nodes are needed for running the ES|QL query
     *
     * @param shards        List of target shards to perform the ES|QL query on
     * @param totalShards   Total number of shards (from can_match phase), including skipped shards
     * @param skippedShards Number of skipped shards (from can_match phase)
     */
    record TargetShards(Map<ShardId, TargetShard> shards, int totalShards, int skippedShards) {
        TargetShard getShard(ShardId shardId) {
            return shards.get(shardId);
        }
    }

    /**
     * Information required to send requests for a shard with this shardId.
     * Note that {@link SplitShardCountSummary} value should never change, it is important for resharding feature to work.
     */
    record TargetShard(
        ShardId shardId,
        List<DiscoveryNode> remainingNodes,
        AliasFilter aliasFilter,
        SplitShardCountSummary splitShardCountSummary
    ) {}

    record NodeRequest(DiscoveryNode node, List<DataNodeRequest.Shard> shards, Map<Index, AliasFilter> aliasFilters) {}

    /**
     * @param fatal      the shard is not tried again
     * @param resolvable the shard may be resolved again once its remaining copies have been tried: every failure seen for it was a
     *                   {@link NoShardAvailableActionException}, or said that its node was {@link NodeFailure#UNREACHABLE unreachable}
     */
    private record ShardFailure(boolean fatal, boolean resolvable, Exception failure) {}

    private static boolean isRetryableFailure(ShardFailure failure) {
        return failure != null && failure.fatal == false && failure.resolvable;
    }

    /**
     * What the routing says about a searchable copy, which decides whether a retry may go to it.
     */
    enum CopyState {
        /** Started, or relocating away: the copy the routing sends searches to. */
        ACTIVE,
        /**
         * The copy a relocating one is moving to. It is a candidate although it has not started: by the time the source answers
         * "not available" the hand-off is often done, and the target answers before the state that shows it started is applied here.
         */
        RELOCATION_TARGET
    }

    /**
     * One searchable copy as the routing lists it.
     *
     * @param allocationId the allocation id of the copy, which a relocation target keeps when it starts. It tells a copy that was
     *                     tried from a new one on the same node.
     */
    record ShardCopy(DiscoveryNode node, String allocationId, CopyState state) {}

    /**
     * The copy a request was sent to, as the applied state showed it when the request was sent. It is recorded then and read when
     * the request fails, since by that time the routing may show another copy on the node, or the same one started.
     *
     * @param active whether the routing showed the copy active; a copy that failed while it was a relocation target is tried again
     *               once it is active
     */
    record SentCopy(String allocationId, boolean active) {}

    /**
     * The nodes of the copies that were not tried: the active ones first, then the relocation targets.
     *
     * @param copies the copies of the shard as {@link #resolve} lists them
     * @param tried  the copies that failed as unavailable, see {@link #triedCopies}
     */
    static List<DiscoveryNode> untriedCopies(List<ShardCopy> copies, Map<String, Boolean> tried) {
        List<DiscoveryNode> nodes = new ArrayList<>();
        for (ShardCopy copy : copies) {
            Boolean activeWhenTried = tried.get(copy.allocationId);
            if (activeWhenTried == null || (activeWhenTried == false && copy.state == CopyState.ACTIVE)) {
                nodes.add(copy.node);
            }
        }
        return nodes;
    }

    private static List<DiscoveryNode> reachable(List<DiscoveryNode> nodes, Set<DiscoveryNode> unreachable) {
        return nodes.stream().filter(node -> unreachable.contains(node) == false).toList();
    }

    /** The nodes of the active copies, which is what a shard whose copies were all tried is retried on. */
    private static List<DiscoveryNode> activeCopies(List<ShardCopy> copies) {
        return copies.stream().filter(copy -> copy.state == CopyState.ACTIVE).map(ShardCopy::node).toList();
    }

    /**
     * Selects the next nodes to send requests to. Limits to at most one outstanding request per node.
     * If there is already a request in-flight to a node, another request will not be sent to the same node
     * until the first request completes. Instead, the next node in the remaining nodes will be tried.
     */
    private List<NodeRequest> selectNodeRequests(TargetShards targetShards) {
        assert sendingLock.isHeldByCurrentThread();
        final Map<DiscoveryNode, List<DataNodeRequest.Shard>> nodeToShardMetadata = new LinkedHashMap<>();
        final Iterator<ShardId> shardsIt = pendingShardIds.iterator();

        while (shardsIt.hasNext()) {
            ShardId shardId = shardsIt.next();
            ShardFailure failure = shardFailures.get(shardId);
            if (failure != null && failure.fatal) {
                shardsIt.remove();
                continue;
            }
            TargetShard shard = targetShards.getShard(shardId);
            Iterator<DiscoveryNode> nodesIt = shard.remainingNodes.iterator();
            while (nodesIt.hasNext()) {
                DiscoveryNode node = nodesIt.next();
                List<DataNodeRequest.Shard> pendingRequest = nodeToShardMetadata.get(node);
                if (pendingRequest != null) {
                    pendingRequest.add(new DataNodeRequest.Shard(shard.shardId, shard.splitShardCountSummary));
                    nodesIt.remove();
                    shardsIt.remove();
                    break;
                }

                if (concurrentRequests == null || concurrentRequests.tryAcquire()) {
                    if (nodePermits.computeIfAbsent(node, n -> new Semaphore(1)).tryAcquire()) {
                        pendingRequest = new ArrayList<>();
                        pendingRequest.add(new DataNodeRequest.Shard(shard.shardId, shard.splitShardCountSummary));
                        nodeToShardMetadata.put(node, pendingRequest);

                        nodesIt.remove();
                        shardsIt.remove();

                        break;
                    } else if (concurrentRequests != null) {
                        concurrentRequests.release();
                    }
                }
            }
        }

        final List<NodeRequest> nodeRequests = new ArrayList<>(nodeToShardMetadata.size());
        for (var entry : nodeToShardMetadata.entrySet()) {
            var node = entry.getKey();
            var shards = entry.getValue();
            Map<Index, AliasFilter> aliasFilters = new HashMap<>();
            for (DataNodeRequest.Shard shard : shards) {
                var aliasFilter = targetShards.getShard(shard.shardId()).aliasFilter;
                if (aliasFilter != null) {
                    aliasFilters.put(shard.shardId().getIndex(), aliasFilter);
                }
            }
            nodeRequests.add(new NodeRequest(node, shards, aliasFilters));
        }
        return nodeRequests;
    }

    /**
     * Performs can_match and find the target nodes for the given target indices and filter.
     * <p>
     * Ideally, the search_shards API should be called before the field-caps API; however, this can lead
     * to a situation where the column structure (i.e., matched data types) differs depending on the query.
     */
    void searchShards(Set<String> concreteIndices, ActionListener<TargetShards> listener) {
        ActionListener<SearchShardsResponse> searchShardsListener = listener.map(resp -> {
            Map<String, DiscoveryNode> nodes = newHashMap(resp.getNodes().size());
            for (DiscoveryNode node : resp.getNodes()) {
                nodes.put(node.getId(), node);
            }
            int totalShards = resp.getNumSkippedShards();
            int skippedShards = resp.getNumSkippedShards();
            Map<ShardId, TargetShard> shards = newHashMap(resp.getGroups().size());
            for (SearchShardsGroup group : resp.getGroups()) {
                var shardId = group.shardId();
                if (concreteIndices.contains(shardId.getIndexName()) == false) {
                    continue;
                }
                totalShards++;
                if (group.skipped()) {
                    skippedShards++;
                    continue;
                }
                List<DiscoveryNode> allocatedNodes = new ArrayList<>(group.allocatedNodes().size());
                for (String n : group.allocatedNodes()) {
                    allocatedNodes.add(nodes.get(n));
                }
                AliasFilter aliasFilter = resp.getAliasFilters().get(shardId.getIndex().getUUID());
                shards.put(shardId, new TargetShard(shardId, allocatedNodes, aliasFilter, group.splitShardCountSummary()));
            }
            return new TargetShards(shards, totalShards, skippedShards);
        });
        transportService.sendChildRequest(
            transportService.getLocalNode(),
            EsqlSearchShardsAction.TYPE.name(),
            searchShardsRequest(anySliceEnabled(concreteIndices)),
            rootTask,
            TransportRequestOptions.EMPTY,
            new ActionListenerResponseHandler<>(searchShardsListener, SearchShardsResponse::new, searchExecutor)
        );
    }

    /**
     * The request that resolves the shards to query. A slice is the routing value of its documents, so the slices only
     * target the shards that hold them. Shard resolution rejects slices when no index is slice-enabled, so they are left
     * out then: the filter on {@code _slice} matches nothing on such an index.
     */
    SearchShardsRequest searchShardsRequest(boolean anySliceEnabled) {
        final boolean routeBySlice = anySliceEnabled && slices.isRestricted();
        return new SearchShardsRequest(
            originalIndices.indices(),
            originalIndices.indicesOptions(),
            requestFilter,
            routeBySlice ? slices.toRouting() : null,
            routeBySlice,
            null,
            true, // unavailable_shards will be handled by the sender
            clusterAlias
        );
    }

    /**
     * Whether any of the indices is slice-enabled.
     */
    private boolean anySliceEnabled(Set<String> concreteIndices) {
        if (slices.isRestricted() == false) {
            return false;
        }
        var project = projectResolver.getProjectMetadata(clusterService.state());
        for (String concreteIndex : concreteIndices) {
            var indexMetadata = project.index(concreteIndex);
            if (indexMetadata != null && IndexSettings.SLICE_ENABLED.get(indexMetadata.getSettings())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Attempts to resolve shards locations after they have been moved
     */
    Map<ShardId, List<ShardCopy>> resolveShards(Set<ShardId> shardIds) {
        return resolve(clusterService.state(), projectId, shardIds);
    }

    /**
     * The searchable copies of the shards in the routing of the project: the active ones in routing order, then the target of each
     * relocating one. Neither throws nor consults the thread context. There is no entry for a shard whose index or shard table the
     * state does not have, as for all of them when it does not have the project. A copy on a node the state does not list is left
     * out.
     */
    static Map<ShardId, List<ShardCopy>> resolve(ClusterState state, ProjectId projectId, Set<ShardId> shardIds) {
        RoutingTable routingTable = state.globalRoutingTable().routingTables().get(projectId);
        if (routingTable == null) {
            return Map.of();
        }
        Map<ShardId, List<ShardCopy>> result = new HashMap<>();
        for (ShardId shardId : shardIds) {
            IndexShardRoutingTable shardTable = shardTable(routingTable, shardId);
            if (shardTable == null) {
                continue;
            }
            List<ShardCopy> copies = new ArrayList<>();
            List<ShardRouting> routings = searchableCopies(shardTable);
            for (ShardRouting shard : routings) {
                if (shard.active()) {
                    addCopy(state, copies, shard, CopyState.ACTIVE);
                }
            }
            for (ShardRouting shard : routings) {
                if (shard.relocating()) {
                    addCopy(state, copies, shard.getTargetRelocatingShard(), CopyState.RELOCATION_TARGET);
                }
            }
            result.put(shardId, copies);
        }
        return result;
    }

    private static void addCopy(ClusterState state, List<ShardCopy> copies, ShardRouting shard, CopyState copyState) {
        DiscoveryNode node = state.nodes().get(shard.currentNodeId());
        if (node != null) {
            copies.add(new ShardCopy(node, shard.allocationId().getId(), copyState));
        }
    }

    @Nullable
    private static IndexShardRoutingTable shardTable(RoutingTable routingTable, ShardId shardId) {
        IndexRoutingTable index = routingTable.index(shardId.getIndex());
        return index == null ? null : index.shard(shardId.id());
    }

    /** The copies whose role allows a search: the only ones that are resolved to, and so the only ones recorded as tried. */
    private static List<ShardRouting> searchableCopies(IndexShardRoutingTable shardTable) {
        return shardTable.allShards().filter(ShardRouting::isSearchable).toList();
    }

    /**
     * The copy of the shard that a request to the node goes to in the applied state: the active searchable copy on the node, or the
     * target of a relocation of a searchable copy to it, which is not active. {@code null} if the state shows none, e.g. for a
     * deleted index.
     * <p>
     * Overridable so that the legacy test harness can return {@code new SentCopy(node.getId(), true)}: the older tests publish no
     * routing, and with a copy recorded per node they still pin the fallback of a stall to the active copies.
     */
    @Nullable
    SentCopy sentCopy(ClusterState applied, ShardId shardId, DiscoveryNode node) {
        RoutingTable routingTable = applied.globalRoutingTable().routingTables().get(projectId);
        IndexShardRoutingTable shardTable = routingTable == null ? null : shardTable(routingTable, shardId);
        if (shardTable == null) {
            return null;
        }
        for (ShardRouting shard : searchableCopies(shardTable)) {
            if (node.getId().equals(shard.currentNodeId()) && shard.active()) {
                return new SentCopy(shard.allocationId().getId(), true);
            }
            if (shard.relocating()) {
                ShardRouting target = shard.getTargetRelocatingShard();
                if (node.getId().equals(target.currentNodeId())) {
                    return new SentCopy(target.allocationId().getId(), false);
                }
            }
        }
        return null;
    }
}
