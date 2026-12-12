/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.allocator;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateTaskExecutor;
import org.elasticsearch.cluster.ClusterStateTaskListener;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.routing.allocation.AllocationService.RerouteStrategy;
import org.elasticsearch.cluster.routing.allocation.NodeAllocationStatsAndWeightsCalculator;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.cluster.routing.allocation.RoutingExplanations;
import org.elasticsearch.cluster.routing.allocation.ShardAllocationDecision;
import org.elasticsearch.cluster.routing.allocation.command.AllocationCommand;
import org.elasticsearch.cluster.routing.allocation.command.AllocationCommands;
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.MasterService;
import org.elasticsearch.cluster.service.MasterServiceTaskQueue;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.metrics.CounterMetric;
import org.elasticsearch.common.metrics.MeanMetric;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * A {@link ShardsAllocator} which asynchronously refreshes the desired balance held by the {@link DesiredBalanceComputer} and then takes
 * steps towards the desired balance using the {@link DesiredBalanceReconciler}.
 */
public class DesiredBalanceShardsAllocator implements ShardsAllocator {

    private static final Logger logger = LogManager.getLogger(DesiredBalanceShardsAllocator.class);

    private final ShardsAllocator delegateAllocator;
    private final ThreadPool threadPool;
    /**
     * This is a callback to run {@link AllocationService#executeWithRoutingAllocation(ClusterState, String, RerouteStrategy)}, which
     * produces a new ClusterState with the changes made by {@link DesiredBalanceReconciler#reconcile}. The {@link RerouteStrategy} provided
     * to the callback calls into {@link #desiredBalanceReconciler} for the changes. The {@link #masterServiceTaskQueue} will publish the
     * new cluster state after the cluster state is constructed by the {@link ReconcileDesiredBalanceExecutor}.
     */
    private final DesiredBalanceReconcilerAction reconciler;
    private final DesiredBalanceComputer desiredBalanceComputer;
    /**
     * Reconciliation ({@link DesiredBalanceReconciler#reconcile(DesiredBalance, RoutingAllocation)}) takes the {@link DesiredBalance}
     * output of {@link DesiredBalanceComputer#compute} and identifies how shards need to be added, moved or removed to go from the current
     * cluster shard allocation to the new desired allocation.
     */
    private final DesiredBalanceReconciler desiredBalanceReconciler;
    private final ContinuousComputation<DesiredBalanceInput> desiredBalanceComputation;
    /**
     * Saves and runs listeners after DesiredBalance computations complete.
     */
    private final PendingListenersQueue pendingListenersQueue;
    /**
     * Each reroute request gets assigned a monotonically increasing sequence number. Many reroute requests may arrive before the balancer
     * asynchronously runs a computation. The balancer will use the latest request and save this sequence number to track back to the
     * request.
     */
    private final AtomicLong indexGenerator = new AtomicLong(-1);
    private final ConcurrentLinkedQueue<List<MoveAllocationCommand>> pendingDesiredBalanceMoves = new ConcurrentLinkedQueue<>();
    private final MasterServiceTaskQueue<ReconcileDesiredBalanceTask> masterServiceTaskQueue;
    private final AtomicReference<DesiredBalance> currentDesiredBalanceRef = new AtomicReference<>(DesiredBalance.NOT_MASTER);
    private volatile boolean resetCurrentDesiredBalance = false;
    private final Set<String> processedNodeShutdowns = new HashSet<>();

    private volatile RecoveryDirectCancellationCallback recoveryCancellationCallback = RecoveryDirectCancellationCallback.NO_OP;

    private final NodeAllocationStatsAndWeightsCalculator nodeAllocationStatsAndWeightsCalculator;
    private final DesiredBalanceMetrics desiredBalanceMetrics;
    private final AllocationBalancingRoundMetrics balancingRoundMetrics;
    /**
     * Manages balancer round results in order to report on the balancer activity in a configurable manner.
     */
    private final AllocationBalancingRoundSummaryService balancerRoundSummaryService;

    // stats
    protected final CounterMetric computationsSubmitted = new CounterMetric();
    protected final CounterMetric computationsExecuted = new CounterMetric();
    protected final CounterMetric computationsConverged = new CounterMetric();
    protected final MeanMetric computedShardMovements = new MeanMetric();
    protected final CounterMetric cumulativeComputationTime = new CounterMetric();
    protected final CounterMetric cumulativeReconciliationTime = new CounterMetric();

    @FunctionalInterface
    public interface DesiredBalanceReconcilerAction {
        ClusterState apply(ClusterState clusterState, RerouteStrategy rerouteStrategy);
    }

    @FunctionalInterface
    public interface RecoveryDirectCancellationCallback {
        RecoveryDirectCancellationCallback NO_OP = (desiredBalance, routingAllocation, convergedWithLatestInput) -> {};

        void apply(DesiredBalance desiredBalance, RoutingAllocation routingAllocation, boolean convergedWithLatestInput);
    }

    @FunctionalInterface
    public interface ShardAllocationExplainer {
        ShardAllocationDecision explain(ShardRouting shard, RoutingAllocation allocation);
    }

    public void setRecoveryDirectCancellationCallback(RecoveryDirectCancellationCallback recoveryCancellationCallback) {
        assert this.recoveryCancellationCallback == RecoveryDirectCancellationCallback.NO_OP
            : "direct cancellation action should only be set once";
        this.recoveryCancellationCallback = recoveryCancellationCallback;
    }

    public DesiredBalanceShardsAllocator(
        ClusterSettings clusterSettings,
        ShardsAllocator delegateAllocator,
        ThreadPool threadPool,
        ClusterService clusterService,
        DesiredBalanceReconcilerAction reconciler,
        NodeAllocationStatsAndWeightsCalculator nodeAllocationStatsAndWeightsCalculator,
        ShardAllocationExplainer shardAllocationExplainer,
        DesiredBalanceMetrics desiredBalanceMetrics,
        AllocationBalancingRoundMetrics balancingRoundMetrics,
        ShardRelocationOrder shardRelocationOrder
    ) {
        this(
            delegateAllocator,
            threadPool,
            clusterService,
            new DesiredBalanceComputer(clusterSettings, threadPool, delegateAllocator, shardAllocationExplainer),
            reconciler,
            nodeAllocationStatsAndWeightsCalculator,
            desiredBalanceMetrics,
            balancingRoundMetrics,
            shardRelocationOrder
        );
    }

    public DesiredBalanceShardsAllocator(
        ShardsAllocator delegateAllocator,
        ThreadPool threadPool,
        ClusterService clusterService,
        DesiredBalanceComputer desiredBalanceComputer,
        DesiredBalanceReconcilerAction reconciler,
        NodeAllocationStatsAndWeightsCalculator nodeAllocationStatsAndWeightsCalculator,
        DesiredBalanceMetrics desiredBalanceMetrics,
        AllocationBalancingRoundMetrics balancingRoundMetrics,
        ShardRelocationOrder shardRelocationOrder
    ) {
        this.desiredBalanceMetrics = desiredBalanceMetrics;
        this.balancingRoundMetrics = balancingRoundMetrics;
        this.nodeAllocationStatsAndWeightsCalculator = nodeAllocationStatsAndWeightsCalculator;
        this.balancerRoundSummaryService = new AllocationBalancingRoundSummaryService(
            threadPool,
            clusterService.getClusterSettings(),
            balancingRoundMetrics
        );
        this.delegateAllocator = delegateAllocator;
        this.threadPool = threadPool;
        this.reconciler = reconciler;
        this.desiredBalanceComputer = desiredBalanceComputer;
        this.desiredBalanceReconciler = new DesiredBalanceReconciler(clusterService.getClusterSettings(), threadPool, shardRelocationOrder);
        this.desiredBalanceComputation = new ContinuousComputation<>(threadPool.generic()) {

            @Override
            protected void processInput(DesiredBalanceInput desiredBalanceInput) {
                processNodeShutdowns(desiredBalanceInput.routingAllocation().getClusterState());

                long index = desiredBalanceInput.index();
                logger.debug("Starting desired balance computation for [{}]", index);

                final DesiredBalance initialDesiredBalance = getInitialDesiredBalance();
                if (initialDesiredBalance == DesiredBalance.NOT_MASTER) {
                    logger.debug("Abort desired balance computation because node is no longer master");
                    return;
                }

                final var previousDesiredBalance = new AtomicReference<DesiredBalance>();
                final long computationStartMillis = threadPool.rawRelativeTimeInMillis();
                final long iterationsBefore = desiredBalanceComputer.iterations.sum();
                final long shardMovementsBefore = computedShardMovements.sum();
                recordTime(
                    cumulativeComputationTime,
                    // We set currentDesiredBalance back to INITIAL when the node stands down as master in onNoLongerMaster.
                    // However, it is possible that we revert the effect here by setting it again since the computation is async
                    // and does not check whether the node is master. This should have little to no practical impact. But it may
                    // lead to unexpected behaviours for tests. See also https://github.com/elastic/elasticsearch/pull/116904
                    () -> previousDesiredBalance.set(
                        setCurrentDesiredBalance(
                            desiredBalanceComputer.compute(
                                initialDesiredBalance,
                                desiredBalanceInput,
                                pendingDesiredBalanceMoves,
                                this::isFresh
                            )
                        )
                    )
                );
                computationsExecuted.inc();

                final DesiredBalance currentDesiredBalance = currentDesiredBalanceRef.get();
                final boolean discarded = currentDesiredBalance == DesiredBalance.NOT_MASTER
                    || currentDesiredBalance == DesiredBalance.BECOME_MASTER_INITIAL;
                if (discarded == false) {
                    // a discarded result has no meaningful finish reason or moves, so it is not recorded
                    desiredBalanceMetrics.recordComputation(
                        currentDesiredBalance.finishReason(),
                        threadPool.rawRelativeTimeInMillis() - computationStartMillis,
                        desiredBalanceComputer.iterations.sum() - iterationsBefore,
                        computedShardMovements.sum() - shardMovementsBefore
                    );
                }
                if (discarded) {
                    logger.debug(
                        () -> Strings.format(
                            "Desired balance computation for [%s] is discarded since master has concurrently changed. "
                                + "Current desiredBalance=[%s]",
                            index,
                            currentDesiredBalance
                        )
                    );
                } else if (currentDesiredBalance.finishReason() == DesiredBalance.ComputationFinishReason.STOP_EARLY) {
                    logger.debug(
                        "Desired balance computation for [{}] terminated early with partial result, scheduling reconciliation",
                        index
                    );
                    // We cancel even on a partial (not-yet-converged) balance to avoid delaying freeing recovery slots
                    // on data nodes. This is consistent with reconciling on the same partial balance below. The
                    // cancellation service restricts which recoveries it cancels when the balance has not converged.
                    //
                    // Skip the restricted pass if the assignments did not change. It never escalates a cancellation, so
                    // a rerun on the same assignments can only find something new if a canRemain decision flipped
                    // without any assignment change. The cause of such a flip (e.g. a shutdown or an allocation filter)
                    // usually moves other shards too (so `hasChanges` is true), and the unconditional full pass on
                    // convergence covers the remaining cases.
                    if (DesiredBalance.hasChanges(previousDesiredBalance.get(), currentDesiredBalance)) {
                        final RoutingAllocation currentAllocation = desiredBalanceInput.routingAllocation().immutableClone();
                        recoveryCancellationCallback.apply(currentDesiredBalance, currentAllocation, false);
                    }
                    submitReconcileTask(currentDesiredBalance);
                    var newInput = DesiredBalanceInput.create(indexGenerator.incrementAndGet(), desiredBalanceInput.routingAllocation());
                    desiredBalanceComputation.compareAndEnqueue(desiredBalanceInput, newInput);
                } else if (isFresh(desiredBalanceInput)) {
                    logger.debug("Desired balance computation for [{}] is completed, scheduling reconciliation", index);
                    computationsConverged.inc();

                    // Unlike the non-converged branches, run the full cancellation pass even if the assignments did not
                    // change. The same assignments may previously only have been seen by the restricted pass (e.g. when
                    // they were computed from an input that was then superseded), and `canRemain` decisions may have
                    // changed without the assignments changing.
                    //
                    // TODO: A reconcile round from a recent balance could be in progress while a new balance gets computed,
                    // in which case the currentAllocation captured below could miss an initializing shard created by
                    // that concurrent reconciliation. This is not a correctness problem, as recovery cancellation
                    // is best-effort, but we should find a way to catch those cases.
                    final RoutingAllocation currentAllocation = desiredBalanceInput.routingAllocation().immutableClone();
                    recoveryCancellationCallback.apply(currentDesiredBalance, currentAllocation, true);
                    submitReconcileTask(currentDesiredBalance);
                } else {
                    logger.debug("Desired balance computation for [{}] is superseded by newer input", index);
                    // Trigger cancellation even if the desired balance computation got superseded by a newer input.
                    // On a large busy cluster with a steady stream of new input (e.g. during a rolling upgrade) a
                    // computation may not converge for a long time. As for STOP_EARLY above, the cancellation service
                    // restricts which recoveries it cancels, and the pass is skipped if the assignments did not change.
                    if (DesiredBalance.hasChanges(previousDesiredBalance.get(), currentDesiredBalance)) {
                        final RoutingAllocation currentAllocation = desiredBalanceInput.routingAllocation().immutableClone();
                        recoveryCancellationCallback.apply(currentDesiredBalance, currentAllocation, false);
                    }
                }
            }

            private DesiredBalance getInitialDesiredBalance() {
                final DesiredBalance currentDesiredBalance = currentDesiredBalanceRef.get();
                if (resetCurrentDesiredBalance) {
                    logger.info("Resetting current desired balance");
                    resetCurrentDesiredBalance = false;
                    return currentDesiredBalance == DesiredBalance.NOT_MASTER
                        ? DesiredBalance.NOT_MASTER
                        : new DesiredBalance(currentDesiredBalance.lastConvergedIndex(), Map.of());
                } else {
                    return currentDesiredBalance;
                }
            }

            @Override
            public String toString() {
                return "DesiredBalanceShardsAllocator#allocate";
            }
        };
        this.pendingListenersQueue = new PendingListenersQueue();
        this.masterServiceTaskQueue = clusterService.createTaskQueue(
            "reconcile-desired-balance",
            Priority.URGENT,
            new ReconcileDesiredBalanceExecutor()
        );
        clusterService.addListener(event -> {
            if (event.localNodeMaster() == false) {
                onNoLongerMaster();
            }
            // NB if re-elected in a new term without an intervening not-master state, no need to call onNoLongerMaster(): the re-election
            // always triggers a reroute() which ensures any pending listeners/move-commands are eventually processed and nothing else needs
            // resetting.

            if (event.localNodeMaster() != event.previousState().nodes().isLocalNodeElectedMaster()) {
                // Only update on change, to minimise volatile writes
                desiredBalanceMetrics.setNodeIsMaster(event.localNodeMaster());
            }
        });
    }

    @Override
    public ShardAllocationDecision explainShardAllocation(ShardRouting shard, RoutingAllocation allocation) {
        return delegateAllocator.explainShardAllocation(shard, allocation);
    }

    @Override
    public Function<ShardRouting, ShardAllocationDecision> explainShardAllocationFunction(RoutingAllocation allocation) {
        return delegateAllocator.explainShardAllocationFunction(allocation);
    }

    @Override
    public void allocate(RoutingAllocation allocation) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void allocate(RoutingAllocation allocation, ActionListener<Void> listener) {
        assert MasterService.assertMasterUpdateOrTestThread() : Thread.currentThread().getName();
        assert allocation.ignoreDisable() == false;

        computationsSubmitted.inc();

        var index = indexGenerator.incrementAndGet();
        logger.debug("Executing allocate for [{}]", index);
        // This captures the listener even if the surrounding cluster state update fails (e.g. it is not committed because the master
        // steps down). The listener is then still completed by a later convergence or failed by onNoLongerMaster, so callers must
        // handle it completing independently of the outcome of the cluster state update.
        pendingListenersQueue.add(index, listener);
        // This can only run on master, so unset not-master if exists
        if (currentDesiredBalanceRef.compareAndSet(DesiredBalance.NOT_MASTER, DesiredBalance.BECOME_MASTER_INITIAL)) {
            logger.debug("initialized desired balance for becoming master");
        }
        desiredBalanceComputation.onNewInput(DesiredBalanceInput.create(index, allocation));

        if (allocation.globalRoutingTable().hasIndices() == false) {
            logger.debug("No eager reconciliation needed for empty routing table");
            return;
        }
        // Starts reconciliation towards desired balance that might have not been updated with a recent calculation yet.
        // This is fine as balance should have incremental rather than radical changes.
        // This should speed up achieving the desired balance in cases current state is still different from it (due to THROTTLING).
        reconcile(currentDesiredBalanceRef.get(), allocation);
    }

    private void processNodeShutdowns(ClusterState clusterState) {
        final var nodes = clusterState.nodes();
        final var nodeShutdowns = clusterState.metadata().nodeShutdowns();
        // If we remove a shutdown marker from a node, but it is still in the cluster, we'd need a reset.
        boolean reset = processedNodeShutdowns.stream()
            .anyMatch(nodeId -> nodeShutdowns.contains(nodeId) == false && nodes.get(nodeId) != null);
        // Clean up processed shutdowns that are removed from the cluster metadata
        processedNodeShutdowns.removeIf(nodeId -> nodeShutdowns.contains(nodeId) == false);

        for (var shutdown : nodeShutdowns.getAll().entrySet()) {
            if (shutdown.getValue().getType() != SingleNodeShutdownMetadata.Type.RESTART) {
                reset |= processedNodeShutdowns.add(shutdown.getKey());
            }
        }
        if (reset) {
            resetDesiredBalance();
        }
    }

    @Override
    public RoutingExplanations execute(RoutingAllocation allocation, AllocationCommands commands, boolean explain, boolean retryFailed) {
        var explanations = ShardsAllocator.super.execute(allocation, commands, explain, retryFailed);
        var moves = getMoveCommands(commands);
        if (moves.isEmpty() == false) {
            pendingDesiredBalanceMoves.add(moves);
        }
        return explanations;
    }

    private static List<MoveAllocationCommand> getMoveCommands(AllocationCommands commands) {
        var moves = new ArrayList<MoveAllocationCommand>();
        for (AllocationCommand command : commands.commands()) {
            if (command instanceof MoveAllocationCommand move) {
                moves.add(move);
            }
        }
        return moves;
    }

    private DesiredBalance setCurrentDesiredBalance(DesiredBalance newDesiredBalance) {
        while (true) {
            final var oldDesiredBalance = currentDesiredBalanceRef.get();
            if (oldDesiredBalance == DesiredBalance.NOT_MASTER) {
                logger.debug("discard desired balance for [{}] since node is no longer master", newDesiredBalance.lastConvergedIndex());
                return DesiredBalance.NOT_MASTER;
            }

            if (currentDesiredBalanceRef.compareAndSet(oldDesiredBalance, newDesiredBalance)) {
                balancerRoundSummaryService.addBalancerRoundSummary(oldDesiredBalance, newDesiredBalance);
                if (logger.isTraceEnabled()) {
                    var diff = DesiredBalance.hasChanges(oldDesiredBalance, newDesiredBalance)
                        ? "Diff: " + DesiredBalance.humanReadableDiff(oldDesiredBalance, newDesiredBalance)
                        : "No changes";
                    logger.trace("Desired balance updated: {}. {}", newDesiredBalance, diff);
                } else {
                    logger.debug("Desired balance updated for [{}]", newDesiredBalance.lastConvergedIndex());
                }
                computedShardMovements.inc(DesiredBalance.shardMovements(oldDesiredBalance, newDesiredBalance));
                return oldDesiredBalance;
            }
        }
    }

    /**
     * Submits the desired balance to be reconciled (applies the desired changes to the routing table) and creates and publishes a new
     * cluster state. The data nodes will receive and apply the new cluster state to start/move/remove shards.
     */
    protected void submitReconcileTask(DesiredBalance desiredBalance) {
        masterServiceTaskQueue.submitTask("reconcile-desired-balance", new ReconcileDesiredBalanceTask(desiredBalance), null);
    }

    protected void reconcile(DesiredBalance desiredBalance, RoutingAllocation allocation) {
        if (logger.isTraceEnabled()) {
            logger.trace("Reconciling desired balance: {}", desiredBalance);
        } else {
            logger.debug("Reconciling desired balance for [{}]", desiredBalance.lastConvergedIndex());
        }
        recordTime(cumulativeReconciliationTime, () -> {
            final var allocationStats = desiredBalanceReconciler.reconcile(desiredBalance, allocation);
            final var desiredBalanceStats = getStats();
            updateDesiredBalanceMetrics(desiredBalance, allocation, allocationStats, desiredBalanceStats);
        });

        if (logger.isTraceEnabled()) {
            logger.trace("Reconciled desired balance: {}", desiredBalance);
        } else {
            logger.debug("Reconciled desired balance for [{}]", desiredBalance.lastConvergedIndex());
        }
    }

    private RerouteStrategy createReconcileAllocationAction(DesiredBalance desiredBalance) {
        return new RerouteStrategy() {
            @Override
            public void removeDelayMarkers(RoutingAllocation allocation) {
                // it is possible that desired balance is computed before some delayed allocations are expired but reconciled after.
                // If delayed markers are removed during reconciliation then
                // * shards are not assigned anyway as balance is not computed for them
                // * followup reroute is not scheduled to allocate them
                // for this reason we should keep delay markers during reconciliation
            }

            @Override
            public void execute(RoutingAllocation allocation) {
                reconcile(desiredBalance, allocation);
            }
        };
    }

    public DesiredBalance getDesiredBalance() {
        return currentDesiredBalanceRef.get();
    }

    public void resetDesiredBalance() {
        resetCurrentDesiredBalance = true;
    }

    /**
     * Used as the argument for the {@code ensureNotCancelled} {@code Runnable} when calling the
     * {@code nodeAllocationStatsAndWeightsCalculator} since there is no cancellation mechanism when called from
     * {@code updateDesiredBalanceMetrics()}.
     */
    private static final Runnable NEVER_CANCELLED = () -> {};

    private void updateDesiredBalanceMetrics(
        DesiredBalance desiredBalance,
        RoutingAllocation routingAllocation,
        DesiredBalanceMetrics.AllocationStats allocationStats,
        DesiredBalanceStats desiredBalanceStats
    ) {
        var nodesStatsAndWeights = nodeAllocationStatsAndWeightsCalculator.nodesAllocationStatsAndWeights(
            routingAllocation.metadata(),
            routingAllocation.routingNodes(),
            routingAllocation.clusterInfo(),
            NEVER_CANCELLED,
            desiredBalance
        );
        Map<DiscoveryNode, NodeAllocationStatsAndWeightsCalculator.NodeAllocationStatsAndWeight> filteredNodeAllocationStatsAndWeights =
            new HashMap<>(nodesStatsAndWeights.size());
        for (var nodeStatsAndWeight : nodesStatsAndWeights.entrySet()) {
            var node = routingAllocation.nodes().get(nodeStatsAndWeight.getKey());
            if (node != null) {
                filteredNodeAllocationStatsAndWeights.put(node, nodeStatsAndWeight.getValue());
            }
        }
        desiredBalanceMetrics.updateMetrics(
            allocationStats,
            desiredBalance.weightsPerNode(),
            filteredNodeAllocationStatsAndWeights,
            desiredBalanceStats
        );
    }

    public DesiredBalanceStats getStats() {
        return new DesiredBalanceStats(
            Math.max(currentDesiredBalanceRef.get().lastConvergedIndex(), 0L),
            desiredBalanceComputation.isActive(),
            computationsSubmitted.count(),
            computationsExecuted.count(),
            computationsConverged.count(),
            desiredBalanceComputer.iterations.sum(),
            computedShardMovements.sum(),
            cumulativeComputationTime.count(),
            cumulativeReconciliationTime.count(),
            desiredBalanceMetrics.unassignedShards(),
            desiredBalanceMetrics.totalAllocations(),
            desiredBalanceMetrics.undesiredAllocations()
        );
    }

    public DesiredBalanceMetrics.AllocationStats getAllocationStats() {
        return desiredBalanceMetrics.allocationStats();
    }

    private void onNoLongerMaster() {
        if (indexGenerator.getAndSet(-1) != -1) {
            currentDesiredBalanceRef.set(DesiredBalance.NOT_MASTER);
            pendingListenersQueue.completeAllAsNotMaster();
            pendingDesiredBalanceMoves.clear();
            desiredBalanceReconciler.clear();
            desiredBalanceMetrics.zeroAllMetrics();
        }
    }

    private static final class ReconcileDesiredBalanceTask implements ClusterStateTaskListener {
        private final DesiredBalance desiredBalance;

        private ReconcileDesiredBalanceTask(DesiredBalance desiredBalance) {
            this.desiredBalance = desiredBalance;
        }

        @Override
        public void onFailure(Exception e) {
            assert MasterService.isPublishFailureException(e) : e;
        }

        @Override
        public String toString() {
            return "ReconcileDesiredBalanceTask[lastConvergedIndex=" + desiredBalance.lastConvergedIndex() + "]";
        }
    }

    private final class ReconcileDesiredBalanceExecutor implements ClusterStateTaskExecutor<ReconcileDesiredBalanceTask> {

        @Override
        public ClusterState execute(BatchExecutionContext<ReconcileDesiredBalanceTask> batchExecutionContext) {
            var latest = findLatest(batchExecutionContext.taskContexts());
            var newState = applyBalance(batchExecutionContext, latest);
            discardSupersededTasks(batchExecutionContext.taskContexts(), latest);
            return newState;
        }

        private static TaskContext<ReconcileDesiredBalanceTask> findLatest(
            List<? extends TaskContext<ReconcileDesiredBalanceTask>> taskContexts
        ) {
            return taskContexts.stream().max(Comparator.comparing(context -> context.getTask().desiredBalance.lastConvergedIndex())).get();
        }

        private ClusterState applyBalance(
            BatchExecutionContext<ReconcileDesiredBalanceTask> batchExecutionContext,
            TaskContext<ReconcileDesiredBalanceTask> latest
        ) {
            try (var ignored = batchExecutionContext.dropHeadersContext()) {
                var newState = reconciler.apply(
                    batchExecutionContext.initialState(),
                    createReconcileAllocationAction(latest.getTask().desiredBalance)
                );
                latest.success(() -> pendingListenersQueue.complete(latest.getTask().desiredBalance.lastConvergedIndex()));
                return newState;
            }
        }

        private static void discardSupersededTasks(
            List<? extends TaskContext<ReconcileDesiredBalanceTask>> taskContexts,
            TaskContext<ReconcileDesiredBalanceTask> latest
        ) {
            for (TaskContext<ReconcileDesiredBalanceTask> taskContext : taskContexts) {
                if (taskContext != latest) {
                    taskContext.success(() -> {});
                }
            }
        }
    }

    // only for tests - in production, this happens after reconciliation
    protected final void completeToLastConvergedIndex() {
        pendingListenersQueue.complete(currentDesiredBalanceRef.get().lastConvergedIndex());
    }

    private void recordTime(CounterMetric metric, Runnable action) {
        final long started = threadPool.relativeTimeInMillis();
        try {
            action.run();
        } finally {
            final long finished = threadPool.relativeTimeInMillis();
            metric.inc(finished - started);
        }
    }

    // Visible for testing
    Set<String> getProcessedNodeShutdowns() {
        return Set.copyOf(processedNodeShutdowns);
    }

    // Visible for testing
    public DesiredBalanceReconciler getReconciler() {
        return desiredBalanceReconciler;
    }
}
