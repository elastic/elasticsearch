/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.DiskUsage;
import org.elasticsearch.cluster.RestoreInProgress;
import org.elasticsearch.cluster.SearchCopyDemand;
import org.elasticsearch.cluster.metadata.DesiredNodes;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.RoutingChangesObserver;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingNodes;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.elasticsearch.cluster.routing.allocation.decider.Decision;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.snapshots.RestoreService;
import org.elasticsearch.snapshots.SnapshotShardSizeInfo;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;

import static java.util.Collections.emptySet;

/**
 * The {@link RoutingAllocation} keep the state of the current allocation
 * of shards and holds the {@link AllocationDeciders} which are responsible
 *  for the current routing state.
 */
public abstract sealed class RoutingAllocation permits ImmutableRoutingAllocation, MutableRoutingAllocation {

    private static final LabelledDecisionCache LABELLED_DECISION_CACHE = new LabelledDecisionCache();

    /** A zero demand search load returned when the index in question is gone, or has no replicas */
    private static final SearchCopyDemand NO_DEMAND = new SearchCopyDemand(0d, 0d);

    protected final AllocationDeciders deciders;

    /// Fixed for the lifetime of this instance so that all decisions within a single allocation run are consistent.
    protected final boolean preserveDecisionLabels;

    protected final ClusterState clusterState;

    protected ClusterInfo clusterInfo;

    protected final SnapshotShardSizeInfo shardSizeInfo;

    // Lazily populated; MutableRoutingAllocation invalidates entries when shard state changes.
    final Map<String, Double> nodeMaxShardWriteLoadProportionCache = new ConcurrentHashMap<>();

    // Lazily populated from the original per-shard demand and number_of_replicas.
    // This cache is never invalidated since a replacement ClusterInfo does not change the number of replicas for a shard.
    final Map<ShardId, SearchCopyDemand> perReplicaDemandCache = new ConcurrentHashMap<>();

    private Map<ShardId, Set<String>> ignoredShardToNodes = null;

    private DebugMode debugDecision = DebugMode.OFF;

    private boolean hasPendingAsyncFetch = false;

    protected final long currentNanoTime;

    private final Map<String, SingleNodeShutdownMetadata> nodeReplacementTargets;

    @Nullable
    private final DesiredNodes desiredNodes;

    // Tracks the sizes of the searchable snapshots that aren't yet registered in ClusterInfo by their cluster node id
    private final Map<String, Long> unaccountedSearchableSnapshotSizes;

    /// Creates a new [RoutingAllocation]
    ///
    /// @param deciders [AllocationDeciders] to use to make decisions for routing allocations
    /// @param clusterState cluster state before rerouting
    /// @param clusterInfo information about node disk usage and shard disk usage
    /// @param shardSizeInfo information about snapshot shard sizes
    /// @param currentNanoTime the nano time to use for all delay allocation calculation (typically `System#nanoTime()`)
    /// @param preserveDecisionLabels whether decisions returned by [#decision] retain their decider label when not in debug mode
    ///
    RoutingAllocation(
        AllocationDeciders deciders,
        ClusterState clusterState,
        ClusterInfo clusterInfo,
        SnapshotShardSizeInfo shardSizeInfo,
        long currentNanoTime,
        boolean preserveDecisionLabels
    ) {
        this.deciders = deciders;
        this.preserveDecisionLabels = preserveDecisionLabels;
        this.clusterState = clusterState;
        this.clusterInfo = clusterInfo;
        this.shardSizeInfo = shardSizeInfo;
        this.currentNanoTime = currentNanoTime;
        this.nodeReplacementTargets = nodeReplacementTargets(clusterState);
        this.desiredNodes = DesiredNodes.latestFromClusterState(clusterState);
        this.unaccountedSearchableSnapshotSizes = unaccountedSearchableSnapshotSizes(clusterState, clusterInfo);
    }

    private static Map<String, SingleNodeShutdownMetadata> nodeReplacementTargets(ClusterState clusterState) {
        Map<String, SingleNodeShutdownMetadata> nodeReplacementTargets = new HashMap<>();
        for (SingleNodeShutdownMetadata shutdown : clusterState.metadata().nodeShutdowns().getAll().values()) {
            if (shutdown.getType() == SingleNodeShutdownMetadata.Type.REPLACE) {
                nodeReplacementTargets.put(shutdown.getTargetNodeName(), shutdown);
            }
        }
        return Map.copyOf(nodeReplacementTargets);
    }

    private static Map<String, Long> unaccountedSearchableSnapshotSizes(ClusterState clusterState, ClusterInfo clusterInfo) {
        Map<String, Long> unaccountedSearchableSnapshotSizes = new HashMap<>();
        if (clusterInfo != null) {
            for (RoutingNode node : clusterState.getRoutingNodes()) {
                DiskUsage usage = clusterInfo.getNodeMostAvailableDiskUsages().get(node.nodeId());
                ClusterInfo.ReservedSpace reservedSpace = clusterInfo.getReservedSpace(node.nodeId(), usage != null ? usage.path() : "");
                long totalSize = 0;
                for (ShardRouting shard : node.started()) {
                    if (shard.getExpectedShardSize() > 0
                        && clusterState.metadata().indexMetadata(shard.index()).isSearchableSnapshot()
                        && reservedSpace.containsShardId(shard.shardId()) == false
                        && clusterInfo.getShardSize(shard) == null) {
                        totalSize += shard.getExpectedShardSize();
                    }
                }
                if (totalSize > 0) {
                    unaccountedSearchableSnapshotSizes.put(node.nodeId(), totalSize);
                }
            }
        }
        return Collections.unmodifiableMap(unaccountedSearchableSnapshotSizes);
    }

    /** returns the nano time captured at the beginning of the allocation. used to make sure all time based decisions are aligned */
    public long getCurrentNanoTime() {
        return currentNanoTime;
    }

    /**
     * Get {@link AllocationDeciders} used for allocation
     * @return {@link AllocationDeciders} used for allocation
     */
    public AllocationDeciders deciders() {
        return this.deciders;
    }

    /**
     * Get routing table of current nodes
     * @return current routing table
     */
    @Deprecated
    public RoutingTable routingTable() {
        return globalRoutingTable().getRoutingTable();
    }

    public GlobalRoutingTable globalRoutingTable() {
        return clusterState.globalRoutingTable();
    }

    public RoutingTable routingTable(ProjectId projectId) {
        return globalRoutingTable().routingTable(projectId);
    }

    /**
     * Get current routing nodes
     * @return routing nodes
     */
    public RoutingNodes routingNodes() {
        return clusterState.getRoutingNodes();
    }

    /**
     * Get metadata of routing nodes
     * @return Metadata of routing nodes
     */
    public Metadata metadata() {
        return clusterState.metadata();
    }

    /**
     * Get discovery nodes in current routing
     * @return discovery nodes
     */
    public DiscoveryNodes nodes() {
        return clusterState.nodes();
    }

    public ClusterState getClusterState() {
        return clusterState;
    }

    public ClusterInfo clusterInfo() {
        return clusterInfo;
    }

    /**
     * Returns the proportion of total write load on the given node attributable to its most write-heavy started shard.
     * The result is cached per node per allocation pass; {@link MutableRoutingAllocation} invalidates entries as shard
     * state changes.
     */
    public double maxShardWriteLoadProportionForNode(RoutingNode node) {
        final String nodeId = node.nodeId();
        final Double cached = nodeMaxShardWriteLoadProportionCache.get(nodeId);
        if (cached != null) {
            assert cachedNodeMaxShardWriteLoadProportionIsConsistent(node, cached);
            return cached;
        }
        final double value = computeNodeMaxShardWriteLoadProportion(node);
        nodeMaxShardWriteLoadProportionCache.put(nodeId, value);
        return value;
    }

    private double computeNodeMaxShardWriteLoadProportion(RoutingNode node) {
        final var shardWriteLoads = clusterInfo.getShardWriteLoads();
        double totalWriteLoad = 0.0;
        double maxShardWriteLoad = 0.0;
        for (ShardRouting shard : node.started()) {
            double load = shardWriteLoads.getOrDefault(shard.shardId(), 0.0);
            totalWriteLoad += load;
            maxShardWriteLoad = Math.max(maxShardWriteLoad, load);
        }
        return totalWriteLoad > 0.0 ? maxShardWriteLoad / totalWriteLoad : 0.0;
    }

    private boolean cachedNodeMaxShardWriteLoadProportionIsConsistent(RoutingNode node, double cached) {
        final double computed = computeNodeMaxShardWriteLoadProportion(node);
        assert Math.abs(cached - computed) < 1e-9
            : "cached value differs from computed for node " + node.nodeId() + ": cached=" + cached + " computed=" + computed;
        return true;
    }

    protected void invalidateNodeMaxShardWriteLoadProportion() {
        nodeMaxShardWriteLoadProportionCache.clear();
    }

    protected void invalidateNodeMaxShardWriteLoadProportion(String nodeId) {
        nodeMaxShardWriteLoadProportionCache.remove(nodeId);
    }

    /**
     * Computes the per-replica share of one shard ({@code perShardDemands / number_of_replicas})
     * <p>
     * A shard with no demand entry returns a zero demand.
     * An index that is gone, or whose {@code number_of_replicas} is below one, returns {@link #NO_DEMAND}.
     */
    public SearchCopyDemand perReplicaDemand(ShardId shardId) {
        final SearchCopyDemand cached = perReplicaDemandCache.get(shardId);
        if (cached != null) {
            return cached;
        }
        final SearchCopyDemand searchCopyDemand = perReplicaDemand(metadata(), clusterInfo.getPerShardDemands(), shardId);
        final SearchCopyDemand raced = perReplicaDemandCache.putIfAbsent(shardId, searchCopyDemand);
        return raced == null ? searchCopyDemand : raced;
    }

    /**
     * The equal share of one shard across its configured replicas.
     * A shard that has not reported a total is zero. An index that is gone, or that has fewer than one replica, is zero.
     */
    static SearchCopyDemand perReplicaDemand(Metadata metadata, Map<ShardId, SearchCopyDemand> perShardDemands, ShardId shardId) {
        final int replicas = metadata.findIndex(shardId.getIndex()).map(IndexMetadata::getNumberOfReplicas).orElse(0);
        if (replicas < 1) {
            return NO_DEMAND;
        }
        final SearchCopyDemand total = perShardDemands.get(shardId);
        final double cpu = total == null ? 0d : total.cpuDemand();
        final double threads = total == null ? 0d : total.threadDemand();
        return new SearchCopyDemand(cpu / (double) replicas, threads / (double) replicas);
    }

    public SnapshotShardSizeInfo snapshotShardSizeInfo() {
        return shardSizeInfo;
    }

    @Nullable
    public DesiredNodes desiredNodes() {
        return desiredNodes;
    }

    /**
     * Returns a map of target node name to replacement shutdown
     */
    public Map<String, SingleNodeShutdownMetadata> replacementTargetShutdowns() {
        return this.nodeReplacementTargets;
    }

    public abstract void ignoreDisable(boolean ignoreDisable);

    public abstract boolean ignoreDisable();

    public void setDebugMode(DebugMode debug) {
        this.debugDecision = debug;
    }

    public void debugDecision(boolean debug) {
        this.debugDecision = debug ? DebugMode.ON : DebugMode.OFF;
    }

    public boolean debugDecision() {
        return this.debugDecision != DebugMode.OFF;
    }

    public DebugMode getDebugMode() {
        return this.debugDecision;
    }

    public void addIgnoreShardForNode(ShardId shardId, String nodeId) {
        if (ignoredShardToNodes == null) {
            ignoredShardToNodes = new HashMap<>();
        }
        ignoredShardToNodes.computeIfAbsent(shardId, k -> new HashSet<>()).add(nodeId);
    }

    /**
     * Returns whether the given node id should be ignored from consideration when {@link AllocationDeciders}
     * is deciding whether to allocate the specified shard id to that node.  The node will be ignored if
     * the specified shard failed on that node, triggering the current round of allocation.  Since the shard
     * just failed on that node, we don't want to try to reassign it there, if the node is still a part
     * of the cluster.
     *
     * @param shardId the shard id to be allocated
     * @param nodeId the node id to check against
     * @return true if the node id should be ignored in allocation decisions, false otherwise
     */
    public boolean shouldIgnoreShardForNode(ShardId shardId, String nodeId) {
        if (ignoredShardToNodes == null) {
            return false;
        }
        Set<String> nodes = ignoredShardToNodes.get(shardId);
        return nodes != null && nodes.contains(nodeId);
    }

    public Set<String> getIgnoreNodes(ShardId shardId) {
        if (ignoredShardToNodes == null) {
            return emptySet();
        }
        Set<String> ignore = ignoredShardToNodes.get(shardId);
        if (ignore == null) {
            return emptySet();
        }
        return Set.copyOf(ignore);
    }

    /**
     * Remove the allocation id of the provided shard from the set of in-sync shard copies
     */
    public abstract void removeAllocationId(ShardRouting shardRouting);

    /**
     * Returns observer to use for changes made to the routing nodes
     */
    public abstract RoutingChangesObserver changes();

    /**
     * Returns updated {@link Metadata} based on the changes that were made to the routing nodes
     */
    public abstract Metadata updateMetadataWithRoutingChanges(GlobalRoutingTable newRoutingTable);

    /**
     * Returns updated {@link RestoreInProgress} based on the changes that were made to the routing nodes
     */
    public abstract RestoreInProgress updateRestoreInfoWithRoutingChanges(RestoreInProgress restoreInProgress);

    /**
     * Returns true iff changes were made to the routing nodes
     */
    public abstract boolean routingNodesChanged();

    /**
     * Create a routing decision, including the reason if the debug flag is turned on. This is useful to avoid constructing a new {@link
     * Decision} instance directly in the common case on the hot path where the explanation isn't needed and thus it's best to avoid
     * allocating a new object.
     *
     * @param decision decision whether to allow/deny allocation, typically a global constant such as {@link Decision#YES},
     *                 {@link Decision#NO} etc. to avoid unnecessary allocations.
     * @param deciderLabel a human-readable label for the AllocationDecider
     * @param reason a format string explanation of the decision
     * @param params format string parameters. Note that these parameters are all evaluated before this method checks {@link #debugDecision}
     *               and therefore they must be cheap to compute and ideally involve no extra allocations. To construct an explanation
     *               message with an expensive-to-compute parameter, check {@link #debugDecision()} yourself first to ensure the computation
     *               is needed.
     */
    public Decision decision(Decision decision, String deciderLabel, String reason, Object... params) {
        if (debugDecision()) {
            return Decision.single(decision.type(), deciderLabel, reason, params);
        } else if (preserveDecisionLabels) {
            return LABELLED_DECISION_CACHE.get(decision, deciderLabel);
        } else {
            return decision;
        }
    }

    /**
     * Returns <code>true</code> iff the current allocation run has not processed all of the in-flight or available
     * shard or store fetches. Otherwise <code>true</code>
     */
    public boolean hasPendingAsyncFetch() {
        return hasPendingAsyncFetch;
    }

    /**
     * Sets a flag that signals that current allocation run has not processed all of the in-flight or available shard or store fetches.
     * This state is anti-viral and can be reset in on allocation run.
     */
    public void setHasPendingAsyncFetch() {
        this.hasPendingAsyncFetch = true;
    }

    /**
     * Returns an approximation of the size (in bytes) of the unaccounted searchable snapshots before the allocation
     */
    public long unaccountedSearchableSnapshotSize(RoutingNode routingNode) {
        return unaccountedSearchableSnapshotSizes.getOrDefault(routingNode.nodeId(), 0L);
    }

    /**
     * @return {@code true} if this allocation computation is trying to simulate the final allocation and therefore "transient" allocation
     *                      blockers should be ignored.
     */
    public abstract boolean isSimulating();

    /**
     * @return {@code true} if this allocation computation is trying to reconcile towards a previously-computed allocation and therefore
     *                      path-dependent allocation blockers should be ignored.
     */
    public abstract boolean isReconciling();

    /**
     * Set the {@link #isReconciling} flag, and return a {@link Releasable} which clears it again.
     */
    public abstract Releasable withReconcilingFlag();

    public abstract void setSimulatedClusterInfo(ClusterInfo clusterInfo);

    /**
     * Sets a function that starts the shard of each move the allocator makes as soon as the allocator initializes it, and returns the
     * started shard, so that the allocator can carry on to its next decision with the move applied. Only while simulating.
     */
    public abstract void setInlineShardStarter(@Nullable UnaryOperator<ShardRouting> inlineShardStarter);

    /**
     * @return the function that starts the shard of each move as the allocator makes it, or {@code null} if the allocator leaves its moves
     *         in flight, which is how it allocates for real.
     */
    @Nullable
    public UnaryOperator<ShardRouting> inlineShardStarter() {
        return null;
    }

    public RoutingAllocation immutableClone() {
        GlobalRoutingTable routingTable = clusterState.globalRoutingTable();
        return new ImmutableRoutingAllocation(
            deciders,
            routingNodesChanged()
                ? ClusterState.builder(clusterState).routingTable(routingTable.rebuild(routingNodes(), metadata())).build()
                : clusterState,
            clusterInfo,
            shardSizeInfo,
            currentNanoTime,
            preserveDecisionLabels
        );
    }

    public RoutingAllocation mutableCloneForSimulation() {
        return mutableCloneForSimulation(RoutingChangesObserver.NOOP);
    }

    /**
     * @param changesObserver additionally notified of every change made to the simulated routing nodes
     */
    public RoutingAllocation mutableCloneForSimulation(RoutingChangesObserver changesObserver) {
        return new MutableRoutingAllocation(
            deciders,
            clusterState.mutableRoutingNodes(),
            clusterState,
            clusterInfo,
            shardSizeInfo,
            currentNanoTime,
            true,
            changesObserver,
            preserveDecisionLabels,
            RestoreService.RestoreInProgressUpdater.NOOP
        );
    }

    /**
     * Create an immutable routing allocation
     * <p>
     * Use of this is only to support legacy applications
     */
    @Deprecated
    public static RoutingAllocation immutable(
        AllocationDeciders deciders,
        ClusterState clusterState,
        ClusterInfo clusterInfo,
        SnapshotShardSizeInfo shardSizeInfo,
        long currentNanoTime
    ) {
        return new ImmutableRoutingAllocation(deciders, clusterState, clusterInfo, shardSizeInfo, currentNanoTime, false);
    }

    public enum DebugMode {
        /**
         * debug mode is off
         */
        OFF,
        /**
         * debug mode is on
         */
        ON,
        /**
         * debug mode is on, but YES decisions from a {@link org.elasticsearch.cluster.routing.allocation.decider.Decision.Multi}
         * are not included.
         */
        EXCLUDE_YES_DECISIONS
    }
}
