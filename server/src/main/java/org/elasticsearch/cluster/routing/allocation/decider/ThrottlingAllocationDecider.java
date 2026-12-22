/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.decider;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.unit.RatioValue;

import static org.elasticsearch.cluster.routing.allocation.decider.Decision.THROTTLE;
import static org.elasticsearch.cluster.routing.allocation.decider.Decision.YES;

/**
 * {@link ThrottlingAllocationDecider} controls the recovery process per node in
 * the cluster. It exposes these settings via the cluster update API that allow
 * changes in real-time:
 * <ul>
 * <li>{@code cluster.routing.allocation.node_initial_primaries_recoveries} -
 * restricts the number of initial primary shard recovery operations on a single
 * node. The default is {@code 4}</li>
 * <li>{@code cluster.routing.allocation.node_initial_primaries_recoveries_max_non_critical_proportion} -
 * restricts how much of {@code node_initial_primaries_recoveries} may be taken by primaries whose recovery is not
 * {@link RecoveryPriority#isCritical() critical}, such as primaries being restored from a snapshot. The default is
 * {@code 100%}</li>
 * <li>{@code cluster.routing.allocation.node_concurrent_recoveries} -
 * restricts the number of total concurrent shards initializing on a single node. The
 * default is {@code 2}</li>
 * </ul>
 * <p>
 * If one of the above thresholds is exceeded per node this allocation decider
 * will return {@link Decision#THROTTLE} as a hit to upstream logic to throttle
 * the allocation process to prevent overloading nodes due to too many concurrent recovery
 * processes.
 */
public class ThrottlingAllocationDecider extends AllocationDecider {

    private static final Logger logger = LogManager.getLogger(ThrottlingAllocationDecider.class);

    public static final int DEFAULT_CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES = 2;
    public static final int DEFAULT_CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES = 4;
    public static final String NAME = "throttling";
    public static final Setting<Integer> CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES_SETTING = new Setting<>(
        "cluster.routing.allocation.node_concurrent_recoveries",
        Integer.toString(DEFAULT_CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES),
        (s) -> Setting.parseInt(s, 0, "cluster.routing.allocation.node_concurrent_recoveries"),
        Property.Dynamic,
        Property.NodeScope
    );
    public static final Setting<Integer> CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING = Setting.intSetting(
        "cluster.routing.allocation.node_initial_primaries_recoveries",
        DEFAULT_CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES,
        0,
        Property.Dynamic,
        Property.NodeScope
    );
    /**
     * The proportion of {@link #CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING} that initial recoveries of
     * primaries which are not {@link RecoveryPriority#isCritical() critical} may take on a node. Those recoveries can be many and slow,
     * a snapshot restore for instance, and without a limit of their own they can take every slot, so that a primary whose recovery is
     * critical, the primary of a new index for instance, waits for one of them to finish. The limit on non-critical recoveries is
     * rounded up, and is at least one unless no initial primary recoveries are allowed at all. Critical recoveries may always use the
     * whole of {@code node_initial_primaries_recoveries}. The default of 100% sets no separate limit.
     */
    public static final Setting<
        RatioValue> CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_MAX_NON_CRITICAL_PROPORTION_SETTING = Setting.ratioSetting(
            "cluster.routing.allocation.node_initial_primaries_recoveries_max_non_critical_proportion",
            RatioValue.ONE_HUNDRED_PERCENT,
            RatioValue.ofPercent(Double.MIN_NORMAL),
            RatioValue.ONE_HUNDRED_PERCENT,
            Property.Dynamic,
            Property.NodeScope
        );
    public static final Setting<Integer> CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING = new Setting<>(
        "cluster.routing.allocation.node_concurrent_incoming_recoveries",
        CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES_SETTING,
        (s) -> Setting.parseInt(s, 0, "cluster.routing.allocation.node_concurrent_incoming_recoveries"),
        Property.Dynamic,
        Property.NodeScope
    );
    public static final Setting<Integer> CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING = new Setting<>(
        "cluster.routing.allocation.node_concurrent_outgoing_recoveries",
        CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES_SETTING,
        (s) -> Setting.parseInt(s, 0, "cluster.routing.allocation.node_concurrent_outgoing_recoveries"),
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Boolean> CLUSTER_ROUTING_ALLOCATION_UNTHROTTLE_REPLICA_ASSIGNMENT_IN_SIMULATION = Setting.boolSetting(
        "cluster.routing.allocation.unthrottle_replica_assignment_in_simulation",
        false,
        Property.Dynamic,
        Property.NodeScope
    );

    private volatile int primariesInitialRecoveries;
    private volatile RatioValue primariesInitialRecoveriesMaxNonCriticalProportion;
    private volatile int concurrentIncomingRecoveries;
    private volatile int concurrentOutgoingRecoveries;
    private volatile boolean unthrottleReplicaAssignmentInSimulation = false;

    public ThrottlingAllocationDecider(ClusterSettings clusterSettings) {
        clusterSettings.initializeAndWatch(
            CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING,
            this::setPrimariesInitialRecoveries
        );
        clusterSettings.initializeAndWatch(
            CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_MAX_NON_CRITICAL_PROPORTION_SETTING,
            proportion -> this.primariesInitialRecoveriesMaxNonCriticalProportion = proportion
        );
        clusterSettings.initializeAndWatch(
            CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING,
            this::setConcurrentIncomingRecoverries
        );
        clusterSettings.initializeAndWatch(
            CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING,
            this::setConcurrentOutgoingRecoverries
        );
        clusterSettings.initializeAndWatch(CLUSTER_ROUTING_ALLOCATION_UNTHROTTLE_REPLICA_ASSIGNMENT_IN_SIMULATION, (settingVal) -> {
            unthrottleReplicaAssignmentInSimulation = settingVal;
        });
        logger.debug(
            "using node_concurrent_outgoing_recoveries [{}], node_concurrent_incoming_recoveries [{}], "
                + "node_initial_primaries_recoveries [{}], node_initial_primaries_recoveries_max_non_critical_proportion [{}]",
            concurrentOutgoingRecoveries,
            concurrentIncomingRecoveries,
            primariesInitialRecoveries,
            primariesInitialRecoveriesMaxNonCriticalProportion
        );
    }

    private void setConcurrentIncomingRecoverries(int concurrentIncomingRecoveries) {
        this.concurrentIncomingRecoveries = concurrentIncomingRecoveries;
    }

    private void setConcurrentOutgoingRecoverries(int concurrentOutgoingRecoveries) {
        this.concurrentOutgoingRecoveries = concurrentOutgoingRecoveries;
    }

    private void setPrimariesInitialRecoveries(int primariesInitialRecoveries) {
        this.primariesInitialRecoveries = primariesInitialRecoveries;
    }

    @Override
    public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
        if (shardRouting.primary() && shardRouting.unassigned()) {
            // Primary is unassigned, means we are going to do recovery from store, snapshot or local shards
            assert initializingShardRecoverySourceType(shardRouting, node.nodeId()) != RecoverySource.Type.PEER;

            if (allocation.isSimulating()) {
                return allocation.decision(Decision.YES, NAME, "primary allocation is not throttled when simulating");
            }

            // Count the primaries currently doing recovery on the node, to ensure the primariesInitialRecoveries setting is obeyed.
            // If the recovery of this primary is not critical then also count the non-critical ones among them, which have a limit of
            // their own within primariesInitialRecoveries.
            final int primariesInitialRecoveries = this.primariesInitialRecoveries;
            final RatioValue maxNonCriticalProportion = this.primariesInitialRecoveriesMaxNonCriticalProportion;
            final boolean isCritical = shardRouting.recoveryPriority().isCritical();
            final int nonCriticalPrimariesInitialRecoveries = maxNonCriticalInitialPrimariesRecoveries(
                primariesInitialRecoveries,
                maxNonCriticalProportion
            );
            int primariesInRecovery = 0;
            int nonCriticalPrimariesInRecovery = 0;
            final var returnUnexplainedDecision = allocation.debugDecision() == false;
            for (ShardRouting shard : node.initializing()) {
                // when a primary shard is INITIALIZING, it can be because of *initial recovery* or *relocation from another node*
                // we only count initial recoveries here, so we need to make sure that relocating node is null
                if (shard.primary() && shard.relocatingNodeId() == null) {
                    primariesInRecovery++;
                    if (shard.recoveryPriority().isCritical() == false) {
                        nonCriticalPrimariesInRecovery++;
                    }
                    if (returnUnexplainedDecision
                        && (primariesInRecovery >= primariesInitialRecoveries
                            || (isCritical == false && nonCriticalPrimariesInRecovery >= nonCriticalPrimariesInitialRecoveries))) {
                        // bail out early if we don't need the final total
                        return THROTTLE;
                    }
                }
            }
            if (primariesInRecovery >= primariesInitialRecoveries) {
                return allocation.decision(
                    THROTTLE,
                    NAME,
                    "reached the limit of ongoing initial primary recoveries [%d], cluster setting [%s=%d]",
                    primariesInRecovery,
                    CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING.getKey(),
                    primariesInitialRecoveries
                );
            }
            if (isCritical == false && nonCriticalPrimariesInRecovery >= nonCriticalPrimariesInitialRecoveries) {
                return allocation.decision(
                    THROTTLE,
                    NAME,
                    "reached the limit of ongoing non-critical initial primary recoveries [%d], which is [%d] with cluster settings "
                        + "[%s=%d] and [%s=%s]; this primary has recovery priority [%s]",
                    nonCriticalPrimariesInRecovery,
                    nonCriticalPrimariesInitialRecoveries,
                    CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING.getKey(),
                    primariesInitialRecoveries,
                    CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_MAX_NON_CRITICAL_PROPORTION_SETTING.getKey(),
                    maxNonCriticalProportion.formatNoTrailingZerosPercent(),
                    shardRouting.recoveryPriority()
                );
            }
            return allocation.decision(YES, NAME, "below primary recovery limit of [%d]", primariesInitialRecoveries);
        } else if (allocation.isSimulating() && unthrottleReplicaAssignmentInSimulation && shardRouting.unassigned()) {
            // CLUSTER_ROUTING_ALLOCATION_UNTHROTTLE_REPLICA_ASSIGNMENT_IN_SIMULATION permits us to treat unassigned replicas as equally
            // urgent as unassigned primaries to allocate, for availability reasons.
            // During simulation, this supports early publishing DesiredBalance, with all unassigned shards assigned.
            // Notably, this bypass is only in simulation decisions. Reconciliation will continue to obey throttling, in particular the
            // requirement to assign a primary before allowing its replicas to begin initializing.
            return allocation.decision(Decision.YES, NAME, "replica allocation is not throttled when simulating");
        } else {
            // Peer recovery
            assert initializingShardRecoverySourceType(shardRouting, node.nodeId()) == RecoverySource.Type.PEER;

            // Allocating a shard to this node will increase the incoming recoveries
            int currentInRecoveries = allocation.routingNodes().getIncomingRecoveries(node.nodeId());
            if (currentInRecoveries >= concurrentIncomingRecoveries) {
                return allocation.decision(
                    THROTTLE,
                    NAME,
                    "reached the limit of incoming shard recoveries [%d], cluster setting [%s=%d] (can also be set via [%s])",
                    currentInRecoveries,
                    CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey(),
                    concurrentIncomingRecoveries,
                    CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES_SETTING.getKey()
                );
            } else {
                // search for corresponding recovery source (= primary shard) and check number of outgoing recoveries on that node
                ShardRouting primaryShard = allocation.routingNodes().activePrimary(shardRouting.shardId());
                if (primaryShard == null) {
                    return allocation.decision(Decision.NO, NAME, "primary shard for this replica is not yet active");
                }
                int primaryNodeOutRecoveries = allocation.routingNodes().getOutgoingRecoveries(primaryShard.currentNodeId());
                if (primaryNodeOutRecoveries >= concurrentOutgoingRecoveries) {
                    return allocation.decision(
                        THROTTLE,
                        NAME,
                        "reached the limit of outgoing shard recoveries [%d] on the node [%s] which holds the primary, "
                            + "cluster setting [%s=%d] (can also be set via [%s])",
                        primaryNodeOutRecoveries,
                        primaryShard.currentNodeId(),
                        CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING.getKey(),
                        concurrentOutgoingRecoveries,
                        CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES_SETTING.getKey()
                    );
                } else {
                    return allocation.decision(
                        YES,
                        NAME,
                        "below shard recovery limit of outgoing: [%d < %d] incoming: [%d < %d]",
                        primaryNodeOutRecoveries,
                        concurrentOutgoingRecoveries,
                        currentInRecoveries,
                        concurrentIncomingRecoveries
                    );
                }
            }
        }
    }

    /**
     * The number of initial primary recoveries on a node that may be non-critical: the given proportion of the limit on all initial
     * primary recoveries, rounded up so that a small limit still lets non-critical recoveries make progress.
     */
    // visible for testing
    static int maxNonCriticalInitialPrimariesRecoveries(int primariesInitialRecoveries, RatioValue maxNonCriticalProportion) {
        return (int) Math.ceil(primariesInitialRecoveries * maxNonCriticalProportion.getAsRatio());
    }

    @Override
    public Decision canForceAllocateDuringReplace(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
        return canAllocate(shardRouting, node, allocation);
    }

    /**
     * The shard routing passed to {@link #canAllocate(ShardRouting, RoutingNode, RoutingAllocation)} is not the initializing shard to this
     * node but:
     * - the unassigned shard routing in case if we want to assign an unassigned shard to this node.
     * - the initializing shard routing if we want to assign the initializing shard to this node instead
     * - the started shard routing in case if we want to check if we can relocate to this node.
     * - the relocating shard routing if we want to relocate to this node now instead.
     *
     * This method returns the recovery source type of the corresponding initializing shard that would be allocated to this node.
     */
    public static RecoverySource.Type initializingShardRecoverySourceType(ShardRouting shardRouting, String currentNodeId) {
        final ShardRouting initializingShard;
        // Use the unknown recovery priority here: it does not make any difference to the calculation, and this routing will not be
        // added to the cluster state:
        RecoveryPriority recoveryPriority = RecoveryPriority.UNKNOWN;
        if (shardRouting.unassigned()) {
            initializingShard = shardRouting.initialize(currentNodeId, null, ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE);
        } else if (shardRouting.initializing()) {
            UnassignedInfo unassignedInfo = shardRouting.unassignedInfo();
            if (unassignedInfo == null) {
                // unassigned shards must have unassignedInfo (initializing shards might not)
                unassignedInfo = new UnassignedInfo(UnassignedInfo.Reason.ALLOCATION_FAILED, "fake");
            }
            initializingShard = shardRouting.moveToUnassigned(unassignedInfo, recoveryPriority)
                .initialize(currentNodeId, null, ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE);
        } else if (shardRouting.relocating()) {
            initializingShard = shardRouting.cancelRelocation()
                .relocate(currentNodeId, ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE, recoveryPriority)
                .getTargetRelocatingShard();
        } else {
            assert shardRouting.started();
            initializingShard = shardRouting.relocate(currentNodeId, ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE, recoveryPriority)
                .getTargetRelocatingShard();
        }
        assert initializingShard.initializing();
        assert initializingShard.recoverySource() != null;
        return initializingShard.recoverySource().getType();
    }
}
