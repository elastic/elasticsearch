/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.autoscaling;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata.PersistentTask;
import org.elasticsearch.xpack.core.ml.MlTasks;
import org.elasticsearch.xpack.core.ml.action.OpenJobAction;
import org.elasticsearch.xpack.core.ml.action.StartDataFrameAnalyticsAction;
import org.elasticsearch.xpack.core.ml.autoscaling.MlAutoscalingStats.NodeDeletionCost;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingInfo;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignment;
import org.elasticsearch.xpack.core.ml.job.snapshot.upgrade.SnapshotUpgradeState;
import org.elasticsearch.xpack.core.ml.utils.MemoryTrackedTaskState;
import org.elasticsearch.xpack.core.ml.utils.MlTaskParams;
import org.elasticsearch.xpack.ml.action.dataframe.TransportStartDataFrameAnalyticsAction;
import org.elasticsearch.xpack.ml.job.NodeLoad;
import org.elasticsearch.xpack.ml.job.task.OpenJobPersistentTasksExecutor;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.ToIntFunction;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.ml.job.JobNodeSelector.AWAITING_LAZY_ASSIGNMENT;

/**
 * Decides whether an ML node can be removed without stranding a job, and which node that is.
 * The controller lowers the replica count and Kubernetes deletes one pod, so the guard names a retiring node:
 * a node whose jobs fit together on one receiving node. If a single node takes the whole batch,
 * no order of the placements can strand a job.
 */
final class RemovalGuard {

    /** Why a removal was denied. {@link #description} is used for the log text only. */
    enum Denial {
        NONE(""),
        NO_RECEIVING_NODE("no ML node has jobs that fit together on one other node"),
        SHUTDOWN("an ML node is shutting down"),
        SAVING_NEW_STATE("a snapshot upgrade is saving new state"),
        UNRESOLVED("a job or a node load could not be resolved");

        final String description;

        Denial(String description) {
            this.description = description;
        }
    }

    /** The deletion cost of a node that cannot be removed safely. Safe nodes have lower costs. */
    static final int UNSAFE_NODE_COST = 1000;

    /**
     * The outcome of the check.
     *
     * @param retiringNode  the node to remove, or null if there is none to name: the tier has no jobs to check or the removal is denied
     * @param deletionCosts one entry per ML node, sorted by node id: 0 for the retiring node, 1, 2, … for the other safe nodes in the
     *                      same order, {@link #UNSAFE_NODE_COST} for unsafe nodes, and 0 for all nodes if no node was ranked
     */
    record Assessment(Denial denial, DiscoveryNode retiringNode, List<NodeDeletionCost> deletionCosts) {}

    /** A job to re-place: what the allocator would require for it and which nodes it accepts. */
    private record JobDemand(long memoryBytes, Function<DiscoveryNode, String> nodeFilter) {}

    private RemovalGuard() {}

    /**
     * Picks the retiring node: the node with a receiving node and the least job memory to move, then the fewest jobs, then the name.
     * The other nodes are ranked by the same order for the deletion costs.
     * Tiers without anomaly detection, data frame analytics or snapshot upgrade work have no retiring node and no denial:
     * inference allocations may be spread over several nodes, so they are left to the legacy check.
     * On a node with jobs, the inference deployments that run on it and not on the receiving node are charged to the receiving node,
     * because the rebalancer may restore the lost allocations there before the jobs are placed.
     * This is conservative: the allocator may split them, and a deployment that also runs on a third node does not have to move.
     * Both cases can deny a removal that would be safe.
     *
     * @param shuttingDownNodeIds ids of the nodes with a shutdown registered
     * @param nodeLoadOf          the allocator's view of a node's load
     */
    static Assessment assess(
        MlAutoscalingContext context,
        MlMemoryTracker memoryTracker,
        Set<String> shuttingDownNodeIds,
        Function<DiscoveryNode, NodeLoad> nodeLoadOf
    ) {
        List<PersistentTask<?>> tasks = Stream.of(
            context.anomalyDetectionTasks,
            context.dataframeAnalyticsTasks,
            context.snapshotUpgradeTasks
        ).flatMap(Collection::stream).filter(RemovalGuard::consumesMemory).toList();
        if (tasks.isEmpty()) {
            return unranked(Denial.NONE, context);
        }
        // A shutdown or a state save that cannot restart is no time for a discretionary removal.
        if (context.mlNodes.stream().anyMatch(node -> shuttingDownNodeIds.contains(node.getId()))) {
            return unranked(Denial.SHUTDOWN, context);
        }
        if (context.snapshotUpgradeTasks.stream()
            .anyMatch(task -> SnapshotUpgradeState.SAVING_NEW_STATE.equals(MlTasks.getSnapshotUpgradeState(task)))) {
            return unranked(Denial.SAVING_NEW_STATE, context);
        }

        Map<String, NodeLoad> loadByNodeId = new HashMap<>();
        for (DiscoveryNode node : context.mlNodes) {
            NodeLoad load = nodeLoadOf.apply(node);
            if (load.getError() != null || load.isUseMemory() == false || load.getMaxMlMemory() <= 0) {
                return unranked(Denial.UNRESOLVED, context);
            }
            loadByNodeId.put(node.getId(), load);
        }
        Map<String, List<JobDemand>> jobsByNodeId = new HashMap<>();
        for (PersistentTask<?> task : tasks) {
            if (AWAITING_LAZY_ASSIGNMENT.equals(task.getAssignment())) {
                continue;
            }
            Function<DiscoveryNode, String> nodeFilter = nodeFilter(task);
            Long memory = memoryTracker.getJobMemoryRequirement(task.getTaskName(), ((MlTaskParams) task.getParams()).getMlId());
            if (nodeFilter == null || memory == null || loadByNodeId.containsKey(task.getExecutorNode()) == false) {
                return unranked(Denial.UNRESOLVED, context);
            }
            jobsByNodeId.computeIfAbsent(task.getExecutorNode(), k -> new ArrayList<>()).add(new JobDemand(memory, nodeFilter));
        }

        Function<DiscoveryNode, List<JobDemand>> jobsOf = node -> jobsByNodeId.getOrDefault(node.getId(), List.of());
        List<DiscoveryNode> safeNodes = context.mlNodes.stream()
            .filter(node -> hasReceivingNode(node, jobsOf.apply(node), context, loadByNodeId))
            .sorted(
                Comparator.comparingLong((DiscoveryNode node) -> jobsOf.apply(node).stream().mapToLong(JobDemand::memoryBytes).sum())
                    .thenComparingInt(node -> jobsOf.apply(node).size())
                    .thenComparing(DiscoveryNode::getName)
            )
            .toList();
        Map<String, Integer> costByNodeId = new HashMap<>();
        context.mlNodes.forEach(node -> costByNodeId.put(node.getId(), UNSAFE_NODE_COST));
        for (int rank = 0; rank < safeNodes.size(); rank++) {
            costByNodeId.put(safeNodes.get(rank).getId(), Math.min(rank, UNSAFE_NODE_COST - 1));
        }
        List<NodeDeletionCost> costs = deletionCosts(context, node -> costByNodeId.get(node.getId()));
        if (safeNodes.isEmpty()) {
            return new Assessment(Denial.NO_RECEIVING_NODE, null, costs);
        }
        return new Assessment(Denial.NONE, safeNodes.get(0), costs);
    }

    /** No node is ranked: every node gets the same cost, which also overwrites costs sent earlier. */
    private static Assessment unranked(Denial denial, MlAutoscalingContext context) {
        return new Assessment(denial, null, deletionCosts(context, node -> 0));
    }

    private static List<NodeDeletionCost> deletionCosts(MlAutoscalingContext context, ToIntFunction<DiscoveryNode> costOf) {
        return context.mlNodes.stream()
            .sorted(Comparator.comparing(DiscoveryNode::getId))
            .map(node -> new NodeDeletionCost(node.getId(), node.getName(), costOf.applyAsInt(node)))
            .toList();
    }

    /**
     * Capacity is the allocator's: a permanent job slot per job and the free memory after the native code overhead.
     * The memory of the trained model deployments that the retiring node hosts and the receiving node does not is taken off as well.
     * A node without jobs has nothing to strand.
     */
    private static boolean hasReceivingNode(
        DiscoveryNode retiring,
        List<JobDemand> jobs,
        MlAutoscalingContext context,
        Map<String, NodeLoad> loadByNodeId
    ) {
        if (jobs.isEmpty()) {
            return true;
        }
        long batchMemory = jobs.stream().mapToLong(JobDemand::memoryBytes).sum();
        for (DiscoveryNode receiving : context.mlNodes) {
            NodeLoad load = loadByNodeId.get(receiving.getId());
            if (receiving.equals(retiring) == false
                && jobs.stream().allMatch(job -> job.nodeFilter().apply(receiving) == null)
                && load.remainingJobs() >= jobs.size()
                && batchMemory + inferenceMemoryToMove(retiring, receiving, context.modelAssignments.values()) <= load
                    .getFreeMemoryExcludingPerNodeOverhead()) {
                return true;
            }
        }
        return false;
    }

    /**
     * The memory of the deployments that use memory on the retiring node and not yet on the receiving node, as the allocator estimates it.
     * A deployment that also runs on a third node is counted too: the rebalancer restores the lost allocation on any node with
     * room, and it sees the free memory before the jobs of the retiring node are placed.
     */
    private static long inferenceMemoryToMove(
        DiscoveryNode retiring,
        DiscoveryNode receiving,
        Collection<TrainedModelAssignment> assignments
    ) {
        long memory = 0L;
        for (TrainedModelAssignment assignment : assignments) {
            if (consumesMemoryOn(assignment, retiring) && consumesMemoryOn(assignment, receiving) == false) {
                memory += assignment.getTaskParams().estimateMemoryUsageBytes();
            }
        }
        return memory;
    }

    private static boolean consumesMemoryOn(TrainedModelAssignment assignment, DiscoveryNode node) {
        RoutingInfo routing = assignment.getNodeRoutingTable().get(node.getId());
        return routing != null && routing.getState().consumesMemory();
    }

    private static boolean consumesMemory(PersistentTask<?> task) {
        MemoryTrackedTaskState state = MlTasks.getMemoryTrackedTaskState(task);
        return state == null || state.consumesMemory();
    }

    /** The allocator's own compatibility check for the task, or null if the task cannot be checked. */
    private static Function<DiscoveryNode, String> nodeFilter(PersistentTask<?> task) {
        if (task.getParams() instanceof OpenJobAction.JobParams params) {
            var job = params.getJob();
            return job == null ? null : node -> OpenJobPersistentTasksExecutor.nodeFilter(node, job);
        }
        if (task.getParams() instanceof StartDataFrameAnalyticsAction.TaskParams params) {
            return node -> TransportStartDataFrameAnalyticsAction.TaskExecutor.nodeFilter(node, params);
        }
        // Snapshot upgrades run on any node.
        return node -> null;
    }
}
