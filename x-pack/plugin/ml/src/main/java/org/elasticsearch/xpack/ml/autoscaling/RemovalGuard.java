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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.ml.job.JobNodeSelector.AWAITING_LAZY_ASSIGNMENT;

/**
 * Decides whether removing an ML node is safe for the jobs on it.
 * The controller lowers the replica count and Kubernetes deletes the newest pod, so any node can be the one that goes.
 * Every node must therefore be able to hand its jobs to one other node. If a single node takes the whole batch,
 * no order of the placements can strand a job.
 */
final class RemovalGuard {

    /** Why a removal was denied. {@link #description} is used for the log text only. */
    enum Denial {
        NONE(""),
        NO_COMMON_SURVIVOR("the jobs of a node do not fit together on any single other node"),
        SHUTDOWN("an ML node is shutting down"),
        SAVING_NEW_STATE("a snapshot upgrade is saving new state"),
        UNRESOLVED("a job or a node load could not be resolved");

        final String description;

        Denial(String description) {
            this.description = description;
        }
    }

    /** A job to re-place: what the allocator would require for it and which nodes it accepts. */
    private record JobDemand(long memoryBytes, Function<DiscoveryNode, String> nodeFilter) {}

    private RemovalGuard() {}

    /**
     * Checks that the jobs of each ML node can move to one other node.
     * Tiers without anomaly detection, data frame analytics or snapshot upgrade work return {@link Denial#NONE}:
     * inference allocations may be spread over several nodes, so they are left to the legacy check.
     * On a mixed node the inference deployments of the victim also compete with its jobs for the memory of the survivor, because
     * the rebalancer may restore the lost allocations there before the jobs are placed. Every deployment that runs on the victim
     * and not on the survivor is counted in full against that survivor. This is conservative: the allocator may split them,
     * and a deployment that also runs on a third node does not have to move. Both cases can deny a removal that would be safe.
     *
     * @param shuttingDownNodeIds ids of the nodes with a shutdown registered
     * @param nodeLoadOf          the allocator's view of a node's load
     */
    static Denial check(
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
            return Denial.NONE;
        }
        // A shutdown or a state save that cannot restart is no time for a discretionary removal.
        if (context.mlNodes.stream().anyMatch(node -> shuttingDownNodeIds.contains(node.getId()))) {
            return Denial.SHUTDOWN;
        }
        if (context.snapshotUpgradeTasks.stream()
            .anyMatch(task -> SnapshotUpgradeState.SAVING_NEW_STATE.equals(MlTasks.getSnapshotUpgradeState(task)))) {
            return Denial.SAVING_NEW_STATE;
        }

        Map<String, NodeLoad> loadByNodeId = new HashMap<>();
        for (DiscoveryNode node : context.mlNodes) {
            NodeLoad load = nodeLoadOf.apply(node);
            if (load.getError() != null || load.isUseMemory() == false || load.getMaxMlMemory() <= 0) {
                return Denial.UNRESOLVED;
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
                return Denial.UNRESOLVED;
            }
            jobsByNodeId.computeIfAbsent(task.getExecutorNode(), k -> new ArrayList<>()).add(new JobDemand(memory, nodeFilter));
        }

        for (DiscoveryNode victim : context.mlNodes) {
            List<JobDemand> jobs = jobsByNodeId.getOrDefault(victim.getId(), List.of());
            if (jobs.isEmpty() == false && hasCommonSurvivor(victim, jobs, context, loadByNodeId) == false) {
                return Denial.NO_COMMON_SURVIVOR;
            }
        }
        return Denial.NONE;
    }

    /**
     * Capacity is the allocator's: a permanent job slot per job and the free memory after the native code overhead.
     * The memory of the trained model deployments that the victim hosts and the survivor does not is taken off as well.
     */
    private static boolean hasCommonSurvivor(
        DiscoveryNode victim,
        List<JobDemand> jobs,
        MlAutoscalingContext context,
        Map<String, NodeLoad> loadByNodeId
    ) {
        long batchMemory = jobs.stream().mapToLong(JobDemand::memoryBytes).sum();
        for (DiscoveryNode survivor : context.mlNodes) {
            NodeLoad load = loadByNodeId.get(survivor.getId());
            if (survivor.equals(victim) == false
                && jobs.stream().allMatch(job -> job.nodeFilter().apply(survivor) == null)
                && load.remainingJobs() >= jobs.size()
                && batchMemory + inferenceMemoryToMove(victim, survivor, context.modelAssignments.values()) <= load
                    .getFreeMemoryExcludingPerNodeOverhead()) {
                return true;
            }
        }
        return false;
    }

    /**
     * The memory of the deployments that use memory on the victim and not yet on the survivor, as the allocator estimates it.
     * A deployment that also runs on a third node is counted too: the rebalancer restores the lost allocation on any node with
     * room, and it sees the free memory before the jobs of the victim are placed.
     */
    private static long inferenceMemoryToMove(
        DiscoveryNode victim,
        DiscoveryNode survivor,
        Collection<TrainedModelAssignment> assignments
    ) {
        long memory = 0L;
        for (TrainedModelAssignment assignment : assignments) {
            if (consumesMemoryOn(assignment, victim) && consumesMemoryOn(assignment, survivor) == false) {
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
