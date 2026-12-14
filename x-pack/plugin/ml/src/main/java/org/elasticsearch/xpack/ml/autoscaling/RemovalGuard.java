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
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignment;
import org.elasticsearch.xpack.core.ml.job.snapshot.upgrade.SnapshotUpgradeState;
import org.elasticsearch.xpack.core.ml.utils.MemoryTrackedTaskState;
import org.elasticsearch.xpack.core.ml.utils.MlTaskParams;
import org.elasticsearch.xpack.ml.action.dataframe.TransportStartDataFrameAnalyticsAction;
import org.elasticsearch.xpack.ml.autoscaling.MlAutoscalingResourceTracker.MlDummyAutoscalingEntity;
import org.elasticsearch.xpack.ml.autoscaling.StrandedJobProbe.JobDemand;
import org.elasticsearch.xpack.ml.job.NodeLoad;
import org.elasticsearch.xpack.ml.job.task.OpenJobPersistentTasksExecutor;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.ToIntFunction;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.ml.job.JobNodeSelector.AWAITING_LAZY_ASSIGNMENT;

/**
 * Decides whether removing a node is safe for the jobs on it. Kubernetes picks the pod to delete, so every node must be safe to lose.
 * The jobs of a node are re-placed one by one. If one other node takes the whole batch, no order of the placements can strand a job.
 */
final class RemovalGuard {

    /** Why a removal was denied. Used only for the log text. */
    enum Denial {
        NONE(""),
        NO_COMMON_SURVIVOR(" (no common survivor)"),
        MIXED_VICTIM(" (mixed victim)"),
        UNVERIFIED(" (unverified)");

        final String description;

        Denial(String description) {
            this.description = description;
        }
    }

    /** The active nodes, how loaded they are, and what a removal must leave free on a survivor. */
    record Cluster(
        List<DiscoveryNode> nodes,
        Function<DiscoveryNode, NodeLoad> loadOf,
        ToIntFunction<String> freeProcessorsOf,
        MlDummyAutoscalingEntity dummy
    ) {}

    private RemovalGuard() {}

    static boolean hasJobWork(MlAutoscalingContext context) {
        return Stream.of(context.anomalyDetectionTasks, context.dataframeAnalyticsTasks, context.snapshotUpgradeTasks)
            .flatMap(Collection::stream)
            .anyMatch(RemovalGuard::consumesMemory);
    }

    static Denial check(MlAutoscalingContext context, MlMemoryTracker memoryTracker, Cluster cluster) {
        List<DiscoveryNode> activeNodes = cluster.nodes();
        Set<String> activeIds = new HashSet<>();
        activeNodes.forEach(n -> activeIds.add(n.getId()));
        // A shutdown or a state save that cannot restart is no time for a discretionary removal.
        if (activeNodes.size() < context.mlNodes.size() || savesNewState(context)) {
            return Denial.UNVERIFIED;
        }
        Map<String, List<JobDemand>> jobsByNode = jobsByNode(context, memoryTracker, activeIds);
        List<NodeLoad> loads = activeNodes.stream().map(cluster.loadOf()).toList();
        if (jobsByNode == null
            || loads.stream().anyMatch(l -> l.getError() != null || l.isUseMemory() == false || l.getMaxMlMemory() <= 0)) {
            return Denial.UNVERIFIED;
        }
        for (DiscoveryNode victim : activeNodes) {
            List<JobDemand> jobs = jobsByNode.getOrDefault(victim.getId(), List.of());
            if (jobs.isEmpty() == false && hasCommonSurvivor(victim, jobs, cluster, loads) == false) {
                return Denial.NO_COMMON_SURVIVOR;
            }
        }
        Set<String> consumingInferenceNodes = consumingInferenceNodes(context);
        boolean mixedVictim = jobsByNode.entrySet().stream().anyMatch(e -> consumingInferenceNodes.contains(e.getKey()));
        return mixedVictim ? Denial.MIXED_VICTIM : Denial.NONE;
    }

    private static boolean hasCommonSurvivor(DiscoveryNode victim, List<JobDemand> jobs, Cluster cluster, List<NodeLoad> loads) {
        List<DiscoveryNode> nodes = cluster.nodes();
        long memory = jobs.stream().mapToLong(JobDemand::memoryBytes).sum() + cluster.dummy().memory();
        for (int i = 0; i < nodes.size(); i++) {
            DiscoveryNode survivor = nodes.get(i);
            NodeLoad load = loads.get(i);
            // The dummy entity takes memory and processors on the survivor but no job slot.
            if (survivor.equals(victim) == false
                && jobs.stream().allMatch(job -> job.nodeFilter().apply(survivor) == null)
                && load.remainingJobs() >= jobs.size()
                && memory <= load.getFreeMemoryExcludingPerNodeOverhead()
                && cluster.freeProcessorsOf().applyAsInt(survivor.getId()) >= cluster.dummy().processors()) {
                return true;
            }
        }
        return false;
    }

    private static boolean consumesMemory(PersistentTask<?> task) {
        MemoryTrackedTaskState state = MlTasks.getMemoryTrackedTaskState(task);
        return state == null || state.consumesMemory();
    }

    private static boolean savesNewState(MlAutoscalingContext context) {
        return context.snapshotUpgradeTasks.stream()
            .anyMatch(t -> SnapshotUpgradeState.SAVING_NEW_STATE.equals(MlTasks.getSnapshotUpgradeState(t)));
    }

    /** The nodes with a consuming inference route that has target allocations. Failed and stopped routes do not count. */
    private static Set<String> consumingInferenceNodes(MlAutoscalingContext context) {
        Set<String> nodeIds = new HashSet<>();
        for (TrainedModelAssignment assignment : context.modelAssignments.values()) {
            assignment.getNodeRoutingTable().forEach((nodeId, route) -> {
                if (route.getState().consumesMemory() && route.getTargetAllocations() > 0) {
                    nodeIds.add(nodeId);
                }
            });
        }
        return nodeIds;
    }

    /** Returns null if a job cannot be resolved: no node, no memory, or no job config. */
    private static Map<String, List<JobDemand>> jobsByNode(
        MlAutoscalingContext context,
        MlMemoryTracker memoryTracker,
        Set<String> activeIds
    ) {
        Map<String, List<JobDemand>> result = new HashMap<>();
        List<PersistentTask<?>> tasks = new ArrayList<>();
        Stream.of(context.anomalyDetectionTasks, context.dataframeAnalyticsTasks, context.snapshotUpgradeTasks).forEach(tasks::addAll);
        for (PersistentTask<?> task : tasks) {
            if (consumesMemory(task) == false || AWAITING_LAZY_ASSIGNMENT.equals(task.getAssignment())) {
                continue;
            }
            Function<DiscoveryNode, String> filter = compatibility(task);
            String mlId = ((MlTaskParams) task.getParams()).getMlId();
            Long memory = memoryTracker.getJobMemoryRequirement(task.getTaskName(), mlId);
            if (filter == null || memory == null || activeIds.contains(task.getExecutorNode()) == false) {
                return null;
            }
            result.computeIfAbsent(task.getExecutorNode(), k -> new ArrayList<>()).add(new JobDemand(memory, filter));
        }
        return result;
    }

    /** The allocator's own compatibility check for the task, or null if the task cannot be checked. */
    static Function<DiscoveryNode, String> compatibility(PersistentTask<?> task) {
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
