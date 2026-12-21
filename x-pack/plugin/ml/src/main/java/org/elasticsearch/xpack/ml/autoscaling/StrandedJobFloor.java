/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.autoscaling;

import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.xpack.core.ml.MlTasks;
import org.elasticsearch.xpack.core.ml.action.OpenJobAction;
import org.elasticsearch.xpack.core.ml.action.StartDataFrameAnalyticsAction;
import org.elasticsearch.xpack.core.ml.autoscaling.MlAutoscalingStats;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignmentMetadata;
import org.elasticsearch.xpack.core.ml.utils.MemoryTrackedTaskState;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.action.dataframe.TransportStartDataFrameAnalyticsAction;
import org.elasticsearch.xpack.ml.job.NodeLoad;
import org.elasticsearch.xpack.ml.job.NodeLoadDetector;
import org.elasticsearch.xpack.ml.job.task.OpenJobPersistentTasksExecutor;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static org.elasticsearch.xpack.core.ml.MachineLearningField.USE_AUTO_MACHINE_MEMORY_PERCENT;
import static org.elasticsearch.xpack.ml.MachineLearning.MAX_MACHINE_MEMORY_PERCENT;
import static org.elasticsearch.xpack.ml.MachineLearning.MAX_OPEN_JOBS_PER_NODE;
import static org.elasticsearch.xpack.ml.job.JobNodeSelector.AWAITING_LAZY_ASSIGNMENT;

/**
 * Raises {@code wantedMinNodes} of the legacy ML autoscaling stats to one more than the active ML node count when a waiting job
 * is stranded: it fits an empty node, but no active node that can run it has a free slot and enough memory.
 * Without the flag the floor is computed and logged, and the legacy stats are returned.
 */
public final class StrandedJobFloor {

    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("ml_autoscaling_fragmentation");

    private record WaitingJob(long memoryBytes, Function<DiscoveryNode, String> nodeFilter) {}

    private record Floor(int minNodes, int waitingJobs, int activeNodes) {}

    private final boolean floorIsApplied;
    private final StrandedJobFloorLog log;

    public StrandedJobFloor(boolean floorIsApplied) {
        this.floorIsApplied = floorIsApplied;
        this.log = new StrandedJobFloorLog(floorIsApplied);
    }

    public static StrandedJobFloor fromFeatureFlag() {
        return new StrandedJobFloor(FEATURE_FLAG.isEnabled());
    }

    /** Returns the legacy stats, or a copy with a higher {@code wantedMinNodes} if the floor is applied and a job is stranded. */
    public MlAutoscalingStats apply(
        MlAutoscalingStats legacy,
        ClusterState state,
        ClusterSettings clusterSettings,
        MlMemoryTracker mlMemoryTracker
    ) {
        Optional<Floor> floor;
        try {
            floor = floor(legacy, state, clusterSettings, mlMemoryTracker);
        } catch (RuntimeException e) {
            log.reportFailure(e);
            return legacy;
        }
        if (floor.isEmpty() || floor.get().minNodes() <= legacy.wantedMinNodes()) {
            log.reportNoDifference();
            return legacy;
        }
        log.reportDifference(legacy.wantedMinNodes(), floor.get().minNodes(), floor.get().waitingJobs(), floor.get().activeNodes());
        return floorIsApplied ? withMinNodes(legacy, floor.get().minNodes()) : legacy;
    }

    private static Optional<Floor> floor(
        MlAutoscalingStats legacy,
        ClusterState state,
        ClusterSettings clusterSettings,
        MlMemoryTracker mlMemoryTracker
    ) {
        List<WaitingJob> waitingJobs = waitingJobs(new MlAutoscalingContext(state), mlMemoryTracker);
        if (waitingJobs.isEmpty()) {
            return Optional.empty();
        }
        var shuttingDownNodeIds = state.metadata().nodeShutdowns().getAllNodeIds();
        List<DiscoveryNode> activeNodes = state.nodes()
            .stream()
            .filter(node -> node.getRoles().contains(DiscoveryNodeRole.ML_ROLE) && shuttingDownNodeIds.contains(node.getId()) == false)
            .toList();
        if (activeNodes.isEmpty()) {
            return Optional.empty();
        }

        // The allocator reads the dynamic cluster settings, as legacy autoscaling does not.
        var nodeLoadDetector = new NodeLoadDetector(mlMemoryTracker);
        var trainedModelAssignments = TrainedModelAssignmentMetadata.fromState(state);
        List<NodeLoad> loads = activeNodes.stream()
            .map(
                node -> nodeLoadDetector.detectNodeLoad(
                    state,
                    trainedModelAssignments,
                    node,
                    clusterSettings.get(MAX_OPEN_JOBS_PER_NODE),
                    clusterSettings.get(MAX_MACHINE_MEMORY_PERCENT),
                    clusterSettings.get(USE_AUTO_MACHINE_MEMORY_PERCENT)
                )
            )
            .toList();
        long nodeMemory = loads.get(0).getMaxMlMemory();
        if (loadsAreUsable(loads, nodeMemory) == false) {
            return Optional.empty();
        }

        // Assumes the autoscaler sizes the tier as ceil((model memory + extra model memory) / (ML memory per node - overhead)).
        // If it divides by more, this check skips the floor where the autoscaler would not scale either: a missed scale-up,
        // never an extra node. Do not raise the floor above what the stats already request.
        long memoryPerNode = nodeMemory - legacy.currentPerNodeMemoryOverheadBytes();
        long nodesForMemory = memoryPerNode > 0
            ? Math.ceilDiv(legacy.currentTotalModelMemoryBytes() + legacy.wantedExtraModelMemoryBytes(), memoryPerNode)
            : Long.MAX_VALUE;
        int floor = activeNodes.size() + 1;
        if (nodesForMemory >= floor) {
            return Optional.empty();
        }
        for (WaitingJob job : waitingJobs) {
            if (isStranded(job, nodeMemory, activeNodes, loads)) {
                return Optional.of(new Floor(floor, waitingJobs.size(), activeNodes.size()));
            }
        }
        return Optional.empty();
    }

    /**
     * The jobs that wait for a lazy assignment and consume memory.
     * A job without a known memory requirement gives no signal, as legacy autoscaling returns no-scale then.
     */
    private static List<WaitingJob> waitingJobs(MlAutoscalingContext context, MlMemoryTracker mlMemoryTracker) {
        List<WaitingJob> waitingJobs = new ArrayList<>();
        for (var task : context.anomalyDetectionTasks) {
            if (isWaiting(task) == false) {
                continue;
            }
            var params = (OpenJobAction.JobParams) task.getParams();
            Long memory = mlMemoryTracker.getAnomalyDetectorJobMemoryRequirement(params.getJobId());
            if (memory == null) {
                return List.of();
            }
            var job = params.getJob();
            // A task without a job config cannot be checked for compatibility, so it never counts as stranded.
            waitingJobs.add(
                new WaitingJob(memory, node -> job == null ? "unknown job" : OpenJobPersistentTasksExecutor.nodeFilter(node, job))
            );
        }
        for (var task : context.dataframeAnalyticsTasks) {
            if (isWaiting(task) == false) {
                continue;
            }
            Long memory = mlMemoryTracker.getDataFrameAnalyticsJobMemoryRequirement(MlTasks.dataFrameAnalyticsId(task.getId()));
            if (memory == null) {
                return List.of();
            }
            var params = (StartDataFrameAnalyticsAction.TaskParams) task.getParams();
            waitingJobs.add(new WaitingJob(memory, node -> TransportStartDataFrameAnalyticsAction.TaskExecutor.nodeFilter(node, params)));
        }
        return waitingJobs;
    }

    private static boolean isWaiting(PersistentTasksCustomMetadata.PersistentTask<?> task) {
        MemoryTrackedTaskState state = MlTasks.getMemoryTrackedTaskState(task);
        return AWAITING_LAZY_ASSIGNMENT.equals(task.getAssignment()) && (state == null || state.consumesMemory());
    }

    /** An unknown load or a tier with several node sizes gives no basis for a scale-up. */
    private static boolean loadsAreUsable(List<NodeLoad> loads, long nodeMemory) {
        return nodeMemory > 0 && loads.stream().allMatch(l -> l.getError() == null && l.isUseMemory() && l.getMaxMlMemory() == nodeMemory);
    }

    private static boolean isStranded(WaitingJob job, long nodeMemory, List<DiscoveryNode> activeNodes, List<NodeLoad> loads) {
        // A job larger than an empty node needs a larger node, not one more node of this size.
        if (job.memoryBytes() + MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes() > nodeMemory) {
            return false;
        }
        boolean compatibleNodeExists = false;
        for (int i = 0; i < activeNodes.size(); i++) {
            if (job.nodeFilter().apply(activeNodes.get(i)) == null) {
                compatibleNodeExists = true;
                if (hasRoomFor(job, loads.get(i))) {
                    return false;
                }
            }
        }
        // Without a compatible node, a new node of the same kind would not be compatible either.
        return compatibleNodeExists;
    }

    /** Mirrors the allocator: a permanent slot and enough memory. The transient opening throttle is ignored. */
    private static boolean hasRoomFor(WaitingJob job, NodeLoad load) {
        return load.remainingJobs() > 0 && job.memoryBytes() <= load.getFreeMemoryExcludingPerNodeOverhead();
    }

    private static MlAutoscalingStats withMinNodes(MlAutoscalingStats stats, int minNodes) {
        return new MlAutoscalingStats(
            stats.currentTotalNodes(),
            stats.currentPerNodeMemoryBytes(),
            stats.currentTotalModelMemoryBytes(),
            stats.currentTotalProcessorsInUse(),
            minNodes,
            stats.wantedExtraPerNodeMemoryBytes(),
            stats.wantedExtraPerNodeNodeProcessors(),
            stats.wantedExtraModelMemoryBytes(),
            stats.wantedExtraProcessors(),
            stats.unwantedNodeMemoryBytesToRemove(),
            stats.currentPerNodeMemoryOverheadBytes(),
            stats.nodeDeletionCosts()
        );
    }
}
