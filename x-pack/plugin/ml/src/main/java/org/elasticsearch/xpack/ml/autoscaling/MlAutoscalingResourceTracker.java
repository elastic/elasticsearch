/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 *
 * this file was contributed to by a Generative AI
 */

package org.elasticsearch.xpack.ml.autoscaling;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.core.ml.MlTasks;
import org.elasticsearch.xpack.core.ml.action.OpenJobAction;
import org.elasticsearch.xpack.core.ml.autoscaling.MlAutoscalingStats;
import org.elasticsearch.xpack.core.ml.inference.assignment.Priority;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignment;
import org.elasticsearch.xpack.core.ml.utils.MemoryTrackedTaskState;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.autoscaling.FragmentationAwareScaling.Decision;
import org.elasticsearch.xpack.ml.job.NodeLoadDetector;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;
import org.elasticsearch.xpack.ml.utils.MlProcessors;
import org.elasticsearch.xpack.ml.utils.NativeMemoryCalculator;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.xpack.ml.MachineLearning.DUMMY_ENTITY_MEMORY;
import static org.elasticsearch.xpack.ml.MachineLearning.DUMMY_ENTITY_PROCESSORS;
import static org.elasticsearch.xpack.ml.MachineLearning.MAX_OPEN_JOBS_PER_NODE;
import static org.elasticsearch.xpack.ml.job.JobNodeSelector.AWAITING_LAZY_ASSIGNMENT;

/**
 * This handles ML autoscaling just for serverless.
 * For classic cloud, see: {@link MlAutoscalingDeciderService}.
 */
public final class MlAutoscalingResourceTracker {
    private static final Logger logger = LogManager.getLogger(MlAutoscalingResourceTracker.class);

    /**
     * @param memory     (bytes)
     * @param processors (count)
     * @param jobs       (count)
     */
    record MlJobRequirements(long memory, int processors, int jobs) {
        static MlJobRequirements of(long memory, int processors, int jobs) {
            return new MlJobRequirements(memory, processors, jobs);
        }

        static MlJobRequirements of(long memory, int processors) {
            return new MlJobRequirements(memory, processors, 1);
        }
    }

    record MlDummyAutoscalingEntity(long memory, int processors) {
        static MlDummyAutoscalingEntity of(long memory, int processors) {
            return new MlDummyAutoscalingEntity(memory, processors);
        }
    }

    private MlAutoscalingResourceTracker() {}

    public static void getMlAutoscalingStats(
        ClusterState clusterState,
        ClusterSettings clusterSettings,
        MlMemoryTracker mlMemoryTracker,
        Settings settings,
        FragmentationAwareScaling fragmentationAwareScaling,
        ActionListener<MlAutoscalingStats> listener
    ) {
        Map<String, Long> nodeSizeByMlNode = clusterState.nodes()
            .stream()
            .filter(node -> node.getRoles().contains(DiscoveryNodeRole.ML_ROLE))
            .collect(Collectors.toMap(DiscoveryNode::getId, node -> NodeLoadDetector.getNodeSize(node).orElse(0L)));

        String firstMlNode = (nodeSizeByMlNode.size() > 0) ? nodeSizeByMlNode.keySet().iterator().next() : null;

        // the next 2 values are only used iff > 0 and iff all nodes have the same container size
        long modelMemoryAvailableFirstNode = (firstMlNode != null)
            ? NativeMemoryCalculator.allowedBytesForMl(clusterState.nodes().get(firstMlNode), settings).orElse(0L)
            : 0L;
        int processorsAvailableFirstNode = (firstMlNode != null)
            ? MlProcessors.get(clusterState.nodes().get(firstMlNode), clusterSettings.get(MachineLearning.ALLOCATED_PROCESSORS_SCALE))
                .roundUp()
            : 0;

        MlDummyAutoscalingEntity mlDummyAutoscalingEntity = new MlDummyAutoscalingEntity(
            // Treat a ByteSizeValue of -1 as 0, since 0 is the default dummy entity size
            Math.max(0L, DUMMY_ENTITY_MEMORY.get(settings).getBytes()),
            DUMMY_ENTITY_PROCESSORS.get(settings)
        );

        // Todo: MAX_LOW_PRIORITY_MODELS_PER_NODE not checked yet
        int maxOpenJobsPerNode = clusterSettings.get(MAX_OPEN_JOBS_PER_NODE);

        getMemoryAndProcessors(
            new MlAutoscalingContext(clusterState),
            mlMemoryTracker,
            nodeSizeByMlNode,
            clusterState.metadata().nodeShutdowns().getAllNodeIds(),
            modelMemoryAvailableFirstNode,
            processorsAvailableFirstNode,
            maxOpenJobsPerNode,
            mlDummyAutoscalingEntity,
            clusterSettings.get(MachineLearning.ALLOCATED_PROCESSORS_SCALE),
            fragmentationAwareScaling,
            listener
        );
    }

    static void getMemoryAndProcessors(
        MlAutoscalingContext autoscalingContext,
        MlMemoryTracker mlMemoryTracker,
        Map<String, Long> nodeSizeByMlNode,
        Set<String> shuttingDownNodeIds,
        long perNodeAvailableModelMemoryBytes,
        int perNodeAvailableProcessors,
        int maxOpenJobsPerNode,
        MlDummyAutoscalingEntity dummyAutoscalingEntity,
        int allocatedProcessorsScale,
        FragmentationAwareScaling fragmentationAwareScaling,
        ActionListener<MlAutoscalingStats> listener
    ) {

        Map<String, List<MlJobRequirements>> jobRequirementsByNode = new HashMap<>();
        // Memory of AD and DFA jobs waiting for a node, used to find jobs that fit on no current node (fragmentation)
        List<Long> waitingJobsMemory = new ArrayList<>();

        int numberMlNodes = nodeSizeByMlNode.size();

        // If the ML nodes in the cluster have different sizes, return 0.
        // Otherwise, return the size, in bytes, of the container size of the ML nodes for a single container.
        long perNodeMemoryInBytes = nodeSizeByMlNode.values().stream().distinct().count() != 1
            ? 0L
            : nodeSizeByMlNode.values().iterator().next();

        long existingModelMemoryBytes = 0;
        long extraPerNodeModelMemoryBytes = 0;
        long extraModelMemoryInBytes = 0;
        int extraPerNodeProcessors = 0;
        int extraProcessors = 0;
        int sumOfCurrentlyExistingAndUsedProcessors = 0;

        logger.debug(
            "getting ml resources, found [{}] ad jobs, [{}] dfa jobs and [{}] inference deployments",
            autoscalingContext.anomalyDetectionTasks.size(),
            autoscalingContext.dataframeAnalyticsTasks.size(),
            autoscalingContext.modelAssignments.size()
        );

        // Start with `wantedMinNodes = 0`. If any ML job is started this will be increased to 1 in the loops below,
        // and further adjustments are made for trained models depending on allocations.
        int minNodes = 0;

        // anomaly detection
        for (var task : autoscalingContext.anomalyDetectionTasks) {
            MemoryTrackedTaskState state = MlTasks.getMemoryTrackedTaskState(task);
            if (state != null && state.consumesMemory() == false) {
                continue;
            }

            String jobId = ((OpenJobAction.JobParams) task.getParams()).getJobId();
            Long jobMemory = mlMemoryTracker.getAnomalyDetectorJobMemoryRequirement(jobId);
            if (jobMemory == null) {
                logger.debug("could not find memory requirement for job [{}], returning no-scale", jobId);
                listener.onResponse(noScaleStats(numberMlNodes));
                return;
            }

            minNodes = 1;

            if (AWAITING_LAZY_ASSIGNMENT.equals(task.getAssignment())) {
                logger.debug("job [{}] lacks assignment , memory required [{}]", jobId, jobMemory);

                // implementation decision: don't count processors for AD, if this gets a revisit, ensure to change it for the
                // old autoscaling, too
                extraPerNodeModelMemoryBytes = Math.max(extraPerNodeModelMemoryBytes, jobMemory);
                extraModelMemoryInBytes += jobMemory;
                waitingJobsMemory.add(jobMemory);
            } else {
                logger.debug("job [{}] assigned to [{}], memory required [{}]", jobId, task.getAssignment(), jobMemory);

                existingModelMemoryBytes += jobMemory;

                jobRequirementsByNode.computeIfAbsent(task.getExecutorNode(), k -> new ArrayList<>())
                    .add(MlJobRequirements.of(jobMemory, 0));
            }
        }

        // data frame analytics
        for (var task : autoscalingContext.dataframeAnalyticsTasks) {
            MemoryTrackedTaskState state = MlTasks.getMemoryTrackedTaskState(task);
            if (state != null && state.consumesMemory() == false) {
                continue;
            }

            String jobId = MlTasks.dataFrameAnalyticsId(task.getId());
            Long jobMemory = mlMemoryTracker.getDataFrameAnalyticsJobMemoryRequirement(jobId);
            if (jobMemory == null) {
                logger.debug("could not find memory requirement for job [{}], returning no-scale", jobId);
                listener.onResponse(noScaleStats(numberMlNodes));
                return;
            }

            minNodes = 1;

            if (AWAITING_LAZY_ASSIGNMENT.equals(task.getAssignment())) {
                logger.debug("dfa job [{}] lacks assignment , memory required [{}]", jobId, jobMemory);

                // implementation decision: don't count processors for DFA, if this gets a revisit, ensure to change it for the
                // old autoscaling, too
                extraPerNodeModelMemoryBytes = Math.max(extraPerNodeModelMemoryBytes, jobMemory);
                extraModelMemoryInBytes += jobMemory;
                waitingJobsMemory.add(jobMemory);
            } else {
                logger.debug("dfa job [{}] assigned to [{}], memory required [{}]", jobId, task.getAssignment(), jobMemory);

                existingModelMemoryBytes += jobMemory;
                jobRequirementsByNode.computeIfAbsent(task.getExecutorNode(), k -> new ArrayList<>())
                    .add(MlJobRequirements.of(jobMemory, 0));
            }
        }

        // trained models
        int numberOfAvailableProcessors = (int) Math.floor(
            MlProcessors.getTotalMlNodeProcessors(autoscalingContext.mlNodes, allocatedProcessorsScale).count()
        ) - totalAssignedProcessors(autoscalingContext);
        for (var modelAssignment : autoscalingContext.modelAssignments.entrySet()) {
            TrainedModelAssignment assignment = modelAssignment.getValue();
            final int numberOfRequestedAllocations = assignment.getTaskParams().getNumberOfAllocations();
            final int numberOfThreadsPerAllocation = assignment.getTaskParams().getThreadsPerAllocation();
            final long estimatedMemoryUsage = assignment.getTaskParams().estimateMemoryUsageBytes();
            final int numberOfTargetAllocationsOnExistingNodes = assignment.totalTargetAllocations();
            final int numMissingAllocations = numberOfRequestedAllocations - numberOfTargetAllocationsOnExistingNodes;
            final int numMissingProcessors = numMissingAllocations * numberOfThreadsPerAllocation;
            int numExistingProcessorsToBeUsed = Math.min(numMissingProcessors, numberOfAvailableProcessors);

            if (numberOfRequestedAllocations == 0) {
                continue;
            }
            if (assignment.getNodeRoutingTable().isEmpty() == false
                && assignment.getNodeRoutingTable().values().stream().allMatch(r -> r.getState().consumesMemory() == false)) {
                // Ignore states that don't consume memory, for example all allocations are failed or stopped
                // if the node routing table is empty, then it will match the above condition, but it needs to be handled in the next branch
                continue;
            }

            if (assignment.getNodeRoutingTable().isEmpty() == false) {
                // if the routing table is non-empty, this is an existing model
                existingModelMemoryBytes += estimatedMemoryUsage;
            } else {
                // only increase memory requirements for new models
                extraPerNodeModelMemoryBytes += Math.max(extraPerNodeModelMemoryBytes, estimatedMemoryUsage);
                extraModelMemoryInBytes += estimatedMemoryUsage;
            }

            // if not low priority, check processor requirements.
            if (Priority.LOW.equals(modelAssignment.getValue().getTaskParams().getPriority()) == false) {
                if (numMissingProcessors > numberOfAvailableProcessors) {
                    // as assignments can be placed on different nodes, we only need numberOfThreadsPerAllocation here
                    extraProcessors += numMissingProcessors - numExistingProcessorsToBeUsed;
                    extraPerNodeProcessors = Math.max(extraPerNodeProcessors, 1); // if extra processors >0, we need at least 1
                                                                                  // extraPerNodeProcessors
                }
                if (perNodeAvailableProcessors < numberOfThreadsPerAllocation) {
                    extraPerNodeProcessors = Math.max(extraPerNodeProcessors, numberOfThreadsPerAllocation);
                }
                numberOfAvailableProcessors -= numExistingProcessorsToBeUsed;
            }

            if (extraProcessors > 0 || extraPerNodeProcessors > 0 || extraModelMemoryInBytes > 0 || extraPerNodeModelMemoryBytes > 0) {
                logger.info(
                    () -> format(
                        "trained model [%s] assigned to [%s], waiting for [%d] allocations to start due to missing hardware",
                        modelAssignment.getKey(),
                        Strings.arrayToCommaDelimitedString(modelAssignment.getValue().getStartedNodes()),
                        numMissingAllocations
                    )
                );
            }

            for (String node : modelAssignment.getValue().getNodeRoutingTable().keySet()) {
                sumOfCurrentlyExistingAndUsedProcessors += modelAssignment.getValue().getNodeRoutingTable().get(node).getTargetAllocations()
                    * numberOfThreadsPerAllocation;

                jobRequirementsByNode.computeIfAbsent(node, k -> new ArrayList<>())
                    .add(
                        MlJobRequirements.of(
                            estimatedMemoryUsage,
                            Priority.LOW.equals(modelAssignment.getValue().getTaskParams().getPriority())
                                ? 0
                                : modelAssignment.getValue().getNodeRoutingTable().get(node).getTargetAllocations()
                                    * numberOfThreadsPerAllocation
                        )
                    );
            }

            // min(3, max(number of allocations over all deployed models)
            // the minimum number of nodes is equal to the number of allocations, up to 3
            // if the number of allocations is greater than 3, then wantedMinNodes is still 3
            // in theory this should help availability for 2-3 allocations
            // the planner should split over all available nodes
            minNodes = Math.min(3, Math.max(minNodes, numberOfRequestedAllocations));
        }

        // dummy autoscaling entity
        if (dummyEntityFitsOnLeastLoadedNode(
            jobRequirementsByNode,
            perNodeAvailableModelMemoryBytes,
            perNodeAvailableProcessors,
            dummyAutoscalingEntity
        ) == false) {
            logger.debug(
                "Scaling up due to dummy entity: dummyEntityMemory: [{}], dummyEntityProcessors: [{}]",
                dummyAutoscalingEntity.memory,
                dummyAutoscalingEntity.processors
            );

            existingModelMemoryBytes += dummyAutoscalingEntity.memory;
            sumOfCurrentlyExistingAndUsedProcessors += dummyAutoscalingEntity.processors;
        }

        // The decision is made twice. Only the one of the enabled mode is returned. The other one is logged when it differs.
        boolean noJobWaitsAndNothingIsMissing = extraModelMemoryInBytes == 0 && extraProcessors == 0;
        boolean totalMemoryFitsOnFewerNodes = existingModelMemoryBytes <= perNodeMemoryInBytes * (numberMlNodes - 1);
        Decision legacy = new Decision(
            minNodes,
            canRemoveNode(
                perNodeMemoryInBytes,
                perNodeAvailableModelMemoryBytes,
                noJobWaitsAndNothingIsMissing && totalMemoryFitsOnFewerNodes,
                minNodes,
                numberMlNodes,
                jobRequirementsByNode,
                perNodeAvailableModelMemoryBytes,
                false,
                perNodeAvailableProcessors,
                maxOpenJobsPerNode,
                dummyAutoscalingEntity
            )
        );
        Decision aware;
        try {
            // The job node selector needs the job plus the per-node native code overhead to fit into the ML memory of a node.
            // The scale-down check uses the same capacity, so a node it removes never leaves a job the scale-up check rejects.
            long perNodeJobCapacityBytes = perNodeAvailableModelMemoryBytes - MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes();
            int awareMinNodes = minNodesForWaitingJobs(
                minNodes,
                perNodeMemoryInBytes,
                perNodeJobCapacityBytes,
                nodeSizeByMlNode.keySet(),
                shuttingDownNodeIds,
                jobRequirementsByNode,
                waitingJobsMemory,
                perNodeAvailableProcessors,
                maxOpenJobsPerNode
            );
            aware = new Decision(
                awareMinNodes,
                canRemoveNode(
                    perNodeMemoryInBytes,
                    perNodeAvailableModelMemoryBytes,
                    noJobWaitsAndNothingIsMissing && totalMemoryFitsOnFewerNodes,
                    awareMinNodes,
                    numberMlNodes,
                    jobRequirementsByNode,
                    perNodeJobCapacityBytes,
                    true,
                    perNodeAvailableProcessors,
                    maxOpenJobsPerNode,
                    dummyAutoscalingEntity
                )
            );
            int activeNodes = (int) nodeSizeByMlNode.keySet().stream().filter(id -> shuttingDownNodeIds.contains(id) == false).count();
            fragmentationAwareScaling.report(legacy, aware, waitingJobsMemory.size(), activeNodes);
        } catch (RuntimeException e) {
            fragmentationAwareScaling.reportFailure(e);
            aware = legacy;
        }
        Decision decision = fragmentationAwareScaling.isEnabled() ? aware : legacy;
        minNodes = decision.minNodes();
        long removeNodeMemoryInBytes = decision.removeNode() ? perNodeMemoryInBytes : 0;

        // if we need extra processors, we need to tell the elasticsearch-autoscaler that we need at least 1 processor per node
        assert extraProcessors == 0 || extraPerNodeProcessors > 0;

        listener.onResponse(
            new MlAutoscalingStats(
                numberMlNodes,
                perNodeMemoryInBytes,
                existingModelMemoryBytes,
                sumOfCurrentlyExistingAndUsedProcessors,
                minNodes,
                extraPerNodeModelMemoryBytes,
                extraPerNodeProcessors,
                extraModelMemoryInBytes,
                extraProcessors,
                removeNodeMemoryInBytes,
                MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes()
            )
        );
    }

    /**
     * Only consider a downscale if no scaling event is in progress, the model memory on the nodes is known, no job waits for
     * assignment, the total memory usage fits on one node less and the current number of nodes is above the minimum.
     */
    private static boolean canRemoveNode(
        long perNodeMemoryInBytes,
        long perNodeAvailableModelMemoryBytes,
        boolean nothingWaitsAndTotalFitsOnFewerNodes,
        int minNodes,
        int numberMlNodes,
        Map<String, List<MlJobRequirements>> jobRequirementsByNode,
        long perNodeJobCapacityBytes,
        boolean anyNodeMayBeRemoved,
        int perNodeAvailableProcessors,
        int maxOpenJobsPerNode,
        MlDummyAutoscalingEntity dummyAutoscalingEntity
    ) {
        return perNodeMemoryInBytes > 0
            && perNodeAvailableModelMemoryBytes > 0
            && nothingWaitsAndTotalFitsOnFewerNodes
            && minNodes < numberMlNodes
            && (jobRequirementsByNode.size() < numberMlNodes // a node has no assigned jobs
                || checkIfOneNodeCouldBeRemoved(
                    jobRequirementsByNode,
                    perNodeJobCapacityBytes,
                    perNodeAvailableProcessors,
                    maxOpenJobsPerNode,
                    dummyAutoscalingEntity,
                    anyNodeMayBeRemoved
                ));
    }

    /**
     * Jobs waiting for a node are counted as extra memory, which the autoscaler adds to the tier total. When free memory is
     * fragmented, the total fits the current nodes although some waiting job fits on none of them, and no node is added.
     * Returns the node count that places all waiting jobs instead, or {@code minNodes} when they fit.
     * Jobs that only wait for an opening slot are placeable.
     */
    private static int minNodesForWaitingJobs(
        int minNodes,
        long perNodeMemoryInBytes,
        long perNodeJobCapacityBytes,
        Collection<String> mlNodeIds,
        Set<String> shuttingDownNodeIds,
        Map<String, List<MlJobRequirements>> jobRequirementsByNode,
        List<Long> waitingJobsMemory,
        int perNodeAvailableProcessors,
        int maxOpenJobsPerNode
    ) {
        if (perNodeMemoryInBytes <= 0 || perNodeJobCapacityBytes <= 0 || waitingJobsMemory.isEmpty()) {
            return minNodes;
        }
        List<String> activeMlNodes = mlNodeIds.stream().filter(id -> shuttingDownNodeIds.contains(id) == false).toList();
        int additionalNodes = additionalNodesForWaitingJobs(
            jobRequirementsByNode,
            activeMlNodes,
            waitingJobsMemory,
            perNodeJobCapacityBytes,
            perNodeAvailableProcessors,
            maxOpenJobsPerNode
        );
        return additionalNodes > 0 ? Math.max(minNodes, activeMlNodes.size() + additionalNodes) : minNodes;
    }

    /**
     * Returns how many empty nodes of the current size must be added so that all waiting jobs can be placed, or 0 when they fit
     * on the given nodes or when a waiting job is too large for a node of the current size (vertical scaling is needed then).
     */
    static int additionalNodesForWaitingJobs(
        Map<String, List<MlJobRequirements>> jobRequirementsByNode,
        Collection<String> targetNodeIds,
        List<Long> waitingJobsMemory,
        long perNodeJobCapacityBytes,
        int perNodeProcessors,
        int maxOpenJobsPerNode
    ) {
        if (waitingJobsMemory.stream().anyMatch(memory -> memory > perNodeJobCapacityBytes)) {
            return 0;
        }
        Map<String, MlJobRequirements> loadByNode = new HashMap<>();
        for (String nodeId : targetNodeIds) {
            loadByNode.put(nodeId, sum(jobRequirementsByNode.getOrDefault(nodeId, List.of())));
        }

        // Same placement as the scale-down check: if that check removed a node, its jobs pass here and the tier does not flip-flop.
        List<MlJobRequirements> waitingJobs = waitingJobsMemory.stream().map(memory -> MlJobRequirements.of(memory, 0)).toList();
        if (loadByNode.values().stream().anyMatch(load -> load.jobs() < maxOpenJobsPerNode)
            && checkIfJobsCanBeMovedInLeastEfficientWay(
                waitingJobs,
                loadByNode,
                perNodeJobCapacityBytes,
                perNodeProcessors,
                maxOpenJobsPerNode
            ) == 0L) {
            return 0;
        }

        // Best fit decreasing onto the current nodes, then first fit decreasing of the rest onto new empty nodes.
        List<NodeSpace> currentNodes = loadByNode.values()
            .stream()
            .map(load -> new NodeSpace(perNodeJobCapacityBytes - load.memory(), maxOpenJobsPerNode - load.jobs()))
            .toList();
        List<NodeSpace> newNodes = new ArrayList<>();
        for (long jobMemory : waitingJobsMemory.stream().sorted(Comparator.reverseOrder()).toList()) {
            NodeSpace node = tightestFit(currentNodes, jobMemory).or(() -> firstFit(newNodes, jobMemory)).orElseGet(() -> {
                NodeSpace emptyNode = new NodeSpace(perNodeJobCapacityBytes, maxOpenJobsPerNode);
                newNodes.add(emptyNode);
                return emptyNode;
            });
            node.place(jobMemory);
        }
        return newNodes.size();
    }

    /** Memory and job slots left on a node while waiting jobs are placed. */
    private static final class NodeSpace {
        private long freeMemory;
        private int freeSlots;

        NodeSpace(long freeMemory, int freeSlots) {
            this.freeMemory = freeMemory;
            this.freeSlots = freeSlots;
        }

        boolean fits(long jobMemory) {
            return freeSlots > 0 && freeMemory >= jobMemory;
        }

        void place(long jobMemory) {
            assert fits(jobMemory);
            freeMemory -= jobMemory;
            freeSlots--;
        }
    }

    /** The node that fits the job with the least free memory left, then the fewest free slots. Leaves large holes for large jobs. */
    private static Optional<NodeSpace> tightestFit(List<NodeSpace> nodes, long jobMemory) {
        return nodes.stream()
            .filter(node -> node.fits(jobMemory))
            .min(Comparator.<NodeSpace>comparingLong(node -> node.freeMemory).thenComparingInt(node -> node.freeSlots));
    }

    private static Optional<NodeSpace> firstFit(List<NodeSpace> nodes, long jobMemory) {
        return nodes.stream().filter(node -> node.fits(jobMemory)).findFirst();
    }

    private static MlJobRequirements sum(List<MlJobRequirements> requirements) {
        return requirements.stream()
            .reduce(
                MlJobRequirements.of(0L, 0, 0),
                (subtotal, element) -> MlJobRequirements.of(
                    subtotal.memory + element.memory,
                    subtotal.processors + element.processors,
                    subtotal.jobs + element.jobs
                )
            );
    }

    private static int totalAssignedProcessors(MlAutoscalingContext autoscalingContext) {
        return autoscalingContext.modelAssignments.values().stream().mapToInt(TrainedModelAssignment::totalTargetProcessors).sum();
    }

    /**
     * Check if the dummy autoscaling entity task can be added by placing
     * the task on the least loaded node.
     * <p>
     * If there exists a node that can accommodate the dummy entity then return true (nothing to do),
     * else return false and increment the memory and processor counts accordingly.
     * <p>
     * We perform the calculation by identifying the least loaded node in terms of memory
     * and determining if the addition of the dummy entity's memory and processor requirements could
     * be accommodated on it.
     * <p>
     * If the calculation returns false then treat the case as for a single trained model job
     * that is already assigned, i.e. increment modelMemoryBytesSum and currentTotalProcessorsInUse appropriately.
     *
     * @param perNodeJobRequirements per Node lists of requirements
     * @param perNodeMemoryInBytes   total model memory available on every node
     * @param perNodeProcessors      total processors on every node
     * @param dummyAutoscalingEntity "dummy" entity requirements used to potentially trigger a scaling event
     * @return true if the dummy entity can be accommodated, false if not
     */
    static boolean dummyEntityFitsOnLeastLoadedNode(
        Map<String, List<MlJobRequirements>> perNodeJobRequirements, // total up requirements...
        long perNodeMemoryInBytes,
        int perNodeProcessors,
        MlDummyAutoscalingEntity dummyAutoscalingEntity
    ) {

        if (dummyAutoscalingEntity.processors == 0 && dummyAutoscalingEntity.memory == 0L) {
            return true;
        }

        if (perNodeJobRequirements.isEmpty()) {
            return false;
        }

        // Note: we check least loaded based _only_ on memory...
        Optional<MlJobRequirements> leastLoadedNodeRequirements = perNodeJobRequirements.values()
            .stream()
            .map(
                value -> value.stream()
                    .reduce(
                        MlJobRequirements.of(0L, 0, 0),
                        (subtotal, element) -> MlJobRequirements.of(
                            subtotal.memory + element.memory,
                            subtotal.processors + element.processors,
                            subtotal.jobs + element.jobs
                        )
                    )
            )
            .min(Comparator.comparingLong(value -> value.memory));

        assert leastLoadedNodeRequirements.get().memory >= 0L;
        assert leastLoadedNodeRequirements.get().processors >= 0;

        // Check if the dummy entity could be accommodated
        if (leastLoadedNodeRequirements.get().memory + dummyAutoscalingEntity.memory > perNodeMemoryInBytes) {
            return false;
        }

        if (leastLoadedNodeRequirements.get().processors + dummyAutoscalingEntity.processors > perNodeProcessors) {
            return false;
        }

        return true;
    }

    /**
     * Return some autoscaling stats that tell the autoscaler not to change anything, but without making it think an error has occurred.
     */
    public static MlAutoscalingStats noScaleStats(ClusterState clusterState) {
        int numberMlNodes = (int) clusterState.nodes().stream().filter(node -> node.getRoles().contains(DiscoveryNodeRole.ML_ROLE)).count();
        return noScaleStats(numberMlNodes);
    }

    private static MlAutoscalingStats noScaleStats(int numberMlNodes) {
        return new MlAutoscalingStats(
            numberMlNodes,
            0,
            0,
            0,
            Math.min(3, numberMlNodes),
            0,
            0,
            0,
            0,
            0,
            MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes()
        );
    }

    /**
     * Check if a node can be removed by placing its jobs on the other nodes.
     *
     * @param perNodeJobRequirements per Node lists of requirements. The key {@code null} holds jobs without an executor node.
     * @param perNodeMemoryInBytes   memory for jobs available on every node
     * @param maxOpenJobsPerNode     the maximum number of jobs per node
     * @param anyNodeMayBeRemoved    {@code false} checks only the least loaded node. {@code true} requires that the jobs of every node fit
     *                               on the others, because the platform and not ML chooses the node that goes away.
     * @return true if a node can be removed, false if not
     */
    static boolean checkIfOneNodeCouldBeRemoved(
        Map<String, List<MlJobRequirements>> perNodeJobRequirements,
        long perNodeMemoryInBytes,
        int perNodeProcessors,
        int maxOpenJobsPerNode,
        MlDummyAutoscalingEntity dummyAutoscalingEntity,
        boolean anyNodeMayBeRemoved
    ) {
        if (perNodeJobRequirements.size() <= 1) {
            return false;
        }

        Map<String, MlJobRequirements> perNodeMlJobRequirementSum = new HashMap<>();
        perNodeJobRequirements.forEach((node, requirements) -> perNodeMlJobRequirementSum.put(node, sum(requirements)));

        // we define least loaded exclusively on memory, not CPU load
        String leastLoadedNode = perNodeMlJobRequirementSum.entrySet()
            .stream()
            .min(Comparator.comparingLong(entry -> entry.getValue().memory))
            .orElseThrow()
            .getKey();

        for (Map.Entry<String, List<MlJobRequirements>> candidate : perNodeJobRequirements.entrySet()) {
            boolean leastLoaded = Objects.equals(candidate.getKey(), leastLoadedNode);
            if (anyNodeMayBeRemoved == false && leastLoaded == false) {
                continue;
            }
            // Allocations of a deployment are one requirement here, but the inference rebalancer can spread them over several nodes.
            // Of a node that is not the least loaded, only the requirements without processors (AD and DFA jobs) must move whole.
            List<MlJobRequirements> candidateJobRequirements = leastLoaded
                ? candidate.getValue()
                : candidate.getValue().stream().filter(r -> r.processors() == 0).toList();
            if (dummyAutoscalingEntity.memory > 0L || dummyAutoscalingEntity.processors > 0) {
                candidateJobRequirements = new ArrayList<>(candidateJobRequirements);
                candidateJobRequirements.add(MlJobRequirements.of(dummyAutoscalingEntity.memory, dummyAutoscalingEntity.processors));
            }
            Map<String, MlJobRequirements> otherNodes = new HashMap<>(perNodeMlJobRequirementSum);
            otherNodes.remove(candidate.getKey());
            if (anyNodeMayBeRemoved) {
                // jobs without an executor node are not on a node that could take more jobs
                otherNodes.remove(null);
            }
            if (checkIfJobsCanBeMovedInLeastEfficientWay(
                candidateJobRequirements,
                otherNodes,
                perNodeMemoryInBytes,
                perNodeProcessors,
                maxOpenJobsPerNode
            ) != 0L) {
                return false;
            }
        }
        return true;
    }

    /**
     * Try to place jobs by size to other nodes in the least efficient way
     *
     * <p>Because the metric has no influence on how the jobs are placed in the end, it calculates the possibility of moving in the least
     * efficient way. That way we ensure that autoscaling is not looping between scaling down, up, down, up ... </p>
     *
     * @param candidateJobRequirements    list of job requirements given running on the candidate node
     * @param perNodeMlJobRequirementsSum other nodes requirements
     * @param perNodeMemoryInBytes        available memory per node
     * @return remaining memory, that could not be placed on other nodes, 0L if all jobs got placed
     */
    static long checkIfJobsCanBeMovedInLeastEfficientWay(
        List<MlJobRequirements> candidateJobRequirements,
        Map<String, MlJobRequirements> perNodeMlJobRequirementsSum,
        long perNodeMemoryInBytes,
        int perNodeProcessors,
        int maxOpenJobsPerNode
    ) {
        if (candidateJobRequirements.size() == 0) {
            return 0L;
        }

        // sort ascending so we put the smaller jobs first, by intention this might make it impossible to place the bigger jobs at the end
        List<MlJobRequirements> candidateNodeMemoryListSorted = candidateJobRequirements.stream()
            .sorted(Comparator.comparingLong(MlJobRequirements::memory))
            .toList();
        long candidateNodeMemorySum = candidateJobRequirements.stream().mapToLong(MlJobRequirements::memory).sum();

        if (perNodeMlJobRequirementsSum.size() == 0) {
            return candidateNodeMemorySum;
        }

        // use a priority queue that keeps the nodes with the lowest memory usage on top(all have the same size)
        // that way we assign the jobs to the node with most available memory first
        PriorityQueue<MlJobRequirements> nodesWithSpareCapacitySortedByMemory = perNodeMlJobRequirementsSum.values()
            .stream()
            .filter(e -> e.jobs < maxOpenJobsPerNode) // add to the queue only if enough space is available
            .collect(Collectors.toCollection(() -> new PriorityQueue<>(perNodeMlJobRequirementsSum.size(), (c1, c2) -> {
                if (c1.memory == c2.memory) {
                    return Integer.compare(c1.processors, c2.processors);
                }
                return Long.compare(c1.memory, c2.memory);
            })));

        for (MlJobRequirements jobRequirement : candidateNodeMemoryListSorted) {
            //
            assert jobRequirement.jobs == 1;

            if (jobRequirement.processors == 0) {
                MlJobRequirements nodeWithSpareCapacity = nodesWithSpareCapacitySortedByMemory.poll();
                if (nodeWithSpareCapacity == null) {
                    // no node has a free job slot
                    break;
                }
                long memoryAfterAddingJobMemory = nodeWithSpareCapacity.memory + jobRequirement.memory;
                if (memoryAfterAddingJobMemory <= perNodeMemoryInBytes) {
                    if (nodeWithSpareCapacity.jobs + jobRequirement.jobs < maxOpenJobsPerNode) {
                        nodesWithSpareCapacitySortedByMemory.add(
                            MlJobRequirements.of(
                                memoryAfterAddingJobMemory,
                                nodeWithSpareCapacity.processors,
                                nodeWithSpareCapacity.jobs + jobRequirement.jobs
                            )
                        );
                    }
                    candidateNodeMemorySum -= jobRequirement.memory;
                } else {
                    // not possible to place the job, downscaling is not possible
                    break;
                }
            } else {
                List<MlJobRequirements> stash = new ArrayList<>();
                boolean foundNodeThatCanTakeTheJob = false;
                while (nodesWithSpareCapacitySortedByMemory.isEmpty() == false) {
                    MlJobRequirements nodeWithSpareCapacity = nodesWithSpareCapacitySortedByMemory.poll();
                    long memoryAfterAddingJobMemory = nodeWithSpareCapacity.memory + jobRequirement.memory;
                    if (memoryAfterAddingJobMemory > perNodeMemoryInBytes) {
                        // not possible to place the job, downscaling is not possible
                        break;
                    }
                    if (nodeWithSpareCapacity.processors + jobRequirement.processors <= perNodeProcessors) {
                        if (nodeWithSpareCapacity.jobs + jobRequirement.jobs < maxOpenJobsPerNode) {
                            nodesWithSpareCapacitySortedByMemory.add(
                                MlJobRequirements.of(
                                    memoryAfterAddingJobMemory,
                                    nodeWithSpareCapacity.processors + jobRequirement.processors,
                                    nodeWithSpareCapacity.jobs + jobRequirement.jobs
                                )
                            );
                        }
                        candidateNodeMemorySum -= jobRequirement.memory;
                        foundNodeThatCanTakeTheJob = true;
                        break;
                    } else {
                        // the node fits regarding memory but not regarding spare processor capacity, stash it and check the next node
                        stash.add(nodeWithSpareCapacity);
                    }
                }
                if (foundNodeThatCanTakeTheJob == false) {
                    break;
                }

                // add the list of stashed items back to the queue
                nodesWithSpareCapacitySortedByMemory.addAll(stash);
            }

            // if nodes got removed due to maxOpenJobsPerNode the queue might be empty
            if (nodesWithSpareCapacitySortedByMemory.isEmpty()) {
                break;
            }
        }

        return candidateNodeMemorySum;
    }
}
