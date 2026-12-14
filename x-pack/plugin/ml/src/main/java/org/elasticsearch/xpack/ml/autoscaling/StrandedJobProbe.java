/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.autoscaling;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.job.NodeLoad;

import java.util.List;
import java.util.OptionalInt;
import java.util.function.Function;

/**
 * Finds anomaly detection and data frame analytics jobs that wait for a node although the tier has enough free memory in total.
 * The probe reads the same {@link NodeLoad} view that the job allocator uses, so it does not model placement a second time.
 */
final class StrandedJobProbe {

    /**
     * @param memoryBytes the memory the tracker requires for the job
     * @param nodeFilter  the allocator's compatibility check for the job: null if the node can run it, else the reason it cannot
     */
    record WaitingJob(long memoryBytes, Function<DiscoveryNode, String> nodeFilter) {}

    private StrandedJobProbe() {}

    /**
     * Returns the node count to ask for when a waiting job fits an empty node of the current size
     * but no compatible active node has a free slot and enough free memory for it,
     * while the free memory of all ML nodes covers every waiting job.
     * Returns empty if nothing is stranded or if the loads cannot be trusted.
     *
     * @param inferenceMemoryChargedTwice memory that the loads charge for a trained model deployment beyond what legacy autoscaling
     *                                    counts: the loads charge it on every node of the deployment, legacy counts it once
     */
    static OptionalInt minNodes(
        List<WaitingJob> waitingJobs,
        List<DiscoveryNode> activeNodes,
        List<DiscoveryNode> tierNodes,
        Function<DiscoveryNode, NodeLoad> loadOf,
        long inferenceMemoryChargedTwice
    ) {
        if (waitingJobs.isEmpty() || activeNodes.isEmpty()) {
            return OptionalInt.empty();
        }
        List<NodeLoad> loads = activeNodes.stream().map(loadOf).toList();
        if (loadsAreUsable(loads) == false) {
            return OptionalInt.empty();
        }
        // Legacy autoscaling already adds capacity when the whole tier cannot hold the waiting jobs.
        // Sum the unclamped values: clamping each node to zero before the correction would add headroom that is not there.
        long overhead = MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes();
        long tierFreeMemory = inferenceMemoryChargedTwice;
        for (DiscoveryNode node : tierNodes) {
            NodeLoad load = loadOf.apply(node);
            tierFreeMemory += load.getMaxMlMemory() - load.getAssignedJobMemoryExcludingPerNodeOverhead() - overhead;
        }
        if (tierFreeMemory < waitingJobs.stream().mapToLong(WaitingJob::memoryBytes).sum()) {
            return OptionalInt.empty();
        }
        long nodeMemory = loads.get(0).getMaxMlMemory();
        boolean anyStranded = waitingJobs.stream().anyMatch(job -> isStranded(job, nodeMemory, activeNodes, loads));
        return anyStranded ? OptionalInt.of(activeNodes.size() + 1) : OptionalInt.empty();
    }

    /** An unknown load or a tier with several node sizes gives no basis for a scale-up. */
    private static boolean loadsAreUsable(List<NodeLoad> loads) {
        long nodeMemory = loads.get(0).getMaxMlMemory();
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
}
