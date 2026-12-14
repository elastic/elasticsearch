/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.autoscaling;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.autoscaling.StrandedJobProbe.WaitingJob;
import org.elasticsearch.xpack.ml.job.NodeLoad;

import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.function.Function;

import static org.hamcrest.Matchers.equalTo;

public class StrandedJobProbeTests extends ESTestCase {

    private static final long NODE_MEMORY = 1_000_000_000L;
    private static final long OVERHEAD = MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes();
    private static final long JOB_MEMORY = 600_000_000L;
    private static final DiscoveryNode NODE_0 = DiscoveryNodeUtils.create("node-0");
    private static final DiscoveryNode NODE_1 = DiscoveryNodeUtils.create("node-1");

    private static NodeLoad.Builder emptyNode(DiscoveryNode node, long memory) {
        return NodeLoad.builder(node.getId()).setUseMemory(true).setMaxMemory(memory).setMaxJobs(10);
    }

    private static NodeLoad.Builder fullNode(DiscoveryNode node) {
        return emptyNode(node, NODE_MEMORY).incNumAssignedAnomalyDetectorJobs()
            .incAssignedNativeCodeOverheadMemory(OVERHEAD)
            .incAssignedAnomalyDetectorMemory(JOB_MEMORY);
    }

    private static NodeLoad.Builder nearlyFullNode(DiscoveryNode node) {
        return emptyNode(node, NODE_MEMORY).incNumAssignedAnomalyDetectorJobs()
            .incAssignedNativeCodeOverheadMemory(OVERHEAD)
            .incAssignedAnomalyDetectorMemory(NODE_MEMORY * 9 / 10);
    }

    private static OptionalInt minNodes(Function<DiscoveryNode, String> filter, Map<DiscoveryNode, NodeLoad> loads) {
        return minNodes(filter, loads, 0L);
    }

    private static OptionalInt minNodes(
        Function<DiscoveryNode, String> filter,
        Map<DiscoveryNode, NodeLoad> loads,
        long inferenceMemoryChargedTwice
    ) {
        return StrandedJobProbe.minNodes(
            List.of(new WaitingJob(JOB_MEMORY, filter)),
            List.copyOf(loads.keySet()),
            List.copyOf(loads.keySet()),
            n -> loads.get(n),
            inferenceMemoryChargedTwice
        );
    }

    public void testFragmentedTierShouldRequestOneMoreNode() {
        var loads = Map.of(NODE_0, fullNode(NODE_0).build(), NODE_1, fullNode(NODE_1).build());
        assertThat(minNodes(n -> null, loads), equalTo(OptionalInt.of(3)));
    }

    public void testFullTierShouldGiveNoFloor() {
        // Total free memory is below the job size, so legacy autoscaling already adds capacity.
        var loads = Map.of(NODE_0, nearlyFullNode(NODE_0).build(), NODE_1, nearlyFullNode(NODE_1).build());
        assertThat(minNodes(n -> null, loads), equalTo(OptionalInt.empty()));
    }

    public void testExactFitShouldNotBeStranded() {
        long assignedForExactFit = NODE_MEMORY - OVERHEAD - JOB_MEMORY;
        var loads = Map.of(
            NODE_0,
            fullNode(NODE_0).build(),
            NODE_1,
            emptyNode(NODE_1, NODE_MEMORY).incAssignedNativeCodeOverheadMemory(OVERHEAD)
                .incAssignedAnomalyDetectorMemory(assignedForExactFit)
                .incNumAssignedAnomalyDetectorJobs()
                .build()
        );
        assertThat(minNodes(n -> null, loads), equalTo(OptionalInt.empty()));
    }

    public void testIncompatibleNodeWithRoomShouldNotHideAStrandedJob() {
        var loads = Map.of(NODE_0, fullNode(NODE_0).build(), NODE_1, emptyNode(NODE_1, NODE_MEMORY).build());
        assertThat(minNodes(n -> n.equals(NODE_1) ? "incompatible" : null, loads), equalTo(OptionalInt.of(3)));
    }

    public void testJobWithoutAnyCompatibleNodeShouldNotBeStranded() {
        var loads = Map.of(NODE_0, fullNode(NODE_0).build(), NODE_1, fullNode(NODE_1).build());
        assertThat(minNodes(n -> "incompatible", loads), equalTo(OptionalInt.empty()));
    }

    public void testExhaustedSlotsShouldStrandAJobThatFitsByMemory() {
        var loads = Map.of(NODE_0, emptyNode(NODE_0, NODE_MEMORY).setMaxJobs(1).incNumAssignedAnomalyDetectorJobs().build());
        assertThat(minNodes(n -> null, loads), equalTo(OptionalInt.of(2)));
    }

    public void testMixedNodeSizesShouldGiveNoFloor() {
        var loads = Map.of(NODE_0, fullNode(NODE_0).build(), NODE_1, emptyNode(NODE_1, NODE_MEMORY * 2).build());
        assertThat(minNodes(n -> null, loads), equalTo(OptionalInt.empty()));
    }

    public void testUnknownLoadShouldGiveNoFloor() {
        var loads = Map.of(NODE_0, fullNode(NODE_0).build(), NODE_1, fullNode(NODE_1).setError("unknown").build());
        assertThat(minNodes(n -> null, loads), equalTo(OptionalInt.empty()));
    }

    public void testNoActiveNodeShouldGiveNoFloor() {
        assertThat(
            StrandedJobProbe.minNodes(List.of(new WaitingJob(JOB_MEMORY, n -> null)), List.of(), List.of(), n -> null, 0L),
            equalTo(OptionalInt.empty())
        );
    }

    public void testInferenceDeploymentOnEveryNodeShouldNotHideAStrandedJob() {
        // One deployment of 700 MB is routed to both nodes. The loads charge it twice, so the tier looks too full for the job,
        // while legacy autoscaling counts it once and sees room.
        long deployment = NODE_MEMORY * 7 / 10;
        var loads = Map.of(NODE_0, inferenceNode(NODE_0, deployment).build(), NODE_1, inferenceNode(NODE_1, deployment).build());
        assertThat(minNodes(n -> null, loads), equalTo(OptionalInt.empty()));
        assertThat(minNodes(n -> null, loads, deployment), equalTo(OptionalInt.of(3)));
    }

    public void testDeploymentLargerThanANodeShouldNotCreateTierHeadroom() {
        // A 1.5 GB deployment on two 1 GB nodes overcommits both. Counted once, 1.5 GB of the 2 GB tier is used,
        // so the 0.6 GB job does not fit and legacy autoscaling adds capacity. Clamping each node to zero before the correction
        // would add the duplicate charge back to a total of zero and report room.
        long deployment = NODE_MEMORY * 15 / 10;
        var loads = Map.of(NODE_0, inferenceNode(NODE_0, deployment).build(), NODE_1, inferenceNode(NODE_1, deployment).build());
        assertThat(minNodes(n -> null, loads, deployment), equalTo(OptionalInt.empty()));
    }

    private static NodeLoad.Builder inferenceNode(DiscoveryNode node, long deploymentMemory) {
        return emptyNode(node, NODE_MEMORY).incAssignedNativeCodeOverheadMemory(OVERHEAD)
            .incNumAssignedNativeInferenceModels()
            .incAssignedNativeInferenceMemory(deploymentMemory);
    }
}
