/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.inference.assignment.planning;

import org.elasticsearch.core.Tuple;
import org.elasticsearch.xpack.ml.inference.assignment.planning.AssignmentPlan.Deployment;
import org.elasticsearch.xpack.ml.inference.assignment.planning.AssignmentPlan.Node;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

abstract class AbstractPreserveAllocations {

    private final List<Node> nodes;
    private final List<Deployment> deployments;
    private final Map<String, Deployment> cappedDeployments = new HashMap<>();

    protected AbstractPreserveAllocations(List<Node> nodes, List<Deployment> deployments) {
        this.nodes = Objects.requireNonNull(nodes);
        this.deployments = Objects.requireNonNull(deployments);
        for (Deployment deployment : deployments) {
            if (deployment.getCurrentAssignedAllocations() > deployment.allocations()) {
                cappedDeployments.put(deployment.deploymentId(), capCurrentAllocations(deployment, nodes));
            }
        }
    }

    private static Deployment capCurrentAllocations(Deployment deployment, List<Node> nodes) {
        Map<String, Integer> currentAllocations = deployment.currentAllocationsByNodeId();
        List<String> assignedNodeIds = nodes.stream().map(Node::id).filter(id -> currentAllocations.getOrDefault(id, 0) > 0).toList();
        Map<String, Integer> cappedAllocations = new HashMap<>();
        int remainingAllocations = deployment.allocations();
        for (int i = 0; i < assignedNodeIds.size() && remainingAllocations > 0; i++) {
            String nodeId = assignedNodeIds.get(i);
            // Keep at least one allocation on as many existing nodes as the requested count allows.
            int reservedForOtherNodes = Math.min(assignedNodeIds.size() - i - 1, remainingAllocations - 1);
            int allocations = Math.min(currentAllocations.get(nodeId), remainingAllocations - reservedForOtherNodes);
            cappedAllocations.put(nodeId, allocations);
            remainingAllocations -= allocations;
        }
        return new Deployment(
            deployment.deploymentId(),
            deployment.modelId(),
            deployment.memoryBytes(),
            deployment.allocations(),
            deployment.threadsPerAllocation(),
            cappedAllocations,
            deployment.maxAssignedAllocations(),
            deployment.getAdaptiveAllocationsSettings(),
            deployment.priority(),
            deployment.perDeploymentMemoryBytes(),
            deployment.perAllocationMemoryBytes()
        );
    }

    private Deployment deploymentForPreservation(Deployment deployment) {
        return cappedDeployments.getOrDefault(deployment.deploymentId(), deployment);
    }

    List<Node> nodesPreservingAllocations() {
        return nodes.stream().map(n -> modifyNodePreservingAllocations(n)).toList();
    }

    private Node modifyNodePreservingAllocations(Node n) {
        long bytesUsed = 0;
        int coresUsed = 0;
        for (Deployment deployment : deployments) {
            Deployment m = deploymentForPreservation(deployment);
            if (m.currentAllocationsByNodeId().containsKey(n.id())) {
                int allocations = m.currentAllocationsByNodeId().get(n.id());
                bytesUsed += m.estimateMemoryUsageBytes(allocations);
                coresUsed += calculateUsedCores(n, m);
            }
        }

        return new Node(n.id(), n.availableMemoryBytes() - bytesUsed, n.cores() - coresUsed);
    }

    List<Deployment> modelsPreservingAllocations() {
        return deployments.stream().map(this::deploymentForPreservation).map(this::modifyModelPreservingPreviousAssignments).toList();
    }

    Deployment modifyModelPreservingPreviousAssignments(Deployment m) {
        if (m.currentAllocationsByNodeId().isEmpty()) {
            return m;
        }

        return new Deployment(
            m.deploymentId(),
            m.modelId(),
            m.memoryBytes(),
            m.allocations() - calculatePreservedAllocations(m),
            m.threadsPerAllocation(),
            calculateAllocationsPerNodeToPreserve(m),
            m.maxAssignedAllocations(),
            m.getAdaptiveAllocationsSettings(),
            m.perDeploymentMemoryBytes(),
            m.perAllocationMemoryBytes()
        );
    }

    AssignmentPlan mergePreservedAllocations(AssignmentPlan assignmentPlan) {
        // As the model/node objects the assignment plan are the modified ones,
        // they will not match the models/nodes members we have in this class.
        // Therefore, we build a lookup table based on the ids so we can merge the plan
        // with its preserved allocations.
        final Map<Tuple<String, String>, Integer> plannedAssignmentsByDeploymentNodeIdPair = new HashMap<>();
        for (Deployment d : assignmentPlan.deployments()) {
            Map<Node, Integer> assignmentsOfDeployment = assignmentPlan.assignments(d).orElse(Map.of());
            for (Map.Entry<Node, Integer> nodeAssignment : assignmentsOfDeployment.entrySet()) {
                plannedAssignmentsByDeploymentNodeIdPair.put(
                    Tuple.tuple(d.deploymentId(), nodeAssignment.getKey().id()),
                    nodeAssignment.getValue()
                );
            }
        }

        AssignmentPlan.Builder mergedPlanBuilder = AssignmentPlan.builder(nodes, deployments);
        for (Node n : nodes) {
            // TODO (#101612) Should the first loop happen in the builder constructor?
            for (Deployment deploymentAllocationsToPreserve : deployments) {

                // if the model m is already allocated on the node n and I want to preserve this allocation
                int preservedAllocations = addPreservedAllocations(n, deploymentForPreservation(deploymentAllocationsToPreserve));
                if (preservedAllocations > 0) {
                    long requiredMemory = deploymentAllocationsToPreserve.estimateMemoryUsageBytes(preservedAllocations);
                    if (mergedPlanBuilder.canAssign(deploymentAllocationsToPreserve, n, preservedAllocations, requiredMemory)) {
                        mergedPlanBuilder.assignModelToNode(deploymentAllocationsToPreserve, n, preservedAllocations, requiredMemory);
                    }
                }
            }
            for (Deployment deploymentNewAllocations : deployments) {
                int newAllocations = plannedAssignmentsByDeploymentNodeIdPair.getOrDefault(
                    Tuple.tuple(deploymentNewAllocations.deploymentId(), n.id()),
                    0
                );

                if (newAllocations > 0) {
                    mergedPlanBuilder.assignModelToNode(deploymentNewAllocations, n, newAllocations);
                }
            }
        }
        return mergedPlanBuilder.build();
    }

    protected abstract int calculateUsedCores(Node n, Deployment m);

    protected abstract Map<String, Integer> calculateAllocationsPerNodeToPreserve(Deployment m);

    protected abstract int calculatePreservedAllocations(Deployment m);

    protected abstract int addPreservedAllocations(Node n, Deployment m);
}
