/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RoutingNodes;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The {@link NodeSearchLoadCalculator} returns the search load for each node in the cluster, and the per-replica share of each
 * shard. A measured copy keeps its measurement. An unmeasured copy is charged {@code perShardDemands / index.number_of_replicas}.
 * The shard total is the supplied per-shard map, not the sum of {@code searchCopyDemands}.
 */
public class NodeSearchLoadCalculatorTests extends ESTestCase {

    /**
     * Tests when a cluster has two nodes, each reporting search load. The calculator should return the node load for each node
     * and correctly compute the average
     */
    public void testSearchCopyDemandWithMultipleNodes() {
        final int numberOfReplicas = randomIntBetween(2, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);

        final String node1Name = randomIdentifier();
        final String node2Name = randomValueOtherThan(node1Name, ESTestCase::randomIdentifier);
        final String primaryNodeName = randomValueOtherThan(node1Name, () -> randomValueOtherThan(node2Name, ESTestCase::randomIdentifier));
        final SearchCopyDemand node1SearchCopyDemand = randomSearchcopyDemand();
        final SearchCopyDemand node2SearchCopyDemand = randomSearchcopyDemand();

        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands = Map.of(
            new ClusterInfo.NodeAndShard(node1Name, shardId),
            node1SearchCopyDemand,
            new ClusterInfo.NodeAndShard(node2Name, shardId),
            node2SearchCopyDemand
        );
        final NodeSearchCapacity nodeSearchCapacity = randomNodeSearchCapacity();
        final SearchCopyDemand shardTotal = retainedShardTotal(node1SearchCopyDemand, node2SearchCopyDemand);

        final NodeSearchLoadCalculator.NodeSearchLoads nodeSearchLoads = calculate(
            numberOfReplicas,
            searchCopyDemands,
            Map.of(node1Name, nodeSearchCapacity),
            Map.of(shardId, shardTotal),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, node1Name, STARTED),
            buildSearchCopy(indexMetadata, 0, node2Name, STARTED)
        );

        // Each node is charged the demand it reported. Only node1 has a capacity, so only node1 has a utilization.
        final NodeSearchLoadCalculator.NodeLoad node1NodeLoad = nodeSearchLoads.nodeLoads().get(node1Name);
        assertThat(node1NodeLoad.cpuCharge(), equalTo(node1SearchCopyDemand.cpuDemand()));
        assertThat(node1NodeLoad.threadCharge(), equalTo(node1SearchCopyDemand.threadDemand()));
        assertThat(node1NodeLoad.utilCpu(), equalTo(node1SearchCopyDemand.cpuDemand() / nodeSearchCapacity.nodeCompute()));
        assertThat(node1NodeLoad.utilThreads(), equalTo(node1SearchCopyDemand.threadDemand() / nodeSearchCapacity.threadBudget()));

        final NodeSearchLoadCalculator.NodeLoad node2NodeLoad = nodeSearchLoads.nodeLoads().get(node2Name);
        assertThat(node2NodeLoad.cpuCharge(), equalTo(node2SearchCopyDemand.cpuDemand()));
        assertThat(node2NodeLoad.threadCharge(), equalTo(node2SearchCopyDemand.threadDemand()));
        assertThat(node2NodeLoad.utilCpu(), nullValue());
        assertThat(node2NodeLoad.utilThreads(), nullValue());

        // The index-tier copy is not a search copy, so that node is left out
        assertThat(nodeSearchLoads.nodeLoads(), not(hasKey(primaryNodeName)));

        final SearchCopyDemand perReplicaDemand = nodeSearchLoads.perReplicaDemands().get(shardId);
        assertThat(perReplicaDemand.cpuDemand(), equalTo(shardTotal.cpuDemand() / numberOfReplicas));
        assertThat(perReplicaDemand.threadDemand(), equalTo(shardTotal.threadDemand() / numberOfReplicas));
    }

    /**
     * Tests when the node holding a search copy has not reported demand, but other nodes have reported demand for that shard.
     * The calculator should charge the node the average of the reported demand.
     */
    public void testSearchCopyWithoutReportedDemand() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);

        final String hostingNodeName = randomIdentifier();
        final String node1Name = randomValueOtherThan(hostingNodeName, ESTestCase::randomIdentifier);
        final String node2Name = randomValueOtherThan(hostingNodeName, () -> randomValueOtherThan(node1Name, ESTestCase::randomIdentifier));
        final String primaryNodeName = randomValueOtherThanMany(
            Set.of(hostingNodeName, node1Name, node2Name)::contains,
            ESTestCase::randomIdentifier
        );

        final SearchCopyDemand node1SearchCopyDemand = randomSearchcopyDemand();
        final SearchCopyDemand node2SearchCopyDemand = randomSearchcopyDemand();
        final NodeSearchCapacity hostingNodeSearchCapacity = randomNodeSearchCapacity();
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands = Map.of(
            new ClusterInfo.NodeAndShard(node1Name, shardId),
            node1SearchCopyDemand,
            new ClusterInfo.NodeAndShard(node2Name, shardId),
            node2SearchCopyDemand
        );
        final SearchCopyDemand shardTotal = retainedShardTotal(node1SearchCopyDemand, node2SearchCopyDemand);
        final double shareCpu = shardTotal.cpuDemand() / numberOfReplicas;
        final double shareThreads = shardTotal.threadDemand() / numberOfReplicas;

        final NodeSearchLoadCalculator.NodeSearchLoads nodeSearchLoads = calculate(
            numberOfReplicas,
            searchCopyDemands,
            Map.of(hostingNodeName, hostingNodeSearchCapacity),
            Map.of(shardId, shardTotal),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED),
            buildSearchCopy(indexMetadata, 0, node1Name, STARTED),
            buildSearchCopy(indexMetadata, 0, node2Name, STARTED)
        );

        // The hosting node has no measurement of its own, so it is charged the average, then divided by its capacity
        final NodeSearchLoadCalculator.NodeLoad hostingNodeLoad = nodeSearchLoads.nodeLoads().get(hostingNodeName);
        assertThat(hostingNodeLoad.cpuCharge(), equalTo(shareCpu));
        assertThat(hostingNodeLoad.threadCharge(), equalTo(shareThreads));
        assertThat(hostingNodeLoad.utilCpu(), equalTo(shareCpu / hostingNodeSearchCapacity.nodeCompute()));
        assertThat(hostingNodeLoad.utilThreads(), equalTo(shareThreads / hostingNodeSearchCapacity.threadBudget()));

        // The nodes that reported demand host started copies, so each is charged its own demand
        final NodeSearchLoadCalculator.NodeLoad node1NodeLoad = nodeSearchLoads.nodeLoads().get(node1Name);
        assertThat(node1NodeLoad.cpuCharge(), equalTo(node1SearchCopyDemand.cpuDemand()));
        assertThat(node1NodeLoad.threadCharge(), equalTo(node1SearchCopyDemand.threadDemand()));
        assertThat(node1NodeLoad.utilCpu(), nullValue());
        assertThat(node1NodeLoad.utilThreads(), nullValue());

        final NodeSearchLoadCalculator.NodeLoad node2NodeLoad = nodeSearchLoads.nodeLoads().get(node2Name);
        assertThat(node2NodeLoad.cpuCharge(), equalTo(node2SearchCopyDemand.cpuDemand()));
        assertThat(node2NodeLoad.threadCharge(), equalTo(node2SearchCopyDemand.threadDemand()));
        assertThat(node2NodeLoad.utilCpu(), nullValue());
        assertThat(node2NodeLoad.utilThreads(), nullValue());
    }

    /**
     * A new search copy has no relocating node. The node it starts on is charged the per-replica share. Nodes that already host
     * the shard keep the charge they had.
     */
    public void testInitializingSearchCopyChargesPerReplicaShare() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String hostingNodeName = randomIdentifier();
        final String otherHostingNodeName = randomValueOtherThan(hostingNodeName, ESTestCase::randomIdentifier);
        final String newNodeName = randomValueOtherThanMany(
            Set.of(hostingNodeName, otherHostingNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final String primaryNodeName = randomValueOtherThanMany(
            Set.of(hostingNodeName, otherHostingNodeName, newNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand hostingDemand = randomSearchcopyDemand();
        final SearchCopyDemand otherDemand = randomSearchcopyDemand();
        final NodeSearchCapacity hostingCapacity = randomNodeSearchCapacity();
        final NodeSearchCapacity otherCapacity = randomNodeSearchCapacity();
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = Map.of(
            new ClusterInfo.NodeAndShard(hostingNodeName, shardId),
            hostingDemand,
            new ClusterInfo.NodeAndShard(otherHostingNodeName, shardId),
            otherDemand
        );
        final Metadata metadata = Metadata.builder().put(indexMetadata, false).build();
        final SearchCopyDemand shardTotal = retainedShardTotal(hostingDemand, otherDemand);
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(
                routingNodes(
                    indexMetadata,
                    buildPrimary(indexMetadata, 0, primaryNodeName),
                    buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED),
                    buildSearchCopy(indexMetadata, 0, otherHostingNodeName, STARTED)
                ),
                demands,
                Map.of(hostingNodeName, hostingCapacity, otherHostingNodeName, otherCapacity),
                metadata,
                Map.of(shardId, shardTotal)
            );
        final Map<String, NodeSearchLoadCalculator.NodeLoad> before = calculation.calculation().nodeLoads();

        final ShardRouting newCopy = buildSearchCopy(indexMetadata, 0, newNodeName, INITIALIZING);
        assertNull(newCopy.relocatingNodeId());
        calculation.onShardStarted(newCopy);

        final NodeSearchLoadCalculator.NodeLoad newNodeLoad = calculation.calculation().nodeLoads().get(newNodeName);
        assertThat(newNodeLoad.cpuCharge(), equalTo(shardTotal.cpuDemand() / numberOfReplicas));
        assertThat(newNodeLoad.threadCharge(), equalTo(shardTotal.threadDemand() / numberOfReplicas));
        assertThat(calculation.calculation().nodeLoads().get(hostingNodeName), equalTo(before.get(hostingNodeName)));
        assertThat(calculation.calculation().nodeLoads().get(otherHostingNodeName), equalTo(before.get(otherHostingNodeName)));
    }

    /**
     * Tests when no node has reported search demand for a shard. The calculator should return zero load and zero average
     */
    public void testNoReportedSearchCopyDemandOnAnyNodes() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String nodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(nodeName, ESTestCase::randomIdentifier);
        final NodeSearchCapacity nodeSearchCapacity = randomNodeSearchCapacity();
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);

        final NodeSearchLoadCalculator.NodeSearchLoads nodeSearchLoads = calculate(
            numberOfReplicas,
            Map.of(),
            Map.of(nodeName, nodeSearchCapacity),
            Map.of(),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, nodeName, STARTED)
        );

        // Nothing was reported, so the average and the node's charge are zero
        final SearchCopyDemand perReplicaDemand = nodeSearchLoads.perReplicaDemands().get(shardId);
        assertThat(perReplicaDemand.cpuDemand(), equalTo(0d));
        assertThat(perReplicaDemand.threadDemand(), equalTo(0d));

        final NodeSearchLoadCalculator.NodeLoad nodeLoad = nodeSearchLoads.nodeLoads().get(nodeName);
        assertThat(nodeLoad.cpuCharge(), equalTo(0d));
        assertThat(nodeLoad.threadCharge(), equalTo(0d));
        assertThat(nodeLoad.utilCpu(), equalTo(0d / nodeSearchCapacity.nodeCompute()));
        assertThat(nodeLoad.utilThreads(), equalTo(0d / nodeSearchCapacity.threadBudget()));
    }

    /**
     * A search copy whose index has {@code number_of_replicas} below one is not a serverless placement, so the per-replica share is
     * refused.
     */
    public void testSearchCopyDemandWithNoReplicas() {
        final IndexMetadata indexMetadata = buildIndexMetadata(1, 0);
        final String hostingNodeName = randomIdentifier();
        final String reportingNodeName = randomValueOtherThan(hostingNodeName, ESTestCase::randomIdentifier);
        final String primaryNodeName = randomValueOtherThanMany(
            Set.of(hostingNodeName, reportingNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);

        expectThrows(
            AssertionError.class,
            () -> calculate(
                0,
                Map.of(new ClusterInfo.NodeAndShard(reportingNodeName, shardId), randomSearchcopyDemand()),
                Map.of(hostingNodeName, randomNodeSearchCapacity()),
                Map.of(shardId, randomSearchcopyDemand()),
                indexMetadata,
                buildPrimary(indexMetadata, 0, primaryNodeName),
                buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED),
                buildSearchCopy(indexMetadata, 0, reportingNodeName, STARTED)
            )
        );
    }

    /**
     * Tests a search copy that is moving from one node to another. The node it is leaving should be charged the search load.
     * The node it is moving to has not started the copy, so that node is left out.
     */
    public void testRelocatingSearchCopy() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);

        final String sourceNodeName = randomIdentifier();
        final String targetNodeName = randomValueOtherThan(sourceNodeName, ESTestCase::randomIdentifier);
        final String primaryNodeName = randomValueOtherThanMany(
            Set.of(sourceNodeName, targetNodeName)::contains,
            ESTestCase::randomIdentifier
        );

        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand sourceSearchCopyDemand = randomSearchcopyDemand();
        final ShardRouting relocatingSearchCopy = buildSearchCopy(indexMetadata, 0, sourceNodeName, STARTED).relocate(
            targetNodeName,
            randomLongBetween(0, 1_000),
            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
        );
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands = Map.of(
            new ClusterInfo.NodeAndShard(sourceNodeName, shardId),
            sourceSearchCopyDemand,
            new ClusterInfo.NodeAndShard(targetNodeName, shardId),
            randomSearchcopyDemand()
        );

        final NodeSearchCapacity sourceNodeSearchCapacity = randomNodeSearchCapacity();
        final NodeSearchLoadCalculator.NodeSearchLoads nodeSearchLoads = calculate(
            numberOfReplicas,
            searchCopyDemands,
            Map.of(sourceNodeName, sourceNodeSearchCapacity, targetNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, retainedShardTotal(sourceSearchCopyDemand)),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            relocatingSearchCopy
        );

        // The node the search copy is leaving keeps the demand it reported, divided by its capacity
        assertThat(nodeSearchLoads.nodeLoads(), aMapWithSize(1));
        final NodeSearchLoadCalculator.NodeLoad sourceNodeLoad = nodeSearchLoads.nodeLoads().get(sourceNodeName);
        assertThat(sourceNodeLoad.cpuCharge(), equalTo(sourceSearchCopyDemand.cpuDemand()));
        assertThat(sourceNodeLoad.threadCharge(), equalTo(sourceSearchCopyDemand.threadDemand()));
        assertThat(sourceNodeLoad.utilCpu(), equalTo(sourceSearchCopyDemand.cpuDemand() / sourceNodeSearchCapacity.nodeCompute()));
        assertThat(sourceNodeLoad.utilThreads(), equalTo(sourceSearchCopyDemand.threadDemand() / sourceNodeSearchCapacity.threadBudget()));

        // The destination has not started the copy
        assertThat(nodeSearchLoads.nodeLoads(), not(hasKey(targetNodeName)));
    }

    /**
     * A simulated relocation moves the source charge onto the target and keeps the per-replica map already published.
     */
    public void testRelocationReusesPerReplicaDemands() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String sourceNodeName = randomIdentifier();
        final String targetNodeName = randomValueOtherThan(sourceNodeName, ESTestCase::randomIdentifier);
        final String primaryNodeName = randomValueOtherThan(sourceNodeName, ESTestCase::randomIdentifier);
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand measured = randomSearchcopyDemand();
        final SearchCopyDemand shardTotal = retainedShardTotal(measured);
        final ShardRouting sourceCopy = buildSearchCopy(indexMetadata, 0, sourceNodeName, STARTED);
        final Metadata metadata = Metadata.builder().put(indexMetadata, false).build();
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(
                routingNodes(indexMetadata, buildPrimary(indexMetadata, 0, primaryNodeName), sourceCopy),
                Map.of(new ClusterInfo.NodeAndShard(sourceNodeName, shardId), measured),
                Map.of(sourceNodeName, randomNodeSearchCapacity()),
                metadata,
                Map.of(shardId, shardTotal)
            );
        final Map<ShardId, SearchCopyDemand> before = calculation.calculation().perReplicaDemands();

        calculation.onShardStarted(
            sourceCopy.relocate(targetNodeName, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
                .getTargetRelocatingShard()
        );

        final NodeSearchLoadCalculator.NodeSearchLoads after = calculation.calculation();
        assertThat(after.perReplicaDemands(), sameInstance(before));
        assertThat(after.perReplicaDemands().keySet(), equalTo(Set.of(shardId)));
        assertThat(after.nodeLoads().get(targetNodeName).cpuCharge(), equalTo(shardTotal.cpuDemand() / numberOfReplicas));
        assertThat(after.nodeLoads().get(targetNodeName).threadCharge(), equalTo(shardTotal.threadDemand() / numberOfReplicas));
        assertThat(after.nodeLoads(), not(hasKey(sourceNodeName)));
    }

    /**
     * Tests that the per-replica average search loads computed when the cluster-info refreshes are reused,
     * even after a simulated relocation.
     */
    public void testPrecomputedPerReplicaDemandsAreReused() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String sourceNodeName = randomIdentifier();
        final String targetNodeName = randomValueOtherThan(sourceNodeName, ESTestCase::randomIdentifier);
        final String primaryNodeName = randomValueOtherThan(sourceNodeName, ESTestCase::randomIdentifier);
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand measured = randomSearchcopyDemand();
        final ShardRouting sourceCopy = buildSearchCopy(indexMetadata, 0, sourceNodeName, STARTED);
        final Metadata metadata = Metadata.builder().put(indexMetadata, false).build();
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands = Map.of(
            new ClusterInfo.NodeAndShard(sourceNodeName, shardId),
            measured
        );
        final SearchCopyDemand shardTotal = retainedShardTotal(measured);
        final Map<ShardId, SearchCopyDemand> perShardDemands = Map.of(shardId, shardTotal);
        final Map<ShardId, SearchCopyDemand> perReplicaDemands = NodeSearchLoadCalculator.perReplicaDemands(perShardDemands, metadata);
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(
                routingNodes(indexMetadata, buildPrimary(indexMetadata, 0, primaryNodeName), sourceCopy),
                searchCopyDemands,
                Map.of(sourceNodeName, randomNodeSearchCapacity()),
                metadata,
                perShardDemands,
                perReplicaDemands
            );

        assertThat(calculation.calculation().perReplicaDemands(), sameInstance(perReplicaDemands));

        calculation.onShardStarted(
            sourceCopy.relocate(targetNodeName, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
                .getTargetRelocatingShard()
        );

        assertThat(calculation.calculation().perReplicaDemands(), sameInstance(perReplicaDemands));
        assertThat(
            calculation.calculation().nodeLoads().get(targetNodeName).cpuCharge(),
            equalTo(shardTotal.cpuDemand() / numberOfReplicas)
        );
    }

    /**
     * This test changes the replica count and asserts the charges are updated
     */
    public void testUpdatedReplicaCount() {
        final int previousReplicas = randomIntBetween(1, 6);
        final int currentReplicas = randomValueOtherThan(previousReplicas, () -> randomIntBetween(1, 6));
        final IndexMetadata previousIndex = buildIndexMetadata(1, previousReplicas);
        final IndexMetadata currentIndex = IndexMetadata.builder(previousIndex).numberOfReplicas(currentReplicas).build();
        final ShardId shardId = new ShardId(currentIndex.getIndex(), 0);
        final String measuredNode = randomIdentifier();
        final String otherNode = randomValueOtherThan(measuredNode, ESTestCase::randomIdentifier);
        final String targetNode = randomValueOtherThanMany(Set.of(measuredNode, otherNode)::contains, ESTestCase::randomIdentifier);
        final String primaryNode = randomValueOtherThanMany(
            Set.of(measuredNode, otherNode, targetNode)::contains,
            ESTestCase::randomIdentifier
        );
        final SearchCopyDemand measured = positiveSearchCopyDemand();
        final SearchCopyDemand otherMeasured = positiveSearchCopyDemand();
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands = Map.of(
            new ClusterInfo.NodeAndShard(measuredNode, shardId),
            measured,
            new ClusterInfo.NodeAndShard(otherNode, shardId),
            otherMeasured
        );
        final Metadata previousMetadata = Metadata.builder().put(previousIndex, false).build();
        final Map<ShardId, SearchCopyDemand> perShardDemands = Map.of(shardId, retainedShardTotal(measured, otherMeasured));
        final Map<ShardId, SearchCopyDemand> stalePerReplicaDemands = NodeSearchLoadCalculator.perReplicaDemands(
            perShardDemands,
            previousMetadata
        );
        final Metadata currentMetadata = Metadata.builder().put(currentIndex, false).build();
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(
                routingNodes(
                    currentIndex,
                    buildPrimary(currentIndex, 0, primaryNode),
                    buildSearchCopy(currentIndex, 0, measuredNode, STARTED),
                    buildSearchCopy(currentIndex, 0, otherNode, STARTED)
                ),
                searchCopyDemands,
                Map.of(measuredNode, randomNodeSearchCapacity(), otherNode, randomNodeSearchCapacity()),
                currentMetadata,
                perShardDemands,
                stalePerReplicaDemands
            );

        calculation.onShardStarted(buildSearchCopy(currentIndex, 0, targetNode, INITIALIZING));

        final SearchCopyDemand shardDemand = perShardDemands.get(shardId);
        final NodeSearchLoadCalculator.NodeLoad targetLoad = calculation.calculation().nodeLoads().get(targetNode);
        assertThat(targetLoad.cpuCharge(), equalTo(shardDemand.cpuDemand() / currentReplicas));
        assertThat(targetLoad.threadCharge(), equalTo(shardDemand.threadDemand() / currentReplicas));
        final NodeSearchLoadCalculator.NodeLoad measuredLoad = calculation.calculation().nodeLoads().get(measuredNode);
        assertThat(measuredLoad.cpuCharge(), equalTo(measured.cpuDemand()));
        assertThat(measuredLoad.threadCharge(), equalTo(measured.threadDemand()));
    }

    private static SearchCopyDemand positiveSearchCopyDemand() {
        return new SearchCopyDemand(randomDoubleBetween(0.1d, 1_000d, true), randomDoubleBetween(0.1d, 1_000d, true));
    }

    /**
     * Removing every measured copy should leave a zero charge.
     * This test is only required because maths such as {@code 0.3 + 0.6 - 0.3 - 0.6} is slightly negative in double arithmetic.
     * Relocating one of two non-zero copies must leave the charge of the copy that stayed.
     */
    public void testRemovingEveryMeasuredCopy() {
        final IndexMetadata twoCopies = buildIndexMetadata(2, 1);
        final String sharedNode = randomIdentifier();
        final String moveTarget = randomValueOtherThan(sharedNode, ESTestCase::randomIdentifier);
        final ShardRouting stayed = buildSearchCopy(twoCopies, 0, sharedNode, STARTED);
        final ShardRouting moved = buildSearchCopy(twoCopies, 1, sharedNode, STARTED);
        final SearchCopyDemand stayedDemand = new SearchCopyDemand(2d, 2d);
        final SearchCopyDemand movedDemand = new SearchCopyDemand(1d, 1d);
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation oneOfTwo =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(
                routingNodes(
                    twoCopies,
                    buildPrimary(twoCopies, 0, randomValueOtherThan(sharedNode, ESTestCase::randomIdentifier)),
                    buildPrimary(twoCopies, 1, randomValueOtherThan(sharedNode, ESTestCase::randomIdentifier)),
                    stayed,
                    moved
                ),
                Map.of(
                    new ClusterInfo.NodeAndShard(sharedNode, stayed.shardId()),
                    stayedDemand,
                    new ClusterInfo.NodeAndShard(sharedNode, moved.shardId()),
                    movedDemand
                ),
                Map.of(sharedNode, new NodeSearchCapacity(1d, 1d)),
                Metadata.builder().put(twoCopies, false).build(),
                Map.of(stayed.shardId(), retainedShardTotal(stayedDemand), moved.shardId(), retainedShardTotal(movedDemand))
            );
        oneOfTwo.onShardStarted(
            moved.relocate(moveTarget, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO).getTargetRelocatingShard()
        );
        final NodeSearchLoadCalculator.NodeLoad stayedLoad = oneOfTwo.calculation().nodeLoads().get(sharedNode);
        assertThat(stayedLoad.cpuCharge(), equalTo(stayedDemand.cpuDemand()));
        assertThat(stayedLoad.threadCharge(), equalTo(stayedDemand.threadDemand()));

        final IndexMetadata indexMetadata = buildIndexMetadata(3, 1);
        final String nodeName = randomIdentifier();
        final String targetNodeName = randomValueOtherThan(nodeName, ESTestCase::randomIdentifier);
        final ShardId firstShardId = new ShardId(indexMetadata.getIndex(), 0);
        final ShardId secondShardId = new ShardId(indexMetadata.getIndex(), 1);
        final ShardId remainingShardId = new ShardId(indexMetadata.getIndex(), 2);
        final ShardRouting firstCopy = buildSearchCopy(indexMetadata, 0, nodeName, STARTED);
        final ShardRouting secondCopy = buildSearchCopy(indexMetadata, 1, nodeName, STARTED);
        final Metadata metadata = Metadata.builder().put(indexMetadata, false).build();
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(
                routingNodes(
                    indexMetadata,
                    buildPrimary(indexMetadata, 0, randomValueOtherThan(nodeName, ESTestCase::randomIdentifier)),
                    buildPrimary(indexMetadata, 1, randomValueOtherThan(nodeName, ESTestCase::randomIdentifier)),
                    buildPrimary(indexMetadata, 2, randomValueOtherThan(nodeName, ESTestCase::randomIdentifier)),
                    firstCopy,
                    secondCopy,
                    buildSearchCopy(indexMetadata, 2, nodeName, STARTED)
                ),
                Map.of(
                    new ClusterInfo.NodeAndShard(nodeName, firstShardId),
                    new SearchCopyDemand(0.3d, 0.3d),
                    new ClusterInfo.NodeAndShard(nodeName, secondShardId),
                    new SearchCopyDemand(0.6d, 0.6d),
                    new ClusterInfo.NodeAndShard(nodeName, remainingShardId),
                    new SearchCopyDemand(0d, 0d)
                ),
                Map.of(nodeName, new NodeSearchCapacity(1d, 1d)),
                metadata,
                Map.of()
            );

        calculation.onShardStarted(
            firstCopy.relocate(targetNodeName, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
                .getTargetRelocatingShard()
        );
        calculation.onShardStarted(
            secondCopy.relocate(targetNodeName, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
                .getTargetRelocatingShard()
        );

        final NodeSearchLoadCalculator.NodeLoad remaining = calculation.calculation().nodeLoads().get(nodeName);
        assertThat(remaining.cpuCharge(), equalTo(0d));
        assertThat(remaining.threadCharge(), equalTo(0d));
    }

    /**
     * Tests one node holding two search copies. CPU demand and thread demand are added separately across those copies.
     */
    public void testTwoSearchCopiesOnOneNode() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(2, numberOfReplicas);
        final String searchNodeName = randomIdentifier();
        final ShardId firstShardId = new ShardId(indexMetadata.getIndex(), 0);
        final ShardId secondShardId = new ShardId(indexMetadata.getIndex(), 1);
        final SearchCopyDemand firstSearchCopyDemand = randomSearchcopyDemand();
        final SearchCopyDemand secondSearchCopyDemand = randomSearchcopyDemand();
        final NodeSearchCapacity searchNodeSearchCapacity = randomNodeSearchCapacity();
        final double cpuCharge = firstSearchCopyDemand.cpuDemand() + secondSearchCopyDemand.cpuDemand();
        final double threadCharge = firstSearchCopyDemand.threadDemand() + secondSearchCopyDemand.threadDemand();
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands = Map.of(
            new ClusterInfo.NodeAndShard(searchNodeName, firstShardId),
            firstSearchCopyDemand,
            new ClusterInfo.NodeAndShard(searchNodeName, secondShardId),
            secondSearchCopyDemand
        );

        final NodeSearchLoadCalculator.NodeSearchLoads nodeSearchLoads = calculate(
            numberOfReplicas,
            searchCopyDemands,
            Map.of(searchNodeName, searchNodeSearchCapacity),
            Map.of(firstShardId, retainedShardTotal(firstSearchCopyDemand), secondShardId, retainedShardTotal(secondSearchCopyDemand)),
            indexMetadata,
            buildPrimary(indexMetadata, 0, randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier)),
            buildPrimary(indexMetadata, 1, randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier)),
            buildSearchCopy(indexMetadata, 0, searchNodeName, STARTED),
            buildSearchCopy(indexMetadata, 1, searchNodeName, STARTED)
        );

        // Each resource is the sum of that resource across the two copies, then divided by the node's capacity
        final NodeSearchLoadCalculator.NodeLoad searchNodeLoad = nodeSearchLoads.nodeLoads().get(searchNodeName);
        assertThat(searchNodeLoad.cpuCharge(), equalTo(cpuCharge));
        assertThat(searchNodeLoad.threadCharge(), equalTo(threadCharge));
        assertThat(searchNodeLoad.utilCpu(), equalTo(cpuCharge / searchNodeSearchCapacity.nodeCompute()));
        assertThat(searchNodeLoad.utilThreads(), equalTo(threadCharge / searchNodeSearchCapacity.threadBudget()));
    }

    public void testNodeLoadWithValidParameters() {
        final double cpu = randomNonNegativeDouble();
        final double threads = randomNonNegativeDouble();
        if (randomBoolean()) {
            final NodeSearchLoadCalculator.NodeLoad load = new NodeSearchLoadCalculator.NodeLoad(cpu, threads, null, null);
            assertThat(load.cpuCharge(), equalTo(cpu));
            assertThat(load.threadCharge(), equalTo(threads));
            assertThat(load.utilCpu(), nullValue());
            assertThat(load.utilThreads(), nullValue());
        } else {
            final double utilCpu = randomNonNegativeDouble();
            final double utilThreads = randomNonNegativeDouble();
            final NodeSearchLoadCalculator.NodeLoad load = new NodeSearchLoadCalculator.NodeLoad(cpu, threads, utilCpu, utilThreads);
            assertThat(load.cpuCharge(), equalTo(cpu));
            assertThat(load.threadCharge(), equalTo(threads));
            assertThat(load.utilCpu(), equalTo(utilCpu));
            assertThat(load.utilThreads(), equalTo(utilThreads));
        }

        final NodeSearchLoadCalculator.NodeLoad zeroCharges = new NodeSearchLoadCalculator.NodeLoad(0d, 0d, null, null);
        assertThat(zeroCharges.cpuCharge(), equalTo(0d));
        assertThat(zeroCharges.threadCharge(), equalTo(0d));
        assertThat(zeroCharges.utilCpu(), nullValue());
        assertThat(zeroCharges.utilThreads(), nullValue());

        final NodeSearchLoadCalculator.NodeLoad zeroUtilization = new NodeSearchLoadCalculator.NodeLoad(
            randomNonNegativeDouble(),
            randomNonNegativeDouble(),
            0d,
            0d
        );
        assertThat(zeroUtilization.utilCpu(), equalTo(0d));
        assertThat(zeroUtilization.utilThreads(), equalTo(0d));
    }

    /** A charge that is {@code NaN}, infinite, or negative is rejected. The other charge stays finite and non-negative. */
    public void testNodeLoadRejectsInvalidCharges() {
        for (double invalid : new double[] { Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, randomNegativeDouble() }) {
            final double validThreads = randomNonNegativeDouble();
            final AssertionError cpuError = expectThrows(
                AssertionError.class,
                () -> new NodeSearchLoadCalculator.NodeLoad(invalid, validThreads, null, null)
            );
            assertThat(cpuError.getMessage(), containsString("cpuCharge must be finite and non-negative"));

            final double validCpu = randomNonNegativeDouble();
            final AssertionError threadError = expectThrows(
                AssertionError.class,
                () -> new NodeSearchLoadCalculator.NodeLoad(validCpu, invalid, null, null)
            );
            assertThat(threadError.getMessage(), containsString("threadCharge must be finite and non-negative"));
        }
    }

    /** A utilization that is {@code NaN}, infinite, or negative is rejected when both utilizations are present. */
    public void testNodeLoadRejectsInvalidUtilization() {
        for (double invalid : new double[] { Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, randomNegativeDouble() }) {
            final double validCpu = randomNonNegativeDouble();
            final double validThreads = randomNonNegativeDouble();
            final double validUtil = randomNonNegativeDouble();
            final AssertionError utilCpuError = expectThrows(
                AssertionError.class,
                () -> new NodeSearchLoadCalculator.NodeLoad(validCpu, validThreads, invalid, validUtil)
            );
            assertThat(utilCpuError.getMessage(), containsString("utilCpu must be finite and non-negative"));

            final AssertionError utilThreadsError = expectThrows(
                AssertionError.class,
                () -> new NodeSearchLoadCalculator.NodeLoad(validCpu, validThreads, validUtil, invalid)
            );
            assertThat(utilThreadsError.getMessage(), containsString("utilThreads must be finite and non-negative"));
        }
    }

    /** Utilization is absent for both resources or present for both. */
    public void testNodeLoadRejectsOneUtilization() {
        final double present = randomNonNegativeDouble();
        final AssertionError onlyCpu = expectThrows(
            AssertionError.class,
            () -> new NodeSearchLoadCalculator.NodeLoad(randomNonNegativeDouble(), randomNonNegativeDouble(), present, null)
        );
        assertThat(onlyCpu.getMessage(), containsString("utilization is present for both resources or for neither"));

        final AssertionError onlyThreads = expectThrows(
            AssertionError.class,
            () -> new NodeSearchLoadCalculator.NodeLoad(randomNonNegativeDouble(), randomNonNegativeDouble(), null, present)
        );
        assertThat(onlyThreads.getMessage(), containsString("utilization is present for both resources or for neither"));
    }

    private static NodeSearchLoadCalculator.NodeSearchLoads calculate(
        int replicas,
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        IndexMetadata index,
        ShardRouting... shards
    ) {
        assert replicas == index.getNumberOfReplicas();
        final Metadata metadata = Metadata.builder().put(index, false).build();
        return new NodeSearchLoadCalculator(demands, capacities, perShardDemands, metadata).calculate(routingNodes(index, shards));
    }

    /** A shard total that is not the sum of the published copy demands. */
    private static SearchCopyDemand retainedShardTotal(SearchCopyDemand... copies) {
        double cpu = 1d;
        double threads = 1d;
        for (SearchCopyDemand copy : copies) {
            cpu += copy.cpuDemand();
            threads += copy.threadDemand();
        }
        return new SearchCopyDemand(cpu, threads);
    }

    private static RoutingNodes routingNodes(IndexMetadata index, ShardRouting... shards) {
        final Set<String> nodeIds = new HashSet<>();
        for (ShardRouting shard : shards) {
            if (shard.currentNodeId() != null) {
                nodeIds.add(shard.currentNodeId());
            }
            if (shard.relocatingNodeId() != null) {
                nodeIds.add(shard.relocatingNodeId());
            }
        }
        final DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (String nodeId : nodeIds) {
            nodes.add(DiscoveryNodeUtils.builder(nodeId).name(nodeId).roles(Set.of(DiscoveryNodeRole.SEARCH_ROLE)).build());
        }
        final IndexRoutingTable.Builder indexRouting = IndexRoutingTable.builder(index.getIndex());
        for (ShardRouting shard : shards) {
            indexRouting.addShard(shard);
        }
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .metadata(Metadata.builder().put(index, false))
            .routingTable(RoutingTable.builder().add(indexRouting.build()))
            .build()
            .getRoutingNodes();
    }

    private static IndexMetadata buildIndexMetadata(int shards, int replicas) {
        return IndexMetadata.builder(randomIdentifier()).settings(indexSettings(IndexVersion.current(), shards, replicas)).build();
    }

    private static ShardRouting buildPrimary(IndexMetadata index, int shard, String nodeId) {
        return shardRoutingBuilder(new ShardId(index.getIndex(), shard), nodeId, true, STARTED).withRole(ShardRouting.Role.INDEX_ONLY)
            .build();
    }

    private static ShardRouting buildSearchCopy(IndexMetadata index, int shard, String nodeId, ShardRoutingState state) {
        return shardRoutingBuilder(new ShardId(index.getIndex(), shard), nodeId, false, state).withRole(ShardRouting.Role.SEARCH_ONLY)
            .build();
    }

    private static SearchCopyDemand randomSearchcopyDemand() {
        return new SearchCopyDemand(randomDoubleBetween(0d, 1_000d, true), randomDoubleBetween(0d, 1_000d, true));
    }

    private static double randomNonNegativeDouble() {
        return randomDoubleBetween(0d, 1_000d, true);
    }

    /** A finite value strictly below zero. */
    private static double randomNegativeDouble() {
        return randomDoubleBetween(-1_000d, 0d, true);
    }

    private static NodeSearchCapacity randomNodeSearchCapacity() {
        return new NodeSearchCapacity(randomDoubleBetween(0.1, 64.0, true), randomDoubleBetween(0.1, 64.0, true));
    }
}
