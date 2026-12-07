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
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The {@link NodeSearchLoadCalculator} returns the search load for each node in the cluster, and then an averaged load for each
 * search copy (replica shard). When nodes report their search load, we expect this to be returned. When they don't, we expect
 * the load to be the average of other shards in the cluster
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

        final NodeSearchLoadCalculator.NodeSearchLoads nodeSearchLoads = calculate(
            numberOfReplicas,
            searchCopyDemands,
            Map.of(node1Name, nodeSearchCapacity),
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

        // However, the average load should factor in all search shards
        final SearchCopyDemand perReplicaDemand = nodeSearchLoads.perReplicaDemands().get(shardId);
        assertThat(
            perReplicaDemand.cpuDemand(),
            equalTo((node1SearchCopyDemand.cpuDemand() + node2SearchCopyDemand.cpuDemand()) / numberOfReplicas)
        );
        assertThat(
            perReplicaDemand.threadDemand(),
            equalTo((node1SearchCopyDemand.threadDemand() + node2SearchCopyDemand.threadDemand()) / numberOfReplicas)
        );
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
        final double averageCpu = (node1SearchCopyDemand.cpuDemand() + node2SearchCopyDemand.cpuDemand()) / numberOfReplicas;
        final double averageThreads = (node1SearchCopyDemand.threadDemand() + node2SearchCopyDemand.threadDemand()) / numberOfReplicas;

        final NodeSearchLoadCalculator.NodeSearchLoads nodeSearchLoads = calculate(
            numberOfReplicas,
            searchCopyDemands,
            Map.of(hostingNodeName, hostingNodeSearchCapacity),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED),
            buildSearchCopy(indexMetadata, 0, node1Name, STARTED),
            buildSearchCopy(indexMetadata, 0, node2Name, STARTED)
        );

        // The hosting node has no measurement of its own, so it is charged the average, then divided by its capacity
        final NodeSearchLoadCalculator.NodeLoad hostingNodeLoad = nodeSearchLoads.nodeLoads().get(hostingNodeName);
        assertThat(hostingNodeLoad.cpuCharge(), equalTo(averageCpu));
        assertThat(hostingNodeLoad.threadCharge(), equalTo(averageThreads));
        assertThat(hostingNodeLoad.utilCpu(), equalTo(averageCpu / hostingNodeSearchCapacity.nodeCompute()));
        assertThat(hostingNodeLoad.utilThreads(), equalTo(averageThreads / hostingNodeSearchCapacity.threadBudget()));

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
                metadata
            );
        final Map<String, NodeSearchLoadCalculator.NodeLoad> before = calculation.calculation().nodeLoads();

        final ShardRouting newCopy = buildSearchCopy(indexMetadata, 0, newNodeName, INITIALIZING);
        assertNull(newCopy.relocatingNodeId());
        calculation.onShardStarted(newCopy);

        SearchCopyDemand summed = null;
        for (SearchCopyDemand demand : demands.values()) {
            summed = summed == null ? demand : summed.addTo(demand);
        }
        final NodeSearchLoadCalculator.NodeLoad newNodeLoad = calculation.calculation().nodeLoads().get(newNodeName);
        assertThat(newNodeLoad.cpuCharge(), equalTo(summed.cpuDemand() / numberOfReplicas));
        assertThat(newNodeLoad.threadCharge(), equalTo(summed.threadDemand() / numberOfReplicas));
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
        final ShardRouting sourceCopy = buildSearchCopy(indexMetadata, 0, sourceNodeName, STARTED);
        final Metadata metadata = Metadata.builder().put(indexMetadata, false).build();
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(
                routingNodes(indexMetadata, buildPrimary(indexMetadata, 0, primaryNodeName), sourceCopy),
                Map.of(new ClusterInfo.NodeAndShard(sourceNodeName, shardId), measured),
                Map.of(sourceNodeName, randomNodeSearchCapacity()),
                metadata
            );
        final Map<ShardId, SearchCopyDemand> before = calculation.calculation().perReplicaDemands();

        calculation.onShardStarted(
            sourceCopy.relocate(targetNodeName, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
                .getTargetRelocatingShard()
        );

        final NodeSearchLoadCalculator.NodeSearchLoads after = calculation.calculation();
        assertThat(after.perReplicaDemands(), sameInstance(before));
        assertThat(after.perReplicaDemands().keySet(), equalTo(Set.of(shardId)));
        assertThat(after.nodeLoads().get(targetNodeName).cpuCharge(), equalTo(measured.cpuDemand() / numberOfReplicas));
        assertThat(after.nodeLoads().get(targetNodeName).threadCharge(), equalTo(measured.threadDemand() / numberOfReplicas));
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
        final Map<ShardId, SearchCopyDemand> shardDemands = NodeSearchLoadCalculator.shardDemands(searchCopyDemands);
        final Map<ShardId, SearchCopyDemand> perReplicaDemands = NodeSearchLoadCalculator.perReplicaDemands(shardDemands, metadata);
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(
                routingNodes(indexMetadata, buildPrimary(indexMetadata, 0, primaryNodeName), sourceCopy),
                searchCopyDemands,
                Map.of(sourceNodeName, randomNodeSearchCapacity()),
                metadata,
                shardDemands,
                perReplicaDemands
            );

        assertThat(calculation.calculation().perReplicaDemands(), sameInstance(perReplicaDemands));

        calculation.onShardStarted(
            sourceCopy.relocate(targetNodeName, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
                .getTargetRelocatingShard()
        );

        assertThat(calculation.calculation().perReplicaDemands(), sameInstance(perReplicaDemands));
        assertThat(calculation.calculation().nodeLoads().get(targetNodeName).cpuCharge(), equalTo(measured.cpuDemand() / numberOfReplicas));
    }

    /**
     * This test changes the replica count and asserts the charges are updated
     */
    public void testSimulatedChargeUsesUpdatedReplicaCount() {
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
        final Map<ShardId, SearchCopyDemand> shardDemands = NodeSearchLoadCalculator.shardDemands(searchCopyDemands);
        final Map<ShardId, SearchCopyDemand> stalePerReplicaDemands = NodeSearchLoadCalculator.perReplicaDemands(
            shardDemands,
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
                shardDemands,
                stalePerReplicaDemands
            );

        calculation.onShardStarted(buildSearchCopy(currentIndex, 0, targetNode, INITIALIZING));

        final SearchCopyDemand shardDemand = shardDemands.get(shardId);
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
                Metadata.builder().put(twoCopies, false).build()
            );
        oneOfTwo.onShardStarted(
            moved.relocate(moveTarget, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
                .getTargetRelocatingShard()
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
                metadata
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

    private static NodeSearchLoadCalculator.NodeSearchLoads calculate(
        int replicas,
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands,
        Map<String, NodeSearchCapacity> capacities,
        IndexMetadata index,
        ShardRouting... shards
    ) {
        assert replicas == index.getNumberOfReplicas();
        final Metadata metadata = Metadata.builder().put(index, false).build();
        return new NodeSearchLoadCalculator(demands, capacities, metadata).calculate(routingNodes(index, shards));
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

    private static NodeSearchCapacity randomNodeSearchCapacity() {
        return new NodeSearchCapacity(randomDoubleBetween(0.1, 64.0, true), randomDoubleBetween(0.1, 64.0, true));
    }
}
