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
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.cluster.routing.allocation.TestRoutingAllocationFactory;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.cluster.routing.ShardRoutingState.UNASSIGNED;
import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@link NodeSearchLoadCalculator} returns the search load for each node in the cluster.
 * We expect measured copies to keep their measurement.
 * We expect unmeasured copies to be charged {@code perShardDemands / index.number_of_replicas}.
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

        final Map<String, NodeSearchLoadCalculator.NodeLoad> nodeLoads = calculate(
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
        final NodeSearchLoadCalculator.NodeLoad node1NodeLoad = nodeLoads.get(node1Name);
        assertThat(node1NodeLoad.cpuCharge(), equalTo(node1SearchCopyDemand.cpuDemand()));
        assertThat(node1NodeLoad.threadCharge(), equalTo(node1SearchCopyDemand.threadDemand()));
        assertThat(node1NodeLoad.utilCpu(), equalTo(node1SearchCopyDemand.cpuDemand() / nodeSearchCapacity.nodeCompute()));
        assertThat(node1NodeLoad.utilThreads(), equalTo(node1SearchCopyDemand.threadDemand() / nodeSearchCapacity.threadBudget()));

        final NodeSearchLoadCalculator.NodeLoad node2NodeLoad = nodeLoads.get(node2Name);
        assertThat(node2NodeLoad.cpuCharge(), equalTo(node2SearchCopyDemand.cpuDemand()));
        assertThat(node2NodeLoad.threadCharge(), equalTo(node2SearchCopyDemand.threadDemand()));
        assertThat(node2NodeLoad.utilCpu(), nullValue());
        assertThat(node2NodeLoad.utilThreads(), nullValue());

        // The index-tier copy is not a search copy, so that node is left out
        assertThat(nodeLoads, not(hasKey(primaryNodeName)));
    }

    /**
     * Tests when the node holding a search copy has not reported demand, but other nodes have reported demand for that shard.
     * The calculator charges that node the cached per-replica share.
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

        final RoutingAllocation allocation = allocation(
            searchCopyDemands,
            Map.of(hostingNodeName, hostingNodeSearchCapacity),
            Map.of(shardId, shardTotal),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED),
            buildSearchCopy(indexMetadata, 0, node1Name, STARTED),
            buildSearchCopy(indexMetadata, 0, node2Name, STARTED)
        );
        final Map<String, NodeSearchLoadCalculator.NodeLoad> nodeLoads = new NodeSearchLoadCalculator(allocation).calculate();

        // The hosting node has no measurement of its own, so it is charged the cached per-replica share
        final SearchCopyDemand share = allocation.perReplicaDemand(shardId);
        assertThat(share.cpuDemand(), equalTo(shareCpu));
        assertThat(share.threadDemand(), equalTo(shareThreads));
        assertThat(allocation.perReplicaDemand(shardId), sameInstance(share));
        final NodeSearchLoadCalculator.NodeLoad hostingNodeLoad = nodeLoads.get(hostingNodeName);
        assertThat(hostingNodeLoad.cpuCharge(), equalTo(share.cpuDemand()));
        assertThat(hostingNodeLoad.threadCharge(), equalTo(share.threadDemand()));
        assertThat(hostingNodeLoad.utilCpu(), equalTo(shareCpu / hostingNodeSearchCapacity.nodeCompute()));
        assertThat(hostingNodeLoad.utilThreads(), equalTo(shareThreads / hostingNodeSearchCapacity.threadBudget()));

        // The nodes that reported demand host started copies, so each is charged its own demand
        final NodeSearchLoadCalculator.NodeLoad node1NodeLoad = nodeLoads.get(node1Name);
        assertThat(node1NodeLoad.cpuCharge(), equalTo(node1SearchCopyDemand.cpuDemand()));
        assertThat(node1NodeLoad.threadCharge(), equalTo(node1SearchCopyDemand.threadDemand()));
        assertThat(node1NodeLoad.utilCpu(), nullValue());
        assertThat(node1NodeLoad.utilThreads(), nullValue());

        final NodeSearchLoadCalculator.NodeLoad node2NodeLoad = nodeLoads.get(node2Name);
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
        final SearchCopyDemand shardTotal = retainedShardTotal(hostingDemand, otherDemand);
        final RoutingAllocation allocation = allocation(
            demands,
            Map.of(hostingNodeName, hostingCapacity, otherHostingNodeName, otherCapacity),
            Map.of(shardId, shardTotal),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED),
            buildSearchCopy(indexMetadata, 0, otherHostingNodeName, STARTED)
        );
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(allocation);
        final Map<String, NodeSearchLoadCalculator.NodeLoad> before = calculation.calculation();

        final ShardRouting newCopy = buildSearchCopy(indexMetadata, 0, newNodeName, INITIALIZING);
        assertNull(newCopy.relocatingNodeId());
        calculation.onShardStarted(newCopy);

        final SearchCopyDemand share = allocation.perReplicaDemand(shardId);
        assertThat(share.cpuDemand(), equalTo(shardTotal.cpuDemand() / numberOfReplicas));
        assertThat(share.threadDemand(), equalTo(shardTotal.threadDemand() / numberOfReplicas));
        assertThat(allocation.perReplicaDemand(shardId), sameInstance(share));
        final NodeSearchLoadCalculator.NodeLoad newNodeLoad = calculation.calculation().get(newNodeName);
        assertThat(newNodeLoad.cpuCharge(), equalTo(share.cpuDemand()));
        assertThat(newNodeLoad.threadCharge(), equalTo(share.threadDemand()));
        assertThat(calculation.calculation().get(hostingNodeName), equalTo(before.get(hostingNodeName)));
        assertThat(calculation.calculation().get(otherHostingNodeName), equalTo(before.get(otherHostingNodeName)));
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

        final RoutingAllocation allocation = allocation(
            Map.of(),
            Map.of(nodeName, nodeSearchCapacity),
            Map.of(),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, nodeName, STARTED)
        );
        final Map<String, NodeSearchLoadCalculator.NodeLoad> nodeLoads = new NodeSearchLoadCalculator(allocation).calculate();

        final SearchCopyDemand share = allocation.perReplicaDemand(shardId);
        assertThat(share, equalTo(new SearchCopyDemand(0d, 0d)));
        assertThat(allocation.perReplicaDemand(shardId), sameInstance(share));

        final NodeSearchLoadCalculator.NodeLoad nodeLoad = nodeLoads.get(nodeName);
        assertThat(nodeLoad.cpuCharge(), equalTo(share.cpuDemand()));
        assertThat(nodeLoad.threadCharge(), equalTo(share.threadDemand()));
        assertThat(nodeLoad.utilCpu(), equalTo(0d / nodeSearchCapacity.nodeCompute()));
        assertThat(nodeLoad.utilThreads(), equalTo(0d / nodeSearchCapacity.threadBudget()));
    }

    /**
     * A search copy whose index has {@code number_of_replicas} below one is charged zero demand. A measured copy should just
     * keep its measurement.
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
        final SearchCopyDemand reported = randomSearchcopyDemand();

        final RoutingAllocation allocation = allocation(
            Map.of(new ClusterInfo.NodeAndShard(reportingNodeName, shardId), reported),
            Map.of(hostingNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, randomSearchcopyDemand()),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED),
            buildSearchCopy(indexMetadata, 0, reportingNodeName, STARTED)
        );
        final SearchCopyDemand share = allocation.perReplicaDemand(shardId);
        assertThat(share, equalTo(new SearchCopyDemand(0d, 0d)));
        assertThat(allocation.perReplicaDemand(shardId), sameInstance(share));
        final Map<String, NodeSearchLoadCalculator.NodeLoad> nodeLoads = new NodeSearchLoadCalculator(allocation).calculate();

        final NodeSearchLoadCalculator.NodeLoad hostingNodeLoad = nodeLoads.get(hostingNodeName);
        assertThat(hostingNodeLoad.cpuCharge(), equalTo(0d));
        assertThat(hostingNodeLoad.threadCharge(), equalTo(0d));
        final NodeSearchLoadCalculator.NodeLoad reportingNodeLoad = nodeLoads.get(reportingNodeName);
        assertThat(reportingNodeLoad.cpuCharge(), equalTo(reported.cpuDemand()));
        assertThat(reportingNodeLoad.threadCharge(), equalTo(reported.threadDemand()));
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
        final Map<String, NodeSearchLoadCalculator.NodeLoad> nodeLoads = calculate(
            numberOfReplicas,
            searchCopyDemands,
            Map.of(sourceNodeName, sourceNodeSearchCapacity, targetNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, retainedShardTotal(sourceSearchCopyDemand)),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            relocatingSearchCopy
        );

        // The node the search copy is leaving keeps the demand it reported, divided by its capacity
        assertThat(nodeLoads, aMapWithSize(1));
        final NodeSearchLoadCalculator.NodeLoad sourceNodeLoad = nodeLoads.get(sourceNodeName);
        assertThat(sourceNodeLoad.cpuCharge(), equalTo(sourceSearchCopyDemand.cpuDemand()));
        assertThat(sourceNodeLoad.threadCharge(), equalTo(sourceSearchCopyDemand.threadDemand()));
        assertThat(sourceNodeLoad.utilCpu(), equalTo(sourceSearchCopyDemand.cpuDemand() / sourceNodeSearchCapacity.nodeCompute()));
        assertThat(sourceNodeLoad.utilThreads(), equalTo(sourceSearchCopyDemand.threadDemand() / sourceNodeSearchCapacity.threadBudget()));

        // The destination has not started the copy
        assertThat(nodeLoads, not(hasKey(targetNodeName)));
    }

    /**
     * A simulated relocation moves the measured source charge onto the target. The target has no measurement, so it is charged the
     * cached per-replica share.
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
        final RoutingAllocation allocation = allocation(
            Map.of(new ClusterInfo.NodeAndShard(sourceNodeName, shardId), measured),
            Map.of(sourceNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, shardTotal),
            indexMetadata,
            buildPrimary(indexMetadata, 0, primaryNodeName),
            sourceCopy
        );
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(allocation);

        calculation.onShardStarted(
            sourceCopy.relocate(targetNodeName, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
                .getTargetRelocatingShard()
        );

        final SearchCopyDemand share = allocation.perReplicaDemand(shardId);
        assertThat(share.cpuDemand(), equalTo(shardTotal.cpuDemand() / numberOfReplicas));
        assertThat(share.threadDemand(), equalTo(shardTotal.threadDemand() / numberOfReplicas));
        assertThat(allocation.perReplicaDemand(shardId), sameInstance(share));
        final Map<String, NodeSearchLoadCalculator.NodeLoad> after = calculation.calculation();
        assertThat(after.get(targetNodeName).cpuCharge(), equalTo(share.cpuDemand()));
        assertThat(after.get(targetNodeName).threadCharge(), equalTo(share.threadDemand()));
        assertThat(after, not(hasKey(sourceNodeName)));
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
                allocation(
                    Map.of(
                        new ClusterInfo.NodeAndShard(sharedNode, stayed.shardId()),
                        stayedDemand,
                        new ClusterInfo.NodeAndShard(sharedNode, moved.shardId()),
                        movedDemand
                    ),
                    Map.of(sharedNode, randomNodeSearchCapacity()),
                    Map.of(stayed.shardId(), retainedShardTotal(stayedDemand), moved.shardId(), retainedShardTotal(movedDemand)),
                    twoCopies,
                    buildPrimary(twoCopies, 0, randomValueOtherThan(sharedNode, ESTestCase::randomIdentifier)),
                    buildPrimary(twoCopies, 1, randomValueOtherThan(sharedNode, ESTestCase::randomIdentifier)),
                    stayed,
                    moved
                )
            );
        oneOfTwo.onShardStarted(
            moved.relocate(moveTarget, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO).getTargetRelocatingShard()
        );
        final NodeSearchLoadCalculator.NodeLoad stayedLoad = oneOfTwo.calculation().get(sharedNode);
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
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(
                allocation(
                    Map.of(
                        new ClusterInfo.NodeAndShard(nodeName, firstShardId),
                        new SearchCopyDemand(0.3d, 0.3d),
                        new ClusterInfo.NodeAndShard(nodeName, secondShardId),
                        new SearchCopyDemand(0.6d, 0.6d),
                        new ClusterInfo.NodeAndShard(nodeName, remainingShardId),
                        new SearchCopyDemand(0d, 0d)
                    ),
                    Map.of(nodeName, randomNodeSearchCapacity()),
                    Map.of(),
                    indexMetadata,
                    buildPrimary(indexMetadata, 0, randomValueOtherThan(nodeName, ESTestCase::randomIdentifier)),
                    buildPrimary(indexMetadata, 1, randomValueOtherThan(nodeName, ESTestCase::randomIdentifier)),
                    buildPrimary(indexMetadata, 2, randomValueOtherThan(nodeName, ESTestCase::randomIdentifier)),
                    firstCopy,
                    secondCopy,
                    buildSearchCopy(indexMetadata, 2, nodeName, STARTED)
                )
            );

        calculation.onShardStarted(
            firstCopy.relocate(targetNodeName, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
                .getTargetRelocatingShard()
        );
        calculation.onShardStarted(
            secondCopy.relocate(targetNodeName, randomLongBetween(0, 1_000), RecoveryPriority.RELOCATION_CAN_REMAIN_NO)
                .getTargetRelocatingShard()
        );

        final NodeSearchLoadCalculator.NodeLoad remaining = calculation.calculation().get(nodeName);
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

        final Map<String, NodeSearchLoadCalculator.NodeLoad> nodeLoads = calculate(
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
        final NodeSearchLoadCalculator.NodeLoad searchNodeLoad = nodeLoads.get(searchNodeName);
        assertThat(searchNodeLoad.cpuCharge(), equalTo(cpuCharge));
        assertThat(searchNodeLoad.threadCharge(), equalTo(threadCharge));
        assertThat(searchNodeLoad.utilCpu(), equalTo(cpuCharge / searchNodeSearchCapacity.nodeCompute()));
        assertThat(searchNodeLoad.utilThreads(), equalTo(threadCharge / searchNodeSearchCapacity.threadBudget()));
    }

    /**
     * A search copy that has reported its own demand should be charged that measurement
     */
    public void testInputCoverageWithMeasuredSearchCopy() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String hostingNodeName = randomIdentifier();
        final String otherSearchNodeName = randomValueOtherThan(hostingNodeName, ESTestCase::randomIdentifier);
        final String primaryNodeName = randomValueOtherThanMany(
            Set.of(hostingNodeName, otherSearchNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand measured = randomSearchcopyDemand();
        final SearchCopyDemand shardTotal = retainedShardTotal(measured);

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(hostingNodeName, shardId), measured),
            Map.of(hostingNodeName, randomNodeSearchCapacity(), otherSearchNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, shardTotal),
            indexMetadata,
            Map.of(otherSearchNodeName, Set.of(DiscoveryNodeRole.SEARCH_ROLE), primaryNodeName, Set.of(DiscoveryNodeRole.INDEX_ROLE)),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED)
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(1));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(0));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.nodesMissingCapacity(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(1));
        assertThat(coverage.arsDeflection().get(hostingNodeName), equalTo(deflection(equalShare(shardTotal, numberOfReplicas), measured)));
        assertThat(coverage.arsDeflection(), not(hasKey(otherSearchNodeName)));
        assertThat(coverage.arsDeflection(), not(hasKey(primaryNodeName)));
    }

    /**
     * A search copy that has not reported its own demand should be charged an equal share when the shard has reported demand.
     * That node should have no deflection
     */
    public void testInputCoverageWithUnmeasuredSearchCopy() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String hostingNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(hostingNodeName, ESTestCase::randomIdentifier);
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(),
            Map.of(hostingNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, randomSearchcopyDemand()),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED)
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(0));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(1));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(0));
    }

    /**
     * A node that hosts one search copy publishing search demand and one search copy without should publish deflection metrics
     * only for the search copy that published a search demand.
     */
    public void testInputCoverageDeflectionIgnoresUnmeasuredCopy() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(2, numberOfReplicas);
        final String searchNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final ShardId measuredShardId = new ShardId(indexMetadata.getIndex(), 0);
        final ShardId unmeasuredShardId = new ShardId(indexMetadata.getIndex(), 1);
        final SearchCopyDemand measured = randomSearchcopyDemand();
        final SearchCopyDemand measuredTotal = retainedShardTotal(measured);
        final SearchCopyDemand unmeasuredTotal = retainedShardTotal(randomSearchcopyDemand());

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(searchNodeName, measuredShardId), measured),
            Map.of(searchNodeName, randomNodeSearchCapacity()),
            Map.of(measuredShardId, measuredTotal, unmeasuredShardId, unmeasuredTotal),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildPrimary(indexMetadata, 1, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, searchNodeName, STARTED),
            buildSearchCopy(indexMetadata, 1, searchNodeName, STARTED)
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(1));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(1));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(1));
        assertThat(
            coverage.arsDeflection().get(searchNodeName),
            equalTo(deflection(equalShare(measuredTotal, numberOfReplicas), measured))
        );
    }

    /**
     * When a search copy's reported demand matches an equal share of its shard, deflection is zero
     */
    public void testInputCoverageDeflectionWhenMeasurementMatchesEqualShare() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String searchNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand shardTotal = randomSearchcopyDemand();
        final SearchCopyDemand measured = equalShare(shardTotal, numberOfReplicas);

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(searchNodeName, shardId), measured),
            Map.of(searchNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, shardTotal),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, searchNodeName, STARTED)
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(1));
        assertThat(coverage.arsDeflection().get(searchNodeName), equalTo(new NodeSearchLoadCalculator.ArsDeflection(0d, 0d)));
    }

    /**
     * Replicas that are still unassigned should stay in the configured replica count. Deflection should use that count, not the number
     * of copies that have actually started.
     */
    public void testInputCoverageDeflectionWithUnassignedReplicas() {
        final int numberOfReplicas = randomIntBetween(2, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String searchNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand measured = randomSearchcopyDemand();
        final SearchCopyDemand shardTotal = retainedShardTotal(measured);
        final ShardRouting[] shards = new ShardRouting[numberOfReplicas + 1];
        shards[0] = buildPrimary(indexMetadata, 0, primaryNodeName);
        shards[1] = buildSearchCopy(indexMetadata, 0, searchNodeName, STARTED);
        for (int replica = 1; replica < numberOfReplicas; replica++) {
            shards[replica + 1] = buildUnassignedSearchCopy(indexMetadata, 0);
        }

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(searchNodeName, shardId), measured),
            Map.of(searchNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, shardTotal),
            indexMetadata,
            indexRole(primaryNodeName),
            shards
        );

        final SearchCopyDemand configuredShare = equalShare(shardTotal, numberOfReplicas);
        assertThat(configuredShare, not(equalTo(equalShare(shardTotal, 1))));
        assertThat(coverage.arsDeflection().get(searchNodeName), equalTo(deflection(configuredShare, measured)));
    }

    /**
     * A relocating search copy should be counted once, on the node it is leaving, when that node has reported the copy's demand.
     * Demand reported for the copy that is still starting should be ignored.
     */
    public void testInputCoverageWithRelocatingSource() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String sourceNodeName = randomIdentifier();
        final String targetNodeName = randomValueOtherThan(sourceNodeName, ESTestCase::randomIdentifier);
        final String primaryNodeName = randomValueOtherThanMany(
            Set.of(sourceNodeName, targetNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand measured = randomSearchcopyDemand();
        final SearchCopyDemand shardTotal = retainedShardTotal(measured);
        final ShardRouting relocating = buildSearchCopy(indexMetadata, 0, sourceNodeName, STARTED).relocate(
            targetNodeName,
            randomLongBetween(0, 1_000),
            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
        );

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(
                new ClusterInfo.NodeAndShard(sourceNodeName, shardId),
                measured,
                new ClusterInfo.NodeAndShard(targetNodeName, shardId),
                randomSearchcopyDemand()
            ),
            Map.of(sourceNodeName, randomNodeSearchCapacity(), targetNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, shardTotal),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            relocating
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(1));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(1));
        assertThat(coverage.arsDeflection().get(sourceNodeName), equalTo(deflection(equalShare(shardTotal, numberOfReplicas), measured)));
        assertThat(coverage.arsDeflection(), not(hasKey(targetNodeName)));
    }

    /**
     * A search copy that is still starting, and is not the target of a relocation, should not be counted. Non search copies should
     * also be ignored. Demand reported for them should not change the metrics.
     */
    public void testInputCoverageIgnoresInitializingAndNonSearchCopies() {
        final IndexMetadata indexMetadata = buildIndexMetadata(2, 1);
        final String searchNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final ShardId initializingShardId = new ShardId(indexMetadata.getIndex(), 0);
        final ShardId defaultShardId = new ShardId(indexMetadata.getIndex(), 1);

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(
                new ClusterInfo.NodeAndShard(searchNodeName, initializingShardId),
                randomSearchcopyDemand(),
                new ClusterInfo.NodeAndShard(searchNodeName, defaultShardId),
                randomSearchcopyDemand()
            ),
            Map.of(searchNodeName, randomNodeSearchCapacity()),
            Map.of(),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildPrimary(indexMetadata, 1, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, searchNodeName, INITIALIZING),
            shardRoutingBuilder(defaultShardId, searchNodeName, false, STARTED).withRole(ShardRouting.Role.DEFAULT).build()
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(0));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(0));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(0));
    }

    /**
     * A search node with no shards that has not reported capacity should be counted as missing.
     * A search node that has reported capacity should not be considered missing, nor should an index node that has not reported capacity.
     */
    public void testInputCoverageWithMissingNodes() {
        final String missingNodeName = randomIdentifier();
        final String capacitatedNodeName = randomValueOtherThan(missingNodeName, ESTestCase::randomIdentifier);
        final String indexNodeName = randomValueOtherThanMany(
            Set.of(missingNodeName, capacitatedNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final IndexMetadata indexMetadata = buildIndexMetadata(1, 0);

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(),
            Map.of(capacitatedNodeName, randomNodeSearchCapacity()),
            Map.of(),
            indexMetadata,
            Map.of(
                missingNodeName,
                Set.of(DiscoveryNodeRole.SEARCH_ROLE),
                capacitatedNodeName,
                Set.of(DiscoveryNodeRole.SEARCH_ROLE),
                indexNodeName,
                Set.of(DiscoveryNodeRole.INDEX_ROLE)
            ),
            buildPrimary(indexMetadata, 0, indexNodeName)
        );

        assertThat(coverage.nodesMissingCapacity(), equalTo(1));
        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(0));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(0));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(0));
    }

    /**
     * A shard that has not reported any demand should be counted once. A copy of it that has not reported its own demand should be
     * charged an equal share.
     */
    public void testInputCoverageWithMissingShards() {
        final int numberOfReplicas = randomIntBetween(2, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(2, numberOfReplicas);
        final String unmeasuredNodeName = randomIdentifier();
        final String otherUnmeasuredNodeName = randomValueOtherThan(unmeasuredNodeName, ESTestCase::randomIdentifier);
        final String measuredNodeName = randomValueOtherThanMany(
            Set.of(unmeasuredNodeName, otherUnmeasuredNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final String primaryNodeName = randomValueOtherThanMany(
            Set.of(unmeasuredNodeName, otherUnmeasuredNodeName, measuredNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final ShardId measuredShardId = new ShardId(indexMetadata.getIndex(), 1);
        final SearchCopyDemand measured = randomSearchcopyDemand();

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(measuredNodeName, measuredShardId), measured),
            Map.of(
                unmeasuredNodeName,
                randomNodeSearchCapacity(),
                otherUnmeasuredNodeName,
                randomNodeSearchCapacity(),
                measuredNodeName,
                randomNodeSearchCapacity()
            ),
            Map.of(),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildPrimary(indexMetadata, 1, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, unmeasuredNodeName, STARTED),
            buildSearchCopy(indexMetadata, 0, otherUnmeasuredNodeName, STARTED),
            buildSearchCopy(indexMetadata, 1, measuredNodeName, STARTED)
        );

        assertThat(coverage.shardsMissingDemand(), equalTo(2));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(2));
        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(1));
        assertThat(coverage.arsDeflection(), aMapWithSize(1));
        assertThat(
            coverage.arsDeflection().get(measuredNodeName),
            equalTo(new NodeSearchLoadCalculator.ArsDeflection(-measured.cpuDemand(), -measured.threadDemand()))
        );
        assertThat(coverage.arsDeflection(), not(hasKey(unmeasuredNodeName)));
        assertThat(coverage.arsDeflection(), not(hasKey(otherUnmeasuredNodeName)));
    }

    /**
     * A shard that reported zero demand has reported, so it should not be considered missing.
     * A copy that has not reported its own demand should still be charged an equal share.
     */
    public void testInputCoverageWithzeroDemand() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String searchNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(),
            Map.of(searchNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, new SearchCopyDemand(0d, 0d)),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, searchNodeName, STARTED)
        );

        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(1));
        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(0));
    }

    /**
     * An index node, even one with a published search demand, is not a search node. Every coverage count should stay zero.
     * I don't think this can ever happen in practice, but a sanity check nonetheless
     */
    public void testInputCoverageWithNoSearchNodes() {
        final IndexMetadata indexMetadata = buildIndexMetadata(1, 0);
        final String indexNodeName = randomIdentifier();
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);

        final NodeSearchLoadCalculator.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(indexNodeName, shardId), randomSearchcopyDemand()),
            Map.of(),
            Map.of(shardId, randomSearchcopyDemand()),
            indexMetadata,
            indexRole(indexNodeName),
            buildPrimary(indexMetadata, 0, indexNodeName)
        );

        assertThat(coverage.nodesMissingCapacity(), equalTo(0));
        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(0));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(0));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(0));
    }

    public void testInputCoverageValidation() {
        final int nodesMissingCapacity = randomIntBetween(0, 1_000);
        final int copiesWithMeasuredDemand = randomIntBetween(0, 1_000);
        final int copiesWithoutMeasuredDemand = randomIntBetween(0, 1_000);
        final int shardsMissingDemand = randomIntBetween(0, 1_000);
        final Map<String, NodeSearchLoadCalculator.ArsDeflection> deflection = new HashMap<>();
        deflection.put(
            randomIdentifier(),
            new NodeSearchLoadCalculator.ArsDeflection(
                randomDoubleBetween(-1_000d, 1_000d, true),
                randomDoubleBetween(-1_000d, 1_000d, true)
            )
        );

        final NodeSearchLoadCalculator.InputCoverage legal = new NodeSearchLoadCalculator.InputCoverage(
            nodesMissingCapacity,
            copiesWithMeasuredDemand,
            copiesWithoutMeasuredDemand,
            shardsMissingDemand,
            deflection
        );
        assertThat(legal.nodesMissingCapacity(), equalTo(nodesMissingCapacity));
        assertThat(legal.copiesWithMeasuredDemand(), equalTo(copiesWithMeasuredDemand));
        assertThat(legal.copiesWithoutMeasuredDemand(), equalTo(copiesWithoutMeasuredDemand));
        assertThat(legal.shardsMissingDemand(), equalTo(shardsMissingDemand));
        assertThat(legal.arsDeflection(), equalTo(deflection));

        final int negativeNodes = randomIntBetween(-1_000, -1);
        final AssertionError nodesError = expectThrows(
            AssertionError.class,
            () -> new NodeSearchLoadCalculator.InputCoverage(
                negativeNodes,
                copiesWithMeasuredDemand,
                copiesWithoutMeasuredDemand,
                shardsMissingDemand,
                deflection
            )
        );
        assertThat(nodesError.getMessage(), containsString("nodesMissingCapacity must be non-negative"));

        final int negativeMeasured = randomIntBetween(-1_000, -1);
        final AssertionError measuredError = expectThrows(
            AssertionError.class,
            () -> new NodeSearchLoadCalculator.InputCoverage(
                nodesMissingCapacity,
                negativeMeasured,
                copiesWithoutMeasuredDemand,
                shardsMissingDemand,
                deflection
            )
        );
        assertThat(measuredError.getMessage(), containsString("copiesWithMeasuredDemand must be non-negative"));

        final int negativeEqualShare = randomIntBetween(-1_000, -1);
        final AssertionError equalShareError = expectThrows(
            AssertionError.class,
            () -> new NodeSearchLoadCalculator.InputCoverage(
                nodesMissingCapacity,
                copiesWithMeasuredDemand,
                negativeEqualShare,
                shardsMissingDemand,
                deflection
            )
        );
        assertThat(equalShareError.getMessage(), containsString("copiesWithoutMeasuredDemand must be non-negative"));

        final int negativeMissingShards = randomIntBetween(-1_000, -1);
        final AssertionError missingShardsError = expectThrows(
            AssertionError.class,
            () -> new NodeSearchLoadCalculator.InputCoverage(
                nodesMissingCapacity,
                copiesWithMeasuredDemand,
                copiesWithoutMeasuredDemand,
                negativeMissingShards,
                deflection
            )
        );
        assertThat(missingShardsError.getMessage(), containsString("shardsMissingDemand must be non-negative"));
    }

    public void testArsDeflectionValidation() {
        final double cpu = randomNegativeDouble();
        final double threads = randomDoubleBetween(-1_000d, 1_000d, true);
        final NodeSearchLoadCalculator.ArsDeflection legal = new NodeSearchLoadCalculator.ArsDeflection(cpu, threads);
        assertThat(legal.cpu(), equalTo(cpu));
        assertThat(legal.threads(), equalTo(threads));

        for (double invalid : new double[] { Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY }) {
            final AssertionError cpuError = expectThrows(
                AssertionError.class,
                () -> new NodeSearchLoadCalculator.ArsDeflection(invalid, threads)
            );
            assertThat(cpuError.getMessage(), containsString("cpu deflection must be finite"));

            final AssertionError threadError = expectThrows(
                AssertionError.class,
                () -> new NodeSearchLoadCalculator.ArsDeflection(cpu, invalid)
            );
            assertThat(threadError.getMessage(), containsString("thread deflection must be finite"));
        }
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

    private static Map<String, NodeSearchLoadCalculator.NodeLoad> calculate(
        int replicas,
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        IndexMetadata index,
        ShardRouting... shards
    ) {
        assert replicas == index.getNumberOfReplicas();
        return new NodeSearchLoadCalculator(allocation(demands, capacities, perShardDemands, index, shards)).calculate();
    }

    private static RoutingAllocation allocation(
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        IndexMetadata index,
        ShardRouting... shards
    ) {
        return allocation(demands, capacities, perShardDemands, index, Map.of(), shards);
    }

    private static RoutingAllocation allocation(
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        IndexMetadata index,
        Map<String, Set<DiscoveryNodeRole>> nodeRoles,
        ShardRouting... shards
    ) {
        return TestRoutingAllocationFactory.forClusterState(clusterState(index, nodeRoles, shards))
            .clusterInfo(searchClusterInfo(demands, capacities, perShardDemands))
            .build();
    }

    private static NodeSearchLoadCalculator.InputCoverage coverageOf(
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        IndexMetadata index,
        Map<String, Set<DiscoveryNodeRole>> nodeRoles,
        ShardRouting... shards
    ) {
        return new NodeSearchLoadCalculator(allocation(demands, capacities, perShardDemands, index, nodeRoles, shards)).inputCoverage();
    }

    /** The equal share of a shard's reported demand, using the configured number of replicas. */
    private static SearchCopyDemand equalShare(SearchCopyDemand total, int replicas) {
        return new SearchCopyDemand(total.cpuDemand() / replicas, total.threadDemand() / replicas);
    }

    private static NodeSearchLoadCalculator.ArsDeflection deflection(SearchCopyDemand share, SearchCopyDemand measured) {
        return new NodeSearchLoadCalculator.ArsDeflection(
            share.cpuDemand() - measured.cpuDemand(),
            share.threadDemand() - measured.threadDemand()
        );
    }

    private static Map<String, Set<DiscoveryNodeRole>> indexRole(String nodeId) {
        return Map.of(nodeId, Set.of(DiscoveryNodeRole.INDEX_ROLE));
    }

    /** Search demand plus disk totals, free bytes, and shard sizes that the assertions do not read. */
    private static ClusterInfo searchClusterInfo(
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands
    ) {
        final String nodeId = randomIdentifier();
        final long totalBytes = randomLongBetween(1L, 1_000_000_000L);
        final long freeBytes = randomLongBetween(0L, totalBytes);
        final DiskUsage diskUsage = new DiskUsage(nodeId, randomIdentifier(), randomIdentifier(), totalBytes, freeBytes);
        return ClusterInfo.builder()
            .leastAvailableSpaceUsage(Map.of(nodeId, diskUsage))
            .mostAvailableSpaceUsage(Map.of(nodeId, diskUsage))
            .shardSizes(Map.of(randomIdentifier(), randomLongBetween(0L, totalBytes)))
            .searchCopyDemands(demands)
            .nodeSearchCapacities(capacities)
            .perShardDemands(perShardDemands)
            .build();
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

    private static ClusterState clusterState(IndexMetadata index, ShardRouting... shards) {
        return clusterState(index, Map.of(), shards);
    }

    private static ClusterState clusterState(IndexMetadata index, Map<String, Set<DiscoveryNodeRole>> nodeRoles, ShardRouting... shards) {
        final Set<String> nodeIds = new HashSet<>(nodeRoles.keySet());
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
            final Set<DiscoveryNodeRole> roles = nodeRoles.getOrDefault(nodeId, Set.of(DiscoveryNodeRole.SEARCH_ROLE));
            nodes.add(DiscoveryNodeUtils.builder(nodeId).name(nodeId).roles(roles).build());
        }
        final IndexRoutingTable.Builder indexRouting = IndexRoutingTable.builder(index.getIndex());
        for (ShardRouting shard : shards) {
            indexRouting.addShard(shard);
        }
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .metadata(Metadata.builder().put(index, false))
            .routingTable(RoutingTable.builder().add(indexRouting.build()))
            .build();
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

    private static ShardRouting buildUnassignedSearchCopy(IndexMetadata index, int shard) {
        return shardRoutingBuilder(new ShardId(index.getIndex(), shard), null, false, UNASSIGNED).withRole(ShardRouting.Role.SEARCH_ONLY)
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
