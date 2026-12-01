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

public class NodeSearchLoadCalculatorTests extends ESTestCase {

    // A search copy measured on the node that holds it is charged that measurement.
    // The per-replica figure is still every measurement of that shard added together, divided by the replica count.
    public void testMeasuredCopyDemandOverridesDemandDividedByReplicas() {
        final int replicas = randomIntBetween(2, 6);
        final IndexMetadata index = buildIndexMetadata(1, replicas);
        final String searchNodeName = randomIdentifier();
        final String otherNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final SearchCopyDemand measured = randomSearchcopyDemand();
        final SearchCopyDemand elsewhere = randomSearchcopyDemand();
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = Map.of(
            new ClusterInfo.NodeAndShard(searchNodeName, shardId),
            measured,
            new ClusterInfo.NodeAndShard(otherNodeName, shardId),
            elsewhere
        );
        final NodeSearchCapacity capacity = randomNodeSearchCapacity();

        final NodeSearchLoadCalculator.NodeSearchLoads loads = calculate(
            replicas,
            demands,
            Map.of(searchNodeName, capacity),
            index,
            buildPrimary(index, 0, randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier)),
            buildSearchCopy(index, 0, searchNodeName, STARTED)
        );

        final NodeSearchLoadCalculator.NodeLoad nodeLoad = loads.nodeLoads().get(searchNodeName);
        assertThat(nodeLoad.cpuCharge(), equalTo(measured.cpuDemand()));
        assertThat(nodeLoad.threadCharge(), equalTo(measured.threadDemand()));
        final NodeSearchLoadCalculator.PerReplicaDemand share = loads.perReplicaDemands().get(shardId);
        assertThat(share.cpu(), equalTo((measured.cpuDemand() + elsewhere.cpuDemand()) / replicas));
        assertThat(share.threads(), equalTo((measured.threadDemand() + elsewhere.threadDemand()) / replicas));
    }

    // A search copy with no measurement of its own is charged an equal slice of that shard's recorded demand.
    // The slice is those measurements added together, divided by the replica count.
    public void testCopyWithoutMeasurementUsesDemandDividedByReplicas() {
        final int replicas = randomIntBetween(1, 6);
        final IndexMetadata index = buildIndexMetadata(1, replicas);
        final String searchNode = randomIdentifier();
        final String firstMeasuredNode = randomValueOtherThan(searchNode, ESTestCase::randomIdentifier);
        final String secondMeasuredNode = randomValueOtherThan(
            searchNode,
            () -> randomValueOtherThan(firstMeasuredNode, ESTestCase::randomIdentifier)
        );
        final SearchCopyDemand first = randomSearchcopyDemand();
        final SearchCopyDemand second = randomSearchcopyDemand();
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = Map.of(
            new ClusterInfo.NodeAndShard(firstMeasuredNode, shardId),
            first,
            new ClusterInfo.NodeAndShard(secondMeasuredNode, shardId),
            second
        );

        final NodeSearchLoadCalculator.NodeSearchLoads loads = calculate(
            replicas,
            demands,
            Map.of(searchNode, randomNodeSearchCapacity()),
            index,
            buildPrimary(index, 0, randomValueOtherThan(searchNode, ESTestCase::randomIdentifier)),
            buildSearchCopy(index, 0, searchNode, STARTED)
        );

        final NodeSearchLoadCalculator.NodeLoad nodeLoad = loads.nodeLoads().get(searchNode);
        assertThat(nodeLoad.cpuCharge(), equalTo((first.cpuDemand() + second.cpuDemand()) / replicas));
        assertThat(nodeLoad.threadCharge(), equalTo((first.threadDemand() + second.threadDemand()) / replicas));
    }

    // A shard with no recorded demand contributes nothing: the per-replica figure and the node's charge are both zero.
    public void testShardWithNoDemandEntriesIsChargedZero() {
        final int replicas = randomIntBetween(1, 6);
        final IndexMetadata index = buildIndexMetadata(1, replicas);
        final String searchNode = randomIdentifier();
        final ShardId shardId = new ShardId(index.getIndex(), 0);

        final NodeSearchLoadCalculator.NodeSearchLoads loads = calculate(
            replicas,
            Map.of(),
            Map.of(searchNode, randomNodeSearchCapacity()),
            index,
            buildPrimary(index, 0, randomIdentifier()),
            buildSearchCopy(index, 0, searchNode, STARTED)
        );

        assertThat(loads.perReplicaDemands().get(shardId).cpu(), equalTo(0d));
        assertThat(loads.perReplicaDemands().get(shardId).threads(), equalTo(0d));
        assertThat(loads.nodeLoads().get(searchNode).cpuCharge(), equalTo(0d));
        assertThat(loads.nodeLoads().get(searchNode).threadCharge(), equalTo(0d));
    }

    // An index configured with no replicas does not divide recorded demand into a charge.
    // The node holding the search copy, and the per-replica figure, are both zero.
    public void testZeroReplicaCountChargesZero() {
        final IndexMetadata index = buildIndexMetadata(1, 0);
        final String searchNode = randomIdentifier();
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final SearchCopyDemand demand = randomSearchcopyDemand();

        final NodeSearchLoadCalculator.NodeSearchLoads loads = calculate(
            0,
            Map.of(new ClusterInfo.NodeAndShard(randomValueOtherThan(searchNode, ESTestCase::randomIdentifier), shardId), demand),
            Map.of(searchNode, randomNodeSearchCapacity()),
            index,
            buildPrimary(index, 0, randomIdentifier()),
            buildSearchCopy(index, 0, searchNode, STARTED)
        );

        assertThat(loads.perReplicaDemands().get(shardId).cpu(), equalTo(0d));
        assertThat(loads.perReplicaDemands().get(shardId).threads(), equalTo(0d));
        assertThat(loads.nodeLoads().get(searchNode).cpuCharge(), equalTo(0d));
        assertThat(loads.nodeLoads().get(searchNode).threadCharge(), equalTo(0d));
    }

    // A started search copy is charged, including one that is moving away from its current node.
    // The copy still starting on the destination, and the index-tier copy, are left out.
    public void testRelocatingSearchSourceIsChargedAndInitializingTargetAndIndexCopyAreNot() {
        final int replicas = randomIntBetween(1, 6);
        final IndexMetadata index = buildIndexMetadata(1, replicas);
        final String indexNode = randomIdentifier();
        final String sourceNode = randomValueOtherThan(indexNode, ESTestCase::randomIdentifier);
        final String targetNode = randomValueOtherThan(sourceNode, () -> randomValueOtherThan(indexNode, ESTestCase::randomIdentifier));
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final SearchCopyDemand measured = randomSearchcopyDemand();
        final ShardRouting relocating = buildSearchCopy(index, 0, sourceNode, STARTED).relocate(
            targetNode,
            randomLongBetween(0, 1_000),
            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
        );
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = Map.of(
            new ClusterInfo.NodeAndShard(sourceNode, shardId),
            measured,
            new ClusterInfo.NodeAndShard(targetNode, shardId),
            randomSearchcopyDemand(),
            new ClusterInfo.NodeAndShard(indexNode, shardId),
            randomSearchcopyDemand()
        );

        final NodeSearchLoadCalculator.NodeSearchLoads loads = calculate(
            replicas,
            demands,
            Map.of(sourceNode, randomNodeSearchCapacity(), targetNode, randomNodeSearchCapacity(), indexNode, randomNodeSearchCapacity()),
            index,
            buildPrimary(index, 0, indexNode),
            relocating
        );

        assertThat(loads.nodeLoads(), aMapWithSize(1));
        assertThat(loads.nodeLoads().get(sourceNode).cpuCharge(), equalTo(measured.cpuDemand()));
        assertThat(loads.nodeLoads().get(sourceNode).threadCharge(), equalTo(measured.threadDemand()));
        assertThat(loads.nodeLoads(), not(hasKey(targetNode)));
        assertThat(loads.nodeLoads(), not(hasKey(indexNode)));
    }

    // CPU demand and thread demand are added separately when one node holds more than one search copy.
    public void testCpuAndThreadsSumIndependently() {
        final int replicas = randomIntBetween(1, 6);
        final IndexMetadata index = buildIndexMetadata(2, replicas);
        final String searchNode = randomIdentifier();
        final String indexNode = randomValueOtherThan(searchNode, ESTestCase::randomIdentifier);
        final ShardId firstShard = new ShardId(index.getIndex(), 0);
        final ShardId secondShard = new ShardId(index.getIndex(), 1);
        final SearchCopyDemand first = randomSearchcopyDemand();
        final SearchCopyDemand second = randomSearchcopyDemand();
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = Map.of(
            new ClusterInfo.NodeAndShard(searchNode, firstShard),
            first,
            new ClusterInfo.NodeAndShard(searchNode, secondShard),
            second
        );

        final NodeSearchLoadCalculator.NodeSearchLoads loads = calculate(
            replicas,
            demands,
            Map.of(searchNode, randomNodeSearchCapacity()),
            index,
            buildPrimary(index, 0, indexNode),
            buildPrimary(index, 1, indexNode),
            buildSearchCopy(index, 0, searchNode, STARTED),
            buildSearchCopy(index, 1, searchNode, STARTED)
        );

        final NodeSearchLoadCalculator.NodeLoad nodeLoad = loads.nodeLoads().get(searchNode);
        assertThat(nodeLoad.cpuCharge(), equalTo(first.cpuDemand() + second.cpuDemand()));
        assertThat(nodeLoad.threadCharge(), equalTo(first.threadDemand() + second.threadDemand()));
    }

    // Utilization is the node's charged demand divided by that node's CPU capacity and thread budget.
    public void testUtilizationIsChargeOverCapacity() {
        final int replicas = randomIntBetween(1, 6);
        final IndexMetadata index = buildIndexMetadata(1, replicas);
        final String searchNode = randomIdentifier();
        final SearchCopyDemand measured = randomSearchcopyDemand();
        final NodeSearchCapacity capacity = randomNodeSearchCapacity();
        final ShardId shardId = new ShardId(index.getIndex(), 0);

        final NodeSearchLoadCalculator.NodeLoad nodeLoad = calculate(
            replicas,
            Map.of(new ClusterInfo.NodeAndShard(searchNode, shardId), measured),
            Map.of(searchNode, capacity),
            index,
            buildPrimary(index, 0, randomIdentifier()),
            buildSearchCopy(index, 0, searchNode, STARTED)
        ).nodeLoads().get(searchNode);

        assertThat(nodeLoad.utilCpu(), equalTo(measured.cpuDemand() / capacity.nodeCompute()));
        assertThat(nodeLoad.utilThreads(), equalTo(measured.threadDemand() / capacity.threadBudget()));
    }

    // A node with no capacity figure still has a charge, but no utilization.
    // A node whose only search copy is still starting does not appear.
    public void testNodeWithoutCapacityHasNoUtilizationAndInitializingSearchCopyIsOmitted() {
        final int replicas = randomIntBetween(1, 6);
        final IndexMetadata index = buildIndexMetadata(1, replicas);
        final String chargedNode = randomIdentifier();
        final String emptyNode = randomValueOtherThan(chargedNode, ESTestCase::randomIdentifier);
        final SearchCopyDemand measured = randomSearchcopyDemand();
        final ShardId shardId = new ShardId(index.getIndex(), 0);

        final NodeSearchLoadCalculator.NodeSearchLoads loads = calculate(
            replicas,
            Map.of(new ClusterInfo.NodeAndShard(chargedNode, shardId), measured),
            Map.of(),
            index,
            buildPrimary(index, 0, randomIdentifier()),
            buildSearchCopy(index, 0, chargedNode, STARTED),
            buildSearchCopy(index, 0, emptyNode, INITIALIZING)
        );

        final NodeSearchLoadCalculator.NodeLoad nodeLoad = loads.nodeLoads().get(chargedNode);
        assertThat(nodeLoad.cpuCharge(), equalTo(measured.cpuDemand()));
        assertThat(nodeLoad.threadCharge(), equalTo(measured.threadDemand()));
        assertThat(nodeLoad.utilCpu(), nullValue());
        assertThat(nodeLoad.utilThreads(), nullValue());
        assertThat(loads.nodeLoads(), not(hasKey(emptyNode)));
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
