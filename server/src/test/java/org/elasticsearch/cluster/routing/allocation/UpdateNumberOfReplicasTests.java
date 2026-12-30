/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteRequest;
import org.elasticsearch.action.admin.indices.create.CreateIndexRequest;
import org.elasticsearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ESAllocationTestCase;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.indices.cluster.ClusterStateChanges;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_REPLICAS;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_SHARDS;
import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.cluster.routing.ShardRoutingState.UNASSIGNED;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class UpdateNumberOfReplicasTests extends ESAllocationTestCase {

    public void testUpdateNumberOfReplicas() {
        AllocationService strategy = createAllocationService(
            Settings.builder().put("cluster.routing.allocation.node_concurrent_recoveries", 10).build()
        );

        logger.info("Building initial routing table");

        Metadata metadata = Metadata.builder()
            .put(IndexMetadata.builder("test").settings(settings(IndexVersion.current())).numberOfShards(1).numberOfReplicas(1))
            .build();

        RoutingTable initialRoutingTable = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY)
            .addAsNew(metadata.getProject().index("test"))
            .build();

        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).metadata(metadata).routingTable(initialRoutingTable).build();

        assertThat(initialRoutingTable.index("test").size(), equalTo(1));
        assertThat(initialRoutingTable.index("test").shard(0).size(), equalTo(2));
        assertThat(initialRoutingTable.index("test").shard(0).size(), equalTo(2));
        assertThat(initialRoutingTable.index("test").shard(0).shard(0).state(), equalTo(UNASSIGNED));
        assertThat(initialRoutingTable.index("test").shard(0).shard(1).state(), equalTo(UNASSIGNED));
        assertThat(initialRoutingTable.index("test").shard(0).shard(0).currentNodeId(), nullValue());
        assertThat(initialRoutingTable.index("test").shard(0).shard(1).currentNodeId(), nullValue());

        logger.info("Adding two nodes and performing rerouting");
        clusterState = ClusterState.builder(clusterState)
            .nodes(DiscoveryNodes.builder().add(newNode("node1")).add(newNode("node2")))
            .build();

        clusterState = strategy.reroute(clusterState, "reroute", ActionListener.noop());

        logger.info("Start all the primary shards");
        clusterState = startInitializingShardsAndReroute(strategy, clusterState);

        logger.info("Start all the replica shards");
        ClusterState newState = startInitializingShardsAndReroute(strategy, clusterState);
        assertThat(newState, not(equalTo(clusterState)));
        clusterState = newState;

        final String nodeHoldingPrimary = clusterState.routingTable().index("test").shard(0).primaryShard().currentNodeId();
        final String nodeHoldingReplica = clusterState.routingTable().index("test").shard(0).replicaShards().get(0).currentNodeId();
        assertThat(nodeHoldingPrimary, not(equalTo(nodeHoldingReplica)));
        assertThat(clusterState.routingTable().index("test").size(), equalTo(1));
        assertThat(clusterState.routingTable().index("test").shard(0).size(), equalTo(2));
        assertThat(clusterState.routingTable().index("test").shard(0).size(), equalTo(2));
        assertThat(clusterState.routingTable().index("test").shard(0).primaryShard().state(), equalTo(STARTED));
        assertThat(clusterState.routingTable().index("test").shard(0).primaryShard().currentNodeId(), equalTo(nodeHoldingPrimary));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().size(), equalTo(1));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().get(0).state(), equalTo(STARTED));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().get(0).currentNodeId(), equalTo(nodeHoldingReplica));

        logger.info("add another replica");
        final String[] indices = { "test" };
        RoutingTable updatedRoutingTable = RoutingTable.builder(
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY,
            clusterState.routingTable()
        ).updateNumberOfReplicas(2, indices).build();
        metadata = Metadata.builder(clusterState.metadata()).updateNumberOfReplicas(2, indices).build();
        clusterState = ClusterState.builder(clusterState).routingTable(updatedRoutingTable).metadata(metadata).build();

        assertThat(clusterState.metadata().getProject().index("test").getNumberOfReplicas(), equalTo(2));

        assertThat(clusterState.routingTable().index("test").size(), equalTo(1));
        assertThat(clusterState.routingTable().index("test").shard(0).size(), equalTo(3));
        assertThat(clusterState.routingTable().index("test").shard(0).primaryShard().state(), equalTo(STARTED));
        assertThat(clusterState.routingTable().index("test").shard(0).primaryShard().currentNodeId(), equalTo(nodeHoldingPrimary));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().size(), equalTo(2));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().get(0).state(), equalTo(STARTED));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().get(0).currentNodeId(), equalTo(nodeHoldingReplica));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().get(1).state(), equalTo(UNASSIGNED));

        logger.info("Add another node and start the added replica");
        clusterState = ClusterState.builder(clusterState).nodes(DiscoveryNodes.builder(clusterState.nodes()).add(newNode("node3"))).build();
        newState = strategy.reroute(clusterState, "reroute", ActionListener.noop());
        assertThat(newState, not(equalTo(clusterState)));
        clusterState = newState;

        assertThat(clusterState.routingTable().index("test").size(), equalTo(1));
        assertThat(clusterState.routingTable().index("test").shard(0).size(), equalTo(3));
        assertThat(clusterState.routingTable().index("test").shard(0).primaryShard().state(), equalTo(STARTED));
        assertThat(clusterState.routingTable().index("test").shard(0).primaryShard().currentNodeId(), equalTo(nodeHoldingPrimary));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().size(), equalTo(2));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShardsWithState(STARTED).size(), equalTo(1));
        assertThat(
            clusterState.routingTable().index("test").shard(0).replicaShardsWithState(STARTED).get(0).currentNodeId(),
            equalTo(nodeHoldingReplica)
        );
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShardsWithState(INITIALIZING).size(), equalTo(1));
        assertThat(
            clusterState.routingTable().index("test").shard(0).replicaShardsWithState(INITIALIZING).get(0).currentNodeId(),
            equalTo("node3")
        );

        newState = startInitializingShardsAndReroute(strategy, clusterState);
        assertThat(newState, not(equalTo(clusterState)));
        clusterState = newState;

        assertThat(clusterState.routingTable().index("test").size(), equalTo(1));
        assertThat(clusterState.routingTable().index("test").shard(0).size(), equalTo(3));
        assertThat(clusterState.routingTable().index("test").shard(0).primaryShard().state(), equalTo(STARTED));
        assertThat(clusterState.routingTable().index("test").shard(0).primaryShard().currentNodeId(), equalTo(nodeHoldingPrimary));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().size(), equalTo(2));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShardsWithState(STARTED).size(), equalTo(2));
        assertThat(
            clusterState.routingTable().index("test").shard(0).replicaShardsWithState(STARTED).get(0).currentNodeId(),
            anyOf(equalTo(nodeHoldingReplica), equalTo("node3"))
        );
        assertThat(
            clusterState.routingTable().index("test").shard(0).replicaShardsWithState(STARTED).get(1).currentNodeId(),
            anyOf(equalTo(nodeHoldingReplica), equalTo("node3"))
        );

        logger.info("now remove a replica");
        updatedRoutingTable = RoutingTable.builder(clusterState.routingTable()).updateNumberOfReplicas(1, indices).build();
        metadata = Metadata.builder(clusterState.metadata()).updateNumberOfReplicas(1, indices).build();
        clusterState = ClusterState.builder(clusterState).routingTable(updatedRoutingTable).metadata(metadata).build();

        assertThat(clusterState.metadata().getProject().index("test").getNumberOfReplicas(), equalTo(1));

        assertThat(clusterState.routingTable().index("test").size(), equalTo(1));
        assertThat(clusterState.routingTable().index("test").shard(0).size(), equalTo(2));
        assertThat(clusterState.routingTable().index("test").shard(0).primaryShard().state(), equalTo(STARTED));
        assertThat(clusterState.routingTable().index("test").shard(0).primaryShard().currentNodeId(), equalTo(nodeHoldingPrimary));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().size(), equalTo(1));
        assertThat(clusterState.routingTable().index("test").shard(0).replicaShards().get(0).state(), equalTo(STARTED));
        assertThat(
            clusterState.routingTable().index("test").shard(0).replicaShards().get(0).currentNodeId(),
            anyOf(equalTo(nodeHoldingReplica), equalTo("node3"))
        );

        logger.info("do a reroute, should remain the same");
        newState = strategy.reroute(clusterState, "reroute", ActionListener.noop());
        assertThat(newState, equalTo(clusterState));
    }

    /**
     * Fewer replicas remove the copy on a node marked for removal.
     */
    public void testFewerReplicasRemoveTheCopyOnALeavingNode() {
        final ThreadPool threadPool = new TestThreadPool(getClass().getName());
        final ClusterStateChanges cluster = new ClusterStateChanges(xContentRegistry(), threadPool);
        try {
            final DiscoveryNode master = DiscoveryNodeUtils.builder("master").roles(Set.of(DiscoveryNodeRole.MASTER_ROLE)).build();
            final List<DiscoveryNode> nodes = new ArrayList<>(List.of(master));
            for (int i = 0; i < 4; i++) {
                nodes.add(DiscoveryNodeUtils.builder("data-" + i).roles(Set.of(DiscoveryNodeRole.DATA_ROLE)).build());
            }
            ClusterState state = ClusterStateCreationUtils.state(master, master, nodes.toArray(new DiscoveryNode[0]));
            state = cluster.createIndex(
                state,
                new CreateIndexRequest(
                    "index",
                    Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 1).put(SETTING_NUMBER_OF_REPLICAS, 3).build()
                ).waitForActiveShards(ActiveShardCount.NONE)
            );
            state = startAllShards(cluster, state);

            // without a leaving node, the first started replica would go
            final List<ShardRouting> replicas = state.routingTable().index("index").shard(0).replicaShards();
            final ShardRouting leaving = replicas.get(replicas.size() - 1);
            state = markForRemoval(state, leaving.currentNodeId());
            state = cluster.updateSettings(
                state,
                new UpdateSettingsRequest("index").settings(Settings.builder().put(SETTING_NUMBER_OF_REPLICAS, 2))
            );

            final IndexShardRoutingTable shard = state.routingTable().index("index").shard(0);
            assertThat(shard.toString(), replicaAllocationIds(shard), equalTo(replicaAllocationIds(replicas, leaving)));
        } finally {
            terminate(threadPool);
        }
    }

    /**
     * Auto-expand removes the copy on a node marked for removal.
     */
    public void testAutoExpandRemovesTheCopyOnALeavingNode() {
        final AllocationService allocation = createAllocationService();
        final Metadata metadata = Metadata.builder()
            .put(
                IndexMetadata.builder("index")
                    .settings(settings(IndexVersion.current()).put(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS, "0-all"))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
            )
            .build();
        final DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (int i = 0; i < 4; i++) {
            nodes.add(newNode("data-" + i));
        }
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .metadata(metadata)
            .routingTable(
                RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY)
                    .addAsNew(metadata.getProject().index("index"))
                    .build()
            )
            .nodes(nodes)
            .build();
        state = allocation.reroute(state, "expand", ActionListener.noop());
        state = applyStartedShardsUntilNoChange(state, allocation);

        // without a leaving node, the first started replica would go
        final List<ShardRouting> replicas = state.routingTable().index("index").shard(0).replicaShards();
        assertThat(replicas.size(), equalTo(3));
        final ShardRouting leaving = replicas.get(replicas.size() - 1);
        state = allocation.reroute(markForRemoval(state, leaving.currentNodeId()), "shutdown", ActionListener.noop());

        final IndexShardRoutingTable shard = state.routingTable().index("index").shard(0);
        assertThat(shard.toString(), replicaAllocationIds(shard), equalTo(replicaAllocationIds(replicas, leaving)));
    }

    /**
     * One update sets different numbers of replicas, and a reduction removes the copy on a node marked for removal.
     */
    public void testUpdateDifferentNumbersOfReplicasTogether() {
        final AllocationService allocation = createAllocationService();
        final Metadata metadata = Metadata.builder()
            .put(IndexMetadata.builder("fewer").settings(settings(IndexVersion.current())).numberOfShards(1).numberOfReplicas(3))
            .put(IndexMetadata.builder("more").settings(settings(IndexVersion.current())).numberOfShards(1).numberOfReplicas(1))
            .build();
        final DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (int i = 0; i < 4; i++) {
            nodes.add(newNode("data-" + i));
        }
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .metadata(metadata)
            .routingTable(
                RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY)
                    .addAsNew(metadata.getProject().index("fewer"))
                    .addAsNew(metadata.getProject().index("more"))
                    .build()
            )
            .nodes(nodes)
            .build();
        state = allocation.reroute(state, "start", ActionListener.noop());
        state = applyStartedShardsUntilNoChange(state, allocation);

        // without a leaving node, the first started replica would go
        final List<ShardRouting> replicas = state.routingTable().index("fewer").shard(0).replicaShards();
        final ShardRouting leaving = replicas.get(replicas.size() - 1);
        final ClusterState before = markForRemoval(state, leaving.currentNodeId());
        final ClusterState after = allocation.updateNumberOfReplicas(
            before,
            Metadata.DEFAULT_PROJECT_ID,
            Map.of(2, List.of("fewer"), 3, List.of("more"))
        );

        final IndexShardRoutingTable fewer = after.routingTable().index("fewer").shard(0);
        assertThat(fewer.toString(), replicaAllocationIds(fewer), equalTo(replicaAllocationIds(replicas, leaving)));
        assertThat(after.routingTable().index("more").shard(0).replicaShards().size(), equalTo(3));
        for (var expected : Map.of("fewer", 2, "more", 3).entrySet()) {
            final IndexMetadata updated = after.metadata().getProject().index(expected.getKey());
            assertThat(updated.getNumberOfReplicas(), equalTo(expected.getValue()));
            assertThat(
                updated.getSettingsVersion(),
                equalTo(1 + before.metadata().getProject().index(expected.getKey()).getSettingsVersion())
            );
        }
    }

    /**
     * Indices that already have their number of replicas are skipped, and an index listed under two numbers is rejected.
     */
    public void testUpdateNumberOfReplicasSkipsUnchangedAndRejectsDuplicates() {
        final AllocationService allocation = createAllocationService();
        final Metadata metadata = Metadata.builder()
            .put(IndexMetadata.builder("index").settings(settings(IndexVersion.current())).numberOfShards(1).numberOfReplicas(1))
            .put(IndexMetadata.builder("other").settings(settings(IndexVersion.current())).numberOfShards(1).numberOfReplicas(1))
            .build();
        final ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .metadata(metadata)
            .routingTable(
                RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY)
                    .addAsNew(metadata.getProject().index("index"))
                    .addAsNew(metadata.getProject().index("other"))
                    .build()
            )
            .nodes(DiscoveryNodes.builder().add(newNode("data-0")).add(newNode("data-1")))
            .build();

        assertSame(state, allocation.updateNumberOfReplicas(state, Metadata.DEFAULT_PROJECT_ID, Map.of(1, List.of("index", "other"))));

        final ClusterState updated = allocation.updateNumberOfReplicas(
            state,
            Metadata.DEFAULT_PROJECT_ID,
            Map.of(1, List.of("index"), 2, List.of("other"))
        );
        assertThat(updated.metadata().getProject().index("other").getNumberOfReplicas(), equalTo(2));
        assertSame(state.metadata().getProject().index("index"), updated.metadata().getProject().index("index"));

        final var e = expectThrows(
            IllegalArgumentException.class,
            () -> allocation.updateNumberOfReplicas(state, Metadata.DEFAULT_PROJECT_ID, Map.of(1, List.of("index"), 2, List.of("index")))
        );
        assertThat(e.getMessage(), equalTo("index [index] is listed more than once"));
    }

    /** The allocation ids of the replicas, which a copy keeps while it moves. */
    private static Set<String> replicaAllocationIds(IndexShardRoutingTable shard) {
        return shard.replicaShards().stream().map(r -> r.allocationId().getId()).collect(Collectors.toSet());
    }

    private static Set<String> replicaAllocationIds(List<ShardRouting> replicas, ShardRouting removed) {
        return replicas.stream().filter(r -> r != removed).map(r -> r.allocationId().getId()).collect(Collectors.toSet());
    }

    private static ClusterState startAllShards(ClusterStateChanges cluster, ClusterState state) {
        while (state.routingTable().index("index").shard(0).allShardsStarted() == false) {
            state = cluster.applyStartedShards(
                state,
                state.routingTable().index("index").shard(0).shardsWithState(ShardRoutingState.INITIALIZING)
            );
            state = cluster.reroute(state, new ClusterRerouteRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT));
        }
        return state;
    }

    private static ClusterState markForRemoval(ClusterState state, String nodeId) {
        final var type = randomFrom(SingleNodeShutdownMetadata.Type.REMOVE, SingleNodeShutdownMetadata.Type.SIGTERM);
        final SingleNodeShutdownMetadata shutdown = SingleNodeShutdownMetadata.builder()
            .setNodeId(nodeId)
            .setNodeEphemeralId(state.nodes().get(nodeId).getEphemeralId())
            .setType(type)
            .setGracePeriod(type == SingleNodeShutdownMetadata.Type.SIGTERM ? TimeValue.ONE_MINUTE : null)
            .setReason("test")
            .setStartedAtMillis(0)
            .build();
        return ClusterState.builder(state)
            .metadata(
                Metadata.builder(state.metadata())
                    .putCustom(NodesShutdownMetadata.TYPE, new NodesShutdownMetadata(Map.of(nodeId, shutdown)))
            )
            .build();
    }
}
