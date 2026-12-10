/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.allocator;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ESAllocationTestCase;
import org.elasticsearch.cluster.EmptyClusterInfoService;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.AllocationId;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingNodesHelper;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.routing.allocation.AllocateUnassignedDecision;
import org.elasticsearch.cluster.routing.allocation.AllocationProgressStrategy;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.cluster.routing.allocation.ShardAllocationDecision;
import org.elasticsearch.cluster.routing.allocation.TestRoutingAllocationFactory;
import org.elasticsearch.cluster.routing.allocation.WriteLoadForecaster;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDecider;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.elasticsearch.cluster.routing.allocation.decider.Decision;
import org.elasticsearch.cluster.routing.allocation.decider.SameShardAllocationDecider;
import org.elasticsearch.cluster.routing.allocation.decider.ThrottlingAllocationDecider;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.gateway.TestGatewayAllocator;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.hamcrest.Matchers;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collector;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static java.util.stream.Collectors.mapping;
import static java.util.stream.Collectors.summingDouble;
import static java.util.stream.Collectors.summingLong;
import static java.util.stream.Collectors.toSet;
import static org.elasticsearch.cluster.ClusterInfo.shardIdentifierFromRouting;
import static org.elasticsearch.cluster.routing.ShardRoutingState.RELOCATING;
import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.elasticsearch.cluster.routing.allocation.allocator.BalancedShardsAllocator.DISK_USAGE_BALANCE_FACTOR_SETTING;
import static org.elasticsearch.cluster.routing.allocation.allocator.WeightFunction.getIndexDiskUsageInBytes;
import static org.elasticsearch.cluster.routing.allocation.decider.DiskThresholdDecider.SETTING_IGNORE_DISK_WATERMARKS;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

public class BalancedShardsAllocatorTests extends ESAllocationTestCase {

    private static final Settings WITH_DISK_BALANCING = Settings.builder().put(DISK_USAGE_BALANCE_FACTOR_SETTING.getKey(), "1e-9").build();

    public void testExplainShardAllocation() {
        BalancedShardsAllocator allocator = new BalancedShardsAllocator(Settings.EMPTY);
        ClusterState clusterState = ClusterStateCreationUtils.state("idx", false, ShardRoutingState.STARTED);
        assertEquals(clusterState.nodes().getSize(), 3);

        // add new index
        String index = "idx_new";
        Metadata metadata = Metadata.builder(clusterState.metadata())
            .put(IndexMetadata.builder(index).settings(indexSettings(IndexVersion.current(), 1, 0)))
            .build();
        RoutingTable initialRoutingTable = RoutingTable.builder(
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY,
            clusterState.routingTable()
        ).addAsNew(metadata.getProject().index(index)).build();
        clusterState = ClusterState.builder(clusterState).metadata(metadata).routingTable(initialRoutingTable).build();

        assertThat(clusterState.metadata().projects(), aMapWithSize(1));
        final ProjectId projectId = clusterState.metadata().projects().keySet().iterator().next();

        ShardRouting shard = clusterState.globalRoutingTable().routingTable(projectId).index("idx_new").shard(0).primaryShard();
        RoutingAllocation allocation = createRoutingAllocation(clusterState);

        allocation.debugDecision(false);
        AllocateUnassignedDecision allocateDecision = allocator.explainShardAllocation(shard, allocation).getAllocateDecision();
        allocation.debugDecision(true);
        AllocateUnassignedDecision allocateDecisionWithExplain = allocator.explainShardAllocation(shard, allocation).getAllocateDecision();
        // the allocation decision should have same target node no matter the debug is on or off
        assertEquals(allocateDecision.getTargetNode().getId(), allocateDecisionWithExplain.getTargetNode().getId());

        allocator.allocate(allocation);
        List<ShardRouting> assignedShards = allocation.routingNodes().assignedShards(shard.shardId());
        assertEquals(1, assignedShards.size());
        // the allocation result be consistent with allocation decision
        assertEquals(allocateDecision.getTargetNode().getId(), assignedShards.get(0).currentNodeId());
    }

    public void testExplainShardAllocationWhenThereAreMultipleProjects() {
        final int numberOfNodes = randomIntBetween(3, 8);
        final int numberOfProjects = randomIntBetween(3, 8);

        final Metadata.Builder metadataBuilder = Metadata.builder();
        final GlobalRoutingTable.Builder routingTableBuilder = GlobalRoutingTable.builder();

        // Create some nodes
        final DiscoveryNodes.Builder nodeBuilder = DiscoveryNodes.builder();
        for (int i = 1; i <= numberOfNodes; i++) {
            final String nodeId = Strings.format("node_%02d", i);
            final DiscoveryNode node = DiscoveryNodeUtils.create(nodeId);
            nodeBuilder.add(node);
            if (i == 1) {
                nodeBuilder.localNodeId(nodeId);
            }
            if (i == 2) {
                nodeBuilder.masterNodeId(nodeId);
            }
        }
        final DiscoveryNodes nodes = nodeBuilder.build();

        // Create some projects with some assigned indices
        for (int i = 1; i <= numberOfProjects; i++) {
            var projectId = ProjectId.fromId(Strings.format("proj_%02d", i));
            String[] indices = {
                // 2 indices that are unique to this project
                "index_proj_" + i + "a",
                "index_proj_" + i + "b",
                // 1 index that is shared in all projects
                "common_index",
                // 1 index that is shared with some projects
                "common_index_" + (i % 3) };
            final Tuple<ProjectMetadata.Builder, RoutingTable.Builder> project = ClusterStateCreationUtils
                .projectWithAssignedPrimariesAndReplicas(projectId, indices, 1, 0, nodes);
            metadataBuilder.put(project.v1());
            routingTableBuilder.put(projectId, project.v2());
        }

        ClusterState.Builder stateBuilder = ClusterState.builder(new ClusterName("test"));
        stateBuilder.nodes(nodes);
        stateBuilder.metadata(metadataBuilder.generateClusterUuidIfNeeded());
        stateBuilder.routingTable(routingTableBuilder.build());

        ClusterState clusterState = stateBuilder.build();
        assertEquals(clusterState.nodes().getSize(), numberOfNodes);
        assertEquals(clusterState.metadata().projects().size(), numberOfProjects);

        // Verify that the initial state has no unassigned shards
        assertThat(clusterState.getRoutingNodes().unassigned().size(), is(0));

        // add new index to a random project
        var origProject = randomFrom(clusterState.metadata().projects().values());
        final var indexName = "new_index";
        ProjectMetadata updatedProject = ProjectMetadata.builder(origProject)
            .put(IndexMetadata.builder(indexName).settings(indexSettings(IndexVersion.current(), 1, 0)))
            .build();
        GlobalRoutingTable routingTable = GlobalRoutingTable.builder(clusterState.globalRoutingTable())
            .put(
                origProject.id(),
                RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY, clusterState.routingTable(origProject.id()))
                    .addAsNew(updatedProject.index(indexName))
                    .build()
            )
            .build();
        clusterState = ClusterState.builder(clusterState).putProjectMetadata(updatedProject).routingTable(routingTable).build();
        // Verify that new state has 1 unassigned shard (with the expected name)
        {
            final var unassigned = clusterState.getRoutingNodes().unassigned();
            assertThat(unassigned.size(), is(1));
            assertThat(unassigned.iterator().next().getIndexName(), equalTo(indexName));
        }

        final BalancedShardsAllocator allocator = new BalancedShardsAllocator(Settings.EMPTY);
        final RoutingAllocation allocation = createRoutingAllocation(clusterState);
        final ShardRouting shard = clusterState.globalRoutingTable()
            .routingTable(origProject.id())
            .index(indexName)
            .shard(0)
            .primaryShard();
        AllocateUnassignedDecision allocateDecision = allocator.explainShardAllocation(shard, allocation).getAllocateDecision();
        final DiscoveryNode targetNode = allocateDecision.getTargetNode();
        assertThat(targetNode, notNullValue());
        assertThat(nodes.get(targetNode.getId()), sameInstance(targetNode));

        int assignedShardsBefore = allocation.routingNodes().getAssignedShards().size();
        allocator.allocate(allocation);

        List<ShardRouting> assignedShards = allocation.routingNodes().assignedShards(shard.shardId());
        assertThat(assignedShards.size(), equalTo(1));
        // the allocation result be consistent with allocation decision
        assertThat(assignedShards.get(0).currentNodeId(), equalTo(targetNode.getId()));

        assertThat(allocation.routingNodes().getAssignedShards().size(), equalTo(assignedShardsBefore + 1));
        assertThat(allocation.routingNodes().unassigned().size(), equalTo(0));

    }

    public void testBalanceByForecastWriteLoad() {

        var allocationService = new MockAllocationService(
            yesAllocationDeciders(),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(BalancerSettings.DEFAULT, TEST_WRITE_LOAD_FORECASTER),
            EmptyClusterInfoService.INSTANCE,
            SNAPSHOT_INFO_SERVICE_WITH_NO_SHARD_SIZES,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
        );

        var clusterState = applyStartedShardsUntilNoChange(
            createStateWithIndices(
                anIndex("heavy-index").indexWriteLoadForecast(8.0),
                anIndex("light-index-1").indexWriteLoadForecast(1.0),
                anIndex("light-index-2").indexWriteLoadForecast(2.0),
                anIndex("light-index-3").indexWriteLoadForecast(3.0),
                anIndex("zero-write-load-index").indexWriteLoadForecast(0.0),
                anIndex("no-write-load-index")
            ),
            allocationService
        );

        assertThat(
            getShardsPerNode(clusterState).values(),
            containsInAnyOrder(
                Set.of("heavy-index"),
                Set.of("light-index-1", "light-index-2", "light-index-3", "zero-write-load-index", "no-write-load-index")
            )
        );

        assertThat(
            getPerNode(
                clusterState,
                summingDouble(
                    it -> TEST_WRITE_LOAD_FORECASTER.getForecastedWriteLoad(clusterState.metadata().getProject().index(it.index()))
                        .orElse(0.0)
                )
            ).values(),
            everyItem(lessThanOrEqualTo(8.0))
        );
    }

    public void testBalanceByForecastDiskUsage() {

        var allocationService = createAllocationService(WITH_DISK_BALANCING);

        var clusterState = applyStartedShardsUntilNoChange(
            createStateWithIndices(
                anIndex("heavy-index").shardSizeInBytesForecast(ByteSizeValue.ofGb(8).getBytes()),
                anIndex("light-index-1").shardSizeInBytesForecast(ByteSizeValue.ofGb(1).getBytes()),
                anIndex("light-index-2").shardSizeInBytesForecast(ByteSizeValue.ofGb(2).getBytes()),
                anIndex("light-index-3").shardSizeInBytesForecast(ByteSizeValue.ofGb(3).getBytes()),
                anIndex("zero-disk-usage-index").shardSizeInBytesForecast(0L),
                anIndex("no-disk-usage-index")
            ),
            allocationService
        );

        assertThat(
            getShardsPerNode(clusterState).values(),
            containsInAnyOrder(
                Set.of("heavy-index"),
                Set.of("light-index-1", "light-index-2", "light-index-3", "zero-disk-usage-index", "no-disk-usage-index")
            )
        );

        assertThat(
            getPerNode(
                clusterState,
                summingLong(it -> clusterState.metadata().getProject().index(it.index()).getForecastedShardSizeInBytes().orElse(0L))
            ).values(),
            everyItem(lessThanOrEqualTo(ByteSizeValue.ofGb(8).getBytes()))
        );
    }

    public void testBalanceByActualDiskUsage() {

        var allocationService = createAllocationService(
            WITH_DISK_BALANCING,
            () -> createClusterInfo(
                Map.ofEntries(
                    Map.entry("[heavy-index][0][p]", ByteSizeValue.ofGb(8).getBytes()),
                    Map.entry("[light-index-1][0][p]", ByteSizeValue.ofGb(1).getBytes()),
                    Map.entry("[light-index-2][0][p]", ByteSizeValue.ofGb(2).getBytes()),
                    Map.entry("[light-index-3][0][p]", ByteSizeValue.ofGb(3).getBytes()),
                    Map.entry("[zero-disk-usage-index][0][p]", 0L)
                    // no-disk-usage-index is intentionally not present in cluster info
                )
            )
        );

        var clusterState = applyStartedShardsUntilNoChange(
            createStateWithIndices(
                anIndex("heavy-index"),
                anIndex("light-index-1"),
                anIndex("light-index-2"),
                anIndex("light-index-3"),
                anIndex("zero-disk-usage-index"),
                anIndex("no-disk-usage-index")
            ),
            allocationService
        );

        assertThat(
            getShardsPerNode(clusterState).values(),
            containsInAnyOrder(
                Set.of("heavy-index"),
                Set.of("light-index-1", "light-index-2", "light-index-3", "zero-disk-usage-index", "no-disk-usage-index")
            )
        );

        assertThat(
            getPerNode(
                clusterState,
                summingLong(it -> clusterState.metadata().getProject().index(it.index()).getForecastedShardSizeInBytes().orElse(0L))
            ).values(),
            everyItem(lessThanOrEqualTo(ByteSizeValue.ofGb(8).getBytes()))
        );
    }

    public void testBalanceByActualAndForecastDiskUsage() {

        var allocationService = createAllocationService(
            WITH_DISK_BALANCING,
            () -> createClusterInfo(Map.of("[heavy-index][0][p]", ByteSizeValue.ofGb(8).getBytes()))
        );

        var clusterState = applyStartedShardsUntilNoChange(
            createStateWithIndices(
                anIndex("heavy-index"),// size is set in cluster info
                anIndex("light-index-1").shardSizeInBytesForecast(ByteSizeValue.ofGb(1).getBytes()),
                anIndex("light-index-2").shardSizeInBytesForecast(ByteSizeValue.ofGb(2).getBytes()),
                anIndex("light-index-3").shardSizeInBytesForecast(ByteSizeValue.ofGb(3).getBytes()),
                anIndex("zero-disk-usage-index").shardSizeInBytesForecast(0L),
                anIndex("no-disk-usage-index")
            ),
            allocationService
        );

        assertThat(
            getShardsPerNode(clusterState).values(),
            containsInAnyOrder(
                Set.of("heavy-index"),
                Set.of("light-index-1", "light-index-2", "light-index-3", "zero-disk-usage-index", "no-disk-usage-index")
            )
        );

        assertThat(
            getPerNode(
                clusterState,
                summingLong(it -> clusterState.metadata().getProject().index(it.index()).getForecastedShardSizeInBytes().orElse(0L))
            ).values(),
            everyItem(lessThanOrEqualTo(ByteSizeValue.ofGb(8).getBytes()))
        );
    }

    public void testDoNotBalancePartialIndicesByDiskUsage() {

        var allocationService = createAllocationService(WITH_DISK_BALANCING, () -> createClusterInfo(Map.of()));

        var partialSearchableSnapshotSettings = indexSettings(IndexVersion.current(), 1, 0) //
            .put(SETTING_IGNORE_DISK_WATERMARKS.getKey(), true);

        var clusterState = applyStartedShardsUntilNoChange(
            createStateWithIndices(
                anIndex("frozen-index-1", partialSearchableSnapshotSettings).shardSizeInBytesForecast(ByteSizeValue.ofGb(1).getBytes()),
                anIndex("frozen-index-2", partialSearchableSnapshotSettings).shardSizeInBytesForecast(ByteSizeValue.ofGb(1).getBytes()),
                anIndex("frozen-index-3", partialSearchableSnapshotSettings).shardSizeInBytesForecast(ByteSizeValue.ofGb(1).getBytes()),
                anIndex("frozen-index-4", partialSearchableSnapshotSettings).shardSizeInBytesForecast(ByteSizeValue.ofGb(10).getBytes())
            ),
            allocationService
        );

        assertThat(getShardsPerNode(clusterState).values(), everyItem(hasSize(2)));
    }

    private static Map<String, Set<String>> getShardsPerNode(ClusterState clusterState) {
        return getPerNode(clusterState, mapping(ShardRouting::getIndexName, toSet()));
    }

    private static <T> Map<String, T> getPerNode(ClusterState clusterState, Collector<ShardRouting, ?, T> collector) {
        return clusterState.getRoutingNodes()
            .stream()
            .collect(Collectors.toMap(RoutingNode::nodeId, it -> StreamSupport.stream(it.spliterator(), false).collect(collector)));
    }

    /**
     * {@see https://github.com/elastic/elasticsearch/issues/88384}
     */
    public void testRebalanceImprovesTheBalanceOfTheShards() {
        var discoveryNodesBuilder = DiscoveryNodes.builder();
        for (int node = 0; node < 3; node++) {
            discoveryNodesBuilder.add(newNode("node-" + node));
        }

        var metadataBuilder = Metadata.builder();
        var routingTableBuilder = RoutingTable.builder();

        var indices = Arrays.asList(
            Tuple.tuple(UUIDs.randomBase64UUID(random()), Map.of("node-0", 4, "node-1", 4, "node-2", 2)),
            Tuple.tuple(UUIDs.randomBase64UUID(random()), Map.of("node-0", 4, "node-1", 4, "node-2", 2)),
            Tuple.tuple(UUIDs.randomBase64UUID(random()), Map.of("node-0", 3, "node-1", 3, "node-2", 4)),
            Tuple.tuple(UUIDs.randomBase64UUID(random()), Map.of("node-0", 3, "node-1", 3, "node-2", 4)),
            Tuple.tuple(UUIDs.randomBase64UUID(random()), Map.of("node-0", 4, "node-1", 3, "node-2", 3)),
            Tuple.tuple(UUIDs.randomBase64UUID(random()), Map.of("node-0", 3, "node-1", 4, "node-2", 3)),
            Tuple.tuple(UUIDs.randomBase64UUID(random()), Map.of("node-0", 3, "node-1", 3, "node-2", 4))
        );
        Collections.shuffle(indices, random());
        for (var index : indices) {
            addIndex(metadataBuilder, routingTableBuilder, index.v1(), index.v2());
        }

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(discoveryNodesBuilder)
            .metadata(metadataBuilder)
            .routingTable(routingTableBuilder)
            .build();

        var allocationService = createAllocationService(
            Settings.builder()
                .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey(), 1)
                .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING.getKey(), 1)
                .build()
        );

        var reroutedState = allocationService.reroute(clusterState, "test", ActionListener.noop());

        for (ShardRouting relocatingShard : RoutingNodesHelper.shardsWithState(reroutedState.getRoutingNodes(), RELOCATING)) {
            assertThat(
                "new allocation should not result in indexes with 2 shards per node",
                getTargetShardPerNodeCount(reroutedState.getRoutingTable().index(relocatingShard.index())).containsValue(2),
                equalTo(false)
            );
        }
    }

    public void testGetIndexDiskUsageInBytes() {
        {
            final var indexDiskUsageInBytes = getIndexDiskUsageInBytes(
                ClusterInfo.EMPTY,
                IndexMetadata.builder("index").settings(indexSettings(IndexVersion.current(), 1, 0)).build()
            );

            // When no information is available we just return 0
            assertThat(indexDiskUsageInBytes, is(equalTo(0L)));
        }

        {
            final var shardSize = ByteSizeValue.ofGb(50).getBytes();

            final Map<String, Long> shardSizes = new HashMap<>();
            shardSizes.put("[index][0][p]", shardSize);
            shardSizes.put("[index][0][r]", shardSize - randomLongBetween(0, 10240));

            final var indexDiskUsageInBytes = getIndexDiskUsageInBytes(
                randomBoolean() ? ClusterInfo.EMPTY : createClusterInfo(shardSizes),
                IndexMetadata.builder("index")
                    .settings(indexSettings(IndexVersion.current(), 1, 1))
                    .shardSizeInBytesForecast(shardSize)
                    .build()
            );

            // We only use the clusterInfo as a fallback
            assertThat(indexDiskUsageInBytes, is(equalTo(shardSize * 2)));
        }

        {
            final var shardSize = ByteSizeValue.ofGb(50).getBytes();

            final Map<String, Long> shardSizes = new HashMap<>();
            shardSizes.put("[index][0][p]", shardSize);
            shardSizes.put("[index][0][r]", shardSize - randomLongBetween(0, 10240));

            final var indexDiskUsageInBytes = getIndexDiskUsageInBytes(
                createClusterInfo(shardSizes),
                IndexMetadata.builder("index").settings(indexSettings(IndexVersion.current(), 1, 1)).build()
            );

            // Fallback to clusterInfo when no forecast is available
            assertThat(indexDiskUsageInBytes, is(equalTo(shardSizes.values().stream().mapToLong(size -> size).sum())));
        }

        {
            // Only 2 of 4 shards sizes are available, therefore an average is calculated
            // in order to compute the total index size
            final Map<String, Long> shardSizes = new HashMap<>();
            shardSizes.put("[index][0][p]", randomLongBetween(1024, 10240));
            shardSizes.put("[index][0][r]", randomLongBetween(1024, 10240));
            shardSizes.put("[index][1][p]", randomLongBetween(1024, 10240));
            shardSizes.put("[index][1][r]", randomLongBetween(1024, 10240));

            final var averageShardSize = shardSizes.values().stream().mapToLong(size -> size).sum() / shardSizes.size();

            final var indexMetadata = IndexMetadata.builder("index").settings(indexSettings(IndexVersion.current(), 4, 1)).build();

            final var indexDiskUsageInBytes = getIndexDiskUsageInBytes(createClusterInfo(shardSizes), indexMetadata);

            final var numberOfCopies = indexMetadata.getNumberOfShards() * (1 + indexMetadata.getNumberOfReplicas());
            assertThat(indexDiskUsageInBytes, is(equalTo(averageShardSize * numberOfCopies)));
        }

        {
            var forecastedShardSize = randomLongBetween(1024, 10240);
            var observedShardSize = randomLongBetween(1024, 10240);

            final var indexMetadata = IndexMetadata.builder("index")
                .settings(indexSettings(IndexVersion.current(), 1, 0))
                .shardSizeInBytesForecast(forecastedShardSize)
                .build();

            final var indexDiskUsageInBytes = getIndexDiskUsageInBytes(
                createClusterInfo(Map.of("[index][0][p]", observedShardSize)),
                indexMetadata
            );

            // should pick the max shard size among forecast and cluster info
            assertThat(indexDiskUsageInBytes, equalTo(Math.max(forecastedShardSize, observedShardSize)));
        }

        {
            final var indexMetadata = IndexMetadata.builder("index")
                .settings(indexSettings(IndexVersion.current(), 1, 0).put(SETTING_IGNORE_DISK_WATERMARKS.getKey(), true))
                .build();

            final var indexDiskUsageInBytes = getIndexDiskUsageInBytes(
                createClusterInfo(Map.of("[index][0][p]", randomLongBetween(1024, 10240))),
                indexMetadata
            );

            // partially cached indices should not be balanced by disk usage
            assertThat(indexDiskUsageInBytes, equalTo(0L));
        }
    }

    public void testThresholdLimit() {
        final var badValue = (float) randomDoubleBetween(0.0, Math.nextDown(1.0f), true);
        expectThrows(
            IllegalArgumentException.class,
            () -> new BalancerSettings(Settings.builder().put(BalancedShardsAllocator.THRESHOLD_SETTING.getKey(), badValue).build())
        );

        final var goodValue = (float) randomDoubleBetween(1.0, 10.0, true);
        assertEquals(
            goodValue,
            new BalancerSettings(Settings.builder().put(BalancedShardsAllocator.THRESHOLD_SETTING.getKey(), goodValue).build())
                .getThreshold(),
            0.0f
        );
    }

    public void testShardSizeDiscrepancyWithinIndex() {
        var discoveryNodesBuilder = DiscoveryNodes.builder();
        for (int node = 0; node < 3; node++) {
            discoveryNodesBuilder.add(newNode("node-" + node));
        }

        var metadataBuilder = Metadata.builder();
        var routingTableBuilder = RoutingTable.builder();

        addIndex(metadataBuilder, routingTableBuilder, "testindex", Map.of("node-0", 1, "node-1", 1));

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(discoveryNodesBuilder)
            .metadata(metadataBuilder)
            .routingTable(routingTableBuilder)
            .build();

        var index = clusterState.routingTable().index("testindex").getIndex();

        // Even if the two shards in this index vary massively in size, we must compute the balancing threshold to be high enough that
        // we don't make pointless movements. 500GiB of difference is enough to demonstrate the bug.

        var allocationService = createAllocationService(
            Settings.EMPTY,
            () -> ClusterInfo.builder()
                .shardSizes(
                    Map.of(
                        shardIdentifierFromRouting(new ShardId(index, 0), true),
                        0L,
                        shardIdentifierFromRouting(new ShardId(index, 1), true),
                        ByteSizeUnit.GB.toBytes(500)
                    )
                )
                .build()
        );

        assertSame(clusterState, reroute(allocationService, clusterState));
    }

    public void testPartitionedClusterWithSeparateWeights() {
        var allocationService = new MockAllocationService(
            prefixAllocationDeciders(),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(
                BalancerSettings.DEFAULT,
                TEST_WRITE_LOAD_FORECASTER,
                PrefixBalancingWeightsFactory.withDefaultThreshold(
                    Map.of("shardsOnly", new WeightFunction(1, 0, 0, 0), "weightsOnly", new WeightFunction(0, 0, 1, 0))
                ),
                BalancedShardsAllocatorMetrics.NOOP
            ),
            EmptyClusterInfoService.INSTANCE,
            SNAPSHOT_INFO_SERVICE_WITH_NO_SHARD_SIZES,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
        );

        var clusterState = applyStartedShardsUntilNoChange(
            createStateWithIndices(
                List.of("shardsOnly-1", "shardsOnly-2", "weightsOnly-1", "weightsOnly-2"),
                shardId -> prefix(shardId.getIndexName()) + "-1",
                anIndex("weightsOnly-heavy-index").indexWriteLoadForecast(8.0),
                anIndex("weightsOnly-light-index-1").indexWriteLoadForecast(1.0),
                anIndex("weightsOnly-light-index-2").indexWriteLoadForecast(2.0),
                anIndex("weightsOnly-light-index-3").indexWriteLoadForecast(3.0),
                anIndex("weightsOnly-zero-write-load-index").indexWriteLoadForecast(0.0),
                anIndex("weightsOnly-no-write-load-index"),
                anIndex("shardsOnly-heavy-index").indexWriteLoadForecast(8.0),
                anIndex("shardsOnly-light-index-1").indexWriteLoadForecast(1.0),
                anIndex("shardsOnly-light-index-2").indexWriteLoadForecast(2.0),
                anIndex("shardsOnly-light-index-3").indexWriteLoadForecast(3.0),
                anIndex("shardsOnly-zero-write-load-index").indexWriteLoadForecast(0.0),
                anIndex("shardsOnly-no-write-load-index")
            ),
            allocationService
        );

        Map<String, Set<String>> shardsPerNode = getShardsPerNode(clusterState);
        Map<String, Set<String>> shardBalancedPartition = shardsPerNode.entrySet()
            .stream()
            .filter(e -> e.getKey().startsWith("shardsOnly"))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Map<String, Set<String>> weightBalancedPartition = shardsPerNode.entrySet()
            .stream()
            .filter(e -> e.getKey().startsWith("weightsOnly"))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

        // The partition that balances on weights only is skewed
        assertThat(
            weightBalancedPartition.values(),
            containsInAnyOrder(
                Set.of("weightsOnly-heavy-index"),
                Set.of(
                    "weightsOnly-light-index-1",
                    "weightsOnly-light-index-2",
                    "weightsOnly-light-index-3",
                    "weightsOnly-zero-write-load-index",
                    "weightsOnly-no-write-load-index"
                )
            )
        );

        // The partition that balances on shard count only has an even distribution of shards
        assertThat(shardBalancedPartition.get("shardsOnly-1"), hasSize(3));
        assertThat(shardBalancedPartition.get("shardsOnly-2"), hasSize(3));
    }

    public void testPartitionedClusterWithSeparateThresholds() {
        final var allocationService = new MockAllocationService(
            prefixAllocationDeciders(),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(
                BalancerSettings.DEFAULT,
                TEST_WRITE_LOAD_FORECASTER,
                new PrefixBalancingWeightsFactory(
                    Map.of(
                        "1_threshold",
                        new PrefixBalancingWeightsFactory.WeightFunctionAndThreshold(new WeightFunction(1, 0, 0, 0), 1),
                        "100_threshold",
                        new PrefixBalancingWeightsFactory.WeightFunctionAndThreshold(new WeightFunction(1, 0, 0, 0), 100)
                    )
                ),
                BalancedShardsAllocatorMetrics.NOOP
            ),
            EmptyClusterInfoService.INSTANCE,
            SNAPSHOT_INFO_SERVICE_WITH_NO_SHARD_SIZES,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
        );

        // Make shard count even to simplify assertions
        final int numberOfShards = randomIntBetween(20, 100) * 2;
        final var clusterState = applyStartedShardsUntilNoChange(
            createStateWithIndices(
                List.of("1_threshold-node_1", "1_threshold-node_2", "100_threshold-node_1", "100_threshold-node_2"),
                shardId -> prefix(shardId.getIndexName()) + "-node_1",
                true,
                IntStream.range(0, numberOfShards)
                    .boxed()
                    .flatMap(i -> Stream.of(anIndex("1_threshold-index_" + i), anIndex("100_threshold-index_" + i)))
                    .toList()
                    .toArray(IndexMetadata.Builder[]::new)
            ),
            allocationService
        );

        final var shardsPerNode = getShardsPerNode(clusterState);

        // The partition with threshold 100 remains skewed
        assertThat(
            shardsPerNode.get("100_threshold-node_1").size() - shardsPerNode.get("100_threshold-node_2").size(),
            equalTo(Math.min(numberOfShards, 100))
        );

        // The partition with threshold 1 has an even distribution of shards
        assertThat(shardsPerNode.get("1_threshold-node_1").size(), equalTo(numberOfShards / 2));
        assertThat(shardsPerNode.get("1_threshold-node_2").size(), equalTo(numberOfShards / 2));
    }

    public void testSkipDiskUsageComputation() {
        final var modelNodesRef = new AtomicReference<BalancedShardsAllocator.ModelNode[]>();
        final var balancerRef = new AtomicReference<BalancedShardsAllocator.Balancer>();
        // Intentionally configure disk weight factor to be non-zero so that the test would fail if disk usage is not ignored
        final var weightFunction = new WeightFunction(1, 1, 1, 1);
        final var allocator = new BalancedShardsAllocator(
            BalancerSettings.DEFAULT,
            TEST_WRITE_LOAD_FORECASTER,
            () -> new BalancingWeights() {
                @Override
                public WeightFunction weightFunctionForShard(ShardRouting shard) {
                    return weightFunction;
                }

                @Override
                public WeightFunction weightFunctionForNode(RoutingNode node) {
                    return weightFunction;
                }

                @Override
                public NodeSorters createNodeSorters(
                    BalancedShardsAllocator.ModelNode[] modelNodes,
                    BalancedShardsAllocator.Balancer balancer
                ) {
                    modelNodesRef.set(modelNodes);
                    balancerRef.set(balancer);
                    final BalancedShardsAllocator.NodeSorter nodeSorter = new BalancedShardsAllocator.NodeSorter(
                        modelNodes,
                        weightFunction,
                        balancer,
                        BalancerSettings.DEFAULT.getThreshold()
                    );
                    return new NodeSorters() {
                        @Override
                        public BalancedShardsAllocator.NodeSorter sorterForShard(ShardRouting shard) {
                            return nodeSorter;
                        }

                        @Override
                        public Iterator<BalancedShardsAllocator.NodeSorter> iterator() {
                            return Iterators.single(nodeSorter);
                        }
                    };
                }

                @Override
                public boolean diskUsageIgnored() {
                    return true; // This makes the computation ignore disk usage
                }
            },
            BalancedShardsAllocatorMetrics.NOOP
        );

        final String indexName = randomIdentifier();
        final var clusterState = createStateWithIndices(anIndex(indexName).shardSizeInBytesForecast(ByteSizeValue.ofGb(8).getBytes()));
        final var index = clusterState.metadata().getProject(ProjectId.DEFAULT).index(indexName);

        // A cluster info with shard sizes
        final var clusterInfo = ClusterInfo.builder()
            .shardSizes(Map.of(shardIdentifierFromRouting(new ShardId(index.getIndex(), 0), true), ByteSizeValue.ofGb(8).getBytes()))
            .build();
        allocator.allocate(
            TestRoutingAllocationFactory.forClusterState(clusterState).clusterInfo(clusterInfo).build().mutableCloneForSimulation()
        );

        final var modelNodes = modelNodesRef.get();
        assertNotNull(modelNodes);
        final var balancer = balancerRef.get();
        assertNotNull(balancer);

        assertThat(balancer.avgDiskUsageInBytesPerNode(), equalTo(0.0));
        Arrays.stream(modelNodes).forEach(modelNode -> assertThat(modelNode.diskUsageInBytes(), equalTo(0.0)));
    }

    /**
     * Leaves shards in flight, and stops the allocator once it has made a change, because a simulation that does not start shards must see
     * a change before it decides on another.
     */
    static final AllocationProgressStrategy STOPS_AFTER_FIRST_CHANGE = new AllocationProgressStrategy() {
        @Override
        public boolean shouldBreak() {
            // only asked once the allocator has made a change
            return true;
        }
    };

    /**
     * An allocator that stops at its first change, as it does when a simulation does not start the shards it initializes, so that each
     * call makes at most one assignment, move or rebalance.
     */
    static ShardsAllocator stoppingAfterFirstChange(ShardsAllocator delegate) {
        return new ShardsAllocator() {
            @Override
            public void allocate(RoutingAllocation allocation) {
                allocation.setAllocationProgressStrategy(STOPS_AFTER_FIRST_CHANGE);
                delegate.allocate(allocation);
            }

            @Override
            public ShardAllocationDecision explainShardAllocation(ShardRouting shard, RoutingAllocation allocation) {
                return delegate.explainShardAllocation(shard, allocation);
            }
        };
    }

    public void testReturnEarlyOnShardAssignmentChanges() {
        var shardWriteLoads = new HashMap<ShardId, Double>();
        var allocationService = new MockAllocationService(
            prefixAllocationDeciders(),
            new TestGatewayAllocator(),
            stoppingAfterFirstChange(new BalancedShardsAllocator(BalancerSettings.DEFAULT, TEST_WRITE_LOAD_FORECASTER)),
            () -> ClusterInfo.builder().shardWriteLoads(shardWriteLoads).build(),
            SNAPSHOT_INFO_SERVICE_WITH_NO_SHARD_SIZES,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
        );

        final var nodeNames = List.of("large-1", "large-2", "small-1");
        DiscoveryNodes.Builder discoveryNodesBuilder = DiscoveryNodes.builder();
        for (String nodeName : nodeNames) {
            discoveryNodesBuilder.add(newNode(nodeName));
        }
        final var projectMetadataBuilder = ProjectMetadata.builder(ProjectId.DEFAULT);
        final var routingTableBuilder = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);

        // An index with 2 unassigned primary shards, no replica
        final IndexMetadata unassignedPrimary = anIndex("large-unassigned-primary", indexSettings(IndexVersion.current(), 2, 0)).build();
        projectMetadataBuilder.put(unassignedPrimary, false);
        routingTableBuilder.addAsNew(unassignedPrimary);

        // An index with 1 started primary and 1 unassigned replica
        final IndexMetadata unassignedReplica = anIndex("large-unassigned-replica", indexSettings(IndexVersion.current(), 1, 1))
            .putInSyncAllocationIds(0, Set.of(UUIDs.randomBase64UUID()))
            .build();
        projectMetadataBuilder.put(unassignedReplica, false);
        routingTableBuilder.add(
            IndexRoutingTable.builder(unassignedReplica.getIndex())
                .addShard(
                    shardRoutingBuilder(unassignedReplica.getIndex().getName(), 0, "large-1", true, ShardRoutingState.STARTED)
                        .withAllocationId(AllocationId.newInitializing(unassignedReplica.inSyncAllocationIds(0).iterator().next()))
                        .build()
                )
                .addShard(shardRoutingBuilder(unassignedReplica.getIndex().getName(), 0, null, false, ShardRoutingState.UNASSIGNED).build())
        );

        // A started index with undesired allocation (cannot remain)
        final IndexMetadata undesiredAllocation = anIndex("large-undesired-allocation", indexSettings(IndexVersion.current(), 1, 0))
            .putInSyncAllocationIds(0, Set.of(UUIDs.randomBase64UUID()))
            .build();
        projectMetadataBuilder.put(undesiredAllocation, false);
        routingTableBuilder.add(
            IndexRoutingTable.builder(undesiredAllocation.getIndex())
                .addShard(
                    shardRoutingBuilder(undesiredAllocation.getIndex().getName(), 0, "small-1", true, ShardRoutingState.STARTED)
                        .withAllocationId(AllocationId.newInitializing(undesiredAllocation.inSyncAllocationIds(0).iterator().next()))
                        .build()
                )
        );

        // A started index with a non-preferred allocation (low write load)
        final double notPreferredLowerWriteLoad = randomDoubleBetween(0.0, 5.0, true);
        final IndexMetadata notPreferredAllocation = anIndex("large-not-preferred-allocation", indexSettings(IndexVersion.current(), 1, 0))
            .putInSyncAllocationIds(0, Set.of(UUIDs.randomBase64UUID()))
            .build();
        projectMetadataBuilder.put(notPreferredAllocation, false);
        routingTableBuilder.add(
            IndexRoutingTable.builder(notPreferredAllocation.getIndex())
                .addShard(
                    shardRoutingBuilder(notPreferredAllocation.getIndex().getName(), 0, "large-1", true, ShardRoutingState.STARTED)
                        .withAllocationId(AllocationId.newInitializing(notPreferredAllocation.inSyncAllocationIds(0).iterator().next()))
                        .build()
                )
        );
        shardWriteLoads.put(new ShardId(notPreferredAllocation.getIndex(), 0), notPreferredLowerWriteLoad);

        // A started index with a non-preferred allocation (max write load)
        final double notPreferredMaxWriteLoad = randomDoubleBetween(notPreferredLowerWriteLoad, 15.0, true);
        final IndexMetadata notPreferredAllocationMaxWriteLoad = anIndex(
            "large-not-preferred-allocation-max-write-load",
            indexSettings(IndexVersion.current(), 1, 0)
        ).putInSyncAllocationIds(0, Set.of(UUIDs.randomBase64UUID())).build();
        projectMetadataBuilder.put(notPreferredAllocationMaxWriteLoad, false);
        routingTableBuilder.add(
            IndexRoutingTable.builder(notPreferredAllocationMaxWriteLoad.getIndex())
                .addShard(
                    shardRoutingBuilder(
                        notPreferredAllocationMaxWriteLoad.getIndex().getName(),
                        0,
                        "large-1",
                        true,
                        ShardRoutingState.STARTED
                    ).withAllocationId(
                        AllocationId.newInitializing(notPreferredAllocationMaxWriteLoad.inSyncAllocationIds(0).iterator().next())
                    ).build()
                )
        );
        shardWriteLoads.put(new ShardId(notPreferredAllocationMaxWriteLoad.getIndex(), 0), notPreferredMaxWriteLoad);

        // Indices with unbalanced weight of write loads
        final var numWriteLoadIndices = between(3, 5);
        for (int i = 0; i < numWriteLoadIndices; i++) {
            final IndexMetadata writeLoadIndex = anIndex("large-write-load-" + i, indexSettings(IndexVersion.current(), 1, 0))
                .putInSyncAllocationIds(0, Set.of(UUIDs.randomBase64UUID()))
                .indexWriteLoadForecast(100.0)
                .build();
            projectMetadataBuilder.put(writeLoadIndex, false);
            routingTableBuilder.add(
                IndexRoutingTable.builder(writeLoadIndex.getIndex())
                    .addShard(
                        shardRoutingBuilder(writeLoadIndex.getIndex().getName(), 0, "large-1", true, ShardRoutingState.STARTED)
                            .withAllocationId(AllocationId.newInitializing(writeLoadIndex.inSyncAllocationIds(0).iterator().next()))
                            .build()
                    )
            );
        }

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(discoveryNodesBuilder)
            .putProjectMetadata(projectMetadataBuilder)
            .putRoutingTable(ProjectId.DEFAULT, routingTableBuilder.build())
            .build();

        // First reroute
        clusterState = startInitializingShardsAndReroute(allocationService, clusterState);
        {
            // Unassigned primary and replica shards are assigned
            final RoutingTable routingTable = clusterState.routingTable(ProjectId.DEFAULT);
            for (int shardId = 0; shardId < 2; shardId++) {
                final var shard = routingTable.shardRoutingTable(unassignedPrimary.getIndex().getName(), shardId).primaryShard();
                assertTrue("unexpected shard state: " + shard, shard.initializing());
            }
            final var replicaShard = routingTable.shardRoutingTable(unassignedReplica.getIndex().getName(), 0).replicaShards().getFirst();
            assertTrue("unexpected shard state: " + replicaShard, replicaShard.initializing());

            // Undesired allocation is not moved because allocate call returns early
            final var undesiredShard = routingTable.shardRoutingTable(undesiredAllocation.getIndex().getName(), 0).primaryShard();
            assertTrue("unexpected shard state: " + undesiredShard, undesiredShard.started());

            // Not-preferred shard is not moved because allocate call returns early
            final var notPreferredShard = routingTable.shardRoutingTable(notPreferredAllocation.getIndex().getName(), 0).primaryShard();
            assertFalse("unexpected shard state: " + notPreferredShard, notPreferredShard.relocating());

            // Not-preferred (max-write-load) shard is not moved because allocate call returns early
            final var notPreferredAllocationMaxWriteLoadShard = routingTable.shardRoutingTable(
                notPreferredAllocationMaxWriteLoad.getIndex().getName(),
                0
            ).primaryShard();
            assertFalse(
                "unexpected shard state: " + notPreferredAllocationMaxWriteLoadShard,
                notPreferredAllocationMaxWriteLoadShard.relocating()
            );

            // Also no rebalancing for indices with unbalanced write loads due to returning early
            for (int i = 0; i < numWriteLoadIndices; i++) {
                final var writeLoadShard = routingTable.shardRoutingTable("large-write-load-" + i, 0).primaryShard();
                assertTrue("unexpected shard state: " + writeLoadShard, writeLoadShard.started());
            }
        }

        // Second reroute
        clusterState = startInitializingShardsAndReroute(allocationService, clusterState);
        {
            // Undesired allocation is now relocating
            final RoutingTable routingTable = clusterState.routingTable(ProjectId.DEFAULT);
            final var undesiredShard = routingTable.shardRoutingTable(undesiredAllocation.getIndex().getName(), 0).primaryShard();
            assertTrue("unexpected shard state: " + undesiredShard, undesiredShard.relocating());

            // Not-preferred shard is not moved because allocate call returns early
            final var notPreferredShard = routingTable.shardRoutingTable(notPreferredAllocation.getIndex().getName(), 0).primaryShard();
            assertFalse("unexpected shard state: " + notPreferredShard, notPreferredShard.relocating());

            // Not-preferred (max-write-load) shard is not moved because allocate call returns early
            final var notPreferredAllocationMaxWriteLoadShard = routingTable.shardRoutingTable(
                notPreferredAllocationMaxWriteLoad.getIndex().getName(),
                0
            ).primaryShard();
            assertFalse(
                "unexpected shard state: " + notPreferredAllocationMaxWriteLoadShard,
                notPreferredAllocationMaxWriteLoadShard.relocating()
            );

            // Still no rebalancing for indices with unbalanced write loads due to returning early
            for (int i = 0; i < numWriteLoadIndices; i++) {
                final var writeLoadShard = routingTable.shardRoutingTable("large-write-load-" + i, 0).primaryShard();
                assertTrue("unexpected shard state: " + writeLoadShard, writeLoadShard.started());
            }
        }

        // Third reroute
        clusterState = startInitializingShardsAndReroute(allocationService, clusterState);
        {
            // Not-preferred allocation is now relocating
            final RoutingTable routingTable = clusterState.routingTable(ProjectId.DEFAULT);
            final var notPreferredShard = routingTable.shardRoutingTable(notPreferredAllocation.getIndex().getName(), 0).primaryShard();
            assertTrue("unexpected shard state: " + notPreferredShard, notPreferredShard.relocating());

            // Not-preferred (max-write-load) shard is not moved because allocate call returns early
            final var notPreferredAllocationMaxWriteLoadShard = routingTable.shardRoutingTable(
                notPreferredAllocationMaxWriteLoad.getIndex().getName(),
                0
            ).primaryShard();
            assertFalse(
                "unexpected shard state: " + notPreferredAllocationMaxWriteLoadShard,
                notPreferredAllocationMaxWriteLoadShard.relocating()
            );

            // Still no rebalancing for indices with unbalanced write loads due to returning early
            for (int i = 0; i < numWriteLoadIndices; i++) {
                final var writeLoadShard = routingTable.shardRoutingTable("large-write-load-" + i, 0).primaryShard();
                assertTrue("unexpected shard state: " + writeLoadShard, writeLoadShard.started());
            }
        }

        // Fourth reroute
        clusterState = startInitializingShardsAndReroute(allocationService, clusterState);
        {
            // Not-preferred (max-write-load) allocation is now relocating
            final RoutingTable routingTable = clusterState.routingTable(ProjectId.DEFAULT);
            final var notPreferredShard = routingTable.shardRoutingTable(notPreferredAllocationMaxWriteLoad.getIndex().getName(), 0)
                .primaryShard();
            assertTrue("unexpected shard state: " + notPreferredShard, notPreferredShard.relocating());

            // Still no rebalancing for indices with unbalanced write loads due to returning early
            for (int i = 0; i < numWriteLoadIndices; i++) {
                final var writeLoadShard = routingTable.shardRoutingTable("large-write-load-" + i, 0).primaryShard();
                assertTrue("unexpected shard state: " + writeLoadShard, writeLoadShard.started());
            }
        }

        // Fifth reroute
        clusterState = startInitializingShardsAndReroute(allocationService, clusterState);
        {
            // Rebalance should happen for one and only one of the indices with unbalanced write loads due to returning early
            final RoutingTable routingTable = clusterState.routingTable(ProjectId.DEFAULT);
            final List<ShardRouting> relocatingShards = IntStream.range(0, numWriteLoadIndices)
                .mapToObj(i -> routingTable.shardRoutingTable("large-write-load-" + i, 0).primaryShard())
                .filter(ShardRouting::relocating)
                .toList();
            assertThat(relocatingShards, hasSize(1));
        }

        // Ensure allocate to the balancer eventually stop after sufficient iterations
        applyStartedShardsUntilNoChange(clusterState, allocationService);
    }

    @TestLogging(
        value = "org.elasticsearch.cluster.routing.allocation.allocator.BalancedShardsAllocator.not_preferred:DEBUG",
        reason = "debug logging for test"
    )
    public void testNotPreferredMovementIsLoggedAtDebugLevel() {
        final var clusterState = ClusterStateCreationUtils.state(randomIdentifier(), 3, 3);
        final var balancedShardsAllocator = new BalancedShardsAllocator(
            BalancerSettings.DEFAULT,
            TEST_WRITE_LOAD_FORECASTER,
            new GlobalBalancingWeightsFactory(BalancerSettings.DEFAULT),
            BalancedShardsAllocatorMetrics.NOOP
        );

        final var allocation = TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new AllocationDecider() {
            @Override
            public Decision canRemain(
                IndexMetadata indexMetadata,
                ShardRouting shardRouting,
                RoutingNode node,
                RoutingAllocation allocation
            ) {
                return allocation.decision(Decision.NOT_PREFERRED, "test_decider", "Always NOT_PREFERRED");
            }
        }).mutable();

        final var notPreferredLoggerName = BalancedShardsAllocator.class.getName() + ".not_preferred";
        MockLog.assertThatLogger(
            () -> balancedShardsAllocator.allocate(allocation),
            notPreferredLoggerName,
            new MockLog.SeenEventExpectation(
                "moved a NOT_PREFERRED allocation",
                notPreferredLoggerName,
                Level.DEBUG,
                "Moving shard [*] from [*] to [*]; current assignment is NOT_PREFERRED: [NOT_PREFERRED(Always NOT_PREFERRED)]"
            )
        );
    }

    public void testAssigmentPreferenceForUnassignedShards() {
        final var notPreferredDecider = new AllocationDecider() {
            @Override
            public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                final var nodeId = node.node().getId();
                if (nodeId.startsWith("not-preferred")) {
                    return Decision.NOT_PREFERRED;
                } else if (nodeId.startsWith("yes")) {
                    return Decision.YES;
                } else if (nodeId.startsWith("no")) {
                    return Decision.NO;
                } else if (nodeId.startsWith("throttle")) {
                    return Decision.THROTTLE;
                } else {
                    throw new AssertionError("unexpected node name: " + node.node().getName());
                }
            }
        };

        final var allocationDeciders = new AllocationDeciders(List.of(notPreferredDecider));
        final var balancingWeightsFactory = new NodeNameDrivenBalancingWeightsFactory();

        // No allocation when NO
        assertUnassigned(allocationDeciders, balancingWeightsFactory, shuffledList("no"));
        // No allocation when THROTTLE
        assertUnassigned(allocationDeciders, balancingWeightsFactory, shuffledList("throttle"));
        // NOT_PREFERRED when no other choice
        assertAssignedTo(allocationDeciders, balancingWeightsFactory, "not-preferred", shuffledList("not-preferred"));
        // NOT_PREFERRED over NO
        assertAssignedTo(allocationDeciders, balancingWeightsFactory, "not-preferred", shuffledList("not-preferred", "no"));
        // THROTTLE (No allocation) over NOT_PREFERRED/NO
        assertUnassigned(allocationDeciders, balancingWeightsFactory, shuffledList("throttle", "not-preferred", "no"));
        // THROTTLE (No allocation) over NOT_PREFERRED
        assertUnassigned(allocationDeciders, balancingWeightsFactory, shuffledList("throttle", "not-preferred"));
        // YES over THROTTLE/NO/NOT_PREFERRED
        assertAssignedTo(allocationDeciders, balancingWeightsFactory, "yes", shuffledList("not-preferred", "yes", "throttle", "no"));
        assertAssignedTo(allocationDeciders, balancingWeightsFactory, "yes-high", shuffledList("not-preferred-low", "yes-high"));
        // prioritize YES/THROTTLE by weight
        assertUnassigned(allocationDeciders, balancingWeightsFactory, shuffledList("throttle-low", "yes-high", "yes"));
        assertAssignedTo(allocationDeciders, balancingWeightsFactory, "yes-low", shuffledList("yes-low", "throttle", "throttle-high"));
        // prioritize YES over THROTTLE when weights equal
        assertAssignedTo(allocationDeciders, balancingWeightsFactory, "yes-low", shuffledList("yes-low", "throttle-low"));
        // prioritize YES by weight
        assertAssignedTo(allocationDeciders, balancingWeightsFactory, "yes-low", shuffledList("yes-low", "yes", "yes-high"));
        // prioritize NOT_PREFERRED by weight
        assertAssignedTo(
            allocationDeciders,
            balancingWeightsFactory,
            "not-preferred-low",
            shuffledList("not-preferred-low", "not-preferred", "not-preferred-high")
        );
    }

    @TestLogging(
        value = "org.elasticsearch.cluster.routing.allocation.allocator.BalancedShardsAllocator.not_preferred:DEBUG",
        reason = "this bug only manifests with not preferred logger turned on"
    )
    public void testBugWhenNotPreferredAndYesDecisionsArePresent() {
        final var notPreferredDecider = new AllocationDecider() {
            @Override
            public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                final var nodeId = node.node().getId();
                if (nodeId.startsWith("not-preferred")) {
                    return Decision.NOT_PREFERRED;
                } else if (nodeId.startsWith("yes")) {
                    return Decision.YES;
                } else {
                    throw new AssertionError("unexpected node name: " + node.node().getName());
                }
            }

            @Override
            public Decision canRemain(
                IndexMetadata indexMetadata,
                ShardRouting shardRouting,
                RoutingNode node,
                RoutingAllocation allocation
            ) {
                return canAllocate(shardRouting, node, allocation);
            }
        };

        final var allNodeIds = List.of("not-preferred-low", "yes", "not-preferred-two-high", "not-preferred-one-high");
        final var discoveryNodesBuilder = DiscoveryNodes.builder();
        for (String nodeName : allNodeIds) {
            discoveryNodesBuilder.add(newNode(nodeName));
        }
        final var projectMetadataBuilder = ProjectMetadata.builder(ProjectId.DEFAULT);
        final var routingTableBuilder = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);

        final var indexMetadata = anIndex("index", indexSettings(IndexVersion.current(), 1, 0)).build();
        projectMetadataBuilder.put(indexMetadata, false);
        Index index = indexMetadata.getIndex();
        routingTableBuilder.add(
            IndexRoutingTable.builder(index)
                .addShard(
                    TestShardRouting.newShardRouting(new ShardId(index, 0), "not-preferred-one-high", true, ShardRoutingState.STARTED)
                )
        );

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(discoveryNodesBuilder)
            .putProjectMetadata(projectMetadataBuilder)
            .putRoutingTable(ProjectId.DEFAULT, routingTableBuilder.build())
            .build();

        RoutingAllocation allocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .allocationDeciders(notPreferredDecider)
            .mutable();

        // This would throw an assertion error when the bug was present
        new BalancedShardsAllocator(
            BalancerSettings.DEFAULT,
            WriteLoadForecaster.DEFAULT,
            new NodeNameDrivenBalancingWeightsFactory(),
            BalancedShardsAllocatorMetrics.NOOP
        ).allocate(allocation);

        // We should have relocated the shard to the YES node
        assertThat(allocation.routingNodes().getRelocatingShardCount(), equalTo(1));
    }

    /**
     * Verifies that when a node has canRemain:NO shards, those with YES targets are moved before those with only NOT_PREFERRED targets.
     * Shards with only NOT_PREFERRED targets are deferred and re-evaluated after YES moves complete.
     * <p>
     * Runs in two randomly chosen configurations:
     * <ul>
     *   <li>Partial drain: moving the YES shards reduces load enough that the deferred shard can remain — no NOT_PREFERRED move needed</li>
     *   <li>Full drain: the node must be fully evacuated, so the deferred shards are eventually moved to a NOT_PREFERRED target</li>
     * </ul>
     */
    public void testCanRemainNoShardsWithOnlyNotPreferredTargetsAreDeferredUntilAfterYesMoves() {
        final String sourceNode = randomIdentifier("source");
        final String yesTargetNode = randomIdentifier("yes-target");
        final String notPreferredTargetNode = randomIdentifier("not-preferred-target");

        // drainCompletely=false: canRemain:NO while startedCount > `nonPreferredShardCount` (moving `shardCount` shards resolves pressure)
        // drainCompletely=true: canRemain:NO while startedCount > 0 (source must be fully evacuated)
        final boolean drainCompletely = randomBoolean();
        final int preferredShardCount = 5;
        final int nonPreferredShardCount = 100;

        final var decider = new AllocationDecider() {
            @Override
            public Decision canRemain(
                IndexMetadata indexMetadata,
                ShardRouting shardRouting,
                RoutingNode node,
                RoutingAllocation allocation
            ) {
                if (node.nodeId().equals(sourceNode) == false) {
                    return Decision.YES;
                }
                final var sourceRoutingNode = allocation.routingNodes().node(sourceNode);
                final long startedCount = StreamSupport.stream(sourceRoutingNode.spliterator(), false)
                    .filter(ShardRouting::started)
                    .count();
                return startedCount > (drainCompletely ? 0 : nonPreferredShardCount) ? Decision.NO : Decision.YES;
            }

            @Override
            public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                if (node.nodeId().equals(sourceNode)) {
                    return Decision.NO;
                }
                if (shardRouting.index().getName().startsWith("preferred-")) {
                    return node.nodeId().equals(yesTargetNode) ? Decision.YES : Decision.NOT_PREFERRED;
                }
                return Decision.NOT_PREFERRED;
            }
        };

        final var allocationService = new MockAllocationService(
            new AllocationDeciders(List.of(decider)),
            new TestGatewayAllocator(),
            stoppingAfterFirstChange(new BalancedShardsAllocator(BalancerSettings.DEFAULT, TEST_WRITE_LOAD_FORECASTER)),
            EmptyClusterInfoService.INSTANCE,
            SNAPSHOT_INFO_SERVICE_WITH_NO_SHARD_SIZES,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
        );

        // Simulate a node under pressure, all shards on `source` return canRemain: NO, 100 shards
        // return canAllocate: NOT_PREFERRED and 5 shards returns canAllocate: YES.
        // We can't control the order the BalancedShardsAllocator considers shards for movement
        // but with 105 shards the chance of it picking the 5 preferred shards first from the 105
        // on the node is 1 in 96,560,646, assuming iteration orders are random.
        final var preferredIndices = IntStream.range(0, preferredShardCount).mapToObj(i -> randomIdentifier("preferred-" + i + "-"));
        final var nonPreferredIndices = IntStream.range(0, nonPreferredShardCount)
            .mapToObj(i -> randomIdentifier("non_preferred-" + i + "-"));
        var clusterState = generateClusterStateForSingleShardIndices(
            Stream.concat(preferredIndices, nonPreferredIndices).toList(),
            sourceNode,
            yesTargetNode,
            notPreferredTargetNode
        );

        // The preferred shards should be moved to the `yesTargetNode` first
        for (int i = 0; i < preferredShardCount; i++) {
            clusterState = startInitializingShardsAndReroute(allocationService, clusterState);
        }
        // The last shard moved will need to be started
        clusterState = startInitializingShards(allocationService, clusterState);
        {
            final var routingNodes = clusterState.getRoutingNodes();
            final var shardsOnYesTargetNode = routingNodes.node(yesTargetNode).shardsWithState(ShardRoutingState.STARTED).toList();
            // The `preferredShardCount` preferred shards should have moved to `yesTargetNode`
            assertThat(shardsOnYesTargetNode.size(), equalTo(preferredShardCount));
            assertThat(shardsOnYesTargetNode.stream().map(ShardRouting::getIndexName).toList(), everyItem(startsWith("preferred-")));
            // No shards should have moved to `notPreferredTargetNode`
            assertThat(routingNodes.node(notPreferredTargetNode).shardsWithState(ShardRoutingState.STARTED).count(), equalTo(0L));
        }

        // Only then are the non-preferred shards moved
        clusterState = applyStartedShardsUntilNoChange(clusterState, allocationService);
        {
            final var routingNodes = clusterState.getRoutingNodes();
            final var shardsOnYesTargetNode = routingNodes.node(yesTargetNode).shardsWithState(ShardRoutingState.STARTED).toList();
            final var shardsOnNotPreferredTargetNode = routingNodes.node(notPreferredTargetNode)
                .shardsWithState(ShardRoutingState.STARTED)
                .toList();
            final var shardsOnSourceNode = routingNodes.node(sourceNode).shardsWithState(ShardRoutingState.STARTED).toList();
            if (drainCompletely) {
                // All shards should have moved to `yesTargetNode` or `notPreferredTargetNode`
                assertThat(
                    shardsOnYesTargetNode.size() + shardsOnNotPreferredTargetNode.size(),
                    equalTo(preferredShardCount + nonPreferredShardCount)
                );
                // Only non_preferred shards have moved to the notPreferredTargetNode (they are NOT_PREFERRED anywhere)
                assertThat(
                    shardsOnNotPreferredTargetNode.stream().map(ShardRouting::getIndexName).toList(),
                    everyItem(startsWith("non_preferred-"))
                );
                // No shards remain on `source`
                assertThat(shardsOnSourceNode.size(), equalTo(0));
            } else {
                // The preferred shards remain on `yesTargetNode`
                assertThat(shardsOnYesTargetNode.size(), equalTo(preferredShardCount));
                assertThat(shardsOnYesTargetNode.stream().map(ShardRouting::getIndexName).toList(), everyItem(startsWith("preferred-")));
                // The non-preferred shards remain on `source`
                assertThat(shardsOnSourceNode.size(), equalTo(nonPreferredShardCount));
                assertThat(shardsOnSourceNode.stream().map(ShardRouting::getIndexName).toList(), everyItem(startsWith("non_preferred-")));
            }
        }
    }

    /**
     * A rebalance that is throttled only changes the weight model, so after a move that the simulation did apply, the allocator must not
     * start another pass because of it: the next pass would find the model and the routing table disagree about where the shards are.
     */
    public void testThrottledRebalanceAfterAnAppliedMoveEndsThePasses() {
        final var indices = new ArrayList<String>();
        indices.add("drain-me");
        for (int i = between(6, 12); i > 0; i--) {
            indices.add(randomIdentifier("other-"));
        }
        final var clusterState = generateClusterStateForSingleShardIndices(indices, "source", "target", "other-target");
        final var rebalanceDecisions = new AtomicInteger();
        final var allocation = TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new AllocationDecider() {
            @Override
            public Decision canRemain(IndexMetadata indexMetadata, ShardRouting shard, RoutingNode node, RoutingAllocation allocation) {
                // one shard has to leave the source node, which is the only move the simulation applies
                return shard.getIndexName().equals("drain-me") && node.nodeId().equals("source") ? Decision.NO : Decision.YES;
            }

            @Override
            public Decision canRebalance(ShardRouting shard, RoutingAllocation allocation) {
                // far more decisions than a pass makes, so that passes that never end are noticed
                assertThat(rebalanceDecisions.incrementAndGet(), lessThan(10_000));
                return Decision.THROTTLE;
            }
        }).build().mutableCloneForSimulation();
        final var movesApplied = new AtomicInteger();
        allocation.setAllocationProgressStrategy(startingShardsInline(allocation, movesApplied));

        new BalancedShardsAllocator(BalancerSettings.DEFAULT, TEST_WRITE_LOAD_FORECASTER).allocate(allocation);

        assertThat(movesApplied.get(), equalTo(1));
        assertThat(allocation.routingNodes().getRelocatingShardCount(), equalTo(0));
        // the throttled rebalances moved nothing
        assertThat(allocation.routingNodes().node("source").numberOfOwningShards(), equalTo(indices.size() - 1));
        assertThat(rebalanceDecisions.get(), greaterThan(0));
    }

    /**
     * A rebalance that is throttled as the first change of a call only changes the weight model, so the allocator ends there: nothing was
     * applied for another pass to build on.
     */
    public void testThrottledRebalanceAsTheFirstChangeEndsThePasses() {
        final var indices = new ArrayList<String>();
        for (int i = between(6, 12); i > 0; i--) {
            indices.add(randomIdentifier("other-"));
        }
        final var clusterState = generateClusterStateForSingleShardIndices(indices, "source", "target", "other-target");
        final var rebalanceDecisions = new AtomicInteger();
        final var allocation = TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new AllocationDecider() {
            @Override
            public Decision canRebalance(ShardRouting shard, RoutingAllocation allocation) {
                // far more decisions than a pass makes, so that passes that never end are noticed
                assertThat(rebalanceDecisions.incrementAndGet(), lessThan(10_000));
                return Decision.THROTTLE;
            }
        }).build().mutableCloneForSimulation();
        final var movesApplied = new AtomicInteger();
        allocation.setAllocationProgressStrategy(startingShardsInline(allocation, movesApplied));

        new BalancedShardsAllocator(BalancerSettings.DEFAULT, TEST_WRITE_LOAD_FORECASTER).allocate(allocation);

        assertThat(movesApplied.get(), equalTo(0));
        assertThat(allocation.routingNodes().getRelocatingShardCount(), equalTo(0));
        assertThat(allocation.routingNodes().node("source").numberOfOwningShards(), equalTo(indices.size()));
        assertThat(rebalanceDecisions.get(), greaterThan(0));
    }

    /**
     * A rebalance that is throttled only changes the weight model, so when one comes before a rebalance that the simulation applies,
     * the allocator must not start another pass on the same model, which no longer matches the routing table.
     */
    public void testThrottledRebalanceBeforeAnAppliedRebalanceEndsThePasses() {
        final var indices = new ArrayList<String>();
        for (int i = between(6, 12); i > 0; i--) {
            indices.add(randomIdentifier("other-"));
        }
        final var clusterState = generateClusterStateForSingleShardIndices(indices, "source", "target", "other-target");
        final var firstRebalanceThrottled = new AtomicBoolean(true);
        final var allocation = TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new AllocationDecider() {
            @Override
            public Decision canRebalance(ShardRouting shard, RoutingAllocation allocation) {
                return firstRebalanceThrottled.getAndSet(false) ? Decision.THROTTLE : Decision.YES;
            }
        }).build().mutableCloneForSimulation();
        final var movesApplied = new AtomicInteger();
        allocation.setAllocationProgressStrategy(startingShardsInline(allocation, movesApplied));

        new BalancedShardsAllocator(BalancerSettings.DEFAULT, TEST_WRITE_LOAD_FORECASTER).allocate(allocation);

        // the throttled rebalance was decided, and the one that followed it is the only change made
        assertFalse(firstRebalanceThrottled.get());
        assertThat(movesApplied.get(), equalTo(1));
        assertThat(allocation.routingNodes().getRelocatingShardCount(), equalTo(0));
    }

    /**
     * A strategy that says to stop, as when newer input has arrived, must not stop the allocator before it has made a change: a call that
     * changes nothing is taken by the desired balance computation to have converged.
     */
    public void testBreakIsNotHonouredBeforeTheFirstChange() {
        final var indices = new ArrayList<String>();
        for (int i = between(6, 12); i > 0; i--) {
            indices.add(randomIdentifier("other-"));
        }
        final var clusterState = generateClusterStateForSingleShardIndices(indices, "source", "target", "other-target");
        final var allocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .allocationDeciders(new AllocationDecider() {})
            .build()
            .mutableCloneForSimulation();
        final var movesApplied = new AtomicInteger();
        final var startingInline = startingShardsInline(allocation, movesApplied);
        allocation.setAllocationProgressStrategy(new AllocationProgressStrategy() {
            @Override
            public ShardRouting shardInitialized(ShardRouting initializingShard) {
                return startingInline.shardInitialized(initializingShard);
            }

            @Override
            public boolean shouldBreak() {
                // newer input is already waiting
                return true;
            }
        });

        new BalancedShardsAllocator(BalancerSettings.DEFAULT, TEST_WRITE_LOAD_FORECASTER).allocate(allocation);

        // the rebalance that is needed is made, and the break is honoured once it has been
        assertThat(movesApplied.get(), equalTo(1));
    }

    private static AllocationProgressStrategy startingShardsInline(RoutingAllocation allocation, AtomicInteger movesApplied) {
        return new AllocationProgressStrategy() {
            @Override
            public ShardRouting shardInitialized(ShardRouting initializingShard) {
                movesApplied.incrementAndGet();
                return allocation.routingNodes().startShard(initializingShard, allocation.changes(), 0L);
            }
        };
    }

    private ClusterState generateClusterStateForSingleShardIndices(
        Collection<String> indexNames,
        String sourceNode,
        String yesTargetNode,
        String notPreferredTargetNode
    ) {
        final var projectMetadataBuilder = ProjectMetadata.builder(ProjectId.DEFAULT);
        final var indexMetadatas = new HashMap<String, IndexMetadata>(indexNames.size());
        for (String indexName : indexNames) {
            final var metadata = anIndex(indexName).putInSyncAllocationIds(0, Set.of(UUIDs.randomBase64UUID())).build();
            indexMetadatas.put(indexName, metadata);
            projectMetadataBuilder.put(metadata, false);
        }

        // Put all the shards on the `source` node
        final var routingTableBuilder = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);
        for (var indexName : indexNames) {
            final var metadata = indexMetadatas.get(indexName);
            routingTableBuilder.add(
                IndexRoutingTable.builder(metadata.getIndex())
                    .addShard(
                        shardRoutingBuilder(indexName, 0, sourceNode, true, ShardRoutingState.STARTED).withAllocationId(
                            AllocationId.newInitializing(metadata.inSyncAllocationIds(0).iterator().next())
                        ).build()
                    )
            );
        }
        final var discoveryNodesBuilder = DiscoveryNodes.builder();
        for (var nodeName : shuffledList(sourceNode, yesTargetNode, notPreferredTargetNode)) {
            discoveryNodesBuilder.add(newNode(nodeName));
        }

        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(discoveryNodesBuilder)
            .putProjectMetadata(projectMetadataBuilder)
            .putRoutingTable(ProjectId.DEFAULT, routingTableBuilder.build())
            .build();
    }

    private void assertUnassigned(
        AllocationDeciders allocationDeciders,
        BalancingWeightsFactory balancingWeightsFactory,
        List<String> allNodeIds
    ) {
        assertAssignedTo(allocationDeciders, balancingWeightsFactory, null, allNodeIds);
    }

    private void assertAssignedTo(
        AllocationDeciders allocationDeciders,
        BalancingWeightsFactory balancingWeightsFactory,
        @Nullable String expectedNodeId,
        List<String> allNodeIds
    ) {
        final var discoveryNodesBuilder = DiscoveryNodes.builder();
        for (String nodeName : allNodeIds) {
            discoveryNodesBuilder.add(newNode(nodeName));
        }
        final var projectMetadataBuilder = ProjectMetadata.builder(ProjectId.DEFAULT);
        final var routingTableBuilder = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);

        final var indexMetadata = anIndex("index", indexSettings(IndexVersion.current(), 1, 0)).build();
        projectMetadataBuilder.put(indexMetadata, false);
        routingTableBuilder.addAsNew(indexMetadata);

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(discoveryNodesBuilder)
            .putProjectMetadata(projectMetadataBuilder)
            .putRoutingTable(ProjectId.DEFAULT, routingTableBuilder.build())
            .build();

        clusterState = runAssignment(allocationDeciders, balancingWeightsFactory, clusterState);

        final RoutingTable routingTable = clusterState.routingTable(ProjectId.DEFAULT);
        final ShardRouting primaryShard = routingTable.shardRoutingTable(indexMetadata.getIndex().getName(), 0).primaryShard();
        assertThat(primaryShard.currentNodeId(), equalTo(expectedNodeId));
    }

    private ClusterState runAssignment(
        AllocationDeciders allocationDeciders,
        BalancingWeightsFactory balancingWeightsFactory,
        ClusterState clusterState
    ) {
        final var routingAllocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .allocationDeciders(allocationDeciders)
            .mutable();

        // Debug mode should not change the outcome
        routingAllocation.setDebugMode(randomFrom(RoutingAllocation.DebugMode.values()));

        final var balancedShardsAllocator = new BalancedShardsAllocator(
            BalancerSettings.DEFAULT,
            TEST_WRITE_LOAD_FORECASTER,
            balancingWeightsFactory,
            BalancedShardsAllocatorMetrics.NOOP
        );
        balancedShardsAllocator.allocate(routingAllocation);
        return ClusterState.builder(clusterState)
            .routingTable(clusterState.globalRoutingTable().rebuild(routingAllocation.routingNodes(), clusterState.metadata()))
            .build();
    }

    /**
     * Returns specific values for {@link WeightFunction#calculateNodeWeightWithIndex} depending on the
     * suffix of the node name.
     */
    private static class NodeNameDrivenBalancingWeightsFactory implements BalancingWeightsFactory {

        private static class NodeNameDrivenWeightFunction extends WeightFunction {

            NodeNameDrivenWeightFunction() {
                super(1.0f, 1.0f, 1.0f, 1.0f);
            }

            @Override
            public float calculateNodeWeightWithIndex(
                BalancedShardsAllocator.Balancer balancer,
                BalancedShardsAllocator.ModelNode node,
                BalancedShardsAllocator.ProjectIndex index
            ) {
                final var nodeId = node.getNodeId();
                if (nodeId.endsWith("-high")) {
                    return 10.0f;
                } else if (nodeId.endsWith("-low")) {
                    return 0.0f;
                } else {
                    return 5.0f;
                }
            }
        }

        private static class NodeNameDrivenBalancingWeights implements BalancingWeights {

            private final NodeNameDrivenWeightFunction weightFunction = new NodeNameDrivenWeightFunction();

            @Override
            public WeightFunction weightFunctionForShard(ShardRouting shard) {
                return weightFunction;
            }

            @Override
            public WeightFunction weightFunctionForNode(RoutingNode node) {
                return weightFunction;
            }

            @Override
            public NodeSorters createNodeSorters(
                BalancedShardsAllocator.ModelNode[] modelNodes,
                BalancedShardsAllocator.Balancer balancer
            ) {
                final var nodeSorter = new BalancedShardsAllocator.NodeSorter(modelNodes, weightFunction, balancer, 1);
                return new NodeSorters() {
                    @Override
                    public BalancedShardsAllocator.NodeSorter sorterForShard(ShardRouting shard) {
                        return nodeSorter;
                    }

                    @Override
                    public Iterator<BalancedShardsAllocator.NodeSorter> iterator() {
                        return List.of(nodeSorter).iterator();
                    }
                };
            }

            @Override
            public boolean diskUsageIgnored() {
                return true;
            }
        }

        @Override
        public BalancingWeights create() {
            return new NodeNameDrivenBalancingWeights();
        }
    }

    private Map<String, Integer> getTargetShardPerNodeCount(IndexRoutingTable indexRoutingTable) {
        var counts = new HashMap<String, Integer>();
        for (int shardId = 0; shardId < indexRoutingTable.size(); shardId++) {
            var shard = indexRoutingTable.shard(shardId).primaryShard();
            counts.compute(
                shard.relocating() ? shard.relocatingNodeId() : shard.currentNodeId(),
                (nodeId, count) -> count != null ? count + 1 : 1
            );
        }
        return counts;
    }

    private RoutingAllocation createRoutingAllocation(ClusterState clusterState) {
        return TestRoutingAllocationFactory.forClusterState(clusterState).mutable();
    }

    private static ClusterInfo createClusterInfo(Map<String, Long> indexSizes) {
        return ClusterInfo.builder().shardSizes(indexSizes).build();
    }

    /**
     * Builds a cluster state with nodes {@code node-1} and {@code node-2} and the given single-shard indices.
     * Every shard is either left unassigned or started on {@code node-1}, chosen at random for the whole cluster.
     */
    private static ClusterState createStateWithIndices(IndexMetadata.Builder... indexMetadataBuilders) {
        return createStateWithIndices(List.of("node-1", "node-2"), shardId -> "node-1", indexMetadataBuilders);
    }

    private static IndexMetadata.Builder anIndex(String name) {
        return anIndex(name, indexSettings(IndexVersion.current(), 1, 0));
    }

    private static IndexMetadata.Builder anIndex(String name, Settings.Builder settings) {
        return IndexMetadata.builder(name).settings(settings);
    }

    private void addIndex(
        Metadata.Builder metadataBuilder,
        RoutingTable.Builder routingTableBuilder,
        String name,
        Map<String, Integer> assignments
    ) {
        var numberOfShards = assignments.entrySet().stream().mapToInt(Map.Entry::getValue).sum();
        var inSyncIds = randomList(numberOfShards, numberOfShards, () -> UUIDs.randomBase64UUID(random()));
        var indexMetadataBuilder = IndexMetadata.builder(name).settings(indexSettings(IndexVersion.current(), numberOfShards, 0));

        for (int shardId = 0; shardId < numberOfShards; shardId++) {
            indexMetadataBuilder.putInSyncAllocationIds(shardId, Set.of(inSyncIds.get(shardId)));
        }
        metadataBuilder.put(indexMetadataBuilder);

        var indexId = metadataBuilder.get(name).getIndex();
        var indexRoutingTableBuilder = IndexRoutingTable.builder(indexId);

        int shardId = 0;
        for (var assignment : assignments.entrySet()) {
            for (int i = 0; i < assignment.getValue(); i++) {
                indexRoutingTableBuilder.addShard(
                    shardRoutingBuilder(new ShardId(indexId, shardId), assignment.getKey(), true, ShardRoutingState.STARTED)
                        .withAllocationId(AllocationId.newInitializing(inSyncIds.get(shardId)))
                        .build()
                );
                shardId++;
            }
        }
        routingTableBuilder.add(indexRoutingTableBuilder);
    }

    /**
     * A {@link BalancingWeightsFactory} that assumes the cluster is partitioned by the prefix
     * of the node and shard names before the `-`.
     */
    static class PrefixBalancingWeightsFactory implements BalancingWeightsFactory {

        private final Map<String, WeightFunctionAndThreshold> prefixWeightsAndThresholds;

        record WeightFunctionAndThreshold(WeightFunction weightFunction, float threshold) {}

        PrefixBalancingWeightsFactory(Map<String, WeightFunctionAndThreshold> prefixWeightsAndThresholds) {
            this.prefixWeightsAndThresholds = prefixWeightsAndThresholds;
        }

        public static PrefixBalancingWeightsFactory withDefaultThreshold(Map<String, WeightFunction> weightFunctions) {
            return new PrefixBalancingWeightsFactory(
                Maps.transformValues(weightFunctions, weightFunction -> new WeightFunctionAndThreshold(weightFunction, 1))
            );
        }

        @Override
        public BalancingWeights create() {
            return new PrefixBalancingWeights();
        }

        class PrefixBalancingWeights implements BalancingWeights {

            @Override
            public WeightFunction weightFunctionForShard(ShardRouting shard) {
                return prefixWeightsAndThresholds.get(prefix(shard.getIndexName())).weightFunction();
            }

            @Override
            public WeightFunction weightFunctionForNode(RoutingNode node) {
                return prefixWeightsAndThresholds.get(prefix(node.node().getId())).weightFunction();
            }

            @Override
            public NodeSorters createNodeSorters(
                BalancedShardsAllocator.ModelNode[] modelNodes,
                BalancedShardsAllocator.Balancer balancer
            ) {
                final HashMap<String, BalancedShardsAllocator.NodeSorter> prefixNodeSorters = new HashMap<>();
                for (var entry : prefixWeightsAndThresholds.entrySet()) {
                    prefixNodeSorters.put(
                        entry.getKey(),
                        new BalancedShardsAllocator.NodeSorter(
                            Arrays.stream(modelNodes)
                                .filter(node -> prefix(node.getRoutingNode().node().getId()).equals(entry.getKey()))
                                .toArray(BalancedShardsAllocator.ModelNode[]::new),
                            entry.getValue().weightFunction(),
                            balancer,
                            entry.getValue().threshold()
                        )
                    );
                }
                return new NodeSorters() {

                    @Override
                    public Iterator<BalancedShardsAllocator.NodeSorter> iterator() {
                        return prefixNodeSorters.values().iterator();
                    }

                    @Override
                    public BalancedShardsAllocator.NodeSorter sorterForShard(ShardRouting shard) {
                        return prefixNodeSorters.get(prefix(shard.getIndexName()));
                    }
                };
            }

            @Override
            public boolean diskUsageIgnored() {
                return true;
            }
        }
    }

    public void testCanRemainNoMovesWithoutLabelAreCountedAsMissing() {
        final var clusterState = ClusterStateCreationUtils.state(randomIdentifier(), 2, 1);
        final var sourceNodeId = startedShardSourceNodeName(clusterState);
        final var attributes = allocateAndGetCanRemainMetricAttributes(
            TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new NoLabelCanRemainDecider()).mutable()
        );
        assertThat(attributes, hasEntry("es_can_remain_decision", "NO"));
        assertThat(attributes, hasEntry("es_can_remain_decider", "missing"));
        assertThat(attributes, hasEntry("es_can_allocate_decision", "YES"));
        assertThat(attributes, hasEntry("es_can_allocate_decider", "omitted"));
        assertThat(attributes, hasEntry("es_shard_primary", true));
        assertThat(attributes, hasEntry("es_source_node", sourceNodeId));
        assertThat(attributes, hasEntry("es_target_node", "omitted"));
    }

    public void testCanRemainNotPreferredMovesWithoutLabelAreCountedAsMissing() {
        final var clusterState = ClusterStateCreationUtils.state(randomIdentifier(), 2, 1);
        final var sourceNodeId = startedShardSourceNodeName(clusterState);
        final var attributes = allocateAndGetCanRemainMetricAttributes(
            TestRoutingAllocationFactory.forClusterState(clusterState)
                .allocationDeciders(new NoLabelNotPreferredCanRemainDecider())
                .mutable()
        );
        assertThat(attributes, hasEntry("es_can_remain_decision", "NOT_PREFERRED"));
        assertThat(attributes, hasEntry("es_can_remain_decider", "missing"));
        assertThat(attributes, hasEntry("es_can_allocate_decision", "YES"));
        assertThat(attributes, hasEntry("es_can_allocate_decider", "omitted"));
        assertThat(attributes, hasEntry("es_shard_primary", true));
        assertThat(attributes, hasEntry("es_source_node", sourceNodeId));
        assertThat(attributes, hasEntry("es_target_node", "omitted"));
    }

    public void testCanRemainNoWithNotPreferredTargetAndMissingLabelsAreCountedAsMissing() {
        final var clusterState = ClusterStateCreationUtils.state(randomIdentifier(), 2, 1);
        final var sourceNodeId = startedShardSourceNodeName(clusterState);
        final var allNodeIds = clusterState.nodes().stream().map(DiscoveryNode::getId).map(n -> (Object) n).collect(toSet());
        final var attributes = allocateAndGetCanRemainMetricAttributes(
            TestRoutingAllocationFactory.forClusterState(clusterState)
                .allocationDeciders(new NoLabelMustMoveToNotPreferredTargetDecider())
                .mutable()
        );
        assertThat(attributes, hasEntry("es_can_remain_decision", "NO"));
        assertThat(attributes, hasEntry("es_can_remain_decider", "missing"));
        assertThat(attributes, hasEntry("es_can_allocate_decision", "NOT_PREFERRED"));
        assertThat(attributes, hasEntry("es_can_allocate_decider", "missing"));
        assertThat(attributes, hasEntry("es_shard_primary", true));
        assertThat(attributes, hasEntry("es_source_node", sourceNodeId));
        assertThat(attributes, hasEntry(equalTo("es_target_node"), allOf(is(Matchers.in(allNodeIds)), not(equalTo(sourceNodeId)))));
    }

    public void testCanRemainNotPreferredMovesAreCountedWithDeciderLabel() {
        final var clusterState = ClusterStateCreationUtils.state(randomIdentifier(), 2, 1);
        final var sourceNodeId = startedShardSourceNodeName(clusterState);
        final var attributes = allocateAndGetCanRemainMetricAttributes(
            TestRoutingAllocationFactory.forClusterState(clusterState)
                .allocationDeciders(new AlwaysNotPreferredCanRemainDecider())
                .mutable()
        );
        assertThat(attributes, hasEntry("es_can_remain_decision", "NOT_PREFERRED"));
        assertThat(attributes, hasEntry("es_can_remain_decider", "AlwaysNotPreferredCanRemainDecider"));
        assertThat(attributes, hasEntry("es_can_allocate_decision", "YES"));
        assertThat(attributes, hasEntry("es_can_allocate_decider", "omitted"));
        assertThat(attributes, hasEntry("es_shard_primary", true));
        assertThat(attributes, hasEntry("es_source_node", sourceNodeId));
        assertThat(attributes, hasEntry("es_target_node", "omitted"));
    }

    public void testCanRemainNoMovesAreCountedWithDeciderLabel() {
        final var clusterState = ClusterStateCreationUtils.state(randomIdentifier(), 2, 1);
        final var sourceNodeId = startedShardSourceNodeName(clusterState);
        final var attributes = allocateAndGetCanRemainMetricAttributes(
            TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new AlwaysNoCanRemainDecider()).mutable()
        );
        assertThat(attributes, hasEntry("es_can_remain_decision", "NO"));
        assertThat(attributes, hasEntry("es_can_remain_decider", "AlwaysNoCanRemainDecider"));
        assertThat(attributes, hasEntry("es_can_allocate_decision", "YES"));
        assertThat(attributes, hasEntry("es_can_allocate_decider", "omitted"));
        assertThat(attributes, hasEntry("es_shard_primary", true));
        assertThat(attributes, hasEntry("es_source_node", sourceNodeId));
        assertThat(attributes, hasEntry("es_target_node", "omitted"));
    }

    public void testCanRemainNoWithNotPreferredTargetIncludesTargetNodeInCounter() {
        final var clusterState = ClusterStateCreationUtils.state(randomIdentifier(), 2, 1);
        // The nodes we get don't have names, and the decider falls back to the IDs if the node has no name
        final var sourceNodeId = startedShardSourceNodeName(clusterState);
        final var allNodeIds = clusterState.nodes().stream().map(DiscoveryNode::getId).map(n -> (Object) n).collect(toSet());
        final var attributes = allocateAndGetCanRemainMetricAttributes(
            TestRoutingAllocationFactory.forClusterState(clusterState)
                .allocationDeciders(new MustMoveToNotPreferredTargetDecider())
                .mutable()
        );
        assertThat(attributes, hasEntry("es_can_remain_decision", "NO"));
        assertThat(attributes, hasEntry("es_can_remain_decider", "MustMoveToNotPreferredTargetDecider"));
        assertThat(attributes, hasEntry("es_can_allocate_decision", "NOT_PREFERRED"));
        assertThat(attributes, hasEntry("es_can_allocate_decider", "MustMoveToNotPreferredTargetDecider"));
        assertThat(attributes, hasEntry("es_shard_primary", true));
        assertThat(attributes, hasEntry("es_source_node", sourceNodeId));
        assertThat(attributes, hasEntry(equalTo("es_target_node"), allOf(is(Matchers.in(allNodeIds)), not(equalTo(sourceNodeId)))));
    }

    public void testCanRemainIgnoredShardMovesAreCountedWithIgnoredShardsDeciderLabel() {
        // When the ignored-shard short-circuit fires, canRemain returns a constant with label "ignored_shards_for_node".
        final var clusterState = ClusterStateCreationUtils.state(randomIdentifier(), 2, 1);
        final var projectId = clusterState.metadata().projects().keySet().iterator().next();
        final var startedShard = clusterState.globalRoutingTable()
            .routingTable(projectId)
            .allShards()
            .filter(ShardRouting::started)
            .findFirst()
            .orElseThrow();
        final var allocation = TestRoutingAllocationFactory.forClusterState(clusterState).mutable();
        allocation.addIgnoreShardForNode(startedShard.shardId(), startedShard.currentNodeId());
        final var attributes = allocateAndGetCanRemainMetricAttributes(allocation);
        assertThat(attributes, hasEntry("es_can_remain_decision", "NO"));
        assertThat(attributes, hasEntry("es_can_remain_decider", "ignored_shards_for_node"));
        assertThat(attributes, hasEntry("es_can_allocate_decision", "YES"));
        assertThat(attributes, hasEntry("es_can_allocate_decider", "omitted"));
        assertThat(attributes, hasEntry("es_shard_primary", true));
        assertThat(attributes, hasKey("es_source_node"));
        assertThat(attributes, hasEntry("es_target_node", "omitted"));
    }

    private static String startedShardSourceNodeName(ClusterState clusterState) {
        final var projectId = clusterState.metadata().projects().keySet().iterator().next();
        final var sourceNodeId = clusterState.globalRoutingTable()
            .routingTable(projectId)
            .allShards()
            .filter(ShardRouting::started)
            .findFirst()
            .orElseThrow()
            .currentNodeId();
        final var name = clusterState.nodes().get(sourceNodeId).getName();
        return name != null && name.isEmpty() == false ? name : sourceNodeId;
    }

    public void testNoCanRemainMetricsRecordedWhenAllShardsCanRemain() {
        final var clusterState = ClusterStateCreationUtils.state(randomIdentifier(), 2, 1);
        assertThat(allocateAndGetCanRemainMeasurements(TestRoutingAllocationFactory.forClusterState(clusterState).mutable()), empty());
    }

    public void testNoCanRemainMetricsRecordedWhenNoTargetNodeCanAcceptShard() {
        final var clusterState = ClusterStateCreationUtils.state(randomIdentifier(), 2, 1);
        final var allocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .allocationDeciders(new CannotRemainAndNoTargetDecider())
            .mutable();
        assertThat(allocateAndGetCanRemainMeasurements(allocation), empty());
        // The shard wanted to move but had nowhere to go
        assertThat(allocation.routingNodes().getRelocatingShardCount(), equalTo(0));
    }

    public void testNoCanRemainMetricsRecordedForRebalanceMoves() {
        final var discoveryNodes = DiscoveryNodes.builder().add(newNode("node-0")).add(newNode("node-1"));
        final var metadataBuilder = Metadata.builder();
        final var routingTableBuilder = RoutingTable.builder();
        // Add an index, placing all 4 shards on a single node
        addIndex(metadataBuilder, routingTableBuilder, randomIdentifier(), Map.of("node-0", 4));
        final var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(discoveryNodes)
            .metadata(metadataBuilder)
            .routingTable(routingTableBuilder)
            .build();
        final var allocation = TestRoutingAllocationFactory.forClusterState(clusterState).mutable();
        assertThat(allocateAndGetCanRemainMeasurements(allocation), empty());
        // The shards were moved to balance the cluster, not because they couldn't remain
        assertThat(allocation.routingNodes().getRelocatingShardCount(), greaterThan(0));
    }

    private Map<String, Object> allocateAndGetCanRemainMetricAttributes(RoutingAllocation allocation) {
        final var measurements = allocateAndGetCanRemainMeasurements(allocation);
        assertThat(measurements, hasSize(1));
        final var measurement = measurements.getFirst();
        assertThat(measurement.getLong(), is(1L));
        return measurement.attributes();
    }

    private List<Measurement> allocateAndGetCanRemainMeasurements(RoutingAllocation allocation) {
        final var meterRegistry = new RecordingMeterRegistry();
        new BalancedShardsAllocator(
            BalancerSettings.DEFAULT,
            TEST_WRITE_LOAD_FORECASTER,
            new GlobalBalancingWeightsFactory(BalancerSettings.DEFAULT),
            new BalancedShardsAllocatorMetrics(meterRegistry)
        ).allocate(allocation);
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, BalancedShardsAllocatorMetrics.CANNOT_REMAIN_MOVE_METRIC);
    }

    /** canRemain is NO everywhere and no node can accept the shard, so no move is possible. */
    private static class CannotRemainAndNoTargetDecider extends AllocationDecider {
        @Override
        public Decision canRemain(IndexMetadata indexMetadata, ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return Decision.NO;
        }

        @Override
        public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return Decision.NO;
        }
    }

    /**
     * Allocation deciders that trigger movements based on specific index names
     *
     * @see MoveNotPreferredOnceDecider
     * @see PrefixAllocationDecider
     */
    private static AllocationDeciders prefixAllocationDeciders() {
        return new AllocationDeciders(
            List.of(
                new PrefixAllocationDecider(),
                new MoveNotPreferredOnceDecider(),
                new SameShardAllocationDecider(ClusterSettings.createBuiltInClusterSettings())
            )
        );
    }

    /**
     * Allocation decider that only allow shards to be allocated to nodes whose names share the same prefix
     * as the index they're from
     */
    private static class PrefixAllocationDecider extends AllocationDecider {
        @Override
        public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return nodePrefixMatchesIndexPrefix(shardRouting, node);
        }

        @Override
        public Decision canRemain(IndexMetadata indexMetadata, ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return nodePrefixMatchesIndexPrefix(shardRouting, node);
        }

        private Decision nodePrefixMatchesIndexPrefix(ShardRouting shardRouting, RoutingNode node) {
            var indexPrefix = prefix(shardRouting.index().getName());
            var nodePrefix = prefix(node.node().getId());
            return nodePrefix.equals(indexPrefix) ? Decision.YES : Decision.NO;
        }
    }

    /**
     * Returns {@link Decision#NOT_PREFERRED} from {@link #canRemain(IndexMetadata, ShardRouting, RoutingNode, RoutingAllocation)} for
     * any shard with 'not-preferred' in the index name. Once the shard has been moved to a different node, {@link Decision#YES} is
     * returned.
     */
    private static class MoveNotPreferredOnceDecider extends AllocationDecider {

        private Map<ShardId, String> originalNodes = new HashMap<>();

        @Override
        public Decision canRemain(IndexMetadata indexMetadata, ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            if (shardRouting.currentNodeId() == null) {
                return Decision.YES;
            }
            if (shardRouting.index().getName().contains("not-preferred") == false) {
                return Decision.YES;
            }
            if (originalNodes.containsKey(shardRouting.shardId()) == false) {
                // Remember where we first saw it
                originalNodes.put(shardRouting.shardId(), shardRouting.currentNodeId());
            }
            return shardRouting.currentNodeId().equals(originalNodes.get(shardRouting.shardId())) ? Decision.NOT_PREFERRED : Decision.YES;
        }
    }

    private static String prefix(String value) {
        assert value != null && value.contains("-") : "Invalid name passed: " + value;
        return value.substring(0, value.indexOf("-"));
    }

    private static class AlwaysNotPreferredCanRemainDecider extends AllocationDecider {
        static final String NAME = "AlwaysNotPreferredCanRemainDecider";
        private static final Decision NOT_PREFERRED_DECISION = Decision.single(Decision.Type.NOT_PREFERRED, NAME, null);

        @Override
        public Decision canRemain(IndexMetadata indexMetadata, ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return NOT_PREFERRED_DECISION;
        }
    }

    private static class AlwaysNoCanRemainDecider extends AllocationDecider {
        static final String NAME = "AlwaysNoCanRemainDecider";
        private static final Decision NO_DECISION = Decision.single(Decision.Type.NO, NAME, null);

        @Override
        public Decision canRemain(IndexMetadata indexMetadata, ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return NO_DECISION;
        }
    }

    /** canRemain always returns NO without a label. */
    private static class NoLabelCanRemainDecider extends AllocationDecider {
        @Override
        public Decision canRemain(IndexMetadata indexMetadata, ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return Decision.NO;
        }
    }

    /** canRemain always returns NOT_PREFERRED without a label. */
    private static class NoLabelNotPreferredCanRemainDecider extends AllocationDecider {
        @Override
        public Decision canRemain(IndexMetadata indexMetadata, ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return Decision.NOT_PREFERRED;
        }
    }

    /** Forces canRemain=NO (no label) and allows only NOT_PREFERRED canAllocate targets
     * (no label; NO on the source to prevent bounce-back). */
    private static class NoLabelMustMoveToNotPreferredTargetDecider extends AllocationDecider {
        @Override
        public Decision canRemain(IndexMetadata indexMetadata, ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return Decision.NO;
        }

        @Override
        public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return node.nodeId().equals(shardRouting.currentNodeId()) ? Decision.NO : Decision.NOT_PREFERRED;
        }
    }

    /** Forces canRemain=NO and allows only NOT_PREFERRED canAllocate targets (NO on the source to prevent bounce-back). */
    private static class MustMoveToNotPreferredTargetDecider extends AllocationDecider {
        static final String NAME = "MustMoveToNotPreferredTargetDecider";
        private static final Decision NO_DECISION = Decision.single(Decision.Type.NO, NAME, null);
        private static final Decision NOT_PREFERRED_DECISION = Decision.single(Decision.Type.NOT_PREFERRED, NAME, null);

        @Override
        public Decision canRemain(IndexMetadata indexMetadata, ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return NO_DECISION;
        }

        @Override
        public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
            return node.nodeId().equals(shardRouting.currentNodeId()) ? NO_DECISION : NOT_PREFERRED_DECISION;
        }
    }
}
