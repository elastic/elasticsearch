/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.cluster;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LayeredMap;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.AbstractChunkedSerializingTestCase;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.threadpool.ThreadPool;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class ClusterInfoTests extends AbstractWireSerializingTestCase<ClusterInfo> {

    public void testShardHeapUsageIsDefaultedForMissingShards() {
        ShardAndIndexHeapUsage defaultHeapUsage = randomShardAndIndexHeapUsage();
        ClusterInfo clusterInfo = ClusterInfo.builder()
            .estimatedShardHeapUsages(Map.of())
            .defaultShardHeapUsageForShardsWithoutMetrics(defaultHeapUsage)
            .build();

        assertThat(
            clusterInfo.getEstimatedShardHeapUsage(new ShardId(new Index(randomIndexName(), "_na_"), randomNonNegativeInt())),
            equalTo(defaultHeapUsage)
        );
    }

    public void testIndexHeapUsageUsesLargestReportedEstimate() throws Exception {
        final Index index = new Index("index", "uuid");
        final Index otherIndex = new Index("index", "other-uuid");
        final var clusterInfo = ClusterInfo.builder()
            .estimatedShardHeapUsages(
                Map.of(
                    new ShardId(index, 0),
                    new ShardAndIndexHeapUsage(10, 100, 0),
                    new ShardId(index, 1),
                    new ShardAndIndexHeapUsage(20, 200, 0),
                    new ShardId(otherIndex, 0),
                    new ShardAndIndexHeapUsage(30, 300, 0)
                )
            )
            .defaultShardHeapUsageForShardsWithoutMetrics(new ShardAndIndexHeapUsage(40, 50, 0))
            .build();

        assertThat(clusterInfo.getEstimatedIndexHeapUsage(index), equalTo(200L));
        assertThat(clusterInfo.getEstimatedIndexHeapUsage(otherIndex), equalTo(300L));
        assertThat(clusterInfo.getEstimatedIndexHeapUsage(new Index("unknown", "uuid")), equalTo(50L));
        // Keep the individual shard estimates intact while using the conservative index overhead for allocation.
        assertThat(clusterInfo.getEstimatedShardHeapUsage(new ShardId(index, 0)).indexHeapUsageBytes(), equalTo(100L));

        final var copy = copyInstance(clusterInfo, TransportVersion.current());
        assertThat(copy.getEstimatedIndexHeapUsage(index), equalTo(200L));
        assertThat(copy.getEstimatedIndexHeapUsage(otherIndex), equalTo(300L));
        assertThat(copy.getEstimatedIndexHeapUsage(new Index("unknown", "uuid")), equalTo(50L));
    }

    public void testIndexHeapUsageReflectsUpdatedShardEstimates() {
        final ShardId shardId = new ShardId("index", "uuid", 0);
        final var clusterInfo = ClusterInfo.builder()
            .estimatedShardHeapUsages(Map.of(shardId, new ShardAndIndexHeapUsage(10, 100, 0)))
            .build();
        final var unchanged = clusterInfo.toBuilder().build();
        assertThat(unchanged.getEstimatedIndexHeapUsage(shardId.getIndex()), equalTo(100L));

        final var updated = unchanged.toBuilder().estimatedShardHeapUsages(Map.of(shardId, new ShardAndIndexHeapUsage(10, 200, 0))).build();
        assertThat(updated.getEstimatedIndexHeapUsage(shardId.getIndex()), equalTo(200L));
        assertThat(clusterInfo.getEstimatedIndexHeapUsage(shardId.getIndex()), equalTo(100L));
    }

    @SuppressForbidden(reason = "reflectively compares every field, including private ones, to verify toBuilder() copies them all")
    public void testToBuilderCopiesAllFields() throws IllegalAccessException {
        final var clusterInfo = randomClusterInfo();
        final var copy = clusterInfo.toBuilder().build();
        assertThat(copy, equalTo(clusterInfo));
        // Compare every field reflectively (including those derived and excluded from equals), so a newly added field that
        // toBuilder() fails to copy is caught. This relies on randomClusterInfo() populating every field.
        for (Field field : ClusterInfo.class.getDeclaredFields()) {
            if (Modifier.isStatic(field.getModifiers()) == false) {
                field.setAccessible(true);
                assertThat(field.getName(), field.get(copy), equalTo(field.get(clusterInfo)));
            }
        }
    }

    public void testToBuilderRecomputesNodeIdsWhenDataPathReplaced() {
        final var shardId = randomShardId();
        final var original = ClusterInfo.builder().dataPath(Map.of(new ClusterInfo.NodeAndShard("node-1", shardId), "/data")).build();

        final var updated = original.toBuilder().dataPath(Map.of(new ClusterInfo.NodeAndShard("node-2", shardId), "/data")).build();

        assertThat(original.toBuilder().build().getNodeIdsForShard(shardId), equalTo(Set.of("node-1")));
        assertThat(updated.getNodeIdsForShard(shardId), equalTo(Set.of("node-2")));
    }

    public void testToBuilderRecomputesIndexHeapUsagesWhenDefaultReplaced() {
        final var index = new Index("index", "uuid");
        final var original = ClusterInfo.builder()
            .defaultShardHeapUsageForShardsWithoutMetrics(new ShardAndIndexHeapUsage(0, 50, 0))
            .build();

        final var updated = original.toBuilder().defaultShardHeapUsageForShardsWithoutMetrics(new ShardAndIndexHeapUsage(0, 70, 0)).build();

        assertThat(original.toBuilder().build().getEstimatedIndexHeapUsage(index), equalTo(50L));
        assertThat(updated.getEstimatedIndexHeapUsage(index), equalTo(70L));
    }

    public void testShardSizesAreCopiedUnlessLayered() {
        final var layered = LayeredMap.of(Map.of("a", 1L)).with("b", 2L);
        assertThat(ClusterInfo.builder().shardSizes(layered).build().shardSizes, sameInstance(layered));

        final var plain = new HashMap<>(layered);
        final var copied = ClusterInfo.builder().shardSizes(plain).build().shardSizes;
        assertThat(copied, not(sameInstance(plain)));
        assertThat(copied, equalTo(plain));
    }

    public void testCacheUsageFieldsAreTransportVersionGated() throws Exception {
        final var shardCacheRequirements = Map.of(randomShardId(), new BoostedAndUnboostedCacheRequirements(10L, 20L));
        final var nodeCacheSizeAndCommitments = Map.of(randomIdentifier(), new NodeCacheSizeAndCommitments(100L, 10L, 30L));
        final var clusterInfo = ClusterInfo.builder()
            .shardCacheRequirements(shardCacheRequirements)
            .nodeCacheSizeAndCommitments(nodeCacheSizeAndCommitments)
            .build();

        final var currentVersionCopy = copyInstance(clusterInfo, TransportVersion.current());
        assertThat(currentVersionCopy.getShardCacheRequirements(), equalTo(shardCacheRequirements));
        assertThat(currentVersionCopy.getNodeCacheSizeAndCommitments(), equalTo(nodeCacheSizeAndCommitments));

        final var preCacheUsageVersion = TransportVersionUtils.getPreviousVersion(ClusterInfo.CACHE_METADATA_IN_CLUSTER_INFO);
        final var preCacheUsageCopy = copyInstance(clusterInfo, preCacheUsageVersion);
        assertThat(preCacheUsageCopy.getShardCacheRequirements(), equalTo(Map.of()));
        assertThat(preCacheUsageCopy.getNodeCacheSizeAndCommitments(), equalTo(Map.of()));
    }

    public void testHostedShardsFieldsAreTransportVersionGated() throws Exception {
        final var clusterInfo = ClusterInfo.builder().hostedShardsPartitionSizeByNodeId(randomHostedShardsPartitionSizes()).build();

        final var currentVersionCopy = copyInstance(clusterInfo, TransportVersion.current());
        assertThat(currentVersionCopy.getHostedShardsPartitionSizeByNodeId(), equalTo(clusterInfo.getHostedShardsPartitionSizeByNodeId()));

        final var preCacheUsageVersion = TransportVersionUtils.getPreviousVersion(ClusterInfo.PARTITION_SIZES_IN_CLUSTER_INFO);
        final var preCacheUsageCopy = copyInstance(clusterInfo, preCacheUsageVersion);
        assertThat(preCacheUsageCopy.getHostedShardsPartitionSizeByNodeId(), equalTo(Map.of()));
    }

    public void testSearchLaneRequirementsAreTransportVersionGated() throws Exception {
        final var clusterInfo = ClusterInfo.builder().shardSearchLaneRequirements(randomPerShardDoubles()).build();

        final var currentVersionCopy = copyInstance(clusterInfo, TransportVersion.current());
        assertThat(currentVersionCopy.getShardSearchLaneRequirements(), equalTo(clusterInfo.getShardSearchLaneRequirements()));

        final var preLaneVersion = TransportVersionUtils.getPreviousVersion(ClusterInfo.SEARCH_LANE_REQUIREMENTS_IN_CLUSTER_INFO);
        final var preLaneCopy = copyInstance(clusterInfo, preLaneVersion);
        assertThat(preLaneCopy.getShardSearchLaneRequirements(), equalTo(Map.of()));
    }

    public void testSearchLoadMetricsAreTransportVersionGated() throws Exception {
        final var nodeAndShard = new ClusterInfo.NodeAndShard(randomIdentifier(), randomShardId());
        final var searchCopyDemands = Map.of(nodeAndShard, new SearchCopyDemand(randomDouble(), randomDouble()));
        final var nodeSearchCapacities = Map.of(
            randomIdentifier(),
            new NodeSearchCapacity(randomDoubleBetween(0.1, 64.0, true), randomDoubleBetween(0.1, 64.0, true))
        );
        final var clusterInfo = ClusterInfo.builder()
            .searchCopyDemands(searchCopyDemands)
            .nodeSearchCapacities(nodeSearchCapacities)
            .build();

        final var currentVersionCopy = copyInstance(clusterInfo, TransportVersion.current());
        assertThat(currentVersionCopy.getSearchCopyDemands(), equalTo(searchCopyDemands));
        assertThat(currentVersionCopy.getNodeSearchCapacities(), equalTo(nodeSearchCapacities));

        final var preSearchLoadMetricsVersion = TransportVersionUtils.getPreviousVersion(ClusterInfo.SEARCH_LOAD_METRICS_IN_CLUSTER_INFO);
        final var preSearchLoadMetricsCopy = copyInstance(clusterInfo, preSearchLoadMetricsVersion);
        assertThat(preSearchLoadMetricsCopy.getSearchCopyDemands(), equalTo(Map.of()));
        assertThat(preSearchLoadMetricsCopy.getNodeSearchCapacities(), equalTo(Map.of()));
    }

    public void testCoordinatorDemandsAreTransportVersionGated() throws Exception {
        final var index = new Index(randomIdentifier(), randomUUID());
        final var coordinatorDemands = Map.of(index, new SearchCopyDemand(randomDouble(), randomDouble()));
        final var clusterInfo = ClusterInfo.builder().coordinatorDemands(coordinatorDemands).build();

        final var currentVersionCopy = copyInstance(clusterInfo, TransportVersion.current());
        assertThat(currentVersionCopy.getCoordinatorDemands(), equalTo(coordinatorDemands));

        final var preCoordinatorDemandsVersion = TransportVersionUtils.getPreviousVersion(ClusterInfo.COORDINATOR_DEMANDS_IN_CLUSTER_INFO);
        final var preCoordinatorDemandsCopy = copyInstance(clusterInfo, preCoordinatorDemandsVersion);
        assertThat(preCoordinatorDemandsCopy.getCoordinatorDemands(), equalTo(Map.of()));
    }

    public void testPerShardDemandsAreTransportVersionGated() throws Exception {
        final var shardId = randomShardId();
        final var perShardDemands = Map.of(shardId, new SearchCopyDemand(randomDouble(), randomDouble()));
        final var clusterInfo = ClusterInfo.builder().perShardDemands(perShardDemands).build();

        final var currentVersionCopy = copyInstance(clusterInfo, TransportVersion.current());
        assertThat(currentVersionCopy.getPerShardDemands(), equalTo(perShardDemands));

        final var prePerShardDemandsVersion = TransportVersionUtils.getPreviousVersion(ClusterInfo.PER_SHARD_DEMANDS_IN_CLUSTER_INFO);
        final var prePerShardDemandsCopy = copyInstance(clusterInfo, prePerShardDemandsVersion);
        assertThat(prePerShardDemandsCopy.getPerShardDemands(), equalTo(Map.of()));
    }

    public void testSearchLoadsAreTransportVersionGated() throws Exception {
        final var clusterInfo = ClusterInfo.builder().shardSearchLoads(randomPerShardDoubles()).build();

        final var currentVersionCopy = copyInstance(clusterInfo, TransportVersion.current());
        assertThat(currentVersionCopy.getShardSearchLoads(), equalTo(clusterInfo.getShardSearchLoads()));

        final var preSearchLoadVersion = TransportVersionUtils.getPreviousVersion(ClusterInfo.SHARD_SEARCH_LOAD_IN_CLUSTER_INFO);
        final var preSearchLoadCopy = copyInstance(clusterInfo, preSearchLoadVersion);
        assertThat(preSearchLoadCopy.getShardSearchLoads(), equalTo(Map.of()));
    }

    /**
     * Node heap metrics survive a round trip on a transport version that supports them, and are read back empty on an older one.
     */
    public void testNodeHeapMetricsAreTransportVersionGated() throws Exception {
        final Map<String, NodeHeapMetrics> nodeHeapMetrics = randomNodeHeapUsageWithTotalOnly();
        final var clusterInfo = randomClusterInfo().toBuilder().nodeHeapMetrics(nodeHeapMetrics).build();

        final var supportedVersion = TransportVersionUtils.randomVersionSupporting(ClusterInfo.HEAP_USAGE_IN_CLUSTER_INFO);
        assertThat(copyInstance(clusterInfo, supportedVersion).getNodeHeapMetrics(), equalTo(nodeHeapMetrics));

        final var preHeapUsageVersion = TransportVersionUtils.randomVersionNotSupporting(ClusterInfo.HEAP_USAGE_IN_CLUSTER_INFO);
        assertThat(copyInstance(clusterInfo, preHeapUsageVersion).getNodeHeapMetrics(), equalTo(Map.of()));
    }

    /**
     * Thread-pool usage stats survive a round trip on a transport version that supports them, and are read back empty on an older one.
     */
    public void testNodeUsageStatsForThreadPoolsAreTransportVersionGated() throws Exception {
        final Map<String, NodeUsageStatsForThreadPools> nodeUsageStatsForThreadPools = randomNodeUsageStatsForThreadPools();
        final var clusterInfo = randomClusterInfo().toBuilder().nodeUsageStatsForThreadPools(nodeUsageStatsForThreadPools).build();

        final var supportedVersion = TransportVersionUtils.randomVersionSupporting(
            ClusterInfo.NODE_USAGE_STATS_FOR_THREAD_POOLS_IN_CLUSTER_INFO
        );
        assertThat(copyInstance(clusterInfo, supportedVersion).getNodeUsageStatsForThreadPools(), equalTo(nodeUsageStatsForThreadPools));

        final var preThreadPoolStatsVersion = TransportVersionUtils.randomVersionNotSupporting(
            ClusterInfo.NODE_USAGE_STATS_FOR_THREAD_POOLS_IN_CLUSTER_INFO
        );
        assertThat(copyInstance(clusterInfo, preThreadPoolStatsVersion).getNodeUsageStatsForThreadPools(), equalTo(Map.of()));
    }

    /**
     * Shard write loads survive a round trip on a transport version that supports them, and are read back empty on an older one.
     */
    public void testShardWriteLoadsAreTransportVersionGated() throws Exception {
        final Map<ShardId, Double> shardWriteLoads = randomPerShardDoubles();
        final var clusterInfo = randomClusterInfo().toBuilder().shardWriteLoads(shardWriteLoads).build();

        final var supportedVersion = TransportVersionUtils.randomVersionSupporting(ClusterInfo.SHARD_WRITE_LOAD_IN_CLUSTER_INFO);
        assertThat(copyInstance(clusterInfo, supportedVersion).getShardWriteLoads(), equalTo(shardWriteLoads));

        final var preWriteLoadVersion = TransportVersionUtils.randomVersionNotSupporting(ClusterInfo.SHARD_WRITE_LOAD_IN_CLUSTER_INFO);
        assertThat(copyInstance(clusterInfo, preWriteLoadVersion).getShardWriteLoads(), equalTo(Map.of()));
    }

    /**
     * The max heap size per node survives a round trip on a transport version that supports it, and is read back empty on an older one.
     */
    public void testMaxHeapSizePerNodeIsTransportVersionGated() throws Exception {
        final Map<String, ByteSizeValue> maxHeapSizePerNode = randomMaxHeapSizes();
        final var clusterInfo = randomClusterInfo().toBuilder().maxHeapSizePerNode(maxHeapSizePerNode).build();

        final var supportedVersion = TransportVersionUtils.randomVersionSupporting(ClusterInfo.MAX_HEAP_SIZE_PER_NODE_IN_CLUSTER_INFO);
        assertThat(copyInstance(clusterInfo, supportedVersion).getMaxHeapSizePerNode(), equalTo(maxHeapSizePerNode));

        final var preMaxHeapVersion = TransportVersionUtils.randomVersionNotSupporting(ClusterInfo.MAX_HEAP_SIZE_PER_NODE_IN_CLUSTER_INFO);
        assertThat(copyInstance(clusterInfo, preMaxHeapVersion).getMaxHeapSizePerNode(), equalTo(Map.of()));
    }

    /**
     * The write-load hotspotting node IDs survive a round trip on a transport version that supports them, and are read back empty
     * on an older one.
     */
    public void testNodeIdsWriteLoadHotspottingIsTransportVersionGated() throws Exception {
        final Set<String> nodeIdsWriteLoadHotspotting = randomNodeIdsWriteLoadHotspottingSet();
        final var clusterInfo = randomClusterInfo().toBuilder().nodeIdsWriteLoadHotspotting(nodeIdsWriteLoadHotspotting).build();

        final var supportedVersion = TransportVersionUtils.randomVersionSupporting(
            ClusterInfo.NODES_WRITE_LOAD_HOTSPOTTING_IN_CLUSTER_INFO
        );
        assertThat(copyInstance(clusterInfo, supportedVersion).nodeIdsWriteLoadHotspotting, equalTo(nodeIdsWriteLoadHotspotting));

        final var preHotspottingVersion = TransportVersionUtils.randomVersionNotSupporting(
            ClusterInfo.NODES_WRITE_LOAD_HOTSPOTTING_IN_CLUSTER_INFO
        );
        assertThat(copyInstance(clusterInfo, preHotspottingVersion).nodeIdsWriteLoadHotspotting, equalTo(Set.of()));
    }

    /**
     * Estimated shard heap usages survive a round trip on a transport version that supports them, and are read back empty on an older
     * one.
     */
    public void testEstimatedShardHeapUsagesAreTransportVersionGated() throws Exception {
        final Map<ShardId, ShardAndIndexHeapUsage> estimatedShardHeapUsages = randomShardHeapUsagesWithoutPostings();
        final var clusterInfo = randomClusterInfo().toBuilder().estimatedShardHeapUsages(estimatedShardHeapUsages).build();

        final var supportedVersion = TransportVersionUtils.randomVersionSupporting(ClusterInfo.SHARD_HEAP_USAGE_IN_CLUSTER_INFO);
        assertThat(copyInstance(clusterInfo, supportedVersion).getEstimatedShardHeapUsages(), equalTo(estimatedShardHeapUsages));

        final var preShardHeapVersion = TransportVersionUtils.randomVersionNotSupporting(ClusterInfo.SHARD_HEAP_USAGE_IN_CLUSTER_INFO);
        assertThat(copyInstance(clusterInfo, preShardHeapVersion).getEstimatedShardHeapUsages(), equalTo(Map.of()));
    }

    /**
     * The default heap usage for shards without metrics survives a round trip on a transport version that supports it, and is read back
     * as zero on an older one.
     */
    public void testDefaultShardHeapUsageForShardsWithoutMetricsIsTransportVersionGated() throws Exception {
        final var defaultShardHeapUsage = randomShardAndIndexHeapUsageWithoutPostings();
        final var clusterInfo = randomClusterInfo().toBuilder().defaultShardHeapUsageForShardsWithoutMetrics(defaultShardHeapUsage).build();

        final var supportedVersion = TransportVersionUtils.randomVersionSupporting(
            ClusterInfo.DEFAULT_SHARD_HEAP_USAGE_WHEN_MISSING_IN_CLUSTER_INFO
        );
        assertThat(
            copyInstance(clusterInfo, supportedVersion).getDefaultShardHeapUsageForShardsWithoutMetrics(),
            equalTo(defaultShardHeapUsage)
        );

        final var preDefaultShardHeapVersion = TransportVersionUtils.randomVersionNotSupporting(
            ClusterInfo.DEFAULT_SHARD_HEAP_USAGE_WHEN_MISSING_IN_CLUSTER_INFO
        );
        assertThat(
            copyInstance(clusterInfo, preDefaultShardHeapVersion).getDefaultShardHeapUsageForShardsWithoutMetrics(),
            equalTo(ShardAndIndexHeapUsage.ZERO)
        );
    }

    @Override
    protected Writeable.Reader<ClusterInfo> instanceReader() {
        return ClusterInfo::new;
    }

    @Override
    protected ClusterInfo createTestInstance() {
        return randomClusterInfo();
    }

    @Override
    protected ClusterInfo mutateInstance(ClusterInfo instance) {
        var leastAvailableSpaceUsage = instance.getNodeLeastAvailableDiskUsages();
        var mostAvailableSpaceUsage = instance.getNodeMostAvailableDiskUsages();
        var shardSizes = instance.shardSizes;
        var shardDataSetSizes = instance.shardDataSetSizes;
        var dataPath = instance.dataPath;
        var reservedSpace = instance.reservedSpace;
        var nodeHeapMetrics = instance.getNodeHeapMetrics();
        var estimatedShardHeapUsages = instance.getEstimatedShardHeapUsages();
        var defaultShardHeapUsage = instance.getDefaultShardHeapUsageForShardsWithoutMetrics();
        var nodeUsageStatsForThreadPools = instance.getNodeUsageStatsForThreadPools();
        var shardWriteLoads = instance.getShardWriteLoads();
        var maxHeapSizePerNode = instance.getMaxHeapSizePerNode();
        var nodeIdsWriteLoadHotspotting = instance.nodeIdsWriteLoadHotspotting;
        var nodeCacheSizeAndCommitments = instance.getNodeCacheSizeAndCommitments();
        var shardCacheRequirements = instance.getShardCacheRequirements();
        var hostedShardsPartitionSizeByNodeId = instance.getHostedShardsPartitionSizeByNodeId();
        var shardSearchLaneRequirements = instance.getShardSearchLaneRequirements();
        var shardSearchLoads = instance.getShardSearchLoads();
        var searchCopyDemands = instance.getSearchCopyDemands();
        var nodeSearchCapacities = instance.getNodeSearchCapacities();
        var perShardDemands = instance.getPerShardDemands();
        var coordinatorDemands = instance.getCoordinatorDemands();
        switch (between(0, 21)) {
            case 0 -> leastAvailableSpaceUsage = randomValueOtherThan(leastAvailableSpaceUsage, ClusterInfoTests::randomDiskUsage);
            case 1 -> mostAvailableSpaceUsage = randomValueOtherThan(mostAvailableSpaceUsage, ClusterInfoTests::randomDiskUsage);
            case 2 -> shardSizes = randomValueOtherThan(shardSizes, ClusterInfoTests::randomShardSizes);
            case 3 -> shardDataSetSizes = randomValueOtherThan(shardDataSetSizes, ClusterInfoTests::randomDataSetSizes);
            case 4 -> dataPath = randomValueOtherThan(dataPath, ClusterInfoTests::randomRoutingToDataPath);
            case 5 -> reservedSpace = randomValueOtherThan(reservedSpace, ClusterInfoTests::randomReservedSpace);
            case 6 -> nodeHeapMetrics = randomValueOtherThan(nodeHeapMetrics, ClusterInfoTests::randomNodeHeapUsage);
            case 7 -> estimatedShardHeapUsages = randomValueOtherThan(estimatedShardHeapUsages, ClusterInfoTests::randomShardHeapUsages);
            case 8 -> defaultShardHeapUsage = randomValueOtherThan(defaultShardHeapUsage, ClusterInfoTests::randomShardAndIndexHeapUsage);
            case 9 -> nodeUsageStatsForThreadPools = randomValueOtherThan(
                nodeUsageStatsForThreadPools,
                ClusterInfoTests::randomNodeUsageStatsForThreadPools
            );
            case 10 -> shardWriteLoads = randomValueOtherThan(shardWriteLoads, ClusterInfoTests::randomPerShardDoubles);
            case 11 -> maxHeapSizePerNode = randomValueOtherThan(maxHeapSizePerNode, ClusterInfoTests::randomMaxHeapSizes);
            case 12 -> nodeIdsWriteLoadHotspotting = randomValueOtherThan(
                nodeIdsWriteLoadHotspotting,
                ClusterInfoTests::randomNodeIdsWriteLoadHotspottingSet
            );
            case 13 -> nodeCacheSizeAndCommitments = randomValueOtherThan(
                nodeCacheSizeAndCommitments,
                ClusterInfoTests::randomNodeCacheSizeAndCommitmentsMap
            );
            case 14 -> shardCacheRequirements = randomValueOtherThan(
                shardCacheRequirements,
                ClusterInfoTests::randomShardCacheRequirements
            );
            case 15 -> hostedShardsPartitionSizeByNodeId = randomValueOtherThan(
                hostedShardsPartitionSizeByNodeId,
                ClusterInfoTests::randomHostedShardsPartitionSizes
            );
            case 16 -> shardSearchLaneRequirements = randomValueOtherThan(
                shardSearchLaneRequirements,
                ClusterInfoTests::randomPerShardDoubles
            );
            case 17 -> shardSearchLoads = randomValueOtherThan(shardSearchLoads, ClusterInfoTests::randomPerShardDoubles);
            case 18 -> searchCopyDemands = randomValueOtherThan(searchCopyDemands, ClusterInfoTests::randomSearchCopyDemands);
            case 19 -> nodeSearchCapacities = randomValueOtherThan(nodeSearchCapacities, ClusterInfoTests::randomNodeSearchCapacities);
            case 20 -> perShardDemands = randomValueOtherThan(perShardDemands, ClusterInfoTests::randomPerShardDemands);
            case 21 -> coordinatorDemands = randomValueOtherThan(coordinatorDemands, ClusterInfoTests::randomCoordinatorDemands);
            default -> throw new IllegalArgumentException();
        }
        return new ClusterInfo(
            leastAvailableSpaceUsage,
            mostAvailableSpaceUsage,
            shardSizes,
            shardDataSetSizes,
            dataPath,
            reservedSpace,
            nodeHeapMetrics,
            estimatedShardHeapUsages,
            defaultShardHeapUsage,
            nodeUsageStatsForThreadPools,
            shardWriteLoads,
            maxHeapSizePerNode,
            nodeIdsWriteLoadHotspotting,
            nodeCacheSizeAndCommitments,
            shardCacheRequirements,
            hostedShardsPartitionSizeByNodeId,
            shardSearchLaneRequirements,
            shardSearchLoads,
            searchCopyDemands,
            nodeSearchCapacities,
            perShardDemands,
            coordinatorDemands
        );
    }

    public static ClusterInfo randomClusterInfo() {
        return new ClusterInfo(
            randomDiskUsage(),
            randomDiskUsage(),
            randomShardSizes(),
            randomDataSetSizes(),
            randomRoutingToDataPath(),
            randomReservedSpace(),
            randomNodeHeapUsage(),
            randomShardHeapUsages(),
            randomShardAndIndexHeapUsage(),
            randomNodeUsageStatsForThreadPools(),
            randomPerShardDoubles(),
            randomMaxHeapSizes(),
            randomNodeIdsWriteLoadHotspottingSet(),
            randomNodeCacheSizeAndCommitmentsMap(),
            randomShardCacheRequirements(),
            randomHostedShardsPartitionSizes(),
            randomPerShardDoubles(),
            randomPerShardDoubles(),
            randomSearchCopyDemands(),
            randomNodeSearchCapacities(),
            randomPerShardDemands(),
            randomCoordinatorDemands()
        );
    }

    private static Map<Index, SearchCopyDemand> randomCoordinatorDemands() {
        final int numEntries = randomIntBetween(0, 128);
        final Map<Index, SearchCopyDemand> demands = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            demands.put(new Index(randomIdentifier(), randomUUID()), new SearchCopyDemand(randomDouble(), randomDouble()));
        }
        return demands;
    }

    private static Map<ShardId, SearchCopyDemand> randomPerShardDemands() {
        final int numEntries = randomIntBetween(0, 128);
        final Map<ShardId, SearchCopyDemand> demands = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            demands.put(randomShardId(), new SearchCopyDemand(randomDouble(), randomDouble()));
        }
        return demands;
    }

    private static Map<ClusterInfo.NodeAndShard, SearchCopyDemand> randomSearchCopyDemands() {
        final int numEntries = randomIntBetween(0, 128);
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            demands.put(
                new ClusterInfo.NodeAndShard(randomIdentifier(), randomShardId()),
                new SearchCopyDemand(randomDouble(), randomDouble())
            );
        }
        return demands;
    }

    private static Map<String, NodeSearchCapacity> randomNodeSearchCapacities() {
        final int numEntries = randomIntBetween(0, 128);
        final Map<String, NodeSearchCapacity> capacities = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            capacities.put(
                randomIdentifier(),
                new NodeSearchCapacity(randomDoubleBetween(0.1, 64.0, true), randomDoubleBetween(0.1, 64.0, true))
            );
        }
        return capacities;
    }

    private static Map<ShardId, Double> randomPerShardDoubles() {
        final int numEntries = randomIntBetween(0, 128);
        final Map<ShardId, Double> builder = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            builder.put(randomShardId(), randomDouble());
        }
        return builder;
    }

    private static Map<String, NodeCacheSizeAndCommitments> randomNodeCacheSizeAndCommitmentsMap() {
        int numEntries = randomIntBetween(0, 128);
        Map<String, NodeCacheSizeAndCommitments> nodeCacheSizeAndCommitments = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            nodeCacheSizeAndCommitments.put(randomIdentifier(), NodeCacheSizeAndCommitmentsTests.randomNodeCacheSizeAndCommitments());
        }
        return nodeCacheSizeAndCommitments;
    }

    private static Map<ShardId, BoostedAndUnboostedCacheRequirements> randomShardCacheRequirements() {
        int numEntries = randomIntBetween(0, 128);
        Map<ShardId, BoostedAndUnboostedCacheRequirements> shardCacheRequirements = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            shardCacheRequirements.put(
                randomShardId(),
                new BoostedAndUnboostedCacheRequirements(randomNonNegativeLong(), randomNonNegativeLong())
            );
        }
        return shardCacheRequirements;
    }

    private static Map<String, ByteSizeValue> randomMaxHeapSizes() {
        int numEntries = randomIntBetween(0, 128);
        Map<String, ByteSizeValue> nodeMaxHeapSizes = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            nodeMaxHeapSizes.put(randomAlphaOfLength(32), randomByteSizeValue());
        }
        return nodeMaxHeapSizes;
    }

    private static Map<ShardId, ShardAndIndexHeapUsage> randomShardHeapUsages() {
        int numEntries = randomIntBetween(0, 128);
        Map<ShardId, ShardAndIndexHeapUsage> shardHeapUsageBuilder = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            shardHeapUsageBuilder.put(randomShardId(), randomShardAndIndexHeapUsage());
        }
        return shardHeapUsageBuilder;
    }

    private static ShardAndIndexHeapUsage randomShardAndIndexHeapUsage() {
        final long shardHeapUsageBytes = randomNonNegativeLong();
        final long postingsHeapUsageBytes = randomLongBetween(0, shardHeapUsageBytes);
        return new ShardAndIndexHeapUsage(shardHeapUsageBytes, randomNonNegativeLong(), postingsHeapUsageBytes);
    }

    private static Map<String, NodeHeapMetrics> randomNodeHeapUsage() {
        int numEntries = randomIntBetween(0, 128);
        Map<String, NodeHeapMetrics> nodeHeapUsage = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            String key = randomAlphaOfLength(32);
            final int maxHeapSize = randomIntBetween(0, Integer.MAX_VALUE);
            final long totalHeapUsage = randomLongBetween(0, maxHeapSize);
            final NodeHeapMetrics nodeHeapMetrics = new NodeHeapMetrics(
                randomAlphaOfLength(4),
                maxHeapSize,
                new NodeHeapEstimates(totalHeapUsage, randomLongBetween(0, totalHeapUsage), randomNonNegativeLong())
            );
            nodeHeapUsage.put(key, nodeHeapMetrics);
        }
        return nodeHeapUsage;
    }

    /**
     * Node heap metrics whose only estimate is the total heap usage, because the other estimates are dropped on the wire by older
     * transport versions that still carry node heap metrics.
     */
    private static Map<String, NodeHeapMetrics> randomNodeHeapUsageWithTotalOnly() {
        int numEntries = randomIntBetween(0, 128);
        Map<String, NodeHeapMetrics> nodeHeapUsage = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            final long maxHeapSize = randomIntBetween(0, Integer.MAX_VALUE);
            nodeHeapUsage.put(
                randomAlphaOfLength(32),
                new NodeHeapMetrics(randomAlphaOfLength(4), maxHeapSize, new NodeHeapEstimates(randomLongBetween(0, maxHeapSize), 0L, 0L))
            );
        }
        return nodeHeapUsage;
    }

    /**
     * Shard heap usages without a postings estimate, because postings are dropped on the wire by older transport versions that still
     * carry shard heap usages.
     */
    private static Map<ShardId, ShardAndIndexHeapUsage> randomShardHeapUsagesWithoutPostings() {
        int numEntries = randomIntBetween(0, 128);
        Map<ShardId, ShardAndIndexHeapUsage> shardHeapUsages = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            shardHeapUsages.put(randomShardId(), randomShardAndIndexHeapUsageWithoutPostings());
        }
        return shardHeapUsages;
    }

    private static ShardAndIndexHeapUsage randomShardAndIndexHeapUsageWithoutPostings() {
        return new ShardAndIndexHeapUsage(randomNonNegativeLong(), randomNonNegativeLong(), 0L);
    }

    private static Map<String, NodeUsageStatsForThreadPools> randomNodeUsageStatsForThreadPools() {
        int numEntries = randomIntBetween(0, 128);
        Map<String, NodeUsageStatsForThreadPools> nodeUsageStatsForThreadPools = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            String nodeIdKey = randomAlphaOfLength(32);
            NodeUsageStatsForThreadPools.ThreadPoolUsageStats writeThreadPoolUsageStats =
                new NodeUsageStatsForThreadPools.ThreadPoolUsageStats(/* totalThreadPoolThreads= */ randomIntBetween(1, 16),
                    /* averageThreadPoolUtilization= */ randomFloat(),
                    /* maxThreadPoolQueueLatencyMillis= */ randomLongBetween(0, 50000)
                );
            Map<String, NodeUsageStatsForThreadPools.ThreadPoolUsageStats> usageStatsForThreadPools = new HashMap<>();
            usageStatsForThreadPools.put(ThreadPool.Names.WRITE, writeThreadPoolUsageStats);
            nodeUsageStatsForThreadPools.put(ThreadPool.Names.WRITE, new NodeUsageStatsForThreadPools(nodeIdKey, usageStatsForThreadPools));
        }
        return nodeUsageStatsForThreadPools;
    }

    private static Set<String> randomNodeIdsWriteLoadHotspottingSet() {
        int numEntries = randomIntBetween(0, 128);
        Set<String> nodeIdsWriteLoadHotspotting = new HashSet<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            String nodeId = randomAlphaOfLength(32);
            nodeIdsWriteLoadHotspotting.add(nodeId);
        }
        return nodeIdsWriteLoadHotspotting;
    }

    private static Map<String, DiskUsage> randomDiskUsage() {
        int numEntries = randomIntBetween(0, 128);
        Map<String, DiskUsage> builder = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            String key = randomAlphaOfLength(32);
            final int totalBytes = randomIntBetween(0, Integer.MAX_VALUE);
            DiskUsage diskUsage = new DiskUsage(
                randomAlphaOfLength(4),
                randomAlphaOfLength(4),
                randomAlphaOfLength(4),
                totalBytes,
                randomIntBetween(0, totalBytes)
            );
            builder.put(key, diskUsage);
        }
        return builder;
    }

    private static Map<String, Long> randomShardSizes() {
        int numEntries = randomIntBetween(0, 128);
        var builder = Maps.<String, Long>newMapWithExpectedSize(numEntries);
        for (int i = 0; i < numEntries; i++) {
            builder.put(ClusterInfo.shardIdentifierFromRouting(randomShardId(), randomBoolean()), randomLongBetween(0, Integer.MAX_VALUE));
        }
        return builder;
    }

    private static Map<ShardId, Long> randomDataSetSizes() {
        int numEntries = randomIntBetween(0, 128);
        var builder = Maps.<ShardId, Long>newMapWithExpectedSize(numEntries);
        for (int i = 0; i < numEntries; i++) {
            builder.put(randomShardId(), randomLongBetween(0, Integer.MAX_VALUE));
        }
        return builder;
    }

    private static ShardId randomShardId() {
        return new ShardId(randomAlphaOfLength(10), randomAlphaOfLength(10), between(0, Integer.MAX_VALUE));
    }

    private static Map<ClusterInfo.NodeAndShard, String> randomRoutingToDataPath() {
        int numEntries = randomIntBetween(0, 128);
        Map<ClusterInfo.NodeAndShard, String> builder = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            ShardId shardId = new ShardId(randomAlphaOfLength(32), randomAlphaOfLength(32), randomIntBetween(0, Integer.MAX_VALUE));
            builder.put(new ClusterInfo.NodeAndShard(randomAlphaOfLength(10), shardId), randomAlphaOfLength(32));
        }
        return builder;
    }

    private static Map<ClusterInfo.NodeAndPath, ClusterInfo.ReservedSpace> randomReservedSpace() {
        int numEntries = randomIntBetween(0, 128);
        Map<ClusterInfo.NodeAndPath, ClusterInfo.ReservedSpace> builder = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            final ClusterInfo.ReservedSpace.Builder valueBuilder = new ClusterInfo.ReservedSpace.Builder();
            for (int j = between(0, 10); j > 0; j--) {
                ShardId shardId = new ShardId(randomAlphaOfLength(32), randomAlphaOfLength(32), randomIntBetween(0, Integer.MAX_VALUE));
                valueBuilder.add(shardId, between(0, Integer.MAX_VALUE));
            }
            builder.put(new ClusterInfo.NodeAndPath(randomAlphaOfLength(10), randomAlphaOfLength(10)), valueBuilder.build());
        }
        return builder;
    }

    private static Map<String, Long> randomHostedShardsPartitionSizes() {
        int numEntries = randomIntBetween(0, 16);
        Map<String, Long> result = new HashMap<>(numEntries);
        for (int i = 0; i < numEntries; i++) {
            result.put(randomAlphaOfLength(10), randomNonNegativeLong());
        }
        return result;
    }

    public void testChunking() {
        AbstractChunkedSerializingTestCase.assertChunkCount(createTestInstance(), ClusterInfoTests::getChunkCount);
    }

    // exposing this to tests in other packages
    public static int getChunkCount(ClusterInfo clusterInfo) {
        return clusterInfo.getChunkCount();
    }
}
