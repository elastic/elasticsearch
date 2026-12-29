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
import org.elasticsearch.cluster.routing.ExpectedShardSizeEstimator;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LayeredMap;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.xcontent.ChunkedToXContent;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.elasticsearch.common.xcontent.ChunkedToXContentHelper.chunk;
import static org.elasticsearch.common.xcontent.ChunkedToXContentHelper.endArray;
import static org.elasticsearch.common.xcontent.ChunkedToXContentHelper.startObject;

/**
 * ClusterInfo is an object representing a map of nodes to {@link DiskUsage}
 * and a map of shard ids to shard sizes and shard write-loads, see
 * <code>InternalClusterInfoService.shardIdentifierFromRouting(String)</code>
 * for the key used in the shardSizes map
 */
public class ClusterInfo implements ChunkedToXContent, Writeable, ExpectedShardSizeEstimator.ShardSizeProvider {

    public static final ClusterInfo EMPTY = new ClusterInfo();

    private static final TransportVersion HEAP_USAGE_IN_CLUSTER_INFO = TransportVersion.fromName("heap_usage_in_cluster_info");
    private static final TransportVersion NODE_USAGE_STATS_FOR_THREAD_POOLS_IN_CLUSTER_INFO = TransportVersion.fromName(
        "node_usage_stats_for_thread_pools_in_cluster_info"
    );
    private static final TransportVersion SHARD_WRITE_LOAD_IN_CLUSTER_INFO = TransportVersion.fromName("shard_write_load_in_cluster_info");
    private static final TransportVersion MAX_HEAP_SIZE_PER_NODE_IN_CLUSTER_INFO = TransportVersion.fromName(
        "max_heap_size_per_node_in_cluster_info"
    );
    private static final TransportVersion NODES_WRITE_LOAD_HOTSPOTTING_IN_CLUSTER_INFO = TransportVersion.fromName(
        "nodes_write_load_hotspotting_in_cluster_info"
    );
    private static final TransportVersion SHARD_HEAP_USAGE_IN_CLUSTER_INFO = TransportVersion.fromName("shard_heap_usage_in_cluster_info");
    private static final TransportVersion DEFAULT_SHARD_HEAP_USAGE_WHEN_MISSING_IN_CLUSTER_INFO = TransportVersion.fromName(
        "default_shard_heap_usage_when_missing_in_cluster_info"
    );
    static final TransportVersion CACHE_METADATA_IN_CLUSTER_INFO = TransportVersion.fromName("cache_metadata_in_cluster_info");
    static final TransportVersion PARTITION_SIZES_IN_CLUSTER_INFO = TransportVersion.fromName("partition_sizes_in_cluster_info");
    static final TransportVersion SEARCH_LANE_REQUIREMENTS_IN_CLUSTER_INFO = TransportVersion.fromName(
        "search_lane_requirements_in_cluster_info"
    );
    static final TransportVersion SHARD_SEARCH_LOAD_IN_CLUSTER_INFO = TransportVersion.fromName("shard_search_load_in_cluster_info");
    static final TransportVersion SEARCH_LOAD_METRICS_IN_CLUSTER_INFO = TransportVersion.fromName("search_load_metrics_in_cluster_info");
    static final TransportVersion PER_SHARD_DEMANDS_IN_CLUSTER_INFO = TransportVersion.fromName("per_shard_demands_in_cluster_info");
    static final TransportVersion COORDINATOR_DEMANDS_IN_CLUSTER_INFO = TransportVersion.fromName("search_coordinator_load");
    static final TransportVersion SEARCH_COPY_WINDOW_DEMANDS_IN_CLUSTER_INFO = TransportVersion.fromName("search_load_windows");

    private final Map<String, DiskUsage> leastAvailableSpaceUsage;
    private final Map<String, DiskUsage> mostAvailableSpaceUsage;
    final Map<String, Long> shardSizes;
    final Map<ShardId, Long> shardDataSetSizes;
    private final Map<ShardId, BoostedAndUnboostedCacheRequirements> shardCacheRequirements;
    private final Map<String, NodeCacheSizeAndCommitments> nodeCacheSizeAndCommitments;
    private final Map<String, Long> hostedShardsPartitionSizeByNodeId;
    final Map<NodeAndShard, String> dataPath;
    final Map<NodeAndPath, ReservedSpace> reservedSpace;
    final Map<String, NodeHeapMetrics> nodeHeapMetrics;
    final Map<ShardId, ShardAndIndexHeapUsage> estimatedShardHeapUsages;
    final ShardAndIndexHeapUsage defaultShardHeapUsageForShardsWithoutMetrics;
    private final IndexHeapUsages estimatedIndexHeapUsages;
    final Map<String, NodeUsageStatsForThreadPools> nodeUsageStatsForThreadPools;
    final Map<ShardId, Double> shardWriteLoads;
    // per-shard search-lane requirement in vCPU, populated by a SearchLaneRequirementsCollector and read by an allocation decider.
    final Map<ShardId, Double> shardSearchLaneRequirements;
    final Map<ShardId, Double> shardSearchLoads;
    // the search demand for an individual shard on a node
    final Map<NodeAndShard, SearchCopyDemand> searchCopyDemands;
    // the search capacity of each node
    final Map<String, NodeSearchCapacity> nodeSearchCapacities;
    // the total search demand for a shard
    final Map<ShardId, SearchCopyDemand> perShardDemands;
    final Map<Index, SearchCopyDemand> coordinatorDemands;
    // the search demand of each load window of a search copy, for the shards that split their load between windows
    final Map<NodeAndShard, Map<String, SearchCopyDemand>> searchCopyWindowDemands;
    // max heap size per node ID
    final Map<String, ByteSizeValue> maxHeapSizePerNode;
    final Set<String> nodeIdsWriteLoadHotspotting;
    private final Map<ShardId, Set<String>> shardToNodeIds;

    protected ClusterInfo() {
        this(
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            ShardAndIndexHeapUsage.ZERO,
            Map.of(),
            Map.of(),
            Map.of(),
            Set.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of()
        );
    }

    /**
     * Creates a new ClusterInfo instance.
     *
     * @param leastAvailableSpaceUsage a node id to disk usage mapping for the path that has the least available space on the node.
     * @param mostAvailableSpaceUsage  a node id to disk usage mapping for the path that has the most available space on the node.
     * @param shardSizes a shardkey to size in bytes mapping per shard.
     * @param shardDataSetSizes a shard id to data set size in bytes mapping per shard
     * @param dataPath the shard routing to datapath mapping
     * @param reservedSpace reserved space per shard broken down by node and data path
     * @param nodeHeapMetrics estimated heap usage broken down by node
     * @param estimatedShardHeapUsages estimated heap usage broken down by {@link ShardId}
     * @param defaultShardHeapUsageForShardsWithoutMetrics estimate for a shard that has no entry in {@code estimatedShardHeapUsages}
     * @param nodeUsageStatsForThreadPools node-level usage stats (operational load) broken down by node
     * @see #shardIdentifierFromRouting
     * @param maxHeapSizePerNode node id to max heap size
     * @param nodeIdsWriteLoadHotspotting set of node ids that are hotspotting
     * @param nodeCacheSizeAndCommitments cache size and cache commitment stats per node
     * @param shardCacheRequirements boosted and unboosted cache requirements per shard
     * @param hostedShardsPartitionSizeByNodeId hosted-shards partition size in bytes per node ID
     * @param shardSearchLaneRequirements per-shard search-lane requirement in vCPU, for an allocation decider
     * @param shardSearchLoads the search load per shard, for an allocation decider
     * @param searchCopyDemands the search demand of a specific search copy, keyed by node and shard
     * @param nodeSearchCapacities the search capacity of each node, keyed by node id
     * @param perShardDemands the sum of the search load of all search copies of the shard, keyed by shard id
     */
    public ClusterInfo(
        Map<String, DiskUsage> leastAvailableSpaceUsage,
        Map<String, DiskUsage> mostAvailableSpaceUsage,
        Map<String, Long> shardSizes,
        Map<ShardId, Long> shardDataSetSizes,
        Map<NodeAndShard, String> dataPath,
        Map<NodeAndPath, ReservedSpace> reservedSpace,
        Map<String, NodeHeapMetrics> nodeHeapMetrics,
        Map<ShardId, ShardAndIndexHeapUsage> estimatedShardHeapUsages,
        ShardAndIndexHeapUsage defaultShardHeapUsageForShardsWithoutMetrics,
        Map<String, NodeUsageStatsForThreadPools> nodeUsageStatsForThreadPools,
        Map<ShardId, Double> shardWriteLoads,
        Map<String, ByteSizeValue> maxHeapSizePerNode,
        Set<String> nodeIdsWriteLoadHotspotting,
        Map<String, NodeCacheSizeAndCommitments> nodeCacheSizeAndCommitments,
        Map<ShardId, BoostedAndUnboostedCacheRequirements> shardCacheRequirements,
        Map<String, Long> hostedShardsPartitionSizeByNodeId,
        Map<ShardId, Double> shardSearchLaneRequirements,
        Map<ShardId, Double> shardSearchLoads,
        Map<NodeAndShard, SearchCopyDemand> searchCopyDemands,
        Map<String, NodeSearchCapacity> nodeSearchCapacities,
        Map<ShardId, SearchCopyDemand> perShardDemands
    ) {
        this(
            leastAvailableSpaceUsage,
            mostAvailableSpaceUsage,
            shardSizes,
            shardDataSetSizes,
            dataPath,
            reservedSpace,
            nodeHeapMetrics,
            estimatedShardHeapUsages,
            defaultShardHeapUsageForShardsWithoutMetrics,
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
            Map.of(),
            Map.of()
        );
    }

    /**
     * As above, with {@code coordinatorDemands} and {@code searchCopyWindowDemands}, see {@link #getCoordinatorDemands()} and
     * {@link #getSearchCopyWindowDemands()}.
     */
    public ClusterInfo(
        Map<String, DiskUsage> leastAvailableSpaceUsage,
        Map<String, DiskUsage> mostAvailableSpaceUsage,
        Map<String, Long> shardSizes,
        Map<ShardId, Long> shardDataSetSizes,
        Map<NodeAndShard, String> dataPath,
        Map<NodeAndPath, ReservedSpace> reservedSpace,
        Map<String, NodeHeapMetrics> nodeHeapMetrics,
        Map<ShardId, ShardAndIndexHeapUsage> estimatedShardHeapUsages,
        ShardAndIndexHeapUsage defaultShardHeapUsageForShardsWithoutMetrics,
        Map<String, NodeUsageStatsForThreadPools> nodeUsageStatsForThreadPools,
        Map<ShardId, Double> shardWriteLoads,
        Map<String, ByteSizeValue> maxHeapSizePerNode,
        Set<String> nodeIdsWriteLoadHotspotting,
        Map<String, NodeCacheSizeAndCommitments> nodeCacheSizeAndCommitments,
        Map<ShardId, BoostedAndUnboostedCacheRequirements> shardCacheRequirements,
        Map<String, Long> hostedShardsPartitionSizeByNodeId,
        Map<ShardId, Double> shardSearchLaneRequirements,
        Map<ShardId, Double> shardSearchLoads,
        Map<NodeAndShard, SearchCopyDemand> searchCopyDemands,
        Map<String, NodeSearchCapacity> nodeSearchCapacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        Map<Index, SearchCopyDemand> coordinatorDemands,
        Map<NodeAndShard, Map<String, SearchCopyDemand>> searchCopyWindowDemands
    ) {
        this(
            leastAvailableSpaceUsage,
            mostAvailableSpaceUsage,
            shardSizes,
            shardDataSetSizes,
            dataPath,
            reservedSpace,
            nodeHeapMetrics,
            estimatedShardHeapUsages,
            defaultShardHeapUsageForShardsWithoutMetrics,
            nodeUsageStatsForThreadPools,
            shardWriteLoads,
            maxHeapSizePerNode,
            nodeIdsWriteLoadHotspotting,
            computeShardToNodeIds(dataPath),
            nodeCacheSizeAndCommitments,
            shardCacheRequirements,
            hostedShardsPartitionSizeByNodeId,
            shardSearchLaneRequirements,
            shardSearchLoads,
            searchCopyDemands,
            nodeSearchCapacities,
            perShardDemands,
            coordinatorDemands,
            searchCopyWindowDemands,
            IndexHeapUsages.of(estimatedShardHeapUsages, defaultShardHeapUsageForShardsWithoutMetrics)
        );
    }

    private ClusterInfo(
        Map<String, DiskUsage> leastAvailableSpaceUsage,
        Map<String, DiskUsage> mostAvailableSpaceUsage,
        Map<String, Long> shardSizes,
        Map<ShardId, Long> shardDataSetSizes,
        Map<NodeAndShard, String> dataPath,
        Map<NodeAndPath, ReservedSpace> reservedSpace,
        Map<String, NodeHeapMetrics> nodeHeapMetrics,
        Map<ShardId, ShardAndIndexHeapUsage> estimatedShardHeapUsages,
        ShardAndIndexHeapUsage defaultShardHeapUsageForShardsWithoutMetrics,
        Map<String, NodeUsageStatsForThreadPools> nodeUsageStatsForThreadPools,
        Map<ShardId, Double> shardWriteLoads,
        Map<String, ByteSizeValue> maxHeapSizePerNode,
        Set<String> nodeIdsWriteLoadHotspotting,
        Map<ShardId, Set<String>> shardToNodeIds,
        Map<String, NodeCacheSizeAndCommitments> nodeCacheSizeAndCommitments,
        Map<ShardId, BoostedAndUnboostedCacheRequirements> shardCacheRequirements,
        Map<String, Long> hostedShardsPartitionSizeByNodeId,
        Map<ShardId, Double> shardSearchLaneRequirements,
        Map<ShardId, Double> shardSearchLoads,
        Map<NodeAndShard, SearchCopyDemand> searchCopyDemands,
        Map<String, NodeSearchCapacity> nodeSearchCapacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        Map<Index, SearchCopyDemand> coordinatorDemands,
        Map<NodeAndShard, Map<String, SearchCopyDemand>> searchCopyWindowDemands,
        IndexHeapUsages estimatedIndexHeapUsages
    ) {
        this.leastAvailableSpaceUsage = Map.copyOf(leastAvailableSpaceUsage);
        this.mostAvailableSpaceUsage = Map.copyOf(mostAvailableSpaceUsage);
        // We retain the LayeredMap because we know it's immutable and it's cheap to add to
        // in subsequent iterations. Any other map we must copy to ensure it's immutable.
        this.shardSizes = shardSizes instanceof LayeredMap ? shardSizes : Map.copyOf(shardSizes);
        this.shardDataSetSizes = Map.copyOf(shardDataSetSizes);
        this.dataPath = Map.copyOf(dataPath);
        this.reservedSpace = Map.copyOf(reservedSpace);
        this.nodeHeapMetrics = Map.copyOf(nodeHeapMetrics);
        this.estimatedShardHeapUsages = Map.copyOf(estimatedShardHeapUsages);
        this.defaultShardHeapUsageForShardsWithoutMetrics = defaultShardHeapUsageForShardsWithoutMetrics;
        this.estimatedIndexHeapUsages = estimatedIndexHeapUsages;
        this.nodeUsageStatsForThreadPools = Map.copyOf(nodeUsageStatsForThreadPools);
        this.shardWriteLoads = Map.copyOf(shardWriteLoads);
        this.maxHeapSizePerNode = Map.copyOf(maxHeapSizePerNode);
        this.nodeIdsWriteLoadHotspotting = Set.copyOf(nodeIdsWriteLoadHotspotting);
        this.shardToNodeIds = shardToNodeIds;
        this.nodeCacheSizeAndCommitments = Map.copyOf(nodeCacheSizeAndCommitments);
        this.shardCacheRequirements = Map.copyOf(shardCacheRequirements);
        this.hostedShardsPartitionSizeByNodeId = Map.copyOf(hostedShardsPartitionSizeByNodeId);
        this.shardSearchLaneRequirements = Map.copyOf(shardSearchLaneRequirements);
        this.shardSearchLoads = Map.copyOf(shardSearchLoads);
        this.searchCopyDemands = Map.copyOf(searchCopyDemands);
        this.nodeSearchCapacities = Map.copyOf(nodeSearchCapacities);
        this.perShardDemands = Map.copyOf(perShardDemands);
        this.coordinatorDemands = Map.copyOf(coordinatorDemands);
        this.searchCopyWindowDemands = immutableCopyOf(searchCopyWindowDemands);
    }

    public ClusterInfo(StreamInput in) throws IOException {
        this.leastAvailableSpaceUsage = in.readImmutableMap(DiskUsage::new);
        this.mostAvailableSpaceUsage = in.readImmutableMap(DiskUsage::new);
        this.shardSizes = in.readImmutableMap(StreamInput::readLong);
        this.shardDataSetSizes = in.readImmutableMap(ShardId::new, StreamInput::readLong);
        this.dataPath = in.readImmutableMap(NodeAndShard::new, StreamInput::readString);
        this.reservedSpace = in.readImmutableMap(NodeAndPath::new, ReservedSpace::new);
        if (in.getTransportVersion().supports(HEAP_USAGE_IN_CLUSTER_INFO)) {
            this.nodeHeapMetrics = in.readImmutableMap(NodeHeapMetrics::readFrom);
        } else {
            this.nodeHeapMetrics = Map.of();
        }
        if (in.getTransportVersion().supports(NODE_USAGE_STATS_FOR_THREAD_POOLS_IN_CLUSTER_INFO)) {
            this.nodeUsageStatsForThreadPools = in.readImmutableMap(NodeUsageStatsForThreadPools::new);
        } else {
            this.nodeUsageStatsForThreadPools = Map.of();
        }
        if (in.getTransportVersion().supports(SHARD_WRITE_LOAD_IN_CLUSTER_INFO)) {
            this.shardWriteLoads = in.readImmutableMap(ShardId::new, StreamInput::readDouble);
        } else {
            this.shardWriteLoads = Map.of();
        }
        if (in.getTransportVersion().supports(MAX_HEAP_SIZE_PER_NODE_IN_CLUSTER_INFO)) {
            this.maxHeapSizePerNode = in.readImmutableMap(ByteSizeValue::readFrom);
        } else {
            this.maxHeapSizePerNode = Map.of();
        }
        if (in.getTransportVersion().supports(NODES_WRITE_LOAD_HOTSPOTTING_IN_CLUSTER_INFO)) {
            this.nodeIdsWriteLoadHotspotting = in.readCollectionAsImmutableSet(StreamInput::readString);
        } else {
            this.nodeIdsWriteLoadHotspotting = Set.of();
        }
        if (in.getTransportVersion().supports(SHARD_HEAP_USAGE_IN_CLUSTER_INFO)) {
            this.estimatedShardHeapUsages = in.readImmutableMap(ShardId::new, ShardAndIndexHeapUsage::new);
        } else {
            this.estimatedShardHeapUsages = Map.of();
        }
        if (in.getTransportVersion().supports(DEFAULT_SHARD_HEAP_USAGE_WHEN_MISSING_IN_CLUSTER_INFO)) {
            this.defaultShardHeapUsageForShardsWithoutMetrics = new ShardAndIndexHeapUsage(in);
        } else {
            this.defaultShardHeapUsageForShardsWithoutMetrics = ShardAndIndexHeapUsage.ZERO;
        }
        this.estimatedIndexHeapUsages = IndexHeapUsages.of(estimatedShardHeapUsages, defaultShardHeapUsageForShardsWithoutMetrics);
        this.shardToNodeIds = computeShardToNodeIds(dataPath);
        if (in.getTransportVersion().supports(CACHE_METADATA_IN_CLUSTER_INFO)) {
            this.shardCacheRequirements = in.readImmutableMap(ShardId::new, BoostedAndUnboostedCacheRequirements::new);
            this.nodeCacheSizeAndCommitments = in.readImmutableMap(StreamInput::readString, NodeCacheSizeAndCommitments::new);
        } else {
            this.shardCacheRequirements = Map.of();
            this.nodeCacheSizeAndCommitments = Map.of();
        }
        if (in.getTransportVersion().supports(PARTITION_SIZES_IN_CLUSTER_INFO)) {
            this.hostedShardsPartitionSizeByNodeId = in.readImmutableMap(StreamInput::readLong);
        } else {
            this.hostedShardsPartitionSizeByNodeId = Map.of();
        }
        if (in.getTransportVersion().supports(SEARCH_LANE_REQUIREMENTS_IN_CLUSTER_INFO)) {
            this.shardSearchLaneRequirements = in.readImmutableMap(ShardId::new, StreamInput::readDouble);
        } else {
            this.shardSearchLaneRequirements = Map.of();
        }
        if (in.getTransportVersion().supports(SHARD_SEARCH_LOAD_IN_CLUSTER_INFO)) {
            this.shardSearchLoads = in.readImmutableMap(ShardId::new, StreamInput::readDouble);
        } else {
            this.shardSearchLoads = Map.of();
        }
        if (in.getTransportVersion().supports(SEARCH_LOAD_METRICS_IN_CLUSTER_INFO)) {
            this.searchCopyDemands = in.readImmutableMap(NodeAndShard::new, SearchCopyDemand::new);
            this.nodeSearchCapacities = in.readImmutableMap(StreamInput::readString, NodeSearchCapacity::new);
        } else {
            this.searchCopyDemands = Map.of();
            this.nodeSearchCapacities = Map.of();
        }
        if (in.getTransportVersion().supports(PER_SHARD_DEMANDS_IN_CLUSTER_INFO)) {
            this.perShardDemands = in.readImmutableMap(ShardId::new, SearchCopyDemand::new);
        } else {
            this.perShardDemands = Map.of();
        }
        if (in.getTransportVersion().supports(COORDINATOR_DEMANDS_IN_CLUSTER_INFO)) {
            this.coordinatorDemands = in.readImmutableMap(Index::new, SearchCopyDemand::new);
        } else {
            this.coordinatorDemands = Map.of();
        }
        if (in.getTransportVersion().supports(SEARCH_COPY_WINDOW_DEMANDS_IN_CLUSTER_INFO)) {
            this.searchCopyWindowDemands = in.readImmutableMap(
                NodeAndShard::new,
                windows -> windows.readImmutableMap(StreamInput::readString, SearchCopyDemand::new)
            );
        } else {
            this.searchCopyWindowDemands = Map.of();
        }
    }

    /**
     * A {@link Builder} pre-populated with this instance's data, including the derived {@code shardToNodeIds} and index heap usages,
     * which are reused by {@link Builder#build} unless the data they are derived from is replaced.
     */
    Builder toBuilder() {
        final var builder = new Builder();
        builder.leastAvailableSpaceUsage = leastAvailableSpaceUsage;
        builder.mostAvailableSpaceUsage = mostAvailableSpaceUsage;
        builder.shardSizes = shardSizes;
        builder.shardDataSetSizes = shardDataSetSizes;
        builder.dataPath = dataPath;
        builder.reservedSpace = reservedSpace;
        builder.nodeHeapMetrics = nodeHeapMetrics;
        builder.estimatedShardHeapUsages = estimatedShardHeapUsages;
        builder.defaultShardHeapUsageForShardsWithoutMetrics = defaultShardHeapUsageForShardsWithoutMetrics;
        builder.nodeUsageStatsForThreadPools = nodeUsageStatsForThreadPools;
        builder.shardWriteLoads = shardWriteLoads;
        builder.maxHeapSizePerNode = maxHeapSizePerNode;
        builder.nodeIdsWriteLoadHotspotting = nodeIdsWriteLoadHotspotting;
        builder.nodeCacheSizeAndCommitments = nodeCacheSizeAndCommitments;
        builder.shardCacheRequirements = shardCacheRequirements;
        builder.hostedShardsPartitionSizeByNodeId = hostedShardsPartitionSizeByNodeId;
        builder.shardSearchLaneRequirements = shardSearchLaneRequirements;
        builder.shardSearchLoads = shardSearchLoads;
        builder.searchCopyDemands = searchCopyDemands;
        builder.nodeSearchCapacities = nodeSearchCapacities;
        builder.shardToNodeIds = shardToNodeIds;
        builder.perShardDemands = perShardDemands;
        builder.coordinatorDemands = coordinatorDemands;
        builder.searchCopyWindowDemands = searchCopyWindowDemands;
        builder.estimatedIndexHeapUsages = estimatedIndexHeapUsages;
        return builder;
    }

    private static Map<ShardId, Set<String>> computeShardToNodeIds(Map<NodeAndShard, String> dataPath) {
        if (dataPath.isEmpty()) {
            return Map.of();
        }
        final var shardToNodeIds = new HashMap<ShardId, Set<String>>();
        for (NodeAndShard nodeAndShard : dataPath.keySet()) {
            shardToNodeIds.computeIfAbsent(nodeAndShard.shardId, ignore -> new HashSet<>()).add(nodeAndShard.nodeId);
        }
        return Collections.unmodifiableMap(Maps.transformValues(shardToNodeIds, Collections::unmodifiableSet));
    }

    public Set<String> getNodeIdsForShard(ShardId shardId) {
        assert shardToNodeIds != null : "shardToNodeIds not computed for simulations, make sure this ClusterInfo is from polling";
        return shardToNodeIds.getOrDefault(shardId, Set.of());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeMap(this.leastAvailableSpaceUsage, StreamOutput::writeWriteable);
        out.writeMap(this.mostAvailableSpaceUsage, StreamOutput::writeWriteable);
        out.writeMap(this.shardSizes, (o, v) -> o.writeLong(v == null ? -1 : v));
        out.writeMap(this.shardDataSetSizes, StreamOutput::writeWriteable, StreamOutput::writeLong);
        out.writeMap(this.dataPath, StreamOutput::writeWriteable, StreamOutput::writeString);
        out.writeMap(this.reservedSpace);
        if (out.getTransportVersion().supports(HEAP_USAGE_IN_CLUSTER_INFO)) {
            out.writeMap(this.nodeHeapMetrics, StreamOutput::writeWriteable);
        }
        if (out.getTransportVersion().supports(NODE_USAGE_STATS_FOR_THREAD_POOLS_IN_CLUSTER_INFO)) {
            out.writeMap(this.nodeUsageStatsForThreadPools, StreamOutput::writeWriteable);
        }
        if (out.getTransportVersion().supports(SHARD_WRITE_LOAD_IN_CLUSTER_INFO)) {
            out.writeMap(this.shardWriteLoads, StreamOutput::writeWriteable, StreamOutput::writeDouble);
        }
        if (out.getTransportVersion().supports(MAX_HEAP_SIZE_PER_NODE_IN_CLUSTER_INFO)) {
            out.writeMap(this.maxHeapSizePerNode, StreamOutput::writeWriteable);
        }
        if (out.getTransportVersion().supports(NODES_WRITE_LOAD_HOTSPOTTING_IN_CLUSTER_INFO)) {
            out.writeStringCollection(this.nodeIdsWriteLoadHotspotting);
        }
        if (out.getTransportVersion().supports(SHARD_HEAP_USAGE_IN_CLUSTER_INFO)) {
            out.writeMap(this.estimatedShardHeapUsages);
        }
        if (out.getTransportVersion().supports(DEFAULT_SHARD_HEAP_USAGE_WHEN_MISSING_IN_CLUSTER_INFO)) {
            out.writeWriteable(this.defaultShardHeapUsageForShardsWithoutMetrics);
        }
        if (out.getTransportVersion().supports(CACHE_METADATA_IN_CLUSTER_INFO)) {
            out.writeMap(this.shardCacheRequirements, StreamOutput::writeWriteable, StreamOutput::writeWriteable);
            out.writeMap(this.nodeCacheSizeAndCommitments, StreamOutput::writeString, StreamOutput::writeWriteable);
        }
        if (out.getTransportVersion().supports(PARTITION_SIZES_IN_CLUSTER_INFO)) {
            out.writeMap(this.hostedShardsPartitionSizeByNodeId, StreamOutput::writeLong);
        }
        if (out.getTransportVersion().supports(SEARCH_LANE_REQUIREMENTS_IN_CLUSTER_INFO)) {
            out.writeMap(this.shardSearchLaneRequirements, StreamOutput::writeWriteable, StreamOutput::writeDouble);
        }
        if (out.getTransportVersion().supports(SHARD_SEARCH_LOAD_IN_CLUSTER_INFO)) {
            out.writeMap(this.shardSearchLoads, StreamOutput::writeWriteable, StreamOutput::writeDouble);
        }
        if (out.getTransportVersion().supports(SEARCH_LOAD_METRICS_IN_CLUSTER_INFO)) {
            out.writeMap(this.searchCopyDemands, StreamOutput::writeWriteable, StreamOutput::writeWriteable);
            out.writeMap(this.nodeSearchCapacities, StreamOutput::writeString, StreamOutput::writeWriteable);
        }
        if (out.getTransportVersion().supports(PER_SHARD_DEMANDS_IN_CLUSTER_INFO)) {
            out.writeMap(this.perShardDemands, StreamOutput::writeWriteable, StreamOutput::writeWriteable);
        }
        if (out.getTransportVersion().supports(COORDINATOR_DEMANDS_IN_CLUSTER_INFO)) {
            out.writeMap(this.coordinatorDemands, StreamOutput::writeWriteable, StreamOutput::writeWriteable);
        }
        if (out.getTransportVersion().supports(SEARCH_COPY_WINDOW_DEMANDS_IN_CLUSTER_INFO)) {
            out.writeMap(
                this.searchCopyWindowDemands,
                StreamOutput::writeWriteable,
                (windows, demands) -> windows.writeMap(demands, StreamOutput::writeString, StreamOutput::writeWriteable)
            );
        }
    }

    @Override
    public Iterator<? extends ToXContent> toXContentChunked(ToXContent.Params params) {
        return Iterators.concat(startObject("nodes"), Iterators.map(leastAvailableSpaceUsage.entrySet().iterator(), c -> (builder, p) -> {
            builder.startObject(c.getKey());
            { // node
                builder.field("node_name", c.getValue().nodeName());
                builder.startObject("least_available");
                {
                    c.getValue().toShortXContent(builder);
                }
                builder.endObject(); // end "least_available"
                builder.startObject("most_available");
                {
                    DiskUsage most = this.mostAvailableSpaceUsage.get(c.getKey());
                    if (most != null) {
                        most.toShortXContent(builder);
                    }
                }
                builder.endObject(); // end "most_available"
            }
            return builder.endObject(); // end $nodename
        }),
            chunk(
                (builder, p) -> builder.endObject() // end "nodes"
                    .startObject("shard_sizes")
            ),

            Iterators.map(
                shardSizes.entrySet().iterator(),
                c -> (builder, p) -> builder.humanReadableField(c.getKey() + "_bytes", c.getKey(), ByteSizeValue.ofBytes(c.getValue()))
            ),
            chunk(
                (builder, p) -> builder.endObject() // end "shard_sizes"
                    .startObject("shard_data_set_sizes")
            ),
            Iterators.map(
                shardDataSetSizes.entrySet().iterator(),
                c -> (builder, p) -> builder.humanReadableField(
                    c.getKey() + "_bytes",
                    c.getKey().toString(),
                    ByteSizeValue.ofBytes(c.getValue())
                )
            ),
            chunk(
                (builder, p) -> builder.endObject() // end "shard_data_set_sizes"
                    .startObject("shard_paths")
            ),
            Iterators.map(dataPath.entrySet().iterator(), c -> (builder, p) -> builder.field(c.getKey().toString(), c.getValue())),
            chunk(
                (builder, p) -> builder.endObject() // end "shard_paths"
                    .startArray("reserved_sizes")
            ),
            Iterators.map(reservedSpace.entrySet().iterator(), c -> (builder, p) -> {
                builder.startObject();
                {
                    builder.field("node_id", c.getKey().nodeId);
                    builder.field("path", c.getKey().path);
                    c.getValue().toXContent(builder, params);
                }
                return builder.endObject(); // NodeAndPath
            }),
            endArray() // end "reserved_sizes"
            // NOTE: We don't serialize estimatedHeapUsages/nodeUsageStatsForThreadPools/shardWriteLoads/maxHeapSizePerNode/
            // nodeIdsWriteLoadHotspotting/estimatedShardHeapUsages/nodeCacheSizeAndCommitments/shardCacheRequirements/shardSearchLoads/
            // searchCopyDemands/nodeSearchCapacities/perShardDemands/coordinatorDemands/searchCopyWindowDemands at
            // this stage, to avoid committing to API
            // payloads until the features are settled
        );
    }

    /**
     * Returns a node id to node heap metrics mapping for all nodes that we have such data for.
     * Note that the estimates in the metrics should be considered minimums. They may be used to determine whether
     * there IS NOT capacity to do something, but not to determine that there IS capacity to do something.
     * Also note that the map may not be complete, it may contain none, or a subset of the nodes in
     * the cluster at any time. It may also contain entries for nodes that have since left the cluster.
     */
    public Map<String, NodeHeapMetrics> getNodeHeapMetrics() {
        return nodeHeapMetrics;
    }

    public Map<ShardId, BoostedAndUnboostedCacheRequirements> getShardCacheRequirements() {
        return shardCacheRequirements;
    }

    public Map<String, NodeCacheSizeAndCommitments> getNodeCacheSizeAndCommitments() {
        return nodeCacheSizeAndCommitments;
    }

    /**
     * Returns the hosted-shards partition size in bytes per node ID. Entries are present only for nodes for which
     * this information has been collected; absence of an entry should be treated as unknown.
     */
    public Map<String, Long> getHostedShardsPartitionSizeByNodeId() {
        return hostedShardsPartitionSizeByNodeId;
    }

    /**
     * Get the shard heap usage estimate for the specified shard, returning the default if no estimate is
     * present for that shard
     *
     * @param shardId The shard ID
     * @return The estimated heap usage
     */
    public ShardAndIndexHeapUsage getEstimatedShardHeapUsage(ShardId shardId) {
        return estimatedShardHeapUsages.getOrDefault(shardId, defaultShardHeapUsageForShardsWithoutMetrics);
    }

    public Map<ShardId, ShardAndIndexHeapUsage> getEstimatedShardHeapUsages() {
        return estimatedShardHeapUsages;
    }

    /**
     * Returns the largest index heap estimate reported by any shard of the index, so allocation projections use the same conservative
     * overhead as {@link NodeHeapUsageCalculator}. Uses the default index overhead when no shard of the index has metrics.
     */
    public long getEstimatedIndexHeapUsage(Index index) {
        return estimatedIndexHeapUsages.get(index);
    }

    /**
     * Heap usage estimate for a shard that has no entry in {@link #getEstimatedShardHeapUsages()}
     */
    public ShardAndIndexHeapUsage getDefaultShardHeapUsageForShardsWithoutMetrics() {
        return defaultShardHeapUsageForShardsWithoutMetrics;
    }

    /**
     * Returns a map containing thread pool usage stats for each node, keyed by node ID.
     */
    public Map<String, NodeUsageStatsForThreadPools> getNodeUsageStatsForThreadPools() {
        return nodeUsageStatsForThreadPools;
    }

    /**
     * Returns a node id to disk usage mapping for the path that has the least available space on the node.
     * Note that this does not take account of reserved space: there may be another path with less available _and unreserved_ space.
     */
    public Map<String, DiskUsage> getNodeLeastAvailableDiskUsages() {
        return this.leastAvailableSpaceUsage;
    }

    /**
     * Returns a node id to disk usage mapping for the path that has the most available space on the node.
     * Note that this does not take account of reserved space: there may be another path with more available _and unreserved_ space.
     */
    public Map<String, DiskUsage> getNodeMostAvailableDiskUsages() {
        return this.mostAvailableSpaceUsage;
    }

    /**
     * Returns a map of shard IDs to the write-loads for use in balancing. The write-loads can be interpreted
     * as the average number of threads that ingestion to the shard will consume.
     * This information may be partial or missing altogether under some circumstances. The absence of a shard
     * write load from the map should be interpreted as "unknown".
     */
    public Map<ShardId, Double> getShardWriteLoads() {
        return shardWriteLoads;
    }

    /**
     * Returns a map of the per-shard search-lane requirement in vCPU, used by an allocation decider. The absence of a shard
     * from the map should be interpreted as "unknown", so the shard occupies no lane.
     */
    public Map<ShardId, Double> getShardSearchLaneRequirements() {
        return shardSearchLaneRequirements;
    }

    /**
     * Returns a map of the per-shard search load, recently consumed by searches on the shard, used by an
     * allocation decider. The absence of a shard from the map should be interpreted as "unknown", not as zero load.
     */
    public Map<ShardId, Double> getShardSearchLoads() {
        return shardSearchLoads;
    }

    /**
     * Returns per-copy search demand keyed by node and shard. The absence of a copy should be interpreted as no measurement.
     */
    public Map<NodeAndShard, SearchCopyDemand> getSearchCopyDemands() {
        return searchCopyDemands;
    }

    /**
     * Returns per-node search capacity keyed by node id. The absence of a node should be interpreted as unknown capacity.
     */
    public Map<String, NodeSearchCapacity> getNodeSearchCapacities() {
        return nodeSearchCapacities;
    }

    /**
     * Returns per-shard search demand, the shard total supplied by the collector. The absence of a shard means the collector
     * reported no shard demand.
     */
    public Map<ShardId, SearchCopyDemand> getPerShardDemands() {
        return perShardDemands;
    }

    /**
     * Returns the demand of the coordination work of the queries of each index, as reported with the search load metrics. An index
     * that is absent has no coordination demand reported.
     */
    public Map<Index, SearchCopyDemand> getCoordinatorDemands() {
        return coordinatorDemands;
    }

    /**
     * Returns the demand of each load window of a search copy, by window name, for the shards that split their load between windows
     * (see {@code SearchLoadWindows}). A copy that is absent, like every copy of a shard without windows, has no windows.
     */
    public Map<NodeAndShard, Map<String, SearchCopyDemand>> getSearchCopyWindowDemands() {
        return searchCopyWindowDemands;
    }

    /**
     * An immutable copy of {@code demands}, also of the maps inside.
     */
    static Map<NodeAndShard, Map<String, SearchCopyDemand>> immutableCopyOf(Map<NodeAndShard, Map<String, SearchCopyDemand>> demands) {
        final var copy = new HashMap<NodeAndShard, Map<String, SearchCopyDemand>>(demands.size());
        demands.forEach((copyKey, windows) -> copy.put(copyKey, Map.copyOf(windows)));
        return Map.copyOf(copy);
    }

    /**
     * Returns the shard size for the given shardId or <code>null</code> if that metric is not available.
     */
    @Override
    public Long getShardSize(ShardId shardId, boolean primary) {
        return shardSizes.get(shardIdentifierFromRouting(shardId, primary));
    }

    /**
     * Returns the nodes absolute data-path the given shard is allocated on or <code>null</code> if the information is not available.
     */
    public String getDataPath(ShardRouting shardRouting) {
        return dataPath.get(NodeAndShard.from(shardRouting));
    }

    public String getDataPath(NodeAndShard nodeAndShard) {
        return dataPath.get(nodeAndShard);
    }

    public Optional<Long> getShardDataSetSize(ShardId shardId) {
        return Optional.ofNullable(shardDataSetSizes.get(shardId));
    }

    /**
     * Returns the reserved space for each shard on the given node/path pair
     */
    public ReservedSpace getReservedSpace(String nodeId, String dataPath) {
        final ReservedSpace result = reservedSpace.get(new NodeAndPath(nodeId, dataPath));
        return result == null ? ReservedSpace.EMPTY : result;
    }

    public Map<String, ByteSizeValue> getMaxHeapSizePerNode() {
        return this.maxHeapSizePerNode;
    }

    public boolean nodeIsWriteLoadHotspotting(String nodeId) {
        return nodeIdsWriteLoadHotspotting.contains(nodeId);
    }

    /**
     * Return true if the shard has moved since the time ClusterInfo was created.
     */
    public boolean hasShardMoved(ShardRouting shardRouting) {
        // We use dataPath to find out whether a shard is allocated on a node.
        // TODO: DataPath is sent with disk usages but thread pool usage is sent separately so that local shard allocation
        // may change between the two calls.
        return getDataPath(shardRouting) == null;
    }

    /**
     * Method that incorporates the ShardId for the shard into a string that
     * includes a 'p' or 'r' depending on whether the shard is a primary.
     */
    public static String shardIdentifierFromRouting(ShardRouting shardRouting) {
        return shardIdentifierFromRouting(shardRouting.shardId(), shardRouting.primary());
    }

    public static String shardIdentifierFromRouting(ShardId shardId, boolean primary) {
        return shardId.toString() + "[" + (primary ? "p" : "r") + "]";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ClusterInfo that = (ClusterInfo) o;
        return leastAvailableSpaceUsage.equals(that.leastAvailableSpaceUsage)
            && mostAvailableSpaceUsage.equals(that.mostAvailableSpaceUsage)
            && shardSizes.equals(that.shardSizes)
            && shardDataSetSizes.equals(that.shardDataSetSizes)
            && dataPath.equals(that.dataPath)
            && reservedSpace.equals(that.reservedSpace)
            && nodeHeapMetrics.equals(that.nodeHeapMetrics)
            && estimatedShardHeapUsages.equals(that.estimatedShardHeapUsages)
            && defaultShardHeapUsageForShardsWithoutMetrics.equals(that.defaultShardHeapUsageForShardsWithoutMetrics)
            && nodeUsageStatsForThreadPools.equals(that.nodeUsageStatsForThreadPools)
            && shardWriteLoads.equals(that.shardWriteLoads)
            && maxHeapSizePerNode.equals(that.maxHeapSizePerNode)
            && nodeIdsWriteLoadHotspotting.equals(that.nodeIdsWriteLoadHotspotting)
            && nodeCacheSizeAndCommitments.equals(that.nodeCacheSizeAndCommitments)
            && shardCacheRequirements.equals(that.shardCacheRequirements)
            && hostedShardsPartitionSizeByNodeId.equals(that.hostedShardsPartitionSizeByNodeId)
            && shardSearchLaneRequirements.equals(that.shardSearchLaneRequirements)
            && shardSearchLoads.equals(that.shardSearchLoads)
            && searchCopyDemands.equals(that.searchCopyDemands)
            && nodeSearchCapacities.equals(that.nodeSearchCapacities)
            && perShardDemands.equals(that.perShardDemands)
            && coordinatorDemands.equals(that.coordinatorDemands)
            && searchCopyWindowDemands.equals(that.searchCopyWindowDemands);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            leastAvailableSpaceUsage,
            mostAvailableSpaceUsage,
            shardSizes,
            shardDataSetSizes,
            dataPath,
            reservedSpace,
            nodeHeapMetrics,
            estimatedShardHeapUsages,
            defaultShardHeapUsageForShardsWithoutMetrics,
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
            coordinatorDemands,
            searchCopyWindowDemands
        );
    }

    @Override
    public String toString() {
        return Strings.toTruncatedString(this, true, false);
    }

    // exposed for tests, computed here rather than exposing all the collections separately
    int getChunkCount() {
        return leastAvailableSpaceUsage.size() + shardSizes.size() + shardDataSetSizes.size() + dataPath.size() + reservedSpace.size() + 6;
    }

    public record NodeAndShard(String nodeId, ShardId shardId) implements Writeable {

        public NodeAndShard {
            Objects.requireNonNull(nodeId);
            Objects.requireNonNull(shardId);
        }

        public NodeAndShard(StreamInput in) throws IOException {
            this(in.readString(), new ShardId(in));
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(nodeId);
            shardId.writeTo(out);
        }

        public static NodeAndShard from(ShardRouting shardRouting) {
            return new NodeAndShard(shardRouting.currentNodeId(), shardRouting.shardId());
        }
    }

    /**
     * Represents a data path on a node
     */
    public record NodeAndPath(String nodeId, String path) implements Writeable {

        public NodeAndPath {
            Objects.requireNonNull(nodeId);
            Objects.requireNonNull(path);
        }

        public NodeAndPath(StreamInput in) throws IOException {
            this(in.readString(), in.readString());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(nodeId);
            out.writeString(path);
        }
    }

    /**
     * Represents the total amount of "reserved" space on a particular data path, together with the set of shards considered.
     */
    public record ReservedSpace(long total, Set<ShardId> shardIds) implements Writeable {

        public static final ReservedSpace EMPTY = new ReservedSpace(0, new HashSet<>());

        ReservedSpace(StreamInput in) throws IOException {
            this(in.readVLong(), in.readCollectionAsSet(ShardId::new));
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(total);
            out.writeCollection(shardIds);
        }

        public boolean containsShardId(ShardId shardId) {
            return shardIds.contains(shardId);
        }

        void toXContent(XContentBuilder builder, ToXContent.Params params) throws IOException {
            builder.field("total", total);
            builder.startArray("shards");
            {
                for (ShardId shardIdCursor : shardIds) {
                    shardIdCursor.toXContent(builder, params);
                }
            }
            builder.endArray(); // end "shards"
        }

        public static class Builder {
            private long total;
            private HashSet<ShardId> shardIds = new HashSet<>();

            public ReservedSpace build() {
                assert shardIds != null : "already built";
                final ReservedSpace reservedSpace = new ReservedSpace(total, shardIds);
                shardIds = null;
                return reservedSpace;
            }

            public Builder add(ShardId shardId, long reservedBytes) {
                assert shardIds != null : "already built";
                assert reservedBytes >= 0 : reservedBytes;
                shardIds.add(shardId);
                total += reservedBytes;
                return this;
            }
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private Map<String, DiskUsage> leastAvailableSpaceUsage = Map.of();
        private Map<String, DiskUsage> mostAvailableSpaceUsage = Map.of();
        private Map<String, Long> shardSizes = Map.of();
        private Map<ShardId, Long> shardDataSetSizes = Map.of();
        private Map<NodeAndShard, String> dataPath = Map.of();
        private Map<NodeAndPath, ReservedSpace> reservedSpace = Map.of();
        private Map<String, NodeHeapMetrics> nodeHeapMetrics = Map.of();
        private Map<ShardId, ShardAndIndexHeapUsage> estimatedShardHeapUsages = Map.of();
        private ShardAndIndexHeapUsage defaultShardHeapUsageForShardsWithoutMetrics = ShardAndIndexHeapUsage.ZERO;
        private Map<String, NodeUsageStatsForThreadPools> nodeUsageStatsForThreadPools = Map.of();
        private Map<ShardId, Double> shardWriteLoads = Map.of();
        private Map<String, ByteSizeValue> maxHeapSizePerNode = Map.of();
        private Set<String> nodeIdsWriteLoadHotspotting = Set.of();
        private Map<String, NodeCacheSizeAndCommitments> nodeCacheSizeAndCommitments = Map.of();
        private Map<ShardId, BoostedAndUnboostedCacheRequirements> shardCacheRequirements = Map.of();
        private Map<String, Long> hostedShardsPartitionSizeByNodeId = Map.of();
        private Map<ShardId, Double> shardSearchLaneRequirements = Map.of();
        private Map<ShardId, Double> shardSearchLoads = Map.of();
        private Map<NodeAndShard, SearchCopyDemand> searchCopyDemands = Map.of();
        private Map<String, NodeSearchCapacity> nodeSearchCapacities = Map.of();
        private Map<ShardId, SearchCopyDemand> perShardDemands = Map.of();
        private Map<Index, SearchCopyDemand> coordinatorDemands = Map.of();
        private Map<NodeAndShard, Map<String, SearchCopyDemand>> searchCopyWindowDemands = Map.of();
        // Derived from dataPath, carried over by toBuilder(); null means compute at build time
        private Map<ShardId, Set<String>> shardToNodeIds;
        // Derived from the shard heap estimates, carried over by toBuilder(); null means compute at build time
        private IndexHeapUsages estimatedIndexHeapUsages;

        public ClusterInfo build() {
            return new ClusterInfo(
                leastAvailableSpaceUsage,
                mostAvailableSpaceUsage,
                shardSizes,
                shardDataSetSizes,
                dataPath,
                reservedSpace,
                nodeHeapMetrics,
                estimatedShardHeapUsages,
                defaultShardHeapUsageForShardsWithoutMetrics,
                nodeUsageStatsForThreadPools,
                shardWriteLoads,
                maxHeapSizePerNode,
                nodeIdsWriteLoadHotspotting,
                shardToNodeIds != null ? shardToNodeIds : computeShardToNodeIds(dataPath),
                nodeCacheSizeAndCommitments,
                shardCacheRequirements,
                hostedShardsPartitionSizeByNodeId,
                shardSearchLaneRequirements,
                shardSearchLoads,
                searchCopyDemands,
                nodeSearchCapacities,
                perShardDemands,
                coordinatorDemands,
                searchCopyWindowDemands,
                estimatedIndexHeapUsages != null
                    ? estimatedIndexHeapUsages
                    : IndexHeapUsages.of(estimatedShardHeapUsages, defaultShardHeapUsageForShardsWithoutMetrics)
            );
        }

        public Builder defaultShardHeapUsageForShardsWithoutMetrics(ShardAndIndexHeapUsage defaultShardHeapUsageForShardsWithoutMetrics) {
            if (defaultShardHeapUsageForShardsWithoutMetrics != this.defaultShardHeapUsageForShardsWithoutMetrics) {
                this.estimatedIndexHeapUsages = null;
            }
            this.defaultShardHeapUsageForShardsWithoutMetrics = defaultShardHeapUsageForShardsWithoutMetrics;
            return this;
        }

        public Builder leastAvailableSpaceUsage(Map<String, DiskUsage> leastAvailableSpaceUsage) {
            this.leastAvailableSpaceUsage = leastAvailableSpaceUsage;
            return this;
        }

        public Builder mostAvailableSpaceUsage(Map<String, DiskUsage> mostAvailableSpaceUsage) {
            this.mostAvailableSpaceUsage = mostAvailableSpaceUsage;
            return this;
        }

        public Builder shardSizes(Map<String, Long> shardSizes) {
            this.shardSizes = shardSizes;
            return this;
        }

        public Builder shardDataSetSizes(Map<ShardId, Long> shardDataSetSizes) {
            this.shardDataSetSizes = shardDataSetSizes;
            return this;
        }

        public Builder dataPath(Map<NodeAndShard, String> dataPath) {
            if (dataPath != this.dataPath) {
                this.shardToNodeIds = null;
            }
            this.dataPath = dataPath;
            return this;
        }

        public Builder reservedSpace(Map<NodeAndPath, ReservedSpace> reservedSpace) {
            this.reservedSpace = reservedSpace;
            return this;
        }

        public Builder nodeHeapMetrics(Map<String, NodeHeapMetrics> nodeHeapMetrics) {
            this.nodeHeapMetrics = nodeHeapMetrics;
            return this;
        }

        public Builder estimatedShardHeapUsages(Map<ShardId, ShardAndIndexHeapUsage> estimatedShardHeapUsages) {
            if (estimatedShardHeapUsages != this.estimatedShardHeapUsages) {
                this.estimatedIndexHeapUsages = null;
            }
            this.estimatedShardHeapUsages = estimatedShardHeapUsages;
            return this;
        }

        public Builder nodeUsageStatsForThreadPools(Map<String, NodeUsageStatsForThreadPools> nodeUsageStatsForThreadPools) {
            this.nodeUsageStatsForThreadPools = nodeUsageStatsForThreadPools;
            return this;
        }

        public Builder shardWriteLoads(Map<ShardId, Double> shardWriteLoads) {
            this.shardWriteLoads = shardWriteLoads;
            return this;
        }

        public Builder maxHeapSizePerNode(Map<String, ByteSizeValue> maxHeapSizePerNode) {
            this.maxHeapSizePerNode = maxHeapSizePerNode;
            return this;
        }

        public Builder nodeIdsWriteLoadHotspotting(Set<String> nodeIdsWriteLoadHotspotting) {
            this.nodeIdsWriteLoadHotspotting = nodeIdsWriteLoadHotspotting;
            return this;
        }

        public Builder shardCacheRequirements(Map<ShardId, BoostedAndUnboostedCacheRequirements> shardCacheRequirements) {
            this.shardCacheRequirements = shardCacheRequirements;
            return this;
        }

        public Builder nodeCacheSizeAndCommitments(Map<String, NodeCacheSizeAndCommitments> nodeCacheSizeAndCommitments) {
            this.nodeCacheSizeAndCommitments = nodeCacheSizeAndCommitments;
            return this;
        }

        public Builder hostedShardsPartitionSizeByNodeId(Map<String, Long> hostedShardsPartitionSizeByNodeId) {
            this.hostedShardsPartitionSizeByNodeId = hostedShardsPartitionSizeByNodeId;
            return this;
        }

        public Builder shardSearchLaneRequirements(Map<ShardId, Double> shardSearchLaneRequirements) {
            this.shardSearchLaneRequirements = shardSearchLaneRequirements;
            return this;
        }

        public Builder shardSearchLoads(Map<ShardId, Double> shardSearchLoads) {
            this.shardSearchLoads = shardSearchLoads;
            return this;
        }

        public Builder searchCopyDemands(Map<NodeAndShard, SearchCopyDemand> searchCopyDemands) {
            this.searchCopyDemands = searchCopyDemands;
            return this;
        }

        public Builder nodeSearchCapacities(Map<String, NodeSearchCapacity> nodeSearchCapacities) {
            this.nodeSearchCapacities = nodeSearchCapacities;
            return this;
        }

        public Builder perShardDemands(Map<ShardId, SearchCopyDemand> perShardDemands) {
            this.perShardDemands = perShardDemands;
            return this;
        }

        public Builder coordinatorDemands(Map<Index, SearchCopyDemand> coordinatorDemands) {
            this.coordinatorDemands = coordinatorDemands;
            return this;
        }

        public Builder searchCopyWindowDemands(Map<NodeAndShard, Map<String, SearchCopyDemand>> searchCopyWindowDemands) {
            this.searchCopyWindowDemands = searchCopyWindowDemands;
            return this;
        }
    }
}
