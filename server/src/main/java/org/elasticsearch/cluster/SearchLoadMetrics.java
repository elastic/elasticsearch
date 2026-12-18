/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.elasticsearch.cluster.ClusterInfo.NodeAndShard;
import org.elasticsearch.index.shard.ShardId;

import java.util.Map;

/**
 * The search demand of a specific search copy, the search demand of a shard (the sum of all search copies)
 * and the search capacity of each node
 */
public record SearchLoadMetrics(
    Map<NodeAndShard, SearchCopyDemand> searchCopyDemands,
    Map<String, NodeSearchCapacity> nodeSearchCapacities,
    Map<ShardId, SearchCopyDemand> perShardDemands
) {

    public static final SearchLoadMetrics EMPTY = new SearchLoadMetrics(Map.of(), Map.of(), Map.of());

    public SearchLoadMetrics {
        searchCopyDemands = Map.copyOf(searchCopyDemands);
        nodeSearchCapacities = Map.copyOf(nodeSearchCapacities);
        perShardDemands = Map.copyOf(perShardDemands);
    }

    /**
     * Search load metrics with no per-shard demand.
     */
    public SearchLoadMetrics(Map<NodeAndShard, SearchCopyDemand> searchCopyDemands, Map<String, NodeSearchCapacity> nodeSearchCapacities) {
        this(searchCopyDemands, nodeSearchCapacities, Map.of());
    }
}
