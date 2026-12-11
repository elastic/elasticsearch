/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;

import java.util.HashMap;
import java.util.Map;

/**
 * The heap each index contributes to a node hosting it. Mapping updates can reach shards at different times, so use the largest
 * reported estimate to avoid underestimating the index overhead when a shard's metrics are missing or stale. An index with no
 * reported shard metrics uses the default index overhead.
 */
record IndexHeapUsages(Map<Index, Long> perIndex, long defaultIndexHeapUsage) {

    IndexHeapUsages {
        perIndex = Map.copyOf(perIndex);
    }

    static IndexHeapUsages of(ShardHeapUsageEstimates shardHeapUsageEstimates) {
        return of(shardHeapUsageEstimates.perShard(), shardHeapUsageEstimates.defaultForShardsWithoutMetrics());
    }

    static IndexHeapUsages of(Map<ShardId, ShardAndIndexHeapUsage> perShard, ShardAndIndexHeapUsage defaultForShardsWithoutMetrics) {
        final Map<Index, Long> perIndex = new HashMap<>();
        perShard.forEach((shardId, usage) -> perIndex.merge(shardId.getIndex(), usage.indexHeapUsageBytes(), Math::max));
        return new IndexHeapUsages(perIndex, defaultForShardsWithoutMetrics.indexHeapUsageBytes());
    }

    long get(Index index) {
        return perIndex.getOrDefault(index, defaultIndexHeapUsage);
    }
}
