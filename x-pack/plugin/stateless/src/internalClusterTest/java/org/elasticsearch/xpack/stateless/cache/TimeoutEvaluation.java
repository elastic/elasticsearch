/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;

/// A single [SearchRecoveryTimeoutCalculationService#searchRecoveryTimeout] call, tagged with the shard, data volume and the
/// source's shard warming info as it was when the plan was computed (`null` if none had arrived).
public record TimeoutEvaluation(
    ShardId shardId,
    long totalBytesToWarm,
    SearchRecoveryTimeout plan,
    @Nullable SourceShardWarmingInfo.WarmingInfo sourceShardWarmingInfo
) {}
