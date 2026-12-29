/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/// A [TimeoutEvaluation] is recorded for every `searchRecoveryTimeout` call: the initial plan and each re-evaluation.
public class RecordingSearchRecoveryTimeoutCalculationService extends SearchRecoveryTimeoutCalculationService {

    private final List<TimeoutEvaluation> evaluations = new CopyOnWriteArrayList<>();

    public RecordingSearchRecoveryTimeoutCalculationService(
        StatelessSharedBlobCacheService cacheService,
        ThreadPool threadPool,
        ClusterSettings clusterSettings,
        Settings nodeSettings,
        ByteSizeValue maxHeap
    ) {
        super(cacheService, threadPool, clusterSettings, nodeSettings, maxHeap, TelemetryProvider.NOOP);
    }

    /// Every evaluation recorded so far, oldest first.
    public List<TimeoutEvaluation> evaluations() {
        return List.copyOf(evaluations);
    }

    @Override
    public SearchRecoveryTimeout searchRecoveryTimeout(
        ClusterState state,
        IndexShard indexShard,
        long bytesToWarm,
        @Nullable SearchRecoveryTimeout previous,
        SourceShardWarmingInfo sourceShardWarmingInfo
    ) {
        final var plan = super.searchRecoveryTimeout(state, indexShard, bytesToWarm, previous, sourceShardWarmingInfo);
        evaluations.add(
            new TimeoutEvaluation(
                indexShard.shardId(),
                bytesToWarm,
                plan,
                sourceShardWarmingInfo.get(sourceShardWarmingInfo.shutdownSignalTimestamp()).orElse(null)
            )
        );
        return plan;
    }
}
