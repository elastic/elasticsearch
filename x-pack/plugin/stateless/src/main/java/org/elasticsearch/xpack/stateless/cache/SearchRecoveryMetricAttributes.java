/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeout.TimeoutContext;

import java.util.Map;

/// The attributes that break down the histograms of a search shard recovery,
/// [SearchRecoveryWarmingWaitService#DURATION_METRIC] and
/// [SearchRecoveryWarmingWaitService#WARM_DURATION_METRIC], kept together so that both break down the same way.
///
/// @param outcome why the recovery stopped waiting for warming, or [SearchRecoveryWaitOutcome#NO_WAIT] if it never waited
/// @param timeoutContext what the recovery's wait timeout was based on
/// @param shardSizeBucket the bucket of the shard's data set size, see [#shardSizeBucket]
public record SearchRecoveryMetricAttributes(SearchRecoveryWaitOutcome outcome, TimeoutContext timeoutContext, String shardSizeBucket) {

    public static final String OUTCOME_ATTRIBUTE_KEY = "es_search_recovery_wait_outcome";
    static final String TIMEOUT_CONTEXT_ATTRIBUTE_KEY = "es_search_recovery_timeout_context";
    static final String SHARD_SIZE_ATTRIBUTE_KEY = "es_shard_size";
    static final String METRIC_ATTRIBUTES_DESCRIPTION = "the ["
        + OUTCOME_ATTRIBUTE_KEY
        + "] wait outcome, the ["
        + TIMEOUT_CONTEXT_ATTRIBUTE_KEY
        + "] timeout context and the ["
        + SHARD_SIZE_ATTRIBUTE_KEY
        + "] shard data set size bucket";

    private static final long SHARD_SIZE_100MIB = ByteSizeUnit.MB.toBytes(100);
    private static final long SHARD_SIZE_1GIB = ByteSizeUnit.GB.toBytes(1);
    private static final long SHARD_SIZE_10GIB = ByteSizeUnit.GB.toBytes(10);
    private static final long SHARD_SIZE_50GIB = ByteSizeUnit.GB.toBytes(50);

    /// The attributes of a search recovery that does not wait for warming, as the map that the metrics are recorded with.
    static Map<String, Object> noWaitAsMap(TimeoutContext timeoutContext, long dataSetSizeInBytes) {
        return new SearchRecoveryMetricAttributes(SearchRecoveryWaitOutcome.NO_WAIT, timeoutContext, shardSizeBucket(dataSetSizeInBytes))
            .toMap();
    }

    /// Buckets the data set size of a shard, rather than reporting it as is, to keep the number of distinct attribute values small.
    static String shardSizeBucket(long dataSetSizeInBytes) {
        assert dataSetSizeInBytes >= 0 : "was " + dataSetSizeInBytes;
        if (dataSetSizeInBytes <= SHARD_SIZE_100MIB) {
            return "<=100MiB";
        } else if (dataSetSizeInBytes <= SHARD_SIZE_1GIB) {
            return "<=1GiB";
        } else if (dataSetSizeInBytes <= SHARD_SIZE_10GIB) {
            return "<=10GiB";
        } else if (dataSetSizeInBytes <= SHARD_SIZE_50GIB) {
            return "<=50GiB";
        } else {
            return ">50GiB";
        }
    }

    Map<String, Object> toMap() {
        return Map.of(
            OUTCOME_ATTRIBUTE_KEY,
            outcome.name(),
            TIMEOUT_CONTEXT_ATTRIBUTE_KEY,
            timeoutContext.name(),
            SHARD_SIZE_ATTRIBUTE_KEY,
            shardSizeBucket
        );
    }
}
