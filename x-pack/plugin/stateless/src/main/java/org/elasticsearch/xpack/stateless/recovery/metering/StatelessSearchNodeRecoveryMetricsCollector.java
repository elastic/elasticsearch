/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery.metering;

import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;

import java.util.Map;

/// Collects recovery metrics specific to search nodes in stateless deployments.
///
/// Extends [StatelessRecoveryMetricsCollector] to track bytes pulled from indexing nodes and bytes prefetched
/// (from both the object store and indexing nodes) during recovery, which are unique to search nodes.
public class StatelessSearchNodeRecoveryMetricsCollector extends StatelessRecoveryMetricsCollector {

    public static final String RECOVERY_BYTES_WARMED_FROM_INDEXING_METRIC = "es.recovery.shard.indexing_node.bytes_warmed.total";
    public static final String RECOVERY_BYTES_READ_FROM_INDEXING_METRIC = "es.recovery.shard.indexing_node.bytes_read.total";
    public static final String RECOVERY_BYTES_PREFETCHED_FROM_OBJECT_STORE_METRIC = "es.recovery.shard.object_store.bytes_prefetched.total";
    public static final String RECOVERY_BYTES_PREFETCHED_FROM_INDEXING_METRIC = "es.recovery.shard.indexing_node.bytes_prefetched.total";

    private final LongCounter shardRecoveryTotalBytesReadFromIndexingMetric;
    private final LongCounter shardRecoveryTotalBytesWarmedFromIndexingMetric;
    private final LongCounter shardRecoveryTotalBytesPrefetchedFromObjectStoreMetric;
    private final LongCounter shardRecoveryTotalBytesPrefetchedFromIndexingMetric;

    public StatelessSearchNodeRecoveryMetricsCollector(MeterRegistry meterRegistry) {
        super(meterRegistry);
        shardRecoveryTotalBytesReadFromIndexingMetric = meterRegistry.registerLongCounter(
            RECOVERY_BYTES_READ_FROM_INDEXING_METRIC,
            "Bytes read from indexing node during the shard recovery",
            "bytes"
        );
        shardRecoveryTotalBytesWarmedFromIndexingMetric = meterRegistry.registerLongCounter(
            RECOVERY_BYTES_WARMED_FROM_INDEXING_METRIC,
            "Bytes warmed from indexing node during the shard recovery",
            "bytes"
        );
        shardRecoveryTotalBytesPrefetchedFromObjectStoreMetric = meterRegistry.registerLongCounter(
            RECOVERY_BYTES_PREFETCHED_FROM_OBJECT_STORE_METRIC,
            "Bytes prefetched from object store during the shard recovery",
            "bytes"
        );
        shardRecoveryTotalBytesPrefetchedFromIndexingMetric = meterRegistry.registerLongCounter(
            RECOVERY_BYTES_PREFETCHED_FROM_INDEXING_METRIC,
            "Bytes prefetched from indexing node during the shard recovery",
            "bytes"
        );
    }

    @Override
    protected void updateMetrics(final IndexShard indexShard, final Store store, final Map<String, Object> metricLabels) {
        super.updateMetrics(indexShard, store, metricLabels);
        assert indexShard.routingEntry().isPromotableToPrimary() == false
            : "Index shard is promotable to primary, but this recovery metrics collector is only for search nodes";
        final SearchDirectory searchDirectory = SearchDirectory.unwrapDirectory(store.directory());
        shardRecoveryTotalBytesReadFromIndexingMetric.incrementBy(searchDirectory.totalBytesReadFromIndexing(), metricLabels);
        shardRecoveryTotalBytesWarmedFromIndexingMetric.incrementBy(searchDirectory.totalBytesWarmedFromIndexing(), metricLabels);
        shardRecoveryTotalBytesPrefetchedFromObjectStoreMetric.incrementBy(
            searchDirectory.totalBytesPrefetchedFromObjectStore(),
            metricLabels
        );
        shardRecoveryTotalBytesPrefetchedFromIndexingMetric.incrementBy(searchDirectory.totalBytesPrefetchedFromIndexing(), metricLabels);
    }
}
