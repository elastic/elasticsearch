/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.telemetry.metric.LongWithAttributes;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/**
 * Reports what the {@link DatasetByteCache} did to the node's meter registry. Every instrument is asynchronous and reads the cache's
 * counters when the registry collects, so the read path does no more than it does without metrics. The names are the cache's own: the
 * {@code es.blob_cache.*} names of the blob cache it is built on belong to searchable snapshots and stateless, which may run on the
 * same node. The hit rate is {@link #HITS} over {@link #HITS} plus {@link #MISSES}.
 */
final class DatasetByteCacheMetrics {

    static final String HITS = "es.esql.datasources.byte_cache.hits.total";
    static final String MISSES = "es.esql.datasources.byte_cache.misses.total";
    static final String READ_BYTES = "es.esql.datasources.byte_cache.read_bytes.total";
    static final String FILL_BYTES = "es.esql.datasources.byte_cache.fill_bytes.total";
    static final String FILL_REQUESTS = "es.esql.datasources.byte_cache.fill_requests.total";
    static final String FILLS_REFUSED_FOR_HEAP = "es.esql.datasources.byte_cache.fills_refused_for_heap.total";
    static final String FILLS_REJECTED = "es.esql.datasources.byte_cache.fills_rejected.total";
    static final String PASSED_THROUGH = "es.esql.datasources.byte_cache.passed_through.total";
    static final String EVICTIONS = "es.esql.datasources.byte_cache.evictions.total";
    static final String SIZE = "es.esql.datasources.byte_cache.size";

    /** Which entry point a hit or miss came through: {@code async} or {@code blocking}. */
    static final String READ_PATH = "es_esql_cache_read_path";
    /** Why a read did not go through the cache. */
    static final String REASON = "es_esql_cache_reason";

    private DatasetByteCacheMetrics() {}

    static void register(MeterRegistry registry, DatasetByteCache cache) {
        DatasetByteCache.Counters c = cache.counters();
        registry.registerLongsAsyncCounter(
            HITS,
            "Reads through the ES|QL dataset byte cache that found all their bytes in it",
            "count",
            () -> List.of(byPath(c.asyncHits, "async"), byPath(c.blockingHits, "blocking"))
        );
        registry.registerLongsAsyncCounter(
            MISSES,
            "Reads through the ES|QL dataset byte cache that had to fetch some of their bytes",
            "count",
            () -> List.of(byPath(c.asyncMisses, "async"), byPath(c.blockingMisses, "blocking"))
        );
        registry.registerLongAsyncCounter(
            READ_BYTES,
            "Bytes readers were served from the ES|QL dataset byte cache",
            "bytes",
            c.readBytes::sum
        );
        registry.registerLongAsyncCounter(
            FILL_BYTES,
            "Bytes fetched from storage into the ES|QL dataset byte cache",
            "bytes",
            c.fillBytes::sum
        );
        registry.registerLongAsyncCounter(
            FILL_REQUESTS,
            "Storage requests made by reads that missed the ES|QL dataset byte cache",
            "count",
            c.fillRequests::sum
        );
        registry.registerLongAsyncCounter(
            FILLS_REFUSED_FOR_HEAP,
            "Misses of the ES|QL dataset byte cache not cached because the bytes waiting to be written held their heap share",
            "count",
            c.fillsRefusedForHeap::sum
        );
        registry.registerLongAsyncCounter(
            FILLS_REJECTED,
            "Misses of the ES|QL dataset byte cache not cached because the fill pool refused the write",
            "count",
            c.fillsRejected::sum
        );
        registry.registerLongsAsyncCounter(
            PASSED_THROUGH,
            "Reads that did not go through the ES|QL dataset byte cache",
            "count",
            () -> List.of(byReason(c.notCacheable, "not_cacheable"))
        );
        registry.registerLongAsyncCounter(
            EVICTIONS,
            "Regions evicted from the ES|QL dataset byte cache",
            "count",
            () -> cache.service().getStats().evictCount()
        );
        registry.registerLongAsyncGauge(SIZE, "Size of the ES|QL dataset byte cache file", "bytes", () -> cache.service().getCacheSize());
    }

    private static LongWithAttributes byPath(LongAdder counter, String path) {
        return new LongWithAttributes(counter.sum(), Map.of(READ_PATH, path));
    }

    private static LongWithAttributes byReason(LongAdder counter, String reason) {
        return new LongWithAttributes(counter.sum(), Map.of(REASON, reason));
    }
}
