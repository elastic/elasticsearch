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

    static final String HITS = "es.esql.external.cache.hits.total";
    static final String MISSES = "es.esql.external.cache.misses.total";
    static final String READ_BYTES = "es.esql.external.cache.read_bytes.total";
    static final String FILL_BYTES = "es.esql.external.cache.fill_bytes.total";
    static final String FILL_REQUESTS = "es.esql.external.cache.fill_requests.total";
    static final String FILLS_REFUSED_FOR_HEAP = "es.esql.external.cache.fills_refused_for_heap.total";
    static final String FALLBACKS = "es.esql.external.cache.fallbacks.total";
    static final String PASSED_THROUGH = "es.esql.external.cache.passed_through.total";
    static final String STREAMS_OPENED = "es.esql.external.cache.streams_opened.total";
    static final String EVICTIONS = "es.esql.external.cache.evictions.total";
    static final String SIZE = "es.esql.external.cache.size";

    /** Which entry point a hit or miss came through: {@code async} or {@code blocking}. */
    static final String READ_PATH = "es_esql_cache_read_path";
    /** Why a read did not go through the cache. */
    static final String REASON = "es_esql_cache_reason";

    private DatasetByteCacheMetrics() {}

    static void register(MeterRegistry registry, DatasetByteCache cache) {
        DatasetByteCache.Counters c = cache.counters();
        registry.registerLongsAsyncCounter(
            HITS,
            "Reads through the ES|QL external byte cache that found all their bytes in it",
            "count",
            () -> List.of(byPath(c.asyncHits, "async"), byPath(c.blockingHits, "blocking"))
        );
        registry.registerLongsAsyncCounter(
            MISSES,
            "Reads through the ES|QL external byte cache that had to fetch some of their bytes",
            "count",
            () -> List.of(byPath(c.asyncMisses, "async"), byPath(c.blockingMisses, "blocking"))
        );
        registry.registerLongAsyncCounter(READ_BYTES, "Bytes read from the ES|QL external byte cache", "bytes", c.readBytes::sum);
        registry.registerLongAsyncCounter(
            FILL_BYTES,
            "Bytes fetched from storage into the ES|QL external byte cache",
            "bytes",
            c.fillBytes::sum
        );
        registry.registerLongAsyncCounter(
            FILL_REQUESTS,
            "Storage requests the ES|QL external byte cache made to fill itself",
            "count",
            c.fillRequests::sum
        );
        registry.registerLongAsyncCounter(
            FILLS_REFUSED_FOR_HEAP,
            "Async fills of the ES|QL external byte cache refused because fills in flight held their heap share",
            "count",
            c.fillsRefusedForHeap::sum
        );
        registry.registerLongAsyncCounter(
            FALLBACKS,
            "Reads the ES|QL external byte cache could not serve and sent to storage instead",
            "count",
            c.fallbacks::sum
        );
        registry.registerLongsAsyncCounter(
            PASSED_THROUGH,
            "Reads that did not go through the ES|QL external byte cache",
            "count",
            () -> List.of(
                byReason(c.notCacheable, "not_cacheable"),
                byReason(c.streamsTooLarge, "stream_too_large"),
                byReason(c.passedThroughOnFillThread, "on_fill_thread")
            )
        );
        registry.registerLongAsyncCounter(
            STREAMS_OPENED,
            "Streams opened over the ES|QL external byte cache",
            "count",
            c.streamsOpened::sum
        );
        registry.registerLongAsyncCounter(
            EVICTIONS,
            "Regions evicted from the ES|QL external byte cache",
            "count",
            () -> cache.service().getStats().evictCount()
        );
        registry.registerLongAsyncGauge(SIZE, "Size of the ES|QL external byte cache file", "bytes", () -> cache.service().getCacheSize());
    }

    private static LongWithAttributes byPath(LongAdder counter, String path) {
        return new LongWithAttributes(counter.sum(), Map.of(READ_PATH, path));
    }

    private static LongWithAttributes byReason(LongAdder counter, String reason) {
        return new LongWithAttributes(counter.sum(), Map.of(REASON, reason));
    }
}
