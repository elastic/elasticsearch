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
    static final String STREAMS_OPENED = "es.esql.datasources.byte_cache.streams_opened.total";
    static final String EVICTIONS = "es.esql.datasources.byte_cache.evictions.total";
    static final String SIZE = "es.esql.datasources.byte_cache.size";
    static final String STREAM_REQUESTS = "es.esql.datasources.byte_cache.stream_requests.total";
    static final String STREAMS_WITHOUT_REQUEST = "es.esql.datasources.byte_cache.streams_without_request.total";
    static final String STREAM_BYTES_FROM_CACHE = "es.esql.datasources.byte_cache.stream_bytes_from_cache.total";
    static final String STREAM_BYTES_FROM_STORE = "es.esql.datasources.byte_cache.stream_bytes_from_store.total";
    static final String STREAM_PAD_BYTES = "es.esql.datasources.byte_cache.stream_pad_bytes.total";
    static final String STREAM_SWITCHES_TO_STORE = "es.esql.datasources.byte_cache.stream_switches_to_store.total";
    static final String STREAM_PARTIAL_READS_SKIPPED = "es.esql.datasources.byte_cache.stream_partial_reads_skipped.total";
    static final String TEE_BYTES_DROPPED = "es.esql.datasources.byte_cache.tee_bytes_dropped.total";
    static final String TEE_BYTES_ALREADY_CACHED = "es.esql.datasources.byte_cache.tee_bytes_already_cached.total";
    static final String STREAM_HEAP = "es.esql.datasources.byte_cache.stream_heap.size";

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
            () -> List.of(byReason(c.notCacheable, "not_cacheable"), byReason(c.streamsTooLarge, "stream_too_large"))
        );
        registry.registerLongAsyncCounter(
            STREAMS_OPENED,
            "Streams opened over the ES|QL dataset byte cache",
            "count",
            c.streamsOpened::sum
        );
        registry.registerLongAsyncCounter(
            EVICTIONS,
            "Regions evicted from the ES|QL dataset byte cache",
            "count",
            () -> cache.service().getStats().evictCount()
        );
        registry.registerLongAsyncGauge(SIZE, "Size of the ES|QL dataset byte cache file", "bytes", () -> cache.service().getCacheSize());
        registry.registerLongAsyncCounter(
            STREAM_REQUESTS,
            "Streams over the ES|QL dataset byte cache that opened their storage request",
            "count",
            c.streamRequests::sum
        );
        registry.registerLongAsyncCounter(
            STREAMS_WITHOUT_REQUEST,
            "Streams that read from the cache and were closed without a storage request",
            "count",
            c.streamsWithoutRequest::sum
        );
        registry.registerLongAsyncCounter(
            STREAM_BYTES_FROM_CACHE,
            "Bytes streams over the ES|QL dataset byte cache served from it",
            "bytes",
            c.streamBytesFromCache::sum
        );
        registry.registerLongAsyncCounter(
            STREAM_BYTES_FROM_STORE,
            "Bytes streams over the ES|QL dataset byte cache served from their storage request",
            "bytes",
            c.streamBytesFromStore::sum
        );
        registry.registerLongAsyncCounter(
            STREAM_PAD_BYTES,
            "Bytes streams over the ES|QL dataset byte cache read from storage only to cache whole pages",
            "bytes",
            c.streamPadBytes::sum
        );
        registry.registerLongAsyncCounter(
            STREAM_SWITCHES_TO_STORE,
            "Streams over the ES|QL dataset byte cache that served a cached prefix and then opened their storage request",
            "count",
            c.streamSwitchesToStore::sum
        );
        registry.registerLongAsyncCounter(
            STREAM_PARTIAL_READS_SKIPPED,
            "Chunks that were partly cached and were read from storage because a write to the ES|QL dataset byte cache was in flight",
            "count",
            c.streamPartialReadsSkipped::sum
        );
        registry.registerLongsAsyncCounter(
            TEE_BYTES_DROPPED,
            "Bytes streams over the ES|QL dataset byte cache read from storage and did not cache",
            "bytes",
            () -> List.of(
                byReason(c.teeDroppedForHeap, "heap"),
                byReason(c.teeDroppedRejected, "rejected"),
                byReason(c.teeDroppedWriteFailed, "write_failed"),
                byReason(c.teeDroppedPartialPage, "partial_page")
            )
        );
        registry.registerLongAsyncCounter(
            TEE_BYTES_ALREADY_CACHED,
            "Bytes streams over the ES|QL dataset byte cache read from storage that were cached already or being filled",
            "bytes",
            c.teeBytesAlreadyCached::sum
        );
        registry.registerLongAsyncGauge(
            STREAM_HEAP,
            "Heap held by stream chunks waiting to be written to the ES|QL dataset byte cache",
            "bytes",
            cache::streamHeapInUse
        );
    }

    private static LongWithAttributes byPath(LongAdder counter, String path) {
        return new LongWithAttributes(counter.sum(), Map.of(READ_PATH, path));
    }

    private static LongWithAttributes byReason(LongAdder counter, String reason) {
        return new LongWithAttributes(counter.sum(), Map.of(REASON, reason));
    }
}
