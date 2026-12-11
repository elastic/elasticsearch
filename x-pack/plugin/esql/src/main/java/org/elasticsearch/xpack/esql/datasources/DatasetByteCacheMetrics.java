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
    static final String FILLS_REJECTED = "es.esql.external.cache.fills_rejected.total";
    static final String FALLBACKS = "es.esql.external.cache.fallbacks.total";
    static final String PASSED_THROUGH = "es.esql.external.cache.passed_through.total";
    static final String STREAMS_OPENED = "es.esql.external.cache.streams_opened.total";
    static final String EVICTIONS = "es.esql.external.cache.evictions.total";
    static final String SIZE = "es.esql.external.cache.size";
    static final String STREAM_REQUESTS = "es.esql.external.cache.stream_requests.total";
    static final String STREAMS_FULLY_CACHED = "es.esql.external.cache.streams_fully_cached.total";
    static final String STREAM_BYTES_FROM_CACHE = "es.esql.external.cache.stream_bytes_from_cache.total";
    static final String STREAM_BYTES_FROM_STORE = "es.esql.external.cache.stream_bytes_from_store.total";
    static final String STREAM_PAD_BYTES = "es.esql.external.cache.stream_pad_bytes.total";
    static final String STREAM_SWITCHES_TO_STORE = "es.esql.external.cache.stream_switches_to_store.total";
    static final String STREAM_PARTIAL_READS_SKIPPED = "es.esql.external.cache.stream_partial_reads_skipped.total";
    static final String TEE_BYTES_DROPPED = "es.esql.external.cache.tee_bytes_dropped.total";
    static final String TEE_BYTES_ALREADY_CACHED = "es.esql.external.cache.tee_bytes_already_cached.total";
    static final String STREAM_HEAP = "es.esql.external.cache.stream_heap.size";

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
            "Storage requests made by reads that missed the ES|QL external byte cache",
            "count",
            c.fillRequests::sum
        );
        registry.registerLongAsyncCounter(
            FILLS_REFUSED_FOR_HEAP,
            "Misses of the ES|QL external byte cache not cached because the bytes waiting to be written held their heap share",
            "count",
            c.fillsRefusedForHeap::sum
        );
        registry.registerLongAsyncCounter(
            FILLS_REJECTED,
            "Misses of the ES|QL external byte cache not cached because the fill pool refused the write",
            "count",
            c.fillsRejected::sum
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
        registry.registerLongAsyncCounter(
            STREAM_REQUESTS,
            "Streams over the ES|QL external byte cache that opened their storage request",
            "count",
            c.streamRequests::sum
        );
        registry.registerLongAsyncCounter(
            STREAMS_FULLY_CACHED,
            "Streams over the ES|QL external byte cache that read from the cache and closed without a storage request",
            "count",
            c.streamsFullyCached::sum
        );
        registry.registerLongAsyncCounter(
            STREAM_BYTES_FROM_CACHE,
            "Bytes streams over the ES|QL external byte cache served from it",
            "bytes",
            c.streamBytesFromCache::sum
        );
        registry.registerLongAsyncCounter(
            STREAM_BYTES_FROM_STORE,
            "Bytes streams over the ES|QL external byte cache served from their storage request",
            "bytes",
            c.streamBytesFromStore::sum
        );
        registry.registerLongAsyncCounter(
            STREAM_PAD_BYTES,
            "Bytes streams over the ES|QL external byte cache read from storage only to cache whole pages",
            "bytes",
            c.streamPadBytes::sum
        );
        registry.registerLongAsyncCounter(
            STREAM_SWITCHES_TO_STORE,
            "Streams over the ES|QL external byte cache that served a cached prefix and then opened their storage request",
            "count",
            c.streamSwitchesToStore::sum
        );
        registry.registerLongAsyncCounter(
            STREAM_PARTIAL_READS_SKIPPED,
            "Streams over the ES|QL external byte cache that left a partly cached chunk to their storage request because the cache file "
                + "was being written",
            "count",
            c.streamPartialReadsSkipped::sum
        );
        registry.registerLongsAsyncCounter(
            TEE_BYTES_DROPPED,
            "Bytes streams over the ES|QL external byte cache read from storage and did not cache",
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
            "Bytes streams over the ES|QL external byte cache read from storage that were cached already or being filled",
            "bytes",
            c.teeBytesAlreadyCached::sum
        );
        registry.registerLongAsyncGauge(
            STREAM_HEAP,
            "Heap held by stream chunks waiting to be written to the ES|QL external byte cache",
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
