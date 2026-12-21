/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.rest.action.search;

import org.elasticsearch.action.search.SearchRequestAttributesExtractor;
import org.elasticsearch.index.store.CacheMissWaitMetrics;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.index.store.StoreMetrics;
import org.elasticsearch.telemetry.metric.DoubleHistogram;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.telemetry.metric.MetricAttributeSchema;
import org.elasticsearch.telemetry.metric.MetricAttributeSchema.Attribute;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.action.search.SearchRequestAttributesExtractor.SEARCH_ATTRIBUTES;

/**
 * Container class for aggregated metrics about search responses.
 */
public class SearchResponseMetrics {

    public enum ResponseCountTotalStatus {
        SUCCESS("success"),
        PARTIAL_FAILURE("partial_failure"),
        FAILURE("failure");

        private final String displayName;

        ResponseCountTotalStatus(String displayName) {
            this.displayName = displayName;
        }

        public String getDisplayName() {
            return displayName;
        }
    }

    public static final String RESPONSE_COUNT_TOTAL_STATUS_ATTRIBUTE_NAME = "response_status";

    /** The attributes of {@link #RESPONSE_COUNT_TOTAL_COUNTER_NAME}: those of the search and how it ended. */
    public static final MetricAttributeSchema RESPONSE_COUNT_ATTRIBUTES = SEARCH_ATTRIBUTES.with(
        "search_response_count",
        Attribute.of(
            RESPONSE_COUNT_TOTAL_STATUS_ATTRIBUTE_NAME,
            Arrays.stream(ResponseCountTotalStatus.values()).map(ResponseCountTotalStatus::getDisplayName).toList()
        )
    );

    /**
     * Upper-inclusive bucket boundaries for {@link #STORE_BYTES_READ_HISTOGRAM_NAME}: zero, then every power of two from 1 KiB to
     * 4 TiB. The default boundaries stop at 128 KiB, well below what a search typically reads. Each bucket holds the values above
     * the previous boundary, up to and including its own:
     * <ul>
     *     <li>0</li>
     *     <li>1 KiB, 2 KiB, 4 KiB, 8 KiB, 16 KiB, 32 KiB, 64 KiB, 128 KiB, 256 KiB, 512 KiB</li>
     *     <li>1 MiB, 2 MiB, 4 MiB, 8 MiB, 16 MiB, 32 MiB, 64 MiB, 128 MiB, 256 MiB, 512 MiB</li>
     *     <li>1 GiB, 2 GiB, 4 GiB, 8 GiB, 16 GiB, 32 GiB, 64 GiB, 128 GiB, 256 GiB, 512 GiB</li>
     *     <li>1 TiB, 2 TiB, 4 TiB</li>
     * </ul>
     * Anything above 4 TiB goes into a single overflow bucket.
     */
    private static final List<Long> STORE_BYTES_READ_BUCKETS = Stream.concat(
        Stream.of(0L),
        IntStream.rangeClosed(10, 42).mapToObj(exponent -> 1L << exponent)
    ).toList();

    public static final String TOOK_DURATION_TOTAL_HISTOGRAM_NAME = "es.search_response.took_durations.histogram";
    public static final String RESPONSE_COUNT_TOTAL_COUNTER_NAME = "es.search_response.response_count.total";
    public static final String STORE_BYTES_READ_HISTOGRAM_NAME = "es.search_response.store_bytes_read.histogram";
    public static final String CACHE_MISS_WAIT_HISTOGRAM_NAME = "es.search_response.cache_miss_wait.histogram";
    private static final String SEARCH_PHASE_METRIC_FORMAT = "es.search_response.took_durations.%s.histogram";
    public static final String CAN_MATCH_SHARD_RESULT_BYTES_HISTOGRAM_NAME = "es.search.coord.can_match.result.bytes.histogram";
    public static final String CAN_MATCH_SHARD_RESULT_BYTES_TOTAL_NAME = "es.search.coord.can_match.result.bytes.total";
    public static final String DFS_SHARD_RESULT_BYTES_HISTOGRAM_NAME = "es.search.coord.dfs.result.bytes.histogram";
    public static final String DFS_SHARD_RESULT_BYTES_TOTAL_NAME = "es.search.coord.dfs.result.bytes.total";
    public static final String DFS_QUERY_SHARD_RESULT_BYTES_HISTOGRAM_NAME = "es.search.coord.dfs_query.result.bytes.histogram";
    public static final String DFS_QUERY_SHARD_RESULT_BYTES_TOTAL_NAME = "es.search.coord.dfs_query.result.bytes.total";
    public static final String QUERY_SHARD_RESULT_BYTES_HISTOGRAM_NAME = "es.search.coord.query.result.bytes.histogram";
    public static final String QUERY_SHARD_RESULT_BYTES_TOTAL_NAME = "es.search.coord.query.result.bytes.total";
    public static final String RANK_FEATURE_SHARD_RESULT_BYTES_HISTOGRAM_NAME = "es.search.coord.rank_feature.result.bytes.histogram";
    public static final String RANK_FEATURE_SHARD_RESULT_BYTES_TOTAL_NAME = "es.search.coord.rank_feature.result.bytes.total";
    public static final String FETCH_SHARD_RESULT_BYTES_HISTOGRAM_NAME = "es.search.coord.fetch.result.bytes.histogram";
    public static final String FETCH_SHARD_RESULT_BYTES_TOTAL_NAME = "es.search.coord.fetch.result.bytes.total";

    public static final String CAN_MATCH_SHARD_REQUEST_BYTES_HISTOGRAM_NAME = "es.search.coord.can_match.request.bytes.histogram";
    public static final String CAN_MATCH_SHARD_REQUEST_BYTES_TOTAL_NAME = "es.search.coord.can_match.request.bytes.total";
    public static final String DFS_SHARD_REQUEST_BYTES_HISTOGRAM_NAME = "es.search.coord.dfs.request.bytes.histogram";
    public static final String DFS_SHARD_REQUEST_BYTES_TOTAL_NAME = "es.search.coord.dfs.request.bytes.total";
    public static final String DFS_QUERY_SHARD_REQUEST_BYTES_HISTOGRAM_NAME = "es.search.coord.dfs_query.request.bytes.histogram";
    public static final String DFS_QUERY_SHARD_REQUEST_BYTES_TOTAL_NAME = "es.search.coord.dfs_query.request.bytes.total";
    public static final String QUERY_SHARD_REQUEST_BYTES_HISTOGRAM_NAME = "es.search.coord.query.request.bytes.histogram";
    public static final String QUERY_SHARD_REQUEST_BYTES_TOTAL_NAME = "es.search.coord.query.request.bytes.total";
    public static final String RANK_FEATURE_SHARD_REQUEST_BYTES_HISTOGRAM_NAME = "es.search.coord.rank_feature.request.bytes.histogram";
    public static final String RANK_FEATURE_SHARD_REQUEST_BYTES_TOTAL_NAME = "es.search.coord.rank_feature.request.bytes.total";
    public static final String FETCH_SHARD_REQUEST_BYTES_HISTOGRAM_NAME = "es.search.coord.fetch.request.bytes.histogram";
    public static final String FETCH_SHARD_REQUEST_BYTES_TOTAL_NAME = "es.search.coord.fetch.request.bytes.total";

    private final LongHistogram tookDurationTotalMillisHistogram;
    private final LongCounter responseCountTotalCounter;
    private final LongHistogram storeBytesReadHistogram;
    private final DoubleHistogram cacheMissWaitHistogram;

    private final Map<String, LongHistogram> phaseNameToDurationHistogram;
    private final Map<String, LongHistogram> phaseNameToShardResultBytesHistogram;
    private final Map<String, LongCounter> phaseNameToShardResultBytesCounter;
    private final Map<String, LongHistogram> phaseNameToShardRequestBytesHistogram;
    private final Map<String, LongCounter> phaseNameToShardRequestBytesCounter;

    public SearchResponseMetrics(MeterRegistry meterRegistry) {
        this.tookDurationTotalMillisHistogram = meterRegistry.registerLongHistogram(
            TOOK_DURATION_TOTAL_HISTOGRAM_NAME,
            "The SearchResponse.took durations in milliseconds, expressed as a histogram",
            "millis"
        );
        this.responseCountTotalCounter = meterRegistry.registerLongCounter(
            RESPONSE_COUNT_TOTAL_COUNTER_NAME,
            "The cumulative total of search responses with an attribute to describe "
                + "success, partial failure, or failure, expressed as a single total counter and individual "
                + "attribute counters",
            "count"
        );
        this.storeBytesReadHistogram = meterRegistry.registerLongHistogram(
            STORE_BYTES_READ_HISTOGRAM_NAME,
            "The number of bytes read from the store while serving a search request, expressed as a histogram",
            "bytes",
            STORE_BYTES_READ_BUCKETS
        );
        // A double histogram, so that waits of a millisecond or two keep their fractional part: the default long buckets are
        // whole numbers and the values are truncated, which understates them by up to a millisecond.
        this.cacheMissWaitHistogram = meterRegistry.registerDoubleHistogram(
            CACHE_MISS_WAIT_HISTOGRAM_NAME,
            "The time in milliseconds a search request spent waiting on blob store cache misses, summed over all of its shards "
                + "and misses so it can exceed the request's took time, expressed as a histogram. "
                + "Only recorded for requests that waited",
            "millis"
        );

        phaseNameToDurationHistogram = Map.of(
            "can_match",
            meterRegistry.registerLongHistogram(
                String.format(Locale.ROOT, SEARCH_PHASE_METRIC_FORMAT, "can_match"),
                "The search phase can_match duration in milliseconds at the coordinator, expressed as a histogram",
                "millis"
            ),
            "dfs",
            meterRegistry.registerLongHistogram(
                String.format(Locale.ROOT, SEARCH_PHASE_METRIC_FORMAT, "dfs"),
                "The search phase dfs duration in milliseconds at the coordinator, expressed as a histogram",
                "millis"
            ),
            "dfs_query",
            meterRegistry.registerLongHistogram(
                String.format(Locale.ROOT, SEARCH_PHASE_METRIC_FORMAT, "dfs_query"),
                "The search phase dfs_query duration in milliseconds at the coordinator, expressed as a histogram",
                "millis"
            ),
            "fetch",
            meterRegistry.registerLongHistogram(
                String.format(Locale.ROOT, SEARCH_PHASE_METRIC_FORMAT, "fetch"),
                "The search phase fetch duration in milliseconds at the coordinator, expressed as a histogram",
                "millis"
            ),
            "open_pit",
            meterRegistry.registerLongHistogram(
                String.format(Locale.ROOT, SEARCH_PHASE_METRIC_FORMAT, "open_pit"),
                "The search phase open_pit duration in milliseconds at the coordinator, expressed as a histogram",
                "millis"
            ),
            "query",
            meterRegistry.registerLongHistogram(
                String.format(Locale.ROOT, SEARCH_PHASE_METRIC_FORMAT, "query"),
                "The search phase query duration in milliseconds at the coordinator, expressed as a histogram",
                "millis"
            )
        );
        phaseNameToShardResultBytesHistogram = Map.of(
            "can_match",
            meterRegistry.registerLongHistogram(
                CAN_MATCH_SHARD_RESULT_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard results received by the coordinator for the can_match phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            ),
            "dfs",
            meterRegistry.registerLongHistogram(
                DFS_SHARD_RESULT_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard results received by the coordinator for the dfs phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            ),
            "dfs_query",
            meterRegistry.registerLongHistogram(
                DFS_QUERY_SHARD_RESULT_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard results received by the coordinator for the dfs_query phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            ),
            "query",
            meterRegistry.registerLongHistogram(
                QUERY_SHARD_RESULT_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard results received by the coordinator for the query phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            ),
            "rank-feature",
            meterRegistry.registerLongHistogram(
                RANK_FEATURE_SHARD_RESULT_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard results received by the coordinator for the rank-feature phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            ),
            "fetch",
            meterRegistry.registerLongHistogram(
                FETCH_SHARD_RESULT_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard results received by the coordinator for the fetch phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            )
        );
        phaseNameToShardResultBytesCounter = Map.of(
            "can_match",
            meterRegistry.registerLongCounter(
                CAN_MATCH_SHARD_RESULT_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard results received by the coordinator for the can_match phase",
                "bytes"
            ),
            "dfs",
            meterRegistry.registerLongCounter(
                DFS_SHARD_RESULT_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard results received by the coordinator for the dfs phase",
                "bytes"
            ),
            "dfs_query",
            meterRegistry.registerLongCounter(
                DFS_QUERY_SHARD_RESULT_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard results received by the coordinator for the dfs_query phase",
                "bytes"
            ),
            "query",
            meterRegistry.registerLongCounter(
                QUERY_SHARD_RESULT_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard results received by the coordinator for the query phase",
                "bytes"
            ),
            "rank-feature",
            meterRegistry.registerLongCounter(
                RANK_FEATURE_SHARD_RESULT_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard results received by the coordinator for the rank-feature phase",
                "bytes"
            ),
            "fetch",
            meterRegistry.registerLongCounter(
                FETCH_SHARD_RESULT_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard results received by the coordinator for the fetch phase",
                "bytes"
            )
        );
        phaseNameToShardRequestBytesHistogram = Map.of(
            "can_match",
            meterRegistry.registerLongHistogram(
                CAN_MATCH_SHARD_REQUEST_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard requests sent by the coordinator for the can_match phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            ),
            "dfs",
            meterRegistry.registerLongHistogram(
                DFS_SHARD_REQUEST_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard requests sent by the coordinator for the dfs phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            ),
            "dfs_query",
            meterRegistry.registerLongHistogram(
                DFS_QUERY_SHARD_REQUEST_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard requests sent by the coordinator for the dfs_query phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            ),
            "query",
            meterRegistry.registerLongHistogram(
                QUERY_SHARD_REQUEST_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard requests sent by the coordinator for the query phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            ),
            "rank-feature",
            meterRegistry.registerLongHistogram(
                RANK_FEATURE_SHARD_REQUEST_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard requests sent by the coordinator for the rank-feature phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            ),
            "fetch",
            meterRegistry.registerLongHistogram(
                FETCH_SHARD_REQUEST_BYTES_HISTOGRAM_NAME,
                "Total bytes of shard requests sent by the coordinator for the fetch phase, "
                    + "per search request, expressed as a histogram",
                "bytes"
            )
        );
        phaseNameToShardRequestBytesCounter = Map.of(
            "can_match",
            meterRegistry.registerLongCounter(
                CAN_MATCH_SHARD_REQUEST_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard requests sent by the coordinator for the can_match phase",
                "bytes"
            ),
            "dfs",
            meterRegistry.registerLongCounter(
                DFS_SHARD_REQUEST_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard requests sent by the coordinator for the dfs phase",
                "bytes"
            ),
            "dfs_query",
            meterRegistry.registerLongCounter(
                DFS_QUERY_SHARD_REQUEST_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard requests sent by the coordinator for the dfs_query phase",
                "bytes"
            ),
            "query",
            meterRegistry.registerLongCounter(
                QUERY_SHARD_REQUEST_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard requests sent by the coordinator for the query phase",
                "bytes"
            ),
            "rank-feature",
            meterRegistry.registerLongCounter(
                RANK_FEATURE_SHARD_REQUEST_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard requests sent by the coordinator for the rank-feature phase",
                "bytes"
            ),
            "fetch",
            meterRegistry.registerLongCounter(
                FETCH_SHARD_REQUEST_BYTES_TOTAL_NAME,
                "Cumulative total bytes of shard requests sent by the coordinator for the fetch phase",
                "bytes"
            )
        );
    }

    public long recordTookTimeForSearchScroll(long tookTime) {
        tookDurationTotalMillisHistogram.record(tookTime, SearchRequestAttributesExtractor.SEARCH_SCROLL_ATTRIBUTES);
        return tookTime;
    }

    public long recordTookTime(long tookTime, Long timeRangeFilterFromMillis, long nowInMillis, Map<String, Object> attributes) {
        if (SearchRequestAttributesExtractor.isSystemTarget(attributes)) {
            return tookTime;
        }
        SearchRequestAttributesExtractor.addTimeRangeAttribute(timeRangeFilterFromMillis, nowInMillis, attributes);
        tookDurationTotalMillisHistogram.record(tookTime, SEARCH_ATTRIBUTES.check(attributes));
        return tookTime;
    }

    public void incrementResponseCount(ResponseCountTotalStatus responseCountTotalStatus) {
        responseCountTotalCounter.incrementBy(
            1L,
            Map.of(RESPONSE_COUNT_TOTAL_STATUS_ATTRIBUTE_NAME, responseCountTotalStatus.getDisplayName())
        );
    }

    public void incrementResponseCount(ResponseCountTotalStatus responseCountTotalStatus, Map<String, Object> attributes) {
        if (SearchRequestAttributesExtractor.isSystemTarget(attributes)) {
            return;
        }
        Map<String, Object> attributesWithStatus = new HashMap<>(attributes);
        attributesWithStatus.put(RESPONSE_COUNT_TOTAL_STATUS_ATTRIBUTE_NAME, responseCountTotalStatus.getDisplayName());
        responseCountTotalCounter.incrementBy(1L, RESPONSE_COUNT_ATTRIBUTES.check(attributesWithStatus));
    }

    public void recordSearchPhaseDuration(String phaseName, long tookInNanos, Map<String, Object> attributes) {
        if (SearchRequestAttributesExtractor.isSystemTarget(attributes)) {
            return;
        }
        attributes = SEARCH_ATTRIBUTES.check(attributes);
        LongHistogram queryPhaseDurationHistogram = phaseNameToDurationHistogram.get(phaseName);
        assert queryPhaseDurationHistogram != null;
        queryPhaseDurationHistogram.record(TimeUnit.NANOSECONDS.toMillis(tookInNanos), attributes);
    }

    /** Records the store bytes read and cache miss wait of a search. */
    public void recordDirectoryMetrics(DirectoryMetrics directoryMetrics, Map<String, Object> attributes) {
        if (directoryMetrics.isEmpty() || SearchRequestAttributesExtractor.isSystemTarget(attributes)) {
            return;
        }
        attributes = SEARCH_ATTRIBUTES.check(attributes);
        if (directoryMetrics.metrics(StoreMetrics.NAME) instanceof StoreMetrics store) {
            recordStoreBytesRead(store.getBytesRead(), attributes);
        }
        if (directoryMetrics.metrics(DirectoryMetrics.BLOB_STORE_CACHE_METRICS_NAME) instanceof CacheMissWaitMetrics cacheMissWait
            && cacheMissWait.getWaits() > 0) {
            recordCacheMissWait(cacheMissWait.getWaitTime(), attributes);
        }
    }

    public void recordStoreBytesRead(long bytesRead, Map<String, Object> attributes) {
        storeBytesReadHistogram.record(bytesRead, attributes);
    }

    public void recordCacheMissWait(long waitNanos, Map<String, Object> attributes) {
        cacheMissWaitHistogram.record(waitNanos / (double) TimeUnit.MILLISECONDS.toNanos(1), attributes);
    }

    /**
     * Records the total bytes of shard results received by the coordinator for the given search phase,
     * as a single observation representing one search request.
     */
    public void recordSearchPhaseShardResultBytes(String phaseName, long bytes, Map<String, Object> attributes) {
        if (SearchRequestAttributesExtractor.isSystemTarget(attributes)) {
            return;
        }
        attributes = SEARCH_ATTRIBUTES.check(attributes);
        LongHistogram histogram = phaseNameToShardResultBytesHistogram.get(phaseName);
        assert histogram != null : "unknown phase: " + phaseName;
        if (histogram != null) {
            histogram.record(bytes, attributes);
        }
        LongCounter counter = phaseNameToShardResultBytesCounter.get(phaseName);
        assert counter != null : "unknown phase: " + phaseName;
        if (counter != null) {
            counter.incrementBy(bytes, attributes);
        }
    }

    /**
     * Records the total bytes of shard requests sent by the coordinator for the given search phase,
     * as a single observation representing one search request.
     */
    public void recordSearchPhaseShardRequestBytes(String phaseName, long bytes, Map<String, Object> attributes) {
        if (SearchRequestAttributesExtractor.isSystemTarget(attributes)) {
            return;
        }
        attributes = SEARCH_ATTRIBUTES.check(attributes);
        LongHistogram histogram = phaseNameToShardRequestBytesHistogram.get(phaseName);
        assert histogram != null : "unknown phase: " + phaseName;
        if (histogram != null) {
            histogram.record(bytes, attributes);
        }
        LongCounter counter = phaseNameToShardRequestBytesCounter.get(phaseName);
        assert counter != null : "unknown phase: " + phaseName;
        if (counter != null) {
            counter.incrementBy(bytes, attributes);
        }
    }
}
