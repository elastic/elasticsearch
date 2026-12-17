/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Telemetry for bulk-by-paginated-search tasks. It counts tasks that fail because the keep-alive of the underlying search contexts
 * expired, and records how a page of search hits is split into bulks, as the number of bulks per page and the size of each bulk.
 */
public class BulkByPaginatedSearchSearchContextMetrics {

    public static final String SEARCH_CONTEXT_KEEPALIVE_EXPIRED_COUNTER = "es.bulk_by_scroll.search_context.keepalive_expired.total";

    /**
     * The number of bulks a page of search hits was sent as, recorded once per page, when its last bulk is sent, or when the page ends
     * on a chunk of noops after sending at least one bulk.
     */
    public static final String BULKS_PER_PAGE_HISTOGRAM = "es.bulk_by_paginated_search.bulks_per_page.histogram";

    /** The estimated size in bytes of each bulk sent, recorded once per bulk and not per retry. */
    public static final String BULK_SIZE_HISTOGRAM = "es.bulk_by_paginated_search.bulk_size.histogram";

    /**
     * The kind of async bulk-by-paginated-search operation running
     */
    public static final String ATTRIBUTE_NAME_TASK_KIND = "es_bulk_by_scroll_task_kind";

    /**
     * Local cluster vs remote source cluster for reindex.
     * */
    public static final String ATTRIBUTE_NAME_SEARCH_SOURCE = "es_bulk_by_scroll_search_source";
    public static final String ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL = "local";
    public static final String ATTRIBUTE_VALUE_SEARCH_SOURCE_REMOTE = "remote";

    private final LongCounter searchContextKeepaliveExpiredCounter;
    private final LongHistogram bulksPerPageHistogram;
    private final LongHistogram bulkSizeHistogram;

    public BulkByPaginatedSearchSearchContextMetrics(MeterRegistry meterRegistry) {
        this.searchContextKeepaliveExpiredCounter = meterRegistry.registerLongCounter(
            SEARCH_CONTEXT_KEEPALIVE_EXPIRED_COUNTER,
            "Bulk-by-paginated-search tasks whose missing scroll/PIT contexts expired before the next refresh (heuristic)",
            "unit"
        );
        this.bulksPerPageHistogram = meterRegistry.registerLongHistogram(
            BULKS_PER_PAGE_HISTOGRAM,
            "Number of bulks a page of search hits was sent as",
            "unit"
        );
        this.bulkSizeHistogram = meterRegistry.registerLongHistogram(
            BULK_SIZE_HISTOGRAM,
            "Estimated size of each bulk sent by a bulk-by-paginated-search task",
            "bytes"
        );
    }

    /** Which API started the bulk-by-paginated-search worker */
    public enum TaskKind {
        REINDEX,
        UPDATE_BY_QUERY,
        DELETE_BY_QUERY;

        /** Lowercase enum name for metric attributes ({@code reindex}, {@code update_by_query}, …). */
        public String attributeValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * Updates the metrics when a task fails because the keep-alive expired. The {@link TaskKind} and {@code remoteSource} become
     * metric attributes for filtering on the reindexing dashboard
     */
    public void recordKeepaliveExpiry(TaskKind taskKind, boolean remoteSearch) {
        Map<String, Object> attributes = new HashMap<>();
        attributes.put(ATTRIBUTE_NAME_TASK_KIND, taskKind.attributeValue());
        attributes.put(
            ATTRIBUTE_NAME_SEARCH_SOURCE,
            remoteSearch ? ATTRIBUTE_VALUE_SEARCH_SOURCE_REMOTE : ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL
        );
        searchContextKeepaliveExpiredCounter.incrementBy(1, attributes);
    }

    /**
     * Records how many bulks a page of search hits was sent as, tagged with the {@link TaskKind}. Called once per page, when its last
     * bulk is sent, or when the page ends on a chunk of noops after sending at least one bulk.
     */
    public void recordBulksPerPage(TaskKind taskKind, int bulks) {
        bulksPerPageHistogram.record(bulks, Map.of(ATTRIBUTE_NAME_TASK_KIND, taskKind.attributeValue()));
    }

    /**
     * Records the estimated size in bytes of one bulk, tagged with the {@link TaskKind} and whether the search source is remote.
     */
    public void recordBulkSize(TaskKind taskKind, boolean remoteSearch, long bytes) {
        Map<String, Object> attributes = new HashMap<>();
        attributes.put(ATTRIBUTE_NAME_TASK_KIND, taskKind.attributeValue());
        attributes.put(
            ATTRIBUTE_NAME_SEARCH_SOURCE,
            remoteSearch ? ATTRIBUTE_VALUE_SEARCH_SOURCE_REMOTE : ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL
        );
        bulkSizeHistogram.record(bytes, attributes);
    }
}
