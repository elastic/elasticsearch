/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.TaskKind;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.Map;

import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_NAME_SEARCH_SOURCE;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_NAME_TASK_KIND;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_VALUE_SEARCH_SOURCE_REMOTE;

/**
 * Telemetry for how bulk-by-paginated-search tasks split a page of search hits into bulks, as the number of bulks sent per page and
 * the size of each bulk. It is separate from {@link BulkByPaginatedSearchSearchContextMetrics}, which only covers keep-alive expiry.
 */
public class BulkByPaginatedSearchBulkMetrics {

    /**
     * The number of bulks a page of search hits was sent as, recorded once per page, when its last bulk is sent, or when the page ends
     * on a chunk of noops after sending at least one bulk.
     */
    public static final String BULKS_PER_PAGE_HISTOGRAM = "es.bulk_by_paginated_search.bulks_per_page.histogram";

    /** The estimated size in bytes of each bulk sent, recorded once per bulk and not per retry. */
    public static final String BULK_SIZE_HISTOGRAM = "es.bulk_by_paginated_search.bulk_size.histogram";

    private final LongHistogram bulksPerPageHistogram;
    private final LongHistogram bulkSizeHistogram;

    public BulkByPaginatedSearchBulkMetrics(MeterRegistry meterRegistry) {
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
        bulkSizeHistogram.record(
            bytes,
            Map.of(
                ATTRIBUTE_NAME_TASK_KIND,
                taskKind.attributeValue(),
                ATTRIBUTE_NAME_SEARCH_SOURCE,
                remoteSearch ? ATTRIBUTE_VALUE_SEARCH_SOURCE_REMOTE : ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL
            )
        );
    }
}
