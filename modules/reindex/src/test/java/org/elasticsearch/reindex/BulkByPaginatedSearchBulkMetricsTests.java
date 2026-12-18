/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.junit.Before;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.reindex.BulkByPaginatedSearchBulkMetrics.BULKS_PER_PAGE_HISTOGRAM;
import static org.elasticsearch.reindex.BulkByPaginatedSearchBulkMetrics.BULK_SIZE_HISTOGRAM;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_NAME_SEARCH_SOURCE;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_NAME_TASK_KIND;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_VALUE_SEARCH_SOURCE_REMOTE;

/**
 * Tests that {@link BulkByPaginatedSearchBulkMetrics} emits the bulks per page and bulk size histograms with the expected attributes.
 */
public class BulkByPaginatedSearchBulkMetricsTests extends ESTestCase {

    private RecordingMeterRegistry registry;
    private BulkByPaginatedSearchBulkMetrics metrics;

    @Before
    public void createMetrics() {
        registry = new RecordingMeterRegistry();
        metrics = new BulkByPaginatedSearchBulkMetrics(registry);
    }

    /**
     * Assert each record method writes its value once to its own histogram, tagged with the task kind, and with the search source
     * only on the bulk size histogram.
     */
    public void testBulkHistogramsRecordOneValueEachWithTheirAttributes() {
        final var taskKind = randomFrom(BulkByPaginatedSearchSearchContextMetrics.TaskKind.values());
        final boolean remoteSearch = randomBoolean();
        final int bulks = between(1, 1000);
        final long bytes = randomLongBetween(1, Long.MAX_VALUE);

        metrics.recordBulksPerPage(taskKind, bulks);
        metrics.recordBulkSize(taskKind, remoteSearch, bytes);

        final List<Measurement> bulksPerPage = registry.getRecorder()
            .getMeasurements(InstrumentType.LONG_HISTOGRAM, BULKS_PER_PAGE_HISTOGRAM);
        assertEquals(1, bulksPerPage.size());
        assertEquals(bulks, bulksPerPage.getFirst().getLong());
        assertEquals(Map.of(ATTRIBUTE_NAME_TASK_KIND, taskKind.attributeValue()), bulksPerPage.getFirst().attributes());
        final List<Measurement> bulkSizes = registry.getRecorder().getMeasurements(InstrumentType.LONG_HISTOGRAM, BULK_SIZE_HISTOGRAM);
        assertEquals(1, bulkSizes.size());
        assertEquals(bytes, bulkSizes.getFirst().getLong());
        assertEquals(
            Map.of(
                ATTRIBUTE_NAME_TASK_KIND,
                taskKind.attributeValue(),
                ATTRIBUTE_NAME_SEARCH_SOURCE,
                remoteSearch ? ATTRIBUTE_VALUE_SEARCH_SOURCE_REMOTE : ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL
            ),
            bulkSizes.getFirst().attributes()
        );
    }
}
