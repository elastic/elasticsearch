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

import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_NAME_SEARCH_SOURCE;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_NAME_TASK_KIND;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_VALUE_SEARCH_SOURCE_REMOTE;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.BULKS_PER_PAGE_HISTOGRAM;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.BULK_SIZE_HISTOGRAM;
import static org.elasticsearch.reindex.BulkByPaginatedSearchSearchContextMetrics.SEARCH_CONTEXT_KEEPALIVE_EXPIRED_COUNTER;

/**
 * Tests that {@link BulkByPaginatedSearchSearchContextMetrics#recordKeepaliveExpiry} emits the search-context keep-alive expiry
 * counter once per call with the expected {@code task_kind} and {@code search_source} attributes.
 */
public class BulkByPaginatedSearchSearchContextMetricsTests extends ESTestCase {

    private RecordingMeterRegistry registry;
    private BulkByPaginatedSearchSearchContextMetrics metrics;

    @Before
    public void createMetrics() {
        registry = new RecordingMeterRegistry();
        metrics = new BulkByPaginatedSearchSearchContextMetrics(registry);
    }

    /** Test a local reindex (Update-By-Query and Delete-By-Query do not share a local / remote distinction) */
    public void testRecordKeepaliveExpiryLocalReindex() {
        metrics.recordKeepaliveExpiry(BulkByPaginatedSearchSearchContextMetrics.TaskKind.REINDEX, false);

        List<Measurement> measurements = registry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, SEARCH_CONTEXT_KEEPALIVE_EXPIRED_COUNTER);
        assertEquals(1, measurements.size());
        assertEquals(1, measurements.getFirst().getLong());
        assertEquals(
            BulkByPaginatedSearchSearchContextMetrics.TaskKind.REINDEX.attributeValue(),
            measurements.getFirst().attributes().get(ATTRIBUTE_NAME_TASK_KIND)
        );
        assertEquals(ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL, measurements.getFirst().attributes().get(ATTRIBUTE_NAME_SEARCH_SOURCE));
    }

    /** Test a remote reindex (Update-By-Query and Delete-By-Query do not share a local / remote distinction) */
    public void testRecordKeepaliveExpiryRemoteReindex() {
        metrics.recordKeepaliveExpiry(BulkByPaginatedSearchSearchContextMetrics.TaskKind.REINDEX, true);

        List<Measurement> measurements = registry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, SEARCH_CONTEXT_KEEPALIVE_EXPIRED_COUNTER);
        assertEquals(1, measurements.size());
        assertEquals(1, measurements.getFirst().getLong());
        assertEquals(
            BulkByPaginatedSearchSearchContextMetrics.TaskKind.REINDEX.attributeValue(),
            measurements.getFirst().attributes().get(ATTRIBUTE_NAME_TASK_KIND)
        );
        assertEquals(ATTRIBUTE_VALUE_SEARCH_SOURCE_REMOTE, measurements.getFirst().attributes().get(ATTRIBUTE_NAME_SEARCH_SOURCE));
    }

    /** Separate task kinds produce separate measurements, each tagged as local search. */
    public void testRecordKeepaliveExpiryUpdateByQueryAndDeleteByQuery() {
        metrics.recordKeepaliveExpiry(BulkByPaginatedSearchSearchContextMetrics.TaskKind.UPDATE_BY_QUERY, false);
        metrics.recordKeepaliveExpiry(BulkByPaginatedSearchSearchContextMetrics.TaskKind.DELETE_BY_QUERY, false);

        List<Measurement> measurements = registry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, SEARCH_CONTEXT_KEEPALIVE_EXPIRED_COUNTER);
        assertEquals(2, measurements.size());
        assertEquals(
            BulkByPaginatedSearchSearchContextMetrics.TaskKind.UPDATE_BY_QUERY.attributeValue(),
            measurements.get(0).attributes().get(ATTRIBUTE_NAME_TASK_KIND)
        );
        assertEquals(
            BulkByPaginatedSearchSearchContextMetrics.TaskKind.DELETE_BY_QUERY.attributeValue(),
            measurements.get(1).attributes().get(ATTRIBUTE_NAME_TASK_KIND)
        );
        assertEquals(ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL, measurements.get(0).attributes().get(ATTRIBUTE_NAME_SEARCH_SOURCE));
        assertEquals(ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL, measurements.get(1).attributes().get(ATTRIBUTE_NAME_SEARCH_SOURCE));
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
