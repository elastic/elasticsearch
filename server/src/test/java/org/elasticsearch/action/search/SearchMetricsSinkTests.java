/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.logging.activity.QueryMetrics;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.common.logging.activity.QueryMetrics.LANGUAGE_ATTRIBUTE;
import static org.elasticsearch.common.logging.activity.QueryMetrics.OUTCOME_ATTRIBUTE;
import static org.elasticsearch.common.logging.activity.QueryMetrics.TIME_RANGE_ATTRIBUTE;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class SearchMetricsSinkTests extends ESTestCase {

    private final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
    private final SearchMetricsSink sink = new SearchMetricsSink(
        new SearchResponseMetrics(meterRegistry),
        new QueryMetrics(meterRegistry),
        index -> index.startsWith(".")
    );

    /** The time range is only known from the response, so it is added to the attributes of the search when it completes. */
    public void testSuccessWithTimeRange() {
        long now = TimeValue.timeValueDays(100).millis();
        SearchTask task = new SearchTask(1, "test", TransportSearchAction.NAME, () -> "", TaskId.EMPTY_TASK_ID, Map.of());
        task.setMetricAttributes(new HashMap<>(), now);
        SearchResponseSections sections = new SearchResponseSections(
            SearchHits.EMPTY_WITH_TOTAL_HITS,
            null,
            null,
            false,
            null,
            null,
            1,
            now - TimeValue.timeValueMinutes(30).millis()
        );
        SearchResponse response = new SearchResponse(
            sections,
            null,
            1,
            1,
            0,
            1,
            List.of(),
            List.of(),
            SearchResponse.Clusters.EMPTY,
            null,
            null,
            null
        );
        try {
            sink.accept(context(task, new SearchRequest(), response));
        } finally {
            response.decRef();
        }
        assertThat(total(), equalTo(List.of(counted("success", "1_hour"))));
    }

    /** The duration of the queries that returned results is the took time of the context. */
    public void testTookTime() {
        long tookMillis = randomLongBetween(1, 10_000);
        SearchResponse response = SearchResponseUtils.successfulResponse(SearchHits.EMPTY_WITH_TOTAL_HITS);
        try {
            sink.accept(context(task(Map.of()), new SearchRequest(), response, TimeValue.timeValueMillis(tookMillis).nanos()));
        } finally {
            response.decRef();
        }
        List<Measurement> durations = measurements(InstrumentType.LONG_HISTOGRAM, QueryMetrics.QUERY_DURATION);
        assertThat(durations, hasSize(1));
        assertThat(durations.getFirst().getLong(), equalTo(tookMillis));
    }

    /** A request whose point in time id cannot be decoded has no indices to tell, so it is not a system search. */
    public void testMalformedPointInTimeId() {
        SearchRequest request = new SearchRequest().source(
            new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(new BytesArray("not an id")))
        );
        sink.accept(context(task(null), request, null));
        assertThat(total(), equalTo(List.of(counted("failed", null))));
    }

    public void testFailedBeforeItsIndicesAreResolved() {
        // no metric attributes yet, so only the shared metrics count it, without a time range
        sink.accept(context(task(null), new SearchRequest(), null));
        assertThat(total(), equalTo(List.of(counted("failed", null))));
        assertThat(measurements(InstrumentType.LONG_COUNTER, SearchResponseMetrics.RESPONSE_COUNT_TOTAL_COUNTER_NAME), empty());
    }

    public void testCancelled() {
        SearchTask task = task(Map.of());
        TaskCancelHelper.cancel(task, "channel closed");
        sink.accept(context(task, new SearchRequest(), null));
        assertThat(total(), equalTo(List.of(counted("cancelled", null))));
    }

    public void testCostOfAFailedSearch() {
        SearchTask task = task(Map.of());
        DirectoryMetrics soFar = load();
        task.setDirectoryMetricsSoFar(() -> soFar);
        sink.accept(context(task, new SearchRequest(), null));
        assertThat(measurements(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME), hasSize(1));
        assertThat(measurements(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME).getFirst().getLong(), equalTo(3L));
    }

    /** The cluster that got the request records the query, with the load of its remote clusters. */
    public void testFromRemoteWithResponseIsNotRecordedInQueryMetrics() {
        SearchResponse response = SearchResponseUtils.successfulResponse(SearchHits.EMPTY_WITH_TOTAL_HITS);
        try {
            response.setDirectoryMetrics(load());
            sink.accept(context(task(Map.of()), remoteRequest(), response));
        } finally {
            response.decRef();
        }
        assertThat(total(), empty());
        assertThat(measurements(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME), empty());
        assertThat(measurements(InstrumentType.LONG_COUNTER, SearchResponseMetrics.RESPONSE_COUNT_TOTAL_COUNTER_NAME), hasSize(1));
    }

    /** A remote search that failed has no response to merge, so its cost is recorded on its own cluster. */
    public void testCostOfAFailedRemoteSearch() {
        SearchTask task = task(Map.of());
        DirectoryMetrics soFar = load();
        task.setDirectoryMetricsSoFar(() -> soFar);
        sink.accept(context(task, remoteRequest(), null));
        assertThat(total(), empty());
        assertThat(measurements(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME), hasSize(1));
    }

    public void testSystemSearchIsNotRecorded() {
        SearchRequest request = new SearchRequest(".kibana");
        accept(task(Map.of()), request, true);
        assertThat(total(), empty());
    }

    private void accept(SearchTask task, SearchRequest request, boolean withResponse) {
        SearchResponse response = withResponse ? SearchResponseUtils.successfulResponse(SearchHits.EMPTY_WITH_TOTAL_HITS) : null;
        try {
            sink.accept(context(task, request, response));
        } finally {
            if (response != null) {
                response.decRef();
            }
        }
    }

    private static SearchRequest remoteRequest() {
        return SearchRequest.subSearchRequest(
            TaskId.EMPTY_TASK_ID,
            new SearchRequest(),
            new String[] { "logs" },
            SearchRequest.DEFAULT_INDICES_OPTIONS,
            "remote",
            0,
            true
        );
    }

    private static DirectoryMetrics load() {
        DirectoryMetrics.Builder builder = new DirectoryMetrics.Builder();
        builder.add(SearchLoadMetrics.NAME, new SearchLoadMetrics(3, 2, 1));
        return builder.build();
    }

    private List<Measurement> total() {
        return measurements(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_TOTAL);
    }

    private List<Measurement> measurements(InstrumentType type, String name) {
        return meterRegistry.getRecorder().getMeasurements(type, name);
    }

    private static Measurement counted(String outcome, String timeRange) {
        Map<String, Object> attributes = timeRange == null
            ? Map.of(LANGUAGE_ATTRIBUTE, "dsl", OUTCOME_ATTRIBUTE, outcome)
            : Map.of(LANGUAGE_ATTRIBUTE, "dsl", OUTCOME_ATTRIBUTE, outcome, TIME_RANGE_ATTRIBUTE, timeRange);
        return new Measurement(1L, attributes, false);
    }

    private static SearchTask task(Map<String, Object> metricAttributes) {
        SearchTask task = new SearchTask(1, "test", TransportSearchAction.NAME, () -> "", TaskId.EMPTY_TASK_ID, Map.of());
        if (metricAttributes != null) {
            task.setMetricAttributes(metricAttributes, 0);
        }
        return task;
    }

    private static SearchCaptureContext context(SearchTask task, SearchRequest request, SearchResponse response) {
        return context(task, request, response, 1L);
    }

    private static SearchCaptureContext context(SearchTask task, SearchRequest request, SearchResponse response, long tookInNanos) {
        return new SearchCaptureContext(task, new NamedWriteableRegistry(List.of()), request, null, response, tookInNanos, null);
    }
}
