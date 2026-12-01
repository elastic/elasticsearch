/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.prometheus.rest;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.TimestampBounds;
import org.junit.After;
import org.junit.Before;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * The endpoints that are built on {@code METRICS_INFO} and {@code TS_INFO} set their time range in the plan and send no request
 * filter. They give the time range to the request, so that the cap on the time range of these commands keeps the most recent
 * part of the range that was asked for, rather than of the time before now.
 */
public class PrometheusInfoEndpointsTimeRangeTests extends ESTestCase {

    private ThreadPool threadPool;
    private CapturingNodeClient client;

    @Before
    public void initClient() throws Exception {
        threadPool = createThreadPool();
        client = new CapturingNodeClient(threadPool);
    }

    @After
    public void terminateThreadPool() throws Exception {
        terminate(threadPool);
    }

    public void testStartAndEndAreTheTimeRange() throws Exception {
        Instant start = Instant.parse("2026-01-01T00:00:00Z");
        Instant end = Instant.parse("2026-01-08T00:00:00Z");
        for (BaseRestHandler action : rangeEndpoints()) {
            assertThat(
                action.getName(),
                timeRange(action, Map.of("start", start.toString(), "end", end.toString())),
                equalTo(bounds(start, end))
            );
        }
    }

    public void testStartDefaultsToADayBeforeEnd() throws Exception {
        Instant end = Instant.parse("2026-01-08T00:00:00Z");
        for (BaseRestHandler action : rangeEndpoints()) {
            assertThat(
                action.getName(),
                timeRange(action, Map.of("end", end.toString())),
                equalTo(bounds(end.minus(Duration.ofDays(1)), end))
            );
        }
    }

    public void testEndDefaultsToNow() throws Exception {
        List<BaseRestHandler> endpoints = List.of(
            new PrometheusSeriesRestAction(),
            new PrometheusLabelsRestAction(),
            new PrometheusLabelValuesRestAction(),
            new PrometheusMetadataRestAction()
        );
        for (BaseRestHandler action : endpoints) {
            Instant before = Instant.now();
            TimestampBounds range = timeRange(action, Map.of());
            Instant after = Instant.now();
            assertThat(action.getName(), range.end(), greaterThanOrEqualTo(before));
            assertThat(action.getName(), range.end(), lessThanOrEqualTo(after));
            // a day, which is within the default cap, so the default range is read in full
            assertThat(action.getName(), range.start(), equalTo(range.end().minus(Duration.ofDays(1))));
        }
    }

    /**
     * The query endpoints run no info command and evaluate their own time range.
     */
    public void testQueryEndpointsHaveNoInfoCommandsTimeRange() {
        var request = new PromqlQueryRequest("metrics-*", () -> { throw new AssertionError("not parsed"); }, "up");
        assertThat(request.infoCommandsTimeRange(), nullValue());
    }

    private static List<BaseRestHandler> rangeEndpoints() {
        return List.of(new PrometheusSeriesRestAction(), new PrometheusLabelsRestAction(), new PrometheusLabelValuesRestAction());
    }

    private static TimestampBounds bounds(Instant start, Instant end) {
        return new TimestampBounds(start, end);
    }

    private TimestampBounds timeRange(BaseRestHandler action, Map<String, String> params) throws Exception {
        Map<String, String> allParams = new HashMap<>(params);
        if (action instanceof PrometheusSeriesRestAction) {
            // the only one of these endpoints that requires a selector
            allParams.put("match[]", "up");
        } else if (action instanceof PrometheusLabelValuesRestAction) {
            allParams.put("name", "job");
        }
        RestRequest request = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withParams(allParams).build();
        client.captured = null;
        action.handleRequest(request, new FakeRestChannel(request, false), client);
        assertThat(action.getName(), client.captured, notNullValue());
        TimestampBounds range = client.captured.infoCommandsTimeRange();
        assertThat(action.getName(), range, notNullValue());
        return range;
    }

    /**
     * Captures the ES|QL request of an endpoint instead of running it. The query itself is covered by the REST tests.
     */
    private static class CapturingNodeClient extends NoOpNodeClient {
        private volatile PromqlQueryRequest captured;

        CapturingNodeClient(ThreadPool threadPool) {
            super(threadPool);
        }

        @Override
        public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            assertSame(EsqlQueryAction.INSTANCE, action);
            captured = (PromqlQueryRequest) request;
        }
    }
}
