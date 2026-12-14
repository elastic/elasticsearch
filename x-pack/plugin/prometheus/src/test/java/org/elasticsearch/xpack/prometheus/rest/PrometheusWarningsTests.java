/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.prometheus.rest;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class PrometheusWarningsTests extends ESTestCase {

    private static final String ESQL_TIME_RANGE_LIMITED = "METRICS_INFO and TS_INFO are limited to the most recent [1d]";
    private static final String SERIES_TIME_RANGE_LIMITED = "series are limited to the most recent [1d] of the time range";
    private static final String NO_LIMIT = "No limit defined, adding default limit of [1000]";

    public void testNoWarnings() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        assertThat(PrometheusWarnings.ofQuery(threadContext, "series are"), empty());
        assertThat(threadContext.getResponseHeaders().get("Warning"), nullValue());
    }

    /**
     * The warning names what the endpoint returns rather than the ES|QL commands that read it, in the header too.
     */
    public void testTimeRangeLimitIsRewordedForTheEndpoint() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        addWarning(threadContext, ESQL_TIME_RANGE_LIMITED);
        assertThat(PrometheusWarnings.ofQuery(threadContext, "series are"), contains(SERIES_TIME_RANGE_LIMITED));
        assertThat(headerWarnings(threadContext), contains(SERIES_TIME_RANGE_LIMITED));

        threadContext = new ThreadContext(Settings.EMPTY);
        addWarning(threadContext, ESQL_TIME_RANGE_LIMITED);
        assertThat(
            PrometheusWarnings.ofQuery(threadContext, "metric metadata is"),
            contains("metric metadata is limited to the most recent [1d] of the time range")
        );
    }

    /**
     * The other warnings of the query are about how ES|QL ran it. They stay in the HTTP headers, as they are.
     */
    public void testOtherWarningsStayInTheHeaders() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        addWarning(threadContext, NO_LIMIT);
        assertThat(PrometheusWarnings.ofQuery(threadContext, "series are"), empty());
        assertThat(headerWarnings(threadContext), contains(NO_LIMIT));

        addWarning(threadContext, ESQL_TIME_RANGE_LIMITED);
        assertThat(PrometheusWarnings.ofQuery(threadContext, "series are"), contains(SERIES_TIME_RANGE_LIMITED));
        assertThat(headerWarnings(threadContext), contains(NO_LIMIT, SERIES_TIME_RANGE_LIMITED));
    }

    public void testWriteNothingWithoutWarnings() throws IOException {
        assertThat(write(false, List.of()), equalTo("{}"));
    }

    public void testWriteTruncationAndQueryWarnings() throws IOException {
        assertThat(write(true, List.of()), equalTo("{\"warnings\":[\"results truncated due to limit\"]}"));
        assertThat(write(false, List.of(SERIES_TIME_RANGE_LIMITED)), equalTo("{\"warnings\":[\"" + SERIES_TIME_RANGE_LIMITED + "\"]}"));
        assertThat(
            write(true, List.of(SERIES_TIME_RANGE_LIMITED)),
            equalTo("{\"warnings\":[\"results truncated due to limit\",\"" + SERIES_TIME_RANGE_LIMITED + "\"]}")
        );
    }

    private static void addWarning(ThreadContext threadContext, String warning) {
        threadContext.addResponseHeader("Warning", HeaderWarning.formatWarning(warning));
    }

    private static List<String> headerWarnings(ThreadContext threadContext) {
        return threadContext.getResponseHeaders()
            .get("Warning")
            .stream()
            .map(header -> HeaderWarning.extractWarningValueFromWarningHeader(header, false))
            .toList();
    }

    private static String write(boolean truncated, List<String> queryWarnings) throws IOException {
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        PrometheusWarnings.write(builder, truncated, queryWarnings);
        builder.endObject();
        return Strings.toString(builder);
    }
}
