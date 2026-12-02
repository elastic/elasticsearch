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

public class PrometheusWarningsTests extends ESTestCase {

    private static final String TIME_RANGE_LIMITED = "time range limited to the most recent [1d]";

    public void testNoWarnings() {
        assertThat(PrometheusWarnings.ofQuery(new ThreadContext(Settings.EMPTY)), empty());
    }

    public void testTimeRangeLimitIsReported() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        addWarning(threadContext, "METRICS_INFO and TS_INFO are limited to the most recent [1d]");
        assertThat(PrometheusWarnings.ofQuery(threadContext), contains(TIME_RANGE_LIMITED));
    }

    /**
     * The other warnings of the query are about how ES|QL ran it. They stay in the HTTP headers.
     */
    public void testOtherWarningsAreLeftOut() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        addWarning(threadContext, "No limit defined, adding default limit of [1000]");
        assertThat(PrometheusWarnings.ofQuery(threadContext), empty());

        addWarning(threadContext, "METRICS_INFO and TS_INFO are limited to the most recent [1d]");
        assertThat(PrometheusWarnings.ofQuery(threadContext), contains(TIME_RANGE_LIMITED));
    }

    public void testWriteNothingWithoutWarnings() throws IOException {
        assertThat(write(false, List.of()), equalTo("{}"));
    }

    public void testWriteTruncationAndQueryWarnings() throws IOException {
        assertThat(write(true, List.of()), equalTo("{\"warnings\":[\"results truncated due to limit\"]}"));
        assertThat(write(false, List.of(TIME_RANGE_LIMITED)), equalTo("{\"warnings\":[\"" + TIME_RANGE_LIMITED + "\"]}"));
        assertThat(
            write(true, List.of(TIME_RANGE_LIMITED)),
            equalTo("{\"warnings\":[\"results truncated due to limit\",\"" + TIME_RANGE_LIMITED + "\"]}")
        );
    }

    private static void addWarning(ThreadContext threadContext, String warning) {
        threadContext.addResponseHeader("Warning", HeaderWarning.formatWarning(warning));
    }

    private static String write(boolean truncated, List<String> queryWarnings) throws IOException {
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        PrometheusWarnings.write(builder, truncated, queryWarnings);
        builder.endObject();
        return Strings.toString(builder);
    }
}
