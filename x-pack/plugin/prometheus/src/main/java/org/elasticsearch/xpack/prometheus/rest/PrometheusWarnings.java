/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.prometheus.rest;

import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.esql.plan.logical.InfoCommandPlanUtils;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * The {@code warnings} array of the response of a metadata or discovery endpoint.
 * <p>
 * ES|QL reports its warnings in {@code Warning} HTTP headers, which Prometheus clients such as Grafana do not read. They show
 * the warnings of the response body instead, so a warning that changes what the response holds is repeated there.
 */
final class PrometheusWarnings {

    static final String TRUNCATED = "results truncated due to limit";
    static final String TIME_RANGE_LIMITED_PREFIX = "time range limited to the most recent ";

    private static final String WARNING_HEADER = "Warning";

    private PrometheusWarnings() {}

    /**
     * The warnings of the ES|QL query that ran for the request, out of the response headers of {@code threadContext}, that a
     * Prometheus client is to see. That is the warning of {@code esql.query.metrics_info_max_time_range}: with it, the
     * response only covers the most recent part of the time range that was asked for.
     */
    static List<String> ofQuery(ThreadContext threadContext) {
        List<String> headers = threadContext.getResponseHeaders().get(WARNING_HEADER);
        if (headers == null) {
            return List.of();
        }
        Set<String> warnings = new LinkedHashSet<>();
        for (String header : headers) {
            String warning = HeaderWarning.extractWarningValueFromWarningHeader(header, false);
            if (warning.startsWith(InfoCommandPlanUtils.TIME_RANGE_LIMIT_WARNING_PREFIX)) {
                // What follows is the limit, the commands that it is the limit of mean nothing to a Prometheus client
                warnings.add(TIME_RANGE_LIMITED_PREFIX + warning.substring(InfoCommandPlanUtils.TIME_RANGE_LIMIT_WARNING_PREFIX.length()));
            }
        }
        return List.copyOf(warnings);
    }

    /**
     * Writes the {@code warnings} array, if there is anything to warn about.
     *
     * @param truncated     whether the {@code limit} of the request cut the results short
     * @param queryWarnings the warnings of the query, see {@link #ofQuery}
     */
    static void write(XContentBuilder builder, boolean truncated, List<String> queryWarnings) throws IOException {
        if (truncated == false && queryWarnings.isEmpty()) {
            return;
        }
        builder.startArray("warnings");
        if (truncated) {
            builder.value(TRUNCATED);
        }
        for (String warning : queryWarnings) {
            builder.value(warning);
        }
        builder.endArray();
    }
}
