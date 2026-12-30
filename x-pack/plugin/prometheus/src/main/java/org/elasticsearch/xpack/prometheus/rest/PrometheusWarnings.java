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
 * The warnings of the response of a metadata or discovery endpoint.
 * <p>
 * ES|QL reports its warnings in {@code Warning} HTTP headers, which Prometheus clients such as Grafana do not read. They show
 * the {@code warnings} array of the response body instead, so a warning that changes what the response holds is repeated
 * there. ES|QL also words it for the query that the endpoint ran, with commands that the request never named, so it is
 * reworded for what the endpoint returns, in the header too.
 */
final class PrometheusWarnings {

    static final String TRUNCATED = "results truncated due to limit";

    private static final String WARNING_HEADER = "Warning";

    private PrometheusWarnings() {}

    /**
     * The warnings of the ES|QL query that ran for the request, out of the response headers of {@code threadContext}, that a
     * Prometheus client is to see. That is the warning of {@code esql.query.metrics_info_max_time_range}: with it, the
     * response only covers the most recent part of the time range that was asked for. It is reworded in the response headers
     * as well, which keep the other warnings of the query as they are.
     *
     * @param results what the endpoint returns, as the start of the warning: {@code series are}, {@code label names are}
     */
    static List<String> ofQuery(ThreadContext threadContext, String results) {
        Set<String> warnings = new LinkedHashSet<>();
        for (String header : threadContext.takeResponseHeaders(WARNING_HEADER)) {
            String warning = HeaderWarning.extractWarningValueFromWarningHeader(header, false);
            if (warning.startsWith(InfoCommandPlanUtils.TIME_RANGE_LIMIT_WARNING_PREFIX)) {
                // What follows the prefix is the limit, in brackets
                String limit = warning.substring(InfoCommandPlanUtils.TIME_RANGE_LIMIT_WARNING_PREFIX.length());
                String reworded = results + " limited to the most recent " + limit + " of the time range";
                warnings.add(reworded);
                threadContext.addResponseHeader(WARNING_HEADER, HeaderWarning.formatWarning(reworded));
            } else {
                threadContext.addResponseHeader(WARNING_HEADER, header);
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
