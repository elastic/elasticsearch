/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.telemetry;

import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.Task;

import java.util.Locale;

/**
 * The Elastic product that sent an ES|QL query, as told by the {@code X-elastic-product-origin} header.
 */
public enum RestOrigin {
    KIBANA("kibana", "kibana"),
    FLEET("fleet", "fleet"),
    LOGSTASH("logstash", "logstash"),
    OBSERVABILITY("observability", "observability"),
    CONNECTORS("connectors", "connectors"),
    ELASTIC_SYNTHETICS("elastic_synthetics", "elastic-synthetics"),
    CLOUD("cloud", "cloud"),
    NO_ORIGIN("no_origin", null),
    UNKNOWN_ORIGIN("unknown_origin", null);

    private static final Logger logger = LogManager.getLogger(RestOrigin.class);

    private final String label;
    @Nullable
    private final String product;

    RestOrigin(String label, @Nullable String product) {
        this.label = label;
        this.product = product;
    }

    public static RestOrigin of(@Nullable ThreadContext threadContext) {
        return fromHeader(threadContext == null ? null : threadContext.getHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER));
    }

    /**
     * Maps a header value to its product. A product may carry a {@code -} suffix, such as {@code logstash-output-elasticsearch}.
     */
    public static RestOrigin fromHeader(@Nullable String header) {
        if (header == null || header.isBlank()) {
            return NO_ORIGIN;
        }
        String normalized = header.strip().toLowerCase(Locale.ROOT);
        for (RestOrigin origin : values()) {
            if (origin.product != null && (normalized.equals(origin.product) || normalized.startsWith(origin.product + "-"))) {
                return origin;
            }
        }
        logger.debug("ES|QL query with unknown product origin [{}]", header);
        return UNKNOWN_ORIGIN;
    }

    @Override
    public String toString() {
        return label;
    }
}
