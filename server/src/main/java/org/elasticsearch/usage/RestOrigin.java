/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.usage;

import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.tasks.Task;

import java.util.Locale;

/**
 * The Elastic product that sent a REST request, as told by the {@code X-elastic-product-origin} header.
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

    private final String label;
    @Nullable
    private final String product;

    RestOrigin(String label, @Nullable String product) {
        this.label = label;
        this.product = product;
    }

    /**
     * The origin of the request whose context is {@code threadContext}. A {@code null} context, which some callers and mocks
     * supply, has no origin header and so maps to {@link #NO_ORIGIN}.
     */
    public static RestOrigin of(@Nullable ThreadContext threadContext) {
        return fromHeader(threadContext == null ? null : threadContext.getHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER));
    }

    /**
     * The origin of {@code request}, as told by its {@code X-elastic-product-origin} header.
     */
    public static RestOrigin of(RestRequest request) {
        return fromHeader(request.header(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER));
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
        return UNKNOWN_ORIGIN;
    }

    @Override
    public String toString() {
        return label;
    }
}
