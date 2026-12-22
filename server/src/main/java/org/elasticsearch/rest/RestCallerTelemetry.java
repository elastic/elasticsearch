/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.rest;

import org.elasticsearch.usage.DirectClient;
import org.elasticsearch.usage.RestCallerUsageHolder;
import org.elasticsearch.usage.RestOrigin;

/**
 * Records who called a REST handler: the {@link RestOrigin} and the {@link DirectClient} of each request, with its outcome.
 * A response with a status of 400 or above is a failure.
 */
final class RestCallerTelemetry {

    private static final int FIRST_FAILURE_STATUS = 400;

    private final RestCallerUsageHolder usageHolder;

    RestCallerTelemetry(RestCallerUsageHolder usageHolder) {
        this.usageHolder = usageHolder;
    }

    void record(String handlerName, RestRequest request, RestStatus status) {
        RestOrigin origin = RestOrigin.of(request);
        DirectClient client = DirectClient.of(request);
        boolean failed = status.getStatus() >= FIRST_FAILURE_STATUS;
        usageHolder.record(handlerName, origin, client, failed);
    }
}
