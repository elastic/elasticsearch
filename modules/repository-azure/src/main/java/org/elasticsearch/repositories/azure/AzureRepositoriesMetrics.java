/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.azure;

import org.elasticsearch.repositories.RepositoriesMetrics;
import org.elasticsearch.telemetry.metric.LongCounter;

/**
 * The metrics of Azure repositories: the ones every repository type shares, plus the Azure-only ones. A meter registry refuses a second
 * instrument with the same name, so this is built once per node and shared by all Azure repositories.
 */
public record AzureRepositoriesMetrics(RepositoriesMetrics common, LongCounter uploadCrc64FailureCounter) {

    public static final AzureRepositoriesMetrics NOOP = new AzureRepositoriesMetrics(RepositoriesMetrics.NOOP);

    /**
     * Counts upload requests that failed their CRC-64 check, with the reason in {@link #CRC64_FAILURE_REASON}. It should always be
     * zero: anything else means a request stored, or tried to store, bytes other than the ones we read. Each count also carries the
     * {@link #REPOSITORY_NAME} and {@link #PURPOSE} of the upload.
     */
    public static final String METRIC_UPLOAD_CRC64_FAILURES_TOTAL = "es.repositories.azure.upload.crc64.failure.total";
    /** Why the check failed: {@code read}, {@code rejected}, {@code missing} or {@code mismatch}. */
    public static final String CRC64_FAILURE_REASON = "es_repositories_failure_reason";
    /** The name of the repository, such as {@code stateless}, like {@code repo_name} on the other repository metrics. */
    public static final String REPOSITORY_NAME = "es_repositories_name";
    /** What the upload was for, such as {@code Translog}, like {@code purpose} on the other repository metrics. */
    public static final String PURPOSE = "es_repositories_purpose";

    public AzureRepositoriesMetrics(RepositoriesMetrics common) {
        this(
            common,
            common.meterRegistry()
                .registerLongCounter(METRIC_UPLOAD_CRC64_FAILURES_TOTAL, "Azure upload requests that failed their CRC-64 check", "unit")
        );
    }
}
