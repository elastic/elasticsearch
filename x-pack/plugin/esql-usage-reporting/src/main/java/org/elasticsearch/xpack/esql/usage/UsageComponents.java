/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ssl.SslProfile;

import java.time.Clock;
import java.time.Duration;

/**
 * One factory method per piece of the collector, so that the changes that implement the pieces in parallel each replace the body
 * of one method and do not conflict. Until a piece is implemented its method returns the no-op or simple implementation.
 */
public final class UsageComponents {

    private UsageComponents() {}

    public static UsageAccumulator newAccumulator(UsageReportingSettings settings, UsageReportingMetrics metrics) {
        return new AtomicUsageAccumulator(metrics);
    }

    public static UsageRecordBuilder newRecordBuilder(UsageReportingSettings settings) {
        return new HostedUsageRecordBuilder(Duration.ofMillis(settings.period().millis()));
    }

    public static PendingStore newPendingStore(UsageReportingSettings settings, UsageReportingMetrics metrics) {
        return new BoundedPendingStore(settings.pendingMax(), metrics);
    }

    public static UsagePublisher newPublisher(UsageReportingSettings settings, SslProfile sslProfile, UsageReportingMetrics metrics) {
        return new HttpUsagePublisher(settings, sslProfile, metrics);
    }

    public static UsageReporter newReporter(
        UsageReportingSettings settings,
        UsageAccumulator accumulator,
        UsageRecordBuilder builder,
        PendingStore store,
        UsagePublisher publisher,
        SourceIdentity identity,
        ThreadPool threadPool,
        Clock clock,
        UsageReportingMetrics metrics
    ) {
        return new ScheduledUsageReporter(settings, accumulator, builder, store, publisher, identity, threadPool, clock, metrics);
    }
}
