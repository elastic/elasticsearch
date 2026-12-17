/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.telemetry.metric.DoubleHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;

/**
 * Counters for what a node that shuts down gracefully turns away once it stopped admitting exchanges, see
 * {@link ExchangeService#closeAdmission}. They show whether senders still reach a draining node, and how often they then have to go
 * elsewhere. The counts are kept by the {@link ExchangeService}, which has no telemetry of its own, and read from there.
 * <p>
 * It also times the drain: from the cutoff until the last exchange admitted before it has finished. That is not the time the server
 * waited for the drain: the server stops waiting at the deadline of {@code node.maximum_shutdown_grace_period} without cancelling
 * the drain, so a drain that completes later, while the node is still up, records a longer value. One that completes after the node
 * closed records nothing, and one recorded shortly before can miss the last export. The log lines at the cutoff and at completion
 * carry the same numbers.
 * <p>
 * Registered once per node, when the instance is built.
 */
final class ShutdownAdmissionMetrics {

    static final String SHARD_BOUND_OPENS_REFUSED = "es.esql.shutdown.shard_bound.opens.refused.total";
    static final String DATA_FEDERATION_OPENS_REFUSED = "es.esql.shutdown.data_federation.opens.refused.total";
    static final String DRAIN_DURATION = "es.esql.shutdown.drain.duration.histogram";

    private final DoubleHistogram drainDuration;

    ShutdownAdmissionMetrics(MeterRegistry meterRegistry, ExchangeService exchangeService) {
        meterRegistry.registerLongAsyncCounter(
            SHARD_BOUND_OPENS_REFUSED,
            "ESQL exchange opens for shard-bound data node work refused by a node that shuts down",
            "unit",
            exchangeService::refusedShardBoundOpens
        );
        meterRegistry.registerLongAsyncCounter(
            DATA_FEDERATION_OPENS_REFUSED,
            "ESQL exchange opens for external splits refused by a node that shuts down",
            "unit",
            exchangeService::refusedDataFederationOpens
        );
        drainDuration = meterRegistry.registerDoubleHistogram(
            DRAIN_DURATION,
            "Time from the cutoff of a node that shuts down until the ESQL exchanges it admitted before it have finished",
            "s"
        );
    }

    /** Records the duration of a completed drain, see {@link ExchangeService.DrainSummary#duration()}. */
    void recordDrainDuration(TimeValue duration) {
        drainDuration.record(duration.secondsFrac());
    }
}
