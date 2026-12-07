/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.MeterRegistry;

/**
 * Counter for the senders of data node requests that run out of the attempts to resolve the shards whose copies all failed as
 * unavailable. It shows whether the attempts run out at all.
 * <p>
 * The counter is registered once per node, when the instance is built, and shared by every sender.
 */
final class ShardResolutionMetrics {

    static final String ATTEMPTS_EXHAUSTED = "es.esql.shard_resolution.attempts_exhausted.total";

    static final ShardResolutionMetrics NOOP = new ShardResolutionMetrics(MeterRegistry.NOOP);

    private final LongCounter attemptsExhausted;

    ShardResolutionMetrics(MeterRegistry meterRegistry) {
        attemptsExhausted = meterRegistry.registerLongCounter(
            ATTEMPTS_EXHAUSTED,
            "ESQL data-node request senders that exhausted their shard resolution attempts",
            "unit"
        );
    }

    /**
     * A sender found its resolution attempts spent while a shard had no copy left to try, so it will not resolve that shard again.
     * Counted once per sender, the first time it happens. A sender whose attempts are set to zero counts at its first such shard.
     * <p>
     * This counts senders and not queries. A query has one sender per executed plan and per cluster, and nothing is shared between
     * the senders of a query that could tell them that another one has counted already. The number is an upper bound of the number
     * of queries, and answers the question it is there for: whether the attempts run out at all.
     */
    void attemptsExhausted() {
        attemptsExhausted.increment();
    }
}
