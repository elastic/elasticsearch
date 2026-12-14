/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.elasticsearch.cluster.routing.ShardRouting;

/**
 * A part of the {@link ClusterInfo} that is a pure function of other {@link ClusterInfo} fields and the routing table, as opposed to one
 * (like {@link ClusterInfo#nodeUsageStatsForThreadPools}) whose starting value is arbitrary so it can only be moved by deltas.
 * <p>
 * Implementations are seeded from the routing table when the {@link ClusterInfoSimulator} is created, so every shard that is already
 * active then is already accounted for. After that they are only told about shard starts that the simulation performs, which is why
 * {@link ClusterInfoSimulator#simulateAlreadyStartedShard} does not report to them: it would count those shards twice, and it would
 * need the approximate source-node guess that the delta-based metrics need.
 * <p>
 * The result must equal recomputing from scratch from the routing table, provided every simulated start is reported.
 */
interface RoutingDerivedMetric {

    /**
     * A shard start is being simulated. The routing table may not yet reflect it, so this must depend only on the arguments and the
     * metric's own state, never on reading the routing table.
     *
     * @param initializingShard the initializing copy that is about to start. For a relocation this is the target, and
     *                          {@link ShardRouting#relocatingNodeId()} is the source node, which stops hosting the shard.
     */
    void onShardStarted(ShardRouting initializingShard);
}
