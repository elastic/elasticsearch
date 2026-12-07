/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import org.elasticsearch.test.disruption.ServiceDisruptionScheme;

/// A fault that a test injects into a running cluster while a workload runs, then heals before checking the workload's invariants.
///
/// A disruption either lasts for a period, like a [ServiceDisruptionScheme] (see [#of]) that partitions the network until healed, or
/// is a one-off event, like restarting a node or failing a shard, that [#start] triggers and [#heal] waits to recover from. Tests
/// treat both the same way:
///
/// ```java
/// final Disruption disruption = randomDisruptions.next(new DisruptionContext(random(), nodes));
/// disruption.start();
/// // run the workload
/// disruption.heal();
/// // check the workload's invariants
/// ```
///
/// A disruption is used once: start it at most once, and heal it after starting it.
public interface Disruption {

    /// Starts the disruption.
    void start() throws Exception;

    /// Stops the disruption, if it is still active, and waits until the cluster has recovered from it: every node is back in the
    /// cluster, and every node sees every other node. It also retries allocating shards that exhausted their allocation retries
    /// during the disruption, but does not wait for shards to recover; tests do so for the indices they use.
    void heal() throws Exception;

    /// Adapts a [ServiceDisruptionScheme]: [#start] registers the scheme with the test cluster and starts it, and [#heal] stops it,
    /// waits for the cluster to heal, and removes it from the test cluster.
    static Disruption of(ServiceDisruptionScheme scheme) {
        return new ServiceDisruptionSchemeDisruption(scheme);
    }
}
