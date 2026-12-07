/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.coordination.FollowersChecker;
import org.elasticsearch.cluster.coordination.LagDetector;
import org.elasticsearch.cluster.coordination.LeaderChecker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.transport.TransportSettings;

/// Node settings for tests that disrupt a stateless cluster. Add them to a test's node settings, for example
///
/// ```java
/// @Override
/// protected Settings.Builder nodeSettings() {
///     return super.nodeSettings().put(StatelessDisruptionSettings.fastFaultDetection());
/// }
/// ```
public final class StatelessDisruptionSettings {

    private StatelessDisruptionSettings() {}

    /// Makes the cluster notice simulated network failures within about 5s, and heal quickly once they stop. These are the settings
    /// that `AbstractDisruptionTestCase` uses for the same purpose in stateful Elasticsearch.
    ///
    /// They do not make the master fail over: the stateless voting configuration contains only the elected master, so a master
    /// that is partitioned from every other node still commits its own publications, and keeps renewing its lease in the object
    /// store.
    public static Settings fastFaultDetection() {
        return Settings.builder()
            .put(LeaderChecker.LEADER_CHECK_TIMEOUT_SETTING.getKey(), "5s")
            .put(LeaderChecker.LEADER_CHECK_RETRY_COUNT_SETTING.getKey(), 1)
            .put(FollowersChecker.FOLLOWER_CHECK_TIMEOUT_SETTING.getKey(), "5s")
            .put(FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), 1)
            .put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), "5s")
            // remove lagging nodes quickly so that they can rejoin
            .put(LagDetector.CLUSTER_FOLLOWER_LAG_TIMEOUT_SETTING.getKey(), "5s")
            // a NetworkDisruption.NetworkDelay delays connecting by the smaller of this timeout and its delay, so keep it below the
            // default of 30s, which would otherwise make cluster health requests time out after the disruption has stopped
            .put(TransportSettings.CONNECT_TIMEOUT.getKey(), "10s")
            .build();
    }
}
