/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import org.elasticsearch.action.admin.cluster.health.ClusterHealthResponse;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.coordination.FollowersChecker;
import org.elasticsearch.cluster.coordination.LagDetector;
import org.elasticsearch.cluster.coordination.LeaderChecker;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.disruption.BlockMasterServiceOnMaster;
import org.elasticsearch.test.disruption.BusyMasterServiceDisruption;
import org.elasticsearch.test.disruption.NetworkDisruption;
import org.elasticsearch.test.disruption.NetworkDisruption.Bridge;
import org.elasticsearch.test.disruption.NetworkDisruption.NetworkLinkDisruptionType;
import org.elasticsearch.test.disruption.NetworkDisruption.TwoPartitions;
import org.elasticsearch.test.disruption.ServiceDisruptionScheme;
import org.elasticsearch.test.disruption.SlowClusterStateProcessing;
import org.elasticsearch.transport.TransportSettings;

import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.test.ESIntegTestCase.internalCluster;
import static org.elasticsearch.test.ESTestCase.TEST_REQUEST_TIMEOUT;
import static org.elasticsearch.test.ESTestCase.assertBusy;
import static org.elasticsearch.test.ESTestCase.between;
import static org.elasticsearch.test.ESTestCase.random;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

/// Helpers for stateless tests that disrupt the cluster with a [ServiceDisruptionScheme] while a workload runs, then heal it and check
/// the workload's invariants, as [StatelessAckedIndexingIT] does. They are static so that the disruptive tests can share them without
/// adding to `AbstractStatelessPluginIntegTestCase`.
public final class StatelessDisruptions {

    private StatelessDisruptions() {}

    /// Extra time on top of [ServiceDisruptionScheme#expectedTimeToHeal()] to wait for the cluster to heal, since many cluster
    /// operations use a 30s timeout.
    private static final TimeValue HEALING_OVERHEAD = TimeValue.timeValueSeconds(40);

    /// Node settings that make the cluster notice a simulated network failure within about 5s, and heal quickly once it stops. These
    /// are the settings that `AbstractDisruptionTestCase` uses for the same purpose in stateful Elasticsearch.
    ///
    /// They do not make the master fail over: the stateless voting configuration contains only the elected master, so a master
    /// that is partitioned from every other node still commits its own publications, and keeps renewing its lease in the object
    /// store.
    public static Settings fastFaultDetectionSettings() {
        return Settings.builder()
            .put(LeaderChecker.LEADER_CHECK_TIMEOUT_SETTING.getKey(), "5s")
            .put(LeaderChecker.LEADER_CHECK_RETRY_COUNT_SETTING.getKey(), 1)
            .put(FollowersChecker.FOLLOWER_CHECK_TIMEOUT_SETTING.getKey(), "5s")
            .put(FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), 1)
            .put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), "5s")
            // remove lagging nodes quickly so that they can rejoin
            .put(LagDetector.CLUSTER_FOLLOWER_LAG_TIMEOUT_SETTING.getKey(), "5s")
            // a NetworkDelay delays connecting by the smaller of this timeout and its delay, so keep it below the default of 30s,
            // which would otherwise make cluster health requests time out after the disruption has stopped
            .put(TransportSettings.CONNECT_TIMEOUT.getKey(), "10s")
            .build();
    }

    /// Creates, without registering or starting it, one of the existing schemes at random: a network partition, a network partition
    /// with a bridge node that can reach both sides, a node cut off from all other nodes, slow cluster state processing on one node,
    /// or a blocked or busy master service. The cluster must have at least three nodes.
    public static ServiceDisruptionScheme randomDisruptionScheme() {
        final String[] nodes = internalCluster().getNodeNames();
        assert nodes.length >= 3 : "a bridge partition needs at least three nodes but there are " + nodes.length;
        return switch (between(0, 5)) {
            case 0 -> new NetworkDisruption(TwoPartitions.random(random(), nodes), randomNetworkLinkDisruptionType());
            case 1 -> new NetworkDisruption(Bridge.random(random(), nodes), randomNetworkLinkDisruptionType());
            case 2 -> new NetworkDisruption(isolate(randomFrom(nodes)), randomNetworkLinkDisruptionType());
            case 3 -> new SlowClusterStateProcessing(random());
            case 4 -> new BlockMasterServiceOnMaster(random());
            case 5 -> new BusyMasterServiceDisruption(random(), Priority.HIGH);
            default -> throw new AssertionError("unexpected disruption");
        };
    }

    /// Dropping requests, disconnecting, or delaying requests by 1s to 10s, which is shorter than the [NetworkDisruption.NetworkDelay]
    /// defaults so that a test can run several disruptions in a reasonable time.
    private static NetworkLinkDisruptionType randomNetworkLinkDisruptionType() {
        return switch (between(0, 2)) {
            case 0 -> NetworkDisruption.UNRESPONSIVE;
            case 1 -> NetworkDisruption.DISCONNECT;
            case 2 -> NetworkDisruption.NetworkDelay.random(random(), TimeValue.timeValueSeconds(1), TimeValue.timeValueSeconds(10));
            default -> throw new AssertionError("unexpected network link disruption type");
        };
    }

    /// Partitions that cut the given node off from every other node in the cluster.
    private static TwoPartitions isolate(String node) {
        final Set<String> otherNodes = Stream.of(internalCluster().getNodeNames())
            .filter(otherNode -> otherNode.equals(node) == false)
            .collect(Collectors.toSet());
        return new TwoPartitions(Set.of(node), otherNodes);
    }

    /// Stops a scheme that the test registered with `setDisruptionScheme`, waits until every node sees every node in the cluster,
    /// removes the scheme from the cluster, and retries allocating shards that exhausted their allocation retries during the
    /// disruption. It does not wait for shards to recover; tests do so for the indices they use.
    public static void heal(ServiceDisruptionScheme scheme) throws Exception {
        scheme.stopDisrupting();
        final InternalTestCluster cluster = internalCluster();
        final TimeValue timeout = TimeValue.timeValueMillis(scheme.expectedTimeToHeal().millis() + HEALING_OVERHEAD.millis());
        final String nodeCount = Integer.toString(cluster.size());
        for (String node : cluster.getNodeNames()) {
            // ask each node itself, since a node that was partitioned may not have rejoined even once the master sees all nodes
            final ClusterHealthResponse health = cluster.client(node)
                .admin()
                .cluster()
                .prepareHealth(TEST_REQUEST_TIMEOUT)
                .setLocal(true)
                .setWaitForEvents(Priority.LANGUID)
                .setWaitForNodes(nodeCount)
                .setTimeout(timeout)
                .get();
            assertThat("node [" + node + "] did not see [" + nodeCount + "] nodes after [" + scheme + "]", health.isTimedOut(), is(false));
        }
        // removes the scheme from the nodes and checks that the cluster is healthy, for example that every node is connected to every
        // other node again after a NetworkDisruption
        cluster.clearDisruptionScheme();
        // A disruption can make a shard exhaust its allocation retries, for instance if its recovery source and target were on
        // opposite sides of a partition. The reroute is not acknowledged while a node is still catching up, so retry it.
        assertBusy(() -> ClusterRerouteUtils.rerouteRetryFailed(cluster.client()));
    }
}
