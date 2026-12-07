/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import com.carrotsearch.randomizedtesting.generators.RandomPicks;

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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.test.ESIntegTestCase.internalCluster;
import static org.elasticsearch.test.ESTestCase.TEST_REQUEST_TIMEOUT;
import static org.elasticsearch.test.ESTestCase.assertBusy;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

/// Helpers for stateless tests that disrupt the cluster with a [ServiceDisruptionScheme] while a workload runs, then heal it and check
/// the workload's invariants. They are static, so that any test can use them whatever its base class:
///
/// ```java
/// @Override
/// protected Settings.Builder nodeSettings() {
///     return super.nodeSettings().put(StatelessDisruptions.fastFaultDetectionSettings());
/// }
///
/// final ServiceDisruptionScheme scheme = StatelessDisruptions.randomDisruptionScheme(random(), nodes);
/// setDisruptionScheme(scheme);
/// scheme.startDisrupting();
/// // run the workload
/// StatelessDisruptions.heal(scheme);
/// // check the workload's invariants
/// ```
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

    /// Creates, without registering or starting it, one of the existing schemes at random, applicable to the given nodes:
    /// - a network partition that splits the nodes into two sides, possibly with a bridge node that can reach both sides;
    /// - a network partition that cuts one of the nodes off from every other node in the cluster, including nodes not in the list;
    /// - slow cluster state processing on one of the nodes;
    /// - a blocked or busy master service, if the elected master is one of the nodes.
    ///
    /// Restricting the nodes lets a test protect a node, such as a coordinating node that it sends all its requests through.
    public static ServiceDisruptionScheme randomDisruptionScheme(Random random, List<String> nodes) {
        // copied into a HashSet by the random partitions, whose iteration order, unlike that of an immutable set, depends only on the
        // node names, so that a seed reproduces the partitions
        final String[] targets = nodes.toArray(String[]::new);
        final List<Supplier<ServiceDisruptionScheme>> candidates = new ArrayList<>();
        if (targets.length >= 2) {
            candidates.add(() -> new NetworkDisruption(TwoPartitions.random(random, targets), randomNetworkLinkDisruptionType(random)));
        }
        if (targets.length >= 3) {
            candidates.add(() -> new NetworkDisruption(Bridge.random(random, targets), randomNetworkLinkDisruptionType(random)));
        }
        if (internalCluster().size() >= 2) {
            candidates.add(
                () -> new NetworkDisruption(isolate(RandomPicks.randomFrom(random, targets)), randomNetworkLinkDisruptionType(random))
            );
        }
        candidates.add(() -> new SlowClusterStateProcessing(RandomPicks.randomFrom(random, targets), random));
        if (nodes.contains(internalCluster().getMasterName())) {
            candidates.add(() -> new BlockMasterServiceOnMaster(random));
            candidates.add(() -> new BusyMasterServiceDisruption(random, Priority.HIGH));
        }
        return RandomPicks.randomFrom(random, candidates).get();
    }

    /// A random way of disrupting network links: dropping requests, disconnecting, or delaying requests by 1s to 10s. The delays are
    /// shorter than the [NetworkDisruption.NetworkDelay] defaults so that a test can run several disruptions in a reasonable time.
    public static NetworkLinkDisruptionType randomNetworkLinkDisruptionType(Random random) {
        return switch (random.nextInt(3)) {
            case 0 -> NetworkDisruption.UNRESPONSIVE;
            case 1 -> NetworkDisruption.DISCONNECT;
            case 2 -> NetworkDisruption.NetworkDelay.random(random, TimeValue.timeValueSeconds(1), TimeValue.timeValueSeconds(10));
            default -> throw new AssertionError("unexpected network link disruption type");
        };
    }

    /// Partitions that cut the given node off from every other node in the cluster.
    public static TwoPartitions isolate(String node) {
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
