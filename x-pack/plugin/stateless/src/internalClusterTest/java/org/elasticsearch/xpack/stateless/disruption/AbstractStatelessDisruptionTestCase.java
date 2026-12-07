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
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.disruption.BlockMasterServiceOnMaster;
import org.elasticsearch.test.disruption.BusyMasterServiceDisruption;
import org.elasticsearch.test.disruption.NetworkDisruption;
import org.elasticsearch.test.disruption.NetworkDisruption.Bridge;
import org.elasticsearch.test.disruption.NetworkDisruption.NetworkLinkDisruptionType;
import org.elasticsearch.test.disruption.NetworkDisruption.TwoPartitions;
import org.elasticsearch.test.disruption.ServiceDisruptionScheme;
import org.elasticsearch.test.disruption.SlowClusterStateProcessing;
import org.elasticsearch.transport.TransportSettings;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Base class for stateless integration tests that run a workload while the cluster is disrupted, then heal the cluster and check
 * an invariant of the workload (for example that every acknowledged write is still readable).
 * <p>
 * This is the stateless counterpart of {@code org.elasticsearch.discovery.AbstractDisruptionTestCase}. Disruptions are
 * {@link ServiceDisruptionScheme}s registered through {@link #setDisruptionScheme}, so that the test framework applies them to nodes
 * that (re)start while they are active and clears them when the test ends.
 */
public abstract class AbstractStatelessDisruptionTestCase extends AbstractStatelessPluginIntegTestCase {

    /**
     * Extra time on top of {@link ServiceDisruptionScheme#expectedTimeToHeal()} to wait for the cluster to heal, since many cluster
     * operations use a 30s timeout.
     */
    public static final TimeValue DISRUPTION_HEALING_OVERHEAD = TimeValue.timeValueSeconds(40);

    /**
     * Node settings that make the cluster notice simulated network failures quickly, and heal quickly once they stop.
     */
    public static final Settings DISRUPTION_NODE_SETTINGS = Settings.builder()
        .put(LeaderChecker.LEADER_CHECK_TIMEOUT_SETTING.getKey(), "5s")
        .put(LeaderChecker.LEADER_CHECK_RETRY_COUNT_SETTING.getKey(), 1)
        .put(FollowersChecker.FOLLOWER_CHECK_TIMEOUT_SETTING.getKey(), "5s")
        .put(FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), 1)
        .put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), "5s")
        // remove lagging nodes quickly so that they can rejoin
        .put(LagDetector.CLUSTER_FOLLOWER_LAG_TIMEOUT_SETTING.getKey(), "5s")
        // NetworkDelay waits for the smaller of this timeout and the delay before reconnecting, so keep it below the default of
        // 30s, which would otherwise make ensureGreen and friends time out after the disruption stopped.
        .put(TransportSettings.CONNECT_TIMEOUT.getKey(), "10s")
        .build();

    private boolean skipBeforeIndexDeletionChecks;

    @Before
    public void resetSkipBeforeIndexDeletionChecks() {
        skipBeforeIndexDeletionChecks = false;
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(DISRUPTION_NODE_SETTINGS);
    }

    @Override
    public void setDisruptionScheme(ServiceDisruptionScheme scheme) {
        if (scheme instanceof NetworkDisruption networkDisruption
            && networkDisruption.getNetworkLinkDisruptionType() == NetworkDisruption.UNRESPONSIVE) {
            // The unresponsive disruption drops requests by design, so operations can stay in flight forever and the checks before
            // index deletion, which wait for them to complete, would fail.
            skipBeforeIndexDeletionChecks = true;
        }
        super.setDisruptionScheme(scheme);
    }

    @Override
    protected void beforeIndexDeletion() throws Exception {
        if (skipBeforeIndexDeletionChecks == false) {
            super.beforeIndexDeletion();
        }
    }

    /**
     * Starts a cluster with the given number of master-eligible indexing nodes and search nodes, and waits for it to form.
     *
     * @return the names of all started nodes
     */
    protected List<String> startStatelessCluster(int numIndexNodes, int numSearchNodes) {
        final List<String> nodes = new ArrayList<>(numIndexNodes + numSearchNodes);
        for (int i = 0; i < numIndexNodes; i++) {
            nodes.add(startMasterAndIndexNode());
        }
        nodes.addAll(startSearchNodes(numSearchNodes));
        ensureStableCluster(nodes.size());
        return nodes;
    }

    /**
     * Picks one of the existing disruption types at random, registers it with {@link #setDisruptionScheme}, and returns it without
     * starting it. Callers start it with {@link ServiceDisruptionScheme#startDisrupting()}, and stop and remove it with
     * {@link #healDisruption(ServiceDisruptionScheme)}. Some schemes, such as {@link BlockMasterServiceOnMaster}, cannot be started
     * again once stopped, so draw a new scheme for each round of disruption.
     */
    protected ServiceDisruptionScheme addRandomDisruptionScheme() {
        final String[] nodes = internalCluster().getNodeNames();
        final ServiceDisruptionScheme scheme = switch (randomIntBetween(0, 5)) {
            case 0 -> new NetworkDisruption(TwoPartitions.random(random(), nodes), randomNetworkLinkDisruptionType());
            case 1 -> new NetworkDisruption(Bridge.random(random(), nodes), randomNetworkLinkDisruptionType());
            case 2 -> new NetworkDisruption(isolateNode(randomFrom(nodes)), randomNetworkLinkDisruptionType());
            case 3 -> new SlowClusterStateProcessing(random());
            case 4 -> new BlockMasterServiceOnMaster(random());
            case 5 -> new BusyMasterServiceDisruption(random(), Priority.HIGH);
            default -> throw new AssertionError("unexpected disruption");
        };
        setDisruptionScheme(scheme);
        return scheme;
    }

    /**
     * A random {@link NetworkLinkDisruptionType}. The delays are kept shorter than the {@link NetworkDisruption.NetworkDelay} defaults
     * so that a test can run several disruption rounds in a reasonable time.
     */
    protected NetworkLinkDisruptionType randomNetworkLinkDisruptionType() {
        return switch (randomIntBetween(0, 2)) {
            case 0 -> NetworkDisruption.UNRESPONSIVE;
            case 1 -> NetworkDisruption.DISCONNECT;
            case 2 -> NetworkDisruption.NetworkDelay.random(random(), TimeValue.timeValueSeconds(1), TimeValue.timeValueSeconds(10));
            default -> throw new AssertionError("unexpected network link disruption type");
        };
    }

    /**
     * Partitions that separate the given node from all other nodes.
     */
    protected static TwoPartitions isolateNode(String isolatedNode) {
        final Set<String> otherNodes = Stream.of(internalCluster().getNodeNames())
            .filter(node -> node.equals(isolatedNode) == false)
            .collect(Collectors.toSet());
        return new TwoPartitions(Set.of(isolatedNode), otherNodes);
    }

    /**
     * Stops the disruption, waits until every node sees all nodes in the cluster again, and removes the disruption from the cluster so
     * that another one can be registered.
     */
    protected void healDisruption(ServiceDisruptionScheme scheme) {
        logger.info("--> stopping disruption [{}]", scheme);
        scheme.stopDisrupting();
        final TimeValue healingTimeout = TimeValue.timeValueMillis(
            scheme.expectedTimeToHeal().millis() + DISRUPTION_HEALING_OVERHEAD.millis()
        );
        final int clusterSize = internalCluster().size();
        for (String node : internalCluster().getNodeNames()) {
            ensureStableCluster(clusterSize, healingTimeout, true, node);
        }
        internalCluster().clearDisruptionScheme();
        logger.info("--> cluster healed after disruption [{}]", scheme);
    }
}
