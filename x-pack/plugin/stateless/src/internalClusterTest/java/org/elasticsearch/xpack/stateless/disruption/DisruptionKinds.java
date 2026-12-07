/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import com.carrotsearch.randomizedtesting.generators.RandomPicks;

import org.elasticsearch.common.Priority;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.disruption.BlockMasterServiceOnMaster;
import org.elasticsearch.test.disruption.BusyMasterServiceDisruption;
import org.elasticsearch.test.disruption.NetworkDisruption;
import org.elasticsearch.test.disruption.NetworkDisruption.Bridge;
import org.elasticsearch.test.disruption.NetworkDisruption.NetworkLinkDisruptionType;
import org.elasticsearch.test.disruption.NetworkDisruption.TwoPartitions;
import org.elasticsearch.test.disruption.SlowClusterStateProcessing;

import java.util.Random;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.test.ESIntegTestCase.internalCluster;

/// The existing kinds of [Disruption], built on the [org.elasticsearch.test.disruption] schemes.
public final class DisruptionKinds {

    private DisruptionKinds() {}

    /// Splits the nodes into two random sides that cannot reach each other, with a random [#randomNetworkLinkDisruptionType].
    public static DisruptionKind networkPartition() {
        return networkPartition(DisruptionKinds::randomNetworkLinkDisruptionType);
    }

    /// Splits the nodes into two random sides that cannot reach each other, disrupting the links between them as `linkDisruption`
    /// chooses.
    public static DisruptionKind networkPartition(Function<Random, NetworkLinkDisruptionType> linkDisruption) {
        return new DisruptionKind() {
            @Override
            public Disruption create(DisruptionContext context) {
                return networkDisruption(context, TwoPartitions.random(context.random(), nodes(context)), linkDisruption);
            }

            @Override
            public boolean isApplicable(DisruptionContext context) {
                return context.nodes().size() >= 2;
            }
        };
    }

    /// Splits the nodes into two random sides that cannot reach each other, except through one bridge node that can reach both,
    /// with a random [#randomNetworkLinkDisruptionType].
    public static DisruptionKind networkBridge() {
        return networkBridge(DisruptionKinds::randomNetworkLinkDisruptionType);
    }

    /// Splits the nodes into two random sides that cannot reach each other, except through one bridge node that can reach both,
    /// disrupting the links between the sides as `linkDisruption` chooses.
    public static DisruptionKind networkBridge(Function<Random, NetworkLinkDisruptionType> linkDisruption) {
        return new DisruptionKind() {
            @Override
            public Disruption create(DisruptionContext context) {
                return networkDisruption(context, Bridge.random(context.random(), nodes(context)), linkDisruption);
            }

            @Override
            public boolean isApplicable(DisruptionContext context) {
                return context.nodes().size() >= 3;
            }
        };
    }

    /// Cuts one of the nodes off from every other node in the cluster, with a random [#randomNetworkLinkDisruptionType].
    public static DisruptionKind isolateNode() {
        return isolateNode(DisruptionKinds::randomNetworkLinkDisruptionType);
    }

    /// Cuts one of the nodes off from every other node in the cluster, including nodes that the context does not let it target,
    /// disrupting its links as `linkDisruption` chooses.
    public static DisruptionKind isolateNode(Function<Random, NetworkLinkDisruptionType> linkDisruption) {
        return new DisruptionKind() {
            @Override
            public Disruption create(DisruptionContext context) {
                return networkDisruption(context, isolate(RandomPicks.randomFrom(context.random(), context.nodes())), linkDisruption);
            }

            @Override
            public boolean isApplicable(DisruptionContext context) {
                // the isolated node is cut off from every other node in the cluster, not only from the nodes in the context
                return internalCluster().size() >= 2;
            }
        };
    }

    /// Delays applying cluster states on one of the nodes.
    public static DisruptionKind slowClusterStateProcessing() {
        return context -> Disruption.of(
            new SlowClusterStateProcessing(RandomPicks.randomFrom(context.random(), context.nodes()), context.random())
        );
    }

    /// Blocks the master service on the elected master, so that it cannot process cluster state updates. Applicable only if the
    /// elected master is one of the nodes that may be disrupted.
    public static DisruptionKind blockMasterService() {
        return new DisruptionKind() {
            @Override
            public Disruption create(DisruptionContext context) {
                return Disruption.of(new BlockMasterServiceOnMaster(context.random()));
            }

            @Override
            public boolean isApplicable(DisruptionContext context) {
                return context.nodes().contains(internalCluster().getMasterName());
            }
        };
    }

    /// Keeps the master service on the elected master busy with high-priority tasks, so that it is slow to process other cluster
    /// state updates. Applicable only if the elected master is one of the nodes that may be disrupted.
    public static DisruptionKind busyMasterService() {
        return new DisruptionKind() {
            @Override
            public Disruption create(DisruptionContext context) {
                return Disruption.of(new BusyMasterServiceDisruption(context.random(), Priority.HIGH));
            }

            @Override
            public boolean isApplicable(DisruptionContext context) {
                return context.nodes().contains(internalCluster().getMasterName());
            }
        };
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

    private static Disruption networkDisruption(
        DisruptionContext context,
        NetworkDisruption.DisruptedLinks links,
        Function<Random, NetworkLinkDisruptionType> linkDisruption
    ) {
        return Disruption.of(new NetworkDisruption(links, linkDisruption.apply(context.random())));
    }

    /// The nodes as an array, for the random partitions to copy into a `HashSet`, whose iteration order depends only on the node
    /// names, so that a seed reproduces the partitions. The iteration order of an immutable set also depends on a per-JVM salt.
    private static String[] nodes(DisruptionContext context) {
        return context.nodes().toArray(String[]::new);
    }
}
