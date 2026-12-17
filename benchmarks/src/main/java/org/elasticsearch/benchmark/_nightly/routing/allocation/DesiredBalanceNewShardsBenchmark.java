/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.benchmark._nightly.routing.allocation;

import org.elasticsearch.benchmark.ExtraParam;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.benchmark.routing.allocation.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.DiskUsage;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.cluster.routing.allocation.WriteLoadForecaster;
import org.elasticsearch.cluster.routing.allocation.allocator.BalancedShardsAllocator;
import org.elasticsearch.cluster.routing.allocation.allocator.BalancerSettings;
import org.elasticsearch.cluster.routing.allocation.allocator.DesiredBalance;
import org.elasticsearch.cluster.routing.allocation.allocator.DesiredBalanceComputer;
import org.elasticsearch.cluster.routing.allocation.allocator.DesiredBalanceInput;
import org.elasticsearch.cluster.routing.allocation.allocator.ShardAssignment;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.TimeProvider;
import org.elasticsearch.common.transport.TransportAddress;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.snapshots.SnapshotShardSizeInfo;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The desired balance computation when many new shards have to be allocated at once, for instance when the replicas of many indices are
 * added together, in a cluster that already holds many started shards. Each new shard that the computation starts is recorded in the
 * simulated shard sizes of the cluster info, which is why the cost of that bookkeeping, and in particular whether it copies the existing
 * shard sizes for every new shard, shows up in the score. Relocations are not recorded there, so a benchmark that only moves shards, such
 * as {@link DesiredBalanceDrainBenchmark}, does not cover it.
 * <p>
 * The {@code layout} parameter describes the cluster: the number of indices that are fully allocated, the number of indices that have
 * all their primaries started and no replicas allocated, the number of primaries of each index, and the number of nodes. The sizes of
 * the shards of the first group are all in the cluster info before the computation, the new replicas have to be derived from their
 * primaries. Default settings and deciders are used, except that the limits on concurrent recoveries are raised so that the computation
 * does not take many rounds only because of throttling.
 * <p>
 * The default is a cluster of about 42,000 shards (the size of a large project) with 2,000 new replicas. The extra layouts are a tenth
 * of the shards with 1,000 new replicas, and the same cluster with 5,000 new replicas. Each layout places the replicas away from the
 * primaries of their index: when a node holds several copies of an index the balancer relocates shards, which dominates the score.
 * <p>
 * How much the score depends on the cost of recording a new shard's size grows with how often the computation reads the simulated cluster
 * info between new shards. It reads it once per iteration, so the cost is small unless the computation starts each shard as it is
 * allocated and reads the cluster info after each one, in which case copying all the shard sizes for every new shard dominates.
 */
@Fork(1)
@Warmup(iterations = 2, time = 10)
@Measurement(iterations = 3, time = 10)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@SuppressWarnings("unused") // invoked by benchmarking framework
public class DesiredBalanceNewShardsBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    // Do NOT make any field final (even if it is not annotated with @Param)! See also
    // http://hg.openjdk.java.net/code-tools/jmh/file/tip/jmh-samples/src/main/java/org/elasticsearch/JMHSample_10_ConstantFold.java
    @Param(
        {
            // allocated indices| indices without replicas| primaries per index| nodes
            "     2000|  200|  10|  60" }
    )
    @ExtraParam({ "      400|  100|  10|  30", "     2000|  500|  10|  60" })
    public String layout = "2000|200|10|60";

    /** The most iterations of the computation, enough for it to converge. Setup fails if it does not converge within it. */
    private static final int MAX_ITERATIONS = 100_000;

    private DesiredBalanceComputer computer;
    private DesiredBalanceInput input;

    @Setup
    public void setUp() {
        final String[] p = layout.split("\\|");
        final int allocatedIndices = Integer.parseInt(p[0].trim());
        final int newReplicaIndices = Integer.parseInt(p[1].trim());
        final int primaries = Integer.parseInt(p[2].trim());
        final int nodeCount = Integer.parseInt(p[3].trim());

        final Settings settings = Settings.builder()
            .put("cluster.routing.allocation.node_concurrent_recoveries", 1_000)
            .put("cluster.routing.allocation.node_initial_primaries_recoveries", 1_000)
            .build();
        final ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

        final DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        final Map<String, DiskUsage> diskUsages = new HashMap<>();
        // large enough that the disk watermarks, which are enabled by default, do not limit where the shards go
        final long diskBytes = ByteSizeValue.ofTb(100).getBytes();
        for (int i = 0; i < nodeCount; i++) {
            final String id = "node-" + i;
            nodes.add(newNode(id, i + 1));
            diskUsages.put(id, new DiskUsage(id, id, "/data", diskBytes, diskBytes / 2));
        }

        final long shardSize = ByteSizeValue.ofGb(2).getBytes();
        final ProjectMetadata.Builder project = ProjectMetadata.builder(ProjectId.DEFAULT);
        final RoutingTable.Builder routingTable = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);
        final Map<String, Long> shardSizes = new HashMap<>();
        // without a data path ClusterInfo#hasShardMoved is true, and the computation simulates every started shard as newly started
        final Map<ClusterInfo.NodeAndShard, String> dataPaths = new HashMap<>();
        int shardCounter = 0;
        for (int i = 0; i < allocatedIndices + newReplicaIndices; i++) {
            final boolean replicasAllocated = i < allocatedIndices;
            final IndexMetadata indexMetadata = IndexMetadata.builder("index-" + i)
                .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()))
                .numberOfShards(primaries)
                .numberOfReplicas(1)
                .build();
            project.put(indexMetadata, false);
            final Index index = indexMetadata.getIndex();
            final IndexRoutingTable.Builder indexRouting = new IndexRoutingTable.Builder(
                TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY,
                index
            );
            for (int s = 0; s < primaries; s++) {
                final ShardId shardId = new ShardId(index, s);
                final String primaryNode = "node-" + (shardCounter % nodeCount);
                // far enough from the primaries of the same index that no node holds two of its copies, or the balancer starts moving
                final String replicaNode = "node-" + ((shardCounter + nodeCount / 2) % nodeCount);
                shardCounter++;
                final IndexShardRoutingTable.Builder shard = new IndexShardRoutingTable.Builder(shardId);
                shard.addShard(startedShard(shardId, true, primaryNode, shardSize));
                shardSizes.put(ClusterInfo.shardIdentifierFromRouting(shardId, true), shardSize);
                dataPaths.put(new ClusterInfo.NodeAndShard(primaryNode, shardId), "/data");
                if (replicasAllocated) {
                    shard.addShard(startedShard(shardId, false, replicaNode, shardSize));
                    shardSizes.put(ClusterInfo.shardIdentifierFromRouting(shardId, false), shardSize);
                    dataPaths.put(new ClusterInfo.NodeAndShard(replicaNode, shardId), "/data");
                } else {
                    shard.addShard(unassignedReplica(shardId));
                }
                indexRouting.addIndexShard(shard);
            }
            routingTable.add(indexRouting);
        }

        final ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .metadata(Metadata.builder().put(project))
            .routingTable(GlobalRoutingTable.builder().put(ProjectId.DEFAULT, routingTable.build()).build())
            .nodes(nodes.localNodeId("node-0").masterNodeId("node-0"))
            .build();
        final ClusterInfo clusterInfo = ClusterInfo.builder()
            .leastAvailableSpaceUsage(diskUsages)
            .mostAvailableSpaceUsage(diskUsages)
            .shardSizes(shardSizes)
            .dataPath(dataPaths)
            .build();

        final AllocationDeciders allocationDeciders = new AllocationDeciders(
            ClusterModule.createAllocationDeciders(settings, clusterSettings, List.of())
        );
        final BalancedShardsAllocator allocator = new BalancedShardsAllocator(
            new BalancerSettings(clusterSettings),
            WriteLoadForecaster.DEFAULT
        );
        final AllocationService allocationService = new AllocationService(
            allocationDeciders,
            allocator,
            () -> ClusterInfo.EMPTY,
            () -> SnapshotShardSizeInfo.EMPTY,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY,
            MeterRegistry.NOOP,
            clusterSettings
        );
        final RoutingAllocation routingAllocation = allocationService.createAllocationQueryContext(
            clusterState,
            clusterInfo,
            SnapshotShardSizeInfo.EMPTY
        ).routingAllocation();

        computer = new DesiredBalanceComputer(clusterSettings, systemTimeProvider(), allocator, (shard, allocation) -> {
            throw new AssertionError("explainer is not expected to be called");
        });
        input = DesiredBalanceInput.create(1, routingAllocation);

        // Check the computation does what the benchmark describes, which also warms the classes it uses: every new replica is assigned.
        final DesiredBalance balance = compute();
        if (balance.finishReason() != DesiredBalance.ComputationFinishReason.CONVERGED) {
            throw new AssertionError(
                "the computation did not converge within " + MAX_ITERATIONS + " iterations: " + balance.finishReason()
            );
        }
        for (ShardAssignment assignment : balance.assignments().values()) {
            if (assignment.unassigned() != 0) {
                throw new AssertionError("shards are left unassigned: " + assignment);
            }
            if (assignment.total() != 2) {
                throw new AssertionError("a shard is missing a copy: " + assignment);
            }
        }
    }

    @Benchmark
    public DesiredBalance compute() {
        final AtomicInteger remaining = new AtomicInteger(MAX_ITERATIONS);
        return computer.compute(new DesiredBalance(1, Map.of()), input, new ArrayDeque<>(), ignored -> remaining.decrementAndGet() > 0);
    }

    private static DiscoveryNode newNode(String id, int port) {
        return new DiscoveryNode(
            null,
            id,
            new TransportAddress(TransportAddress.META_ADDRESS, port),
            Map.of(),
            Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.MASTER_ROLE),
            (VersionInformation) null
        );
    }

    private static ShardRouting startedShard(ShardId shardId, boolean primary, String nodeId, long size) {
        return ShardRouting.newUnassigned(
            shardId,
            primary,
            primary ? RecoverySource.EmptyStoreRecoverySource.INSTANCE : RecoverySource.PeerRecoverySource.INSTANCE,
            new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "benchmark"),
            ShardRouting.Role.DEFAULT,
            RecoveryPriority.UNKNOWN
        ).initialize(nodeId, null, size).moveToStarted(size);
    }

    private static ShardRouting unassignedReplica(ShardId shardId) {
        return ShardRouting.newUnassigned(
            shardId,
            false,
            RecoverySource.PeerRecoverySource.INSTANCE,
            new UnassignedInfo(UnassignedInfo.Reason.REPLICA_ADDED, "benchmark"),
            ShardRouting.Role.DEFAULT,
            RecoveryPriority.UNKNOWN
        );
    }

    private static TimeProvider systemTimeProvider() {
        return new TimeProvider() {
            @Override
            public long relativeTimeInMillis() {
                return System.nanoTime() / 1_000_000;
            }

            @Override
            public long relativeTimeInNanos() {
                return System.nanoTime();
            }

            @Override
            public long rawRelativeTimeInMillis() {
                return System.nanoTime() / 1_000_000;
            }

            @Override
            public long absoluteTimeInMillis() {
                return System.currentTimeMillis();
            }
        };
    }
}
