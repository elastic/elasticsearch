/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.admin.cluster.node.stats.NodeStats;
import org.elasticsearch.action.admin.cluster.node.stats.NodesStatsRequest;
import org.elasticsearch.action.admin.cluster.node.stats.NodesStatsRequestParameters;
import org.elasticsearch.action.admin.cluster.node.stats.NodesStatsResponse;
import org.elasticsearch.action.admin.indices.stats.CommonStats;
import org.elasticsearch.action.admin.indices.stats.IndicesStatsRequest;
import org.elasticsearch.action.admin.indices.stats.IndicesStatsResponse;
import org.elasticsearch.action.admin.indices.stats.ShardStats;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.AdminClient;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ClusterAdminClient;
import org.elasticsearch.client.internal.IndicesAdminClient;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.routing.allocation.DiskThresholdSettings;
import org.elasticsearch.cluster.routing.allocation.WriteLoadConstraintSettings;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.StoreStats;
import org.elasticsearch.monitor.jvm.JvmStats;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.ThreadPool;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.cluster.ClusterInfoServiceUtils.refresh;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class InternalClusterInfoServiceRefreshTests extends ESTestCase {

    public void testEstimatedHeapUsageCollectorSuccessAndFailure() {
        // We collect the estimated heap usage stats regardless of whether the decider is enabled
        final Settings settings = baseSettingsBuilder().put(
            InternalClusterInfoService.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_THRESHOLD_DECIDER_ENABLED.getKey(),
            randomBoolean()
        ).build();

        try (RefreshTestContext context = RefreshTestContext.create(settings)) {
            final Map<String, NodeHeapEstimates> nodeHeapEstimates = Map.of(
                "node-id",
                new NodeHeapEstimates(100L, 20L, randomLongBetween(1, 10_000))
            );
            final ShardId shardId = new ShardId("index", "uuid", 0);
            final ShardHeapUsageEstimates shardHeapUsageEstimates = new ShardHeapUsageEstimates(
                Map.of(shardId, new ShardAndIndexHeapUsage(10L, 5L, 3L)),
                new ShardAndIndexHeapUsage(1L, 2L, 0L)
            );
            final EstimatedHeapUsageStats estimatedHeapUsageStats = new EstimatedHeapUsageStats(nodeHeapEstimates, shardHeapUsageEstimates);
            final AtomicBoolean failEstimatedHeapUsage = new AtomicBoolean();
            final EstimatedHeapUsageCollector estimatedHeapUsageCollector = mock(EstimatedHeapUsageCollector.class);
            doAnswer(invocation -> {
                final ActionListener<EstimatedHeapUsageStats> listener = invocation.getArgument(0);
                if (failEstimatedHeapUsage.get()) {
                    listener.onFailure(new IllegalStateException("simulated estimated heap usage failure"));
                } else {
                    listener.onResponse(estimatedHeapUsageStats);
                }
                return null;
            }).when(estimatedHeapUsageCollector).collectEstimatedHeapUsage(any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                nodeStatsClient(context.threadPool()),
                estimatedHeapUsageCollector,
                CacheSizesAndCommitmentCollector.EMPTY,
                PartitionSizeCollector.EMPTY,
                SearchLaneRequirementsCollector.EMPTY
            );

            ClusterInfo clusterInfo = refresh(clusterInfoService);
            verify(estimatedHeapUsageCollector).collectEstimatedHeapUsage(any());
            assertThat(clusterInfo.getNodeHeapMetrics().get("node-id").totalBytes(), equalTo(1_000L));
            assertThat(clusterInfo.getNodeHeapMetrics().get("node-id").nodeHeapEstimates(), equalTo(nodeHeapEstimates.get("node-id")));
            assertThat(clusterInfo.getEstimatedShardHeapUsages(), equalTo(shardHeapUsageEstimates.perShard()));
            assertThat(
                clusterInfo.getDefaultShardHeapUsageForShardsWithoutMetrics(),
                equalTo(shardHeapUsageEstimates.defaultForShardsWithoutMetrics())
            );

            Mockito.clearInvocations(estimatedHeapUsageCollector);
            failEstimatedHeapUsage.set(true);
            clusterInfo = refresh(clusterInfoService);
            verify(estimatedHeapUsageCollector).collectEstimatedHeapUsage(any());
            assertThat(clusterInfo.getNodeHeapMetrics(), equalTo(Map.of()));
            assertThat(clusterInfo.getEstimatedShardHeapUsages(), equalTo(Map.of()));
            assertThat(clusterInfo.getDefaultShardHeapUsageForShardsWithoutMetrics(), equalTo(ShardAndIndexHeapUsage.ZERO));
        }
    }

    public void testNodeStatsFailureClearsNodeHeapMetrics() {
        // When node stats fail, nodeHeapMetrics must be empty even if the estimated heap usage collector succeeds.
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final EstimatedHeapUsageCollector estimatedHeapUsageCollector = mock(EstimatedHeapUsageCollector.class);
            doAnswer(invocation -> {
                final ActionListener<EstimatedHeapUsageStats> listener = invocation.getArgument(0);
                listener.onResponse(
                    new EstimatedHeapUsageStats(
                        Map.of("node-id", new NodeHeapEstimates(100L, 20L, randomNonNegativeLong())),
                        ShardHeapUsageEstimates.empty()
                    )
                );
                return null;
            }).when(estimatedHeapUsageCollector).collectEstimatedHeapUsage(any());

            final AtomicBoolean failNodeStats = new AtomicBoolean();
            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                nodeStatsClient(context.threadPool(), failNodeStats),
                estimatedHeapUsageCollector,
                CacheSizesAndCommitmentCollector.EMPTY,
                PartitionSizeCollector.EMPTY,
                SearchLaneRequirementsCollector.EMPTY
            );

            // Success: nodeHeapMetrics populated from both node stats and estimates
            ClusterInfo clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getNodeHeapMetrics().get("node-id").totalBytes(), equalTo(1_000L));

            // Node stats failure: nodeHeapMetrics empty even though estimates succeed
            failNodeStats.set(true);
            clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getNodeHeapMetrics(), equalTo(Map.of()));
        }
    }

    public void testNodeStatsRequestIncludesJvmButNotFsWhenDiskThresholdDisabled() {
        // JVM metric must always be requested; FS metric must be omitted when disk threshold is disabled.
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final AtomicBoolean jvmRequested = new AtomicBoolean(false);
            final AtomicBoolean fsRequested = new AtomicBoolean(false);
            final NoOpClient capturingClient = new NoOpClient(context.threadPool()) {
                @Override
                @SuppressWarnings("unchecked")
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (request instanceof NodesStatsRequest nodesStatsRequest) {
                        jvmRequested.set(nodesStatsRequest.requestedMetrics().contains(NodesStatsRequestParameters.Metric.JVM));
                        fsRequested.set(nodesStatsRequest.requestedMetrics().contains(NodesStatsRequestParameters.Metric.FS));
                        listener.onResponse(
                            (Response) new NodesStatsResponse(new ClusterName("cluster"), List.of(nodeStats("node-id", 1_000L)), List.of())
                        );
                    } else {
                        fail("unexpected action: " + action.name());
                    }
                }
            };

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                capturingClient,
                EstimatedHeapUsageCollector.EMPTY,
                CacheSizesAndCommitmentCollector.EMPTY,
                PartitionSizeCollector.EMPTY,
                SearchLaneRequirementsCollector.EMPTY
            );

            refresh(clusterInfoService);

            assertTrue("JVM metric must always be requested", jvmRequested.get());
            assertFalse("FS metric must not be requested when disk threshold is disabled", fsRequested.get());
        }
    }

    public void testPartitionSizeCollectorSuccessAndFailure() {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final Map<String, Long> partitionSizes = Map.of("node-id", 1234L);
            final AtomicBoolean failPartitionSizes = new AtomicBoolean();
            final PartitionSizeCollector partitionSizeCollector = mock(PartitionSizeCollector.class);
            doAnswer(invocation -> {
                final ActionListener<Map<String, Long>> listener = invocation.getArgument(1);
                if (failPartitionSizes.get()) {
                    listener.onFailure(new IllegalStateException("simulated partition size failure"));
                } else {
                    listener.onResponse(partitionSizes);
                }
                return null;
            }).when(partitionSizeCollector).collectHostedShardsPartitionSizes(any(), any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                nodeStatsClient(context.threadPool()),
                EstimatedHeapUsageCollector.EMPTY,
                CacheSizesAndCommitmentCollector.EMPTY,
                partitionSizeCollector,
                SearchLaneRequirementsCollector.EMPTY
            );

            // Success populates the ClusterInfo
            ClusterInfo clusterInfo = refresh(clusterInfoService);
            verify(partitionSizeCollector).collectHostedShardsPartitionSizes(any(), any());
            assertThat(clusterInfo.getHostedShardsPartitionSizeByNodeId(), equalTo(partitionSizes));

            // Failure returns an empty map
            Mockito.clearInvocations(partitionSizeCollector);
            failPartitionSizes.set(true);
            clusterInfo = refresh(clusterInfoService);
            verify(partitionSizeCollector).collectHostedShardsPartitionSizes(any(), any());
            assertThat(clusterInfo.getHostedShardsPartitionSizeByNodeId(), equalTo(Map.of()));
        }
    }

    public void testCacheSizesAndCommitmentCollectorSuccessAndFailure() {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final Map<ShardId, BoostedAndUnboostedCacheRequirements> shardCacheRequirements = Map.of(
                new ShardId("index", "uuid", 0),
                new BoostedAndUnboostedCacheRequirements(10L, 20L)
            );
            final Map<String, NodeCacheSizeAndCommitments> nodeCacheSizeAndCommitments = Map.of(
                "node-id",
                new NodeCacheSizeAndCommitments(100L, 10L, 30L)
            );
            final CacheSizesAndCommitmentStats cacheSizesAndCommitmentStats = new CacheSizesAndCommitmentStats(
                shardCacheRequirements,
                nodeCacheSizeAndCommitments
            );
            final AtomicBoolean failCacheSizesAndCommitmentStats = new AtomicBoolean();
            final CacheSizesAndCommitmentCollector cacheSizesAndCommitmentCollector = mock(CacheSizesAndCommitmentCollector.class);
            doAnswer(invocation -> {
                final ActionListener<CacheSizesAndCommitmentStats> listener = invocation.getArgument(1);
                if (failCacheSizesAndCommitmentStats.get()) {
                    listener.onFailure(new IllegalStateException("simulated cache sizes and commitment stats failure"));
                } else {
                    listener.onResponse(cacheSizesAndCommitmentStats);
                }
                return null;
            }).when(cacheSizesAndCommitmentCollector).collectCacheSizesAndCommitmentStats(any(), any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                nodeStatsClient(context.threadPool()),
                EstimatedHeapUsageCollector.EMPTY,
                cacheSizesAndCommitmentCollector,
                PartitionSizeCollector.EMPTY,
                SearchLaneRequirementsCollector.EMPTY
            );

            ClusterInfo clusterInfo = refresh(clusterInfoService);
            verify(cacheSizesAndCommitmentCollector).collectCacheSizesAndCommitmentStats(any(), any());
            assertThat(clusterInfo.getShardCacheRequirements(), equalTo(shardCacheRequirements));
            assertThat(clusterInfo.getNodeCacheSizeAndCommitments(), equalTo(nodeCacheSizeAndCommitments));

            Mockito.clearInvocations(cacheSizesAndCommitmentCollector);
            failCacheSizesAndCommitmentStats.set(true);
            clusterInfo = refresh(clusterInfoService);
            verify(cacheSizesAndCommitmentCollector).collectCacheSizesAndCommitmentStats(any(), any());
            assertThat(clusterInfo.getShardCacheRequirements(), equalTo(Map.of()));
            assertThat(clusterInfo.getNodeCacheSizeAndCommitments(), equalTo(Map.of()));
        }
    }

    public void testSearchLaneRequirementsCollectorSuccessAndFailure() {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final Map<ShardId, Double> laneRequirements = Map.of(new ShardId("index", "uuid", 0), 3.2);
            final AtomicBoolean failLaneRequirements = new AtomicBoolean();
            final SearchLaneRequirementsCollector searchLaneRequirementsCollector = mock(SearchLaneRequirementsCollector.class);
            doAnswer(invocation -> {
                final ActionListener<Map<ShardId, Double>> listener = invocation.getArgument(1);
                if (failLaneRequirements.get()) {
                    listener.onFailure(new IllegalStateException("simulated search lane requirements failure"));
                } else {
                    listener.onResponse(laneRequirements);
                }
                return null;
            }).when(searchLaneRequirementsCollector).collectSearchLaneRequirements(any(), any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                nodeStatsClient(context.threadPool()),
                EstimatedHeapUsageCollector.EMPTY,
                CacheSizesAndCommitmentCollector.EMPTY,
                PartitionSizeCollector.EMPTY,
                searchLaneRequirementsCollector
            );

            // Success populates the ClusterInfo
            ClusterInfo clusterInfo = refresh(clusterInfoService);
            verify(searchLaneRequirementsCollector).collectSearchLaneRequirements(any(), any());
            assertThat(clusterInfo.getShardSearchLaneRequirements(), equalTo(laneRequirements));

            // Failure returns an empty map
            Mockito.clearInvocations(searchLaneRequirementsCollector);
            failLaneRequirements.set(true);
            clusterInfo = refresh(clusterInfoService);
            verify(searchLaneRequirementsCollector).collectSearchLaneRequirements(any(), any());
            assertThat(clusterInfo.getShardSearchLaneRequirements(), equalTo(Map.of()));
        }
    }

    public void testSearchLoadMetricsCollectorSuccessAndFailure() {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = searchCopyDemands();
            final Map<String, NodeSearchCapacity> capacities = nodeSearchCapacities();
            final Map<ShardId, SearchCopyDemand> shardDemands = Map.of(
                new ShardId(randomIdentifier(), randomUUID(), randomIntBetween(0, 10)),
                new SearchCopyDemand(9.0, 4.0)
            );
            final Map<Index, SearchCopyDemand> coordinatorDemands = Map.of(
                new Index(randomIdentifier(), randomUUID()),
                new SearchCopyDemand(3.0, 5.0)
            );
            final Map<ClusterInfo.NodeAndShard, Map<String, SearchCopyDemand>> windowDemands = Map.of(
                demands.keySet().iterator().next(),
                Map.of("recent", new SearchCopyDemand(1.0, 2.0))
            );
            final SearchLoadMetrics searchLoadMetrics = new SearchLoadMetrics(
                demands,
                capacities,
                shardDemands,
                coordinatorDemands,
                windowDemands
            );
            final AtomicBoolean failSearchLoadMetrics = new AtomicBoolean();
            final SearchLoadMetricsCollector searchLoadMetricsCollector = mock(SearchLoadMetricsCollector.class);
            doAnswer(invocation -> {
                final ActionListener<SearchLoadMetrics> listener = invocation.getArgument(1);
                if (failSearchLoadMetrics.get()) {
                    listener.onFailure(new IllegalStateException("simulated search load metrics failure"));
                } else {
                    listener.onResponse(searchLoadMetrics);
                }
                return null;
            }).when(searchLoadMetricsCollector).collectSearchLoadMetrics(any(), any());

            final InternalClusterInfoService clusterInfoService = searchLoadClusterInfoService(context, searchLoadMetricsCollector);

            // Success populates both ClusterInfo maps from the one snapshot.
            ClusterInfo clusterInfo = refresh(clusterInfoService);
            verify(searchLoadMetricsCollector).collectSearchLoadMetrics(any(), any());
            assertThat(clusterInfo.getSearchCopyDemands(), equalTo(demands));
            assertThat(clusterInfo.getNodeSearchCapacities(), equalTo(capacities));
            assertThat(clusterInfo.getPerShardDemands(), equalTo(shardDemands));
            assertThat(clusterInfo.getCoordinatorDemands(), equalTo(coordinatorDemands));
            assertThat(clusterInfo.getSearchCopyWindowDemands(), equalTo(windowDemands));

            // Failure clears the maps.
            Mockito.clearInvocations(searchLoadMetricsCollector);
            failSearchLoadMetrics.set(true);
            clusterInfo = refresh(clusterInfoService);
            verify(searchLoadMetricsCollector).collectSearchLoadMetrics(any(), any());
            assertThat(clusterInfo.getSearchCopyDemands(), equalTo(Map.of()));
            assertThat(clusterInfo.getNodeSearchCapacities(), equalTo(Map.of()));
            assertThat(clusterInfo.getPerShardDemands(), equalTo(Map.of()));
            assertThat(clusterInfo.getCoordinatorDemands(), equalTo(Map.of()));
            assertThat(clusterInfo.getSearchCopyWindowDemands(), equalTo(Map.of()));
        }
    }

    public void testSearchLoadMetricsCollectorReleasesRefreshAfterThrow() {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = searchCopyDemands();
            final Map<String, NodeSearchCapacity> capacities = nodeSearchCapacities();
            final SearchLoadMetricsCollector searchLoadMetricsCollector = mock(SearchLoadMetricsCollector.class);
            doAnswer(invocation -> { throw new IllegalStateException("simulated search load metrics failure"); }).when(
                searchLoadMetricsCollector
            ).collectSearchLoadMetrics(any(), any());

            final InternalClusterInfoService clusterInfoService = searchLoadClusterInfoService(context, searchLoadMetricsCollector);

            // A throw before the listener still finishes this refresh with empty maps.
            ClusterInfo clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getSearchCopyDemands(), equalTo(Map.of()));
            assertThat(clusterInfo.getNodeSearchCapacities(), equalTo(Map.of()));
            assertThat(clusterInfo.getPerShardDemands(), equalTo(Map.of()));

            // A later refresh still runs.
            doAnswer(invocation -> {
                final ActionListener<SearchLoadMetrics> listener = invocation.getArgument(1);
                listener.onResponse(new SearchLoadMetrics(demands, capacities));
                return null;
            }).when(searchLoadMetricsCollector).collectSearchLoadMetrics(any(), any());
            clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getSearchCopyDemands(), equalTo(demands));
            assertThat(clusterInfo.getNodeSearchCapacities(), equalTo(capacities));
            assertThat(clusterInfo.getPerShardDemands(), equalTo(Map.of()));
        }
    }

    public void testEstimatedHeapUsageCollectorReleasesRefreshAfterThrow() {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final Map<String, NodeHeapEstimates> nodeHeapEstimates = Map.of(
                "node-id",
                new NodeHeapEstimates(100L, 20L, randomLongBetween(1, 10_000))
            );
            final ShardHeapUsageEstimates shardHeapUsageEstimates = ShardHeapUsageEstimates.empty();
            final EstimatedHeapUsageCollector estimatedHeapUsageCollector = mock(EstimatedHeapUsageCollector.class);
            doAnswer(invocation -> { throw new IllegalStateException("simulated estimated heap usage failure"); }).when(
                estimatedHeapUsageCollector
            ).collectEstimatedHeapUsage(any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                nodeStatsClient(context.threadPool()),
                estimatedHeapUsageCollector,
                CacheSizesAndCommitmentCollector.EMPTY,
                PartitionSizeCollector.EMPTY,
                SearchLaneRequirementsCollector.EMPTY
            );

            ClusterInfo clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getNodeHeapMetrics(), equalTo(Map.of()));
            assertThat(clusterInfo.getEstimatedShardHeapUsages(), equalTo(Map.of()));

            doAnswer(invocation -> {
                final ActionListener<EstimatedHeapUsageStats> listener = invocation.getArgument(0);
                listener.onResponse(new EstimatedHeapUsageStats(nodeHeapEstimates, shardHeapUsageEstimates));
                return null;
            }).when(estimatedHeapUsageCollector).collectEstimatedHeapUsage(any());
            clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getNodeHeapMetrics().get("node-id").nodeHeapEstimates(), equalTo(nodeHeapEstimates.get("node-id")));
        }
    }

    public void testPartitionSizeCollectorReleasesRefreshAfterThrow() {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final Map<String, Long> partitionSizes = Map.of("node-id", 1234L);
            final PartitionSizeCollector partitionSizeCollector = mock(PartitionSizeCollector.class);
            doAnswer(invocation -> { throw new IllegalStateException("simulated partition size failure"); }).when(partitionSizeCollector)
                .collectHostedShardsPartitionSizes(any(), any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                nodeStatsClient(context.threadPool()),
                EstimatedHeapUsageCollector.EMPTY,
                CacheSizesAndCommitmentCollector.EMPTY,
                partitionSizeCollector,
                SearchLaneRequirementsCollector.EMPTY
            );

            ClusterInfo clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getHostedShardsPartitionSizeByNodeId(), equalTo(Map.of()));

            doAnswer(invocation -> {
                final ActionListener<Map<String, Long>> listener = invocation.getArgument(1);
                listener.onResponse(partitionSizes);
                return null;
            }).when(partitionSizeCollector).collectHostedShardsPartitionSizes(any(), any());
            clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getHostedShardsPartitionSizeByNodeId(), equalTo(partitionSizes));
        }
    }

    public void testCacheSizesAndCommitmentCollectorReleasesRefreshAfterThrow() {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final CacheSizesAndCommitmentStats stats = new CacheSizesAndCommitmentStats(
                Map.of(new ShardId("index", "uuid", 0), new BoostedAndUnboostedCacheRequirements(10L, 20L)),
                Map.of("node-id", new NodeCacheSizeAndCommitments(100L, 10L, 30L))
            );
            final CacheSizesAndCommitmentCollector cacheSizesAndCommitmentCollector = mock(CacheSizesAndCommitmentCollector.class);
            doAnswer(invocation -> { throw new IllegalStateException("simulated cache sizes failure"); }).when(
                cacheSizesAndCommitmentCollector
            ).collectCacheSizesAndCommitmentStats(any(), any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                nodeStatsClient(context.threadPool()),
                EstimatedHeapUsageCollector.EMPTY,
                cacheSizesAndCommitmentCollector,
                PartitionSizeCollector.EMPTY,
                SearchLaneRequirementsCollector.EMPTY
            );

            ClusterInfo clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getShardCacheRequirements(), equalTo(Map.of()));
            assertThat(clusterInfo.getNodeCacheSizeAndCommitments(), equalTo(Map.of()));

            doAnswer(invocation -> {
                final ActionListener<CacheSizesAndCommitmentStats> listener = invocation.getArgument(1);
                listener.onResponse(stats);
                return null;
            }).when(cacheSizesAndCommitmentCollector).collectCacheSizesAndCommitmentStats(any(), any());
            clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getShardCacheRequirements(), equalTo(stats.shardCacheRequirements()));
            assertThat(clusterInfo.getNodeCacheSizeAndCommitments(), equalTo(stats.nodeCacheSizeAndCommitments()));
        }
    }

    public void testSearchLaneRequirementsCollectorReleasesRefreshAfterThrow() {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final Map<ShardId, Double> laneRequirements = Map.of(new ShardId("index", "uuid", 0), 1.5d);
            final SearchLaneRequirementsCollector searchLaneRequirementsCollector = mock(SearchLaneRequirementsCollector.class);
            doAnswer(invocation -> { throw new IllegalStateException("simulated search lane requirements failure"); }).when(
                searchLaneRequirementsCollector
            ).collectSearchLaneRequirements(any(), any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                nodeStatsClient(context.threadPool()),
                EstimatedHeapUsageCollector.EMPTY,
                CacheSizesAndCommitmentCollector.EMPTY,
                PartitionSizeCollector.EMPTY,
                searchLaneRequirementsCollector
            );

            ClusterInfo clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getShardSearchLaneRequirements(), equalTo(Map.of()));

            doAnswer(invocation -> {
                final ActionListener<Map<ShardId, Double>> listener = invocation.getArgument(1);
                listener.onResponse(laneRequirements);
                return null;
            }).when(searchLaneRequirementsCollector).collectSearchLaneRequirements(any(), any());
            clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getShardSearchLaneRequirements(), equalTo(laneRequirements));
        }
    }

    public void testSearchLoadMetricsCollectorCompletesAfterReturn() throws Exception {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = searchCopyDemands();
            final Map<String, NodeSearchCapacity> capacities = nodeSearchCapacities();
            final SearchLoadMetrics metrics = new SearchLoadMetrics(demands, capacities);
            final AtomicReference<ActionListener<SearchLoadMetrics>> pending = new AtomicReference<>();
            final CountDownLatch collectorEntered = new CountDownLatch(1);
            final CountDownLatch allowReturn = new CountDownLatch(1);
            final SearchLoadMetricsCollector searchLoadMetricsCollector = mock(SearchLoadMetricsCollector.class);
            doAnswer(invocation -> {
                pending.set(invocation.getArgument(1));
                collectorEntered.countDown();
                assertTrue(allowReturn.await(10, TimeUnit.SECONDS));
                return null;
            }).when(searchLoadMetricsCollector).collectSearchLoadMetrics(any(), any());

            final InternalClusterInfoService clusterInfoService = searchLoadClusterInfoService(context, searchLoadMetricsCollector);

            final PlainActionFuture<ClusterInfo> future = new PlainActionFuture<>();
            final AtomicReference<Throwable> refreshFailure = new AtomicReference<>();
            final Thread refreshThread = new Thread(() -> {
                try {
                    clusterInfoService.refreshAsync(future);
                } catch (Throwable t) {
                    refreshFailure.set(t);
                }
            });
            refreshThread.start();
            try {
                assertTrue(collectorEntered.await(10, TimeUnit.SECONDS));
                allowReturn.countDown();
                refreshThread.join(10_000);
                assertFalse(refreshThread.isAlive());
                assertNull(refreshFailure.get());
                // The collector has returned without completing the listener, so the refresh is still open.
                assertFalse(future.isDone());

                pending.get().onResponse(metrics);
                final ClusterInfo clusterInfo = future.actionGet(10, TimeUnit.SECONDS);
                assertThat(clusterInfo.getSearchCopyDemands(), equalTo(demands));
                assertThat(clusterInfo.getNodeSearchCapacities(), equalTo(capacities));
                assertThat(clusterInfo.getPerShardDemands(), equalTo(Map.of()));
            } finally {
                allowReturn.countDown();
                refreshThread.join(10_000);
            }
        }
    }

    private static Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands() {
        return Map.of(
            new ClusterInfo.NodeAndShard(randomIdentifier(), new ShardId(randomIdentifier(), randomUUID(), randomIntBetween(0, 10))),
            new SearchCopyDemand(randomDouble(), randomDouble())
        );
    }

    private static Map<String, NodeSearchCapacity> nodeSearchCapacities() {
        return Map.of(
            randomIdentifier(),
            new NodeSearchCapacity(randomDoubleBetween(0.1, 64.0, true), randomDoubleBetween(0.1, 64.0, true))
        );
    }

    public void testNodeUsageStatsCollectorReleasesRefreshAfterThrow() {
        final Settings settings = baseSettingsBuilder().put(
            WriteLoadConstraintSettings.WRITE_LOAD_DECIDER_ENABLED_SETTING.getKey(),
            WriteLoadConstraintSettings.WriteLoadDeciderStatus.LOW_THRESHOLD_ONLY
        )
            .put(
                WriteLoadConstraintSettings.WRITE_LOAD_DECIDER_SHARD_WRITE_LOAD_TYPE_SETTING.getKey(),
                WriteLoadConstraintSettings.WriteLoadDeciderShardWriteLoadType.AVERAGE
            )
            .build();
        try (RefreshTestContext context = RefreshTestContext.create(settings)) {
            final ShardId shardId = new ShardId("index", "uuid", 0);
            final Map<String, NodeUsageStatsForThreadPools> nodeUsage = Map.of(
                "node-id",
                new NodeUsageStatsForThreadPools(
                    "node-id",
                    Map.of("write", new NodeUsageStatsForThreadPools.ThreadPoolUsageStats(1, 0.5f, 0L))
                )
            );
            final Map<ShardId, Double> shardWriteLoads = Map.of(shardId, 2.0d);
            final NodeUsageStatsForThreadPoolsCollector collector = mock(NodeUsageStatsForThreadPoolsCollector.class);
            doAnswer(invocation -> { throw new IllegalStateException("simulated node usage stats failure"); }).when(collector)
                .collectUsageStats(any(), any(), anyBoolean(), any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                nodeStatsClient(context.threadPool()),
                EstimatedHeapUsageCollector.EMPTY,
                CacheSizesAndCommitmentCollector.EMPTY,
                PartitionSizeCollector.EMPTY,
                SearchLaneRequirementsCollector.EMPTY,
                SearchLoadMetricsCollector.EMPTY,
                collector
            );

            ClusterInfo clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getNodeUsageStatsForThreadPools(), equalTo(Map.of()));
            assertThat(clusterInfo.getShardWriteLoads(), equalTo(Map.of()));

            doAnswer(invocation -> {
                final ActionListener<NodeUsageStatsForThreadPoolsCollector.CollectedUsageStats> listener = invocation.getArgument(3);
                listener.onResponse(new NodeUsageStatsForThreadPoolsCollector.CollectedUsageStats(nodeUsage, shardWriteLoads));
                return null;
            }).when(collector).collectUsageStats(any(), any(), anyBoolean(), any());
            clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getNodeUsageStatsForThreadPools(), equalTo(nodeUsage));
            assertThat(clusterInfo.getShardWriteLoads(), equalTo(shardWriteLoads));
        }
    }

    public void testIndicesStatsClientReleasesRefreshAfterThrow() throws Exception {
        final Settings settings = baseSettingsBuilder().put(
            DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING.getKey(),
            true
        ).build();
        try (RefreshTestContext context = RefreshTestContext.create(settings)) {
            final ShardId shardId = new ShardId("index", "uuid", 0);
            final long shardSizeInBytes = randomNonNegativeLong();
            final AtomicBoolean throwIndicesStats = new AtomicBoolean(true);
            final Client client = mock(Client.class);
            final AdminClient admin = mock(AdminClient.class);
            final IndicesAdminClient indicesAdmin = mock(IndicesAdminClient.class);
            final ClusterAdminClient clusterAdmin = mock(ClusterAdminClient.class);
            when(client.admin()).thenReturn(admin);
            when(admin.indices()).thenReturn(indicesAdmin);
            when(admin.cluster()).thenReturn(clusterAdmin);
            doAnswer(invocation -> {
                if (throwIndicesStats.get()) {
                    throw new IllegalStateException("simulated indices stats failure");
                }
                final ActionListener<IndicesStatsResponse> listener = invocation.getArgument(1);
                final IndicesStatsResponse response = mock(IndicesStatsResponse.class);
                when(response.getShardFailures()).thenReturn(List.of());
                when(response.getShards()).thenReturn(new ShardStats[] { shardStats(shardId, shardSizeInBytes) });
                listener.onResponse(response);
                return null;
            }).when(indicesAdmin).stats(any(IndicesStatsRequest.class), any());
            doAnswer(invocation -> {
                final ActionListener<NodesStatsResponse> listener = invocation.getArgument(1);
                listener.onResponse(new NodesStatsResponse(new ClusterName("cluster"), List.of(nodeStats("node-id", 1_000L)), List.of()));
                return null;
            }).when(clusterAdmin).nodesStats(any(NodesStatsRequest.class), any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                client,
                EstimatedHeapUsageCollector.EMPTY,
                CacheSizesAndCommitmentCollector.EMPTY,
                PartitionSizeCollector.EMPTY,
                SearchLaneRequirementsCollector.EMPTY
            );

            ClusterInfo clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getShardSize(shardId, true), equalTo(null));

            throwIndicesStats.set(false);
            final PlainActionFuture<ClusterInfo> future = new PlainActionFuture<>();
            // refreshAsync returns before the indices-stats callback, which is queued on this task queue.
            clusterInfoService.refreshAsync(future);
            context.taskQueue().runAllRunnableTasks();
            assertTrue(future.isDone());
            clusterInfo = future.actionGet(10, TimeUnit.SECONDS);
            assertThat(clusterInfo.getShardSize(shardId, true), equalTo(shardSizeInBytes));
            assertThat(clusterInfo.getMaxHeapSizePerNode().get("node-id"), equalTo(ByteSizeValue.ofBytes(1_000L)));
        }
    }

    public void testNodeStatsClientReleasesRefreshAfterThrow() {
        try (RefreshTestContext context = RefreshTestContext.create(baseSettings())) {
            final AtomicBoolean throwNodeStats = new AtomicBoolean(true);
            final Client client = mock(Client.class);
            final AdminClient admin = mock(AdminClient.class);
            final ClusterAdminClient clusterAdmin = mock(ClusterAdminClient.class);
            when(client.admin()).thenReturn(admin);
            when(admin.cluster()).thenReturn(clusterAdmin);
            doAnswer(invocation -> {
                if (throwNodeStats.get()) {
                    throw new IllegalStateException("simulated node stats failure");
                }
                final ActionListener<NodesStatsResponse> listener = invocation.getArgument(1);
                listener.onResponse(new NodesStatsResponse(new ClusterName("cluster"), List.of(nodeStats("node-id", 1_000L)), List.of()));
                return null;
            }).when(clusterAdmin).nodesStats(any(NodesStatsRequest.class), any());

            final InternalClusterInfoService clusterInfoService = context.createClusterInfoService(
                client,
                EstimatedHeapUsageCollector.EMPTY,
                CacheSizesAndCommitmentCollector.EMPTY,
                PartitionSizeCollector.EMPTY,
                SearchLaneRequirementsCollector.EMPTY
            );

            ClusterInfo clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getNodeLeastAvailableDiskUsages(), equalTo(Map.of()));
            assertThat(clusterInfo.getNodeMostAvailableDiskUsages(), equalTo(Map.of()));
            assertThat(clusterInfo.getNodeHeapMetrics(), equalTo(Map.of()));
            assertThat(clusterInfo.getMaxHeapSizePerNode(), equalTo(Map.of()));

            throwNodeStats.set(false);
            clusterInfo = refresh(clusterInfoService);
            assertThat(clusterInfo.getMaxHeapSizePerNode().get("node-id"), equalTo(ByteSizeValue.ofBytes(1_000L)));
        }
    }

    private static InternalClusterInfoService searchLoadClusterInfoService(
        RefreshTestContext context,
        SearchLoadMetricsCollector searchLoadMetricsCollector
    ) {
        return context.createClusterInfoService(
            nodeStatsClient(context.threadPool()),
            EstimatedHeapUsageCollector.EMPTY,
            CacheSizesAndCommitmentCollector.EMPTY,
            PartitionSizeCollector.EMPTY,
            SearchLaneRequirementsCollector.EMPTY,
            searchLoadMetricsCollector
        );
    }

    private static Settings baseSettings() {
        return baseSettingsBuilder().build();
    }

    private static Settings.Builder baseSettingsBuilder() {
        return Settings.builder()
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING.getKey(), false)
            .put(
                WriteLoadConstraintSettings.WRITE_LOAD_DECIDER_ENABLED_SETTING.getKey(),
                WriteLoadConstraintSettings.WriteLoadDeciderStatus.DISABLED
            );
    }

    private static NoOpClient nodeStatsClient(ThreadPool threadPool) {
        return nodeStatsClient(threadPool, new AtomicBoolean(false));
    }

    private static NoOpClient nodeStatsClient(ThreadPool threadPool, AtomicBoolean fail) {
        return new NoOpClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked")
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof NodesStatsRequest) {
                    if (fail.get()) {
                        listener.onFailure(new IllegalStateException("simulated node stats failure"));
                    } else {
                        listener.onResponse(
                            (Response) new NodesStatsResponse(new ClusterName("cluster"), List.of(nodeStats("node-id", 1_000L)), List.of())
                        );
                    }
                } else {
                    fail("unexpected action: " + action.name());
                }
            }
        };
    }

    private static ShardStats shardStats(ShardId shardId, long sizeInBytes) {
        final CommonStats commonStats = new CommonStats();
        commonStats.store = new StoreStats(sizeInBytes, sizeInBytes, StoreStats.UNKNOWN_RESERVED_BYTES);
        return new ShardStats(
            TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED),
            commonStats,
            null,
            null,
            null,
            "/data",
            "/data",
            false,
            false,
            0L
        );
    }

    private static NodeStats nodeStats(String nodeId, long heapMaxBytes) {
        NodeStats nodeStatsMock = mock(NodeStats.class);
        JvmStats jvmStats = mock(JvmStats.class);
        JvmStats.Mem mem = mock(JvmStats.Mem.class);
        Mockito.when(nodeStatsMock.getNode()).thenReturn(DiscoveryNodeUtils.create(nodeId));
        Mockito.when(nodeStatsMock.getJvm()).thenReturn(jvmStats);
        Mockito.when(jvmStats.getMem()).thenReturn(mem);
        Mockito.when(mem.getHeapMax()).thenReturn(ByteSizeValue.ofBytes(heapMaxBytes));
        return nodeStatsMock;
    }

    private record RefreshTestContext(
        Settings settings,
        ThreadPool threadPool,
        ClusterService clusterService,
        DeterministicTaskQueue taskQueue
    ) implements AutoCloseable {

        static RefreshTestContext create(Settings settings) {
            final ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
            final DeterministicTaskQueue deterministicTaskQueue = new DeterministicTaskQueue();
            final ThreadPool threadPool = deterministicTaskQueue.getThreadPool();
            return new RefreshTestContext(
                settings,
                threadPool,
                ClusterServiceUtils.createClusterService(threadPool, clusterSettings),
                deterministicTaskQueue
            );
        }

        InternalClusterInfoService createClusterInfoService(
            Client client,
            EstimatedHeapUsageCollector estimatedHeapUsageCollector,
            CacheSizesAndCommitmentCollector cacheSizesAndCommitmentCollector,
            PartitionSizeCollector partitionSizeCollector,
            SearchLaneRequirementsCollector searchLaneRequirementsCollector
        ) {
            return createClusterInfoService(
                client,
                estimatedHeapUsageCollector,
                cacheSizesAndCommitmentCollector,
                partitionSizeCollector,
                searchLaneRequirementsCollector,
                SearchLoadMetricsCollector.EMPTY
            );
        }

        InternalClusterInfoService createClusterInfoService(
            Client client,
            EstimatedHeapUsageCollector estimatedHeapUsageCollector,
            CacheSizesAndCommitmentCollector cacheSizesAndCommitmentCollector,
            PartitionSizeCollector partitionSizeCollector,
            SearchLaneRequirementsCollector searchLaneRequirementsCollector,
            SearchLoadMetricsCollector searchLoadMetricsCollector
        ) {
            return createClusterInfoService(
                client,
                estimatedHeapUsageCollector,
                cacheSizesAndCommitmentCollector,
                partitionSizeCollector,
                searchLaneRequirementsCollector,
                searchLoadMetricsCollector,
                NodeUsageStatsForThreadPoolsCollector.EMPTY
            );
        }

        InternalClusterInfoService createClusterInfoService(
            Client client,
            EstimatedHeapUsageCollector estimatedHeapUsageCollector,
            CacheSizesAndCommitmentCollector cacheSizesAndCommitmentCollector,
            PartitionSizeCollector partitionSizeCollector,
            SearchLaneRequirementsCollector searchLaneRequirementsCollector,
            SearchLoadMetricsCollector searchLoadMetricsCollector,
            NodeUsageStatsForThreadPoolsCollector nodeUsageStatsForThreadPoolsCollector
        ) {
            final InternalClusterInfoService clusterInfoService = new InternalClusterInfoService(
                settings,
                new WriteLoadConstraintSettings(clusterService.getClusterSettings()),
                clusterService,
                threadPool,
                client,
                estimatedHeapUsageCollector,
                cacheSizesAndCommitmentCollector,
                partitionSizeCollector,
                nodeUsageStatsForThreadPoolsCollector,
                searchLaneRequirementsCollector,
                searchLoadMetricsCollector
            );
            // Refresh is a no-op if there are no listeners, and AsyncRefresh asserts that at least one listener is notified.
            clusterInfoService.addListener(ignored -> {});
            return clusterInfoService;
        }

        @Override
        public void close() {
            clusterService.close();
        }
    }
}
