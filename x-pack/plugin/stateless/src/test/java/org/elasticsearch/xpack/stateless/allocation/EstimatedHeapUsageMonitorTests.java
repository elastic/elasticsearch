/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.allocation;

import org.apache.logging.log4j.Level;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.InternalClusterInfoService;
import org.elasticsearch.cluster.NodeHeapEstimates;
import org.elasticsearch.cluster.NodeHeapMetrics;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.RerouteService;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@TestLogging(value = "org.elasticsearch.xpack.stateless.allocation.EstimatedHeapUsageMonitor:TRACE", reason = "trace log for test")
public class EstimatedHeapUsageMonitorTests extends ESTestCase {

    private long totalBytesPerNode;
    private RerouteService rerouteService;
    private AtomicLong currentTimeMillis;

    @Before
    public void initMonitorResources() throws Exception {
        totalBytesPerNode = ByteSizeUnit.GB.toBytes(between(2, 16));
        rerouteService = mock(RerouteService.class);
        // Start the clock well beyond any reroute interval used in this file.
        currentTimeMillis = new AtomicLong(randomLongBetween(TimeValue.timeValueMinutes(10).millis(), 1_000_000_000));
    }

    public void testRerouteIsNotCalledWhenStateIsNotRecovered() {
        final EstimatedHeapUsageMonitor monitor = createMonitor(
            randomBoolean(),
            between(1, 100),
            () -> ClusterState.builder(ClusterState.EMPTY_STATE)
                .blocks(ClusterBlocks.builder().addGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK).build())
                .build()
        );
        try (MockLog mockLog = MockLog.capture(EstimatedHeapUsageMonitor.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "don't reroute due to global block",
                    EstimatedHeapUsageMonitor.class.getCanonicalName(),
                    Level.TRACE,
                    "skipping monitor as the cluster state is not recovered yet"
                )
            );
            monitor.onNewInfo(createClusterInfo(between(1, 99), between(0, 3)));
            mockLog.assertAllExpectationsMatched();
            verifyNoInteractions(rerouteService);
        }
    }

    public void testRerouteIsNotCalledWhenThresholdIsDisabled() {
        final EstimatedHeapUsageMonitor monitor = createMonitor(false, between(1, 100), () -> ClusterState.EMPTY_STATE);
        try (MockLog mockLog = MockLog.capture(EstimatedHeapUsageMonitor.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "don't reroute due to threshold disabled",
                    EstimatedHeapUsageMonitor.class.getCanonicalName(),
                    Level.TRACE,
                    "skipping monitor as the estimated heap usage threshold is disabled"
                )
            );
            monitor.onNewInfo(createClusterInfo(between(1, 99), between(0, 3)));
            mockLog.assertAllExpectationsMatched();
            verifyNoInteractions(rerouteService);
        }
    }

    public void testRerouteIsNotCalledWhenHighWatermarkDisabled() {
        final int highWatermarkPercentage = between(2, 97);
        final int lowWatermarkPercentage = between(1, highWatermarkPercentage - 1);
        final var nodeIds = randNodeIds(between(1, 3));
        final var clusterState = clusterStateWithNodes(nodeIds);
        final EstimatedHeapUsageMonitor monitor = createMonitor(
            true,
            lowWatermarkPercentage,
            false,
            highWatermarkPercentage,
            () -> clusterState
        );

        // All nodes are above the high watermark, but the feature is disabled — no reroute should be triggered.
        final Map<String, NodeHeapMetrics> nodeHeapMetrics = new HashMap<>();
        nodeIds.forEach(
            nodeId -> nodeHeapMetrics.put(
                nodeId,
                new NodeHeapMetrics(
                    nodeId,
                    totalBytesPerNode,
                    validHeapEstimate(totalBytesPerNode * between(highWatermarkPercentage + 1, 100) / 100)
                )
            )
        );
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(nodeHeapMetrics).build());

        verifyNoInteractions(rerouteService);
    }

    public void testRerouteCalledWhenNodeExceedsHighWatermark() {
        final int highWatermarkPercentage = between(2, 97);
        final int lowWatermarkPercentage = between(1, highWatermarkPercentage - 1);
        final var nodeIds = randNodeIds(between(3, 5));
        final ClusterState clusterState = clusterStateWithNodes(nodeIds);
        final EstimatedHeapUsageMonitor monitor = createMonitor(
            true,
            lowWatermarkPercentage,
            true,
            highWatermarkPercentage,
            () -> clusterState
        );

        try (MockLog mockLog = MockLog.capture(EstimatedHeapUsageMonitor.class)) {
            final var expectation = new MockLog.EventuallySeenEventExpectation(
                "reroute due to heap usages exceeded high watermark",
                EstimatedHeapUsageMonitor.class.getCanonicalName(),
                Level.DEBUG,
                Strings.format(
                    "estimated heap usages exceeded the high watermark [%.2f] for nodes * triggering reroute",
                    (double) highWatermarkPercentage
                )
            );
            mockLog.addExpectation(expectation);

            // Initially all nodes are at or below the low watermark — no reroute.
            final Map<String, NodeHeapMetrics> initialUsages = new HashMap<>();
            nodeIds.forEach(
                nodeId -> initialUsages.put(
                    nodeId,
                    new NodeHeapMetrics(
                        nodeId,
                        totalBytesPerNode,
                        validHeapEstimate(totalBytesPerNode * between(0, lowWatermarkPercentage) / 100)
                    )
                )
            );
            monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(initialUsages).build());
            mockLog.assertAllExpectationsMatched();

            // One node exceeds the high watermark — reroute should fire.
            final Map<String, NodeHeapMetrics> updatedUsages = new HashMap<>(initialUsages);
            updatedUsages.put(
                nodeIds.get(0),
                new NodeHeapMetrics(
                    nodeIds.get(0),
                    totalBytesPerNode,
                    validHeapEstimate(totalBytesPerNode * between(highWatermarkPercentage + 1, 100) / 100)
                )
            );
            expectation.setExpectSeen();
            monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(updatedUsages).build());
            mockLog.assertAllExpectationsMatched();

            // An additional node exceeds the high watermark — reroute should fire again.
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "reroute due to additional node exceeding high watermark",
                    EstimatedHeapUsageMonitor.class.getCanonicalName(),
                    Level.DEBUG,
                    Strings.format(
                        "estimated heap usages exceeded the high watermark [%.2f] for nodes [%s], triggering reroute",
                        (double) highWatermarkPercentage,
                        nodeIds.get(1)
                    )
                )
            );
            final Map<String, NodeHeapMetrics> moreUsages = new HashMap<>(updatedUsages);
            moreUsages.put(
                nodeIds.get(1),
                new NodeHeapMetrics(
                    nodeIds.get(1),
                    totalBytesPerNode,
                    validHeapEstimate(totalBytesPerNode * between(highWatermarkPercentage + 1, 100) / 100)
                )
            );
            monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(moreUsages).build());
            mockLog.assertAllExpectationsMatched();

            // One node drops below the high watermark while the other remains above — reroute again for the remaining node.
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "reroute for the node remaining above the high watermark",
                    EstimatedHeapUsageMonitor.class.getCanonicalName(),
                    Level.DEBUG,
                    Strings.format(
                        "estimated heap usages for nodes [%s] remain above the high watermark [%.2f], retrying reroute",
                        nodeIds.get(1),
                        (double) highWatermarkPercentage
                    )
                )
            );
            final Map<String, NodeHeapMetrics> reducedUsages = new HashMap<>(moreUsages);
            reducedUsages.put(
                nodeIds.get(0),
                new NodeHeapMetrics(
                    nodeIds.get(0),
                    totalBytesPerNode,
                    validHeapEstimate(totalBytesPerNode * between(0, highWatermarkPercentage) / 100)
                )
            );
            monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(reducedUsages).build());
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testRerouteCalledOnEveryRefreshWhileNodeRemainsAboveHighWatermark() {
        final int highWatermarkPercentage = between(2, 97);
        final int lowWatermarkPercentage = between(1, highWatermarkPercentage - 1);

        final var nodeIds = randNodeIds(between(1, 3));
        // One node stays below the low watermark, so shards can move to it.
        final var nodeWithHeadroom = randOtherNodeIds(1);
        final Map<String, NodeHeapMetrics> withHeadroom = heapMetricsAtPercent(
            nodeWithHeadroom,
            () -> between(0, lowWatermarkPercentage - 1)
        );

        final ClusterState clusterState = clusterStateWithNodes(CollectionUtils.concatLists(nodeIds, nodeWithHeadroom));
        final EstimatedHeapUsageMonitor monitor = createMonitor(
            true,
            lowWatermarkPercentage,
            true,
            highWatermarkPercentage,
            () -> clusterState
        );

        final Map<String, NodeHeapMetrics> belowLowWatermarkUsages = new HashMap<>(withHeadroom);
        belowLowWatermarkUsages.putAll(heapMetricsAtPercent(nodeIds, () -> between(0, lowWatermarkPercentage - 1)));
        final var belowLowWatermark = ClusterInfo.builder().nodeHeapMetrics(belowLowWatermarkUsages).build();

        // All nodes below the low watermark, nothing to reroute.
        monitor.onNewInfo(belowLowWatermark);
        verifyNoInteractions(rerouteService);

        final Map<String, NodeHeapMetrics> aboveHighWatermarkUsages = new HashMap<>(withHeadroom);
        aboveHighWatermarkUsages.putAll(heapMetricsAtPercent(nodeIds, () -> between(highWatermarkPercentage + 1, 100)));
        final var aboveHighWatermark = ClusterInfo.builder().nodeHeapMetrics(aboveHighWatermarkUsages).build();

        // Nodes exceed the high watermark, then remain above it for several refreshes, one reroute per refresh.
        final int refreshesAboveHighWatermark = between(2, 5);
        for (int i = 0; i < refreshesAboveHighWatermark; i++) {
            monitor.onNewInfo(aboveHighWatermark);
        }
        verify(rerouteService, times(1)).reroute(eq("estimated heap usages exceeded high watermark"), eq(Priority.NORMAL), any());
        verify(rerouteService, times(refreshesAboveHighWatermark - 1)).reroute(
            eq("estimated heap usages remain above high watermark"),
            eq(Priority.NORMAL),
            any()
        );

        // Back below the low watermark, the single reroute is for the low watermark, and none for the high watermark.
        monitor.onNewInfo(belowLowWatermark);
        verify(rerouteService, times(1)).reroute(eq("estimated heap usages drop below low watermark"), eq(Priority.NORMAL), any());
        verifyNoMoreInteractions(rerouteService);
    }

    public void testRerouteRetryRateLimitedWhileNodeRemainsAboveHighWatermark() {
        final int highWatermarkPercentage = between(2, 97);
        final int lowWatermarkPercentage = between(1, highWatermarkPercentage - 1);
        final TimeValue rerouteInterval = TimeValue.timeValueSeconds(between(1, 60));

        final var nodeIds = randNodeIds(2);
        final var nodeWithHeadroom = randOtherNodeIds(1);
        final Map<String, NodeHeapMetrics> usages = new HashMap<>(
            heapMetricsAtPercent(CollectionUtils.concatLists(nodeIds, nodeWithHeadroom), () -> between(0, lowWatermarkPercentage - 1))
        );

        final ClusterState clusterState = clusterStateWithNodes(usages.keySet());
        final EstimatedHeapUsageMonitor monitor = createMonitor(
            true,
            lowWatermarkPercentage,
            true,
            highWatermarkPercentage,
            rerouteInterval,
            () -> clusterState
        );

        // All nodes below the low watermark, nothing to reroute.
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        verifyNoInteractions(rerouteService);

        // The first node newly exceeds the high watermark, so the monitor reroutes immediately.
        usages.putAll(heapMetricsAtPercent(nodeIds.subList(0, 1), () -> between(highWatermarkPercentage + 1, 100)));
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        verify(rerouteService, times(1)).reroute(eq("estimated heap usages exceeded high watermark"), eq(Priority.NORMAL), any());

        // It stays above the high watermark, but the interval has not elapsed, so the monitor does not retry.
        long elapsedSinceFirstRerouteMillis = 0;
        try (MockLog mockLog = MockLog.capture(EstimatedHeapUsageMonitor.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "retry skipped while the interval has not elapsed",
                    EstimatedHeapUsageMonitor.class.getCanonicalName(),
                    Level.DEBUG,
                    "not retrying reroute for nodes [" + nodeIds.get(0) + "] above the estimated heap high watermark, last reroute was *"
                )
            );
            final int refreshes = between(1, 3);
            for (int i = 0; i < refreshes; i++) {
                final long deltaMillis = randomLongBetween(1, (rerouteInterval.millis() - 1) / refreshes);
                elapsedSinceFirstRerouteMillis += deltaMillis;
                currentTimeMillis.addAndGet(deltaMillis);
                monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
            }
            mockLog.assertAllExpectationsMatched();
        }
        verifyNoMoreInteractions(rerouteService);

        // The second node newly exceeds the high watermark, so the monitor reroutes immediately.
        usages.putAll(heapMetricsAtPercent(nodeIds.subList(1, 2), () -> between(highWatermarkPercentage + 1, 100)));
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        verify(rerouteService, times(2)).reroute(eq("estimated heap usages exceeded high watermark"), eq(Priority.NORMAL), any());

        // That reroute restarts the interval: it has now elapsed since the first reroute, but not since the second one.
        currentTimeMillis.addAndGet(rerouteInterval.millis() - elapsedSinceFirstRerouteMillis);
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        verifyNoMoreInteractions(rerouteService);

        // Once the interval has elapsed since the last reroute, the monitor retries.
        currentTimeMillis.addAndGet(elapsedSinceFirstRerouteMillis);
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        verify(rerouteService, times(2)).reroute(eq("estimated heap usages exceeded high watermark"), eq(Priority.NORMAL), any());
        verify(rerouteService, times(1)).reroute(eq("estimated heap usages remain above high watermark"), eq(Priority.NORMAL), any());
        verifyNoMoreInteractions(rerouteService);

        // The second node drops below the low watermark before the interval has elapsed, so the monitor reroutes for it.
        final long elapsedSinceRetryMillis = randomLongBetween(1, rerouteInterval.millis() - 1);
        currentTimeMillis.addAndGet(elapsedSinceRetryMillis);
        usages.putAll(heapMetricsAtPercent(nodeIds.subList(1, 2), () -> between(0, lowWatermarkPercentage - 1)));
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        verify(rerouteService, times(1)).reroute(eq("estimated heap usages drop below low watermark"), eq(Priority.NORMAL), any());
        verifyNoMoreInteractions(rerouteService);

        // That reroute restarts the interval, it has now elapsed since the retry, but not since the low watermark reroute.
        currentTimeMillis.addAndGet(rerouteInterval.millis() - elapsedSinceRetryMillis);
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        verifyNoMoreInteractions(rerouteService);

        // Once the interval has elapsed since the low watermark reroute, the monitor retries for the first node.
        currentTimeMillis.addAndGet(elapsedSinceRetryMillis);
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        verify(rerouteService, times(2)).reroute(eq("estimated heap usages remain above high watermark"), eq(Priority.NORMAL), any());
        verifyNoMoreInteractions(rerouteService);
    }

    public void testRerouteNotRetriedWhileEveryIndexNodeExceedsLowWatermark() {
        final int highWatermarkPercentage = between(2, 97);
        final int lowWatermarkPercentage = between(1, highWatermarkPercentage - 1);

        // Every index node exceeds the low watermark, and some exceed the high watermark too. The search node's estimated
        // total heap usage is zero, as the master computes it, but index shards cannot move to it, so it leaves no room either.
        final Map<String, NodeHeapMetrics> usages = new HashMap<>(
            heapMetricsAtPercent(randNodeIds(between(1, 3)), () -> between(highWatermarkPercentage + 1, 100))
        );
        usages.putAll(
            heapMetricsAtPercent(randOtherNodeIds(between(0, 2)), () -> between(lowWatermarkPercentage + 1, highWatermarkPercentage))
        );

        // An index node that has joined but has no heap metrics until a later refresh.
        final String newNodeId = randOtherNodeIds(5).getLast();
        final List<String> indexNodeIds = new ArrayList<>(usages.keySet());
        indexNodeIds.add(newNodeId);
        final String searchNodeId = "search-node";
        final ClusterState clusterState = clusterStateWithNodes(indexNodeIds, searchNodeId);

        usages.put(searchNodeId, new NodeHeapMetrics(searchNodeId, totalBytesPerNode, new NodeHeapEstimates(0L, 0L, 0L)));

        final EstimatedHeapUsageMonitor monitor = createMonitor(
            true,
            lowWatermarkPercentage,
            true,
            highWatermarkPercentage,
            () -> clusterState
        );

        // Nodes newly exceeding the high watermark always trigger a reroute.
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        verify(rerouteService).reroute(eq("estimated heap usages exceeded high watermark"), eq(Priority.NORMAL), any());

        // While they stay above it, the monitor does not retry, since no node has room for their shards.
        final int refreshes = between(1, 3);
        for (int i = 0; i < refreshes; i++) {
            monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        }
        verifyNoMoreInteractions(rerouteService);

        // The new index node's heap metrics arrive with room to spare, as on a scale up, so the monitor reroutes again.
        usages.put(
            newNodeId,
            new NodeHeapMetrics(
                newNodeId,
                totalBytesPerNode,
                validHeapEstimate(totalBytesPerNode * between(0, lowWatermarkPercentage) / 100)
            )
        );
        monitor.onNewInfo(ClusterInfo.builder().nodeHeapMetrics(usages).build());
        verify(rerouteService).reroute(eq("estimated heap usages remain above high watermark"), eq(Priority.NORMAL), any());
        verifyNoMoreInteractions(rerouteService);
    }

    public void testRerouteBasedOnEstimatedHeapUsage() {
        final int lowWatermarkPercentage = between(1, 99);
        final ClusterInfo clusterInfo = createClusterInfo(lowWatermarkPercentage, 2);
        final ClusterState clusterState = clusterStateWithNodes(clusterInfo.getNodeHeapMetrics().keySet());
        final EstimatedHeapUsageMonitor monitor = createMonitor(true, lowWatermarkPercentage, () -> clusterState);

        try (MockLog mockLog = MockLog.capture(EstimatedHeapUsageMonitor.class)) {
            final var expectation = new MockLog.EventuallySeenEventExpectation(
                "reroute due to heap usages dropped below low watermark",
                EstimatedHeapUsageMonitor.class.getCanonicalName(),
                Level.DEBUG,
                Strings.format(
                    "estimated heap usages dropped below the low watermark [%.2f] for nodes * triggering reroute",
                    (double) lowWatermarkPercentage
                )
            );
            mockLog.addExpectation(expectation);

            // Initially goes above the low watermark, no reroute
            monitor.onNewInfo(clusterInfo);
            mockLog.assertAllExpectationsMatched();

            // Heap usages from one or more nodes drop below the low watermark, triggering reroute
            final AtomicBoolean heapUsageReduced = new AtomicBoolean(false);
            final var updatedClusterInfo = ClusterInfo.builder()
                .nodeHeapMetrics(
                    clusterInfo.getNodeHeapMetrics().entrySet().stream().collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, entry -> {
                        final NodeHeapMetrics nodeHeapMetrics = entry.getValue();
                        if (nodeHeapMetrics.estimatedUsageAsPercentage() > lowWatermarkPercentage
                            && (heapUsageReduced.compareAndSet(false, true) || randomBoolean())) {
                            return new NodeHeapMetrics(
                                nodeHeapMetrics.nodeId(),
                                nodeHeapMetrics.totalBytes(),
                                validHeapEstimate(nodeHeapMetrics.totalBytes() * between(0, lowWatermarkPercentage - 1) / 100)
                            );
                        } else {
                            return nodeHeapMetrics;
                        }
                    }))
                )
                .build();
            expectation.setExpectSeen();
            monitor.onNewInfo(updatedClusterInfo);
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testMonitorConfigurationNodeUsagePercentages() {
        final ClusterInfo clusterInfo = ClusterInfo.builder()
            .nodeHeapMetrics(
                Map.of(
                    "node-a",
                    new NodeHeapMetrics("node-a", 1_000L, new NodeHeapEstimates(200L, 0L, randomNonNegativeLong())),
                    "node-b",
                    new NodeHeapMetrics("node-b", 2_000L, new NodeHeapEstimates(1_000L, 0L, randomNonNegativeLong())),
                    "search-node",
                    new NodeHeapMetrics("search-node", 1_000L, new NodeHeapEstimates(0L, 0L, 0L)),
                    "left-node",
                    new NodeHeapMetrics("left-node", 1_000L, new NodeHeapEstimates(500L, 0L, randomNonNegativeLong()))
                )
            )
            .build();
        final ClusterState clusterState = clusterStateWithNodes(List.of("node-a", "node-b"), "search-node");

        assertEquals(
            Map.of("node-a", 20.0, "node-b", 50.0),
            EstimatedHeapUsageAllocationDecider.monitorConfiguration().nodeUsagePercentages().apply(clusterInfo, clusterState)
        );
    }

    /// A cluster state with the given index nodes and search nodes.
    private static ClusterState clusterStateWithNodes(Collection<String> indexNodeIds, String... searchNodeIds) {
        final DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (final var nodeId : indexNodeIds) {
            nodes.add(DiscoveryNodeUtils.builder(nodeId).roles(Set.of(DiscoveryNodeRole.INDEX_ROLE)).build());
        }
        for (final var nodeId : searchNodeIds) {
            nodes.add(DiscoveryNodeUtils.builder(nodeId).roles(Set.of(DiscoveryNodeRole.SEARCH_ROLE)).build());
        }
        return ClusterState.builder(ClusterName.DEFAULT).nodes(nodes).build();
    }

    private EstimatedHeapUsageMonitor createMonitor(boolean enabled, int lowWatermarkPercent, Supplier<ClusterState> clusterStateSupplier) {
        // High watermark defaults to 100% (unreachable) so it never fires unless explicitly configured.
        return createMonitor(enabled, lowWatermarkPercent, true, 100, clusterStateSupplier);
    }

    private EstimatedHeapUsageMonitor createMonitor(
        boolean enabled,
        int lowWatermarkPercent,
        boolean highWatermarkEnabled,
        int highWatermarkPercent,
        Supplier<ClusterState> clusterStateSupplier
    ) {
        // No reroute interval, so the monitor retries on every refresh unless a test sets one.
        return createMonitor(
            enabled,
            lowWatermarkPercent,
            highWatermarkEnabled,
            highWatermarkPercent,
            TimeValue.ZERO,
            clusterStateSupplier
        );
    }

    private EstimatedHeapUsageMonitor createMonitor(
        boolean enabled,
        int lowWatermarkPercent,
        boolean highWatermarkEnabled,
        int highWatermarkPercent,
        TimeValue rerouteInterval,
        Supplier<ClusterState> clusterStateSupplier
    ) {
        final var clusterSettings = new ClusterSettings(
            Settings.builder()
                .put(InternalClusterInfoService.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_THRESHOLD_DECIDER_ENABLED.getKey(), enabled)
                .put(
                    EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_LOW_WATERMARK.getKey(),
                    lowWatermarkPercent + "%"
                )
                .put(
                    EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_HIGH_WATERMARK_ENABLED.getKey(),
                    highWatermarkEnabled
                )
                .put(
                    EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_HIGH_WATERMARK.getKey(),
                    highWatermarkPercent + "%"
                )
                .put(
                    AbstractEstimatedHeapAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_REROUTE_INTERVAL.getKey(),
                    rerouteInterval
                )
                .build(),
            Set.of(
                InternalClusterInfoService.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_THRESHOLD_DECIDER_ENABLED,
                EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_LOW_WATERMARK,
                EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_HIGH_WATERMARK_ENABLED,
                EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_HIGH_WATERMARK,
                AbstractEstimatedHeapAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_REROUTE_INTERVAL
            )
        );
        return new EstimatedHeapUsageMonitor(
            clusterSettings,
            currentTimeMillis::get,
            clusterStateSupplier,
            rerouteService,
            EstimatedHeapUsageAllocationDecider.monitorConfiguration()
        );
    }

    private ClusterInfo createClusterInfo(int lowWatermarkPercentage, int numNodesAboveLowWatermark) {
        assert lowWatermarkPercentage > 0 && lowWatermarkPercentage < 100 : lowWatermarkPercentage;
        final Map<String, NodeHeapMetrics> nodeHeapMetrics = new HashMap<>();
        final var nodeIdsAboveLowWatermark = randNodeIds(numNodesAboveLowWatermark);
        nodeIdsAboveLowWatermark.forEach(nodeId -> {
            nodeHeapMetrics.put(
                nodeId,
                new NodeHeapMetrics(
                    nodeId,
                    totalBytesPerNode,
                    validHeapEstimate(totalBytesPerNode * between(lowWatermarkPercentage + 1, 100) / 100)
                )
            );
        });

        if (nodeIdsAboveLowWatermark.isEmpty() || randomBoolean()) {
            randOtherNodeIds(between(1, 3)).forEach(nodeId -> {
                nodeHeapMetrics.put(
                    nodeId,
                    new NodeHeapMetrics(
                        nodeId,
                        totalBytesPerNode,
                        validHeapEstimate(totalBytesPerNode * between(0, lowWatermarkPercentage - 1) / 100)
                    )
                );
            });
        }

        return ClusterInfo.builder().nodeHeapMetrics(nodeHeapMetrics).build();
    }

    private List<String> randNodeIds(int n) {
        return IntStream.range(0, n).mapToObj(id -> "node-" + id).toList();
    }

    private List<String> randOtherNodeIds(int n) {
        return IntStream.range(0, n).mapToObj(id -> "other-node-" + id).toList();
    }

    private Map<String, NodeHeapMetrics> heapMetricsAtPercent(List<String> nodeIds, IntSupplier usagePercent) {
        return nodeIds.stream()
            .collect(
                Collectors.toUnmodifiableMap(
                    nodeId -> nodeId,
                    nodeId -> new NodeHeapMetrics(
                        nodeId,
                        totalBytesPerNode,
                        validHeapEstimate(totalBytesPerNode * usagePercent.getAsInt() / 100)
                    )
                )
            );
    }

    private NodeHeapEstimates validHeapEstimate(long totalHeapUsageBytes) {
        return new NodeHeapEstimates(totalHeapUsageBytes, randomLongBetween(0, totalHeapUsageBytes), randomNonNegativeLong());
    }
}
