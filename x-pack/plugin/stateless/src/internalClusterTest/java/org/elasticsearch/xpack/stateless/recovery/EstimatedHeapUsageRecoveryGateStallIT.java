/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.InternalClusterInfoService;
import org.elasticsearch.cluster.NodeHeapMetrics;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.allocation.allocator.DesiredBalanceShardsAllocator;
import org.elasticsearch.cluster.routing.allocation.allocator.ShardsAllocator;
import org.elasticsearch.cluster.routing.allocation.decider.EnableAllocationDecider;
import org.elasticsearch.cluster.routing.allocation.decider.ThrottlingAllocationDecider;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.CompositeRecoverySchedulingListener;
import org.elasticsearch.indices.recovery.DataNodeRecoveryThrottlingSettings;
import org.elasticsearch.indices.recovery.RecoveryGate;
import org.elasticsearch.indices.recovery.RecoveryGateMonitor;
import org.elasticsearch.indices.recovery.RecoverySchedulingListener;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.MockIndexEventListener;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.allocation.EstimatedHeapUsageAllocationDecider;
import org.elasticsearch.xpack.stateless.memory.ShardsMappingSizeCollector;
import org.elasticsearch.xpack.stateless.memory.StatelessMemoryMetricsService;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/// Reproduces a recovery stall seen in a test cluster: queued recoveries on an index node stay held by its
/// [EstimatedHeapUsageRecoveryGate] for as long as nothing else triggers a reroute, while another index node has headroom.
///
/// The causes are:
/// - The master prices shards without memory metrics (new or restored indices) at a small placeholder, so it assigns many
///   more of them to a node than fit once they start and report their real mapping overhead.
/// - The gate on that node blocks the remaining queued recoveries once the started ones push its estimate over the high
///   watermark.
/// - [org.elasticsearch.xpack.stateless.allocation.EstimatedHeapUsageMonitor] reroutes only when a node newly exceeds the
///   high watermark or drops below the low one. A node that stays above the high watermark gets a single reroute.
/// - The desired balance moves just enough shards to bring the node under the high watermark, counting the queued shards at
///   the placeholder price. Once the moves complete, the gate opens briefly, releases queued recoveries, and blocks again
///   when they start at their real price.
///
/// After that, no shard starts, no node crosses a watermark edge, and no reroute runs, so the queue never drains.
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class EstimatedHeapUsageRecoveryGateStallIT extends AbstractStatelessPluginIntegTestCase {

    /// Higher than the 95% default: on a 512MB test heap, a narrower gap between the watermarks leaves the second index
    /// node room for the queued shards with fewer indices.
    private static final double LOW_WATERMARK_PERCENT = 98.0;
    private static final double HIGH_WATERMARK_PERCENT = 100.0;
    private static final int FIELDS_PER_INDEX = 900;
    /// Indices whose shards start on the first index node and push it just over the high watermark.
    private static final int FILLING_INDEX_COUNT = 30;
    /// Indices assigned to the first index node after it is already full, standing in for the snapshot restore.
    private static final int QUEUED_INDEX_COUNT = 20;
    private static final long SMALL_WORKLOAD_OVERHEAD = 100;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), MockIndexEventListener.TestPlugin.class);
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(RecoveryGateMonitor.ENABLE_RECOVERY_GATES_SETTING.getKey(), true)
            .put(InternalClusterInfoService.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_THRESHOLD_DECIDER_ENABLED.getKey(), true)
            // Ensure the gate and decider are enabled even for the small (512 MB) test JVM.
            .put(EstimatedHeapUsageAllocationDecider.MINIMUM_HEAP_SIZE_FOR_ENABLEMENT.getKey(), "100mb")
            .put(ShardsMappingSizeCollector.PUBLISHING_FREQUENCY_SETTING.getKey(), TimeValue.timeValueMillis(10))
            // The test samples ClusterInfo explicitly, standing in for the 30s periodic refresh that missed the gate's short dip.
            .put(InternalClusterInfoService.INTERNAL_CLUSTER_INFO_UPDATE_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1))
            .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING.getKey(), 64)
            .put(DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey(), 2);
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.allocation.EstimatedHeapUsageMonitor:DEBUG,"
            + "org.elasticsearch.xpack.stateless.recovery.EstimatedHeapUsageRecoveryGateStallIT:INFO",
        reason = "show the monitor's edge-triggered reroutes"
    )
    public void testQueuedRecoveriesStallAfterGateReblocks() throws Exception {
        startMasterOnlyNode();
        final String nodeA = startIndexNode();
        ensureStableCluster(2);
        final String nodeAId = getNodeId(nodeA);

        updateClusterSettings(
            Settings.builder()
                // Adaptive per-shard estimate, as configured in serverless.
                .put(StatelessMemoryMetricsService.FIXED_SHARD_MEMORY_OVERHEAD_SETTING.getKey(), "-1b")
                .put(
                    EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_LOW_WATERMARK.getKey(),
                    LOW_WATERMARK_PERCENT + "%"
                )
                .put(
                    EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_HIGH_WATERMARK.getKey(),
                    HIGH_WATERMARK_PERCENT + "%"
                )
                .put(EnableAllocationDecider.CLUSTER_ROUTING_REBALANCE_ENABLE_SETTING.getKey(), "none")
        );
        setWorkloadMemoryOverheadEverywhere(SMALL_WORKLOAD_OVERHEAD);

        // Every shard reports a mapping overhead of about 1MB once started, against a placeholder of about 100KB before.
        final Map<String, Object> mapping = manyFieldsMapping();
        for (int i = 0; i < FILLING_INDEX_COUNT; i++) {
            // Hold the new indices unassigned until the node's baseline is calibrated.
            createManyFieldsIndex(
                "filling-" + i,
                mapping,
                Settings.builder().put(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", nodeA).build()
            );
        }
        for (int i = 0; i < QUEUED_INDEX_COUNT; i++) {
            createManyFieldsIndex(
                "queued-" + i,
                mapping,
                Settings.builder().put(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", nodeA).build()
            );
        }

        // Calibrate the workload overhead so that the filling shards take node A just over the high watermark. The baseline
        // without shards stays below the low watermark, so the master assigns every shard.
        final long heapMax = refreshClusterInfo().getNodeHeapMetrics().get(nodeAId).totalBytes();
        final long baselineWithSmallOverhead = heapUsage(refreshClusterInfo(), nodeAId);

        // Estimated heap of one started, empty shard of a many-fields index (about 1MB), as both the gate and the master compute it:
        // - Index mapping overhead (IndexService#getNodeMappingStats): 1KiB per mapper, counting the 900 fields plus 13 other
        // mappers (metadata fields and the like), i.e. 913 * 1024 = 934,912 bytes.
        // - Adaptive shard overhead (ShardHeapEstimator): 75KB per shard, plus nothing for segments, Lucene fields, live docs or
        // points since the index is empty, times 1.5 for the 50% adaptive extra overhead: 115,200 bytes.
        // Before the shard starts it has no metrics, so the master prices it at the placeholder of 115,200 bytes alone.
        final long expectedRealShardBytes = (FIELDS_PER_INDEX + 13) * 1024L + 115_200L;
        final long targetBaseline = (long) (heapMax * HIGH_WATERMARK_PERCENT / 100) - (FILLING_INDEX_COUNT - 2) * expectedRealShardBytes;
        final long workloadOverhead = SMALL_WORKLOAD_OVERHEAD + targetBaseline - baselineWithSmallOverhead;
        setWorkloadMemoryOverheadEverywhere(workloadOverhead);

        final ClusterInfo calibrated = refreshClusterInfo();
        logger.info("--> heap max [{}], node A baseline [{}%]", heapMax, percent(calibrated, nodeAId));
        assertThat(percent(calibrated, nodeAId), lessThan(LOW_WATERMARK_PERCENT - 1));

        // Allocate the filling indices
        updateIndexSettings(Settings.builder().putNull(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name"), "filling-*");
        ensureGreen("filling-*");
        final var gateBlocked = new CountDownLatch(1);
        internalCluster().getInstance(RecoveryGateMonitor.class, nodeA).addCallback(RecoveryGate.Outcome.BLOCK, gateBlocked::countDown);
        safeAwait(gateBlocked);
        logger.info(
            "--> node A gate blocked with {} started shards, gate estimate [{}%]",
            recoveryCounts(nodeA).started(),
            100.0 * gateEstimate(nodeA) / heapMax
        );

        // Restored shards take a while to recover. Without the delay, node A would recover the whole queue within the
        // one second for which its gate caches the estimate.
        internalCluster().getInstance(MockIndexEventListener.TestEventListener.class, nodeA).setNewDelegate(new IndexEventListener() {
            @Override
            public void beforeIndexShardRecovery(IndexShard indexShard, IndexSettings indexSettings, ActionListener<Void> listener) {
                safeSleep(TimeValue.timeValueMillis(200));
                listener.onResponse(null);
            }
        });

        // The "restore": the master has not sampled ClusterInfo since node A filled up, and prices the new shards at the
        // placeholder, so it assigns them all to node A, whose gate queues them.
        updateIndexSettings(Settings.builder().putNull(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name"), "queued-*");
        awaitRecoveryCountStats(
            Map.of(nodeA, stats -> stats.currentFromStoreQueued() == QUEUED_INDEX_COUNT && stats.currentFromStore() == 0)
        );

        // The periodic ClusterInfo refresh sees node A above the high watermark: the monitor reroutes once, but node A is the only
        // index node so nothing moves. From now on node A is in the monitor's "above high" set.
        final ClusterInfo aboveHigh = refreshClusterInfo();
        logger.info("--> master view of node A [{}%]", percent(aboveHigh, nodeAId));
        assertThat(percent(aboveHigh, nodeAId), greaterThan(HIGH_WATERMARK_PERCENT));

        final var gateReleased = new CountDownLatch(1);
        final var gateReblocked = new CountDownLatch(1);
        final var schedulingListenersA = internalCluster().getInstance(CompositeRecoverySchedulingListener.class, nodeA);
        final var gateListener = new RecoverySchedulingListener() {
            @Override
            public void onRecoveriesUnblocked(long blockedTimeMillis) {
                gateReleased.countDown();
            }

            @Override
            public void onRecoveriesBlocked(String gateName) {
                if (gateReleased.getCount() == 0) {
                    gateReblocked.countDown();
                }
            }
        };
        schedulingListenersA.addListener(gateListener);

        // A second index node joins with headroom. The join reroute moves shards off node A until the simulation, which
        // counts the queued shards at the placeholder, brings node A just below the high watermark.
        final String nodeB = startIndexNode();
        setWorkloadMemoryOverheadEverywhere(workloadOverhead);
        ensureStableCluster(3);
        final String nodeBId = getNodeId(nodeB);

        safeAwait(gateReleased);

        // Node A blocks again once it has dispatched some of its queued recoveries.
        safeAwait(gateReblocked);
        schedulingListenersA.removeListener(gateListener);
        awaitRecoveryCountStats(
            Map.of(
                nodeA,
                stats -> stats.currentFromStore() == 0 && stats.currentAsTarget() == 0 && stats.currentFromStoreQueued() > 0,
                nodeB,
                stats -> stats.currentAsTarget() == 0 && stats.currentAsTargetQueued() == 0
            )
        );

        waitNoPendingTasksOnAll();
        assertFalse(gateDecision(nodeA).mayRun());

        // The next periodic ClusterInfo refresh: node A is still (or again) above the high watermark, node B has headroom.
        final ClusterInfo stalled = refreshClusterInfo();
        final var stalledCounts = recoveryCounts(nodeA);
        logger.info(
            "--> stalled: node A master view [{}%] gate [{}%], {} started, {} queued; node B master view [{}%], {} started",
            percent(stalled, nodeAId),
            100.0 * gateEstimate(nodeA) / heapMax,
            stalledCounts.started(),
            stalledCounts.queued(),
            percent(stalled, nodeBId),
            recoveryCounts(nodeB).started()
        );
        assertThat(percent(stalled, nodeAId), greaterThan(HIGH_WATERMARK_PERCENT));
        assertThat(percent(stalled, nodeBId), lessThan(LOW_WATERMARK_PERCENT));

        // Nothing reroutes: no shard starts, node A was already above the high watermark, node B never crossed a watermark.
        final long computationsBefore = desiredBalanceAllocator().getStats().computationSubmitted();
        final long stallStart = System.nanoTime();
        for (int i = 0; i < 10; i++) {
            safeSleep(1000);
            refreshClusterInfo();
        }
        assertThat(desiredBalanceAllocator().getStats().computationSubmitted(), equalTo(computationsBefore));
        assertThat(recoveryCounts(nodeA).queued(), equalTo(stalledCounts.queued()));
        logger.info(
            "--> no reroute and no progress for [{}ms] with {} recoveries queued on node A",
            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stallStart),
            stalledCounts.queued()
        );

        // Any reroute, such as the SLM one that unblocked the QA cluster, recomputes with the current ClusterInfo and moves more.
        ClusterRerouteUtils.reroute(client());
        awaitRecoveryCountStats(Map.of(nodeA, stats -> stats.currentFromStoreQueued() < stalledCounts.queued()));
        logger.info("--> after reroute: node A {}, node B {}", recoveryCounts(nodeA), recoveryCounts(nodeB));
    }

    private void createManyFieldsIndex(String indexName, Map<String, Object> mapping, Settings extraSettings) {
        prepareCreate(indexName).setSettings(
            indexSettings(1, 0).put(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), FIELDS_PER_INDEX + 100)
                .put(extraSettings)
        ).setMapping(mapping).setWaitForActiveShards(ActiveShardCount.NONE).get();
    }

    private static Map<String, Object> manyFieldsMapping() {
        final Map<String, Object> properties = new HashMap<>();
        for (int i = 0; i < FIELDS_PER_INDEX; i++) {
            properties.put("field_" + i, Map.of("type", "keyword"));
        }
        return Map.of("properties", properties);
    }

    private void setWorkloadMemoryOverheadEverywhere(long bytes) {
        for (StatelessMemoryMetricsService service : internalCluster().getInstances(StatelessMemoryMetricsService.class)) {
            service.setWorkloadMemoryOverheadOverrideForTesting(bytes);
        }
    }

    private static long heapUsage(ClusterInfo clusterInfo, String nodeId) {
        return clusterInfo.getNodeHeapMetrics().get(nodeId).nodeHeapEstimates().totalHeapUsage();
    }

    private static double percent(ClusterInfo clusterInfo, String nodeId) {
        final NodeHeapMetrics metrics = clusterInfo.getNodeHeapMetrics().get(nodeId);
        assertNotNull("no heap metrics for " + nodeId, metrics);
        return metrics.estimatedUsageAsPercentage();
    }

    private long gateEstimate(String nodeName) {
        return internalCluster().getInstance(EstimatedHeapUsageRecoveryGate.class, nodeName).currentEstimateBytes();
    }

    private RecoveryGate.Decision gateDecision(String nodeName) {
        return internalCluster().getInstance(RecoveryGateMonitor.class, nodeName).evaluate();
    }

    private DesiredBalanceShardsAllocator desiredBalanceAllocator() {
        return asInstanceOf(DesiredBalanceShardsAllocator.class, internalCluster().getCurrentMasterNodeInstance(ShardsAllocator.class));
    }

    private record RecoveryCounts(int started, int active, int queued) {}

    private RecoveryCounts recoveryCounts(String nodeName) {
        int started = 0;
        int active = 0;
        int queued = 0;
        for (final var indexService : internalCluster().getInstance(IndicesService.class, nodeName)) {
            for (IndexShard shard : indexService) {
                final var stats = shard.recoveryStats();
                active += stats.currentFromStore() + stats.currentAsTarget();
                queued += stats.currentFromStoreQueued() + stats.currentAsTargetQueued();
                if (shard.routingEntry().started()) {
                    started++;
                }
            }
        }
        return new RecoveryCounts(started, active, queued);
    }
}
