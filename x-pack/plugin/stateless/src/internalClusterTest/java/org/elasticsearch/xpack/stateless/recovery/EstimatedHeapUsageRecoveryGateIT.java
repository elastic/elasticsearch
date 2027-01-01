/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.InternalClusterInfoService;
import org.elasticsearch.cluster.NodeHeapMetrics;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.allocation.decider.EnableAllocationDecider;
import org.elasticsearch.cluster.routing.allocation.decider.ThrottlingAllocationDecider;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.recovery.RecoveryStats;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.CompositeRecoverySchedulingListener;
import org.elasticsearch.indices.recovery.DataNodeRecoveryThrottlingSettings;
import org.elasticsearch.indices.recovery.RecoveryGate;
import org.elasticsearch.indices.recovery.RecoveryGateMonitor;
import org.elasticsearch.indices.recovery.RecoveryMetricsCollector;
import org.elasticsearch.indices.recovery.RecoverySchedulingListener;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.MockIndexEventListener;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.allocation.AbstractEstimatedHeapAllocationDecider;
import org.elasticsearch.xpack.stateless.allocation.EstimatedHeapUsageAllocationDecider;
import org.elasticsearch.xpack.stateless.allocation.EstimatedHeapUsageMonitor;
import org.elasticsearch.xpack.stateless.memory.ShardsMappingSizeCollector;
import org.elasticsearch.xpack.stateless.memory.StatelessMemoryMetricsService;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class EstimatedHeapUsageRecoveryGateIT extends AbstractStatelessPluginIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(TestTelemetryPlugin.class);
        plugins.add(MockIndexEventListener.TestPlugin.class);
        return plugins;
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(RecoveryGateMonitor.ENABLE_RECOVERY_GATES_SETTING.getKey(), true)
            // Read time directly so a short sleep after the block notification yields a positive duration.
            .put(ThreadPool.ESTIMATED_TIME_INTERVAL_SETTING.getKey(), TimeValue.ZERO)
            .put(InternalClusterInfoService.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_THRESHOLD_DECIDER_ENABLED.getKey(), true)
            // Ensure the gate is enabled even for the small (512 MB) test JVM.
            .put(EstimatedHeapUsageAllocationDecider.MINIMUM_HEAP_SIZE_FOR_ENABLEMENT.getKey(), "100mb")
            // Publish memory metrics quickly so the master's view catches up fast.
            .put(ShardsMappingSizeCollector.PUBLISHING_FREQUENCY_SETTING.getKey(), TimeValue.timeValueMillis(10))
            // Tests refresh ClusterInfo explicitly.
            .put(InternalClusterInfoService.INTERNAL_CLUSTER_INFO_UPDATE_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1))
            .put(
                AbstractEstimatedHeapAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_REROUTE_INTERVAL.getKey(),
                TimeValue.ZERO
            );
    }

    public void testDefersRecoveriesUntilEstimateDropsBelowWatermark() throws Exception {
        final String indexNodeName = startGateBlockedIndexNode();
        final TestTelemetryPlugin telemetry = getTelemetryPlugin(indexNodeName);
        telemetry.resetMeter();
        final String indexName = createIndexWithBlockedRecovery(indexNodeName);
        safeSleep(randomIntBetween(5, 50));
        assertThat(
            "a gate-deferred recovery must identify its gate in the recovery API",
            indicesAdmin().prepareRecoveries(indexName).get().toString(),
            allOf(containsString("\"gate\" : \"estimated_heap\""), containsString("\"blocked_for_millis\""))
        );

        telemetry.collect();
        assertThat(
            getLastLongAsyncGaugeValue(RecoveryMetricsCollector.RECOVERY_GATE_BLOCKED_CURRENT_DURATION_METRIC, telemetry),
            greaterThan(0L)
        );
        assertThat(getLastLongAsyncGaugeValue(RecoveryMetricsCollector.RECOVERY_GATE_BLOCKED_CURRENT_METRIC, telemetry), equalTo(1L));
        assertCurrentGateHasPendingRecoveries(telemetry, true);
        assertThat(telemetry.getLongHistogramMeasurement(RecoveryMetricsCollector.RECOVERY_GATE_BLOCKED_DURATION_METRIC), empty());
        final List<Measurement> blockCount = telemetry.getLongCounterMeasurement(
            RecoveryMetricsCollector.RECOVERY_GATE_BLOCKED_TOTAL_METRIC
        );
        assertThat(blockCount, hasSize(1));
        assertThat(blockCount.getFirst().getLong(), equalTo(1L));
        assertThat(
            blockCount.getFirst().attributes().get(RecoveryMetricsCollector.RECOVERY_GATE_NAME_ATTRIBUTE_KEY),
            equalTo("estimated_heap")
        );
        assertThat(getLastLongGaugeValue(EstimatedHeapUsageRecoveryGate.ESTIMATED_HEAP_USAGE_METRIC, telemetry), greaterThan(0L));
        assertThat(
            getLastDoubleGaugeValue(EstimatedHeapUsageRecoveryGate.ESTIMATED_HEAP_USAGE_DELTA_PERCENTAGE_METRIC, telemetry),
            lessThan(0.0)
        );
        assertThat(
            telemetry.getLongHistogramMeasurement(EstimatedHeapUsageRecoveryGate.ESTIMATED_HEAP_COMPUTATION_TIME_METRIC),
            not(empty())
        );

        // Drop the node's estimate below the watermark: the gate opens and the monitor's periodic re-evaluation resumes the held
        // recovery
        final CountDownLatch gateOpened = awaitGateOutcome(indexNodeName, RecoveryGate.Outcome.RUN);
        setWorkloadMemoryOverheadOverride(indexNodeName, 100);
        safeAwait(gateOpened);
        // shards are started
        ensureGreen(indexName);
        assertThat(
            "the gate field must disappear after the recovery is released",
            indicesAdmin().prepareRecoveries(indexName).get().toString(),
            allOf(not(containsString("\"gate\"")), not(containsString("\"blocked_for_millis\"")))
        );

        telemetry.collect();
        assertThat(getLastLongAsyncGaugeValue(RecoveryMetricsCollector.RECOVERY_GATE_BLOCKED_CURRENT_METRIC, telemetry), equalTo(0L));
        assertThat(
            getLastLongAsyncGaugeValue(RecoveryMetricsCollector.RECOVERY_GATE_BLOCKED_CURRENT_DURATION_METRIC, telemetry),
            equalTo(0L)
        );
        assertCurrentGateHasPendingRecoveries(telemetry, false);
        assertThat(
            getLastDoubleGaugeValue(EstimatedHeapUsageRecoveryGate.ESTIMATED_HEAP_USAGE_DELTA_PERCENTAGE_METRIC, telemetry),
            greaterThan(0.0)
        );
        assertThat(telemetry.getLongHistogramMeasurement(RecoveryMetricsCollector.RECOVERY_GATE_BLOCKED_DURATION_METRIC), hasSize(1));
    }

    public void testDisablingThresholdSettingReleasesGate() throws Exception {
        final String indexNodeName = startGateBlockedIndexNode();
        final String indexName = createIndexWithBlockedRecovery(indexNodeName);

        // The shared threshold setting is the operational kill switch for heap intervention: disabling it releases the gate too.
        final CountDownLatch gateOpened = awaitGateOutcome(indexNodeName, RecoveryGate.Outcome.RUN);
        updateClusterSettings(
            Settings.builder()
                .put(InternalClusterInfoService.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_THRESHOLD_DECIDER_ENABLED.getKey(), false)
        );
        safeAwait(gateOpened);
        // shards are started
        ensureGreen(indexName);
    }

    /// The gate's safety invariant against live, randomized data: once publications catch up, the master's estimate for a node is
    /// never below the node's own estimate. A node-local estimate above the master's would let the gate defer recoveries on a node
    /// the master considers healthy and would never rebalance away.
    public void testNodeLocalEstimateEventuallyAtMostMasterEstimate() throws Exception {
        runNodeLocalEstimateAtMostMasterEstimate(false);
    }

    /// Same invariant with the adaptive per-shard estimate (segments, fields, postings...), which is what serverless configures
    /// instead of the fixed 6MB default.
    public void testNodeLocalEstimateEventuallyAtMostMasterEstimateWithAdaptiveOverhead() throws Exception {
        runNodeLocalEstimateAtMostMasterEstimate(true);
    }

    private void runNodeLocalEstimateAtMostMasterEstimate(boolean adaptiveShardOverhead) throws Exception {
        startMasterOnlyNode();
        final List<String> indexNodeNames = List.of(startIndexNode(), startIndexNode());
        ensureStableCluster(3);
        // Uniform override on every node, as in production where the workload overhead is a constant; small enough that the
        // decider and gate stay below the watermark on 512 MB test heaps.
        for (StatelessMemoryMetricsService service : internalCluster().getInstances(StatelessMemoryMetricsService.class)) {
            service.setWorkloadMemoryOverheadOverrideForTesting(100);
        }
        refreshClusterInfo();

        if (adaptiveShardOverhead) {
            // The adaptive minimum threshold stays off: its per-shard floor (~31MB) would exceed the watermark on 512 MB test
            // heaps — the unit tests cover its parity and direction.
            updateClusterSettings(
                Settings.builder().put(StatelessMemoryMetricsService.FIXED_SHARD_MEMORY_OVERHEAD_SETTING.getKey(), "-1b")
            );
        }

        // Index random data. The TOTAL shard count is bounded so that even a maximally skewed distribution stays below the low
        // watermark on 512 MB test heaps (60 shards × 6MB fixed overhead ≈ 70% on a single node), and so below the high watermark
        // the gate uses
        final int indexCount = between(1, 6);
        for (int i = 0; i < indexCount; i++) {
            final String indexName = randomIdentifier();
            createIndex(indexName, indexSettings(between(1, 10), 0).build());
            final int docCount = between(0, 500);
            if (docCount > 0) {
                final var bulk = client().prepareBulk();
                for (int doc = 0; doc < docCount; doc++) {
                    bulk.add(prepareIndex(indexName).setSource("field", randomAlphaOfLengthBetween(10, 100)));
                }
                assertNoFailures(bulk.get());
            }
            if (randomBoolean()) {
                flush(indexName);
            }
        }
        ensureGreen();
        // Settle and publish the final stats: the refresh updates every shard's field stats and triggers their publication.
        refresh();

        // Compare against ClusterInfo — the exact values the master's allocation decider consumes, covering the full pipeline
        // (publication, StatelessHeapUsageReader, InternalClusterInfoService). Publication is asynchronous, so
        // a fresher local view may transiently exceed the master's — that freshness is the gate's purpose; each retry refreshes
        // ClusterInfo so the two sides converge.
        assertBusy(() -> {
            final ClusterInfo clusterInfo = refreshClusterInfo();
            for (String indexNodeName : indexNodeNames) {
                final long localEstimate = nodeLocalEstimate(indexNodeName);
                final String nodeId = internalCluster().clusterService(indexNodeName).localNode().getId();
                final NodeHeapMetrics nodeHeapMetrics = clusterInfo.getNodeHeapMetrics().get(nodeId);
                assertNotNull("no heap metrics for node " + indexNodeName + " in ClusterInfo yet", nodeHeapMetrics);
                assertThat(
                    "node-local estimate must not exceed the master's estimate for node " + indexNodeName,
                    localEstimate,
                    lessThanOrEqualTo(nodeHeapMetrics.nodeHeapEstimates().totalHeapUsage())
                );
            }
        });
    }

    /// A node's estimate can drop below the high watermark and climb back above it between two ClusterInfo refreshes, so the
    /// master never sees the drop. The master must still reroute on its next refresh while the node remains above the high
    /// watermark, or the node's gate will be stuck holding its queued recoveries.
    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.allocation.EstimatedHeapUsageMonitor:DEBUG",
        reason = "assert the monitor's reroute log"
    )
    public void testMasterReroutesAfterMissedDropBelowHighWatermark() throws Exception {
        final double highWatermarkPercent = 100.0;
        // Indices whose shards start on the first index node and push it just over the high watermark.
        final int fillingIndexCount = 30;
        // Indices assigned to the first index node once it is already full, priced at the placeholder.
        final int queuedIndexCount = 20;
        final int fieldsPerIndex = 900;
        final long smallWorkloadOverhead = 100;

        startMasterOnlyNode();
        final String nodeA = startIndexNode();
        ensureStableCluster(2);
        final String nodeAId = getNodeId(nodeA);

        updateClusterSettings(
            Settings.builder()
                // Adaptive per-shard estimate, as configured in serverless.
                .put(StatelessMemoryMetricsService.FIXED_SHARD_MEMORY_OVERHEAD_SETTING.getKey(), "-1b")
                .put(
                    EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_HIGH_WATERMARK.getKey(),
                    highWatermarkPercent + "%"
                )
                .put(EnableAllocationDecider.CLUSTER_ROUTING_REBALANCE_ENABLE_SETTING.getKey(), "none")
                .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING.getKey(), 64)
                .put(DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey(), 2)
        );
        setWorkloadMemoryOverheadEverywhere(smallWorkloadOverhead);

        // Every shard reports a mapping overhead of about 1MB once started, against a placeholder of about 100KB before.
        final Map<String, Object> mapping = manyFieldsMapping(fieldsPerIndex);
        for (int i = 0; i < fillingIndexCount; i++) {
            // Hold the new indices unassigned until the node's baseline is calibrated.
            createManyFieldsIndex(
                "filling-" + i,
                mapping,
                fieldsPerIndex,
                Settings.builder().put(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", nodeA).build()
            );
        }
        for (int i = 0; i < queuedIndexCount; i++) {
            createManyFieldsIndex(
                "queued-" + i,
                mapping,
                fieldsPerIndex,
                Settings.builder().put(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", nodeA).build()
            );
        }

        // Calibrate the workload overhead so that the filling shards take node A just over the high watermark. The baseline
        // without shards stays below the low watermark, so the master assigns every shard.
        final long heapMax = refreshClusterInfo().getNodeHeapMetrics().get(nodeAId).totalBytes();
        final long baselineWithSmallOverhead = heapUsage(refreshClusterInfo(), nodeAId);

        // Measure the estimated heap of one started filling shard (about 1MB) by starting the first filling index on its own.
        // Until the node publishes the shard's metrics, the master prices it at the placeholder (about 100KB), which carries
        // no index mapping overhead.
        updateIndexSettings(Settings.builder().putNull(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name"), "filling-0");
        ensureGreen("filling-0");
        final ShardId probeShardId = new ShardId(resolveIndex("filling-0"), 0);
        final AtomicReference<ClusterInfo> withProbeShard = new AtomicReference<>();
        assertBusy(() -> {
            final ClusterInfo clusterInfo = refreshClusterInfo();
            assertThat(clusterInfo.getEstimatedShardHeapUsage(probeShardId).indexHeapUsageBytes(), greaterThan(0L));
            withProbeShard.set(clusterInfo);
        });
        final long realShardBytes = heapUsage(withProbeShard.get(), nodeAId) - baselineWithSmallOverhead;
        final long placeholderBytes = withProbeShard.get().getDefaultShardHeapUsageForShardsWithoutMetrics().shardHeapUsageBytes();

        // All but one filling shard leave node A half a shard under the high watermark, so the last one takes it half a shard over.
        final long targetBaseline = (long) (heapMax * highWatermarkPercent / 100) - (fillingIndexCount - 1) * realShardBytes
            - realShardBytes / 2;
        final long workloadOverhead = smallWorkloadOverhead + targetBaseline - baselineWithSmallOverhead;
        setWorkloadMemoryOverheadEverywhere(workloadOverhead);

        // Set the low watermark a fixed number of shards below the high watermark, so the scenario plays out the same
        // whatever the test JVM's heap size. The gap leaves node B room for the shards that the join reroute and the final
        // reroute move to it, while node A still accepts every other filling and queued shard at the placeholder price.
        final long placeholdersBytes = (fillingIndexCount - 1 + queuedIndexCount) * placeholderBytes;
        final long lowWatermarkBytes = (long) (heapMax * highWatermarkPercent / 100) - 10 * realShardBytes;
        final double lowWatermarkPercent = 100.0 * lowWatermarkBytes / heapMax;
        updateClusterSettings(
            Settings.builder()
                .put(
                    EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_LOW_WATERMARK.getKey(),
                    lowWatermarkPercent + "%"
                )
        );

        final ClusterInfo calibrated = refreshClusterInfo();
        logger.info(
            "--> heap max [{}], started shard [{}] bytes, placeholder [{}] bytes, low watermark [{}%], node A with one filling shard [{}%]",
            heapMax,
            realShardBytes,
            placeholderBytes,
            lowWatermarkPercent,
            percent(calibrated, nodeAId)
        );
        assertThat(heapUsage(calibrated, nodeAId) + placeholdersBytes, lessThan(lowWatermarkBytes));

        // Allocate the remaining filling indices.
        updateIndexSettings(Settings.builder().putNull(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name"), "filling-*");
        ensureGreen("filling-*");
        safeAwait(awaitGateOutcome(nodeA, RecoveryGate.Outcome.BLOCK));
        logger.info(
            "--> node A gate blocked with {} started shards, gate estimate [{}%]",
            recoveryCounts(nodeA).started(),
            100.0 * nodeLocalEstimate(nodeA) / heapMax
        );

        // Slow each recovery down. Without the delay, node A would recover the whole queue within the one second for
        // which its gate caches the estimate.
        internalCluster().getInstance(MockIndexEventListener.TestEventListener.class, nodeA).setNewDelegate(new IndexEventListener() {
            @Override
            public void beforeIndexShardRecovery(IndexShard indexShard, IndexSettings indexSettings, ActionListener<Void> listener) {
                safeSleep(TimeValue.timeValueMillis(200));
                listener.onResponse(null);
            }
        });

        // The master has not refreshed ClusterInfo since node A filled up, and prices the new shards at the placeholder, so it
        // assigns them all to node A, whose gate queues them.
        updateIndexSettings(Settings.builder().putNull(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name"), "queued-*");
        awaitRecoveryCountStats(
            Map.of(nodeA, stats -> stats.currentFromStoreQueued() == queuedIndexCount && stats.currentFromStore() == 0)
        );

        // The ClusterInfo refresh sees node A above the high watermark, so the monitor reroutes. With no other index node,
        // nothing can move and the queued shards stay on node A.
        final ClusterInfo aboveHigh = refreshClusterInfo();
        logger.info("--> master view of node A [{}%]", percent(aboveHigh, nodeAId));
        assertThat(percent(aboveHigh, nodeAId), greaterThan(highWatermarkPercent));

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

        // Node A blocks again once it has dispatched some of its queued recoveries. The master does not refresh ClusterInfo
        // in between, so it misses the drop below the high watermark.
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

        // On the next refresh, node A is still above the high watermark and node B has headroom, so the monitor must reroute.
        final var blockedCounts = recoveryCounts(nodeA);
        final ClusterInfo blocked;
        try (MockLog mockLog = MockLog.capture(EstimatedHeapUsageMonitor.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "reroute for node A remaining above the high watermark",
                    EstimatedHeapUsageMonitor.class.getCanonicalName(),
                    Level.DEBUG,
                    "estimated heap usages for nodes [" + nodeAId + "] remain above the high watermark *, retrying reroute"
                )
            );
            blocked = refreshClusterInfo();
            mockLog.assertAllExpectationsMatched();
        }
        logger.info(
            "--> gate blocked: node A master view [{}%] gate [{}%], {} started, {} queued; node B master view [{}%], {} started",
            percent(blocked, nodeAId),
            100.0 * nodeLocalEstimate(nodeA) / heapMax,
            blockedCounts.started(),
            blockedCounts.queued(),
            percent(blocked, nodeBId),
            recoveryCounts(nodeB).started()
        );
        assertThat(percent(blocked, nodeAId), greaterThan(highWatermarkPercent));
        assertThat(percent(blocked, nodeBId), lessThan(lowWatermarkPercent));

        // The reroute recomputes with the current ClusterInfo and moves more shards off node A, so its gate opens again.
        awaitRecoveryCountStats(Map.of(nodeA, stats -> stats.currentFromStoreQueued() < blockedCounts.queued()));
        logger.info("--> after the refresh: node A {}, node B {}", recoveryCounts(nodeA), recoveryCounts(nodeB));

        assertAcked(indicesAdmin().prepareDelete("filling-*", "queued-*"));
    }

    private long nodeLocalEstimate(String nodeName) {
        return internalCluster().getInstance(EstimatedHeapUsageRecoveryGate.class, nodeName).currentEstimateBytes();
    }

    /// Starts a master and one index node whose local heap estimate is pushed permanently over the high watermark: the overridden
    /// workload overhead alone exceeds any test JVM heap. The master's own instance gets a small override so its estimates stay
    /// below the watermark and the allocation decider keeps assigning shards to the node — isolating the gate.
    private String startGateBlockedIndexNode() {
        final String masterNodeName = startMasterOnlyNode();
        final String indexNodeName = startIndexNode();
        ensureStableCluster(2);
        setWorkloadMemoryOverheadOverride(masterNodeName, 100);
        setWorkloadMemoryOverheadOverride(indexNodeName, ByteSizeValue.ofGb(4).getBytes());
        // The startup ClusterInfo refresh may have captured estimates from before the overrides; refresh so the master's
        // allocation decider deterministically sees the small master-side estimates and keeps assigning shards to the node.
        refreshClusterInfo();
        return indexNodeName;
    }

    /// Creates an index and waits for its recovery to be blocked, then checks that it is queued and the index remains red.
    private String createIndexWithBlockedRecovery(String indexNodeName) throws Exception {
        safeAwait(awaitGateOutcome(indexNodeName, RecoveryGate.Outcome.BLOCK));
        final RecoveryGate.Decision decision = gateDecision(indexNodeName);
        assertFalse("expected the gate to block while the estimate exceeds the watermark", decision.mayRun());
        assertEquals("estimated_heap", decision.gateName());

        final String indexName = randomIdentifier();
        final CountDownLatch recoveriesBlocked = new CountDownLatch(1);
        final var schedulingListeners = internalCluster().getInstance(CompositeRecoverySchedulingListener.class, indexNodeName);
        final var listener = new RecoverySchedulingListener() {
            @Override
            public void onRecoveriesBlocked(String gateName) {
                recoveriesBlocked.countDown();
            }
        };
        schedulingListeners.addListener(listener);
        try {
            prepareCreate(indexName).setSettings(indexSettings(1, 0).build()).setWaitForActiveShards(ActiveShardCount.NONE).get();
            safeAwait(recoveriesBlocked);
        } finally {
            schedulingListeners.removeListener(listener);
        }
        final RecoveryStats stats = recoveryStatsOrNull(indexNodeName, indexName);
        assertNotNull("missing recovery stats for " + indexName, stats);
        assertThat(stats.currentFromStoreQueued() + stats.currentAsTargetQueued(), equalTo(1));
        assertThat(stats.currentFromStore() + stats.currentAsTarget(), equalTo(0));
        ensureRed(indexName);
        return indexName;
    }

    /// A latch released once the node's combined gate decision next evaluates to the given outcome; the monitor re-evaluates
    /// periodically while the callback waits, so no external trigger is needed.
    private CountDownLatch awaitGateOutcome(String nodeName, RecoveryGate.Outcome outcome) {
        final CountDownLatch latch = new CountDownLatch(1);
        internalCluster().getInstance(RecoveryGateMonitor.class, nodeName).addCallback(outcome, latch::countDown);
        return latch;
    }

    /// Null until the node has created the shard
    private RecoveryStats recoveryStatsOrNull(String nodeName, String indexName) {
        final var indicesService = internalCluster().getInstance(IndicesService.class, nodeName);
        for (final var indexService : indicesService) {
            if (indexService.index().getName().equals(indexName)) {
                final IndexShard shard = indexService.getShardOrNull(0);
                return shard == null ? null : shard.recoveryStats();
            }
        }
        return null;
    }

    /// Evaluates the node's [RecoveryGateMonitor] — the combined node-wide decision the recovery scheduler consults, covering the
    /// gate registration wiring as well as the gate itself.
    private RecoveryGate.Decision gateDecision(String nodeName) {
        return internalCluster().getInstance(RecoveryGateMonitor.class, nodeName).evaluate();
    }

    private void setWorkloadMemoryOverheadOverride(String nodeName, long value) {
        internalCluster().getInstance(StatelessMemoryMetricsService.class, nodeName).setWorkloadMemoryOverheadOverrideForTesting(value);
    }

    private void setWorkloadMemoryOverheadEverywhere(long bytes) {
        for (StatelessMemoryMetricsService service : internalCluster().getInstances(StatelessMemoryMetricsService.class)) {
            service.setWorkloadMemoryOverheadOverrideForTesting(bytes);
        }
    }

    private static double getLastDoubleGaugeValue(String name, TestTelemetryPlugin telemetryPlugin) {
        return telemetryPlugin.getDoubleGaugeMeasurement(name).getLast().getDouble();
    }

    private static void assertCurrentGateHasPendingRecoveries(TestTelemetryPlugin telemetry, boolean expected) {
        for (String metric : List.of(
            RecoveryMetricsCollector.RECOVERY_GATE_BLOCKED_CURRENT_METRIC,
            RecoveryMetricsCollector.RECOVERY_GATE_BLOCKED_CURRENT_DURATION_METRIC
        )) {
            assertThat(
                metric,
                telemetry.getLongAsyncGaugeMeasurement(metric).getLast().attributes(),
                equalTo(Map.of(RecoveryMetricsCollector.RECOVERY_GATE_HAS_PENDING_RECOVERIES_ATTRIBUTE_KEY, expected))
            );
        }
    }

    private void createManyFieldsIndex(String indexName, Map<String, Object> mapping, int fieldsCount, Settings extraSettings) {
        prepareCreate(indexName).setSettings(
            indexSettings(1, 0).put(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), fieldsCount + 100).put(extraSettings)
        ).setMapping(mapping).setWaitForActiveShards(ActiveShardCount.NONE).get();
    }

    private static Map<String, Object> manyFieldsMapping(int fieldsCount) {
        final Map<String, Object> properties = new HashMap<>();
        for (int i = 0; i < fieldsCount; i++) {
            properties.put("field_" + i, Map.of("type", "keyword"));
        }
        return Map.of("properties", properties);
    }

    private static long heapUsage(ClusterInfo clusterInfo, String nodeId) {
        return clusterInfo.getNodeHeapMetrics().get(nodeId).nodeHeapEstimates().totalHeapUsage();
    }

    private static double percent(ClusterInfo clusterInfo, String nodeId) {
        final NodeHeapMetrics metrics = clusterInfo.getNodeHeapMetrics().get(nodeId);
        assertNotNull("no heap metrics for " + nodeId, metrics);
        return metrics.estimatedUsageAsPercentage();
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
