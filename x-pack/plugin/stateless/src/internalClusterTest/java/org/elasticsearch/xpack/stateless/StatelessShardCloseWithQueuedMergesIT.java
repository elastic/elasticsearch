/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.elasticsearch.cluster.routing.allocation.decider.EnableAllocationDecider;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.ShardLockObtainFailedException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.MergePolicyConfig;
import org.elasticsearch.index.engine.MergeEventListener;
import org.elasticsearch.index.merge.OnGoingMerge;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessAbortRunningMergesOnRelocationIT.BlockingMergePolicyPlugin;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;

import java.util.ArrayList;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.index.engine.ThreadPoolMergeScheduler.USE_THREAD_POOL_MERGE_SCHEDULER_SETTING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;

/// Closing a stateless index shard, whether it is deleted or relocated away, aborts the merges that it has queued behind merges of other
/// shards, so that its shard lock is released while the merge threads are busy.
public class StatelessShardCloseWithQueuedMergesIT extends AbstractStatelessPluginIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(BlockingMergePolicyPlugin.class);
        return plugins;
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(USE_THREAD_POOL_MERGE_SCHEDULER_SETTING.getKey(), true)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings());
    }

    public void testShardLockIsReleasedPromptlyWhenMergesAreQueuedBehindMergesOfOtherShards() throws Exception {
        final int mergeThreads = randomIntBetween(1, 2);
        final var node = startNodeWithMergeThreads(mergeThreads);
        final var scenario = queueMergesBehindBusyMergeThreads(node, mergeThreads);
        try {
            assertAcked(indicesAdmin().prepareDelete(scenario.closingIndex()));
            assertShardLockReleasedWhileMergeThreadsAreBusy(node, scenario);
        } finally {
            scenario.plugin().releaseBlockedMerges();
        }
        assertAcked(indicesAdmin().prepareDelete(scenario.blockingIndex()));
    }

    public void testShardLockIsReleasedPromptlyAfterRelocationWhenMergesAreQueuedBehindMergesOfOtherShards() throws Exception {
        final int mergeThreads = randomIntBetween(1, 2);
        final var sourceNode = startNodeWithMergeThreads(mergeThreads);
        // the indices are created before the target node exists, so that all their shards are on the source node
        final var scenario = queueMergesBehindBusyMergeThreads(sourceNode, mergeThreads);
        try {
            final var targetNode = startIndexNode(unthrottledIncomingRecoveryNodeSettings());
            ensureStableCluster(2);
            ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(scenario.closingIndex(), 0, sourceNode, targetNode));
            // The handoff does not need the merges: wait for the relocation to complete, so that the source copy is closed
            assertBusy(() -> {
                final var primary = clusterService().state().routingTable().index(scenario.closingIndex()).shard(0).primaryShard();
                assertTrue(
                    "relocation not finished: " + primary,
                    primary.started() && targetNode.equals(clusterService().state().nodes().get(primary.currentNodeId()).getName())
                );
            });
            assertShardLockReleasedWhileMergeThreadsAreBusy(sourceNode, scenario);
        } finally {
            scenario.plugin().releaseBlockedMerges();
        }
        ensureGreen(scenario.blockingIndex(), scenario.closingIndex());
    }

    private String startNodeWithMergeThreads(int mergeThreads) {
        return startMasterAndIndexNode(
            nodeSettings().put("thread_pool." + ThreadPool.Names.MERGE + ".max", mergeThreads)
                // keep the shards where the tests put them
                .put(EnableAllocationDecider.CLUSTER_ROUTING_REBALANCE_ENABLE_SETTING.getKey(), EnableAllocationDecider.Rebalance.NONE)
                .build()
        );
    }

    /// Occupies every merge thread with merges of one index, and queues merges of another index behind them.
    private Scenario queueMergesBehindBusyMergeThreads(String node, int mergeThreads) throws Exception {
        final var blockingIndex = randomIdentifier();
        final var closingIndex = randomIdentifier();
        for (var index : new String[] { blockingIndex, closingIndex }) {
            createIndex(
                index,
                indexSettings(1, 0).put(MergePolicyConfig.INDEX_MERGE_POLICY_SEGMENTS_PER_TIER_SETTING.getKey(), 2)
                    .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                    .build()
            );
        }
        ensureGreen(blockingIndex, closingIndex);

        final var recorder = new MergeRecorder();
        final var executor = internalCluster().getInstance(IndicesService.class, node).getThreadPoolMergeExecutorService();
        assertThat(executor, notNullValue());
        executor.registerMergeEventListener(recorder);

        final var plugin = internalCluster().getInstance(PluginsService.class, node)
            .filterPlugins(BlockingMergePolicyPlugin.class)
            .findFirst()
            .orElseThrow();
        // the merges of the blocking index park, so they occupy the merge threads for as long as the test wants to
        plugin.blockRunningMerges(blockingIndex);
        try {
            for (int i = 0; i < 50 && recorder.started.get() < mergeThreads; i++) {
                indexDocs(blockingIndex, randomIntBetween(20, 50));
                flush(blockingIndex);
            }
            assertThat(recorder.started.get(), equalTo(mergeThreads));

            final var closingShard = findIndexShard(resolveIndex(closingIndex), 0, node);
            assertThat(closingShard.getEngineOrNull(), instanceOf(IndexEngine.class));
            final var closingEngine = (IndexEngine) closingShard.getEngineOrNull();
            final int pendingBefore = recorder.pending();
            for (int i = 0; i < 50 && recorder.pending() == pendingBefore; i++) {
                indexDocs(closingIndex, randomIntBetween(20, 50));
                flush(closingIndex);
            }
            final int closingMergesQueued = recorder.pending() - pendingBefore;
            assertThat(closingMergesQueued, greaterThan(0));
            assertTrue(closingEngine.hasQueuedOrRunningMerges());
            return new Scenario(
                blockingIndex,
                closingIndex,
                new ShardId(resolveIndex(closingIndex), 0),
                closingEngine,
                plugin,
                recorder,
                closingMergesQueued,
                recorder.aborted.get()
            );
        } catch (Exception | AssertionError e) {
            plugin.releaseBlockedMerges();
            throw e;
        }
    }

    /// Asserts that the closed shard's lock can be obtained, and its merges were aborted, while the merge threads are still busy.
    private void assertShardLockReleasedWhileMergeThreadsAreBusy(String node, Scenario scenario) throws Exception {
        final var shardId = scenario.closingShardId();
        final var nodeEnvironment = internalCluster().getInstance(NodeEnvironment.class, node);
        try {
            nodeEnvironment.shardLock(shardId, getTestName(), TimeUnit.SECONDS.toMillis(10)).close();
        } catch (ShardLockObtainFailedException e) {
            throw new AssertionError(
                "shard lock of ["
                    + shardId
                    + "] still held 10 s after the shard was closed, with "
                    + scenario.closingMergesQueued()
                    + " of its merge(s) queued behind "
                    + scenario.recorder().started.get()
                    + " running merge(s) of another shard",
                e
            );
        }

        assertThat(scenario.recorder().aborted.get() - scenario.abortedBefore(), greaterThanOrEqualTo(scenario.closingMergesQueued()));
        assertFalse("the closed engine has merges left", scenario.closingEngine().hasQueuedOrRunningMerges());
        // the merges that occupy the merge threads were not affected
        assertThat(scenario.recorder().completed.get(), equalTo(0));
    }

    private record Scenario(
        String blockingIndex,
        String closingIndex,
        ShardId closingShardId,
        IndexEngine closingEngine,
        BlockingMergePolicyPlugin plugin,
        MergeRecorder recorder,
        int closingMergesQueued,
        int abortedBefore
    ) {}

    /// Counts the merge events of the node.
    private static final class MergeRecorder implements MergeEventListener {
        final AtomicInteger queued = new AtomicInteger();
        final AtomicInteger started = new AtomicInteger();
        final AtomicInteger aborted = new AtomicInteger();
        final AtomicInteger completed = new AtomicInteger();

        /// Merges that are queued and have not started, nor been aborted, yet.
        int pending() {
            return queued.get() - started.get() - aborted.get();
        }

        @Override
        public void onMergeQueued(OnGoingMerge merge, long estimateMergeMemoryBytes) {
            queued.incrementAndGet();
        }

        @Override
        public void onMergeStarted(OnGoingMerge merge) {
            started.incrementAndGet();
        }

        @Override
        public void onMergeCompleted(OnGoingMerge merge) {
            // a merge that is aborted while it runs is also reported as completed
            if (merge.getMerge().isAborted()) {
                aborted.incrementAndGet();
            } else {
                completed.incrementAndGet();
            }
        }

        @Override
        public void onMergeAborted(OnGoingMerge merge) {
            aborted.incrementAndGet();
        }
    }
}
