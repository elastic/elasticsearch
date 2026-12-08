/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.reshard;

import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.action.search.SearchRequestBuilder;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.cluster.metadata.IndexReshardingState;
import org.elasticsearch.cluster.routing.allocation.IndexBalanceConstraintSettings;
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.elasticsearch.cluster.routing.allocation.decider.EnableAllocationDecider;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.disruption.BlockClusterStateProcessing;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryPlugin;
import org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationAction;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;

import static org.elasticsearch.cluster.routing.IndexRoutingTestHelper.makeIdThatRoutesToShard;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.xpack.stateless.reshard.ReshardingTestHelpers.postSplitRouting;
import static org.elasticsearch.xpack.stateless.reshard.SplitSourceService.RESHARD_SPLIT_DELETE_UNOWNED_GRACE_PERIOD;
import static org.hamcrest.Matchers.equalTo;

/**
 * Covers the interaction between a split entering HANDOFF and a concurrent relocation of the split source primary to a node whose
 * applied cluster state lags behind the HANDOFF transition.
 */
public class StatelessReshardSourceRelocationHandoffIT extends AbstractStatelessPluginIntegTestCase {

    /**
     * An acknowledged write must survive a split even if the source primary is relocated to a node that has not applied HANDOFF yet.
     * <p>
     * Scenario:
     * <ol>
     *     <li>A split of shard 0 is held right before the master processes the HANDOFF transition, the source holds all permits.</li>
     *     <li>A relocation of shard 0 from node A to node B is started and held before the relocation source takes any permits.</li>
     *     <li>Cluster state application is blocked on node B.</li>
     *     <li>HANDOFF is committed. Node A applies it and releases the split's permits, node B still sees the target in CLONE.</li>
     *     <li>The relocation proceeds and hands the primary context off to node B.</li>
     *     <li>A document owned by the split target is indexed through node B. Node B's stale routing sends it to shard 0 on node A,
     *     which delegates it to the relocation target (node B). The request's shard count summary matches node B's stale state, so
     *     the document is indexed into the source shard although the target is past HANDOFF and no longer receives a copy of it.</li>
     * </ol>
     * The write is acknowledged, so the document must be visible once the split completes.
     */
    public void testAcknowledgedWriteSurvivesSourceRelocationToNodeLaggingBehindHandoff() throws Exception {
        final var masterNode = startMasterOnlyNode();
        final var nodeA = startIndexNode(unthrottledIncomingRecoveryNodeSettings());
        startSearchNode();
        ensureStableCluster(3);

        updateClusterSettings(
            Settings.builder()
                .put(EnableAllocationDecider.CLUSTER_ROUTING_REBALANCE_ENABLE_SETTING.getKey(), "none")
                .put(IndexBalanceConstraintSettings.INDEX_BALANCE_DECIDER_ENABLED_SETTING.getKey(), false)
        );

        final var indexName = randomIndexName();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);
        final Index index = resolveIndex(indexName);

        final int initialDocs = randomIntBetween(10, 50);
        indexDocs(indexName, initialDocs);
        refresh(indexName);
        assertHitCount(prepareSearchAll(indexName), initialDocs);

        final var targetOwnedDocId = makeIdThatRoutesToShard(postSplitRouting(clusterService().state(), index, 2), 1);

        // 1. Hold the transition of the target shard to HANDOFF on the master. At this point the source has flushed and holds all
        // primary permits of shard 0.
        final var handoffTransitionReceived = new CountDownLatch(1);
        final var proceedWithHandoffTransition = new CountDownLatch(1);
        MockTransportService.getInstance(masterNode)
            .addRequestHandlingBehavior(TransportUpdateSplitTargetShardStateAction.TYPE.name(), (handler, request, channel, task) -> {
                handoffTransitionReceived.countDown();
                safeAwait(proceedWithHandoffTransition);
                handler.messageReceived(request, channel, task);
            });

        // 2. Hold the relocation of the source shard on the relocation source before it does anything.
        final var startRelocationReceived = new CountDownLatch(1);
        final var proceedWithRelocation = new CountDownLatch(1);
        MockTransportService.getInstance(nodeA)
            .addRequestHandlingBehavior(
                TransportStatelessPrimaryRelocationAction.START_RELOCATION_ACTION_NAME,
                (handler, request, channel, task) -> {
                    startRelocationReceived.countDown();
                    safeAwait(proceedWithRelocation);
                    handler.messageReceived(request, channel, task);
                }
            );

        logger.info("--> starting reshard");
        // Only node A can host the target shard at this point.
        safeGet(client().execute(TransportReshardAction.TYPE, new ReshardIndexRequest(indexName)));
        safeAwait(handoffTransitionReceived);

        final var nodeB = startIndexNode(unthrottledIncomingRecoveryNodeSettings());
        ensureStableCluster(4);

        logger.info("--> relocating source shard from [{}] to [{}]", nodeA, nodeB);
        ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(indexName, 0, nodeA, nodeB));
        safeAwait(startRelocationReceived);

        // 3. Node B stops applying cluster states, it knows about the relocation and sees the split target in CLONE.
        final var blockClusterStateProcessing = new BlockClusterStateProcessing(nodeB, random());
        setDisruptionScheme(blockClusterStateProcessing);
        blockClusterStateProcessing.startDisrupting();
        try {
            assertThat(targetShardState(nodeB, index), equalTo(IndexReshardingState.Split.TargetShardState.CLONE));

            // 4. HANDOFF is committed and applied on node A.
            logger.info("--> letting the target shard move to HANDOFF");
            proceedWithHandoffTransition.countDown();
            assertBusy(() -> assertThat(targetShardState(nodeA, index), equalTo(IndexReshardingState.Split.TargetShardState.HANDOFF)));
            assertThat(targetShardState(nodeB, index), equalTo(IndexReshardingState.Split.TargetShardState.CLONE));

            // 5. The relocation hands the primary context off to node B.
            logger.info("--> letting the relocation proceed");
            proceedWithRelocation.countDown();
            assertBusy(() -> assertTrue(findIndexShard(index, 0, nodeA).isRelocatedPrimary()));
            assertThat(targetShardState(nodeB, index), equalTo(IndexReshardingState.Split.TargetShardState.CLONE));

            // 6. Index a document that belongs to the target shard using node B as the coordinator.
            logger.info("--> indexing document [{}] owned by the target shard via [{}]", targetOwnedDocId, nodeB);
            final var indexResponse = safeGet(
                client(nodeB).prepareIndex(indexName).setId(targetOwnedDocId).setSource("field", "value").execute()
            );
            logger.info("--> document [{}] acknowledged by shard [{}]", targetOwnedDocId, indexResponse.getShardId());
        } finally {
            blockClusterStateProcessing.stopDisrupting();
        }

        awaitClusterState(state -> state.projectState().metadata().index(indexName).getReshardingMetadata() == null);
        ensureGreen(indexName);
        refresh(indexName);

        assertTrue(
            "acknowledged document [" + targetOwnedDocId + "] must be readable after the split",
            client().prepareGet(indexName, targetOwnedDocId).get().isExists()
        );
        assertHitCount(prepareSearchAll(indexName).setQuery(QueryBuilders.idsQuery().addIds(targetOwnedDocId)), 1);
        assertHitCount(prepareSearchAll(indexName), initialDocs + 1);
    }

    private static IndexReshardingState.Split.TargetShardState targetShardState(String node, Index index) {
        final var reshardingMetadata = internalCluster().clusterService(node)
            .state()
            .getMetadata()
            .findIndex(index)
            .orElseThrow()
            .getReshardingMetadata();
        assertNotNull(reshardingMetadata);
        return reshardingMetadata.getSplit().getTargetShardState(1);
    }

    private static SearchRequestBuilder prepareSearchAll(String indexName) {
        return client().prepareSearch(indexName)
            .setQuery(QueryBuilders.matchAllQuery())
            .setSize(10000)
            .setTrackTotalHits(true)
            .setAllowPartialSearchResults(false);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        var plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(StatelessMockRepositoryPlugin.class);
        plugins.add(AddSettingPlugin.class);
        return plugins;
    }

    public static class AddSettingPlugin extends Plugin {
        @Override
        public List<Setting<?>> getSettings() {
            return List.of(SplitTargetService.START_SPLIT_RETRY_TIMEOUT);
        }
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings()
            // Test framework randomly sets this to 0, but we rely on retries to handle target shards still being in recovery
            .put(TransportReplicationAction.REPLICATION_RETRY_TIMEOUT.getKey(), "60s")
            // Remove unowned documents right away so that the outcome does not depend on timing
            .put(RESHARD_SPLIT_DELETE_UNOWNED_GRACE_PERIOD.getKey(), TimeValue.ZERO)
            .put(SplitTargetService.START_SPLIT_RETRY_TIMEOUT.getKey(), TimeValue.timeValueSeconds(5));
    }

    @Override
    protected boolean addMockFsRepository() {
        // Use FS repository because it supports blob copy
        return false;
    }
}
