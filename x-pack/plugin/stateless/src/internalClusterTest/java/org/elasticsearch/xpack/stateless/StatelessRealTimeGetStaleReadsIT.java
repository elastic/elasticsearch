/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitCleaner;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.get;
import static org.elasticsearch.xpack.stateless.commits.HollowShardsService.STATELESS_HOLLOW_INDEX_SHARDS_ENABLED;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationHandoffAction.PRIMARY_CONTEXT_HANDOFF_ACTION_NAME;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Real-time gets that a search shard answers from a commit that does not hold the document's latest operation, because the indexing
 * shard dropped the operation from its version map archive without that search shard having the commit.
 */
public class StatelessRealTimeGetStaleReadsIT extends AbstractStatelessPluginIntegTestCase {

    private static final TimeValue LONG_WAIT = TimeValue.timeValueSeconds(60);

    /**
     * Lets a test stop the indexing node right after it has read the routing table for a new commit, which is before it appends the
     * commit.
     */
    public static class TestStatelessPlugin extends TestUtils.StatelessPluginWithTrialLicense {

        final AtomicReference<Runnable> afterRoutingTableRead = new AtomicReference<>();

        public TestStatelessPlugin(Settings settings) {
            super(settings);
        }

        @Override
        protected StatelessCommitService createStatelessCommitService(
            Settings settings,
            ObjectStoreService objectStoreService,
            ClusterService clusterService,
            IndicesService indicesService,
            Client client,
            StatelessCommitCleaner commitCleaner,
            StatelessSharedBlobCacheService cacheService,
            SharedBlobCacheWarmingService cacheWarmingService,
            TelemetryProvider telemetryProvider
        ) {
            return new StatelessCommitService(
                settings,
                clusterService,
                objectStoreService,
                indicesService,
                () -> clusterService.localNode().getEphemeralId(),
                shardId -> {
                    final var routingTable = shardRoutingTable(clusterService, shardId);
                    final Runnable hook = afterRoutingTableRead.getAndSet(null);
                    if (hook != null) {
                        hook.run();
                    }
                    return routingTable;
                },
                clusterService.threadPool(),
                client,
                commitCleaner,
                cacheService,
                cacheWarmingService,
                telemetryProvider
            );
        }

        private static Optional<IndexShardRoutingTable> shardRoutingTable(ClusterService clusterService, ShardId shardId) {
            final var clusterState = clusterService.state();
            final ProjectId projectId = clusterState.metadata().lookupProject(shardId.getIndex()).map(ProjectMetadata::id).orElse(null);
            if (projectId == null) {
                return Optional.empty();
            }
            final var indexRoutingTable = clusterState.routingTable(projectId).index(shardId.getIndex());
            return indexRoutingTable == null ? Optional.empty() : Optional.ofNullable(indexRoutingTable.shard(shardId.id()));
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(TestStatelessPlugin.class);
        return plugins;
    }

    @Override
    public int getUploadMaxCommits() {
        // commits made by refreshes stay on the indexing node, as they mostly do in production
        return 100;
    }

    /**
     * A search shard starts while the indexing shard is creating a commit: after the indexing shard has read which search shards to
     * notify, and before it has appended the commit. The new search shard recovers from the previous commit and is never told about
     * the new one, but the other search shard acknowledges it, and that is enough for the indexing shard to drop the document from
     * its version map archive.
     */
    @LuceneTestCase.AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/159479")
    public void testRealTimeGetFromSearchShardStartedWhileCommitWasCreated() throws Exception {
        startMasterOnlyNode();
        final var indexNode = startIndexNode(disableIndexingDiskAndMemoryControllersNodeSettings());
        startSearchNode();
        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        final var indexEngine = (IndexEngine) findIndexShard(indexName).getEngineOrNull();
        final var versionMap = indexEngine.getLiveVersionMap();

        final var id = randomIdentifier();
        client().prepareIndex(indexName).setId(id).setSource("field", randomIdentifier()).get();
        // a local refresh hands the version map entry to the archive, which keeps it until the search shards have the next commit
        indexEngine.refresh("test");
        assertThat(get(versionMap, id), notNullValue());

        final var routingTableRead = new CountDownLatch(1);
        final var appendCommit = new CountDownLatch(1);
        final var plugin = internalCluster().getInstance(PluginsService.class, indexNode)
            .filterPlugins(TestStatelessPlugin.class)
            .findFirst()
            .orElseThrow();
        plugin.afterRoutingTableRead.set(() -> {
            routingTableRead.countDown();
            safeAwait(appendCommit, LONG_WAIT);
        });
        final var refreshed = new PlainActionFuture<Engine.RefreshResult>();
        internalCluster().getInstance(ThreadPool.class, indexNode).generic().execute(() -> indexEngine.maybeRefresh("test", refreshed));
        safeAwait(routingTableRead);

        final var lateSearchNode = startSearchNode();
        setReplicaCount(2, indexName);
        ensureGreen(indexName);

        appendCommit.countDown();
        safeGet(refreshed);
        // time for the other search shard's acknowledgement to reach the indexing shard, whatever the indexing shard makes of it
        waitUntil(() -> get(versionMap, id) == null);

        final var getResponse = client().prepareGet(indexName, id).setPreference("_only_nodes:" + getNodeId(lateSearchNode)).get(LONG_WAIT);
        assertTrue("real-time get from the search shard that started while the commit was created", getResponse.isExists());
    }

    /**
     * During a primary relocation handoff, the source creates a commit above the generation it will upload, as a merge that finishes
     * during the handoff does. That commit is announced to no search shard, yet the indexing shard treats it as acknowledged and
     * drops the document from its version map archive while the search shard is still behind.
     */
    @LuceneTestCase.AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/TBD")
    public void testRealTimeGetAfterCommitAboveRelocationUploadBound() throws Exception {
        startMasterOnlyNode();
        final var indexNodeSettings = Settings.builder()
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .put(STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            .build();
        final var sourceNode = startIndexNode(indexNodeSettings);
        final var searchNode = startSearchNode();
        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        final var targetNode = startIndexNode(indexNodeSettings);

        // the search shard falls behind: what the source tells it about new commits is held back
        final Queue<Runnable> heldNotifications = new ConcurrentLinkedQueue<>();
        final var sourceTransport = MockTransportService.getInstance(sourceNode);
        sourceTransport.addSendBehavior(
            internalCluster().getInstance(TransportService.class, searchNode),
            (connection, requestId, action, request, options) -> {
                if (action.startsWith(TransportNewCommitNotificationAction.NAME)) {
                    request.mustIncRef();
                    heldNotifications.add(() -> {
                        try {
                            connection.sendRequest(requestId, action, request, options);
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        } finally {
                            request.decRef();
                        }
                    });
                } else {
                    connection.sendRequest(requestId, action, request, options);
                }
            }
        );

        final var handoffReached = new CountDownLatch(1);
        final var continueHandoff = new CountDownLatch(1);
        MockTransportService.getInstance(targetNode)
            .addRequestHandlingBehavior(PRIMARY_CONTEXT_HANDOFF_ACTION_NAME, (handler, request, channel, task) -> {
                handoffReached.countDown();
                safeAwait(continueHandoff, LONG_WAIT);
                handler.messageReceived(request, channel, task);
            });

        try {
            final var id = randomIdentifier();
            client().prepareIndex(indexName).setId(id).setSource("field", randomIdentifier()).get();

            // the source flushes, pins the generation it will upload, and stops at the handoff
            ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(indexName, 0, sourceNode, targetNode));
            safeAwait(handoffReached, LONG_WAIT);

            final var sourceEngine = (IndexEngine) findIndexShard(resolveIndex(indexName), 0, sourceNode).getEngineOrNull();
            final var versionMap = sourceEngine.getLiveVersionMap();
            assertThat(get(versionMap, id), notNullValue());

            sourceEngine.flush(true, true, ActionListener.noop());
            // time for the indexing shard to handle its new commit, whatever it makes of it
            waitUntil(() -> get(versionMap, id) == null);

            final var getResponse = client().prepareGet(indexName, id).get(LONG_WAIT);
            assertTrue("real-time get during the relocation handoff", getResponse.isExists());
        } finally {
            continueHandoff.countDown();
            sourceTransport.clearAllRules();
            heldNotifications.forEach(Runnable::run);
            ensureGreen(indexName);
        }
    }
}
