/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.searchablesnapshots.cache.shared;

import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.repositories.fs.FsRepository;
import org.elasticsearch.test.BackgroundIndexer;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.searchablesnapshots.BaseFrozenSearchableSnapshotsIntegTestCase;
import org.elasticsearch.xpack.searchablesnapshots.SearchableSnapshots;
import org.elasticsearch.xpack.searchablesnapshots.action.ClearSearchableSnapshotsCacheAction;
import org.elasticsearch.xpack.searchablesnapshots.action.ClearSearchableSnapshotsCacheRequest;
import org.elasticsearch.xpack.searchablesnapshots.action.cache.TransportSearchableSnapshotsNodeCachesStatsAction;
import org.elasticsearch.xpack.searchablesnapshots.action.cache.TransportSearchableSnapshotsNodeCachesStatsAction.NodeCachesStatsResponse;
import org.elasticsearch.xpack.searchablesnapshots.action.cache.TransportSearchableSnapshotsNodeCachesStatsAction.NodesCachesStatsResponse;
import org.elasticsearch.xpack.searchablesnapshots.action.cache.TransportSearchableSnapshotsNodeCachesStatsAction.NodesRequest;

import java.util.stream.Collectors;

import static java.util.stream.Collectors.toSet;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.core.searchablesnapshots.MountSearchableSnapshotRequest.Storage;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST)
public class NodesCachesStatsIntegTests extends BaseFrozenSearchableSnapshotsIntegTestCase {

    public void testNodesCachesStats() throws Exception {
        final String[] nodeNames = internalCluster().getNodeNames();
        // here to ensure no shard relocations after the snapshot is mounted,
        // since this test verifies the cache stats on specific nodes
        ensureStableCluster(nodeNames.length);

        final String index = randomIdentifier();
        createIndex(index, Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0).build());

        final int nbDocs = randomIntBetween(1_000, 10_000);
        try (BackgroundIndexer indexer = new BackgroundIndexer(index, client(), nbDocs)) {
            waitForDocs(nbDocs, indexer);
        }
        refresh(index);

        final String repository = "repository";
        createRepository(repository, FsRepository.TYPE);

        final String snapshot = "snapshot";
        createFullSnapshot(repository, snapshot);

        assertAcked(indicesAdmin().prepareDelete(index));

        final String mountedIndex = "mounted-index";
        mountSnapshot(repository, snapshot, index, mountedIndex, Settings.EMPTY, Storage.SHARED_CACHE);
        ensureYellowAndNoInitializingShards(mountedIndex);

        assertExecutorIsIdle(SearchableSnapshots.CACHE_FETCH_ASYNC_THREAD_POOL_NAME);

        final NodesCachesStatsResponse cachesStatsResponse = client().execute(
            TransportSearchableSnapshotsNodeCachesStatsAction.TYPE,
            new NodesRequest(Strings.EMPTY_ARRAY)
        ).actionGet();
        assertThat(cachesStatsResponse.getNodes(), hasSize(internalCluster().numDataNodes()));
        assertThat(cachesStatsResponse.hasFailures(), equalTo(false));

        for (NodeCachesStatsResponse nodeCachesStats : cachesStatsResponse.getNodes()) {
            final String nodeId = nodeCachesStats.getNode().getId();
            final String nodeName = nodeCachesStats.getNode().getName();

            final ClusterService clusterService = internalCluster().getInstance(ClusterService.class, nodeName);
            final long totalFsSize = clusterAdmin().prepareNodesStats(nodeId)
                .clear()
                .setFs(true)
                .get()
                .getNodesMap()
                .get(nodeId)
                .getFs()
                .getTotal()
                .getTotal()
                .getBytes();

            final long cacheSize = SharedBlobCacheService.calculateCacheSize(clusterService.getSettings(), totalFsSize);
            assertThat(nodeCachesStats.getSize(), equalTo(cacheSize));

            final long regionSize = SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.get(clusterService.getSettings()).getBytes();
            assertThat(nodeCachesStats.getRegionSize(), equalTo(regionSize));

            assertThat(nodeCachesStats.getNumRegions(), equalTo(Math.toIntExact(cacheSize / regionSize)));
            assertThat(nodeCachesStats.getWrites(), equalTo(0L));
            assertThat(nodeCachesStats.getBytesWritten(), equalTo(0L));
            assertThat(nodeCachesStats.getReads(), equalTo(0L));
            assertThat(nodeCachesStats.getBytesRead(), equalTo(0L));
            assertThat(nodeCachesStats.getEvictions(), equalTo(0L));
        }

<<<<<<< HEAD
=======
        // The nodes to check are the ones that hold shards when the searches run. Working them out afterwards would also pick up a node
        // that a shard only arrived on after the searches: it has a cache and a started shard, but never served a search, so all of its
        // cache stats are legitimately zero.
        final ClusterState stateBeforeSearches = clusterAdmin().prepareState(TEST_REQUEST_TIMEOUT).get().getState();
        final String[] nodesWithFrozenShards = stateBeforeSearches.routingTable()
            .index(mountedIndex)
            .shardsWithState(ShardRoutingState.STARTED)
            .stream()
            .filter(ShardRouting::assignedToNode)
            .map(ShardRouting::currentNodeId)
            .collect(toSet())
            .toArray(String[]::new);

        // Make sure we have at least one query that matches docs on all shards. Shard failures are not ignored, because a shard that
        // failed to search did not use its node's cache either.
        assertNoFailures(
            prepareSearch(mountedIndex).addAggregation(
                AggregationBuilders.global("all").subAggregation(AggregationBuilders.histogram("by_id").field("id").interval(100))
            ).setSize(0)
        );

>>>>>>> 0e883b2f1866 (Harden `NodesCachesStatsIntegTests` (#168157))
        for (int i = 0; i < 20; i++) {
            assertNoFailures(
                prepareSearch(mountedIndex).setQuery(
                    randomBoolean()
                        ? QueryBuilders.rangeQuery("id").gte(randomIntBetween(0, 1000))
                        : QueryBuilders.termQuery("test", "value" + randomIntBetween(0, 1000))
                ).setSize(randomIntBetween(0, 1000))
            );
        }

        assertExecutorIsIdle(SearchableSnapshots.CACHE_FETCH_ASYNC_THREAD_POOL_NAME);

        final BroadcastResponse clearCacheResponse = client().execute(
            ClearSearchableSnapshotsCacheAction.INSTANCE,
            new ClearSearchableSnapshotsCacheRequest(mountedIndex)
        ).actionGet();
        assertThat(clearCacheResponse.getSuccessfulShards(), greaterThan(0));
        assertThat(clearCacheResponse.getFailedShards(), equalTo(0));

<<<<<<< HEAD
        final String[] dataNodesWithFrozenShards = clusterAdmin().prepareState(TEST_REQUEST_TIMEOUT)
            .get()
            .getState()
            .routingTable()
            .index(mountedIndex)
            .shardsWithState(ShardRoutingState.STARTED)
            .stream()
            .filter(ShardRouting::assignedToNode)
            .map(ShardRouting::currentNodeId)
            .collect(toSet())
            .toArray(String[]::new);
=======
        final ClusterState stateAfterSearches = clusterAdmin().prepareState(TEST_REQUEST_TIMEOUT).get().getState();
>>>>>>> 0e883b2f1866 (Harden `NodesCachesStatsIntegTests` (#168157))

        // We've seen `getWrites` inexplicably return zero. `assertBusy` to test the theory of it being due
        // to contention on the `LongAdder` at `SharedBlobCacheService#writeCount`.
        assertBusy(() -> {
            final NodesCachesStatsResponse response = client().execute(
                TransportSearchableSnapshotsNodeCachesStatsAction.TYPE,
                new NodesRequest(dataNodesWithFrozenShards)
            ).actionGet();
            assertThat(
                response.getNodes().stream().map(r -> r.getNode().getId()).collect(Collectors.toList()),
                containsInAnyOrder(dataNodesWithFrozenShards)
            );
            assertThat(response.hasFailures(), equalTo(false));

<<<<<<< HEAD
            for (NodeCachesStatsResponse nodeCachesStats : response.getNodes()) {
                if (nodeCachesStats.getNumRegions() > 0) {
                    assertThat(nodeCachesStats.getWrites(), greaterThan(0L));
                    assertThat(nodeCachesStats.getBytesWritten(), greaterThan(0L));
                    assertThat(nodeCachesStats.getReads(), greaterThan(0L));
                    assertThat(nodeCachesStats.getBytesRead(), greaterThan(0L));
                    assertThat(nodeCachesStats.getEvictions(), greaterThan(0L));
                } else {
                    assertThat(nodeCachesStats.getWrites(), equalTo(0L));
                    assertThat(nodeCachesStats.getBytesWritten(), equalTo(0L));
                    assertThat(nodeCachesStats.getReads(), equalTo(0L));
                    assertThat(nodeCachesStats.getBytesRead(), equalTo(0L));
                    assertThat(nodeCachesStats.getEvictions(), equalTo(0L));
                }
            }
=======
        // include all nodes' stats and the shard routing in the assertion message so that any failure
        // provides enough context to debug edge cases not captured in #129863
        final var allNodesStats = String.join(
            ",",
            response.getNodes()
                .stream()
                .map(
                    nodeStats -> format(
                        "[node=[%s], nodeId=[%s], numRegions=[%d], writes=[%d], "
                            + "bytesWritten=[%d], reads=[%d], bytesRead=[%d], evictions=[%d]]",
                        nodeStats.getNode().getName(),
                        nodeStats.getNode().getId(),
                        nodeStats.getNumRegions(),
                        nodeStats.getWrites(),
                        nodeStats.getBytesWritten(),
                        nodeStats.getReads(),
                        nodeStats.getBytesRead(),
                        nodeStats.getEvictions()
                    )
                )
                .toList()
        );
        final String failureContext = format(
            "all stats: [%s], routing before searches:\n%s, routing after searches:\n%s",
            allNodesStats,
            stateBeforeSearches.routingTable().index(mountedIndex).prettyPrint(),
            stateAfterSearches.routingTable().index(mountedIndex).prettyPrint()
        );
        response.getNodes().forEach(nodeStats -> {
            final var nodeName = nodeStats.getNode().getName();
            assertThat(
                format("unexpected write stats for node [%s], %s", nodeName, failureContext),
                nodeStats.getWrites(),
                nodeStats.getNumRegions() > 0 ? greaterThan(0L) : equalTo(0L)
            );
            assertThat(
                format("unexpected bytes written stats for node [%s], %s", nodeName, failureContext),
                nodeStats.getBytesWritten(),
                nodeStats.getNumRegions() > 0 ? greaterThan(0L) : equalTo(0L)
            );
            assertThat(
                format("unexpected read stats for node [%s], %s", nodeName, failureContext),
                nodeStats.getReads(),
                nodeStats.getNumRegions() > 0 ? greaterThan(0L) : equalTo(0L)
            );
            assertThat(
                format("unexpected bytes read stats for node [%s], %s", nodeName, failureContext),
                nodeStats.getBytesRead(),
                nodeStats.getNumRegions() > 0 ? greaterThan(0L) : equalTo(0L)
            );
            assertThat(
                format("unexpected evictions stats for node [%s], %s", nodeName, failureContext),
                nodeStats.getEvictions(),
                nodeStats.getNumRegions() > 0 ? greaterThan(0L) : equalTo(0L)
            );
>>>>>>> 0e883b2f1866 (Harden `NodesCachesStatsIntegTests` (#168157))
        });
    }
}
