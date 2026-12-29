/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.ccs.CrossClusterSearchIT;
import org.elasticsearch.search.query.ThrowingQueryBuilder;
import org.elasticsearch.test.AbstractMultiClustersTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.TransportService;
import org.hamcrest.MatcherAssert;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailuresAndResponse;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class CCSPointInTimeIT extends AbstractMultiClustersTestCase {

    public static final String REMOTE_CLUSTER = "remote_cluster";

    @Override
    protected List<String> remoteClusterAlias() {
        return List.of(REMOTE_CLUSTER);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins(String clusterAlias) {
        return CollectionUtils.appendToCopy(super.nodePlugins(clusterAlias), CrossClusterSearchIT.TestQueryBuilderPlugin.class);
    }

    public static class TestQueryBuilderPlugin extends Plugin implements SearchPlugin {
        public TestQueryBuilderPlugin() {}

        @Override
        public List<QuerySpec<?>> getQueries() {
            QuerySpec<ThrowingQueryBuilder> throwingSpec = new QuerySpec<>(ThrowingQueryBuilder.NAME, ThrowingQueryBuilder::new, p -> {
                throw new IllegalStateException("not implemented");
            });

            return List.of(throwingSpec);
        }
    }

    void indexDocs(Client client, String index, int numDocs) {
        for (int i = 0; i < numDocs; i++) {
            String id = Integer.toString(i);
            client.prepareIndex(index).setId(id).setSource("value", i).get();
        }
        client.admin().indices().prepareRefresh(index).get();
    }

    public void testBasic() {
        final Client localClient = client(LOCAL_CLUSTER);
        final Client remoteClient = client(REMOTE_CLUSTER);
        int localNumDocs = randomIntBetween(10, 50);
        assertAcked(
            localClient.admin().indices().prepareCreate("local_test").setSettings(Settings.builder().put("index.number_of_shards", 3))
        );
        indexDocs(localClient, "local_test", localNumDocs);

        int remoteNumDocs = randomIntBetween(10, 50);
        assertAcked(
            remoteClient.admin().indices().prepareCreate("remote_test").setSettings(Settings.builder().put("index.number_of_shards", 3))
        );
        indexDocs(remoteClient, "remote_test", remoteNumDocs);
        boolean includeLocalIndex = randomBoolean();
        List<String> indices = new ArrayList<>();
        if (includeLocalIndex) {
            indices.add(randomFrom("*", "local_*", "local_test"));
        }
        indices.add(randomFrom("*:*", "remote_cluster:*", "remote_cluster:remote_test"));
        BytesReference pitId = openPointInTime(indices.toArray(new String[0]), TimeValue.timeValueMinutes(2));
        try {
            if (randomBoolean()) {
                localClient.prepareIndex("local_test").setId("local_new").setSource().get();
                localClient.admin().indices().prepareRefresh().get();
            }
            if (randomBoolean()) {
                remoteClient.prepareIndex("remote_test").setId("remote_new").setSource().get();
                remoteClient.admin().indices().prepareRefresh().get();
            }
            assertNoFailuresAndResponse(
                localClient.prepareSearch()
                    .setPreference(null)
                    .setQuery(new MatchAllQueryBuilder())
                    .setPointInTime(new PointInTimeBuilder(pitId))
                    .setSize(1000),
                resp -> {
                    assertHitCount(resp, (includeLocalIndex ? localNumDocs : 0) + remoteNumDocs);

                    SearchResponse.Clusters clusters = resp.getClusters();
                    int expectedNumClusters = 1 + (includeLocalIndex ? 1 : 0);
                    MatcherAssert.assertThat(clusters.getTotal(), equalTo(expectedNumClusters));
                    MatcherAssert.assertThat(
                        clusters.getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL),
                        equalTo(expectedNumClusters)
                    );
                    MatcherAssert.assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED), equalTo(0));

                    if (includeLocalIndex) {
                        SearchResponse.Cluster localCluster = clusters.getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
                        assertNotNull(localCluster);
                        assertAllSuccessfulShards(localCluster, 3, 0);
                    }

                    SearchResponse.Cluster remoteCluster = clusters.getCluster(REMOTE_CLUSTER);
                    assertNotNull(remoteCluster);
                    assertAllSuccessfulShards(remoteCluster, 3, 0);
                }
            );
        } finally {
            closePointInTime(pitId);
        }
    }

    public void testRenew() {
        for (String cluster : List.of(LOCAL_CLUSTER, REMOTE_CLUSTER)) {
            assertAcked(
                client(cluster).admin().indices().prepareCreate("test").setSettings(Settings.builder().put("index.number_of_shards", 3))
            );
            indexDocs(client(cluster), "test", 1);
        }
        BytesReference pitId = openPointInTime(new String[] { "test", REMOTE_CLUSTER + ":test" }, TimeValue.timeValueMinutes(2));
        RenewPointInTimeRequest request = new RenewPointInTimeRequest(pitId, TimeValue.timeValueMinutes(5));
        try {
            RenewPointInTimeResponse response = client().execute(TransportRenewPointInTimeAction.TYPE, request).actionGet();
            assertThat(response.total(), equalTo(6));
            assertThat(response.renewed(), equalTo(6));
        } finally {
            closePointInTime(pitId);
        }
        assertThat(client().execute(TransportRenewPointInTimeAction.TYPE, request).actionGet().renewed(), equalTo(0));
    }

    public void testOpenPITWithIndexFilter() {
        final Client localClient = client(LOCAL_CLUSTER);
        final Client remoteClient = client(REMOTE_CLUSTER);

        assertAcked(
            localClient.admin().indices().prepareCreate("local_test").setSettings(Settings.builder().put("index.number_of_shards", 3))
        );
        localClient.prepareIndex("local_test").setId("1").setSource("value", "1", "@timestamp", "2024-03-01").get();
        localClient.prepareIndex("local_test").setId("2").setSource("value", "2", "@timestamp", "2023-12-01").get();
        localClient.admin().indices().prepareRefresh("local_test").get();

        assertAcked(
            remoteClient.admin().indices().prepareCreate("remote_test").setSettings(Settings.builder().put("index.number_of_shards", 3))
        );
        remoteClient.prepareIndex("remote_test").setId("1").setSource("value", "1", "@timestamp", "2024-01-01").get();
        remoteClient.prepareIndex("remote_test").setId("2").setSource("value", "2", "@timestamp", "2023-12-01").get();
        remoteClient.admin().indices().prepareRefresh("remote_test").get();

        List<String> indices = new ArrayList<>();
        indices.add(randomFrom("*", "local_*", "local_test"));
        indices.add(randomFrom("*:*", "remote_cluster:*", "remote_cluster:remote_test"));

        OpenPointInTimeRequest request = new OpenPointInTimeRequest(indices.toArray(new String[0]));
        request.keepAlive(TimeValue.timeValueMinutes(2));
        request.indexFilter(new RangeQueryBuilder("@timestamp").gte("2023-12-15"));
        final OpenPointInTimeResponse response = client().execute(TransportOpenPointInTimeAction.TYPE, request).actionGet();
        BytesReference pitId = response.getPointInTimeId();

        if (randomBoolean()) {
            localClient.prepareIndex("local_test").setId("local_new").setSource().get();
            localClient.admin().indices().prepareRefresh().get();
        }
        if (randomBoolean()) {
            remoteClient.prepareIndex("remote_test").setId("remote_new").setSource().get();
            remoteClient.admin().indices().prepareRefresh().get();
        }

        try {
            assertNoFailuresAndResponse(
                localClient.prepareSearch()
                    .setPreference(null)
                    .setQuery(new MatchAllQueryBuilder())
                    .setPointInTime(new PointInTimeBuilder(pitId)),
                resp -> {
                    assertHitCount(resp, 2);

                    SearchResponse.Clusters clusters = resp.getClusters();
                    int expectedNumClusters = 2;
                    MatcherAssert.assertThat(clusters.getTotal(), equalTo(expectedNumClusters));
                    MatcherAssert.assertThat(
                        clusters.getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL),
                        equalTo(expectedNumClusters)
                    );
                    MatcherAssert.assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED), equalTo(0));

                    // both indices (local and remote) have shards, but there is a single shard left after can match
                    SearchResponse.Cluster localCluster = clusters.getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
                    assertNotNull(localCluster);
                    assertAllSuccessfulShards(localCluster, 1, 0);
                    SearchResponse.Cluster remoteCluster = clusters.getCluster(REMOTE_CLUSTER);
                    assertNotNull(remoteCluster);
                    assertAllSuccessfulShards(remoteCluster, 1, 0);
                }
            );

            assertNoFailuresAndResponse(
                localClient.prepareSearch()
                    .setPreference(null)
                    // test the scenario where search also runs can match and filters additional shards out
                    .setPreFilterShardSize(1)
                    .setQuery(new RangeQueryBuilder("@timestamp").gte("2024-02-01"))
                    .setPointInTime(new PointInTimeBuilder(pitId)),
                resp -> {
                    assertHitCount(resp, 1);

                    SearchResponse.Clusters clusters = resp.getClusters();
                    int expectedNumClusters = 2;
                    MatcherAssert.assertThat(clusters.getTotal(), equalTo(expectedNumClusters));
                    MatcherAssert.assertThat(
                        clusters.getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL),
                        equalTo(expectedNumClusters)
                    );
                    MatcherAssert.assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED), equalTo(0));

                    // both indices (local and remote) have shards, but there is a single shard left after can match
                    SearchResponse.Cluster localCluster = clusters.getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
                    assertNotNull(localCluster);
                    assertAllSuccessfulShards(localCluster, 1, 0);
                    SearchResponse.Cluster remoteCluster = clusters.getCluster(REMOTE_CLUSTER);
                    assertNotNull(remoteCluster);
                    assertAllSuccessfulShards(remoteCluster, 1, 1);
                }
            );
        } finally {
            closePointInTime(pitId);
        }
    }

    public void testFailuresOnOneShardsWithPointInTime() throws ExecutionException, InterruptedException {
        final Client localClient = client(LOCAL_CLUSTER);
        final Client remoteClient = client(REMOTE_CLUSTER);
        int localNumDocs = randomIntBetween(10, 50);
        int numShards = randomIntBetween(2, 4);
        Settings clusterSettings = indexSettings(numShards, randomIntBetween(0, 1)).build();
        assertAcked(localClient.admin().indices().prepareCreate("local_test").setSettings(clusterSettings));
        indexDocs(localClient, "local_test", localNumDocs);

        int remoteNumDocs = randomIntBetween(10, 50);
        assertAcked(remoteClient.admin().indices().prepareCreate("remote_test").setSettings(clusterSettings));
        indexDocs(remoteClient, "remote_test", remoteNumDocs);
        boolean includeLocalIndex = randomBoolean();
        List<String> indices = new ArrayList<>();
        if (includeLocalIndex) {
            indices.add(randomFrom("*", "local_*", "local_test"));
        }
        indices.add(randomFrom("*:*", "remote_cluster:*", "remote_cluster:remote_test"));
        BytesReference pitId = openPointInTime(indices.toArray(new String[0]), TimeValue.timeValueMinutes(2));
        try {
            if (randomBoolean()) {
                localClient.prepareIndex("local_test").setId("local_new").setSource().get();
                localClient.admin().indices().prepareRefresh().get();
            }
            if (randomBoolean()) {
                remoteClient.prepareIndex("remote_test").setId("remote_new").setSource().get();
                remoteClient.admin().indices().prepareRefresh().get();
            }
            // shardId 0 means to throw the Exception only on shard 0; all others should work
            ThrowingQueryBuilder queryBuilder = new ThrowingQueryBuilder(randomLong(), new IllegalStateException("index corrupted"), 0);
            SearchRequest searchRequest = new SearchRequest();
            searchRequest.source(new SearchSourceBuilder().query(queryBuilder).size(10).pointInTimeBuilder(new PointInTimeBuilder(pitId)));
            assertResponse(client(LOCAL_CLUSTER).search(searchRequest), searchResponse -> {
                SearchResponse.Clusters clusters = searchResponse.getClusters();
                int expectedNumClusters = 1 + (includeLocalIndex ? 1 : 0);
                assertThat(clusters.getTotal(), equalTo(expectedNumClusters));
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL), equalTo(0));
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED), equalTo(0));
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.PARTIAL), equalTo(expectedNumClusters));
                if (includeLocalIndex) {
                    SearchResponse.Cluster localCluster = clusters.getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
                    assertNotNull(localCluster);
                    assertOneFailedShard(localCluster, numShards);
                }
                SearchResponse.Cluster remoteCluster = clusters.getCluster(REMOTE_CLUSTER);
                assertNotNull(remoteCluster);
                assertOneFailedShard(remoteCluster, numShards);
            });
        } finally {
            closePointInTime(pitId);
        }
    }

    public void testOpenPITWithUnavailableRemoteCluster() throws Exception {
        final Client localClient = client(LOCAL_CLUSTER);
        int localNumDocs = randomIntBetween(5, 20);
        assertAcked(
            localClient.admin().indices().prepareCreate("local_test").setSettings(Settings.builder().put("index.number_of_shards", 1))
        );
        indexDocs(localClient, "local_test", localNumDocs);

        // Intercept SearchShardsAction on all remote nodes to simulate the remote being unreachable.
        // skip_unavailable=true (the default), so the PIT open should succeed with the remote marked SKIPPED.
        for (TransportService ts : cluster(REMOTE_CLUSTER).getInstances(TransportService.class)) {
            ((MockTransportService) ts).addRequestHandlingBehavior(
                TransportSearchShardsAction.NAME,
                (handler, request, channel, task) -> channel.sendResponse(new RuntimeException("simulated remote cluster unavailable"))
            );
        }
        try {
            OpenPointInTimeRequest request = new OpenPointInTimeRequest("local_test", REMOTE_CLUSTER + ":*");
            request.keepAlive(TimeValue.timeValueMinutes(1));
            final OpenPointInTimeResponse response = localClient.execute(TransportOpenPointInTimeAction.TYPE, request).actionGet();
            try {
                SearchResponse.Clusters clusters = response.getClusters();
                assertTrue(clusters.hasRemoteClusters());
                assertThat(clusters.getTotal(), equalTo(2));
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL), equalTo(1));
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED), equalTo(1));
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.FAILED), equalTo(0));

                SearchResponse.Cluster localCluster = clusters.getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
                assertNotNull(localCluster);
                assertThat(localCluster.getStatus(), equalTo(SearchResponse.Cluster.Status.SUCCESSFUL));
                assertThat(localCluster.getTotalShards(), equalTo(1));
                assertThat(localCluster.getSuccessfulShards(), equalTo(1));
                assertThat(localCluster.getFailedShards(), equalTo(0));
                assertThat(localCluster.getTook().millis(), greaterThanOrEqualTo(0L));

                SearchResponse.Cluster remoteCluster = clusters.getCluster(REMOTE_CLUSTER);
                assertNotNull(remoteCluster);
                assertThat(remoteCluster.getStatus(), equalTo(SearchResponse.Cluster.Status.SKIPPED));
            } finally {
                closePointInTime(response.getPointInTimeId());
            }
        } finally {
            for (TransportService ts : cluster(REMOTE_CLUSTER).getInstances(TransportService.class)) {
                ((MockTransportService) ts).clearAllRules();
            }
        }
    }

    public void testOpenPITWithPartialShardFailures() {
        final Client localClient = client(LOCAL_CLUSTER);
        final Client remoteClient = client(REMOTE_CLUSTER);
        int remoteNumShards = 2;
        assertAcked(
            localClient.admin().indices().prepareCreate("local_test").setSettings(Settings.builder().put("index.number_of_shards", 1))
        );
        indexDocs(localClient, "local_test", randomIntBetween(5, 20));

        assertAcked(
            remoteClient.admin()
                .indices()
                .prepareCreate("remote_test")
                .setSettings(Settings.builder().put("index.number_of_shards", remoteNumShards).put("index.number_of_replicas", 0))
        );
        indexDocs(remoteClient, "remote_test", randomIntBetween(5, 20));

        // Fail exactly one remote shard during PIT open. Remote shard requests travel over the transport
        // layer (unlike local-cluster requests which may use sendLocalRequest), so addRequestHandlingBehavior
        // reliably intercepts them.
        AtomicBoolean failed = new AtomicBoolean(false);
        for (TransportService ts : cluster(REMOTE_CLUSTER).getInstances(TransportService.class)) {
            ((MockTransportService) ts).addRequestHandlingBehavior(
                TransportOpenPointInTimeAction.OPEN_SHARD_READER_CONTEXT_NAME,
                (handler, request, channel, task) -> {
                    if (failed.compareAndSet(false, true)) {
                        channel.sendResponse(new RuntimeException("simulated shard failure"));
                    } else {
                        handler.messageReceived(request, channel, task);
                    }
                }
            );
        }
        try {
            OpenPointInTimeRequest request = new OpenPointInTimeRequest("local_test", REMOTE_CLUSTER + ":remote_test");
            request.keepAlive(TimeValue.timeValueMinutes(1));
            request.allowPartialSearchResults(true);
            final OpenPointInTimeResponse response = localClient.execute(TransportOpenPointInTimeAction.TYPE, request).actionGet();
            try {
                SearchResponse.Clusters clusters = response.getClusters();
                assertTrue(clusters.hasRemoteClusters());
                assertThat(clusters.getTotal(), equalTo(2));
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.PARTIAL), equalTo(1));
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL), equalTo(1));
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.FAILED), equalTo(0));
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED), equalTo(0));

                SearchResponse.Cluster localCluster = clusters.getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
                assertNotNull(localCluster);
                assertThat(localCluster.getStatus(), equalTo(SearchResponse.Cluster.Status.SUCCESSFUL));
                assertThat(localCluster.getTotalShards(), equalTo(1));
                assertThat(localCluster.getSuccessfulShards(), equalTo(1));
                assertThat(localCluster.getFailedShards(), equalTo(0));
                assertThat(localCluster.getTook().millis(), greaterThanOrEqualTo(0L));

                SearchResponse.Cluster remoteCluster = clusters.getCluster(REMOTE_CLUSTER);
                assertNotNull(remoteCluster);
                assertThat(remoteCluster.getStatus(), equalTo(SearchResponse.Cluster.Status.PARTIAL));
                assertThat(remoteCluster.getTotalShards(), equalTo(remoteNumShards));
                assertThat(remoteCluster.getSuccessfulShards(), equalTo(remoteNumShards - 1));
                assertThat(remoteCluster.getFailedShards(), equalTo(1));
                assertThat(remoteCluster.getFailures().size(), equalTo(1));
                assertThat(remoteCluster.getTook().millis(), greaterThanOrEqualTo(0L));
            } finally {
                closePointInTime(response.getPointInTimeId());
            }
        } finally {
            for (TransportService ts : cluster(REMOTE_CLUSTER).getInstances(TransportService.class)) {
                ((MockTransportService) ts).clearAllRules();
            }
        }
    }

    private static void assertOneFailedShard(SearchResponse.Cluster cluster, int totalShards) {
        assertThat(cluster.getSuccessfulShards(), equalTo(totalShards - 1));
        assertThat(cluster.getFailedShards(), equalTo(1));
        assertThat(cluster.getFailures().size(), equalTo(1));
        assertThat(cluster.getFailures().get(0).reason(), containsString("index corrupted"));
        assertThat(cluster.getStatus(), equalTo(SearchResponse.Cluster.Status.PARTIAL));
        assertThat(cluster.getTook().millis(), greaterThanOrEqualTo(0L));
        assertFalse(cluster.isTimedOut());
    }

    private static void assertAllSuccessfulShards(SearchResponse.Cluster cluster, int numShards, int skippedShards) {
        assertThat(cluster.getTotalShards(), equalTo(numShards));
        assertThat(cluster.getSkippedShards(), equalTo(skippedShards));
        assertThat(cluster.getSuccessfulShards(), equalTo(numShards));
        assertThat(cluster.getFailedShards(), equalTo(0));
        assertThat(cluster.getFailures().size(), equalTo(0));
        assertThat(cluster.getStatus(), equalTo(SearchResponse.Cluster.Status.SUCCESSFUL));
        assertThat(cluster.getTook().millis(), greaterThanOrEqualTo(0L));
        assertFalse(cluster.isTimedOut());
    }

    /**
     * Verifies that per-cluster statuses are finalized to SUCCESSFUL when the remote cluster
     * returns zero matching shards ({@code getNumShards() == 0}).
     * <p>
     * In this scenario {@link AbstractSearchAsyncAction#start()} short-circuits and calls
     * {@code sendSearchResponse} directly, bypassing {@code getNextPhase()}. The
     * {@code sendSearchResponse} override in {@code OpenPointInTimePhase} must still drive
     * {@code finalizeClusterStatuses} so that the remote cluster object transitions from
     * RUNNING to SUCCESSFUL.
     */
    public void testOpenPITClustersStatusWithZeroMatchingRemoteShards() {
        // Target only the remote cluster with a wildcard that matches no existing indices.
        // The remote cluster responds to TransportSearchShardsAction with 0 shards, so
        // getNumShards() == 0 and AbstractSearchAsyncAction.start() takes the early-exit path.
        OpenPointInTimeRequest request = new OpenPointInTimeRequest(REMOTE_CLUSTER + ":nonexistent_*");
        request.keepAlive(TimeValue.timeValueMinutes(1));

        final OpenPointInTimeResponse response = client(LOCAL_CLUSTER).execute(TransportOpenPointInTimeAction.TYPE, request).actionGet();
        try {
            SearchResponse.Clusters clusters = response.getClusters();
            assertTrue(clusters.hasRemoteClusters());
            assertThat(clusters.getTotal(), equalTo(1));
            assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL), equalTo(1));
            assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.RUNNING), equalTo(0));

            SearchResponse.Cluster remoteCluster = clusters.getCluster(REMOTE_CLUSTER);
            assertNotNull(remoteCluster);
            assertAllSuccessfulShards(remoteCluster, 0, 0);
        } finally {
            closePointInTime(response.getPointInTimeId());
        }
    }

    public void testOpenPITWithAllRequestedClustersExcluded() {
        var localClient = client(LOCAL_CLUSTER);
        indexDocs(localClient, "local-pit", 1);
        indexDocs(client(REMOTE_CLUSTER), "logs-1", 1);
        assertResponse(localClient.prepareSearch(), response -> assertHitCount(response, 1));

        var emptyExpressions = emptyIndexExpressions();
        emptyExpressions.add(new String[] { "no-local-pit-*" });
        emptyExpressions.add(new String[] { "*,-*" });
        for (String[] expressions : emptyExpressions) {
            String pattern = Strings.arrayToCommaDelimitedString(expressions);
            var request = new OpenPointInTimeRequest(expressions).keepAlive(TimeValue.timeValueMinutes(1));
            var response = localClient.execute(TransportOpenPointInTimeAction.TYPE, request).actionGet();
            BytesReference pitId = response.getPointInTimeId();
            try {
                assertEquals("PIT shards should be empty for [" + pattern + "]", 0, response.getTotalShards());
                assertEquals("PIT clusters should be empty for [" + pattern + "]", 0, response.getClusters().getTotal());
                assertNoFailuresAndResponse(localClient.prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)), result -> {
                    assertEquals(
                        "PIT search hits should be empty for [" + pattern + "]",
                        new TotalHits(0, TotalHits.Relation.EQUAL_TO),
                        result.getHits().getTotalHits()
                    );
                    assertEquals("PIT search shards should be empty for [" + pattern + "]", 0, result.getTotalShards());
                });
            } finally {
                closePointInTime(pitId);
            }

            var strictWildcards = IndicesOptions.WildcardOptions.builder(request.indicesOptions().wildcardOptions())
                .allowEmptyExpressions(false);
            var strictRequest = new OpenPointInTimeRequest(expressions).keepAlive(request.keepAlive())
                .indicesOptions(IndicesOptions.builder(request.indicesOptions()).wildcardOptions(strictWildcards).build());
            expectThrows(
                IndexNotFoundException.class,
                () -> localClient.execute(TransportOpenPointInTimeAction.TYPE, strictRequest).actionGet()
            );
        }
    }

    private BytesReference openPointInTime(String[] indices, TimeValue keepAlive) {
        OpenPointInTimeRequest request = new OpenPointInTimeRequest(indices).keepAlive(keepAlive);
        final OpenPointInTimeResponse response = client().execute(TransportOpenPointInTimeAction.TYPE, request).actionGet();
        return response.getPointInTimeId();
    }

    private void closePointInTime(BytesReference readerId) {
        client().execute(TransportClosePointInTimeAction.TYPE, new ClosePointInTimeRequest(readerId)).actionGet();
    }
}
