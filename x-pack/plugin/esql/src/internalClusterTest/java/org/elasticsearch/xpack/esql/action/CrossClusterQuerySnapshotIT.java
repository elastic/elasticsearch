/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.action.search.TransportSearchShardsAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * A query that reads a remote cluster in more than one execution reads it through one snapshot.
 */
public class CrossClusterQuerySnapshotIT extends AbstractCrossClusterTestCase {
    private static final String INDEX = "snap";
    private static final int DOCS = 20;

    @Override
    protected Map<String, Boolean> skipUnavailableForRemoteClusters() {
        return Map.of(REMOTE_CLUSTER_1, true, REMOTE_CLUSTER_2, true);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins(String clusterAlias) {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins(clusterAlias));
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    /**
     * The reaper checks every 100ms, so a reader that isn't renewed goes away within a test.
     */
    @Override
    protected Settings nodeSettings() {
        return Settings.builder().put(super.nodeSettings()).put(SearchService.KEEPALIVE_INTERVAL_SETTING.getKey(), "100ms").build();
    }

    /**
     * One shard without replica on each cluster, so each execution sends one data node request per cluster.
     */
    @Before
    public void createIndices() {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        for (String cluster : List.of(LOCAL_CLUSTER, REMOTE_CLUSTER_1)) {
            Client client = client(cluster);
            assertAcked(client.admin().indices().prepareCreate(INDEX).setSettings(indexSettings(1, 0)).setMapping("v", "type=long"));
            List<IndexRequestBuilder> docs = new ArrayList<>();
            for (int i = 0; i < DOCS; i++) {
                docs.add(client.prepareIndex(INDEX).setSource("v", i));
            }
            for (IndexRequestBuilder doc : docs) {
                doc.get();
            }
            client.admin().indices().prepareRefresh(INDEX).get();
        }
    }

    public void testInlineStatsOnARemoteClusterReadsOneVersion() {
        AtomicInteger executions = writeBeforeSecondExecution(REMOTE_CLUSTER_1);
        try {
            assertThat(
                values(REMOTE_CLUSTER_1 + ":" + INDEX + " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"),
                equalTo(List.of((long) DOCS, (long) DOCS))
            );
        } finally {
            clearRules(REMOTE_CLUSTER_1);
        }
        assertThat(executions.get(), equalTo(2));
        assertNoSnapshotLeft();
    }

    public void testInlineStatsOnLocalAndRemoteClustersReadsOneVersion() {
        AtomicInteger executions = writeBeforeSecondExecution(REMOTE_CLUSTER_1);
        try {
            assertThat(
                values(INDEX + "," + REMOTE_CLUSTER_1 + ":" + INDEX + " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"),
                equalTo(List.of(2L * DOCS, 2L * DOCS))
            );
        } finally {
            clearRules(REMOTE_CLUSTER_1);
        }
        assertThat(executions.get(), equalTo(2));
        assertNoSnapshotLeft();
    }

    /**
     * The second execution on a remote cluster starts after the snapshot's readers there would have expired three times over.
     * It still reads them, because the query renews them while it runs.
     */
    public void testRenewsTheSnapshotOfARemoteClusterWhileItRuns() {
        TimeValue keepAlive = TimeValue.timeValueSeconds(2);
        // the coordinator's cluster sets the keep-alive of every reader, also the remote ones
        Settings caps = Settings.builder()
            // the default can't be above the max
            .put(SearchService.DEFAULT_KEEPALIVE_SETTING.getKey(), "1s")
            .put(SearchService.MAX_KEEPALIVE_SETTING.getKey(), keepAlive)
            .build();
        updateClusterSettings(LOCAL_CLUSTER, caps);
        AtomicInteger renewals = countRenewals(REMOTE_CLUSTER_1);
        AtomicInteger executions = holdSecondExecution(REMOTE_CLUSTER_1, TimeValue.timeValueMillis(3 * keepAlive.millis()));
        try {
            EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(
                "FROM " + REMOTE_CLUSTER_1 + ":" + INDEX + " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"
            ).includeCCSMetadata(true);
            try (var response = runQuery(request)) {
                // the remote cluster may be skipped, so a reader that expired there makes the result partial
                assertFalse("the remote readers were still there", response.isPartial());
                assertThat(EsqlTestUtils.getValuesList(response).getFirst(), equalTo(List.of((long) DOCS, (long) DOCS)));
                assertThat(
                    response.getExecutionInfo().getCluster(REMOTE_CLUSTER_1).getStatus(),
                    equalTo(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL)
                );
            }
        } finally {
            clearRules(REMOTE_CLUSTER_1);
            updateClusterSettings(
                LOCAL_CLUSTER,
                Settings.builder()
                    .putNull(SearchService.DEFAULT_KEEPALIVE_SETTING.getKey())
                    .putNull(SearchService.MAX_KEEPALIVE_SETTING.getKey())
                    .build()
            );
        }
        assertThat(executions.get(), equalTo(2));
        assertThat("renewed while the second execution waited", renewals.get(), greaterThanOrEqualTo(2));
        assertNoSnapshotLeft();
    }

    /**
     * A remote cluster that is unavailable when the snapshot is taken is skipped by the whole query, not read by some executions.
     */
    public void testRemoteClusterTheSnapshotSkipped() {
        for (TransportService transportService : cluster(REMOTE_CLUSTER_1).getInstances(TransportService.class)) {
            ((MockTransportService) transportService).addRequestHandlingBehavior(
                TransportSearchShardsAction.REMOTE_TYPE.name(),
                (handler, request, channel, task) -> channel.sendResponse(new IllegalStateException("unavailable on purpose"))
            );
        }
        try {
            try (
                var response = runQuery(
                    "FROM "
                        + INDEX
                        + ","
                        + REMOTE_CLUSTER_1
                        + ":"
                        + INDEX
                        + " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)",
                    true
                )
            ) {
                assertThat(EsqlTestUtils.getValuesList(response).getFirst(), equalTo(List.of((long) DOCS, (long) DOCS)));
                assertThat(
                    response.getExecutionInfo().getCluster(REMOTE_CLUSTER_1).getStatus(),
                    equalTo(EsqlExecutionInfo.Cluster.Status.SKIPPED)
                );
            }
        } finally {
            clearRules(REMOTE_CLUSTER_1);
        }
        assertNoSnapshotLeft();
    }

    /**
     * A remote cluster the user can't open a point in time on fails the query, even if it may be skipped.
     */
    public void testRemoteClusterWithoutThePrivilegesOfAPointInTime() {
        for (TransportService transportService : cluster(REMOTE_CLUSTER_1).getInstances(TransportService.class)) {
            ((MockTransportService) transportService).addRequestHandlingBehavior(
                TransportSearchShardsAction.REMOTE_TYPE.name(),
                (handler, request, channel, task) -> channel.sendResponse(
                    new ElasticsearchSecurityException("denied on purpose", RestStatus.FORBIDDEN)
                )
            );
        }
        try {
            Exception e = expectThrows(
                Exception.class,
                () -> values(INDEX + "," + REMOTE_CLUSTER_1 + ":" + INDEX + " | INLINE STATS c = COUNT(*) | STATS c = MAX(c)")
            );
            assertThat(ExceptionsHelper.stackTrace(e), containsString("denied on purpose"));
        } finally {
            clearRules(REMOTE_CLUSTER_1);
        }
        assertNoSnapshotLeft();
    }

    private List<Object> values(String fromAndCommands) {
        try (var response = runQuery("FROM " + fromAndCommands, randomBoolean())) {
            return EsqlTestUtils.getValuesList(response).getFirst();
        }
    }

    /**
     * Writes a row on {@code cluster} and refreshes before its second execution reads, so only a read of the latest version sees it.
     */
    private AtomicInteger writeBeforeSecondExecution(String cluster) {
        AtomicInteger requests = new AtomicInteger();
        for (TransportService transportService : cluster(cluster).getInstances(TransportService.class)) {
            ((MockTransportService) transportService).addRequestHandlingBehavior(
                ComputeService.DATA_ACTION_NAME,
                (handler, request, channel, task) -> {
                    if (requests.incrementAndGet() == 2) {
                        client(cluster).prepareIndex(INDEX).setSource("v", DOCS).get();
                        client(cluster).admin().indices().prepareRefresh(INDEX).get();
                    }
                    handler.messageReceived(request, channel, task);
                }
            );
        }
        return requests;
    }

    /**
     * Holds the second execution's data node request on {@code cluster} for {@code delay}, then hands it on, without blocking a
     * thread meanwhile.
     */
    private AtomicInteger holdSecondExecution(String cluster, TimeValue delay) {
        AtomicInteger requests = new AtomicInteger();
        for (TransportService transportService : cluster(cluster).getInstances(TransportService.class)) {
            ThreadPool threadPool = transportService.getThreadPool();
            ((MockTransportService) transportService).addRequestHandlingBehavior(
                ComputeService.DATA_ACTION_NAME,
                (handler, request, channel, task) -> {
                    if (requests.incrementAndGet() != 2) {
                        handler.messageReceived(request, channel, task);
                        return;
                    }
                    // on the executor that handles the request without the hold
                    threadPool.schedule(new AbstractRunnable() {
                        @Override
                        protected void doRun() throws Exception {
                            handler.messageReceived(request, channel, task);
                        }

                        @Override
                        public void onFailure(Exception e) {
                            channel.sendResponse(e);
                        }
                    }, delay, threadPool.executor(ThreadPool.Names.SEARCH));
                }
            );
        }
        return requests;
    }

    /**
     * Counts the requests that renew readers on the nodes of {@code cluster}, one per node and renewal.
     */
    private AtomicInteger countRenewals(String cluster) {
        AtomicInteger renewals = new AtomicInteger();
        for (TransportService transportService : cluster(cluster).getInstances(TransportService.class)) {
            ((MockTransportService) transportService).addRequestHandlingBehavior(
                SearchTransportService.RENEW_CONTEXTS_ACTION_NAME,
                (handler, request, channel, task) -> {
                    renewals.incrementAndGet();
                    handler.messageReceived(request, channel, task);
                }
            );
        }
        return renewals;
    }

    private void updateClusterSettings(String cluster, Settings settings) {
        assertAcked(
            client(cluster).admin()
                .cluster()
                .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .setPersistentSettings(settings)
        );
    }

    private void clearRules(String cluster) {
        for (TransportService transportService : cluster(cluster).getInstances(TransportService.class)) {
            ((MockTransportService) transportService).clearAllRules();
        }
    }

    private void assertNoSnapshotLeft() {
        try {
            assertBusy(() -> {
                for (String cluster : List.of(LOCAL_CLUSTER, REMOTE_CLUSTER_1)) {
                    for (SearchService searchService : cluster(cluster).getInstances(SearchService.class)) {
                        assertThat("the snapshot was freed on " + cluster, searchService.getActiveContexts(), equalTo(0));
                    }
                }
            }, 10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
