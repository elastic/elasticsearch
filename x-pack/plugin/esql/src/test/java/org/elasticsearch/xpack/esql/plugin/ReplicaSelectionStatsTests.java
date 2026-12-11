/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsThreadPoolExecutor;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.node.ResponseCollectorService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;

import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

public class ReplicaSelectionStatsTests extends ESTestCase {
    private ThreadPool threadPool;
    private ResponseCollectorService collector;

    @Before
    public void createCollector() {
        threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = new ClusterService(
            Settings.EMPTY,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            threadPool,
            null
        );
        collector = new ResponseCollectorService(clusterService);
    }

    @After
    public void shutdownThreadPool() {
        terminate(threadPool);
    }

    /**
     * A data node reports the tasks queued in its worker pool and the execution time EWMA of that pool, read when the response is
     * ready.
     */
    public void testReportsLoadOfWorkerPool() throws Exception {
        EsThreadPoolExecutor pool = EsExecutors.newFixed(
            "esql_worker",
            1,
            10,
            EsExecutors.daemonThreadFactory(getTestName(), "esql_worker"),
            new ThreadContext(Settings.EMPTY),
            EsExecutors.TaskTrackingConfig.builder().trackExecutionTime(0.1).build()
        );
        try {
            ReplicaSelectionStats stats = new ReplicaSelectionStats(collector, pool);
            pool.execute(() -> safeSleep(1));
            assertBusy(() -> assertThat(stats.withLocalLoad(emptyResponse()).serviceTimeEWMA(), greaterThan(0L)));

            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch running = new CountDownLatch(1);
            pool.execute(() -> {
                running.countDown();
                safeAwait(release);
            });
            safeAwait(running);
            int queued = between(1, 5);
            for (int i = 0; i < queued; i++) {
                pool.execute(() -> {});
            }
            DataNodeComputeResponse response = stats.withLocalLoad(emptyResponse());
            release.countDown();
            assertThat(response.nodeQueueSize(), equalTo(queued));
            assertThat(response.serviceTimeEWMA(), greaterThan(0L));
        } finally {
            terminate(pool);
        }
    }

    /**
     * A pool that doesn't track the execution time of its tasks has no load to report.
     */
    public void testReportsNoLoadWithoutExecutionTimeTracking() {
        assertReportsNoLoad(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        EsThreadPoolExecutor pool = EsExecutors.newFixed(
            "esql_worker",
            1,
            10,
            EsExecutors.daemonThreadFactory(getTestName(), "esql_worker"),
            new ThreadContext(Settings.EMPTY),
            EsExecutors.TaskTrackingConfig.DO_NOT_TRACK
        );
        try {
            assertReportsNoLoad(pool);
        } finally {
            terminate(pool);
        }
    }

    private void assertReportsNoLoad(ExecutorService pool) {
        DataNodeComputeResponse response = new ReplicaSelectionStats(collector, pool).withLocalLoad(emptyResponse());
        assertThat(response.nodeQueueSize(), equalTo(DataNodeComputeResponse.UNKNOWN_LOAD));
        assertThat(response.serviceTimeEWMA(), equalTo((long) DataNodeComputeResponse.UNKNOWN_LOAD));
    }

    /**
     * Only a reported load becomes statistics. A node that reported none has no statistics, so the ranking still puts it first
     * and a later query reaches it, instead of ranking it by a made up load.
     */
    public void testRecordsOnlyReportedLoad() {
        ReplicaSelectionStats stats = new ReplicaSelectionStats(collector, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        stats.onResponse("unknown", emptyResponse(), 1_000_000);
        stats.onResponse("idle", emptyResponse().withNodeLoad(0, 0), 1_000_000);
        stats.onResponse("busy", emptyResponse().withNodeLoad(4, 2_000_000), 3_000_000);

        var nodeStats = collector.getAllNodeStatistics();
        assertThat(nodeStats.keySet(), equalTo(Set.of("busy")));
        assertThat(nodeStats.get("busy").queueSize, equalTo(4));
        assertThat(nodeStats.get("busy").serviceTime, equalTo(2_000_000.0));
        assertThat(nodeStats.get("busy").responseTime, equalTo(3_000_000.0));
    }

    /**
     * The ranking changes the map it gets, which must not change the requests in flight.
     */
    public void testCountsRequestsInFlight() {
        ReplicaSelectionStats stats = new ReplicaSelectionStats(collector, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        stats.onRequestSent("node-1");
        stats.onRequestSent("node-1");
        stats.onRequestSent("node-2");
        stats.onRequestCompleted("node-1");

        Map<String, Long> pending = stats.pendingRequests();
        assertThat(pending, equalTo(Map.of("node-1", 1L, "node-2", 1L)));
        pending.merge("node-1", 1L, Long::sum);
        assertThat(stats.pendingRequests(), equalTo(Map.of("node-1", 1L, "node-2", 1L)));

        stats.onRequestCompleted("node-1");
        stats.onRequestCompleted("node-2");
        assertThat(stats.pendingRequests(), anEmptyMap());
    }

    /**
     * During a rolling upgrade, a node of an older version reports no load. ES|QL ranks the copies by its own statistics only once
     * the last such node is upgraded.
     */
    public void testAllNodesReportLoadOnlyAfterUpgrade() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("upgraded"))
            .add(DiscoveryNodeUtils.create("old"))
            .build();
        ClusterState mixed = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .putCompatibilityVersions("upgraded", TransportVersion.current(), Map.of())
            .putCompatibilityVersions(
                "old",
                TransportVersionUtils.randomVersionNotSupporting(DataNodeComputeResponse.ESQL_DATA_NODE_LOAD),
                Map.of()
            )
            .build();
        assertFalse(ReplicaSelectionStats.allNodesReportLoad(mixed));

        ClusterState upgraded = ClusterState.builder(mixed)
            .putCompatibilityVersions(
                "old",
                TransportVersionUtils.randomVersionSupporting(DataNodeComputeResponse.ESQL_DATA_NODE_LOAD),
                Map.of()
            )
            .build();
        assertTrue(ReplicaSelectionStats.allNodesReportLoad(upgraded));
    }

    private static DataNodeComputeResponse emptyResponse() {
        return new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of());
    }
}
