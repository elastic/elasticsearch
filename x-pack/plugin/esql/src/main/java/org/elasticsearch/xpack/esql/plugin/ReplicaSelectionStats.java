/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.TaskExecutionTimeTrackingEsThreadPoolExecutor;
import org.elasticsearch.node.ResponseCollectorService;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;

/**
 * The statistics that adaptive replica selection ranks the copies of a shard by for ES|QL. {@code _search} keeps its own in the
 * node's {@link ResponseCollectorService} and in {@link SearchTransportService#getPendingSearchRequests()}, and only its own
 * query results feed them. The ranking puts a node without statistics before all others, so a coordinator that has statistics
 * for some nodes and not for others would send the others every shard they hold a copy of, in every ES|QL query.
 * <p>
 * Each data node reports the load of its {@code esql_worker} pool in its {@link DataNodeComputeResponse}, the way a data node
 * reports the load of its {@code search} pool in a query result. The coordinator records it here, counts the data node requests
 * it has in flight, and {@link org.elasticsearch.xpack.esql.action.EsqlSearchShardsAction} ranks the copies by both once every
 * node reports its load, see {@link #allNodesReportLoad}.
 */
public final class ReplicaSelectionStats {
    private final ResponseCollectorService collector;
    private final ExecutorService workerPool;
    private final Map<String, Long> pendingRequests = ConcurrentCollections.newConcurrentMapWithAggressiveConcurrency();

    /**
     * @param collector  ES|QL's own, not the node's, which holds the statistics of {@code _search}
     * @param workerPool the {@code esql_worker} pool of this node, whose load this node reports
     */
    public ReplicaSelectionStats(ResponseCollectorService collector, ExecutorService workerPool) {
        this.collector = collector;
        this.workerPool = workerPool;
    }

    /**
     * {@code response} with the queue size and the execution time EWMA of this node's {@code esql_worker} pool, read when the
     * response is ready, like {@code QueryPhase} reads the ones of the {@code search} pool.
     */
    DataNodeComputeResponse withLocalLoad(DataNodeComputeResponse response) {
        if (workerPool instanceof TaskExecutionTimeTrackingEsThreadPoolExecutor pool) {
            return response.withNodeLoad(pool.getCurrentQueueSize(), (long) pool.getTaskExecutionEWMA());
        }
        return response;
    }

    void onRequestSent(String nodeId) {
        pendingRequests.merge(nodeId, 1L, Long::sum);
    }

    void onRequestCompleted(String nodeId) {
        pendingRequests.computeIfPresent(nodeId, (id, count) -> count == 1 ? null : count - 1);
    }

    /**
     * Records the load that {@code nodeId} reported.
     *
     * @param responseTimeNanos from sending the data node request to its response
     */
    void onResponse(String nodeId, DataNodeComputeResponse response, long responseTimeNanos) {
        // A node that runs an older version reports no load, and neither does a request the coordinator skipped. A pool that
        // hasn't run a task yet has no execution time, which the ranking would take for an infinitely fast node.
        if (response.nodeQueueSize() >= 0 && response.serviceTimeEWMA() > 0) {
            collector.addNodeStatistics(nodeId, response.nodeQueueSize(), responseTimeNanos, response.serviceTimeEWMA());
        }
    }

    /**
     * Whether every node of the cluster runs a version that reports its load. A node of an older version reports none. During a
     * rolling upgrade, an upgraded coordinator would have no statistics for the older nodes, and the ranking would send them every
     * shard they hold a copy of until the upgrade ends. So until every node reports its load, ES|QL ranks the copies by the
     * statistics of {@code _search}, as it did before.
     */
    public static boolean allNodesReportLoad(ClusterState state) {
        return state.getMinTransportVersion().supports(DataNodeComputeResponse.ESQL_DATA_NODE_LOAD);
    }

    public ResponseCollectorService collector() {
        return collector;
    }

    /**
     * The data node requests that this coordinator has in flight per node id, as a copy that the ranking may change.
     */
    public Map<String, Long> pendingRequests() {
        return new HashMap<>(pendingRequests);
    }
}
