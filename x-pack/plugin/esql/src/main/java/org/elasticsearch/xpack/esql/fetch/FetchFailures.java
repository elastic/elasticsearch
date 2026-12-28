/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.fetch;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.operator.FailureCollector;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.transport.NoSuchRemoteClusterException;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;

/**
 * The remote clusters that a query goes on without, because a fetch from them failed. A query skips a remote cluster that
 * fails if the cluster is configured that way, see {@link EsqlExecutionInfo#shouldSkipOnFailure}. Any other failed fetch
 * fails the query, also when the query allows partial results.
 * <p>
 * A skipped cluster adds nothing to the result: the fetch drops all of its rows, also those of the nodes that answered. So the
 * response reports it like a cluster that was skipped before it returned a row.
 * <p>
 * One execution runs at most one {@link FetchOperator}: the planner puts one fetch into a plan, above the merge of a
 * {@code FORK}, and its driver has no copies. So no other fetch can skip a cluster whose rows this one already sent.
 * <p>
 * Thread safe. The threads that receive the responses record the failures. The query reports them once it ended: until then the
 * response of a remote cluster to its query phase may still set the status of that cluster.
 */
public final class FetchFailures {
    private final Predicate<String> skipsOnFailure;
    /**
     * The first failure of each cluster the query skips, by its alias.
     */
    private final Map<String, Exception> skipped = new ConcurrentHashMap<>();

    FetchFailures(Predicate<String> skipsOnFailure) {
        this.skipsOnFailure = skipsOnFailure;
    }

    /**
     * @param executionInfo knows which clusters the query skips when they fail. {@code null} for a query that skips none.
     */
    public static FetchFailures of(@Nullable EsqlExecutionInfo executionInfo) {
        return new FetchFailures(executionInfo == null ? clusterAlias -> false : executionInfo::shouldSkipOnFailure);
    }

    /**
     * Records that a fetch from the cluster {@code clusterAlias} failed with {@code e}, if the query goes on without the cluster.
     *
     * @return whether it does. Otherwise the failure is the query's.
     */
    boolean skip(String clusterAlias, Exception e) {
        if (isFatal(e) || skipsOnFailure(clusterAlias) == false) {
            return false;
        }
        skipped.putIfAbsent(clusterAlias, e instanceof TransportException te ? FailureCollector.unwrapTransportException(te) : e);
        return true;
    }

    /**
     * Whether {@code e} fails the query whatever cluster it comes from: the query was cancelled, the user may not read the
     * documents, or this node ran out of memory for the response. A remote node that ran out of memory fails its cluster only.
     * {@link FetchService#sendFetch} reports only that one inside a {@link RemoteTransportException}.
     */
    private static boolean isFatal(Exception e) {
        if (ExceptionsHelper.unwrap(e, TaskCancelledException.class, ElasticsearchSecurityException.class) != null) {
            return true;
        }
        return ExceptionsHelper.unwrap(e, CircuitBreakingException.class) != null
            && ExceptionsHelper.unwrap(e, RemoteTransportException.class) == null;
    }

    private boolean skipsOnFailure(String clusterAlias) {
        try {
            return skipsOnFailure.test(clusterAlias);
        } catch (NoSuchRemoteClusterException e) {
            // the cluster was removed from the settings while the query ran, and its setting with it
            return false;
        }
    }

    /**
     * The aliases of the clusters the query skips so far.
     */
    Set<String> skippedClusters() {
        return Set.copyOf(skipped.keySet());
    }

    /**
     * Reports the skipped clusters in {@code executionInfo}. Call it once the query phase of every cluster and the fetch ended.
     */
    public void applyTo(EsqlExecutionInfo executionInfo) {
        skipped.forEach((clusterAlias, e) -> executionInfo.swapCluster(clusterAlias, (alias, cluster) -> {
            // no shard of the cluster adds to the result, though its query phase may have succeeded
            return new EsqlExecutionInfo.Cluster.Builder(cluster).setStatus(EsqlExecutionInfo.Cluster.Status.SKIPPED)
                .setTook(executionInfo.queryProfile().total().timeSinceStarted())
                .setTotalShards(0)
                .setSuccessfulShards(0)
                .setSkippedShards(0)
                .setFailedShards(0)
                .addFailures(List.of(new ShardSearchFailure(e)))
                .build();
        }));
    }
}
