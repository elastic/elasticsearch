/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.fetch;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plugin.FailedComputeUsageHeader;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Sends the fetch requests of one {@link org.elasticsearch.xpack.esql.plan.physical.FetchExec} from the coordinator of its
 * query to the nodes that hold the documents, and tells the execution which reader contexts can go, see
 * {@link QueryFetchContexts}.
 * <p>
 * Each request is a child of the query's task, so cancelling the query cancels it. It carries the index expressions the
 * query has for the cluster of its node, with the indices options of its data node requests. Security resolves them to what
 * the user may read now, and the node refuses a shard outside that, so the fetch reads no more than the query could.
 * The drivers that load the documents count as drivers of the query: their counters and profiles go to the query's compute
 * listener, once per request, whether it succeeds or not. Otherwise the query would wait for them forever.
 */
public final class QueryFetchClient {
    /**
     * Sends one fetch request. {@link FetchService#sendFetch} outside of tests.
     */
    @FunctionalInterface
    interface Sender {
        /**
         * @param node   the node to reach, whose cluster decides how
         * @param target the node that {@code node} names
         */
        void send(FetchNode node, DiscoveryNode target, FetchRequest request, Task parentTask, ActionListener<FetchResponse> listener);
    }

    /**
     * What a node answered.
     *
     * @param nodeName     the name of the node, for the profile
     * @param requestNanos from sending the request to receiving its response, without finding the node
     */
    record Fetched(String nodeName, long requestNanos, FetchResponse response) {}

    private final Sender sender;
    private final ThreadContext threadContext;
    private final FetchNodeDirectory nodes;
    private final QueryFetchScope scope;
    private final Map<String, OriginalIndices> indicesByCluster;

    /**
     * @param nodes            finds the nodes of the query
     * @param indicesByCluster the index expressions the user wrote for each cluster, without the alias of the cluster and with
     *                         the indices options of the query
     */
    QueryFetchClient(
        Sender sender,
        ThreadContext threadContext,
        FetchNodeDirectory nodes,
        QueryFetchScope scope,
        Map<String, OriginalIndices> indicesByCluster
    ) {
        if (indicesByCluster.isEmpty() || indicesByCluster.values().stream().anyMatch(indices -> indices.indices().length == 0)) {
            // security would read no expression as every index the user may read
            throw new IllegalArgumentException("a fetch needs the index expressions of its relation");
        }
        this.sender = sender;
        this.threadContext = threadContext;
        this.nodes = nodes;
        this.scope = scope;
        this.indicesByCluster = Map.copyOf(indicesByCluster);
    }

    /**
     * The thread context the responses arrive in, so the fetch operator can merge the response headers of every node.
     */
    ThreadContext threadContext() {
        return threadContext;
    }

    /**
     * Loads {@code attributes} for the documents of {@code shards} from {@code node}. Fails when the node left its cluster,
     * and when the query reads no index of that cluster. The listener runs on another thread, and must take the pages of the
     * response before it returns. The drivers of the request completed by then, so they all count once the fetch operator
     * heard from every request.
     */
    void fetch(
        FetchNode node,
        List<FetchRequest.ShardDocs> shards,
        List<Attribute> attributes,
        List<Alias> computed,
        ActionListener<Fetched> listener
    ) {
        OriginalIndices indices = indicesByCluster.get(node.clusterAlias());
        if (indices == null) {
            listener.onFailure(
                new IllegalStateException(
                    "the query reads no index of the cluster [" + node.clusterAlias() + "] of [" + node.nodeId() + "]"
                )
            );
            return;
        }
        FetchRequest request = new FetchRequest(
            scope.sessionId(),
            node.clusterAlias(),
            indices,
            shards,
            scope.configuration(),
            attributes,
            computed
        );
        // before finding the node, which may take a round trip: a query that is cancelled meanwhile must still wait for these
        ActionListener<DriverCompletionInfo> drivers = scope.completionInfo().get();
        ActionListener<Fetched> countingDrivers = ActionListener.notifyOnce(new ActionListener<>() {
            @Override
            public void onResponse(Fetched fetched) {
                try {
                    // the response carries the peak memory too, the node sends the header in case the response fails to send
                    FailedComputeUsageHeader.take(threadContext);
                    drivers.onResponse(fetched.response().completionInfo());
                } finally {
                    scope.fetchContexts().freedByTheirNode(freedByTheNode(shards));
                    listener.onResponse(fetched);
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    // the failure fails the query through the fetch operator, so the drivers complete with what its header reports
                    drivers.onResponse(FailedComputeUsageHeader.take(threadContext));
                } finally {
                    listener.onFailure(e);
                }
            }
        });
        nodes.find(node, countingDrivers.delegateFailureAndWrap((l, target) -> {
            long sentNanos = System.nanoTime();
            // not a map, which expects a listener that never throws. This one may, and then ignores its second completion.
            ActionListener<FetchResponse> answered = ActionListener.wrap(
                response -> l.onResponse(new Fetched(target.getName(), System.nanoTime() - sentNanos, response)),
                l::onFailure
            );
            sender.send(node, target, request, scope.rootTask(), answered);
        }));
    }

    /**
     * The contexts that the node freed once it answered: those the request read for the last time. A request that
     * answered opened all of its shards. The tracker keeps the contexts of a request that failed, which may never have
     * reached the node, and frees them once the fetch ended.
     */
    private static List<ShardSearchContextId> freedByTheNode(List<FetchRequest.ShardDocs> shards) {
        List<ShardSearchContextId> freed = new ArrayList<>();
        for (FetchRequest.ShardDocs shard : shards) {
            if (shard.freeAfterFetch()) {
                freed.add(shard.contextId());
            }
        }
        return freed;
    }

    /**
     * The remote clusters the query goes on without, because a fetch from them failed.
     */
    FetchFailures failures() {
        return scope.failures();
    }

    /**
     * Whether each request asks its node to free the contexts it reads for the last time.
     */
    boolean freeAfterFetch() {
        return scope.fetchContexts().freeAfterFetch();
    }

    /**
     * The input of the fetch ended, and its rows read only the reader contexts in {@code read}. The others can go.
     */
    void inputEnded(Set<ShardSearchContextId> read) {
        scope.fetchContexts().cutEnded(read);
    }

    /**
     * Nothing fetches anymore, so the reader contexts of the rows can go too.
     */
    void fetchEnded() {
        scope.fetchContexts().close();
    }
}
