/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.RefCountingRunnable;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Renews the readers of a point in time without searching it. Each node gets one request for its readers. A reader that can't
 * be renewed doesn't fail the request, it's left out of {@link RenewPointInTimeResponse#renewed()}.
 */
public class TransportRenewPointInTimeAction extends TransportAction<RenewPointInTimeRequest, RenewPointInTimeResponse> {

    private static final Logger logger = LogManager.getLogger(TransportRenewPointInTimeAction.class);

    public static final ActionType<RenewPointInTimeResponse> TYPE = new ActionType<>("indices:data/read/renew_point_in_time");

    private final ClusterService clusterService;
    private final SearchTransportService searchTransportService;
    private final NamedWriteableRegistry namedWriteableRegistry;

    @Inject
    public TransportRenewPointInTimeAction(
        TransportService transportService,
        ClusterService clusterService,
        ActionFilters actionFilters,
        SearchTransportService searchTransportService,
        NamedWriteableRegistry namedWriteableRegistry
    ) {
        super(TYPE.name(), actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.clusterService = clusterService;
        this.searchTransportService = searchTransportService;
        this.namedWriteableRegistry = namedWriteableRegistry;
    }

    @Override
    protected void doExecute(Task task, RenewPointInTimeRequest request, ActionListener<RenewPointInTimeResponse> listener) {
        int total = 0;
        // the readers of each node, by cluster alias, which is empty for the local cluster
        final Map<String, Map<String, Map<ShardId, ShardSearchContextId>>> clusters = new HashMap<>();
        for (var shard : SearchContextId.decode(namedWriteableRegistry, request.id()).shards().entrySet()) {
            SearchContextIdForNode reader = shard.getValue();
            if (reader.getNode() == null) {
                // the shard was missing when the point in time opened
                continue;
            }
            total++;
            clusters.computeIfAbsent(Objects.requireNonNullElse(reader.getClusterAlias(), ""), c -> new HashMap<>())
                .computeIfAbsent(reader.getNode(), n -> new HashMap<>())
                .put(shard.getKey(), reader.getSearchContextId());
        }
        final int totalReaders = total;
        final AtomicInteger renewed = new AtomicInteger();
        final DiscoveryNodes localNodes = clusterService.state().nodes();
        try (var refs = new RefCountingRunnable(() -> listener.onResponse(new RenewPointInTimeResponse(totalReaders, renewed.get())))) {
            clusters.forEach((cluster, readers) -> {
                if (cluster.isEmpty()) {
                    renew(task, null, localNodes::get, readers, request.keepAlive(), renewed, refs);
                } else {
                    // one lookup per cluster, because a lookup fails if any of its clusters is unreachable
                    final ActionListener<Void> ref = refs.acquireListener();
                    ActionListener.run(ref.<BiFunction<String, String, DiscoveryNode>>delegateFailureAndWrap((l, nodes) -> {
                        renew(task, cluster, node -> nodes.apply(cluster, node), readers, request.keepAlive(), renewed, refs);
                        l.onResponse(null);
                    }).delegateResponse((l, e) -> {
                        logger.debug(() -> Strings.format("failed to look up the nodes of cluster [%s]", cluster), e);
                        l.onFailure(e);
                    }), l -> searchTransportService.getRemoteClusterService().collectNodes(Set.of(cluster), l));
                }
            });
        }
    }

    private void renew(
        Task task,
        @Nullable String cluster,
        Function<String, DiscoveryNode> nodes,
        Map<String, Map<ShardId, ShardSearchContextId>> readersByNode,
        TimeValue keepAlive,
        AtomicInteger renewed,
        RefCountingRunnable refs
    ) {
        readersByNode.forEach((nodeId, readers) -> {
            final DiscoveryNode node = nodes.apply(nodeId);
            if (node == null) {
                // the node left, and its readers with it
                return;
            }
            ActionListener.run(refs.acquireListener().<Integer>map(count -> {
                renewed.addAndGet(count);
                return null;
            }).delegateResponse((l, e) -> {
                // including a node that doesn't have this action yet
                logger.debug(() -> Strings.format("failed to renew [%d] readers on node [%s]", readers.size(), nodeId), e);
                l.onFailure(e);
            }),
                l -> searchTransportService.sendRenewContexts(
                    searchTransportService.getConnection(cluster, node),
                    readers,
                    keepAlive,
                    task,
                    l
                )
            );
        });
    }
}
