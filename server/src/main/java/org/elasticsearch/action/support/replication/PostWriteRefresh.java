/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.support.replication;

import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.admin.indices.refresh.TransportUnpromotableShardRefreshAction;
import org.elasticsearch.action.admin.indices.refresh.UnpromotableShardRefreshRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;

import java.util.concurrent.Executor;

public class PostWriteRefresh {

    public static final String POST_WRITE_REFRESH_ORIGIN = "post_write_refresh";
    public static final String FORCED_REFRESH_AFTER_INDEX = "refresh_flag_index";
    private final TransportService transportService;
    private final Executor refreshExecutor;

    public PostWriteRefresh(final TransportService transportService) {
        this.transportService = transportService;
        this.refreshExecutor = transportService.getThreadPool().executor(ThreadPool.Names.REFRESH);
    }

    // `forced` on whether the write caused a refresh, and `unpromotableRequest` is not null for a `refresh=true` write that contains
    // the request to sent to the search shards
    record RefreshShardResult(boolean forced, @Nullable UnpromotableShardRefreshRequest unpromotableRequest) {}

    public void refreshShard(
        WriteRequest.RefreshPolicy policy,
        IndexShard indexShard,
        @Nullable Translog.Location location,
        ActionListener<RefreshShardResult> listener,
        @Nullable TimeValue postWriteRefreshTimeout
    ) {
        switch (policy) {
            case NONE -> listener.onResponse(new RefreshShardResult(false, null));
            case WAIT_UNTIL -> {
                final ActionListener<Boolean> forcedListener = listener.map(forced -> new RefreshShardResult(forced, null));
                waitUntil(indexShard, location, new ActionListener<>() {
                    @Override
                    public void onResponse(Boolean forced) {
                        if (location != null && indexShard.routingEntry().isSearchable() == false) {
                            refreshUnpromotables(indexShard, location, forcedListener, forced, postWriteRefreshTimeout);
                        } else {
                            forcedListener.onResponse(forced);
                        }
                    }

                    @Override
                    public void onFailure(Exception e) {
                        forcedListener.onFailure(e);
                    }
                });
            }
            case IMMEDIATE -> immediate(indexShard, listener.map(refreshResult -> {
                if (indexShard.getReplicationGroup().getRoutingTable().unpromotableShards().size() > 0) {
                    // built while we hold the primary permit because `getReplicationGroup` requires primary mode
                    return new RefreshShardResult(
                        true,
                        new UnpromotableShardRefreshRequest(
                            indexShard.getReplicationGroup().getRoutingTable(),
                            refreshResult.primaryTerm(),
                            refreshResult.generation(),
                            true,
                            postWriteRefreshTimeout
                        )
                    );
                } else {
                    return new RefreshShardResult(true, null);
                }
            }));
            default -> throw new IllegalArgumentException("unknown refresh policy: " + policy);
        }
    }

    public static void refreshReplicaShard(
        WriteRequest.RefreshPolicy policy,
        IndexShard indexShard,
        @Nullable Translog.Location location,
        ActionListener<Boolean> listener
    ) {
        switch (policy) {
            case NONE -> listener.onResponse(false);
            case WAIT_UNTIL -> waitUntil(indexShard, location, listener);
            case IMMEDIATE -> immediate(indexShard, listener.map(r -> true));
            default -> throw new IllegalArgumentException("unknown refresh policy: " + policy);
        }
    }

    private static void immediate(IndexShard indexShard, ActionListener<Engine.RefreshResult> listener) {
        indexShard.externalRefresh(FORCED_REFRESH_AFTER_INDEX, listener);
    }

    private static void waitUntil(IndexShard indexShard, Translog.Location location, ActionListener<Boolean> listener) {
        if (location != null) {
            indexShard.addRefreshListener(location, listener::onResponse);
        } else {
            listener.onResponse(false);
        }
    }

    private void refreshUnpromotables(
        IndexShard indexShard,
        Translog.Location location,
        ActionListener<Boolean> listener,
        boolean forced,
        @Nullable TimeValue postWriteRefreshTimeout
    ) {
        Engine engineOrNull = indexShard.getEngineOrNull();
        if (engineOrNull == null) {
            listener.onFailure(new AlreadyClosedException("Engine closed during refresh."));
            return;
        }

        engineOrNull.addFlushListener(location, listener.delegateFailureAndWrap((l, generation) -> {
            try (
                ThreadContext.StoredContext ignore = transportService.getThreadPool()
                    .getThreadContext()
                    .stashWithOrigin(POST_WRITE_REFRESH_ORIGIN)
            ) {
                sendUnpromotableRequests(
                    new UnpromotableShardRefreshRequest(
                        indexShard.getReplicationGroup().getRoutingTable(),
                        indexShard.getOperationPrimaryTerm(),
                        generation,
                        true,
                        postWriteRefreshTimeout
                    ),
                    l.map(ignored -> forced)
                );
            }
        }));
    }

    void sendUnpromotableRequests(UnpromotableShardRefreshRequest request, ActionListener<Void> listener) {
        transportService.sendRequest(
            transportService.getLocalNode(),
            TransportUnpromotableShardRefreshAction.NAME,
            request,
            TransportRequestOptions.EMPTY,
            new ActionListenerResponseHandler<>(
                ActionListener.addTimeout(
                    request.getTimeout(),
                    transportService.getThreadPool(),
                    refreshExecutor,
                    listener.safeMap(r -> null)
                ),
                in -> ActionResponse.Empty.INSTANCE,
                refreshExecutor
            )
        );
    }

}
