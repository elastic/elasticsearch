/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.broadcast.unpromotable.TransportBroadcastUnpromotableAction;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.util.List;

import static org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction.waitForSearchEngine;

/// Asks all the search shards of a shard, including initializing and relocation targets, to prefetch an uploaded merge blob before the
/// merge is published.
public class TransportPrefetchMergeBlobAction extends TransportBroadcastUnpromotableAction<PrefetchMergeBlobRequest, ActionResponse.Empty> {

    private static final Logger logger = LogManager.getLogger(TransportPrefetchMergeBlobAction.class);

    public static final String NAME = "internal:admin/stateless/search/prefetch/merge_blob";
    public static final ActionType<ActionResponse.Empty> TYPE = new ActionType<>(NAME);

    private final IndicesService indicesService;

    @Inject
    public TransportPrefetchMergeBlobAction(
        ClusterService clusterService,
        TransportService transportService,
        ShardStateAction shardStateAction,
        ActionFilters actionFilters,
        IndicesService indicesService
    ) {
        super(
            NAME,
            clusterService,
            transportService,
            shardStateAction,
            actionFilters,
            PrefetchMergeBlobRequest::new,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        this.indicesService = indicesService;
    }

    @Override
    protected void unpromotableShardOperation(Task task, PrefetchMergeBlobRequest request, ActionListener<ActionResponse.Empty> listener) {
        logger.trace("{} received merge blob prefetch request [{}]", request.shardId(), request);
        final ActionListener<Void> loggingListener = ActionListener.wrap(ignored -> {
            logger.trace("{} completed merge blob prefetch request [{}]", request.shardId(), request);
            listener.onResponse(ActionResponse.Empty.INSTANCE);
        }, e -> {
            // todo(merge-blobs): log expected exceptions at DEBUG (e.g. `IndexNotFoundException` and `IndexClosedException`)
            logger.info(() -> request.shardId() + " failed merge blob prefetch request [" + request + "]", e);
            listener.onFailure(e);
        });
        ActionListener.run(loggingListener, l -> {
            final IndexShard shard = indicesService.indexServiceSafe(request.shardId().getIndex()).getShard(request.shardId().id());
            waitForSearchEngine(shard).<Void>andThen(
                (l2, searchEngine) -> searchEngine.onMergeBlobNotification(
                    request.getMergeBlob(),
                    request.getMergeBlobLengthBytes(),
                    request.getTimestampFieldValueRange(),
                    l2
                )
            ).addListener(l);
        });
    }

    @Override
    protected ActionResponse.Empty combineUnpromotableShardResponses(List<ActionResponse.Empty> responses) {
        return ActionResponse.Empty.INSTANCE;
    }

    @Override
    protected ActionResponse.Empty readResponse(StreamInput in) {
        return ActionResponse.Empty.INSTANCE;
    }

    @Override
    protected ActionResponse.Empty emptyResponse() {
        return ActionResponse.Empty.INSTANCE;
    }
}
