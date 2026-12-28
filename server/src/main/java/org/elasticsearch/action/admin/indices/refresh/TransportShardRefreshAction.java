/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.indices.refresh;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.replication.BasicReplicationRequest;
import org.elasticsearch.action.support.replication.BroadcastRequestSplitHelper;
import org.elasticsearch.action.support.replication.ReplicationResponse;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.Executor;

public class TransportShardRefreshAction extends TransportReplicationAction<
    BasicReplicationRequest,
    ShardRefreshReplicaRequest,
    ReplicationResponse> {

    private static final Logger logger = LogManager.getLogger(TransportShardRefreshAction.class);

    public static final String NAME = RefreshAction.NAME + "[s]";
    public static final ActionType<ReplicationResponse> TYPE = new ActionType<>(NAME);
    public static final String SOURCE_API = "api";

    private final Executor refreshExecutor;
    private final ProjectResolver projectResolver;

    @Inject
    public TransportShardRefreshAction(
        Settings settings,
        TransportService transportService,
        ClusterService clusterService,
        IndicesService indicesService,
        ThreadPool threadPool,
        ShardStateAction shardStateAction,
        ActionFilters actionFilters,
        ProjectResolver projectResolver
    ) {
        super(
            settings,
            NAME,
            transportService,
            clusterService,
            indicesService,
            threadPool,
            shardStateAction,
            actionFilters,
            BasicReplicationRequest::new,
            ShardRefreshReplicaRequest::new,
            threadPool.executor(ThreadPool.Names.REFRESH),
            SyncGlobalCheckpointAfterOperation.DoNotSync,
            PrimaryActionExecution.RejectOnOverload,
            ReplicaActionExecution.SubjectToCircuitBreaker
        );
        this.projectResolver = projectResolver;
        // registers the unpromotable version of shard refresh action
        new TransportUnpromotableShardRefreshAction(
            clusterService,
            transportService,
            shardStateAction,
            actionFilters,
            indicesService,
            threadPool
        );
        this.refreshExecutor = transportService.getThreadPool().executor(ThreadPool.Names.REFRESH);
    }

    @Override
    protected ReplicationResponse newResponseInstance(StreamInput in) throws IOException {
        return new ReplicationResponse(in);
    }

    @Override
    protected void shardOperationOnPrimary(
        BasicReplicationRequest shardRequest,
        IndexShard primary,
        ActionListener<PrimaryResult<ShardRefreshReplicaRequest, ReplicationResponse>> listener
    ) {
        primary.externalRefresh(SOURCE_API, listener.safeMap(refreshResult -> {
            ShardRefreshReplicaRequest replicaRequest = new ShardRefreshReplicaRequest(shardRequest.shardId(), refreshResult);
            replicaRequest.setParentTask(shardRequest.getParentTask());
            logger.trace("{} refresh request executed on primary", primary.shardId());
            final var unpromotableRequest = new UnpromotableShardRefreshRequest(
                // built while we hold the primary permit because `getReplicationGroup` requires primary mode
                primary.getReplicationGroup().getRoutingTable(),
                refreshResult.primaryTerm(),
                refreshResult.generation(),
                false
            );
            return new UnpromotableRefreshPrimaryResult(replicaRequest, new ReplicationResponse(), unpromotableRequest);
        }));
    }

    /**
     * We are here because there was mismatch between the SplitShardCountSummary in the request
     * and that on the primary shard node. In other words, the primary shard has moved ahead due to a split reshard
     * operation after the request was created by the coordinator.
     * We can assume that the request is exactly 1 reshard split behind the current state of the primary shard.
     * This is because requests that are more than 1 reshard operation behind are rejected in
     * {@link org.elasticsearch.action.support.replication.ReplicationSplitHelper
     * #needsSplitCoordination(org.apache.logging.log4j.Logger, ReplicationRequest, IndexMetadata)}
     */
    @Override
    protected Map<ShardId, BasicReplicationRequest> splitRequestOnPrimary(BasicReplicationRequest request, ProjectMetadata project) {
        return BroadcastRequestSplitHelper.splitRequest(
            request,
            project,
            (targetShard, shardCountSummary) -> new BasicReplicationRequest(targetShard, shardCountSummary)
        );
    }

    @Override
    protected Tuple<ReplicationResponse, Exception> combineSplitResponses(
        BasicReplicationRequest originalRequest,
        Map<ShardId, BasicReplicationRequest> splitRequests,
        Map<ShardId, Tuple<ReplicationResponse, Exception>> responses
    ) {
        return BroadcastRequestSplitHelper.combineSplitResponses(originalRequest, splitRequests, responses);
    }

    @Override
    protected void shardOperationOnReplica(ShardRefreshReplicaRequest request, IndexShard replica, ActionListener<ReplicaResult> listener) {
        replica.externalRefresh(SOURCE_API, listener.safeMap(refreshResult -> {
            logger.trace("{} refresh request executed on replica", replica.shardId());
            return new ReplicaResult();
        }));
    }

    // refreshes the search shards after the primary permit is released, so that waiting for them does not hold up a primary relocation
    private class UnpromotableRefreshPrimaryResult extends PrimaryResult<ShardRefreshReplicaRequest, ReplicationResponse> {
        private final UnpromotableShardRefreshRequest unpromotableRequest;

        UnpromotableRefreshPrimaryResult(
            ShardRefreshReplicaRequest replicaRequest,
            ReplicationResponse response,
            UnpromotableShardRefreshRequest unpromotableRequest
        ) {
            super(replicaRequest, response);
            this.unpromotableRequest = unpromotableRequest;
        }

        @Override
        public void runAfterPrimaryPermitReleased(ActionListener<Void> listener) {
            transportService.sendRequest(
                transportService.getLocalNode(),
                TransportUnpromotableShardRefreshAction.NAME,
                unpromotableRequest,
                new ActionListenerResponseHandler<>(ActionListener.wrap(r -> listener.onResponse(null), e -> {
                    addShardFailure(e);
                    listener.onResponse(null);
                }), in -> ActionResponse.Empty.INSTANCE, refreshExecutor)
            );
        }

        // report the failed search shard as one more failed copy in the shard info, which `ReplicationOperation` has already set
        private void addShardFailure(Exception e) {
            final var shardInfo = replicationResponse.getShardInfo();
            final var failures = Arrays.copyOf(shardInfo.getFailures(), shardInfo.getFailures().length + 1);
            failures[failures.length - 1] = new ReplicationResponse.ShardInfo.Failure(
                unpromotableRequest.shardId(),
                null,
                e,
                ExceptionsHelper.status(e),
                false
            );
            replicationResponse.setShardInfo(
                ReplicationResponse.ShardInfo.of(shardInfo.getTotal() + 1, shardInfo.getSuccessful(), failures)
            );
        }
    }
}
