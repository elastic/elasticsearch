/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.action;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.broadcast.unpromotable.TransportBroadcastUnpromotableAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineException;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.indices.IndexClosedException;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.stateless.engine.NewCommitNotification;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.engine.SearchEngine;
import org.elasticsearch.xpack.stateless.utils.SearchShardSizeCollector;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

public class TransportNewCommitNotificationAction extends TransportBroadcastUnpromotableAction<
    NewCommitNotificationRequest,
    NewCommitNotificationResponse> {

    private static final Logger logger = LogManager.getLogger(TransportNewCommitNotificationAction.class);
    public static final String NAME = "internal:admin/stateless/search/new/commit";
    public static final ActionType<NewCommitNotificationResponse> TYPE = new ActionType<>(NAME);

    /**
     * Message of the {@link EngineException} thrown when a new-commit notification cannot obtain a live engine for the target search
     * shard. This is not the "shard still recovering" case: {@link org.elasticsearch.index.shard.IndexShard#waitForEngineOrClosedShard}
     * first blocks until the engine is created or the shard is closed, so by the time this is thrown the engine is absent because the
     * shard has closed / is closing (its copy is going away) or is momentarily between engines during an engine reset. It is an
     * expected, benign race with no data impact: a closed copy is replaced by a fresh one that reads the latest commit during
     * recovery, and a live shard keeps receiving later notifications. The constant is shared so the indexing side can recognise it.
     */
    public static final String ENGINE_NOT_STARTED_MESSAGE = "Engine not started.";

    private final IndicesService indicesService;
    private final SearchShardSizeCollector searchShardSizeCollector;

    @Inject
    public TransportNewCommitNotificationAction(
        ClusterService clusterService,
        TransportService transportService,
        ShardStateAction shardStateAction,
        ActionFilters actionFilters,
        IndicesService indicesService,
        SearchShardSizeCollector searchShardSizeCollector
    ) {
        super(
            NAME,
            clusterService,
            transportService,
            shardStateAction,
            actionFilters,
            NewCommitNotificationRequest::new,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        this.indicesService = indicesService;
        this.searchShardSizeCollector = searchShardSizeCollector;
    }

    @Override
    protected void unpromotableShardOperation(
        Task task,
        NewCommitNotificationRequest request,
        ActionListener<NewCommitNotificationResponse> listener
    ) {
        if (logger.isTraceEnabled()) {
            logger.trace("received new commit notification request [{}]", request);
        } else {
            logger.debug(
                "received new commit notification request for shard [{}], term [{}], generation [{}]",
                request.shardId(),
                request.getTerm(),
                request.getGeneration()
            );
        }

        final IndexShard shard = indicesService.indexServiceSafe(request.shardId().getIndex()).getShard(request.shardId().id());

        // Steps 1 and 2: wait for the shard to start up and grab its SearchEngine
        waitForSearchEngine(shard)
            // Step 3: notify the engine of the new commit, and wait for it to finish processing this notification
            .<SearchEngine>andThen((l, searchEngine) -> {
                assert assertRequestNodeIdMatchesParentTaskNodeId(request, task);
                ClusterStateObserver.waitForState(
                    clusterService,
                    clusterService.threadPool().getThreadContext(),
                    new ClusterStateObserver.Listener() {
                        @Override
                        public void onNewClusterState(ClusterState state) {
                            var notification = new NewCommitNotification(
                                request.getCompoundCommit(),
                                request.getBatchedCompoundCommitGeneration(),
                                request.getLatestUploadedBatchedCompoundCommitTermAndGen(),
                                request.getClusterStateVersion(),
                                request.getNodeId()
                            );
                            searchEngine.onCommitNotification(notification, l.map(v -> searchEngine));
                        }

                        @Override
                        public void onClusterServiceClose() {
                            l.onFailure(new NodeClosedException(clusterService.localNode()));
                        }

                        @Override
                        public void onTimeout(TimeValue timeout) {
                            assert false : "Timed out waiting for cluster state";
                            l.onFailure(new ElasticsearchException("Timed out waiting for cluster state"));
                        }
                    },
                    state -> state.version() >= request.getClusterStateVersion()
                        || state.nodes().get(request.getNodeId()) != null
                        || request.isUploaded(),
                    TimeValue.MAX_VALUE,
                    logger
                );
            })

            // Step 4: update the things that need updating, and compute the final response containing the commits that are still in use
            .<NewCommitNotificationResponse>andThen((l, searchEngine) -> {
                shard.updateGlobalCheckpointOnReplica(searchEngine.getLastSyncedGlobalCheckpoint(), "new commit notification");
                // Update shard size tracking once the shard is started; recovering shards skip this and rely on
                // [org.elasticsearch.xpack.stateless.StatelessSearchNodeLifecycleListener#afterIndexShardStarted]
                // to collect the latest size on start.
                if (shard.state() == IndexShardState.STARTED) {
                    searchShardSizeCollector.collectShardSize(shard.shardId());
                }
                final Set<PrimaryTermAndGeneration> acquiredPrimaryTermAndGenerations = searchEngine.getAcquiredPrimaryTermAndGenerations();
                if (logger.isDebugEnabled()) {
                    logger.debug(
                        "{} responding to new commit notification [bcc={}, cc={}] with BCCs in use {} ({})",
                        request.shardId(),
                        request.getBatchedCompoundCommitGeneration(),
                        request.getCompoundCommit().primaryTermAndGeneration(),
                        new TreeSet<>(acquiredPrimaryTermAndGenerations),
                        searchEngine.describeAcquiredPrimaryTermAndGenerations()
                    );
                }
                l.onResponse(new NewCommitNotificationResponse(acquiredPrimaryTermAndGenerations));
            })

            // Step 5: send the response back to the primary
            .addListener(listener);
    }

    /// Completes with the shard's [SearchEngine] once the shard has opened its engine, or an exception if the index is closed or the
    /// engine is absent.
    ///
    /// N.b. when early engine open during offline warming is disabled, the listener is only completed after the shard finishes recovery
    /// (including offline warming, which can take more than 10 minutes).
    static SubscribableListener<SearchEngine> waitForSearchEngine(IndexShard shard) {
        // Step 1: wait to ensure the shard is no longer in the process of starting up: when this step completes the shard either now
        // has an engine, or it closed without ever creating an engine.
        return SubscribableListener.newForked(shard::waitForEngineOrClosedShard)
            // Step 2: grab the shard's SearchEngine engine, failing if the engine is absent or closed instead
            .andThenApply(ignored -> {
                if (shard.indexSettings().getIndexMetadata().getState() == IndexMetadata.State.CLOSE) {
                    throw new IndexClosedException(shard.shardId().getIndex());
                }

                final Engine engineOrNull = shard.getEngineOrNull();
                if (engineOrNull == null) {
                    throw new EngineException(shard.shardId(), ENGINE_NOT_STARTED_MESSAGE);
                }

                if (engineOrNull instanceof SearchEngine searchEngine) {
                    return searchEngine;
                } else {
                    final var exception = new ElasticsearchException("expecting SearchEngine but got " + engineOrNull);
                    logger.error("unexpected", exception);
                    assert false : exception;
                    throw exception;
                }
            });
    }

    @Override
    protected NewCommitNotificationResponse combineUnpromotableShardResponses(
        List<NewCommitNotificationResponse> newCommitNotificationResponses
    ) {
        return NewCommitNotificationResponse.combine(newCommitNotificationResponses);
    }

    @Override
    protected NewCommitNotificationResponse readResponse(StreamInput in) throws IOException {
        return new NewCommitNotificationResponse(in);
    }

    @Override
    protected NewCommitNotificationResponse emptyResponse() {
        return NewCommitNotificationResponse.EMPTY;
    }

    private static boolean assertRequestNodeIdMatchesParentTaskNodeId(NewCommitNotificationRequest request, Task task) {
        assert task.getParentTaskId() != null : task;
        assert request.getNodeId() == null || task.getParentTaskId().getNodeId().equals(request.getNodeId())
            : "request's node id [" + request.getNodeId() + "] does not match parent task's node id [" + task.getParentTaskId() + ']';
        return true;
    }
}
