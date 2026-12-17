/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.support.single.shard;

import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.RetryableSplitAwareRequest;
import org.elasticsearch.action.SplitAwareRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.ReshardingActionHelper;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.action.support.replication.StaleRequestException;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.ShardIterator;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardsIterator;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.snapshots.RestoreService;
import org.elasticsearch.snapshots.ShardRestoringException;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.concurrent.Executor;

import static org.elasticsearch.action.support.TransportActions.isShardNotAvailableException;
import static org.elasticsearch.core.Strings.format;

/**
 * A base class for operations that need to perform a read operation on a single shard copy. If the operation fails,
 * the read operation can be performed on other shard copies. Concrete implementations can provide their own list
 * of candidate shards to try the read operation on.
 */
public abstract class TransportSingleShardAction<Request extends SingleShardRequest<Request>, Response extends ActionResponse> extends
    TransportAction<Request, Response> {

    protected final ThreadPool threadPool;
    protected final ClusterService clusterService;
    protected final TransportService transportService;
    protected final ProjectResolver projectResolver;
    protected final IndexNameExpressionResolver indexNameExpressionResolver;

    private final String transportShardAction;
    private final Executor executor;

    @SuppressWarnings("this-escape")
    protected TransportSingleShardAction(
        String actionName,
        ThreadPool threadPool,
        ClusterService clusterService,
        TransportService transportService,
        ActionFilters actionFilters,
        ProjectResolver projectResolver,
        IndexNameExpressionResolver indexNameExpressionResolver,
        Writeable.Reader<Request> request,
        Executor executor
    ) {
        // TODO: consider passing the executor, remove it from doExecute and let InboundHandler/TransportAction handle concurrency.
        super(actionName, actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.threadPool = threadPool;
        this.clusterService = clusterService;
        this.transportService = transportService;
        this.projectResolver = projectResolver;
        this.indexNameExpressionResolver = indexNameExpressionResolver;

        this.transportShardAction = actionName + "[s]";
        this.executor = executor;

        if (isSubAction() == false) {
            transportService.registerRequestHandler(actionName, EsExecutors.DIRECT_EXECUTOR_SERVICE, request, new TransportHandler());
        }
        transportService.registerRequestHandler(
            transportShardAction,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            request,
            new ShardTransportHandler()
        );
    }

    /**
     * Tells whether the action is a main one or a subaction. Used to decide whether we need to register
     * the main transport handler. In fact if the action is a subaction, its execute method
     * will be called locally to its parent action.
     */
    protected boolean isSubAction() {
        return false;
    }

    @Override
    protected void doExecute(Task task, Request request, ActionListener<Response> listener) {
        new AsyncSingleAction(request, listener).start();
    }

    protected abstract Response shardOperation(Request request, ShardId shardId) throws IOException;

    protected void asyncShardOperation(Request request, ShardId shardId, ActionListener<Response> listener) throws IOException {
        getExecutor(shardId).execute(ActionRunnable.supplyAndDecRef(listener, () -> shardOperation(request, shardId)));
    }

    protected void asyncShardOperation(Task task, Request request, ShardId shardId, ActionListener<Response> listener) throws IOException {
        asyncShardOperation(request, shardId, listener);
    }

    protected abstract Writeable.Reader<Response> getResponseReader();

    protected abstract boolean resolveIndex(Request request);

    protected static ClusterBlockException checkGlobalBlock(ProjectState state) {
        return state.blocks().globalBlockedException(state.projectId(), ClusterBlockLevel.READ);
    }

    protected ClusterBlockException checkRequestBlock(ProjectState state, InternalRequest request) {
        return state.blocks().indexBlockedException(projectResolver.getProjectId(), ClusterBlockLevel.READ, request.concreteIndex());
    }

    protected void resolveRequest(ProjectState state, InternalRequest request) {

    }

    protected ProjectState getProjectState() {
        return projectResolver.getProjectState(clusterService.state());
    }

    /**
     * Returns the candidate shards to execute the operation on or <code>null</code> the execute
     * the operation locally (the node that received the request)
     */
    @Nullable
    protected abstract ShardsIterator shards(ProjectState state, InternalRequest request);

    class AsyncSingleAction {

        private final ActionListener<Response> listener;
        private final ShardsIterator shardIt;
        private final InternalRequest internalRequest;
        private final DiscoveryNodes nodes;
        private final ProjectState projectState;
        private volatile Exception lastFailure;

        private AsyncSingleAction(Request request, ActionListener<Response> listener) {
            this.listener = listener;

            final ProjectState project = getProjectState();
            if (logger.isTraceEnabled()) {
                logger.trace(
                    "executing [{}] in [{}] based on cluster state version [{}]",
                    request,
                    project.projectId(),
                    project.cluster().version()
                );
            }
            nodes = project.cluster().nodes();
            projectState = project;
            ClusterBlockException blockException = checkGlobalBlock(project);
            if (blockException != null) {
                throw blockException;
            }

            String concreteSingleIndex;
            if (resolveIndex(request)) {
                concreteSingleIndex = indexNameExpressionResolver.concreteSingleIndex(project.metadata(), request).getName();
            } else {
                concreteSingleIndex = request.index();
            }
            this.internalRequest = new InternalRequest(request, concreteSingleIndex);
            resolveRequest(project, internalRequest);

            blockException = checkRequestBlock(project, internalRequest);
            if (blockException != null) {
                throw blockException;
            }

            this.shardIt = shards(project, internalRequest);
            if (request instanceof RetryableSplitAwareRequest splitAwareRequest) {
                splitAwareRequest.setSplitShardCountSummary(project.metadata(), concreteSingleIndex);
            }
        }

        public void start() {
            if (shardIt == null) {
                // just execute it on the local node
                final Writeable.Reader<Response> reader = getResponseReader();
                transportService.sendRequest(
                    clusterService.localNode(),
                    transportShardAction,
                    internalRequest.request(),
                    new ActionListenerResponseHandler<>(listener, reader, executor)
                );
            } else {
                perform(null);
            }
        }

        private void onFailure(ShardRouting shardRouting, Exception e) {
            if (e != null) {
                logger.trace(() -> format("%s: failed to execute [%s]", shardRouting, internalRequest.request()), e);
            }
            perform(e);
        }

        /**
         * The failure to report when no copy could serve the request: a {@link ShardRestoringException} if the shard is being restored by
         * a restore that asked for its shards to be reported, otherwise the usual {@link NoShardAvailableActionException}.
         */
        private Exception noShardAvailableFailure(@Nullable Exception cause) {
            final ShardRestoringException restoring = restoringShardFailure();
            if (restoring != null) {
                return restoring;
            }
            return new NoShardAvailableActionException(
                null,
                LoggerMessageFormat.format("No shard available for [{}]", internalRequest.request()),
                cause
            );
        }

        /**
         * Returns a {@link ShardRestoringException} if the shard this request is for is being restored by a restore that asked for its
         * shards to be reported, or {@code null} otherwise, in which case the caller reports the usual
         * {@link NoShardAvailableActionException}.
         *
         * <p>The iterator can have no copies at all while the primary restores (in stateless a search copy is not assigned until the
         * primary is active), so the shard is taken from the iterator itself rather than from one of its copies. An index-level iterator
         * is for any shard of the index, so the index is checked instead. A shard iterator without a shard id is the one some actions
         * return when a {@code _shards} preference leaves out the shard that the request routes to: the preference rather than the restore
         * is what stops that request, so it is not reported.
         */
        @Nullable
        private ShardRestoringException restoringShardFailure() {
            final ClusterState state = projectState.cluster();
            if (shardIt instanceof ShardIterator shardIterator) {
                final ShardId shardId = shardIterator.shardId();
                return shardId == null ? null : RestoreService.reportableRestoreException(projectState.projectId(), shardId, state);
            }
            final IndexMetadata index = projectState.metadata().index(internalRequest.concreteIndex());
            return index == null ? null : RestoreService.reportableRestoreException(projectState.projectId(), index.getIndex(), state);
        }

        private void perform(@Nullable final Exception currentFailure) {
            Exception lastFailure = this.lastFailure;
            if (lastFailure == null || TransportActions.isReadOverrideException(currentFailure)) {
                lastFailure = currentFailure;
                this.lastFailure = currentFailure;
            }
            if (ExceptionsHelper.unwrapCause(currentFailure) instanceof StaleRequestException staleRequestException) {
                waitForRoutingUpdateAndRestart(staleRequestException);
                return;
            }
            final ShardRouting shardRouting = shardIt.nextOrNull();
            if (shardRouting == null) {
                Exception failure = lastFailure;
                if (failure == null || isShardNotAvailableException(failure)) {
                    failure = noShardAvailableFailure(failure);
                } else {
                    logger.debug(() -> format("%s: failed to execute [%s]", null, internalRequest.request()), failure);
                }
                listener.onFailure(failure);
                return;
            }
            DiscoveryNode node = nodes.get(shardRouting.currentNodeId());
            if (node == null) {
                onFailure(shardRouting, new NoShardAvailableActionException(shardRouting.shardId()));
            } else {
                internalRequest.request().internalShardId = shardRouting.shardId();
                if (logger.isTraceEnabled()) {
                    logger.trace(
                        "sending request [{}] to shard [{}] on node [{}]",
                        internalRequest.request(),
                        internalRequest.request().internalShardId,
                        node
                    );
                }
                final Writeable.Reader<Response> reader = getResponseReader();
                transportService.sendRequest(
                    node,
                    transportShardAction,
                    internalRequest.request(),
                    new ActionListenerResponseHandler<>(listener, reader, executor) {
                        @Override
                        public void handleException(TransportException exp) {
                            onFailure(shardRouting, exp);
                        }
                    }
                );
            }
        }

        // Called when a request has failed with a StaleRequestException
        // This indicates that request routing has changed since we resolved the shard,
        // e.g., due to a resharding operation.
        // Waits for the routing table to refresh, then restarts the request from the top
        private void waitForRoutingUpdateAndRestart(StaleRequestException staleRequestException) {
            if (internalRequest.request() instanceof RetryableSplitAwareRequest retryableSplitAwareRequest) {
                final var staleSummary = retryableSplitAwareRequest.getSplitShardCountSummary();
                logger.debug("retrying request due to stale route: {}", internalRequest.request());
                // TransportGetAction.getFromTranslog has a similar pattern for handling failures.
                // These observers could add up though -- it might be nice to try to share them across requests.
                ClusterStateObserver.waitForState(clusterService, threadPool.getThreadContext(), new ClusterStateObserver.Listener() {
                    @Override
                    public void onNewClusterState(ClusterState state) {
                        new AsyncSingleAction(internalRequest.request(), listener).start();
                    }

                    @Override
                    public void onClusterServiceClose() {
                        listener.onFailure(new NodeClosedException(clusterService.localNode()));
                    }

                    @Override
                    public void onTimeout(TimeValue timeout) {
                        listener.onFailure(
                            new ElasticsearchTimeoutException("gave up waiting for routing to refresh", staleRequestException)
                        );
                    }
                }, (state) -> {
                    // this is a predicate with a side effect, apologies!
                    // it's because the summary calculation is the responsibility of the request
                    // implementation, and we don't currently have a non-mutating calculator
                    retryableSplitAwareRequest.setSplitShardCountSummary(
                        projectResolver.getProjectState(state).metadata(),
                        internalRequest.concreteIndex()
                    );
                    return retryableSplitAwareRequest.getSplitShardCountSummary().equals(staleSummary) == false;
                }, ReshardingActionHelper.ROUTE_REFRESH_TIMEOUT.get(clusterService.getSettings()), logger);
            } else {
                // SplitAwareRequest marks requests that intentionally opted out of retries.
                // So we bubble the stale request exception up to be retried on a higher level.
                assert internalRequest.request() instanceof SplitAwareRequest
                    : "refreshRouting called without a SplitAwareRequest: " + internalRequest.request();
                listener.onFailure(staleRequestException);
            }
        }
    }

    private class TransportHandler implements TransportRequestHandler<Request> {

        @Override
        public void messageReceived(Request request, final TransportChannel channel, Task task) throws Exception {
            // if we have a local operation, execute it on a thread since we don't spawn
            executeDirect(task, request, new ChannelActionListener<>(channel));
        }
    }

    private class ShardTransportHandler implements TransportRequestHandler<Request> {

        @Override
        public void messageReceived(final Request request, final TransportChannel channel, Task task) throws Exception {
            if (logger.isTraceEnabled()) {
                logger.trace("executing [{}] on shard [{}]", request, request.internalShardId);
            }
            asyncShardOperation(task, request, request.internalShardId, new ChannelActionListener<>(channel));
        }
    }

    /**
     * Internal request class that gets built on each node. Holds the original request plus additional info.
     */
    protected class InternalRequest {
        final Request request;
        final String concreteIndex;

        InternalRequest(Request request, String concreteIndex) {
            this.request = request;
            this.concreteIndex = concreteIndex;
        }

        public Request request() {
            return request;
        }

        public String concreteIndex() {
            return concreteIndex;
        }
    }

    protected Executor getExecutor(ShardId shardId) {
        return executor;
    }
}
