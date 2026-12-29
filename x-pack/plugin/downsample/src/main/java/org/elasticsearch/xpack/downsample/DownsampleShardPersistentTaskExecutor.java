/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.downsample;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.persistent.AllocatedPersistentTask;
import org.elasticsearch.persistent.PersistentTaskState;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.persistent.PersistentTasksExecutor;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.downsample.DownsampleShardIndexerStatus;
import org.elasticsearch.xpack.core.downsample.DownsampleShardPersistentTaskState;
import org.elasticsearch.xpack.core.downsample.DownsampleShardTask;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;

public class DownsampleShardPersistentTaskExecutor extends PersistentTasksExecutor<DownsampleShardTaskParams> {
    private static final Logger LOGGER = LogManager.getLogger(DownsampleShardPersistentTaskExecutor.class);
    private final Client client;

    public DownsampleShardPersistentTaskExecutor(final Client client, final String taskName, final Executor executor) {
        super(taskName, executor);
        this.client = Objects.requireNonNull(client);
    }

    @Override
    public boolean automaticReassignmentOnShutdown() {
        return false;
    }

    @Override
    protected void nodeOperation(
        final AllocatedPersistentTask task,
        final DownsampleShardTaskParams params,
        final PersistentTaskState state
    ) {
        // We used to search the target index here to determine the lastDownsampleTsid in order to resume. However,
        // this was not a guaranteed safe point, and we reverted it https://github.com/elastic/elasticsearch/pull/164605
        // We opened https://github.com/elastic/elasticsearch/issues/164609 to investigate how to reinstate it.
        delegate(task, params, null);
    }

    @Override
    protected AllocatedPersistentTask createTask(
        long id,
        final String type,
        final String action,
        final TaskId parentTaskId,
        final PersistentTasksCustomMetadata.PersistentTask<DownsampleShardTaskParams> taskInProgress,
        final Map<String, String> headers
    ) {
        final DownsampleShardTaskParams params = taskInProgress.getParams();
        return new DownsampleShardTask(
            id,
            type,
            action,
            parentTaskId,
            params.downsampleIndex(),
            params.indexStartTimeMillis(),
            params.indexEndTimeMillis(),
            params.downsampleConfig(),
            headers,
            params.shardId()
        );
    }

    @Override
    public void validate(DownsampleShardTaskParams params, ClusterState clusterState, @Nullable ProjectId projectId) {
        // This is just a pre-check, but doesn't prevent from avoiding from aborting the task when source index disappeared
        // after initial creation of the persistent task.
        var indexShardRouting = findShardRoutingTable(params.shardId(), clusterState);
        if (indexShardRouting == null) {
            throw new ShardNotFoundException(params.shardId());
        }
    }

    @Override
    protected PersistentTasksCustomMetadata.Assignment doGetAssignment(
        final DownsampleShardTaskParams params,
        final Collection<DiscoveryNode> candidateNodes,
        final ClusterState clusterState,
        @Nullable final ProjectId projectId
    ) {
        if (candidateNodes.isEmpty()) {
            return NO_NODE_FOUND;
        }
        // NOTE: downsampling works by running a task per each shard of the source index.
        // Here we make sure we assign the task to the actual node holding the shard identified by
        // the downsampling task shard id.
        final ShardId shardId = params.shardId();

        // If during re-assignment the source index was deleted, then we need to break out.
        // Returning NO_NODE_FOUND just keeps the persistent task until the source index appears again (which would never happen)
        // So let's return a node and then in the node operation we would just fail and stop this persistent task
        var indexShardRouting = findShardRoutingTable(shardId, clusterState);
        if (indexShardRouting == null) {
            var node = selectLeastLoadedNode(clusterState, candidateNodes, DiscoveryNode::canContainData);
            return new PersistentTasksCustomMetadata.Assignment(
                node.getId(),
                PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                "a node to fail and stop this persistent task"
            );
        }

        // We find the nodes that hold the eligible shards.
        Set<String> shardNodes = indexShardRouting.activeShards()
            .stream()
            .filter(this::isEligible)
            .map(ShardRouting::currentNodeId)
            .collect(Collectors.toSet());
        if (shardNodes.isEmpty()) {
            return NO_NODE_FOUND;
        }
        // Considering the downsampling task is a long-running operation,
        // we try to distribute it among the available nodes as much as possible
        DiscoveryNode selectedNode = selectLeastLoadedNode(
            clusterState,
            candidateNodes,
            candidate -> shardNodes.contains(candidate.getId())
        );
        return selectedNode == null
            ? NO_NODE_FOUND
            : new PersistentTasksCustomMetadata.Assignment(
                selectedNode.getId(),
                PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                "downsampling using node holding shard [" + shardId + "]"
            );
    }

    /**
     * Only shards that can be searched can be used as the source of a downsampling task.
     */
    private boolean isEligible(ShardRouting shardRouting) {
        return shardRouting.started() && shardRouting.isSearchable();
    }

    @Override
    public Executor getExecutor() {
        // The delegate action forks to the a downsample thread:
        return EsExecutors.DIRECT_EXECUTOR_SERVICE;
    }

    private void delegate(final AllocatedPersistentTask task, final DownsampleShardTaskParams params, final BytesRef lastDownsampleTsid) {
        DownsampleShardTask downsampleShardTask = (DownsampleShardTask) task;
        client.execute(
            DelegatingAction.INSTANCE,
            new DelegatingAction.Request(downsampleShardTask, lastDownsampleTsid, params),
            ActionListener.wrap(empty -> {}, e -> {
                LOGGER.error("error while delegating", e);
                markAsFailed(downsampleShardTask, e);
            })
        );
    }

    private static IndexShardRoutingTable findShardRoutingTable(ShardId shardId, ClusterState clusterState) {
        var indexRoutingTable = clusterState.globalRoutingTable().indexRouting(clusterState.metadata(), shardId.getIndex());
        return indexRoutingTable.map(routingTable -> routingTable.shard(shardId.getId())).orElse(null);
    }

    static void realNodeOperation(
        Client client,
        ClusterService clusterService,
        FeatureService featureService,
        IndicesService indicesService,
        DownsampleMetrics downsampleMetrics,
        DownsampleShardTask task,
        DownsampleShardTaskParams params,
        BytesRef lastDownsampledTsid
    ) {
        ClusterState state = clusterService.state();
        IndexMetadata targetIndexMetadata = state.metadata()
            .lookupProject(params.shardId().getIndex())
            .map(project -> project.index(params.downsampleIndex()))
            .orElse(null);
        if (targetIndexMetadata != null && DownsampleCompletedShards.completedShards(targetIndexMetadata).contains(params.shardId().id())) {
            LOGGER.info(
                "Marking downsampling task [{}] as completed, shard [{}] already completed downsampling into [{}]",
                task.getPersistentTaskId(),
                params.shardId(),
                params.downsampleIndex()
            );
            task.markAsCompleted();
            return;
        }
        var targetIndex = targetIndexMetadata == null ? null : targetIndexMetadata.getIndex();
        // The identity of the target is captured before any work starts, so the completion is only ever recorded on this very index.
        client.threadPool().executor(Downsample.DOWNSAMPLE_TASK_THREAD_POOL_NAME).execute(new AbstractRunnable() {
            @Override
            public void onFailure(Exception e) {
                markAsFailed(task, e);
            }

            @Override
            protected void doRun() throws Exception {
                final var initialState = new DownsampleShardPersistentTaskState(
                    DownsampleShardIndexerStatus.INITIALIZED,
                    lastDownsampledTsid
                );
                try {
                    final var downsampleShardIndexer = new DownsampleShardIndexer(
                        task,
                        client,
                        indicesService.indexServiceSafe(params.shardId().getIndex()),
                        downsampleMetrics,
                        params.shardId(),
                        params.downsampleIndex(),
                        params.downsampleConfig(),
                        params.metrics(),
                        params.labels(),
                        params.dimensions(),
                        params.multiFieldSources() == null ? Map.of() : params.multiFieldSources(),
                        initialState
                    );
                    downsampleShardIndexer.execute();
                    recordCompletionAndComplete(client, clusterService, featureService, task, params, targetIndex);
                } catch (final DownsampleShardIndexerException e) {
                    if (e.isRetriable()) {
                        LOGGER.warn("Downsampling task [" + task.getPersistentTaskId() + " retriable failure [" + e.getMessage() + "]");
                        task.markAsLocallyAborted(e.getMessage());
                    } else {
                        LOGGER.error(
                            "Downsampling task [" + task.getPersistentTaskId() + " non retriable failure [" + e.getMessage() + "]"
                        );
                        markAsFailed(task, e);
                    }
                } catch (IndexNotFoundException e) {
                    LOGGER.error("Downsampling task [" + task.getPersistentTaskId() + " failing because source index not assigned");
                    markAsFailed(task, e);
                } catch (final Exception e) {
                    LOGGER.error("Downsampling task [" + task.getPersistentTaskId() + " non-retriable failure [" + e.getMessage() + "]");
                    markAsFailed(task, e);
                }
            }
        });
    }

    /**
     * Persist the completion of the downsample shard task to the target index metadata. If the index metadata update fails, a
     * warning is logged and the task is completed nonetheless. Nothing is recorded when the target index was not found at
     * the start of the task.
     */
    private static void recordCompletionAndComplete(
        Client client,
        ClusterService clusterService,
        FeatureService featureService,
        DownsampleShardTask task,
        DownsampleShardTaskParams params,
        @Nullable Index targetIndex
    ) {
        if (targetIndex == null || featureService.clusterHasFeature(clusterService.state(), DownsampleFeatures.COMPLETED_SHARDS) == false) {
            task.markAsCompleted();
            return;
        }
        // The action only records a shard id in the target index metadata, so it is not run with the privileges of the user that
        // started the downsampling.
        new OriginSettingClient(client, ClientHelper.ROLLUP_ORIGIN).execute(
            MarkDownsampleShardCompletedAction.INSTANCE,
            new MarkDownsampleShardCompletedAction.Request(TimeValue.THIRTY_SECONDS, targetIndex, params.shardId().id()),
            ActionListener.wrap(response -> task.markAsCompleted(), e -> {
                LOGGER.warn(
                    () -> Strings.format(
                        "Downsampling task [%s] could not record the completion of shard [%s]",
                        task.getPersistentTaskId(),
                        params.shardId()
                    ),
                    e
                );
                task.markAsCompleted();
            })
        );
    }

    private static void markAsFailed(DownsampleShardTask task, Exception e) {
        task.setDownsampleShardIndexerStatus(DownsampleShardIndexerStatus.FAILED);
        task.updatePersistentTaskState(
            new DownsampleShardPersistentTaskState(DownsampleShardIndexerStatus.FAILED, null),
            ActionListener.running(() -> task.markAsFailed(e))
        );
    }

    // This is needed for FLS/DLS to work correctly. The _indices_permissions in the thread local aren't set if an searcher is acquired
    // directly from this persistent task executor. By delegating to this action (with a request that implements IndicesRequest) the
    // security thread local will be setup correctly so that we avoid this error:
    // org.elasticsearch.ElasticsearchSecurityException: no indices permissions found
    public static class DelegatingAction extends ActionType<ActionResponse.Empty> {

        public static final DelegatingAction INSTANCE = new DelegatingAction();
        public static final String NAME = "indices:data/read/downsample_delegate";

        private DelegatingAction() {
            super(NAME);
        }

        public static class Request extends UntypedActionRequest implements IndicesRequest.RemoteClusterShardRequest {

            private final DownsampleShardTask task;
            private final BytesRef lastDownsampleTsid;
            private final DownsampleShardTaskParams params;

            public Request(DownsampleShardTask task, BytesRef lastDownsampleTsid, DownsampleShardTaskParams params) {
                this.task = task;
                this.lastDownsampleTsid = lastDownsampleTsid;
                this.params = params;
            }

            @Override
            public ActionRequestValidationException validate() {
                return null;
            }

            @Override
            public String[] indices() {
                return new String[] { params.shardId().getIndexName() };
            }

            @Override
            public IndicesOptions indicesOptions() {
                return IndicesOptions.STRICT_EXPAND_OPEN;
            }

            @Override
            public void writeTo(StreamOutput out) {
                throw new IllegalStateException("request should stay local");
            }

            @Override
            public Collection<ShardId> shards() {
                return Collections.singletonList(task.shardId());
            }
        }

        public static class TA extends TransportAction<Request, ActionResponse.Empty> {

            private final Client client;
            private final ClusterService clusterService;
            private final FeatureService featureService;
            private final IndicesService indicesService;
            private final DownsampleMetrics downsampleMetrics;

            @Inject
            public TA(
                TransportService transportService,
                ActionFilters actionFilters,
                Client client,
                ClusterService clusterService,
                FeatureService featureService,
                IndicesService indicesService,
                DownsampleMetrics downsampleMetrics
            ) {
                // TODO: consider moving to Downsample.DOWSAMPLE_TASK_THREAD_POOL_NAME and simplify realNodeOperation
                super(NAME, actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
                this.client = client;
                this.clusterService = clusterService;
                this.featureService = featureService;
                this.indicesService = indicesService;
                this.downsampleMetrics = downsampleMetrics;
            }

            @Override
            protected void doExecute(Task t, Request request, ActionListener<ActionResponse.Empty> listener) {
                realNodeOperation(
                    client,
                    clusterService,
                    featureService,
                    indicesService,
                    downsampleMetrics,
                    request.task,
                    request.params,
                    request.lastDownsampleTsid
                );
                listener.onResponse(ActionResponse.Empty.INSTANCE);
            }

        }
    }
}
