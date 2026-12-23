/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.esql.action.EsqlStreamDeleteAction;
import org.elasticsearch.xpack.esql.streaming.CancelStreamTaskService;
import org.elasticsearch.xpack.esql.streaming.DeleteStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.DeleteStreamResultsService;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamSearchSecurity;

/**
 * Deletes a stored stream, the counterpart of {@code TransportDeleteAsyncResultAction}. This action only routes:
 * {@link DeleteStreamResultsService} checks the caller, cancels the stream task and deletes what is stored.
 * <p>
 * The delete runs on the node of the stream task, which is read from the stream id, because only that node can cancel the task. If that
 * node is not in the cluster state, nothing writes the stream any more, so this node deletes it with force: a stream that is still
 * {@code RUNNING} is tombstoned instead of failing with a {@code 409}.
 * <p>
 * The same goes for a node that is in the cluster state but cannot be reached when the request is forwarded: the delete is then forced
 * here too.
 * <p>
 * A node that joined moments ago may not be in the cluster state of this node yet. A delete in that window tombstones a stream that is
 * still being written, and what its writer stores afterwards is left for the reaper.
 * <p>
 * With the feature flag of the stored streams off, every stream is not found.
 * <p>
 * A stream that is {@code RUNNING} and has no stream task on its node fails with a {@code 409}: without a task the node cannot tell a
 * writer that is gone from one that is still storing its final status. A retry deletes the stream once that status is stored. A stream
 * that a restarted node left {@code RUNNING}, or whose writer failed to store its final status, stays a {@code 409} until it expires.
 */
public class TransportEsqlStreamDeleteAction extends HandledTransportAction<DeleteStreamResultRequest, AcknowledgedResponse> {

    private static final Logger logger = LogManager.getLogger(TransportEsqlStreamDeleteAction.class);

    private final TransportService transportService;
    private final ClusterService clusterService;
    private final DeleteStreamResultsService deleteService;

    @Inject
    @SuppressWarnings("this-escape")
    public TransportEsqlStreamDeleteAction(
        TransportService transportService,
        ActionFilters actionFilters,
        ClusterService clusterService,
        ThreadPool threadPool,
        Client client,
        ProjectResolver projectResolver
    ) {
        super(
            EsqlStreamDeleteAction.NAME,
            transportService,
            actionFilters,
            DeleteStreamResultRequest::new,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        this.transportService = transportService;
        this.clusterService = clusterService;
        final StreamSearchSecurity security = new StreamSearchSecurity(
            new SecurityContext(clusterService.getSettings(), threadPool.getThreadContext()),
            client
        );
        this.deleteService = new DeleteStreamResultsService(
            new CancelStreamTaskService(transportService.getTaskManager(), client, projectResolver),
            security,
            client,
            threadPool
        );
    }

    @Override
    protected void doExecute(Task task, DeleteStreamResultRequest request, ActionListener<AcknowledgedResponse> listener) {
        if (EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled() == false) {
            listener.onFailure(new ResourceNotFoundException(request.id()));
            return;
        }
        final StreamId streamId;
        try {
            streamId = StreamId.decode(request.id());
        } catch (IllegalArgumentException e) {
            listener.onFailure(new ResourceNotFoundException(request.id()));
            return;
        }
        final String nodeId = streamId.taskId().getNodeId();
        final DiscoveryNode node = clusterService.state().nodes().get(nodeId);
        if (clusterService.localNode().getId().equals(nodeId) || node == null) {
            deleteService.delete(streamId, node == null, listener);
        } else {
            transportService.sendRequest(
                node,
                EsqlStreamDeleteAction.NAME,
                request,
                new ActionListenerResponseHandler<>(
                    listener.delegateResponse((l, e) -> onForwardFailure(streamId, nodeId, e, l)),
                    AcknowledgedResponse::readFrom,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE
                )
            );
        }
    }

    /**
     * The node of the stream is in the cluster state but cannot be reached, so it is taken to be gone: this node deletes the stream with
     * force.
     * <p>
     * If that node is still running and only this node cannot reach it, the delete hides the stream but does not stop its stream task,
     * which keeps running and storing pages until the query ends.
     * <p>
     * Any other failure of the forward reaches the caller, also a connection failure that the node of the stream reports about its own
     * connection to some other node: it arrives wrapped in a {@code RemoteTransportException}, and says nothing about this node's.
     */
    private void onForwardFailure(StreamId streamId, String nodeId, Exception e, ActionListener<AcknowledgedResponse> listener) {
        if (DataNodeRequestSender.classifyNodeFailure(e) == DataNodeRequestSender.NodeFailure.UNREACHABLE) {
            logger.debug("the node [{}] of the stream [{}] cannot be reached, deleting with force", nodeId, streamId.encoded());
            deleteService.delete(streamId, true, listener);
        } else {
            listener.onFailure(e);
        }
    }
}
