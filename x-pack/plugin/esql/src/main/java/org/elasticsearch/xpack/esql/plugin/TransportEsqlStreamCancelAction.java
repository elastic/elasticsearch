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
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.esql.action.EsqlStreamCancelAction;
import org.elasticsearch.xpack.esql.streaming.CancelStreamRequest;
import org.elasticsearch.xpack.esql.streaming.CancelStreamTaskService;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamSearchSecurity;

/**
 * Routes cancellation to the only node that can have the stream task. If the node is absent from cluster state,
 * {@link CancelStreamTaskService} can still authorize and acknowledge a terminal result from its stored metadata.
 * A forwarding failure does not establish that the node has left and must reach the caller.
 */
public class TransportEsqlStreamCancelAction extends HandledTransportAction<CancelStreamRequest, AcknowledgedResponse> {

    private final TransportService transportService;
    private final ClusterService clusterService;
    private final CancelStreamTaskService cancelService;
    private final StreamSearchSecurity security;

    @Inject
    public TransportEsqlStreamCancelAction(
        TransportService transportService,
        ActionFilters actionFilters,
        ClusterService clusterService,
        ThreadPool threadPool,
        Client client,
        ProjectResolver projectResolver
    ) {
        super(EsqlStreamCancelAction.NAME, transportService, actionFilters, CancelStreamRequest::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.transportService = transportService;
        this.clusterService = clusterService;
        this.security = new StreamSearchSecurity(new SecurityContext(clusterService.getSettings(), threadPool.getThreadContext()), client);
        this.cancelService = new CancelStreamTaskService(transportService.getTaskManager(), client, projectResolver);
    }

    @Override
    protected void doExecute(Task task, CancelStreamRequest request, ActionListener<AcknowledgedResponse> listener) {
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
        if (node == null || clusterService.localNode().getId().equals(nodeId)) {
            cancelService.cancelStream(streamId, security, listener);
        } else {
            transportService.sendRequest(
                node,
                EsqlStreamCancelAction.NAME,
                request,
                new ActionListenerResponseHandler<>(listener, AcknowledgedResponse::readFrom, EsExecutors.DIRECT_EXECUTOR_SERVICE)
            );
        }
    }
}
